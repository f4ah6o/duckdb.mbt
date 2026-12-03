///|
/// `QUALIFY`: a filter over the WINDOW stage.
///
/// Every expectation below was measured on the pinned DuckDB 2.0.1 oracle, and the clauses the
/// corpus does not exercise are covered here because the ORDER is the whole feature: WHERE runs
/// before the windows, QUALIFY after them and before DISTINCT/ORDER BY/LIMIT, and the predicate
/// sees input columns, window results and select-list aliases.

///|
/// Run one statement, failing the test with the engine message on error.
fn q_run(db : Database, sql : String) -> QueryOutput raise {
  match db.execute(sql) {
    Ok(output) => output
    Err(error) => fail("unexpected error for '" + sql + "': " + error.message())
  }
}

///|
/// Rows as one string, so a snapshot covers the whole result.
fn q_text(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_duckdb_string())
      }
      rows.push(cells.join("|"))
    }
  }
  rows.join(" ; ")
}

///|
/// The corpus statement this feature was measured on: the window must be computed over the
/// UNFILTERED rows, so the answer is the average of hours 0..49 (24.5h after 2000-01-01). A
/// WHERE would have filtered before the window and answered 01:00 instead, which is exactly the
/// difference the post-window stage makes.
test "QUALIFY filters after the window stage, not before it" {
  let db = Database::new()
  let window = "SELECT i, avg(ts) OVER (ORDER BY i ROWS BETWEEN 80 PRECEDING AND CURRENT ROW) AS a FROM (SELECT i, CASE WHEN i = 50 THEN 'infinity'::TIMESTAMP WHEN i = 120 THEN '-infinity'::TIMESTAMP ELSE TIMESTAMP '2000-01-01' + INTERVAL (i) HOUR END AS ts FROM range(200) t(i))"
  inspect(
    q_text(q_run(db, window + " QUALIFY i = 49")),
    content="49|2000-01-02 00:30:00",
  )
  // The same predicate in WHERE is a DIFFERENT query: the window then sees only row 49.
  inspect(
    q_text(q_run(db, window + " WHERE i = 49")),
    content="49|2000-01-03 01:00:00",
  )
}

///|
/// WHERE filters before the windows, QUALIFY after them; DISTINCT sees the QUALIFY result and
/// LIMIT counts the rows it left.
test "QUALIFY sits after WHERE and before DISTINCT / ORDER BY / LIMIT" {
  let db = Database::new()
  // row_number() numbers the rows that survived the WHERE, so the first one is i = 2.
  inspect(
    q_text(
      q_run(
        db, "SELECT i FROM range(5) t(i) WHERE i > 1 QUALIFY row_number() OVER (ORDER BY i) = 1",
      ),
    ),
    content="2",
  )
  // QUALIFY removes i = 3..5 before DISTINCT and LIMIT are applied.
  inspect(
    q_text(
      q_run(
        db, "SELECT DISTINCT i%2 AS m, row_number() OVER (ORDER BY i) AS rn FROM range(6) t(i) QUALIFY i < 3 ORDER BY rn LIMIT 1",
      ),
    ),
    content="0|1",
  )
  // A window call that appears ONLY in QUALIFY still runs (it joins the window stage).
  inspect(
    q_text(
      q_run(
        db, "SELECT i FROM range(5) t(i) QUALIFY row_number() OVER (ORDER BY i) > 3",
      ),
    ),
    content="3 ; 4",
  )
}

///|
/// The predicate's scope is the post-window relation: select-list aliases work, including an
/// alias for a window call, and an INPUT column wins over an alias of the same name.
test "QUALIFY may name select aliases and window results" {
  let db = Database::new()
  inspect(
    q_text(
      q_run(
        db, "SELECT i, row_number() OVER (ORDER BY i) AS rn FROM range(5) t(i) QUALIFY rn > 3",
      ),
    ),
    content="3|4 ; 4|5",
  )
  // The window call written directly in the clause is the same window stage.
  inspect(
    q_text(
      q_run(
        db, "SELECT i, row_number() OVER (ORDER BY i) AS rn FROM range(5) t(i) QUALIFY row_number() OVER (ORDER BY i) > 3",
      ),
    ),
    content="3|4 ; 4|5",
  )
  // An alias for a plain expression stands for that expression.
  inspect(
    q_text(
      q_run(
        db, "SELECT i + 10 AS j, row_number() OVER (ORDER BY i) rn FROM range(5) t(i) QUALIFY j = 12",
      ),
    ),
    content="12|3",
  )
  // The INPUT column wins over the alias: measured on 2.0.1, this query answers no rows because
  // `i` is the input 0..4, never the alias value 12.
  inspect(
    q_text(
      q_run(
        db, "SELECT i + 10 AS i, row_number() OVER (ORDER BY i) rn FROM range(5) t(i) QUALIFY i = 12",
      ),
    ),
    content="",
  )
  // The predicate is coerced to BOOLEAN like WHERE's: `QUALIFY 1` keeps every row, `0` and NULL
  // keep none (measured on 2.0.1).
  inspect(
    q_text(
      q_run(
        db, "SELECT i, avg(i) OVER (ORDER BY i) FROM range(3) t(i) QUALIFY 1",
      ),
    ),
    content="0|0.0 ; 1|0.5 ; 2|1.0",
  )
  inspect(
    q_text(
      q_run(
        db, "SELECT i, avg(i) OVER (ORDER BY i) FROM range(3) t(i) QUALIFY 0",
      ),
    ),
    content="",
  )
}

///|
/// QUALIFY belongs to its own SELECT body: in a set operation it filters the FIRST branch before
/// the branches combine (measured on 2.0.1: `... QUALIFY row_number() OVER (ORDER BY i) > 3
/// UNION ALL SELECT 9` answers 3, 4, 9).
test "QUALIFY applies to its set-operation operand" {
  let db = Database::new()
  inspect(
    q_text(
      q_run(
        db, "SELECT i FROM range(5) t(i) QUALIFY row_number() OVER (ORDER BY i) > 3 UNION ALL SELECT 9",
      ),
    ),
    content="3 ; 4 ; 9",
  )
}

///|
/// The shapes DuckDB rejects keep their own rejection, and the shapes this engine cannot place
/// on the correct side of a stage are refused BY NAME.
test "QUALIFY refusals name the missing stage" {
  let db = Database::new()
  // No window anywhere: DuckDB's Binder error, measured word for word on 2.0.1.
  inspect(
    match db.execute("SELECT i FROM range(3) t(i) QUALIFY i = 1") {
      Ok(_) => "PASSED"
      Err(error) => error.category().name() + ": " + error.message()
    },
    content="binder: at least one window function must appear in the SELECT column or QUALIFY clause",
  )
  // An UNNEST in the predicate is DuckDB's own Binder rejection.
  inspect(
    match db.execute("select row_number() over () qualify unnest([1,2,3])") {
      Ok(_) => "PASSED"
      Err(error) => error.category().name() + ": " + error.message()
    },
    content="binder: UNNEST not supported here",
  )
  // A grouped body needs the predicate rewritten against the grouped scope; the gap keeps the
  // feature name the bucket has always used.
  match
    db.execute(
      "SELECT i % 2 AS m, sum(i) FROM range(6) t(i) GROUP BY m QUALIFY row_number() OVER (ORDER BY m) > 1",
    ) {
    Ok(_) => fail("a grouped QUALIFY must not execute")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) =>
          inspect(feature, content="statement: QUALIFY")
        _ => fail("expected a named refusal, got " + error.message())
      }
  }
}

///|
/// The AST-walking reference path is the plan's witness, so it must place the QUALIFY filter in
/// the same position: above the window columns and below the projection.
test "QUALIFY agrees on both execution paths" {
  let db = Database::new()
  let queries : Array[String] = [
    "SELECT i, avg(i) OVER (ORDER BY i) FROM range(4) t(i) QUALIFY i > 1", "SELECT i, row_number() OVER (ORDER BY i) AS rn FROM range(5) t(i) QUALIFY rn > 3",
    "SELECT i FROM range(5) t(i) WHERE i > 1 QUALIFY row_number() OVER (ORDER BY i) = 1",
    "SELECT i + 10 AS j, row_number() OVER (ORDER BY i) rn FROM range(5) t(i) QUALIFY j = 12",
    "SELECT DISTINCT i % 2 AS m, row_number() OVER (ORDER BY i) rn FROM range(6) t(i) QUALIFY i < 4 ORDER BY rn",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => q_text(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => q_text(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
}
