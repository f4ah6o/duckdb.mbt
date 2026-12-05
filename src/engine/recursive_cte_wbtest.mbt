///|
/// Render a result as canonical text, or its error category.
fn rc_render(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_canonical_string())
      }
      rows.push(cells.join(" | "))
    }
  }
  if rows.length() == 0 {
    "(no rows)"
  } else {
    rows.join(" ; ")
  }
}

///|
/// Run one statement and render its result, or its error category.
fn rc_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => rc_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// The reference path must answer the same rows as the planned path.
fn rc_agree(db : Database, sql : String) -> Unit raise {
  let planned = rc_run(db, sql)
  let reference = match db.execute_reference(sql) {
    Ok(output) => rc_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
  if planned != reference {
    fail(sql + ": planned " + planned + " but reference " + reference)
  }
}

///|
/// A `WITH RECURSIVE` fixpoint: the seed runs once, then the recursive term runs again and again
/// against the rows the previous iteration produced, and the recursion stops when an iteration
/// produces none. Every case here was measured on DuckDB 2.0.1.
test "recursive cte: union all accumulates the working table" {
  let db = Database::new()
  inspect(
    rc_run(
      db, "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 5) SELECT * FROM r",
    ),
    content="1 ; 2 ; 3 ; 4 ; 5",
  )
  // The corpus's own recursion: a VARCHAR column carried alongside the counter, so the working
  // table's column NAMES (declared as (i, s)) have to reach the recursive term.
  inspect(
    rc_run(
      db, "WITH RECURSIVE r(i, s) AS (SELECT 0, 'x' UNION ALL SELECT i + 1, s FROM r WHERE i < 20) SELECT count(*), sum(i), count(DISTINCT s) FROM r",
    ),
    content="21 | 210 | 1",
  )
}

///|
/// `UNION` is the duplicate-dropping form: an iteration keeps only rows never produced before,
/// and a step that adds nothing ends the recursion. Measured on 2.0.1.
test "recursive cte: union stops when it adds nothing" {
  let db = Database::new()
  inspect(
    rc_run(
      db, "WITH RECURSIVE r(i) AS (SELECT 1 UNION SELECT i + 1 FROM r WHERE i < 5) SELECT * FROM r",
    ),
    content="1 ; 2 ; 3 ; 4 ; 5",
  )
  inspect(
    rc_run(
      db, "WITH RECURSIVE r(i) AS (SELECT 1 UNION SELECT i FROM r WHERE i < 3) SELECT * FROM r",
    ),
    content="1",
  )
}

///|
/// `RECURSIVE` only licenses a self-reference: a body that does not use one is an ordinary CTE,
/// a later CTE can read a recursive one, and the recursion can be referenced more than once.
test "recursive cte: ordinary CTEs and later references" {
  let db = Database::new()
  inspect(
    rc_run(db, "WITH RECURSIVE x AS (SELECT 42) SELECT * FROM x"),
    content="42",
  )
  inspect(
    rc_run(
      db, "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 5), s AS (SELECT * FROM r WHERE i % 2 = 0) SELECT * FROM s",
    ),
    content="2 ; 4",
  )
  inspect(
    rc_run(
      db, "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 3) SELECT count(*) FROM r a, r b",
    ),
    content="9",
  )
}

///|
/// A recursive body that is not `<seed> UNION [ALL] <step>` is refused BY NAME rather than
/// answered as if it were. DuckDB rejects the same shape ("Circular reference to CTE").
test "recursive cte: a body without a union is refused by name" {
  let db = Database::new()
  inspect(
    rc_run(db, "WITH RECURSIVE r(i) AS (SELECT i FROM r) SELECT * FROM r"),
    content="ERROR[not_supported]",
  )
}

///|
/// The reference path (no plan) must answer the same rows as the planned path, including the
/// recursion, or one of them is a wrong answer.
test "recursive cte: the reference path agrees" {
  let db = Database::new()
  let queries : Array[String] = [
    "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 5) SELECT * FROM r",
    "WITH RECURSIVE r(i) AS (SELECT 1 UNION SELECT i + 1 FROM r WHERE i < 5) SELECT * FROM r",
    "WITH RECURSIVE x AS (SELECT 42) SELECT * FROM x",
  ]
  for sql in queries {
    rc_agree(db, sql)
  }
}
