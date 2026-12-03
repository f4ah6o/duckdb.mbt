///|
/// Parser-tail forms measured on DuckDB 2.0.0: SQL numeric digit separators, the `USING
/// SAMPLE` clause, and the `entropy` aggregate (which used to be one of the named refusals
/// these tests were built to classify).
///
/// The point of these tests is the CLASSIFICATION, not only the text: a construct this engine
/// does not implement must come back as a named refusal, never as `parse: expected )`, because
/// the SQLLogicTest harness scores a Parser error as the rejection a `statement error` step
/// asks for.

///|
/// Run one statement and render its rows, or the error category plus message.
fn pt_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_duckdb_string())
          }
          rows.push(cells.join(" | "))
        }
      }
      if rows.length() == 0 {
        "(no rows)"
      } else {
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
  }
}

///|
/// The feature name of a named refusal, or the plain error category when it is not one.
fn pt_refusal(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => "PASSED"
    Err(error) =>
      match error {
        NotSupported(feature~, ..) => feature
        _ => "ERROR[" + error.category().name() + "] " + error.message()
      }
  }
}

///|
test "numeric literals: a single underscore between digits is a separator" {
  let db = Database::new()
  // Measured on 2.0.0: `SELECT 1_0.5` is 10.5, `1.5_0` is 1.50, `1e1_0` is 1e10. The token
  // carries canonical digits, so every literal reader (including type modifiers) keeps
  // parsing plain digits.
  inspect(pt_run(db, "SELECT 1_000_000"), content="1000000")
  inspect(pt_run(db, "SELECT 800_000"), content="800000")
  inspect(pt_run(db, "SELECT 1_0.5"), content="10.5")
  inspect(pt_run(db, "SELECT 1.5_0"), content="1.50")
  inspect(pt_run(db, "SELECT 1e1_0"), content="10000000000.0")
  inspect(pt_run(db, "SELECT typeof(1_000_000)"), content="INTEGER")
  inspect(pt_run(db, "SELECT 1_000_000::BIGINT"), content="1000000")
  // A type modifier and a frame offset go through the same Number token.
  inspect(pt_run(db, "SELECT 1::DECIMAL(1_0, 1)"), content="1.0")
  inspect(
    pt_run(
      db, "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN 1_0 PRECEDING AND CURRENT ROW) FROM range(3) t(i) ORDER BY i",
    ),
    content="0\n1\n3",
  )
  // The separator rule is DuckDB's: it must sit BETWEEN two digits, so a trailing or doubled
  // underscore stops the literal and the rest is the next token. `1_` and `1__0` are therefore
  // the literal 1 followed by an alias, exactly as in DuckDB.
  inspect(pt_run(db, "SELECT 1_"), content="1")
  inspect(pt_run(db, "SELECT 1__0"), content="1")
}

///|
test "USING SAMPLE is refused by name, not as a parse error" {
  let db = Database::new()
  // Measured on 2.0.0: with SET seed 0.42 the first sample is [5, 23, 30, 56, 71] and the
  // reservoir/percent sample is [1, 6, 13, 21, 25, 28, 42, 68, 71, 94]. Those values depend on
  // DuckDB's PRNG and reservoir layout (the upstream file requires a 2048 vector size and says
  // the values depend on it), so a different generator must refuse rather than answer with a
  // sample of its own: the expectation pins the generator, not the distribution.
  inspect(
    pt_refusal(
      db, "SELECT list(i ORDER BY i) FROM (SELECT * FROM range(100) t(i) USING SAMPLE 5 ROWS)",
    ),
    content="USING SAMPLE",
  )
  inspect(
    pt_refusal(
      db, "SELECT list(i ORDER BY i) FROM (SELECT * FROM range(100) t(i) USING SAMPLE 10 PERCENT (reservoir))",
    ),
    content="USING SAMPLE",
  )
  // The refusal must not swallow a JOIN's USING clause: that form still runs.
  inspect(
    pt_run(
      db, "SELECT a FROM (VALUES (1), (2)) t(a) JOIN (VALUES (2)) u(a) USING (a)",
    ),
    content="2",
  )
}

///|
test "entropy is the aggregate its spelling names, with and without ORDER BY" {
  let db = Database::new()
  // Four distinct values: -sum(p*log2(p)) over four buckets of 1/4 is exactly 2, and DuckDB
  // prints the DOUBLE as `2.0` (measured on 2.0.0).
  inspect(pt_run(db, "SELECT entropy(i) FROM range(4) t(i)"), content="2.0")
  // An aggregate ORDER BY on ENTROPY is a no-op: the answer is decided by the bucket counts.
  // Before the aggregate existed this spelling stopped at `expected )`, which the harness would
  // have scored as DuckDB's own parse rejection.
  inspect(
    pt_run(db, "SELECT entropy(i ORDER BY i DESC) FROM range(4) t(i)"),
    content="2.0",
  )
  // DISTINCT is part of the aggregate's spelling and leaves one bucket per distinct value.
  inspect(
    pt_run(
      db, "SELECT round(entropy(DISTINCT v), 6) FROM (VALUES ('a'), ('b')) t(v)",
    ),
    content="1.0",
  )
  // The name is still a column when no parenthesis follows it.
  inspect(
    pt_run(db, "SELECT entropy FROM (VALUES (7)) t(entropy)"),
    content="7",
  )
}
