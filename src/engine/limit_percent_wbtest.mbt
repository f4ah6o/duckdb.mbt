///|
/// Render a result as canonical text, or its error category.
fn pl_render(output : QueryOutput) -> String {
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
fn pl_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => pl_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// The reference path must answer the same rows as the planned path.
fn pl_agree(db : Database, sql : String) -> Unit raise {
  let planned = pl_run(db, sql)
  let reference = match db.execute_reference(sql) {
    Ok(output) => pl_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
  if planned != reference {
    fail(sql + ": planned " + planned + " but reference " + reference)
  }
}

///|
/// The PERCENTAGE limit keeps `floor(input rows * percent / 100)` rows, and OFFSET skips rows
/// from that count instead of shrinking it. Every case here was measured on DuckDB 2.0.1.
test "limit percent: floor of the input row count" {
  let db = Database::new()
  inspect(pl_run(db, "SELECT * FROM range(10) LIMIT 20 %"), content="0 ; 1")
  inspect(pl_run(db, "SELECT * FROM range(5) LIMIT 40 %"), content="0 ; 1")
  inspect(pl_run(db, "SELECT * FROM range(5) LIMIT 41 %"), content="0 ; 1")
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 99.9 %"),
    content="0 ; 1 ; 2 ; 3",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 100 %"),
    content="0 ; 1 ; 2 ; 3 ; 4",
  )
  inspect(pl_run(db, "SELECT * FROM range(5) LIMIT 0 %"), content="(no rows)")
  inspect(pl_run(db, "SELECT * FROM range(0) LIMIT 50 %"), content="(no rows)")
}

///|
/// OFFSET applies AFTER the percentage is computed, which is DuckDB's rule: over five rows
/// `LIMIT 20 % OFFSET 1` answers one row (the second), not zero.
test "limit percent: offset skips rows from the computed count" {
  let db = Database::new()
  inspect(pl_run(db, "SELECT * FROM range(5) LIMIT 20 % OFFSET 1"), content="1")
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 50 % OFFSET 1"),
    content="1 ; 2",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 50 % OFFSET 2"),
    content="2 ; 3",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 100 % OFFSET 1"),
    content="1 ; 2 ; 3 ; 4",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 50 % OFFSET 10"),
    content="(no rows)",
  )
}

///|
/// A NULL percentage means no restriction, and the argument is cast to DOUBLE, so a string
/// spelling of a number works. Measured on DuckDB 2.0.1.
test "limit percent: null and non-integer arguments" {
  let db = Database::new()
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT NULL %"),
    content="0 ; 1 ; 2 ; 3 ; 4",
  )
  inspect(pl_run(db, "SELECT * FROM range(5) LIMIT '50' %"), content="0 ; 1")
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT '0.5' %"),
    content="(no rows)",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT (SELECT 50) %"),
    content="0 ; 1",
  )
}

///|
/// A percentage outside 0..100 is a rejection, not a named refusal: DuckDB raises
/// "Out of Range Error: Limit percent out of range, should be between 0% and 100%".
test "limit percent: out of range is rejected" {
  let db = Database::new()
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 101 %"),
    content="ERROR[invalid_input]",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT 200 %"),
    content="ERROR[invalid_input]",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT -1 %"),
    content="ERROR[invalid_input]",
  )
  inspect(
    pl_run(db, "SELECT * FROM range(5) LIMIT -0.5 %"),
    content="ERROR[invalid_input]",
  )
}

///|
/// The marker is only a marker as the LAST token of the clause: `LIMIT 10 % 3` is the modulo
/// expression 1, exactly as DuckDB reads it.
test "limit percent: a modulo limit is not a percentage" {
  let db = Database::new()
  inspect(pl_run(db, "SELECT * FROM range(10) LIMIT 10 % 3"), content="0")
}

///|
/// The reference path (no plan) must answer the same rows as the planned path, or one of them
/// is a wrong answer. This is the differential witness for the clause.
test "limit percent: the reference path agrees" {
  let db = Database::new()
  let queries : Array[String] = [
    "SELECT * FROM range(10) LIMIT 20 %", "SELECT * FROM range(5) LIMIT 20 % OFFSET 1",
    "SELECT * FROM range(5) LIMIT 100 % OFFSET 1", "SELECT * FROM range(5) LIMIT NULL %",
    "SELECT * FROM range(5) LIMIT '50' %", "SELECT * FROM range(5) LIMIT 101 %",
  ]
  for sql in queries {
    pl_agree(db, sql)
  }
}
