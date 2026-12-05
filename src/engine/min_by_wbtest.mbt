///|
/// Run one statement and render its result as canonical text, or its error category.
fn min_by_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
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
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// MIN_BY/MAX_BY are DuckDB's aliases of ARG_MIN/ARG_MAX, pinned against the 2.0.1 oracle.
///
/// The two-argument form answers one value from the extreme key's row; the three-argument
/// form answers a LIST of the n values. The count rule is DuckDB's: a count below 1, at or
/// above 1,000,000, or not a constant integer is rejected, and that rejection is the observable
/// behavior the corpus checks for min_by(arg, val, NULL / -1 / 1000000).
test "min_by and max_by alias arg_min and arg_max" {
  let db = Database::new()
  inspect(
    min_by_run(db, "create table mb (val VARCHAR, arg INT)"),
    content="(no rows)",
  )
  inspect(
    min_by_run(
      db, "insert into mb values ('a', 2), ('a', 1), ('b', 5), ('b', 4), ('a', 3), ('b', 6)",
    ),
    content="(no rows)",
  )
  inspect(min_by_run(db, "select min_by(arg, val) from mb"), content="2")
  inspect(min_by_run(db, "select max_by(arg, val) from mb"), content="5")
  // A count over TIED keys is refused by name: DuckDB's answer there is the artifact of its
  // heap, so the engine does not guess it. Untied keys are answered.
  inspect(
    min_by_run(db, "select min_by(arg, val, 2) from mb"),
    content="ERROR[not_supported]",
  )
  inspect(
    min_by_run(
      db, "select min_by(arg, val, 2) from (values (1, 'a'), (2, 'b'), (3, 'c')) t(arg, val)",
    ),
    content="[1, 2]",
  )
  inspect(
    min_by_run(
      db, "select max_by(arg, val, 2) from (values (1, 'a'), (2, 'b'), (3, 'c')) t(arg, val)",
    ),
    content="[3, 2]",
  )
  inspect(
    min_by_run(
      db, "select typeof(min_by(arg, val, 2)) from (values (1, 'a'), (2, 'b'), (3, 'c')) t(arg, val)",
    ),
    content="INTEGER[]",
  )
  // Invalid counts are rejections, not refusals: DuckDB's count rule is enforced here.
  inspect(
    min_by_run(db, "select min_by(arg, val, NULL) from mb"),
    content="ERROR[parser]",
  )
  inspect(
    min_by_run(db, "select min_by(arg, val, -1) from mb"),
    content="ERROR[parser]",
  )
  inspect(
    min_by_run(db, "select min_by(arg, val, 1000000) from mb"),
    content="ERROR[parser]",
  )
  inspect(
    min_by_run(db, "select max_by(arg, val, NULL) from mb"),
    content="ERROR[parser]",
  )
}
