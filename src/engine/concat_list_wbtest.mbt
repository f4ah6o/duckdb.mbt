///|
/// CONCAT with a LIST argument, pinned against the libduckdb 2.0.1 oracle.
///
/// DuckDB has no CONCAT overload that takes a LIST: `concat([42], [84], 'str')` is rejected AT
/// BIND TIME with "Cannot concatenate types INTEGER[], INTEGER[] and VARCHAR - an explicit cast
/// is required". The corpus marks that step `statement error`, so classifying the rejection as
/// Binder is what makes the step a pass; a NotSupported would be a refusal instead.

///|
/// Render one statement's result, joining cells with `|`, or its error category.
fn concat_list_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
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
      if rows.length() == 0 {
        "(no rows)"
      } else {
        rows.join(" ; ")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
test "concat: a LIST argument is a BINDER error" {
  let db = Database::new()
  // The corpus step, and the one-list variant, are both rejected by the binder.
  inspect(
    concat_list_run(db, "select concat([42], [84], 'str')"),
    content="ERROR[binder]",
  )
  inspect(
    concat_list_run(db, "select concat([42], 'x')"),
    content="ERROR[binder]",
  )
  // The rest of concat keeps working: NULL arguments are ignored and a non-string scalar
  // contributes its DuckDB display text (oracle: concat('a', NULL, 1) is 'a1').
  inspect(concat_list_run(db, "select concat('a', NULL, 1)"), content="a1")
  inspect(
    concat_list_run(db, "select concat('hello number ', 100::HUGEINT)"),
    content="hello number 100",
  )
  // An ARRAY is list-shaped: `concat` takes its LIST overload and the answer is a LIST
  // (measured on 2.0.1: concat(NULL::INT[3], [1]) is [1] and typeof(...) is INTEGER[]). A
  // scalar beside an ARRAY is rejected like a scalar beside a LIST.
  inspect(
    concat_list_run(db, "select concat(NULL::INT[3], [1])"),
    content="[1]",
  )
  inspect(
    concat_list_run(db, "select typeof(concat(NULL::INT[3], NULL::INT[2]))"),
    content="INTEGER[]",
  )
  inspect(
    concat_list_run(db, "select concat('a', NULL::INT[3])"),
    content="ERROR[binder]",
  )
}
