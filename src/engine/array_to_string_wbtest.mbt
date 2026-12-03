///|
/// Run one statement and render its rows, or its error category.
fn array_to_string_run(db : Database, sql : String) -> String {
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
/// `array_to_string(list, separator)`: the separator is a CONSTANT expression.
///
/// Measured on 2.0.1: a VARCHAR column in the separator position is the Binder error `The "arg"
/// argument in function "string_agg" must be a constant expression`, even when the list itself
/// is NULL. A literal separator answers the joined text and a NULL separator answers NULL.
test "array_to_string: constant separator" {
  let db = Database::new()
  inspect(
    array_to_string_run(db, "select array_to_string([1, 2, 3], ',')"),
    content="1,2,3",
  )
  // A NULL separator joins with nothing (measured on 2.0.1: "1,2,3").
  inspect(
    array_to_string_run(db, "select array_to_string([1, 2, 3], NULL)"),
    content="1,2,3",
  )
  inspect(
    array_to_string_run(db, "select array_to_string([1, 2, 3], 1)"),
    content="ERROR[binder]",
  )
  let _ = array_to_string_run(db, "create table sep(k varchar)")
  let _ = array_to_string_run(db, "insert into sep values (',')")
  inspect(
    array_to_string_run(db, "select array_to_string([1, 2, 3], k) from sep"),
    content="ERROR[binder]",
  )
  inspect(
    array_to_string_run(db, "select array_to_string(NULL, k) from sep"),
    content="ERROR[binder]",
  )
}
