///|
/// Run one statement and render its result as canonical text, or its error category.
fn divide_mod_run(db : Database, sql : String) -> String {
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
/// `divide`/`mod` on signed integers, pinned against the DuckDB 2.0.1 oracle.
///
/// DuckDB answers integer division here (divide(7,2) is 3, not 3.5), and a zero divisor is an
/// invalid-input error rather than NULL or infinity.
test "divide and mod match DuckDB 2.0.1" {
  let db = Database::new()
  inspect(divide_mod_run(db, "select divide(7, 2), mod(7, 2)"), content="3 | 1")
  inspect(
    divide_mod_run(db, "select divide(-7, 2), mod(-7, 2)"),
    content="-3 | -1",
  )
  inspect(
    divide_mod_run(
      db, "select divide(7::BIGINT, 2::BIGINT), typeof(divide(7::BIGINT, 2::BIGINT))",
    ),
    content="3 | BIGINT",
  )
  inspect(
    divide_mod_run(db, "select typeof(divide(7::TINYINT, 2::TINYINT))"),
    content="TINYINT",
  )
  inspect(divide_mod_run(db, "select divide(NULL, 0)"), content="NULL")
  inspect(divide_mod_run(db, "select mod(7, NULL)"), content="NULL")
  // A zero divisor is a rejection, and INT64_MIN / -1 does not fit BIGINT.
  inspect(
    divide_mod_run(db, "select divide(7, 0)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    divide_mod_run(db, "select mod(7, 0)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    divide_mod_run(
      db, "select divide(-9223372036854775808::BIGINT, -1::BIGINT)",
    ),
    content="ERROR[conversion]",
  )
  // A non-integer argument is refused by name, not given an approximate answer.
  inspect(
    divide_mod_run(db, "select divide(7.0, 2)"),
    content="ERROR[not_supported]",
  )
  // Edit-distance functions have exactly one arity; anything else is a binder error.
  inspect(
    divide_mod_run(db, "select damerau_levenshtein('one')"),
    content="ERROR[binder]",
  )
  inspect(
    divide_mod_run(db, "select damerau_levenshtein('one', 'two', 'three')"),
    content="ERROR[binder]",
  )
  inspect(
    divide_mod_run(db, "select damerau_levenshtein()"),
    content="ERROR[binder]",
  )
}
