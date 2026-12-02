///|
/// Run one statement and render its result as canonical text, or its error category.
fn ae_run(db : Database, sql : String) -> String {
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
/// ARRAY_EXTRACT / LIST_EXTRACT on a VARCHAR: 1-based, negative from the end, and an offset
/// outside the string answers the EMPTY STRING (not NULL). Oracle-checked against 2.0.1.
test "array_extract: string indexing" {
  let db = Database::new()
  inspect(
    ae_run(
      db, "select array_extract('hello', 1), array_extract('hello', 2), array_extract('hello', -1)",
    ),
    content="h | e | o",
  )
  inspect(
    ae_run(
      db, "select array_extract('hello', -5), array_extract('hello', 0), array_extract('hello', 6)",
    ),
    content="h |  | ",
  )
  // The unit is a Unicode code point, not a byte or a UTF-16 unit.
  inspect(
    ae_run(
      db, "select array_extract('🦆ab', 1), array_extract('🦆ab', 2), array_extract('🦆ab', 4)",
    ),
    content="🦆 | a | ",
  )
  inspect(
    ae_run(
      db, "select array_extract(NULL::VARCHAR, 1), array_extract('hello', NULL)",
    ),
    content="NULL | NULL",
  )
  // DuckDB bounds a substring offset to 32 bits and raises beyond it rather than answering ''.
  inspect(
    ae_run(
      db, "select array_extract('hello', 4294967295), array_extract('hello', -4294967296)",
    ),
    content=" | ",
  )
  inspect(
    ae_run(db, "select array_extract('hello', 4294967296)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    ae_run(db, "select array_extract('hello', -4294967297)"),
    content="ERROR[invalid_input]",
  )
}

///|
/// ARRAY_EXTRACT / LIST_EXTRACT on a LIST: the element type is the result type, and an offset
/// outside the list answers NULL (unlike a string, which answers '').
test "array_extract: list indexing" {
  let db = Database::new()
  inspect(
    ae_run(
      db, "select array_extract([10,20,30], 2), list_extract([10,20,30], 2), array_extract([10,20,30], -1)",
    ),
    content="20 | 20 | 30",
  )
  inspect(
    ae_run(
      db, "select array_extract([10,20,30], 5), array_extract([10,20,30], 0), array_extract([10,20,30], -5)",
    ),
    content="NULL | NULL | NULL",
  )
  // A huge offset is NULL for a list (no 32-bit bound applies).
  inspect(
    ae_run(db, "select array_extract([10,20,30], 9223372036854775807)"),
    content="NULL",
  )
  inspect(
    ae_run(db, "select array_extract([NULL, 2], 1), array_extract([1,2], NULL)"),
    content="NULL | NULL",
  )
  inspect(
    ae_run(
      db, "select typeof(array_extract([10,20], 1)), typeof(array_extract('ab', 1))",
    ),
    content="INTEGER | VARCHAR",
  )
  // A non-integer index has no overload, which is a named refusal rather than a cast.
  inspect(
    ae_run(db, "select array_extract('ab', 1.5)"),
    content="ERROR[not_supported]",
  )
}
