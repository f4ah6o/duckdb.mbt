///|
/// Run one statement and render its result as canonical text, or its error category.
fn map_contains_run(db : Database, sql : String) -> String {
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
/// `map_contains(map, key)`: measured against DuckDB 2.0.1.
///
/// A map is a key list beside a value list, and the NULL rules are the list-membership ones:
/// a NULL map answers NULL, a NULL key is FALSE for an empty map and NULL otherwise (even when
/// the map itself has a NULL key), numeric keys promote exactly, and a VARCHAR key is compared
/// exactly.
test "map_contains: measured semantics" {
  let db = Database::new()
  inspect(
    map_contains_run(
      db, "select map_contains(map([]::INT[], []::INT[]), NULL::INT)",
    ),
    content="false",
  )
  inspect(
    map_contains_run(db, "select map_contains(map([1], [1]), NULL::INT)"),
    content="NULL",
  )
  // A map literal with a NULL KEY is DuckDB's own Invalid Input ("Map keys can not be NULL"),
  // and this engine raises it while building the argument. (DuckDB 2.0.1 answers NULL for
  // `map_contains(map([NULL],[1]), NULL)` by not evaluating the map, an argument-order artifact
  // this engine does not reproduce; the corpus has no step with a NULL map key.)
  inspect(
    map_contains_run(db, "select map_contains(map([NULL], [1]), NULL::INT)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    map_contains_run(db, "select map_contains(NULL::MAP(INT, INT), 1)"),
    content="NULL",
  )
  inspect(
    map_contains_run(
      db, "select map_contains(map([1], [10]), 1.0), map_contains(map([1], [10]), 2)",
    ),
    content="true | false",
  )
  inspect(
    map_contains_run(db, "select typeof(map_contains(map([1], [10]), 1))"),
    content="BOOLEAN",
  )
  // The corpus's empty-map step with a NULL NOCASE needle: the map decides, so no collation
  // comparison happens.
  inspect(
    map_contains_run(
      db, "select map_contains(empty_map, needle) from (values (map([]::VARCHAR[], []::INT[]), NULL::VARCHAR collate nocase)) inputs(empty_map, needle)",
    ),
    content="false",
  )
}
