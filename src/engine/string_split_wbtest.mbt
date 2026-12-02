///|
/// Run one statement and render its result as canonical text, or its error category.
fn string_split_run(db : Database, sql : String) -> String {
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
/// STRING_SPLIT/STR_SPLIT split a VARCHAR on a literal separator. Every expected value is
/// DuckDB 2.0.1's.
test "string_split: separator and NULL rules" {
  let db = Database::new()
  inspect(
    string_split_run(db, "select string_split('abc', 'b')"),
    content="[a, c]",
  )
  // An empty separator splits into characters.
  inspect(
    string_split_run(db, "select string_split('abc', '')"),
    content="[a, b, c]",
  )
  // A NULL separator does NOT answer NULL: the whole string is the only element.
  inspect(
    string_split_run(db, "select string_split('abc', NULL)"),
    content="[abc]",
  )
  inspect(
    string_split_run(db, "select string_split(NULL, 'b')"),
    content="NULL",
  )
  // Consecutive separators produce empty elements, and str_split is an alias.
  // The nested empty element is QUOTED: DuckDB 2.0.1 answers [a, '', b] for
  // CAST(str_split('a,,b', ',') AS VARCHAR), which is what the feat/struct-type merge's
  // nested_string_text supplies. Before that merge the renderer wrote an empty list element
  // bare, and this snapshot recorded [a, , b] -- a rendering this engine invented, not the
  // oracle's. The assertion is unchanged in strength: it is still the exact text DuckDB prints.
  inspect(
    string_split_run(db, "select str_split('a,,b', ',')"),
    content="[a, '', b]",
  )
  inspect(
    string_split_run(db, "select typeof(string_split('abc', 'b'))"),
    content="VARCHAR[]",
  )
  // The corpus step: an unknown escape stays literal, so the separator is not found.
  inspect(
    string_split_run(db, "select string_split('aäb', 'a\\C')"),
    content="[aäb]",
  )
}
