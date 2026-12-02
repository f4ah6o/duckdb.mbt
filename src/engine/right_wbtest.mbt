///|
/// Run one statement and render its result as canonical text, or its error category.
fn right_run(db : Database, sql : String) -> String {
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
/// RIGHT(string, count), pinned against the DuckDB 2.0.1 node-api oracle.
///
/// It counts Unicode CODE POINTS (so RIGHT('🦆ab', 1) is 'b'), not bytes and not grapheme
/// clusters; RIGHT_GRAPHEME is the separate cluster-counting function. A negative count drops
/// that many leading code points, and INT64_MIN saturates instead of overflowing.
test "right matches DuckDB 2.0.1" {
  let db = Database::new()
  inspect(right_run(db, "select right('abcd', 0)"), content="")
  inspect(right_run(db, "select right('abc', 1)"), content="c")
  inspect(right_run(db, "select right('abc', 2)"), content="bc")
  inspect(right_run(db, "select right('abc', 3)"), content="abc")
  inspect(right_run(db, "select right('abc', 4)"), content="abc")
  // Code points, not grapheme clusters.
  inspect(right_run(db, "select right('🦆ab', 1)"), content="b")
  inspect(right_run(db, "select right('🦆ab', 2)"), content="ab")
  // A negative count drops leading code points.
  inspect(right_run(db, "select right('abc', -1)"), content="bc")
  inspect(right_run(db, "select right('abc', -2)"), content="c")
  inspect(right_run(db, "select right('abc', -3)"), content="")
  inspect(right_run(db, "select right('abc', -4)"), content="")
  // Any NULL argument answers NULL.
  inspect(
    right_run(
      db, "select right(NULL, 0), right('abc', NULL), right(NULL, NULL)",
    ),
    content="NULL | NULL | NULL",
  )
  // INT64_MIN is a legal count and answers the empty string.
  inspect(right_run(db, "select right('a', -9223372036854775808)"), content="")
}
