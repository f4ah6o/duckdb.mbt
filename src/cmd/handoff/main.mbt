///|
/// Render a result the way DuckDB's `-list` mode does: cells separated by `|`, rows by a
/// newline, SQL NULL as `NULL`, and DOUBLE/FLOAT display text from the engine's own
/// DuckDB-compatible renderer rather than MoonBit's default.
fn render(output : @engine.QueryOutput) -> String {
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
  rows.join("\n")
}

///|
/// Execute each argument as one SQL statement and print its rows.
///
/// One argument per statement keeps the shell out of the contract: the checker passes the
/// comment-stripped text directly, so no quoting rule can turn a valid script into a
/// different query.
fn main {
  let db = @engine.Database::new()
  let args = @env.args()
  // The first entry is the executable path, as in C's argv[0].
  for i = 1; i < args.length(); i = i + 1 {
    let sql = args[i]
    if sql.length() == 0 || sql.has_prefix("--") {
      continue
    }
    match db.execute(sql) {
      Ok(output) => {
        let text = render(output)
        if text.length() > 0 {
          println(text)
        }
      }
      Err(error) =>
        // A refusal is a result the checker can compare: it is never silently empty, and the
        // category is printed so a wrong refusal is distinguishable from a wrong value.
        println(
          "ERROR [" +
          error.category().name() +
          "] " +
          error.message().replace_all(old="\n", new=" "),
        )
    }
  }
}
