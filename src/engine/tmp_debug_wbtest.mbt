///|
test "debug corpus A" {
  let db = Database::new()
  let sql = "SELECT CASE WHEN a IS NULL THEN 'NULL' WHEN isfinite(a) THEN 'finite' ELSE a::VARCHAR END AS kind, count(*), min(i), max(i)\nFROM (\n\tSELECT i, avg(ts) OVER (ORDER BY i ROWS BETWEEN 80 PRECEDING AND CURRENT ROW) AS a\n\tFROM (SELECT i, CASE WHEN i = 50 THEN 'infinity'::TIMESTAMP WHEN i = 120 THEN '-infinity'::TIMESTAMP ELSE TIMESTAMP '2000-01-01' + INTERVAL (i) HOUR END AS ts FROM range(200) t(i))\n)\nGROUP BY kind ORDER BY min(i);"
  match db.execute(sql) {
    Ok(output) => {
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_duckdb_string())
          }
          println("ROW " + cells.join("|"))
        }
      }
      println(
        "TYPES " +
        output.chunks
        .map(fn(ch) {
          ch.columns.map(fn(col) { col.logical_type.sql_name() }).join(",")
        })
        .join(";"),
      )
    }
    Err(error) =>
      println("ERR[" + error.category().name() + "] " + error.message())
  }
}
