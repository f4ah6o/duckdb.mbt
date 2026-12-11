///|
fn stage3() -> Unit raise @engine.EngineError {
  let db = @engine.Database::new()
  let rows = 65536
  db.execute("create table t (a integer, b integer)").unwrap() |> ignore
  let tuples = Array::make(128, "(1,5),(-3,2),(null,4),(7,-3)")
  let insert = "insert into t values " + tuples.join(",")
  for _ in 0..<(rows / 512) {
    db.execute(insert).unwrap() |> ignore
  }
  let cases : Array[(String, String, Array[Int64?])] = [
    ("projection", "select a + b from t", [Some(6), Some(-1), None, Some(4)]),
    ("where", "select a from t where a + b >= 4", [Some(1), Some(7)]),
  ]
  for (name, sql, expected) in cases {
    let count_expected = rows / 4 * expected.length()
    for mode in ["execute", "stream"] {
      // 結果を最後まで検証するが、そのコストは計測に含めない。
      let mut checked = 0
      fn check_chunk(chunk : @engine.Chunk) -> Unit {
        for row in 0..<chunk.row_count {
          let value = match chunk.value_at(row, 0) {
            Int(n) => Some(n)
            Null => None
            _ => abort("unexpected stage3 type")
          }
          guard value == expected[checked % expected.length()] else {
            abort("unexpected stage3 value: \{name}/\{mode} row \{checked}")
          }
          checked += 1
        }
      }
      if mode == "stream" {
        let stream = db.stream(sql).unwrap()
        while stream.next_chunk() is Some(chunk) {
          check_chunk(chunk)
        }
      } else {
        for chunk in db.execute(sql).unwrap().chunks {
          check_chunk(chunk)
        }
      }
      guard checked == count_expected else { abort("stage3 sanity count") }
      for rep in 0..<10 {
        let start = @bench.monotonic_clock_start()
        let mut count = 0
        if mode == "stream" {
          let stream = db.stream(sql).unwrap()
          while stream.next_chunk() is Some(chunk) {
            count += chunk.row_count
          }
        } else {
          for chunk in db.execute(sql).unwrap().chunks {
            count += chunk.row_count
          }
        }
        let us = @bench.monotonic_clock_end(start)
        guard count == count_expected else { abort("stage3 timed count") }
        if rep >= 3 {
          println(
            "BENCH \{name} mode=\{mode} rows=\{rows} sample=\{rep - 2} us=\{us}",
          )
        }
      }
    }
  }
}
