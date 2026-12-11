///|
/// moon run src/cmd/vbool_bench --target js --release
/// Warm the plan and runtime before recording seven end-to-end samples.
/// The two predicates are equivalent on all input rows to hold output cost fixed.
fn main {
  if @env.args().contains("--stage3") {
    stage3()
    return
  }
  let db = @engine.Database::new()
  let rows = 65536
  let stage2 = @env.args().contains("--stage2")
  let (columns, values, projection, cases, modes) = if stage2 {
    (
      "score integer, enabled boolean",
      "(1,true),(0,false),(null,true),(2,null)",
      "score",
      [
        ("single", "score >= 1"),
        ("mixed", "(enabled and score = 1) or 1 < score"),
      ],
      ["execute", "stream"],
    )
  } else {
    (
      "a boolean, b boolean",
      "(true,false),(false,true),(null,true),(true,null)",
      "a",
      [
        ("column", "a"),
        ("deep", "(not (not a or (b and not b))) or (a and (b or not b)) or a"),
      ],
      ["execute", "stream", "reference"],
    )
  }
  db.execute("create table t (" + columns + ")").unwrap() |> ignore
  let tuples = Array::make(128, values)
  let insert = "insert into t values " + tuples.join(",")
  for _ in 0..<(rows / 512) {
    db.execute(insert).unwrap() |> ignore
  }
  for (name, predicate) in cases {
    let sql = "select " + projection + " from t where " + predicate
    for mode in modes {
      for rep in 0..<10 {
        let start = @bench.monotonic_clock_start()
        let mut count = 0
        if mode == "stream" {
          let stream = db.stream(sql).unwrap()
          while stream.next_chunk() is Some(chunk) {
            count += chunk.row_count
          }
        } else {
          let result = if mode == "reference" {
            db.execute_reference(sql)
          } else {
            db.execute(sql)
          }
          for chunk in result.unwrap().chunks {
            count += chunk.row_count
          }
        }
        let us = @bench.monotonic_clock_end(start)
        guard count == rows / 2 else {
          abort("unexpected result cardinality: \{count}")
        }
        if rep >= 3 {
          println(
            "BENCH \{name} mode=\{mode} rows=\{rows} sample=\{rep - 2} us=\{us}",
          )
        }
      }
    }
  }
}
