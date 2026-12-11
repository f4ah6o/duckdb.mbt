///|
/// moon run src/cmd/vbool_bench --target js --release
/// Warm the plan and runtime before recording seven end-to-end samples.
/// The two predicates are equivalent on all input rows to hold output cost fixed.
fn main {
  let db = @engine.Database::new()
  let rows = 65536
  db.execute("create table t (a boolean, b boolean)").unwrap() |> ignore
  let tuples = Array::make(
    128, "(true,false),(false,true),(null,true),(true,null)",
  )
  let insert = "insert into t values " + tuples.join(",")
  for _ in 0..<(rows / 512) {
    db.execute(insert).unwrap() |> ignore
  }
  for
    (name, predicate) in [
      ("column", "a"),
      ("deep", "(not (not a or (b and not b))) or (a and (b or not b)) or a"),
    ] {
    let sql = "select a from t where " + predicate
    for mode in ["execute", "stream", "reference"] {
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
