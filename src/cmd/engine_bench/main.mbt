///|
/// Benchmark the Pure engine's query path at several scales.
///
/// Usage: `moon run src/cmd/engine_bench --target js -- [scale]`
///
/// Prints one machine-readable line per measurement:
///   `BENCH <case> rows=<n> us=<microseconds>`
///
/// A separate harness turns those lines into a committed baseline. Keeping this command dumb
/// -- no JSON, no file writing -- is deliberate: it must run identically on js, wasm-gc, wasm,
/// and native, none of which share a filesystem.
///
/// The sort series is intentionally small. ORDER BY is currently an insertion sort, so it is
/// O(n^2); the point of the 500/1000/2000/4000 ladder is to show that curve, not to survive a
/// large n.

///|
/// Build a table of `rows` rows with two integer columns.
fn load_rows(db : @engine.Database, rows : Int32) -> Unit raise {
  execute(db, "create table t (a integer, b integer)")
  // One INSERT with many tuples: the engine materialises every statement, so batching keeps
  // the load cost from dominating the measurement.
  let batch = 500
  let mut start = 0
  while start < rows {
    let stop = if start + batch < rows { start + batch } else { rows }
    let mut values = ""
    for i = start; i < stop; i = i + 1 {
      if i > start {
        values = values + ", "
      }
      values = values + "(" + i.to_string() + ", " + (i % 97).to_string() + ")"
    }
    execute(db, "insert into t values " + values)
    start = stop
  }
}

///|
/// Execute a statement and ignore its result, failing loudly on error.
fn execute(db : @engine.Database, sql : String) -> Unit raise {
  match db.execute(sql) {
    Ok(_) => ()
    Err(error) => fail(sql + " failed: " + error.message())
  }
}

///|
/// Time one statement and print the measurement.
fn measure(
  db : @engine.Database,
  name : String,
  rows : Int32,
  sql : String,
) -> Unit raise {
  let start = @bench.monotonic_clock_start()
  execute(db, sql)
  let elapsed = @bench.monotonic_clock_end(start)
  println(
    "BENCH " + name + " rows=" + rows.to_string() + " us=" + elapsed.to_string(),
  )
}

///|
fn main {
  let scan_scales : Array[Int32] = [1000, 10000, 100000]
  for rows in scan_scales {
    let db = @engine.Database::new()
    let start = @bench.monotonic_clock_start()
    load_rows(db, rows)
    let load = @bench.monotonic_clock_end(start)
    println("BENCH load rows=" + rows.to_string() + " us=" + load.to_string())
    measure(db, "scan_count", rows, "select count(*) as n from t")
    measure(
      db, "filter_count", rows, "select count(*) as n from t where a % 3 = 0",
    )
    measure(
      db, "filter_gt", rows, "select count(*) as n from t where a > 50000",
    )
    measure(db, "full_projection", rows, "select a from t")
    measure(db, "full_sum", rows, "select sum(a) as s from t")
    measure(
      db, "filter_mod", rows, "select count(*) as n from t where a % 3 = 0",
    )
    measure(db, "aggregate", rows, "select b, count(*) as n from t group by b")
    // `count(*)` has no argument, so it cannot show the cost of evaluating one per group.
    measure(
      db, "aggregate_sum", rows, "select b, sum(a) as s from t group by b",
    )
    measure(
      db, "aggregate_avg", rows, "select b, avg(a) as m from t group by b",
    )
    measure(
      db, "aggregate_min", rows, "select b, min(a) as m from t group by b",
    )
    measure(db, "limit_10", rows, "select a from t limit 10")
    measure(
      db, "filter_limit", rows, "select a from t where a % 3 = 0 limit 10",
    )
  }
  // Time to first chunk: impossible to measure before the pull-based path existed, because
  // every result was materialised in full before the first row was returned.
  let streaming_db = @engine.Database::new()
  load_rows(streaming_db, 100000)
  match streaming_db.stream("select a from t limit 10") {
    Ok(stream) => {
      let start = @bench.monotonic_clock_start()
      match stream.next_chunk() {
        Some(_) => ()
        None => ()
      }
      let elapsed = @bench.monotonic_clock_end(start)
      println("BENCH time_to_first_chunk rows=100000 us=" + elapsed.to_string())
    }
    Err(error) =>
      println("BENCH stream_refused rows=100000 us=0 err=" + error.message())
  }
  let sort_scales : Array[Int32] = [500, 1000, 2000, 4000, 8000, 16000, 32000]
  for rows in sort_scales {
    let db = @engine.Database::new()
    load_rows(db, rows)
    // Ascending input is insertion sort's *best* case (already ordered), so it would hide the
    // very curve this ladder exists to show. The descending variant is its worst case.
    measure(db, "order_by_sorted_input", rows, "select a from t order by a")
    measure(db, "order_by_reversed", rows, "select a from t order by a desc")
  }
}
