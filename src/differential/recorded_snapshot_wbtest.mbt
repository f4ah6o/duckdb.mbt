///|
/// Compare the engine against the recorded oracle on this target.
///
/// This is the cross-target half of the differential mechanism: native compares live
/// against DuckDB, and every other target compares against the same committed
/// observations, so "it matches on native" and "it matches in the browser" are statements
/// about one corpus.
test "recorded snapshots: engine matches the pinned oracle on every target" {
  let counts = evaluate_recorded_corpus()
  if counts.mismatches.length() > 0 {
    let lines : Array[String] = []
    for entry in counts.mismatches {
      let (_, report) = entry
      lines.push(report)
    }
    fail(lines.join("\n"))
  }
  // Guards: a snapshot file that recorded nothing must not look like success.
  //
  // 61 -> 71: ten WINDOW cases were added to the hand-written corpus (partitions, frame bounds
  // and clipping, EXCLUDE CURRENT ROW, FILTER, NULLs inside a frame, empty frames, ties, a
  // whole-partition frame). Their recorded rows were read from pinned libduckdb 2.0.1 through
  // its C API (see tests/differential/recorded/duckdb-2.0.1-cli.json), never from this engine,
  // and every one of them passed on the first run that recorded them. The upstream
  // SQLLogicTest ratio moved separately: pass 184 -> 185, unsupported 7 -> 6.
  inspect(counts.total, content="71")
  inspect(counts.matched, content="71")
  inspect(counts.unsupported, content="0")
  inspect(counts.failed, content="0")
}
