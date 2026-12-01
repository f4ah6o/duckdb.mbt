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
  inspect(counts.total, content="46")
  inspect(counts.matched, content="45")
  inspect(counts.unsupported, content="1")
  inspect(counts.failed, content="0")
}
