///|
/// The ingested SQLLogicTest files run against the engine, and every step lands in exactly one
/// bucket.
///
/// The point of ingesting DuckDB's own dialect is that the compatibility ratio stops being
/// something this project chose. The step count is asserted so a silently dropped file cannot
/// improve the ratio.
test "sqllogictest: ingested files are classified" {
  let report = SltReport::new()
  for file in slt_files() {
    run_slt_file(file, report)
  }
  let total = report.passed +
    report.mismatched +
    report.unsupported +
    report.skipped
  println(
    "SLTCOUNTS total=" +
    total.to_string() +
    " pass=" +
    report.passed.to_string() +
    " mismatch=" +
    report.mismatched.to_string() +
    " unsupported=" +
    report.unsupported.to_string() +
    " skip=" +
    report.skipped.to_string(),
  )
  for sample in report.samples {
    println("SLTMISMATCH " + sample)
  }
  // Guards. These numbers are the point: the hand-written corpus says 61/61, and DuckDB's own
  // test files say 65 of 161 judged. The gap is the honest measure of what is not implemented,
  // and any change to it has to be deliberate. The move from 58/154 to 65/161 is the sequence
  // work: `CREATE SEQUENCE` now passes and stops diverging, which makes the steps after it
  // judgeable until the next unimplemented statement (an INTERVAL column type).
  inspect(
    report.passed,
    content=(
      #|65
    ),
  )
  inspect(
    report.mismatched,
    content=(
      #|4
    ),
  )
  inspect(
    report.unsupported,
    content=(
      #|92
    ),
  )
  inspect(
    report.skipped,
    content=(
      #|96
    ),
  )
  println(
    "SQLLOGICTEST judged=" +
    report.judged().to_string() +
    " pass=" +
    report.passed.to_string() +
    " mismatch=" +
    report.mismatched.to_string() +
    " unsupported=" +
    report.unsupported.to_string() +
    " skip=" +
    report.skipped.to_string(),
  )
  let features : Array[String] = []
  for entry in report.features {
    features.push(entry.0 + "=" + entry.1.to_string())
  }
  features.sort()
  println("SQLLOGICTEST features: " + features.join(", "))
}
