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
  // test files say 75 of 173 judged. The gap is the honest measure of what is not implemented,
  // and any change to it has to be deliberate. The move from 58/154 to 65/161 was the sequence
  // work. The move from 65/161 (pass 65, mismatch 4, unsupported 92, skip 96) to 75/173 (pass
  // 75, mismatch 4, unsupported 94, skip 84) is the INTERVAL increment: the interval table, its
  // inserts and the PostgreSQL text forms now pass; two `AVG(INTERVAL)` queries are judged and
  // refused explicitly instead of being skipped behind a diverged setup; and the remaining nine
  // skips are the temporal-range CTAS (`CREATE OR REPLACE TABLE ... range(DATE, DATE, INTERVAL)`
  // with TIMETZ later in the same file), not the INTERVAL type itself.
  inspect(
    report.passed,
    content=(
      #|75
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
      #|94
    ),
  )
  inspect(
    report.skipped,
    content=(
      #|84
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
