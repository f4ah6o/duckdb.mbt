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
  // test files say 80 of 173 judged. The gap is the honest measure of what is not implemented,
  // and any change to it has to be deliberate. The move from 58/154 to 65/161 was the sequence
  // work. The move from 65/161 (pass 65, mismatch 4, unsupported 92, skip 96) to 75/173 (pass
  // 75, mismatch 4, unsupported 94, skip 84) is the INTERVAL increment: the interval table, its
  // inserts and the PostgreSQL text forms now pass; two `AVG(INTERVAL)` queries are judged and
  // refused explicitly instead of being skipped behind a diverged setup; and the remaining nine
  // skips are the temporal-range CTAS (`CREATE OR REPLACE TABLE ... range(DATE, DATE, INTERVAL)`
  // with TIMETZ later in the same file), not the INTERVAL type itself.
  //
  // The move to 80/173 (pass 80, mismatch 4, unsupported 89, skip 84) is `approx_quantile(x, p)`
  // plus a bind-time `typeof`: the five steps of approx_quantile_decimal_scalar.test that do not
  // also ask for a LIST now pass, and the sixth is refused by name
  // (`approx_quantile with a list of percentiles`) instead of as "unexpected character '['".
  // Mismatch is unchanged at 4, so nothing that used to pass regressed. Five steps left the
  // `scalar function` bucket (71 -> 66 here; 65 -> 60 on main before the parent commit's
  // timestamp fix). It reads 66 rather than 60 because the parent commit's timestamp-fraction
  // fix moved six `equi_width_bins(timestamp ...)` steps into it from four parse buckets. See
  // docs/HANDOFF.md for the exact-quantile deviation.
  inspect(
    report.passed,
    content=(
      #|80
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
      #|89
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
