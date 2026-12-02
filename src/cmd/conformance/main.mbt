///|
/// Print the recorded-corpus counters as one machine-readable line.
///
/// Format: `CONFORMANCE total=<n> pass=<n> unsupported=<n> fail=<n>`
///
/// The target name is not printed: the script that invokes this already knows which target
/// it asked for, and guessing it inside the program would be one more thing to get wrong.
fn main {
  let counts = @differential.evaluate_recorded_corpus()
  println(
    "CONFORMANCE total=" +
    counts.total.to_string() +
    " pass=" +
    counts.matched.to_string() +
    " unsupported=" +
    counts.unsupported.to_string() +
    " fail=" +
    counts.failed.to_string(),
  )
  for entry in counts.mismatches {
    let (id, report) = entry
    println("MISMATCH " + id + ": " + report)
  }
  // SQLLogicTest: DuckDB's own test files, ingested. Printed separately from the recorded
  // corpus because they measure different things -- one is a denominator this project chose,
  // the other is not -- and the dashboard must show both.
  let report = @differential.SltReport::new()
  let files = @differential.slt_files()
  for file in files {
    // Per-file deltas, printed as data. The counters only ever increase, so the difference
    // around one file is that file's own classification; the corpus is run once, not twice.
    // `scripts/slt_expectations.mjs --record` turns these lines into the committed per-file
    // expectations that `slt_wbtest.mbt` pins, so a count change is attributed to a file
    // instead of to one aggregate number.
    let before_pass = report.passed
    let before_mismatch = report.mismatched
    let before_unsupported = report.unsupported
    let before_skip = report.skipped
    @differential.run_slt_file(file, report)
    println(
      "SLTFILE\t" +
      file.name +
      "\t" +
      (report.passed - before_pass).to_string() +
      "\t" +
      (report.mismatched - before_mismatch).to_string() +
      "\t" +
      (report.unsupported - before_unsupported).to_string() +
      "\t" +
      (report.skipped - before_skip).to_string(),
    )
  }
  println("SLTCORPUS files=" + files.length().to_string())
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
  // A bare skip count hides its contents. Printing the reasons turns 128 into named buckets,
  // which is how the 80-step parse bucket turned out to be one missing AST node.
  for entry in report.skip_reasons {
    let (reason, count) = entry
    println("SKIPREASON " + count.to_string() + "  " + reason)
  }
  // One line per refused feature, with a representative statement: the input to an
  // auto-generated task list rather than a bare count.
  for entry in report.features {
    let (feature, count) = entry
    let sample = match report.feature_samples.get(feature) {
      Some(value) => value
      None => ""
    }
    println("SLTFEATURE " + feature + " " + count.to_string() + " " + sample)
  }
  // The same refusals as structured rows: feature, file, statement. `unsupported_report.mjs`
  // turns these into the machine-readable backlog and the per-feature case list, so a refusal
  // is data attached to a root cause rather than one line of prose.
  for refusal in report.refusals {
    println(
      "SLTREFUSAL\t" +
      refusal.feature +
      "\t" +
      refusal.file +
      "\t" +
      refusal.sql.replace_all(old="\t", new=" "),
    )
  }
}
