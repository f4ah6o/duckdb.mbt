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
}
