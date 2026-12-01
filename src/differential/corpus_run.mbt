///|
/// Aggregate outcome of running the recorded corpus on one target.
pub(all) struct CorpusCounts {
  /// Number of corpus cases considered.
  total : Int32
  /// Cases whose observations matched the recorded oracle exactly.
  matched : Int32
  /// Cases the recording cannot represent exactly (for example DECIMAL).
  unsupported : Int32
  /// Cases that disagreed with the recorded oracle.
  failed : Int32
  /// `(case id, report)` for each disagreement.
  mismatches : Array[(String, String)]
}

///|
/// Look up the recorded observation for a case.
fn recorded_for(cases : Array[RecordedCase], id : String) -> RecordedCase? {
  for case in cases {
    if case.id == id {
      return Some(case)
    }
  }
  None
}

///|
/// Run the corpus against the committed oracle observations on this target.
///
/// This is the single definition of "what the recorded corpus means". The test asserts on
/// it and the conformance generator prints it, so the dashboard cannot drift from the
/// tests that protect it.
pub fn evaluate_recorded_corpus() -> CorpusCounts {
  let recorded = recorded_cases()
  let mut total = 0
  let mut matched = 0
  let mut unsupported = 0
  let mut failed = 0
  let mismatches : Array[(String, String)] = []
  for case in p1_corpus() {
    total = total + 1
    match recorded_for(recorded, case.id) {
      None => {
        failed = failed + 1
        mismatches.push((case.id, "no recorded oracle observation"))
        continue
      }
      Some(expected) =>
        match expected.unsupported {
          Some(_) => {
            unsupported = unsupported + 1
            continue
          }
          None => ()
        }
    }
    let expected = recorded_for(recorded, case.id).unwrap()
    let db = @engine.Database::new()
    let mut setup_failed = false
    for statement in case.setup {
      match db.execute(statement) {
        Ok(_) => ()
        Err(error) => {
          failed = failed + 1
          mismatches.push((case.id, "setup failed: " + error.message()))
          setup_failed = true
        }
      }
      if setup_failed {
        break
      }
    }
    if setup_failed {
      continue
    }
    let candidate = observation_from_engine_result(db.execute(case.query))
    let oracle : Observation = {
      names: expected.names,
      types: [],
      rows: expected.rows,
      error: expected.error,
    }
    let policy = {
      ordering: case.ordering,
      compare_types: false,
      compare_names: false,
    }
    match compare(oracle, candidate, policy) {
      Match => matched = matched + 1
      Mismatch(problem) => {
        failed = failed + 1
        mismatches.push((case.id, problem.report(case.id)))
      }
      Unsupported(feature~) => {
        failed = failed + 1
        mismatches.push((case.id, "unsupported: " + feature))
      }
    }
  }
  { total, matched, unsupported, failed, mismatches, }
}
