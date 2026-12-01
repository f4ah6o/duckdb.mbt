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
    // Setup statements are observations too. A statement that is meant to fail must fail on
    // both engines, and with the same error class -- otherwise "the table is unchanged for
    // the wrong reason" would pass, and a rejected statement that unexpectedly succeeded
    // would leave a different database behind than the oracle's.
    let engine_outcomes : Array[StepOutcome] = []
    for statement in case.setup {
      match db.execute(statement) {
        Ok(_) => engine_outcomes.push(StepOutcome::Succeeded)
        Err(error) =>
          engine_outcomes.push(StepOutcome::Failed(error.category()))
      }
    }
    match compare_setup_outcomes(expected.setup_outcomes, engine_outcomes) {
      Some(problem) => {
        failed = failed + 1
        mismatches.push((case.id, problem))
        continue
      }
      None => ()
    }
    let candidate = observation_from_engine_result(db.execute(case.query))
    let oracle : Observation = {
      names: expected.names,
      types: [],
      type_names: expected.types,
      rows: expected.rows,
      error: expected.error,
    }
    let policy = {
      ordering: case.ordering,
      compare_types: true,
      compare_names: true,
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

///|
/// Human-readable form of one setup outcome, for mismatch reports.
fn step_outcome_name(outcome : StepOutcome) -> String {
  match outcome {
    Succeeded => "succeeded"
    Failed(category) => "failed with " + category.name()
  }
}

///|
/// Compare the outcome of each setup statement, returning the first disagreement.
///
/// Separate from the corpus runner so the fault-injection tests can drive it directly: a
/// comparison that is only ever observed to pass is not evidence of anything.
pub fn compare_setup_outcomes(
  expected : Array[StepOutcome],
  actual : Array[StepOutcome],
) -> String? {
  if expected.length() != actual.length() {
    return Some(
      "setup statement count: expected " +
      expected.length().to_string() +
      ", executed " +
      actual.length().to_string(),
    )
  }
  for i = 0; i < expected.length(); i = i + 1 {
    if expected[i] != actual[i] {
      return Some(
        "setup statement " +
        (i + 1).to_string() +
        ": expected " +
        step_outcome_name(expected[i]) +
        ", actual " +
        step_outcome_name(actual[i]),
      )
    }
  }
  None
}
