///|
/// Find the recorded oracle observation for a case id.
fn find_recorded(cases : Array[RecordedCase], id : String) -> RecordedCase? {
  for case in cases {
    if case.id == id {
      return Some(case)
    }
  }
  None
}

///|
/// Compare the engine against the recorded oracle on this target.
///
/// This is the cross-target half of the differential mechanism: native compares live
/// against DuckDB, and every other target compares against the same committed
/// observations, so "it matches on native" and "it matches in the browser" are statements
/// about one corpus.
test "recorded snapshots: engine matches the pinned oracle on every target" {
  let recorded = recorded_cases()
  let mut total = 0
  let mut matched = 0
  let mut unsupported = 0
  for case in p1_corpus() {
    total = total + 1
    let expected = match find_recorded(recorded, case.id) {
      Some(value) => value
      None => fail("no recorded oracle observation for case '" + case.id + "'")
    }
    match expected.unsupported {
      Some(_) => {
        // The recording cannot represent this answer exactly, so the case is UNSUPPORTED.
        // Counting it as a pass would be a lie about compatibility.
        unsupported = unsupported + 1
        continue
      }
      None => ()
    }
    let db = @engine.Database::new()
    for statement in case.setup {
      match db.execute(statement) {
        Ok(_) => ()
        Err(error) =>
          fail("case '" + case.id + "': setup failed: " + error.message())
      }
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
      Mismatch(m) => fail(m.report(case.id))
      Unsupported(feature~) => fail("case '" + case.id + "': " + feature)
    }
  }
  // Guards: a snapshot file that recorded nothing must not look like success.
  inspect(total, content="19")
  inspect(matched, content="18")
  inspect(unsupported, content="1")
}
