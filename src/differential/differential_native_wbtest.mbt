///|
test "differential: P1 corpus matches native DuckDB" {
  let mut matched = 0
  let mut unsupported = 0
  let mut expected_total = 0
  for case in p1_corpus() {
    expected_total = expected_total + 1
    let oracle = match observe_duckdb(case.setup, case.query) {
      Ok(observation) => observation
      Err(message) =>
        if message.has_prefix("UNSUPPORTED:") {
          // A DECIMAL-valued column today. Counted as UNSUPPORTED, never as a pass.
          unsupported = unsupported + 1
          continue
        } else {
          fail("case '" + case.id + "': oracle failed: " + message)
        }
    }
    let db = @engine.Database::new()
    for statement in case.setup {
      match db.execute(statement) {
        Ok(_) => ()
        Err(error) =>
          fail("case '" + case.id + "': setup failed: " + error.message())
      }
    }
    // A failure is an observation too: the comparator then checks that both engines
    // classify it the same way, instead of this test pretending the engine succeeded.
    let candidate = observation_from_engine_result(db.execute(case.query))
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
  // Guard against a silently empty run: a corpus that verifies nothing must not pass.
  inspect(expected_total, content="19")
  inspect(matched + unsupported, content="19")
  inspect(unsupported, content="1")
  inspect(matched, content="18")
}
