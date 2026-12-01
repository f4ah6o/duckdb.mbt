///|
test "differential: P1 corpus matches native DuckDB" {
  // The engine is pinned to the primary lane (DuckDB 2.x). CI also exercises 1.5.x, where a
  // few behaviours differ in DuckDB itself; those are classified as VERSION_DIFFERENCE and
  // stay visible instead of being silently skipped or silently accepted.
  let major = match oracle_major_version() {
    Ok(value) => value
    Err(message) => fail("could not read the oracle version: " + message)
  }
  let primary_lane = major >= 2
  let mut matched = 0
  let mut unsupported = 0
  let mut version_differences = 0
  let mut expected_total = 0
  for case in @differential.p1_corpus() {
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
    // A column whose type the engine cannot name yet (HUGEINT, DECIMAL) cannot be compared
    // exactly. Counted as UNSUPPORTED, never as a pass -- see P0 item 2.
    if oracle.type_names.contains("UNKNOWN") {
      unsupported = unsupported + 1
      continue
    }
    let db = @engine.Database::new()
    // Setup is state establishment, not an assertion: some cases deliberately include a
    // statement that must fail (a rejected insert has to leave the table unchanged).
    for statement in case.setup {
      ignore(db.execute(statement))
    }
    // A failure is an observation too: the comparator then checks that both engines
    // classify it the same way, instead of this test pretending the engine succeeded.
    let candidate = @differential.observation_from_engine_result(
      db.execute(case.query),
    )
    let policy : @differential.ComparisonPolicy = {
      ordering: case.ordering,
      compare_types: false,
      compare_names: false,
    }
    match @differential.compare(oracle, candidate, policy) {
      @differential.Verdict::Match => matched = matched + 1
      @differential.Verdict::Mismatch(m) =>
        if !primary_lane && case.version_dependent {
          version_differences = version_differences + 1
          println("VERSION_DIFFERENCE " + m.report(case.id))
        } else {
          fail(m.report(case.id))
        }
      @differential.Verdict::Unsupported(feature~) =>
        fail("case '" + case.id + "': " + feature)
    }
  }
  // Guards: a corpus that verifies nothing must not look like success.
  inspect(expected_total, content="58")
  inspect(matched + unsupported + version_differences, content="58")
  inspect(unsupported, content="3")
  inspect(version_differences, content=if primary_lane { "0" } else { "1" })
  inspect(matched, content=if primary_lane { "55" } else { "54" })
}
