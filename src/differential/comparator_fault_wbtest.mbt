///|
/// An observation assembled by hand, so a test can corrupt exactly one aspect of it.
fn fault_obs(
  names : Array[String],
  types : Array[String],
  rows : Array[Array[@engine.Scalar]],
) -> Observation {
  { names, types: [], type_names: types, rows, error: None, }
}

///|
/// Assert the comparator reports a mismatch, i.e. that it would catch this fault.
fn fault_expect_mismatch(
  expected : Observation,
  actual : Observation,
  what : String,
) -> Unit raise {
  match compare(expected, actual, ComparisonPolicy::default()) {
    Mismatch(_) => ()
    Match => fail(what + " was accepted; the comparator cannot detect it")
    Unsupported(feature~) =>
      fail(
        what +
        " was skipped as unsupported (" +
        feature +
        ") instead of failing",
      )
  }
}

///|
/// Assert the comparator accepts two identical observations.
///
/// Without this the fault tests could all pass on a comparator that rejects everything.
fn fault_expect_match(
  expected : Observation,
  actual : Observation,
  what : String,
) -> Unit raise {
  match compare(expected, actual, ComparisonPolicy::default()) {
    Match => ()
    Mismatch(problem) => fail(what + " was rejected: " + problem.reason)
    Unsupported(feature~) => fail(what + " was unsupported: " + feature)
  }
}

///|
/// A control: the honest case must still compare equal.
test "fault injection: identical observations match" {
  let a = fault_obs(["n"], [], [[@engine.Scalar::Int(1L)]])
  fault_expect_match(a, a, "an identical observation")
}

///|
/// A wrong integer width must not pass just because the value renders the same.
test "fault injection: wrong integer type fails" {
  fault_expect_mismatch(
    fault_obs(["a"], ["INTEGER"], [[@engine.Scalar::Int(1L)]]),
    fault_obs(["a"], ["BIGINT"], [[@engine.Scalar::Int(1L)]]),
    "INTEGER reported as BIGINT",
  )
}

///|
/// Exact decimal versus floating point: the classic "same value, different meaning".
test "fault injection: decimal replaced by double fails" {
  fault_expect_mismatch(
    fault_obs(["a"], ["DECIMAL(2,1)"], [
      [@engine.Scalar::decimal_of_text("25", 1)],
    ]),
    fault_obs(["a"], ["DOUBLE"], [[@engine.Scalar::Double(2.5)]]),
    "DECIMAL(2,1) reported as DOUBLE",
  )
}

///|
/// Precision loss: the same real number held at two different scales.
test "fault injection: decimal precision loss fails" {
  fault_expect_mismatch(
    fault_obs(["a"], ["DECIMAL(3,2)"], [
      [@engine.Scalar::decimal_of_text("250", 2)],
    ]),
    fault_obs(["a"], ["DECIMAL(2,1)"], [
      [@engine.Scalar::decimal_of_text("25", 1)],
    ]),
    "a scale-2 value reported at scale 1",
  )
}

///|
/// A missing or extra column must fail even when the shared columns agree.
test "fault injection: column count differs fails" {
  fault_expect_mismatch(
    fault_obs(["a", "b"], ["INTEGER", "INTEGER"], [
      [@engine.Scalar::Int(1L), @engine.Scalar::Int(2L)],
    ]),
    fault_obs(["a"], ["INTEGER"], [[@engine.Scalar::Int(1L)]]),
    "a dropped column",
  )
}

///|
/// NULL is not zero, and not the empty string.
test "fault injection: NULL replaced by zero fails" {
  fault_expect_mismatch(
    fault_obs(["a"], ["INTEGER"], [[@engine.Scalar::Null]]),
    fault_obs(["a"], ["INTEGER"], [[@engine.Scalar::Int(0L)]]),
    "NULL reported as 0",
  )
}

///|
/// Duplicate rows must not cancel out: [1,1] is not [1,2].
test "fault injection: duplicate rows fail" {
  let policy : ComparisonPolicy = {
    ordering: Unordered,
    compare_types: true,
    compare_names: true,
  }
  let expected = fault_obs(["a"], ["INTEGER"], [
    [@engine.Scalar::Int(1L)],
    [@engine.Scalar::Int(1L)],
  ])
  let actual = fault_obs(["a"], ["INTEGER"], [
    [@engine.Scalar::Int(1L)],
    [@engine.Scalar::Int(2L)],
  ])
  match compare(expected, actual, policy) {
    Mismatch(_) => ()
    Match => fail("a duplicated row was accepted as an equal multiset")
    Unsupported(feature~) => fail("unexpected unsupported: " + feature)
  }
}

///|
/// Under an ordered policy, a reordering is a mismatch.
test "fault injection: row order fails when ordered" {
  fault_expect_mismatch(
    fault_obs(["a"], ["INTEGER"], [
      [@engine.Scalar::Int(1L)],
      [@engine.Scalar::Int(2L)],
    ]),
    fault_obs(["a"], ["INTEGER"], [
      [@engine.Scalar::Int(2L)],
      [@engine.Scalar::Int(1L)],
    ]),
    "a reordered result",
  )
}

///|
/// Errors compare by class, so a differently classified failure must fail.
test "fault injection: wrong error category fails" {
  let expected : Observation = {
    names: [],
    types: [],
    type_names: [],
    rows: [],
    error: Some(@engine.ErrorCategory::Conversion),
  }
  let actual : Observation = {
    names: [],
    types: [],
    type_names: [],
    rows: [],
    error: Some(@engine.ErrorCategory::Binder),
  }
  fault_expect_mismatch(
    expected, actual, "a conversion error reported as a binder error",
  )
}

///|
/// The per-statement comparison must also be proven to fail.
test "fault injection: setup outcome differences fail" {
  let succeeded : Array[StepOutcome] = [Succeeded, Succeeded]
  let rejected : Array[StepOutcome] = [
    Succeeded,
    Failed(@engine.ErrorCategory::Conversion),
  ]
  match compare_setup_outcomes(succeeded, rejected) {
    None => fail("a statement that failed was accepted as having succeeded")
    Some(_) => ()
  }
  match compare_setup_outcomes(succeeded, [Succeeded]) {
    None => fail("a missing setup statement was accepted")
    Some(_) => ()
  }
  match compare_setup_outcomes(succeeded, succeeded) {
    None => ()
    Some(problem) => fail("identical setup outcomes were rejected: " + problem)
  }
}
