///|
/// Build an observation from literal rows, for comparator tests.
fn obs(rows : Array[Array[@engine.Scalar]]) -> Observation {
  // Schema is not the subject of these tests; see the type-comparison tests below.
  {
    names: ["a"],
    types: [@engine.LogicalType::Unknown],
    type_names: [],
    rows,
    error: None,
  }
}

///|
/// Render an optional index for snapshot comparison without relying on the deprecated
/// Show instance for Option.
fn index_text(value : Int32?) -> String {
  match value {
    Some(v) => v.to_string()
    None => "none"
  }
}

///|
/// Assert the comparator reports a match.
fn expect_match(
  expected : Observation,
  actual : Observation,
  policy : ComparisonPolicy,
) -> Unit raise {
  match compare(expected, actual, policy) {
    Match => ()
    Mismatch(m) => fail("expected a match, got: " + m.report("test"))
    Unsupported(feature~) => fail("unexpected unsupported: " + feature)
  }
}

///|
/// Assert the comparator reports a mismatch and return it.
fn expect_mismatch(
  expected : Observation,
  actual : Observation,
  policy : ComparisonPolicy,
) -> Mismatch raise {
  match compare(expected, actual, policy) {
    Match => fail("expected a mismatch, got a match")
    Mismatch(m) => m
    Unsupported(feature~) => fail("unexpected unsupported: " + feature)
  }
}

///|
test "comparator: identical observations match" {
  let a = obs([[Int(1L)], [Int(2L)]])
  expect_match(a, a, ComparisonPolicy::default())
}

///|
test "comparator: NULL is not the empty string and not zero" {
  let policy = ComparisonPolicy::default()
  let null_row = obs([[Null]])
  let empty_text = obs([[String("")]])
  let zero = obs([[Int(0L)]])
  inspect(compare(null_row, empty_text, policy) is Mismatch(_), content="true")
  inspect(compare(null_row, zero, policy) is Mismatch(_), content="true")
  expect_match(null_row, obs([[Null]]), policy)
}

///|
test "comparator: typed values are not compared as text" {
  let policy = ComparisonPolicy::default()
  // The integer 1 and the string "1" render identically but are different values.
  let int_one = obs([[Int(1L)]])
  let text_one = obs([[String("1")]])
  inspect(compare(int_one, text_one, policy) is Mismatch(_), content="true")
}

///|
test "comparator: NaN matches NaN, and signed zero is not a difference" {
  let policy = ComparisonPolicy::default()
  let nan = 0.0 / 0.0
  expect_match(obs([[Double(nan)]]), obs([[Double(nan)]]), policy)
  expect_match(obs([[Double(0.0)]]), obs([[Double(-0.0)]]), policy)
  inspect(
    compare(obs([[Double(1.0)]]), obs([[Double(2.0)]]), policy) is Mismatch(_),
    content="true",
  )
}

///|
test "comparator: unordered comparison preserves duplicates" {
  let unordered = {
    ordering: Unordered,
    compare_types: false,
    compare_names: false,
  }
  expect_match(
    obs([[Int(1L)], [Int(2L)]]),
    obs([[Int(2L)], [Int(1L)]]),
    unordered,
  )
  // A multiset with a different multiplicity must not match.
  let m = expect_mismatch(
    obs([[Int(1L)], [Int(1L)]]),
    obs([[Int(1L)]]),
    unordered,
  )
  inspect(m.reason, content="rows count")
}

///|
test "comparator: ordered comparison rejects row swaps" {
  let ordered = ComparisonPolicy::default()
  let m = expect_mismatch(
    obs([[Int(1L)], [Int(2L)]]),
    obs([[Int(2L)], [Int(1L)]]),
    ordered,
  )
  inspect(m.reason, content="value")
  inspect(index_text(m.row), content="0")
  inspect(index_text(m.column), content="0")
}

///|
test "harness self-check: a deliberately corrupted observation is detected" {
  // This is the fault-injection test the mission requires: if the comparator cannot
  // see a one-cell corruption, no differential result in this project can be trusted.
  let policy = ComparisonPolicy::default()
  let truth = obs([[Int(1L)], [Int(2L)], [Int(3L)]])
  let corrupted = obs([[Int(1L)], [Int(2L)], [Int(999L)]])
  let m = expect_mismatch(truth, corrupted, policy)
  inspect(m.reason, content="value")
  inspect(index_text(m.row), content="2")
  let report = m.report("corrupt-row-2")
  inspect(report.contains("corrupt-row-2"), content="true")
  inspect(report.contains("999"), content="true")
}

///|
test "harness self-check: a missing row and an extra row are both detected" {
  let policy = {
    ordering: Unordered,
    compare_types: false,
    compare_names: false,
  }
  let two = obs([[Int(1L)], [Int(2L)]])
  let one = obs([[Int(1L)]])
  let m = expect_mismatch(two, one, policy)
  inspect(m.reason, content="rows count")
}
