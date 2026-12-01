///|
/// Observe one corpus case with a chosen chunk size.
fn observe_at(case : DiffCase, vector_size : Int32) -> Observation {
  let db = @engine.Database::with_vector_size(vector_size)
  for statement in case.setup {
    ignore(db.execute(statement))
  }
  observation_from_engine_result(db.execute(case.query))
}

///|
/// Assert that two observations agree under the case's policy.
fn expect_same(
  reference : Observation,
  other : Observation,
  case : DiffCase,
  note : String,
) -> Unit raise {
  let policy : ComparisonPolicy = {
    ordering: case.ordering,
    compare_types: false,
    compare_names: false,
  }
  match compare(reference, other, policy) {
    Match => ()
    Mismatch(problem) =>
      fail(note + " changed the answer: " + problem.report(case.id))
    Unsupported(feature~) => fail(case.id + ": " + feature)
  }
}

///|
/// A chunk boundary must never be observable.
///
/// Results are emitted as chunks, so the number of chunks is an implementation detail. If a
/// different partition changed an answer, every chunked operator downstream would be suspect.
test "chunk size does not change any corpus answer" {
  let reference_size = 2048
  let mut checked = 0
  for case in p1_corpus() {
    let reference = observe_at(case, reference_size)
    for size in [1, 3, 7, 64] {
      let other = observe_at(case, size)
      expect_same(reference, other, case, "chunk size " + size.to_string())
      checked = checked + 1
    }
  }
  // The corpus rows are small, so a separate wide relation forces real boundaries.
  inspect(checked > 0, content="true")
}

///|
/// A relation that actually spans many chunks at small sizes.
test "chunk boundaries inside a wide relation are not observable" {
  let pieces : Array[String] = []
  for i = 0; i < 100; i = i + 1 {
    pieces.push("(" + i.to_string() + ", " + (i % 7).to_string() + ")")
  }
  let query = "select x, y from (values " +
    pieces.join(",") +
    ") as t(x, y) where x % 3 <> 0 order by x"
  let case : DiffCase = {
    id: "wide-chunk-boundaries",
    setup: [],
    query,
    ordering: Ordered,
    version_dependent: false,
  }
  let reference = observe_at(case, 1000)
  for size in [1, 2, 3, 17, 64] {
    let other = observe_at(case, size)
    expect_same(reference, other, case, "chunk size " + size.to_string())
  }
  // And the answer must be non-trivial, so the comparison above is not vacuous.
  match reference.rows.length() {
    0 => fail("wide relation produced no rows; the test would be vacuous")
    _ => ()
  }
}
