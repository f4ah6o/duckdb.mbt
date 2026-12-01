///|
/// One differential case: an initial state, one query, and a comparison policy.
pub struct DiffCase {
  id : String
  setup : Array[String]
  query : String
  ordering : Ordering
}

///|
/// A case with no setup statements.
fn case_of(id : String, query : String) -> DiffCase {
  { id, setup: [], query, ordering: Ordered, }
}

///|
/// The P1 corpus.
///
/// Kept in source rather than read from disk so the suite runs on every target without
/// file I/O. `tests/differential/cases.json` is the reviewable copy; issue 0004 makes the
/// two share one generated artifact.
fn p1_corpus() -> Array[DiffCase] {
  [
    case_of("select_literal", "select 1 as a, 2 + 3 * 4 as b, 10 / 4 as c"),
    case_of(
      "values_where", "select id, label from (values (1, 'a'), (2, NULL), (3, 'c')) as t(id, label) where id >= 2",
    ),
    case_of("null_and_false", "select null and false as a"),
    case_of("null_and_true", "select null and true as a"),
    case_of("null_eq_null", "select null = null as a"),
    case_of("null_is_null", "select null is null as a"),
    case_of("null_is_not_null", "select null is not null as a"),
    case_of("true_or_null", "select true or null as a"),
    case_of("not_null", "select not null as a"),
    case_of("cast_varchar_bigint", "select cast('42' as bigint) as a"),
    case_of("cast_double_integer", "select cast(2.9 as integer) as a"),
    case_of("cast_negative_rounding", "select cast(-2.5 as integer) as a"),
    case_of("compare_int_double", "select 1 < 2.5 as a"),
    // DuckDB types the 2.5 literal as DECIMAL(2,1); the comparator cannot represent a
    // DECIMAL exactly yet, so this case must land in UNSUPPORTED, not in PASS.
    case_of("decimal_literal_column", "select 2.5 as b"),
    case_of("division_by_zero", "select 1 / 0 as a"),
    case_of("modulo_by_zero", "select 1 % 0 as a"),
    case_of(
      "limit_two", "select * from (values (1), (2), (3), (4)) as t(x) limit 2",
    ),
    case_of(
      "limit_offset", "select * from (values (1), (2), (3), (4)) as t(x) limit 2 offset 1",
    ),
    {
      id: "table_create_insert_select",
      setup: [
        "create table t (id integer, name varchar)", "insert into t values (1, 'one'), (2, 'two')",
      ],
      query: "select id, name from t where id > 1",
      ordering: Ordered,
    },
  ]
}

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
