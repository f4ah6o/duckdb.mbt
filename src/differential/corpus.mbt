///|
/// One differential case: an initial state, one query, and a comparison policy.
pub(all) struct DiffCase {
  /// Stable identifier, also used in mismatch reports and snapshots.
  id : String
  /// Statements executed before the query on the same connection.
  setup : Array[String]
  /// The query under test.
  query : String
  /// Row ordering rule for the comparison.
  ordering : Ordering
  /// Whether DuckDB's own answer for this case depends on the engine version.
  ///
  /// Such a case is still compared on the primary lane; on another supported lane a
  /// disagreement is reported as VERSION_DIFFERENCE instead of pretending either engine
  /// is wrong.
  version_dependent : Bool
}

///|
/// A case with no setup statements.
fn case_of(id : String, query : String) -> DiffCase {
  { id, setup: [], query, ordering: Ordered, version_dependent: false, }
}

///|
/// A case whose DuckDB answer differs between the 1.x and 2.x lanes.
fn versioned_case(id : String, query : String) -> DiffCase {
  { id, setup: [], query, ordering: Ordered, version_dependent: true, }
}

///|
/// The P1 differential corpus.
///
/// Ungated on purpose: the native oracle test and the recorded-snapshot test must run the
/// exact same cases, otherwise "it passes on native" and "it passes in the browser" would
/// be statements about different corpora.
pub fn p1_corpus() -> Array[DiffCase] {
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
    case_of("division_by_zero", "select 1 / 0 as a"),
    // DuckDB 1.x returns NULL for `1 % 0`; 2.x raises Invalid Input. The engine follows the
    // primary pinned lane (2.x), so a 1.x disagreement is a documented version difference.
    versioned_case("modulo_by_zero", "select 1 % 0 as a"),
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
      version_dependent: false,
    },
    case_of("unary_minus", "select -5 as a, -cast(2.5 as double) as b"),
    case_of("modulo_positive", "select 7 % 3 as a, -7 % 3 as b"),
    case_of("integer_division_parts", "select 10 / 4 as a, 10 % 4 as b"),
    case_of(
      "cast_bool_to_int", "select cast(true as integer) as a, cast(false as integer) as b",
    ),
    case_of("not_and_is_null", "select not true as a, not null as b"),
    case_of(
      "string_ordering", "select 'a' < 'b' as a, 'b' < 'a' as b, 'a' = 'a' as c",
    ),
    case_of(
      "where_not_equal", "select id from (values (1), (2), (3)) as t(id) where id <> 2",
    ),
    case_of("mixed_type_comparison", "select 1 = 1.0 as a, 1 < 1.5 as b"),
    // Precedence, associativity and three-valued logic are where hand-written evaluators
    // go wrong quietly; these pin them against the oracle rather than against intuition.
    case_of(
      "precedence_arithmetic", "select 1 + 2 * 3 as a, (1 + 2) * 3 as b, 10 - 2 - 3 as c",
    ),
    case_of("unary_binary_mix", "select -2 + 3 as a, 2 - -3 as b"),
    case_of(
      "and_or_precedence", "select true or false and false as a, (true or false) and false as b",
    ),
    case_of(
      "where_three_valued", "select x from (values (1), (2)) as t(x) where x > 1 and true",
    ),
    case_of(
      "null_arithmetic", "select cast(null as integer) + 1 as a, cast(null as integer) * 2 as b",
    ),
    case_of(
      "comparison_boundaries", "select 1 < 2 as a, 2 <= 2 as b, 2 >= 3 as c, 1 <> 1 as d",
    ),

    // Ordering semantics that the sort algorithm must preserve: stability on equal keys,
    // composite keys with mixed direction, and explicit NULLS FIRST. Each was recorded from
    // DuckDB rather than asserted from reading the SQL standard.
    case_of(
      "order_by_equal_keys_stable", "select a, b from (values (1, 'x'), (1, 'y'), (2, 'z')) as t(a, b) order by a",
    ),
    case_of(
      "order_by_composite_keys", "select a, b from (values (2, 'y'), (1, 'b'), (1, 'a'), (2, 'x')) as t(a, b) order by a desc, b",
    ),
    case_of(
      "order_by_nulls_first", "select a from (values (2), (null), (1)) as t(a) order by a nulls first",
    ),

    // Error categories. Errors are compared by class, never by message text, so these pin
    // the classification rather than the wording: a missing column is a BINDER error, a
    // missing table is CATALOG, and a failed cast is CONVERSION. The engine originally
    // classified a missing column as CATALOG, which this case exposed.
    case_of("error_conversion_cast", "select cast('abc' as integer) as a"),
    case_of("error_binder_unknown_column", "select nope as a"),
    case_of("error_catalog_missing_table", "select * from missing_table"),

    // State after an error. Setup is best-effort, so these cases assert what actually
    // matters: a rejected insert leaves the table unchanged, and a later insert still
    // succeeds. The observation is the resulting state, not the error text.
    {
      id: "state_after_rejected_insert",
      setup: [
        "create table t (a integer)", "insert into t values (1)", "insert into t values ('boom')",
      ],
      query: "select count(*) as n from t",
      ordering: Ordered,
      version_dependent: false,
    },
    {
      id: "insert_still_works_after_error",
      setup: [
        "create table t (a integer)", "insert into t values (1)", "insert into t values ('boom')",
        "insert into t values (2)",
      ],
      query: "select count(*) as n from t",
      ordering: Ordered,
      version_dependent: false,
    },

    // Aggregates. COUNT over an empty input yields 0, SUM yields NULL: an aggregated query
    // without GROUP BY always returns exactly one row, even over nothing.
    case_of(
      "agg_count_star", "select count(*) as n from (values (1), (2), (3)) as t(x)",
    ),
    case_of(
      "agg_count_expr_null", "select count(x) as n from (values (1), (null), (2)) as t(x)",
    ),
    // SUM returns HUGEINT in DuckDB, which the CLI recording serialises as text, so this
    // case is UNSUPPORTED rather than silently compared as a string.
    case_of(
      "agg_sum_null", "select sum(x) as s from (values (1), (null), (2)) as t(x)",
    ),
    case_of(
      "agg_sum_empty", "select sum(x) as s from (values (1)) as t(x) where x > 5",
    ),
    case_of(
      "agg_group_count", "select x, count(*) as n from (values (1), (1), (2)) as t(x) group by x order by x",
    ),
    case_of(
      "agg_group_null_key", "select x, count(*) as n from (values (1), (null), (null)) as t(x) group by x order by x",
    ),
    case_of(
      "agg_min_max", "select min(x) as lo, max(x) as hi from (values (3), (1), (2)) as t(x)",
    ),
    // BETWEEN and IN desugar to comparisons, so these also pin that the desugaring keeps
    // SQL's three-valued behaviour instead of short-circuiting to false.
    case_of("between_true", "select 2 between 1 and 3 as a"),
    case_of("between_negative", "select 2 not between 1 and 3 as a"),
    case_of("between_null", "select null between 1 and 3 as a"),
    case_of("in_true", "select 2 in (1, 2, 3) as a"),
    case_of("in_negative", "select 2 not in (1, 3) as a"),
    case_of("in_null", "select null in (1, 2) as a"),
    // ORDER BY: NULL placement is the part an independent engine gets wrong, and DuckDB's
    // default (NULLS LAST in both directions) is only knowable from the oracle.
    case_of(
      "order_asc", "select x from (values (2), (1), (3)) as t(x) order by x",
    ),
    case_of(
      "order_desc", "select x from (values (2), (1), (3)) as t(x) order by x desc",
    ),
    case_of(
      "order_nulls_default", "select x from (values (2), (null), (1)) as t(x) order by x",
    ),
    case_of(
      "order_nulls_first", "select x from (values (2), (null), (1)) as t(x) order by x nulls first",
    ),
    case_of(
      "order_nulls_desc", "select x from (values (2), (null), (1)) as t(x) order by x desc",
    ),
    case_of(
      "order_limit", "select x from (values (3), (1), (2)) as t(x) order by x limit 2",
    ),
    case_of(
      "order_alias", "select x as y from (values (2), (1)) as t(x) order by y desc",
    ),
    // DuckDB types the 2.5 literal as DECIMAL(2,1). The comparator cannot represent a
    // DECIMAL exactly, so this case must be UNSUPPORTED, never a pass.
    case_of("decimal_literal_column", "select 2.5 as b"),
    // Window functions. Each case is small enough that its correct answer can be reasoned by
    // hand, which is the point: the two upstream statements that needed windows exercise two
    // shapes, and these cover the dimensions around them -- partitions, frame bounds and
    // clipping, EXCLUDE CURRENT ROW, FILTER, NULLs inside a frame, empty frames, ties, and a
    // whole-partition frame. The recorded rows came from pinned libduckdb 2.0.1 (see
    // tests/differential/recorded/duckdb-2.0.1-cli.json), never from this engine.
    case_of(
      "window_frame_exclude_current_row", "select i, count(*) over (order by i rows between 2 preceding and 2 following exclude current row) as c from range(8) t(i) order by i",
    ),
    case_of(
      "window_partition_running_sum", "select g, x, sum(cast(x as double)) over (partition by g order by x rows between unbounded preceding and current row) as s from (values (1, 10), (1, 20), (2, 5), (2, 7)) t(g, x) order by g, x",
    ),
    case_of(
      "window_partition_row_number", "select g, x, row_number() over (partition by g order by x) as rn from (values (1, 10), (1, 20), (2, 5), (2, 7)) t(g, x) order by g, x",
    ),
    case_of(
      "window_partition_frame_clip", "select g, x, min(x) over (partition by g order by x rows between 1 preceding and 1 following) as m from (values (1, 10), (1, 20), (2, 5), (2, 7)) t(g, x) order by g, x",
    ),
    case_of(
      "window_filter_over_frame", "select i, count(*) filter (where i % 3 = 0) over (order by i rows between 1 preceding and 1 following) as c from range(6) t(i) order by i",
    ),
    case_of(
      "window_filter_and_exclude", "select i, count(*) filter (where i % 2 = 0) over (order by i rows between 2 preceding and 2 following exclude current row) as c from range(6) t(i) order by i",
    ),
    case_of(
      "window_empty_frame", "select i, count(*) over (order by i rows between 5 following and 10 following) as c, sum(cast(i as double)) over (order by i rows between 5 following and 10 following) as s from range(3) t(i) order by i",
    ),
    case_of(
      "window_nulls_in_frame", "select i, x, count(*) over (order by i rows between 1 preceding and 1 following) as c, count(x) over (order by i rows between 1 preceding and 1 following) as cx, avg(x) over (order by i rows between 1 preceding and 1 following) as a from (values (0, 10), (1, null), (2, 30)) t(i, x) order by i",
    ),
    case_of(
      "window_ties_in_order_by", "select i, k, sum(cast(k as double)) over (order by k rows between unbounded preceding and current row) as s, count(*) over (order by k rows between 1 preceding and 1 following) as c from (values (0, 1), (1, 1), (2, 2)) t(i, k) order by i",
    ),
    case_of(
      "window_whole_partition", "select i, count(*) over (order by i rows between unbounded preceding and unbounded following) as c from range(4) t(i) order by i",
    ),
  ]
}
