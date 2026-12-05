///|
/// Run one statement and render its result as canonical text, or its error category.
fn filter_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_canonical_string())
          }
          rows.push(cells.join(" | "))
        }
      }
      if rows.length() == 0 {
        "(no rows)"
      } else {
        rows.join(" / ")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `FILTER (WHERE p)` on a plain aggregate, pinned against libduckdb 2.0.1.
///
/// The clause removes rows from the AGGREGATE's input, not from the query: the group is still
/// formed from every input row, and another aggregate in the same select list still reads them
/// all. A row is kept only when the predicate is exactly TRUE, so FALSE and NULL both drop it,
/// and a predicate that keeps no row leaves an EMPTY group -- `count(*)` 0, `sum` and the other
/// value aggregates NULL -- which is the same answer an empty table gives.
///
/// Measured on the oracle: `count(*) FILTER (WHERE i <= 5)` over generate_series(1, 11) is 5,
/// the odd count is 6, `count(*) FILTER (WHERE NULL)` is 0, and `sum(i) FILTER (WHERE i > 100)`
/// is NULL.
test "aggregate FILTER: keeps exactly the TRUE rows" {
  let db = Database::new()
  inspect(
    filter_run(
      db, "SELECT count(*) FILTER (WHERE i <= 5), count(*) FILTER (WHERE i % 2 = 1), count(*) FROM generate_series(1,11) t(i)",
    ),
    content="5 | 6 | 11",
  )
  // A NULL predicate keeps no row, and an empty group answers what an empty table answers.
  inspect(
    filter_run(
      db, "SELECT count(*) FILTER (WHERE NULL), count(*) FILTER (WHERE i > 100), sum(i) FILTER (WHERE i > 100), avg(i) FILTER (WHERE i > 100), min(i) FILTER (WHERE i > 100), max(i) FILTER (WHERE i > 100), list(i) FILTER (WHERE i > 100) FROM range(5) t(i)",
    ),
    content="0 | 0 | NULL | NULL | NULL | NULL | NULL",
  )
  // The non-filtered aggregate beside a filtered one still sees every row, which is what makes
  // the clause a property of the CALL rather than of the query.
  inspect(
    filter_run(
      db, "SELECT sum(i) FILTER (WHERE i > 1), sum(i) FROM range(5) t(i)",
    ),
    content="9 | 10",
  )
  // The standard spelling and DuckDB's WHERE-less spelling are the same clause.
  inspect(
    filter_run(
      db, "SELECT count(*) FILTER (i > 0), count(*) FILTER (WHERE i) FROM range(5) t(i)",
    ),
    content="4 | 4",
  )
  // An INTEGER predicate is coerced exactly as a WHERE condition is: non-zero is TRUE.
  inspect(
    filter_run(db, "SELECT count(*) FILTER (WHERE i - 2) FROM range(5) t(i)"),
    content="4",
  )
}

///|
/// FILTER composes with DISTINCT, the aggregate's own ORDER BY, and EXPORT_STATE.
test "aggregate FILTER: distinct, ordered input and exported state" {
  let db = Database::new()
  inspect(
    filter_run(
      db, "SELECT count(DISTINCT i) FILTER (WHERE i % 2 = 0) FROM range(10) t(i)",
    ),
    content="5",
  )
  inspect(
    filter_run(
      db, "SELECT list(i ORDER BY i DESC) FILTER (WHERE i > 1) FROM range(5) t(i)",
    ),
    content="[4, 3, 2]",
  )
  inspect(
    filter_run(
      db, "SELECT first(i) FILTER (WHERE i > 1), last(i) FILTER (WHERE i > 1) FROM range(5) t(i)",
    ),
    content="2 | 4",
  )
  inspect(
    filter_run(
      db, "SELECT bit_and(i) FILTER (WHERE i > 1), bool_and(i > 1) FILTER (WHERE i > 1) FROM range(5) t(i)",
    ),
    content="0 | true",
  )
  // The exported state covers the KEPT rows only: sum(2, 3, 4) is 9, and finalize reads it back.
  inspect(
    filter_run(
      db, "SELECT sum(i) FILTER (WHERE i > 1) EXPORT_STATE, finalize(sum(i) FILTER (WHERE i > 1) EXPORT_STATE) FROM range(5) t(i)",
    ),
    content="9 | 9",
  )
  // An aggregate lifted out of a larger expression keeps its filter: the enclosing `1 +` runs
  // on the filtered aggregate's value, not on an unfiltered one.
  inspect(
    filter_run(db, "SELECT 1 + sum(i) FILTER (WHERE i > 1) FROM range(5) t(i)"),
    content="10",
  )
}

///|
/// A grouped query: the filter removes rows from the group, and the group still exists.
test "aggregate FILTER: grouped" {
  let db = Database::new()
  inspect(
    filter_run(
      db, "SELECT i % 2 g, count(*) FILTER (WHERE i > 2) FROM range(6) t(i) GROUP BY g ORDER BY g",
    ),
    content="0 | 1 / 1 | 2",
  )
  // The WHERE clause removes rows BEFORE the groups are built; the FILTER removes them from
  // the aggregate's input. Both apply, and in that order.
  inspect(
    filter_run(
      db, "SELECT count(*) FILTER (WHERE i > 0) FROM range(5) t(i) WHERE i < 3",
    ),
    content="2",
  )
}

///|
/// The FILTER predicate is evaluated on every input row: it does NOT suppress an evaluation
/// error in the argument, and it never hides an error behind a false predicate.
///
/// DuckDB 2.0.1 raises the conversion error for the 'x' row even though `keep` is false there.
test "aggregate FILTER: does not suppress argument evaluation errors" {
  let db = Database::new()
  inspect(
    filter_run(
      db, "SELECT min(x::INTEGER) FILTER (WHERE keep) FROM (VALUES ('1', true), ('x', false)) t(x, keep)",
    ),
    content="ERROR[conversion]",
  )
}

///|
/// The shapes FILTER does not accept, with the error category the oracle reports for each.
test "aggregate FILTER: the refused and rejected shapes" {
  let db = Database::new()
  // A nested aggregate in the predicate is DuckDB's binder error, not a missing feature.
  inspect(
    filter_run(db, "SELECT count(*) FILTER (WHERE count(*) > 0) FROM range(5)"),
    content="ERROR[binder]",
  )
  // FILTER on a SCALAR function is DuckDB's invalid-input error.
  inspect(
    filter_run(db, "SELECT upper('a') FILTER (WHERE true)"),
    content="ERROR[invalid_input]",
  )
  // Two FILTER clauses on one call: DuckDB's parser accepts one, so the second is trailing
  // input rather than a second predicate.
  inspect(
    filter_run(
      db, "SELECT count(*) FILTER (WHERE i > 1) FILTER (WHERE i < 4) FROM range(5) t(i)",
    ),
    content="ERROR[parser]",
  )
}

///|
/// FILTER over a window aggregate (already implemented before the plain-aggregate form) and the
/// window functions that have no rows to filter.
test "aggregate FILTER: the window form stays intact" {
  let db = Database::new()
  inspect(
    filter_run(
      db, "SELECT count(*) FILTER (WHERE i % 2 = 0) OVER () FROM range(4) t(i)",
    ),
    content="2 / 2 / 2 / 2",
  )
  inspect(
    filter_run(
      db, "SELECT count(*) FILTER (WHERE i) OVER () FROM range(4) t(i)",
    ),
    content="3 / 3 / 3 / 3",
  )
  // A ranking function reads no rows, so there is nothing for a FILTER to exclude.
  inspect(
    filter_run(
      db, "SELECT ntile(2) FILTER (WHERE i > 0) OVER (ORDER BY i) FROM range(3) t(i)",
    ),
    content="ERROR[not_supported]",
  )
}

///|
/// A top-level AND/OR short-circuits per row, as DuckDB's conjunction executor does.
///
/// The observable part is that the right side is never evaluated for a row the left side has
/// already decided, so an expression that would throw is never reached: the corpus's guard step
/// `WHERE g LIKE 'ke%' OR CAST(s AS STRUCT(b BIGINT, a SMALLINT)) = ...` must return the guarded
/// rows without raising the cast's conversion error. The VALUES below keep the three-valued
/// tables intact: a NULL left side never decides, so the right side still decides those rows.
test "WHERE: AND/OR short-circuit per row" {
  let db = Database::new()
  // The left side is TRUE, so the throwing cast is never evaluated.
  inspect(
    filter_run(db, "SELECT 1 WHERE true OR CAST('x' AS INTEGER) = 1"),
    content="1",
  )
  // The left side is FALSE for an AND, so the right side is not evaluated either.
  inspect(
    filter_run(db, "SELECT 1 WHERE false AND CAST('x' AS INTEGER) = 1"),
    content="(no rows)",
  )
  // Rows the left side does not decide still evaluate the right side and throw.
  inspect(
    filter_run(db, "SELECT 1 WHERE false OR CAST('x' AS INTEGER) = 1"),
    content="ERROR[conversion]",
  )
  inspect(
    filter_run(db, "SELECT 1 WHERE NULL AND CAST('x' AS INTEGER) = 1"),
    content="ERROR[conversion]",
  )
  // Three-valued results are unchanged: NULL OR TRUE is TRUE, NULL OR FALSE is NULL.
  inspect(filter_run(db, "SELECT 1 WHERE NULL OR true"), content="1")
  inspect(filter_run(db, "SELECT 1 WHERE NULL OR false"), content="(no rows)")
}
