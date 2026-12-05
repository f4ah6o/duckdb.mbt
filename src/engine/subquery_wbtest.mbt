///|
/// `(SELECT ...)` as a value: the four rules DuckDB states for a scalar subquery, measured on
/// 2.0.1 rather than assumed.
test "scalar subquery: one row answers that row's value" {
  let db = Database::new()
  inspect(text_of(run(db, "select (select 1)")), content="1")
  inspect(text_of(run(db, "select (select 'a')")), content="a")
  inspect(text_of(run(db, "select (select 1 + 2)")), content="3")
  // Nesting: the inner query is executed by the same entry point that resolved the outer one.
  inspect(text_of(run(db, "select (select (select 7))")), content="7")
  // An expression around it sees an ordinary value.
  inspect(text_of(run(db, "select abs((select -3))")), content="3")
}

///|
/// Zero rows answers NULL at the INNER QUERY's column type. `typeof` is the part that matters:
/// a NULL of type NULL would make the expression's type depend on the data.
test "scalar subquery: zero rows is NULL at the inner column type" {
  let db = Database::new()
  inspect(text_of(run(db, "select (select 1 where false)")), content="NULL")
  inspect(
    text_of(run(db, "select typeof((select 1 where false))")),
    content="INTEGER",
  )
  inspect(
    text_of(run(db, "select typeof((select 'x' where false))")),
    content="VARCHAR",
  )
  // A NULL value from a NULL-typed body keeps that body's type, exactly as DuckDB does:
  // typeof((SELECT NULL)) is NULL, so the value is a NULL of the NULL type.
  inspect(text_of(run(db, "select typeof((select NULL))")), content="NULL")
}

///|
/// More than one ROW is an error, not the first row: answering one would be a value the query
/// did not ask for. The message is DuckDB's.
test "scalar subquery: more than one row is an error" {
  let db = Database::new()
  match db.execute("select (select i from range(2) t(i))") {
    Ok(_) => fail("a multi-row scalar subquery must fail")
    Err(error) => inspect(error.category().name(), content="invalid_input")
  }
}

///|
/// More than one COLUMN is a binder error, and it is decided before any row is read: a
/// two-column body with zero rows must still be rejected rather than answering NULL.
test "scalar subquery: more than one column is a binder error" {
  let db = Database::new()
  match db.execute("select (select 1, 2)") {
    Ok(_) => fail("a two-column scalar subquery must fail")
    Err(error) => inspect(error.category().name(), content="binder")
  }
  match db.execute("select (select 1, 2 where false)") {
    Ok(_) => fail("the width check must not depend on the row count")
    Err(error) => inspect(error.category().name(), content="binder")
  }
}

///|
/// The session setting is real in both states: on (default) a multi-row body is an error, off
/// it answers one of the rows. DuckDB documents the row as unspecified; this engine answers the
/// first, and the setting is what says the value is not well defined.
test "scalar subquery: the multi-row setting changes the answer" {
  let db = Database::new()
  let sql = "select (select i from range(3) t(i))"
  inspect(
    match db.execute(sql) {
      Ok(_) => "answered"
      Err(_) => "error"
    },
    content="error",
  )
  ignore(run(db, "set scalar_subquery_error_on_multiple_rows=false"))
  inspect(text_of(run(db, sql)), content="0")
  ignore(run(db, "reset scalar_subquery_error_on_multiple_rows"))
  inspect(
    match db.execute(sql) {
      Ok(_) => "answered"
      Err(_) => "error"
    },
    content="error",
  )
}

///|
/// A subquery evaluates against the catalog as it stands at that statement: the table is read
/// when the outer statement runs, not when something was prepared.
test "scalar subquery: reads stored tables at execution" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer, b integer)"))
  ignore(run(db, "insert into t values (1, 10), (2, 20), (3, 30)"))
  inspect(
    text_of(run(db, "select a from t where a = (select max(a) from t)")),
    content="3",
  )
  inspect(
    text_of(run(db, "select (select a from t limit 1 offset 1)")),
    content="2",
  )
  // LIMIT / OFFSET take the value the subquery produced, through the same rule a literal uses.
  inspect(
    text_of(
      run(db, "select * from range(5) limit (select 2) offset (select 1)"),
    ),
    content="1 ; 2",
  )
}

///|
/// A subquery that reads the outer row is refused BY NAME. DuckDB evaluates one per outer row;
/// this engine resolves one value before the outer statement is bound, so it cannot produce
/// that value and must not answer the first row's instead.
test "scalar subquery: a correlated body is refused by name" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer)"))
  ignore(run(db, "insert into t values (1), (2)"))
  ignore(run(db, "create table u (k integer)"))
  ignore(run(db, "insert into u values (1)"))
  match db.execute("select k, (select a from t where a = k) from u") {
    Ok(_) => fail("a correlated scalar subquery must be refused")
    Err(error) => {
      inspect(error.category().name(), content="not_supported")
      // The named refusal carries the inner binder message, so nothing is hidden.
      inspect(
        error.message().contains("correlated scalar subquery"),
        content="true",
      )
    }
  }
}

///|
/// The plan path is only trustworthy when the AST-walking reference path produces the same
/// answer, so every shape above is checked through both routes.
test "scalar subquery: the reference path agrees with the plan path" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer)"))
  ignore(run(db, "insert into t values (1), (2), (3)"))
  let queries = [
    "select (select 1)", "select (select 1 where false)", "select typeof((select 1 where false))",
    "select (select max(a) from t)", "select a from t where a = (select max(a) from t)",
    "select abs((select -3))", "select (select (select 7))", "select * from range(5) limit (select 2) offset (select 1)",
    "select (select '1.0'::decimal(2,1))",
  ]
  for sql in queries {
    let planned = text_of(run(db, sql))
    let reference = match db.execute_reference(sql) {
      Ok(output) => text_of(output)
      Err(error) =>
        fail("reference path refused '" + sql + "': " + error.message())
    }
    inspect(reference == planned, content="true")
  }
}

///|
/// Both routes must REFUSE the same forms too: a route that answers where the other refuses
/// would make the witness depend on which one the caller picked.
test "scalar subquery: both routes refuse a correlated body" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer)"))
  ignore(run(db, "create table u (k integer)"))
  let sql = "select k, (select a from t where a = k) from u"
  let planned = match db.execute(sql) {
    Ok(_) => "answered"
    Err(error) => error.category().name()
  }
  let reference = match db.execute_reference(sql) {
    Ok(_) => "answered"
    Err(error) => error.category().name()
  }
  inspect(planned, content="not_supported")
  inspect(reference, content="not_supported")
}

///|
/// `IN (SELECT ...)`: the UNCORRELATED form is answered by folding the inner column into a
/// membership test, which is SQL's `= ANY`. The CORRELATED form is answered by the per-binding
/// rule in the next test.
test "IN (subquery): uncorrelated answered" {
  let db = Database::new()
  // A match, a miss, and the empty/NULL rules. Measured on 2.0.1: `NULL IN (empty)` is FALSE
  // (an empty ANY is false, not unknown) and a NULL in the set makes a miss NULL.
  inspect(text_of(run(db, "select 1 in (select 1)")), content="true")
  inspect(text_of(run(db, "select 2 in (select 1)")), content="false")
  inspect(
    text_of(run(db, "select 1 in (select 1 where false)")),
    content="false",
  )
  inspect(
    text_of(run(db, "select null in (select 1 where false)")),
    content="false",
  )
  inspect(
    text_of(run(db, "select null not in (select 1 where false)")),
    content="true",
  )
  inspect(
    text_of(run(db, "select 9 in (select null::integer)")),
    content="NULL",
  )
  inspect(text_of(run(db, "select 1 not in (select 1)")), content="false")
}

///|
/// `IN (SELECT ...)` whose body reads the OUTER row: the body is executed once per distinct
/// outer binding and the result is selected by matching that binding, which is the per-row
/// evaluation DuckDB performs. Every answer below is measured on 2.0.1.
test "IN (subquery): a correlated body is evaluated per outer row" {
  let db = Database::new()
  // A match and a miss, against a body that reads the outer row's `k`.
  inspect(
    text_of(run(db, "select 1 in (select k) from (values (1)) t(k)")),
    content="true",
  )
  inspect(
    text_of(run(db, "select 2 in (select k) from (values (1)) t(k)")),
    content="false",
  )
  // Two outer rows: each row's test is decided by ITS OWN binding, so both are true.
  inspect(
    text_of(run(db, "select k, k in (select k) from (values (1), (2)) t(k)")),
    content="1|true ; 2|true",
  )
  // A NULL outer value binds as NULL, so `1 IN (SELECT NULL)` is NULL -- not false.
  inspect(
    text_of(
      run(db, "select 1 in (select k) from (values (null::integer)) t(k)"),
    ),
    content="NULL",
  )
  // NOT IN negates the same per-binding membership test.
  inspect(
    text_of(run(db, "select 1 not in (select k) from (values (1)) t(k)")),
    content="false",
  )
  // Correlation in the body's WHERE: the body returns a row only for the positive outer value,
  // so the second outer row sees the empty set, which is FALSE (SQL's empty-ANY rule).
  inspect(
    text_of(
      run(db, "select 1 in (select 1 where k > 0) from (values (1), (-1)) t(k)"),
    ),
    content="true ; false",
  )
  // The corpus shape: `x IN (SELECT unnest(<outer list>))`, where the body's FROM reads the
  // outer list. This is the implicit-LATERAL unnest of one binding's list.
  inspect(
    text_of(
      run(
        db, "select count(*) from (values ([1,2], 2), ([3], 1)) t(l, n) where n in (select unnest(l))",
      ),
    ),
    content="1",
  )
  // A typo inside an INDEPENDENT subquery is not correlation: it keeps the binder error.
  match db.execute("select 1 in (select zzz) from (values (1)) t(k)") {
    Ok(_) => fail("an unknown column must not be read as correlation")
    Err(error) => inspect(error.category().name(), content="binder")
  }
}

///|
/// The plan path and the AST-walking reference path must give the SAME per-binding answers: the
/// resolver runs on both routes, so a difference would mean one route took a different rule.
test "IN (subquery): both routes agree on a correlated body" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer, l integer[])"))
  ignore(run(db, "insert into t values (1, [1, 2]), (2, [2, 3]), (3, [9])"))
  for
    sql in [
      "select a, a in (select a) from t order by a", "select a, a in (select x from unnest(l) u(x)) from t order by a",
      "select a from t where a in (select x from unnest(l) u(x)) order by a", "select a, a not in (select x from unnest(l) u(x)) from t order by a",
    ] {
    let planned = text_of(run(db, sql))
    let reference = match db.execute_reference(sql) {
      Ok(output) => text_of(output)
      Err(error) =>
        fail("reference path refused '" + sql + "': " + error.message())
    }
    inspect(reference == planned, content="true")
  }
}

///|
/// `ARRAY(SELECT ...)`: the body's single column as a LIST. Measured on 2.0.1, where DuckDB
/// desugars the form into `array_agg` over the body: an EMPTY body is the empty LIST of the
/// body's column type (never NULL), and a NULL element stays a NULL element.
test "ARRAY(SELECT ...): the body's column as a LIST" {
  let db = Database::new()
  inspect(text_of(run(db, "select array(select 1)")), content="[1]")
  inspect(text_of(run(db, "select array(select 1 where false)")), content="[]")
  inspect(
    text_of(run(db, "select typeof(array(select 1 where false))")),
    content="INTEGER[]",
  )
  // A NULL element is kept, and the element type is the body's own column type.
  inspect(text_of(run(db, "select array(select NULL)")), content="[NULL]")
  inspect(
    text_of(run(db, "select typeof(array(SELECT NULL))")),
    content="\"NULL\"[]",
  )
  // The body's row order is the LIST's order, including an ORDER BY written inside it.
  inspect(
    text_of(run(db, "select array(select i from range(3) t(i))")),
    content="[0, 1, 2]",
  )
  inspect(
    text_of(
      run(db, "select array(select i from range(3) t(i) order by i desc)"),
    ),
    content="[2, 1, 0]",
  )
  // More than one column is the binder error the scalar form reports.
  match db.execute("select array(select i, i + 1 from range(2) t(i))") {
    Ok(_) => fail("a two-column ARRAY body must be rejected")
    Err(error) => inspect(error.category().name(), content="binder")
  }
  // `array(...)` accepts ONLY a subquery: the value-list spelling is a syntax error on 2.0.1,
  // and it is reported as one here too (not as a missing function).
  match db.execute("select array(1, 2)") {
    Ok(_) => fail("array(1, 2) must not be accepted")
    Err(error) => inspect(error.category().name(), content="parser")
  }
  // `array((SELECT ...))` is the same constructor around a parenthesised subquery.
  inspect(text_of(run(db, "select array((select 1))")), content="[1]")
}

///|
/// `ARRAY(SELECT ...)` whose body reads the OUTER row: the corpus cases from
/// `unnest_table_function.test`, where the body's FROM is `UNNEST(<outer list>)`. Both answers
/// are the values the corpus records for DuckDB 2.0.1.
test "ARRAY(SELECT ...): a correlated body is evaluated per outer row" {
  let db = Database::new()
  ignore(
    run(
      db, "create table tbl as select * from (values ('a', array[4, 5, 5], array[5, 7]), ('b', array[2, 3], array[1, 2, 3, 4]), ('c', array[2, 3], array[4])) t(k, a, b)",
    ),
  )
  inspect(
    text_of(
      run(
        db, "select list_sort(array(select list_contains(b, ax) from unnest(a) ta(ax))) ab_intersect from tbl order by all",
      ),
    ),
    content="[false, false] ; [false, true, true] ; [true, true]",
  )
  // The same shape with DISTINCT and an ORDER BY inside the body. (The corpus line also filters
  // with `ax = ANY(b)`, a quantified comparison this engine does not implement; the body below is
  // the same query with that missing filter removed, so the correlation rule is what is pinned.)
  inspect(
    text_of(
      run(
        db, "select k, list_sort(array(select distinct ax from unnest(a) ta(ax) order by all)) from tbl order by k",
      ),
    ),
    content="a|[4, 5] ; b|[2, 3] ; c|[2, 3]",
  )
}

///|
/// The reference path must produce the same lists for a correlated `ARRAY` body.
test "ARRAY(SELECT ...): both routes agree on a correlated body" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer[])"))
  ignore(run(db, "insert into t values ([1, 2]), ([3]), ([]) , ([NULL])"))
  for
    sql in [
      "select array(select x from unnest(a) u(x)) from t", "select list_sort(array(select x from unnest(a) u(x))) from t",
      "select array(select x + 1 from unnest(a) u(x) order by all) from t",
    ] {
    let planned = text_of(run(db, sql))
    let reference = match db.execute_reference(sql) {
      Ok(output) => text_of(output)
      Err(error) =>
        fail("reference path refused '" + sql + "': " + error.message())
    }
    inspect(reference == planned, content="true")
  }
}

///|
/// The optimized and unoptimized plans must agree too: the optimizer is a rewrite, and a
/// rewrite that changes a folded subquery's value would make the answer depend on a switch.
test "scalar subquery: the optimizer does not change the answer" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer)"))
  ignore(run(db, "insert into t values (1), (2), (3)"))
  let plain = Database::with_optimizer(db, false)
  for
    sql in [
      "select (select 1)", "select (select max(a) from t)", "select a from t where a = (select max(a) from t) order by a",
      "select * from range(5) limit (select 2) offset (select 1)",
    ] {
    let optimized = text_of(run(db, sql))
    let unoptimized = text_of(run(plain, sql))
    inspect(unoptimized == optimized, content="true")
  }
}

///|
/// A streamed statement resolves its subqueries the same way `execute` does, because the
/// streaming entry point plans through the same `plan_select`.
test "scalar subquery: streaming returns the same rows" {
  let db = Database::new()
  ignore(run(db, "create table s (i integer)"))
  ignore(run(db, "insert into s values (0), (1), (2)"))
  let stream = match db.stream("select (select 4), i from s order by i") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let rows : Array[String] = []
  while true {
    match stream.next_chunk() {
      Some(chunk) =>
        for r = 0; r < chunk.row_count; r = r + 1 {
          rows.push(
            chunk.value_at(r, 0).to_canonical_string() +
            "|" +
            chunk.value_at(r, 1).to_canonical_string(),
          )
        }
      None => break
    }
  }
  inspect(rows.join(","), content="4|0,4|1,4|2")
}

///|
/// A scalar subquery body that names a CTE of the ENCLOSING statement.
///
/// The parser substitutes a CTE reference while it parses the body, but the body is stored as
/// TEXT and re-parsed by the resolver, where the enclosing `WITH` names are out of scope. The
/// node therefore carries the visible `WITH` list as source text and the resolver pre-registers
/// it before parsing the body, so the same definition binds again.
///
/// Measured against the corpus' lttb.test step, which is the case this exists for: the last
/// assertion is that step's query verbatim.
test "scalar subquery: the enclosing WITH list is carried into the body" {
  let db = Database::new()
  inspect(
    text_of(run(db, "with d as (select 1 as a) select (select a from d)")),
    content="1",
  )
  // A later CTE body names an earlier one, so the carried definitions are registered in order.
  inspect(
    text_of(
      run(
        db, "with a as (select 1 as x), b as (select x + 1 as y from a) select (select y from b)",
      ),
    ),
    content="2",
  )
  // Two scalar subqueries over different CTEs in one statement.
  inspect(
    text_of(
      run(
        db, "with d as (select 5 as a), e as (select 6 as a) select (select a from d) + (select a from e)",
      ),
    ),
    content="11",
  )
  // An ARRAY(SELECT ...) over a WITH list is still refused by name (a different node, no scope
  // carried), rather than re-parsed as a missing table.
  inspect(
    list_run(db, "with d as (select 1 as a) select array(select a from d)"),
    content="ERROR[not_supported]",
  )
  // A carried definition that is a WITH RECURSIVE body cannot be re-registered standalone, so
  // the scalar form keeps its named refusal.
  inspect(
    list_run(
      db, "with recursive r as (select 1 as n union all select n + 1 from r where n < 3) select (select n from r limit 1)",
    ),
    content="ERROR[not_supported]",
  )
  // lttb.test's step, verbatim.
  inspect(
    text_of(
      run(
        db, "WITH data AS (SELECT i, (CASE WHEN i = 37 THEN 1000 ELSE i % 7 END)::DOUBLE AS y, make_timestamp_ns(1577836800000000000 + i) AS ts FROM range(100) t(i)), num AS (SELECT UNNEST(lttb(i::DOUBLE, y, 10 ORDER BY i)) AS p FROM data), ns AS (SELECT UNNEST(lttb(ts, y, 10 ORDER BY ts)) AS p FROM data) SELECT (SELECT list(p.x ORDER BY p.x) FROM num) = (SELECT list((epoch_ns(p.x) - 1577836800000000000)::DOUBLE ORDER BY epoch_ns(p.x)) FROM ns)",
      ),
    ),
    content="true",
  )
}
