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
/// membership test, which is SQL's `= ANY`; the CORRELATED form stays refused by name, because
/// it would have to be tested once per outer row and this engine resolves a subquery once.
test "IN (subquery): uncorrelated answered, correlated refused by name" {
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
  // The correlated form still has no per-row evaluation, so it is refused BY NAME. The outer
  // FROM is what makes the inner unknown column read as correlation rather than a typo.
  match db.execute("select 1 in (select k) from (values (1)) t(k)") {
    Ok(_) => fail("a correlated IN (subquery) must be refused by name")
    Err(error) => {
      inspect(error.category().name(), content="not_supported")
      inspect(
        error.message().contains("correlated IN (subquery)"),
        content="true",
      )
    }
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
