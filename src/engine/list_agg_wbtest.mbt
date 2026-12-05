///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// The category rather than the message is compared, because that is the part of the error
/// contract the differential harness also compares.
fn list_agg_run(db : Database, sql : String) -> String {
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
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// Render a result the same way, for the reference path.
fn list_agg_render(output : QueryOutput) -> String {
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
  rows.join("\n")
}

///|
/// `list(expr)` collects a group into a LIST. Every expectation here was recorded from
/// libduckdb 2.0.1, never from this engine: a NULL row is an element (not skipped), an empty
/// group is NULL (not `[]`), and the element order is the group's row order.
test "list aggregate: duckdb 2.0.1 row semantics" {
  let db = Database::new()
  ignore(db.execute("create table t1 (val varchar, arg int)"))
  ignore(
    db.execute(
      "insert into t1 values ('a', 2), ('a', 1), ('b', 5), ('b', 4), ('a', 3), ('b', 6)",
    ),
  )
  inspect(
    list_agg_run(db, "select list(val) from t1"),
    content="[a, a, b, b, a, b]",
  )
  inspect(
    list_agg_run(db, "select list(val order by val desc) from t1"),
    content="[b, b, b, a, a, a]",
  )
  inspect(
    list_agg_run(db, "select list(x) from (values (1), (null), (3)) t(x)"),
    content="[1, NULL, 3]",
  )
  inspect(
    list_agg_run(db, "select list(x) from (values (1), (2)) t(x) where false"),
    content="NULL",
  )
  inspect(
    list_agg_run(db, "select list(x) from (values (1.5), (2.0)) t(x)"),
    content="[1.5, 2.0]",
  )
  inspect(
    list_agg_run(db, "select list(x) from (values (true), (false)) t(x)"),
    content="[true, false]",
  )
  // The declared type keeps the argument's own type, so a NULL answer still has one.
  inspect(
    list_agg_run(db, "select typeof(list(x)) from (values (1)) t(x)"),
    content="INTEGER[]",
  )
  // Grouped, and beside another aggregate.
  ignore(db.execute("create table g (k int, v int)"))
  ignore(
    db.execute("insert into g values (1, 10), (2, 20), (1, 30), (2, null)"),
  )
  inspect(
    list_agg_run(db, "select k, list(v), count(*) from g group by k order by k"),
    content="1 | [10, 30] | 2\n2 | [20, NULL] | 2",
  )
}

///|
/// `list(DISTINCT x)` is refused by name.
///
/// DuckDB answers it in its hash table's order (`[2, 1]` for (1), (1), (2) against 2.0.1), and
/// that order is an artifact rather than a rule. Returning `[1, 2]` would be a plausible wrong
/// value, so the refusal names what is missing instead.
test "list aggregate: DISTINCT is refused by name" {
  let db = Database::new()
  ignore(db.execute("create table d (x int)"))
  ignore(db.execute("insert into d values (1), (1), (2)"))
  inspect(
    list_agg_run(db, "select list(distinct x) from d"),
    content="ERROR[not_supported]",
  )
}

///|
/// The plan path and the reference path must answer `list()` identically.
test "list aggregate: both execution paths agree" {
  let db = Database::new()
  ignore(db.execute("create table t (x int)"))
  ignore(db.execute("insert into t values (1), (null), (3), (3)"))
  let queries : Array[String] = [
    "select list(x) from t", "select list(x order by x) from t", "select list(x), count(x), sum(x) from t",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => list_agg_render(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => list_agg_render(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
}

///|
/// ARRAY_AGG is DuckDB's PostgreSQL-compatible name for `list`: one aggregate, two spellings.
///
/// Measured on libduckdb 2.0.0 -- value, element order, the aggregate's own ORDER BY, NULL as
/// an ELEMENT, the empty group's NULL, the declared `T[]` type, and even the DISTINCT order
/// this engine refuses -- every one agrees with `list`, which is why both names parse to the
/// same `AggFunc::List` and cannot drift apart.
test "array_agg is list's PostgreSQL name" {
  let db = Database::new()
  ignore(db.execute("create table aa (x int)"))
  ignore(db.execute("insert into aa values (3), (1), (2)"))
  // Row order is the element order, and the other spelling answers the same value.
  inspect(list_agg_run(db, "select array_agg(x) from aa"), content="[3, 1, 2]")
  inspect(
    list_agg_run(db, "select array_agg(x), list(x) from aa"),
    content="[3, 1, 2] | [3, 1, 2]",
  )
  // The aggregate's own ORDER BY orders the elements.
  inspect(
    list_agg_run(db, "select array_agg(x order by x desc) from aa"),
    content="[3, 2, 1]",
  )
  // A NULL row is an ELEMENT (DuckDB does not skip it), and an empty group is NULL, not `[]`.
  inspect(
    list_agg_run(db, "select array_agg(x) from (values (1), (null), (3)) t(x)"),
    content="[1, NULL, 3]",
  )
  inspect(
    list_agg_run(
      db, "select array_agg(x) from (values (1), (2)) t(x) where false",
    ),
    content="NULL",
  )
  // The declared type is the argument's own type, so a NULL answer still has one.
  inspect(
    list_agg_run(db, "select typeof(array_agg(x)) from (values (1)) t(x)"),
    content="INTEGER[]",
  )
  inspect(
    list_agg_run(db, "select typeof(array_agg(x)) from (values ('a')) t(x)"),
    content="VARCHAR[]",
  )
  // The element type is whatever the argument is, including a LIST: the result is a LIST of
  // LISTs (`INTEGER[][]`), the shape the flatten corpus case reads with `flatten()`.
  inspect(
    list_agg_run(
      db, "select array_agg(l) from (values ([1, 2, 3]), ([4, 5])) t(l)",
    ),
    content="[[1, 2, 3], [4, 5]]",
  )
  inspect(
    list_agg_run(db, "select typeof(array_agg(l)) from (values ([1])) t(l)"),
    content="INTEGER[][]",
  )
  // Grouped, like any aggregate.
  inspect(
    list_agg_run(
      db, "select k, array_agg(v) from (values (1, 10), (2, 20), (1, 30)) t(k, v) group by k order by k",
    ),
    content="1 | [10, 30]\n2 | [20]",
  )
  // DISTINCT keeps the same refusal `list(DISTINCT)` has: DuckDB answers in its hash table's
  // order, which is an artifact this engine will not reproduce as a value.
  inspect(
    list_agg_run(
      db, "select array_agg(distinct x) from (values (1), (1), (2)) t(x)",
    ),
    content="ERROR[not_supported]",
  )
  // Both execution paths agree for the new spelling too.
  let sql = "select array_agg(x order by x), count(*) from (values (1), (null), (3)) t(x)"
  let planned = match db.execute(sql) {
    Ok(value) => list_agg_render(value)
    Err(error) => fail("array_agg failed on the plan path: " + error.message())
  }
  let reference = match db.execute_reference(sql) {
    Ok(value) => list_agg_render(value)
    Err(error) =>
      fail("array_agg failed on the reference path: " + error.message())
  }
  inspect(planned, content=reference)
  // NULLs sort LAST in the aggregate's ordering, so the ordered form's NULL is the last element.
  inspect(planned, content="[1, 3, NULL] | 3")
}
