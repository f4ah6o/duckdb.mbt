///|
/// Helpers local to this file so the set-operation tests do not depend on another test file's
/// private helpers.
fn setop_text(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_canonical_string())
      }
      rows.push(cells.join("|"))
    }
  }
  rows.join(" ; ")
}

///|
fn setop_run(db : Database, sql : String) -> QueryOutput raise {
  match db.execute(sql) {
    Ok(output) => output
    Err(error) => fail("unexpected error for '" + sql + "': " + error.message())
  }
}

///|
fn setop_expect_refused(db : Database, sql : String) -> Unit raise {
  match db.execute(sql) {
    Ok(_) => fail("'" + sql + "' must be refused, not answered")
    Err(error) => inspect(error.category() is NotSupported, content="true")
  }
}

///|
test "union removes duplicate rows and union all keeps them" {
  let db = Database::new()
  inspect(
    setop_text(setop_run(db, "select 1 union select 1 union select 2")),
    content="1 ; 2",
  )
  inspect(
    setop_text(setop_run(db, "select 1 union all select 1 union all select 2")),
    content="1 ; 1 ; 2",
  )
  // Two NULL rows are duplicates of each other for UNION.
  inspect(
    setop_text(setop_run(db, "select null union select null")),
    content="NULL",
  )
  // A NULL branch adopts the other branch's type; the NULL row is kept as a value.
  inspect(
    setop_text(setop_run(db, "select 1 union select null")),
    content="1 ; NULL",
  )
  inspect(
    setop_text(setop_run(db, "select null union select 1")),
    content="NULL ; 1",
  )
  // A chained UNION is left-associative and still deduplicates.
  inspect(
    setop_text(setop_run(db, "select 1 union select 2 union select 1")),
    content="1 ; 2",
  )
}

///|
test "union unifies integer widths and names its output from the left branch" {
  let db = Database::new()
  let widened = setop_run(
    db, "select 1::TINYINT as k union all select 2::BIGINT",
  )
  inspect(setop_text(widened), content="1 ; 2")
  inspect(widened.names.join(","), content="k")
}

///|
test "union refuses a type pair it cannot unify exactly" {
  let db = Database::new()
  setop_expect_refused(db, "select 1 union select 1.5")
  setop_expect_refused(db, "select 1 union select 'a'")
  // DISTINCT on a branch is a real row restriction and is refused, not ignored.
  setop_expect_refused(db, "select distinct 1 union all select 1")
  // The AST-walking reference path does not implement set operations; it must refuse rather
  // than silently return the first branch.
  match db.execute_reference("select 1 union select 2") {
    Ok(_) =>
      fail("the reference path must not answer a set operation partially")
    Err(error) => inspect(error.category() is NotSupported, content="true")
  }
}

///|
test "union order by resolves branch projections to output columns" {
  let db = Database::new()
  ignore(setop_run(db, "create table test (a integer, b integer)"))
  ignore(setop_run(db, "insert into test values (11, 22), (12, 21), (13, 22)"))
  inspect(
    setop_text(
      setop_run(
        db, "select a-10 as k from test union select a-10 as l from test order by k",
      ),
    ),
    content="1 ; 2 ; 3",
  )
  // A bare name resolves against either branch's output, as DuckDB does.
  inspect(
    setop_text(
      setop_run(
        db, "select a-10 as k from test union select a-10 as l from test order by l",
      ),
    ),
    content="1 ; 2 ; 3",
  )
  // An expression over output columns binds normally.
  inspect(
    setop_text(
      setop_run(
        db, "select a-10 as k from test union select a-10 as l from test order by 1-k",
      ),
    ),
    content="3 ; 2 ; 1",
  )
  // An expression a branch projects sorts by that output column, not by a recomputation.
  inspect(
    setop_text(
      setop_run(
        db, "select a-10 as k from test union select a-10 as l from test order by a-10",
      ),
    ),
    content="1 ; 2 ; 3",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select a-10 as k from test union select a-11 as l from test order by a-11",
      ),
    ),
    content="0 ; 1 ; 2 ; 3",
  )
  // An ORDER BY expression that no branch projects and that does not bind on the output is
  // refused rather than sorted by a guessed key.
  match
    db.execute(
      "select a-10 as k from test union select a-10 as l from test order by a",
    ) {
    Ok(_) =>
      fail(
        "an ORDER BY column outside the set operation's output must be refused",
      )
    Err(error) => inspect(error.category() is Binder, content="true")
  }
}

///|
test "intersect and except are refused by name" {
  let db = Database::new()
  setop_expect_refused(db, "select 1 intersect select 1")
  setop_expect_refused(db, "select 1 except select 1")
}

///|
test "is distinct from is a total comparison" {
  let db = Database::new()
  let scalars = setop_run(
    db,
    "select null is distinct from null, null is distinct from 1, 1 is distinct from 1, " +
    "1 is distinct from 2, null is not distinct from null, 1 is not distinct from 1",
  )
  inspect(setop_text(scalars), content="false|true|false|true|true|true")
  // LISTs are compared structurally, including a NULL element.
  let lists = setop_run(
    db,
    "select [1,2] is distinct from [1,2], [1,2] is distinct from [1,3], " +
    "[1,null] is distinct from [1,null], [1,null] is distinct from [1,2], " +
    "[1] is distinct from [1,2]",
  )
  inspect(setop_text(lists), content="false|true|false|true|true")
  // Numeric widths are coerced exactly before the comparison.
  inspect(
    setop_text(setop_run(db, "select 1::tinyint is distinct from 1::bigint")),
    content="false",
  )
  setop_expect_refused(db, "select 1 is distinct from 'a'")
}

///|
test "len is an alias of length and answers for a list" {
  let db = Database::new()
  inspect(
    setop_text(setop_run(db, "select len([1,2,3]), length([1,2]), len('abcd')")),
    content="3|2|4",
  )
  inspect(
    setop_text(setop_run(db, "select len([]), length([])")),
    content="0|0",
  )
}

///|
test "range accepts a negative step" {
  let db = Database::new()
  inspect(
    setop_text(setop_run(db, "select i from range(0, -5, -1) t(i)")),
    content="0 ; -1 ; -2 ; -3 ; -4",
  )
  inspect(
    setop_text(setop_run(db, "select sum(i) from range(0, -1000, -1) t(i)")),
    content="-499500",
  )
}

///|
test "an aliased aggregate expression keeps its name in a derived table" {
  // The aggregate path used to name a scalar-over-aggregate output by its expression text,
  // while plan_output_names used the alias, so a derived table's schema and its relation
  // disagreed and the outer query could not find the column it had been told existed.
  let db = Database::new()
  ignore(setop_run(db, "create table groups (g integer, v integer)"))
  ignore(setop_run(db, "insert into groups values (1, 10), (1, 20), (2, 30)"))
  let derived = setop_run(
    db, "select * from (select g, list_sort(approx_top_k(v, 2 order by v)) as ordered from groups group by g) t",
  )
  inspect(derived.names.join(","), content="g,ordered")
  inspect(
    setop_text(
      setop_run(
        db,
        "select count(*) from (select g, list_sort(approx_top_k(v, 2 order by v)) as ordered, " +
        "list_sort(approx_top_k(v, 2)) as unordered from groups group by g) t " +
        "where ordered is distinct from unordered",
      ),
    ),
    content="0",
  )
}
