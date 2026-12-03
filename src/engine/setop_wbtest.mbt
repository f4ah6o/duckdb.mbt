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
/// VARCHAR absorbs a SCALAR branch, which is DuckDB's own common type for the pair.
///
/// Oracle-checked on 2.0.1: `typeof(x)` is VARCHAR for `SELECT 1 AS x UNION ALL SELECT 'asdf'`,
/// and the same holds for DOUBLE, BOOLEAN and DATE, with each scalar rendered through the
/// ordinary VARCHAR cast (1 becomes '1', not '1.0'). A nested branch is NOT absorbed:
/// `SELECT [1] UNION ALL SELECT 'a'` is an INTEGER[] result on 2.0.1 whose VARCHAR branch then
/// fails to cast, so that pair stays refused here rather than getting an invented common type.
test "union unifies VARCHAR with a scalar branch" {
  let db = Database::new()
  let text = setop_run(db, "select 1 union all select 'asdf'")
  inspect(setop_text(text), content="1 ; asdf")
  inspect(text.types[0].sql_name(), content="VARCHAR")
  inspect(
    setop_text(setop_run(db, "select 1.5 union all select 'a'")),
    content="1.5 ; a",
  )
  inspect(
    setop_text(setop_run(db, "select true union all select 'a'")),
    content="true ; a",
  )
  inspect(
    setop_text(setop_run(db, "select date '2020-01-01' union all select 'a'")),
    content="2020-01-01 ; a",
  )
  // A VARCHAR on the left absorbs the right branch too, and the output keeps VARCHAR.
  let mirrored = setop_run(db, "select 'a' union all select 1")
  inspect(setop_text(mirrored), content="a ; 1")
  inspect(mirrored.types[0].sql_name(), content="VARCHAR")
  setop_expect_refused(db, "select [1] union all select 'a'")
}

///|
test "union refuses a type pair it cannot unify and keeps a branch's DISTINCT" {
  let db = Database::new()
  setop_expect_refused(db, "select 1 union select 1.5")
  // INTEGER with VARCHAR is NOT refused (see the test above); a nested branch against VARCHAR
  // is, because DuckDB's common type there is the nested one and its VARCHAR cast fails.
  setop_expect_refused(db, "select [1] union select 'a'")
  // DISTINCT on a branch is a row restriction that applies to that branch only: UNION ALL
  // keeps both branches' rows, so the deduplicated branch still contributes its one row.
  inspect(
    setop_text(setop_run(db, "select distinct 1 union all select 1")),
    content="1 ; 1",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select distinct a from (values (1), (1), (2)) t(a) union all select 1",
      ),
    ),
    content="1 ; 2 ; 1",
  )
  // A nested -0.0 equals 0.0 for duplicate elimination, as it does in the oracle: UNION of
  // [0.0] and [-0.0] answers one row, so the bucket key must agree with the exact comparison.
  inspect(
    setop_text(
      setop_run(db, "select [0.0::double] union select [-0.0::double]"),
    ),
    content="[0.0]",
  )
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
test "intersect and except keep distinct rows, with NULL matching NULL" {
  let db = Database::new()
  inspect(setop_text(setop_run(db, "select 1 intersect select 1")), content="1")
  inspect(setop_text(setop_run(db, "select 1 intersect select 2")), content="")
  inspect(
    setop_text(setop_run(db, "select null intersect select null")),
    content="NULL",
  )
  inspect(
    setop_text(setop_run(db, "select null except select null")),
    content="",
  )
  inspect(
    setop_text(setop_run(db, "select null except select 1")),
    content="NULL",
  )
  // Duplicates on either side collapse: these are SET operations, not bag operations.
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1),(1),(2)) a(x) intersect select * from (values (2),(2),(3)) b(x) order by 1",
      ),
    ),
    content="2",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1),(1),(2),(3)) a(x) except select * from (values (2)) b(x) order by 1",
      ),
    ),
    content="1 ; 3",
  )
  // Rows are compared as ROWS: a NULL in one column matches a NULL in the same column, and a
  // row that differs in any column is a different row.
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1,null),(null,2),(null,null)) a(x,y) intersect select * from (values (1,null),(3,4),(null,null)) b(x,y) order by 1,2",
      ),
    ),
    content="1|NULL ; NULL|NULL",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1,null),(null,2),(null,null)) a(x,y) except select * from (values (1,null),(3,4),(null,null)) b(x,y) order by 1,2",
      ),
    ),
    content="NULL|2",
  )
}

///|
test "intersect all and except all keep multiplicity" {
  let db = Database::new()
  // INTERSECT ALL keeps min(left count, right count): 1 occurs three times on the left and
  // twice on the right, so two copies survive.
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1),(1),(1),(2)) a(x) intersect all select * from (values (1),(1),(3)) b(x) order by 1",
      ),
    ),
    content="1 ; 1",
  )
  // EXCEPT ALL removes as many copies as the right branch holds: three 1s minus one leaves
  // two, and 4 is untouched.
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1),(1),(1),(4)) a(x) except all select * from (values (1),(2)) b(x) order by 1",
      ),
    ),
    content="1 ; 1 ; 4",
  )
  // A left row the right branch never holds survives EXCEPT ALL and is absent from
  // INTERSECT ALL.
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1),(2)) a(x) except all select * from (values (1),(2),(3)) b(x)",
      ),
    ),
    content="",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1),(2)) a(x) intersect all select * from (values (3)) b(x)",
      ),
    ),
    content="",
  )
}

///|
test "intersect binds tighter than union and except" {
  let db = Database::new()
  // 1 UNION (2 INTERSECT 2) is {1, 2}; a flat left-to-right reading would answer {2}.
  inspect(
    setop_text(
      setop_run(db, "select 1 union select 2 intersect select 2 order by 1"),
    ),
    content="1 ; 2",
  )
  // (1 EXCEPT 2) UNION 2 is {1, 2}: EXCEPT and UNION share one precedence level.
  inspect(
    setop_text(
      setop_run(db, "select 1 except select 2 union select 2 order by 1"),
    ),
    content="1 ; 2",
  )
  // (1 UNION 2) EXCEPT 1 is {2}.
  inspect(
    setop_text(
      setop_run(db, "select 1 union select 2 except select 1 order by 1"),
    ),
    content="2",
  )
  // 1 EXCEPT (2 INTERSECT 2) is {1}.
  inspect(
    setop_text(
      setop_run(db, "select 1 except select 2 intersect select 2 order by 1"),
    ),
    content="1",
  )
  // A chained EXCEPT stays left-associative.
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1),(2),(3)) a(x) except select * from (values (2)) b(x) except select * from (values (3)) c(x) order by 1",
      ),
    ),
    content="1",
  )
}

///|
test "intersect and except unify branch types like union" {
  let db = Database::new()
  inspect(
    setop_text(
      setop_run(
        db, "select 1::TINYINT as k intersect select 1::BIGINT order by 1",
      ),
    ),
    content="1",
  )
  inspect(
    setop_text(
      setop_run(db, "select 1::TINYINT as k except select 2::BIGINT order by 1"),
    ),
    content="1",
  )
  // VARCHAR absorbs a scalar branch here too (oracle-checked on 2.0.1: `1 EXCEPT 'a'` is
  // VARCHAR and answers '1', and `1 INTERSECT '1'` matches after the same cast).
  inspect(setop_text(setop_run(db, "select 1 except select 'a'")), content="1")
  inspect(
    setop_text(setop_run(db, "select 1 intersect select '1'")),
    content="1",
  )
  // A pair the engine cannot unify exactly is still refused by name, exactly as for UNION.
  setop_expect_refused(db, "select 1 intersect select 1.5")
  setop_expect_refused(db, "select [1] except select 'a'")
}

///|
test "order by all sorts by every output column" {
  let db = Database::new()
  inspect(
    setop_text(
      setop_run(
        db, "select 5 as x, 4 as y union all select 5 as x, 6 as y order by all",
      ),
    ),
    content="5|4 ; 5|6",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select 5 as x, 4 as y union all select 5 as x, 6 as y order by all desc",
      ),
    ),
    content="5|6 ; 5|4",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select * from (values (1,'a'),(null,'b')) t(i,s) order by all nulls first",
      ),
    ),
    content="NULL|b ; 1|a",
  )
  // ALL applies to the OUTPUT columns, including an aggregate's, and cannot be mixed with
  // another key: the parser leaves the comma, so this is a parse error.
  inspect(
    setop_text(
      setop_run(
        db, "select b, count(*) as n from (values (1),(1),(2)) t(b) group by b order by all",
      ),
    ),
    content="1|2 ; 2|1",
  )
  match db.execute("select 1 as a order by all, a") {
    Ok(_) => fail("ORDER BY ALL mixed with another key must be rejected")
    Err(error) => inspect(error.category() is Parser, content="true")
  }
}

///|
/// ORDER BY ALL is expanded after binding, and the positional keys it produces must sort the
/// reference path the same way they sort the plan. This also pins that a bare integer in ORDER BY
/// is a POSITION in both routes: the reference path used to read it as a constant and silently
/// skip the sort.
test "order by all agrees between the plan path and the reference path" {
  let db = Database::new()
  let queries : Array[String] = [
    "select * from (values (1,'a'),(null,'b')) t(i,s) order by all desc", "select * from (values (1,'a'),(null,'b')) t(i,s) order by all nulls first",
    "select * from (values (3,'c'),(1,'a'),(2,'b')) t(i,s) order by 1 desc", "select b, count(*) as n from (values (1),(1),(2)) t(b) group by b order by all desc",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => setop_text(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => setop_text(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
}

///|
test "the reference path refuses set operations by name" {
  let db = Database::new()
  // The AST-walking reference path is an independent witness for the plan, but it does not
  // implement set operations. It must say so rather than answer the first branch, for every
  // kind: the four execute through the plan and the shared execute_set_op.
  for
    sql in [
      "select 1 union select 2", "select 1 intersect select 1", "select 1 except select 1",
      "select 1 intersect all select 1", "select 1 except all select 1",
    ] {
    match db.execute_reference(sql) {
      Ok(_) =>
        fail("the reference path must not answer a set operation partially")
      Err(error) => inspect(error.category() is NotSupported, content="true")
    }
  }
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
  // The LIST family is the one cross-type pair accepted: an empty list has element type NULL,
  // which is comparable with any element type, and the values compare structurally.
  inspect(
    setop_text(
      setop_run(
        db, "select [] is distinct from [1, 2], [] is not distinct from []",
      ),
    ),
    content="true|true",
  )
  // A LIST beside a NON-list is invalid SQL in the oracle too (`Unimplemented type for cast`),
  // so the two-argument call is a REJECTION, not a claim that the feature is missing.
  match db.execute("select \"IS DISTINCT FROM\"([1], 1)") {
    Ok(_) => fail("a list beside an integer has no equality")
    Err(error) => inspect(error.category() is Binder, content="true")
  }
  // Outside that family a cross-type pair stays a NAMED refusal: DuckDB coerces it and this
  // engine has no such rule, so answering with a rejection would be a hidden pass.
  setop_expect_refused(db, "select 1 is distinct from 'a'")
  setop_expect_refused(db, "select [1] is distinct from ['1']")
  setop_expect_refused(
    db, "select date '2000-01-01' is distinct from timestamp '2000-01-01'",
  )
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
