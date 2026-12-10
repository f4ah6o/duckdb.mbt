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
/// DOUBLE absorbs the numeric branches DuckDB's common type calls DOUBLE.
///
/// Oracle-checked on 2.0.1 with `typeof` over the union: INTEGER, BIGINT, HUGEINT, FLOAT and
/// DECIMAL beside DOUBLE all answer DOUBLE, because DuckDB casts the other branch through its
/// ordinary DOUBLE cast. The corpus case that needed this is the `CREATE TABLE inf_test AS
/// SELECT 1.0/0.0 AS inf_col, 2.0 AS normal_col UNION ALL SELECT 2.0, 3.0` statement in
/// test_stddev.test: the engine types `1.0/0.0` as DOUBLE and the literal `2.0` as DECIMAL(2,1),
/// and the oracle's common type is DOUBLE.
///
/// A pair whose common type would be FLOAT stays refused: this engine renders a FLOAT value
/// `2.0` as `2` where the oracle writes `2.0`, so that pair is a named gap rather than a value
/// this test could pin. A DECIMAL width rule stays refused for the same reason -- it is a rule of
/// its own, not a widening.
///
/// `setop_text` uses the CANONICAL form, which prints a non-finite double as `Infinity` and an
/// integral one as `2`; DuckDB's DISPLAY of those same values is `inf` and `2.0`. The canonical
/// text is the engine's value identity (what the SLT renderer replaces with the display form for
/// an `R`/`I` column), so the snapshots below are the right place to pin it.
test "union unifies DOUBLE with the numeric branches the oracle calls DOUBLE" {
  let db = Database::new()
  let decimal_inf = setop_run(db, "select 1.0/0.0 as x union all select 2.0")
  inspect(
    setop_text(decimal_inf),
    content=(
      #|Infinity ; 2
    ),
  )
  inspect(decimal_inf.types[0].sql_name(), content="DOUBLE")
  let from_integer = setop_run(db, "select 1 as x union all select 2.5::DOUBLE")
  inspect(setop_text(from_integer), content="1 ; 2.5")
  inspect(from_integer.types[0].sql_name(), content="DOUBLE")
  // FLOAT widens to DOUBLE, and 0.1 keeps the exact double the widening produces: the oracle
  // answers 0.10000000149011612 for the same query.
  let from_float = setop_run(
    db, "select 0.1::FLOAT as x union all select 1.23::DOUBLE",
  )
  inspect(setop_text(from_float), content="0.10000000149011612 ; 1.23")
  inspect(from_float.types[0].sql_name(), content="DOUBLE")
  // The corpus statement itself, with the DECIMAL column beside the DOUBLE one.
  ignore(
    setop_run(
      db, "create table inf_test as select 1.0/0.0 as inf_col, 2.0 as normal_col union all select 2.0, 3.0",
    ),
  )
  let stored = setop_run(db, "select inf_col, normal_col from inf_test")
  inspect(
    setop_text(stored),
    content=(
      #|Infinity|2.0 ; 2|3.0
    ),
  )
  inspect(stored.types[0].sql_name(), content="DOUBLE")
  inspect(
    stored.types[1].sql_name(),
    content=(
      #|DECIMAL(2,1)
    ),
  )
  // FLOAT as a RESULT, and the DECIMAL width rule, stay refused by name.
  setop_expect_refused(db, "select 2.0::FLOAT as x union all select 2.0")
  setop_expect_refused(db, "select 1 as x union all select 1.5")
  setop_expect_refused(
    db, "select 1.0::DECIMAL(2,1) as x union all select 2.00::DECIMAL(3,2)",
  )
}

///|
/// LIST branches unify ELEMENT by element, and the elements are then cast one by one.
///
/// Oracle-checked on 2.0.1 with `typeof` over the union: `SELECT [i] FROM range(1000) UNION ALL
/// SELECT [NULL]` is BIGINT[] (the all-NULL list has element type NULL, which adopts BIGINT),
/// `SELECT [1,2,3] UNION ALL SELECT [] UNION ALL SELECT [NULL]` is INTEGER[], INTEGER[] beside
/// BIGINT[] is BIGINT[], and `SELECT [1] UNION ALL SELECT ['a']` is VARCHAR[] with elements 1
/// and 'a'. A pair of lists whose ELEMENTS do not unify is refused, never guessed:
/// `SELECT [1] UNION ALL SELECT [2.0]` is DECIMAL(11,1)[] on the oracle, which is the DECIMAL
/// width rule this engine does not implement.
test "union unifies LIST branches by their element types" {
  let db = Database::new()
  // The corpus cases: `[i]` over range() is BIGINT[] and an all-NULL list adopts it.
  let with_null = setop_run(
    db, "select [i] as l from range(3) t(i) union all select [null]",
  )
  inspect(setop_text(with_null), content="[0] ; [1] ; [2] ; [NULL]")
  inspect(with_null.types[0].sql_name(), content="BIGINT[]")
  let with_empty = setop_run(
    db, "select [1, 2, 3] as l union all select [] union all select [null] union all select [7, 8]",
  )
  inspect(setop_text(with_empty), content="[1, 2, 3] ; [] ; [NULL] ; [7, 8]")
  inspect(with_empty.types[0].sql_name(), content="INTEGER[]")
  // Integer widening and VARCHAR absorption apply INSIDE the list, by the scalar rules.
  let widened = setop_run(
    db, "select [1]::INTEGER[] as l union all select [2]::BIGINT[]",
  )
  inspect(setop_text(widened), content="[1] ; [2]")
  inspect(widened.types[0].sql_name(), content="BIGINT[]")
  let as_text = setop_run(db, "select [1] as l union all select ['a']")
  inspect(setop_text(as_text), content="[1] ; [a]")
  inspect(as_text.types[0].sql_name(), content="VARCHAR[]")
  // The element rule recurses, and the corpus `lists` table keeps UNNEST's element type.
  let nested = setop_run(db, "select [[1]] as l union all select [[null]]")
  inspect(setop_text(nested), content="[[1]] ; [[NULL]]")
  inspect(nested.types[0].sql_name(), content="INTEGER[][]")
  ignore(
    setop_run(
      db, "create table lists as select [1,2,3] l union all select [4,5] union all select [] union all select [null] union all select [7, 8]",
    ),
  )
  let lists_type = setop_run(db, "select l from lists")
  inspect(lists_type.types[0].sql_name(), content="INTEGER[]")
  inspect(
    setop_text(setop_run(db, "select unnest(l) from lists where l is not null")),
    content=(
      #|1 ; 2 ; 3 ; 4 ; 5 ; NULL ; 7 ; 8
    ),
  )
  // A pair of lists whose ELEMENTS do not unify stays refused, and so does a nested branch
  // beside a scalar VARCHAR (the scalar-only VARCHAR rule).
  setop_expect_refused(db, "select [1] as l union all select [2.0]")
  setop_expect_refused(db, "select [1] union all select 'a'")
}

///|
/// The corpus statements that were refused as `set operation with different column types` now
/// run and answer the values the corpus asks for.
///
/// The four statements are the `CREATE TABLE ... UNION ALL ...` steps of test_any_value.test,
/// test_stddev.test, test_top_n_lists.test and unnest_table_function.test. test_stddev.test's
/// `inf_test` is pinned in the DOUBLE test above; the other three are pinned here.
///
/// The struct column of `five_complex` is typed `STRUCT(a INTEGER)` rather than the oracle's
/// `STRUCT(a BIGINT)` because this engine's select-list alias resolution shadows the FROM column
/// `i` with the earlier `i::integer AS i` item (a documented divergence with its own skip reason
/// in the SLT report). The VALUES are DuckDB's, and a `query` step compares values, so the
/// corpus case is judged on the part this change is about; the field type is not pinned here
/// because pinning it would enshrine that separate gap.
test "the corpus set-operation cases over mixed column types execute" {
  let db = Database::new()
  ignore(
    setop_run(
      db, "create table five_complex as select 1 as i, null::varchar as s, null::bigint[] as l, null as r union all select i::integer as i, i::varchar as s, [i] as l, {'a': i} as r from range(1, 6, 1) t1(i)",
    ),
  )
  // test_any_value.test asks for exactly this row, then a GROUP BY over the same three columns.
  let complex = setop_run(
    db, "select any_value(s), any_value(l), any_value(r) from five_complex",
  )
  inspect(setop_text(complex), content="1|[1]|{'a': 1}")
  inspect(complex.types[0].sql_name(), content="VARCHAR")
  inspect(complex.types[1].sql_name(), content="BIGINT[]")
  inspect(
    setop_text(
      setop_run(
        db, "select i % 3 as g, any_value(s), any_value(l), any_value(r) from five_complex group by 1 order by 1",
      ),
    ),
    content="0|3|[3]|{'a': 3} ; 1|1|[1]|{'a': 1} ; 2|2|[2]|{'a': 2}",
  )
  // test_top_n_lists.test: `[i]` over range() is BIGINT[] and the all-NULL list adopts it, so
  // the table is 1000 list rows plus three `[NULL]` rows, and ordering is the LIST order.
  ignore(
    setop_run(
      db, "create table top_n_lists as select [i] l from range(1000) tbl(i) union all select [null] l from range(3)",
    ),
  )
  inspect(
    setop_text(setop_run(db, "select count(*) from top_n_lists")),
    content="1003",
  )
  let ordered = setop_run(
    db, "select l from top_n_lists order by l nulls first limit 5",
  )
  inspect(setop_text(ordered), content="[0] ; [1] ; [2] ; [3] ; [4]")
  inspect(ordered.types[0].sql_name(), content="BIGINT[]")
  inspect(
    setop_text(
      setop_run(
        db, "select l from top_n_lists order by l nulls first limit 3 offset 1000",
      ),
    ),
    content="[NULL] ; [NULL] ; [NULL]",
  )
  // unnest_table_function.test's `lists` table: the empty list contributes no row to the
  // unnesting, the `[NULL]` list contributes one NULL row.
  ignore(
    setop_run(
      db, "create table lists as select [1,2,3] l union all select [4,5] union all select [] union all select [null] union all select [7, 8]",
    ),
  )
  let unnested = setop_run(
    db, "select unnest(l) from lists where l is not null",
  )
  inspect(setop_text(unnested), content="1 ; 2 ; 3 ; 4 ; 5 ; NULL ; 7 ; 8")
  inspect(unnested.types[0].sql_name(), content="INTEGER")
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
  // A pair with a common comparison type is coerced first, exactly as `=`/`!=` coerce it
  // (measured on 2.0.1: [1] IS DISTINCT FROM ['1'] is false -- the lists compare as text -- and
  // DATE beside TIMESTAMP casts to the timestamp).
  inspect(
    setop_text(
      setop_run(
        db, "select [1] is distinct from ['1'], [1] is distinct from ['2']",
      ),
    ),
    content="false|true",
  )
  inspect(
    setop_text(
      setop_run(
        db, "select date '2000-01-01' is distinct from timestamp '2000-01-01 00:00:00'",
      ),
    ),
    content="false",
  )
  // A pair with NO common comparison type stays a NAMED refusal: DuckDB coerces it (and a
  // non-numeric text is a Conversion error there) and this engine has no such rule, so
  // answering with a rejection would be a hidden pass.
  inspect(
    setop_text(
      setop_run(db, "select 1 is distinct from '1', 1 is distinct from '2'"),
    ),
    content="false|true",
  )
  match db.execute("select 1 is distinct from 'a'") {
    Ok(_) =>
      fail("non-numeric text compared with integer must raise Conversion error")
    Err(error) => inspect(error.category() is Conversion, content="true")
  }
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
