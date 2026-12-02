///|
/// Flatten a result into canonical text rows, with `NULL` spelled explicitly so a NULL
/// can never be confused with an empty string.
fn rows_of(output : QueryOutput) -> Array[String] {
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
  rows
}

///|
/// Rows as one newline-free string, so snapshots are unambiguous.
fn text_of(output : QueryOutput) -> String {
  rows_of(output).join(" ; ")
}

///|
/// Run one statement, failing the test with the engine message on error.
fn run(db : Database, sql : String) -> QueryOutput raise {
  match db.execute(sql) {
    Ok(output) => output
    Err(error) => fail("unexpected error for '" + sql + "': " + error.message())
  }
}

///|
test "select without from evaluates expressions" {
  let db = Database::new()
  let output = run(db, "select 1 as a, 2 + 3 * 4 as b, 10 / 4 as c")
  inspect(output.names.join(","), content="a,b,c")
  inspect(text_of(output), content="1|14|2.5")
}

///|
test "values relation with aliases and where" {
  let db = Database::new()
  let output = run(
    db, "select id, label from (values (1, 'a'), (2, NULL), (3, 'c')) as t(id, label) where id >= 2",
  )
  inspect(output.names.join(","), content="id,label")
  inspect(text_of(output), content="2|NULL ; 3|c")
}

///|
test "three valued logic" {
  let db = Database::new()
  // NULL AND FALSE is FALSE, NULL AND TRUE is NULL, NULL = NULL is NULL.
  inspect(text_of(run(db, "select null and false as a")), content="false")
  inspect(text_of(run(db, "select null and true as a")), content="NULL")
  inspect(text_of(run(db, "select null = null as a")), content="NULL")
  inspect(text_of(run(db, "select null is null as a")), content="true")
  inspect(text_of(run(db, "select null is not null as a")), content="false")
  inspect(text_of(run(db, "select true or null as a")), content="true")
}

///|
test "cast and implicit numeric widening" {
  let db = Database::new()
  inspect(text_of(run(db, "select cast('42' as bigint) as a")), content="42")
  // Oracle-checked: DuckDB rounds half away from zero, it does not truncate.
  inspect(text_of(run(db, "select cast(2.9 as integer) as a")), content="3")
  inspect(text_of(run(db, "select cast(-2.5 as integer) as a")), content="-3")
  inspect(
    text_of(run(db, "select 1 as a, 2.5 as b, 'x' as c")),
    content="1|2.5|x",
  )
  inspect(text_of(run(db, "select 1 < 2.5 as a")), content="true")
}

///|
test "create insert and select a table" {
  let db = Database::new()
  ignore(run(db, "create table t (id integer, name varchar)"))
  ignore(run(db, "insert into t values (1, 'one'), (2, 'two')"))
  let output = run(db, "select id, name from t where id > 1")
  inspect(text_of(output), content="2|two")
  // Inserting into a missing table is a catalog error, not a silent no-op.
  inspect(db.execute("insert into nope values (1)") is Err(_), content="true")
}

///|
test "limit and offset" {
  let db = Database::new()
  let sql = "select * from (values (1), (2), (3), (4)) as t(x)"
  inspect(text_of(run(db, sql + " limit 2")), content="1 ; 2")
  inspect(text_of(run(db, sql + " limit 2 offset 1")), content="2 ; 3")
  inspect(text_of(run(db, sql + " limit 0")), content="")
  inspect(text_of(run(db, sql + " offset 10")), content="")
}

///|
test "errors are classified, not just text" {
  let db = Database::new()
  match db.execute("select nope") {
    // Oracle-checked: DuckDB reports a missing column as a BINDER error, not a catalog one.
    // A missing *table* is the catalog case; see the corpus error_* cases.
    Err(error) => inspect(error.category() is Binder, content="true")
    Ok(_) => fail("expected a catalog error")
  }
  // Oracle-checked: DuckDB 2.0 `1 / 0` is DOUBLE division and yields Infinity, while
  // `1 % 0` raises Invalid Input. The engine must match both, not pick one policy.
  // The canonical rendering of a non-finite double is MoonBit's "Infinity"; the
  // comparator owns the cross-format normalization, not this test.
  inspect(text_of(run(db, "select 1 / 0 as a")), content="Infinity")
  match db.execute("select from") {
    Err(error) => inspect(error.category() is Parser, content="true")
    Ok(_) => fail("expected a parser error")
  }
  match db.execute("select 1 % 0 as a") {
    Err(error) => inspect(error.category() is InvalidInput, content="true")
    Ok(_) => fail("expected a modulo-by-zero error")
  }
  match db.execute("select distinct 1 as a") {
    Err(error) => inspect(error.category() is NotSupported, content="true")
    Ok(_) => fail("expected an unsupported error")
  }
  match db.execute("select * from (select 1) as s") {
    Err(error) => inspect(error.category() is NotSupported, content="true")
    Ok(_) => fail("expected a subquery NotSupported error")
  }
}

///|
test "chunking respects the vector size and preserves rows" {
  let db = Database::new()
  // 2050 rows crosses the 2048 default boundary, so the tail chunk is partial.
  let pieces : Array[String] = []
  for i = 0; i < 2050; i = i + 1 {
    pieces.push("(" + i.to_string() + ")")
  }
  let sql = "select * from (values " + pieces.join(",") + ") as t(x)"
  let output = run(db, sql)
  inspect(output.chunks.length(), content="2")
  inspect(output.chunks[0].row_count, content="2048")
  inspect(output.chunks[1].row_count, content="2")
  let rows = rows_of(output)
  inspect(rows.length(), content="2050")
  inspect(rows[2049], content="2049")
}

///|
test "order by sorts and places NULLs last by default" {
  let db = Database::new()
  let sql = "select x from (values (2), (null), (1)) as t(x) order by x"
  inspect(text_of(run(db, sql)), content="1 ; 2 ; NULL")
  inspect(text_of(run(db, sql + " desc")), content="2 ; 1 ; NULL")
  inspect(text_of(run(db, sql + " nulls first")), content="NULL ; 1 ; 2")
  // Sorting must happen before LIMIT or `order by x limit n` returns an arbitrary n.
  inspect(
    text_of(
      run(db, "select x from (values (3), (1), (2)) as t(x) order by x limit 2"),
    ),
    content="1 ; 2",
  )
}

///|
test "between and in desugar to comparisons with correct NULL behaviour" {
  let db = Database::new()
  inspect(text_of(run(db, "select 2 between 1 and 3 as a")), content="true")
  inspect(
    text_of(run(db, "select 2 not between 1 and 3 as a")),
    content="false",
  )
  inspect(text_of(run(db, "select null between 1 and 3 as a")), content="NULL")
  inspect(text_of(run(db, "select 2 in (1, 2, 3) as a")), content="true")
  inspect(text_of(run(db, "select 2 not in (1, 3) as a")), content="true")
  // `NULL IN (...)` is NULL, not false: the OR chain must keep three-valued logic.
  inspect(text_of(run(db, "select null in (1, 2) as a")), content="NULL")
}

///|
test "aggregates: counts, empty input, and NULL grouping keys" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select count(*) as n from (values (1), (2), (3)) as t(x)")),
    content="3",
  )
  // COUNT(expr) skips NULLs; COUNT(*) does not.
  inspect(
    text_of(
      run(db, "select count(x) as n from (values (1), (null), (2)) as t(x)"),
    ),
    content="2",
  )
  // An aggregated query without GROUP BY still returns one row over empty input.
  inspect(
    text_of(run(db, "select sum(x) as s from (values (1)) as t(x) where x > 5")),
    content="NULL",
  )
  // NULL is a grouping key like any other, and groups together.
  inspect(
    text_of(
      run(
        db, "select x, count(*) as n from (values (1), (null), (null)) as t(x) group by x order by x",
      ),
    ),
    content="1|1 ; NULL|2",
  )
  inspect(
    text_of(
      run(
        db, "select min(x) as lo, max(x) as hi from (values (3), (1), (2)) as t(x)",
      ),
    ),
    content="1|3",
  )
}

///|
/// Scalar function calls parse as calls rather than as a column plus trailing input.
///
/// Before the `Expr::Call` node existed, a name followed by `(` parsed as a column reference and
/// the parenthesis was left over, which is how every function query was refused with
/// "unexpected trailing input".
test "scalar functions: parse, type and evaluate" {
  let db = Database::new()
  inspect(text_of(run(db, "select upper('abc')")), content="ABC")
  inspect(text_of(run(db, "select lower('ABC')")), content="abc")
  inspect(text_of(run(db, "select length('hello')")), content="5")
  inspect(text_of(run(db, "select abs(-7)")), content="7")
  inspect(text_of(run(db, "select coalesce(null, 42)")), content="42")
  inspect(text_of(run(db, "select concat('a', 'b')")), content="ab")
  inspect(
    text_of(run(db, "select replace('banana', 'an', 'X')")),
    content=(
      #|bXana
    ),
  )
}

///|
/// An unknown function is an explicit refusal that names what is supported.
test "scalar functions: unknown name is refused, not guessed" {
  let db = Database::new()
  match db.execute("select not_a_function(1)") {
    Ok(_) => fail("an unknown function must not execute")
    Err(error) =>
      inspect(error.message().contains("not implemented"), content="true")
  }
}

///|
/// `range()` is desugared into a VALUES source at parse time, so it needs no planner support.
test "range() yields integers" {
  let db = Database::new()
  inspect(text_of(run(db, "select i from range(3) t(i)")), content="0 ; 1 ; 2")
  inspect(
    text_of(run(db, "select i from range(2, 5) t(i)")),
    content="2 ; 3 ; 4",
  )
  inspect(
    text_of(run(db, "select i from range(0, 6, 2) t(i)")),
    content="0 ; 2 ; 4",
  )
}

///|
/// `CREATE TABLE ... AS SELECT` derives its schema from the query.
///
/// Upstream's files open with this statement; without it the harness skips every remaining step
/// in the file, so this one feature decides whether 73 steps can be judged at all.
test "create table as select derives schema from the query" {
  let db = Database::new()
  ignore(run(db, "create table t as select 1 as a, 2 as b"))
  inspect(text_of(run(db, "select a, b from t")), content="1|2")
  // The derived types come from the query too.
  ignore(run(db, "create table r as select i%5 as g from range(10) t(i)"))
  inspect(text_of(run(db, "select count(*) from r")), content="10")
}

///|
/// `INSERT INTO t SELECT ...` fills a table from a query.
test "insert into select" {
  let db = Database::new()
  ignore(run(db, "create table t(i integer)"))
  ignore(run(db, "insert into t select i from range(5) r(i)"))
  inspect(text_of(run(db, "select count(*) from t")), content="5")
}

///|
/// Dates and timestamps render as ISO text, not as their internal counts.
///
/// They used to print the raw day and microsecond counts, which is a plausible-looking wrong answer
/// rather than a refusal -- and no test caught it, because no corpus case returned a date.
test "dates and timestamps render as iso text" {
  inspect(date_string(0L), content="1970-01-01")
  inspect(date_string(-1L), content="1969-12-31")
  inspect(date_string(days_from_civil(1992, 1, 1)), content="1992-01-01")
  inspect(date_string(days_from_civil(2024, 2, 29)), content="2024-02-29")
  let (y, m, d) = civil_from_days(days_from_civil(2000, 12, 31))
  inspect(y, content="2000")
  inspect(m, content="12")
  inspect(d, content="31")
  inspect(timestamp_string(0L), content="1970-01-01 00:00:00")
  inspect(timestamp_string(86400000000L), content="1970-01-02 00:00:00")
  inspect(timestamp_string(-1000000L), content="1969-12-31 23:59:59")
}

///|
/// `DATE '...'` and `TIMESTAMP '...'` literals parse to the internal counts and render back as
/// ISO text. The lookahead keeps `date` usable as a column name.
test "date and timestamp literals" {
  let db = Database::new()
  inspect(text_of(run(db, "select date '1992-01-01'")), content="1992-01-01")
  inspect(
    text_of(run(db, "select timestamp '1970-01-02 03:04:05'")),
    content="1970-01-02 03:04:05",
  )
  inspect(text_of(run(db, "select date '2024-02-29'")), content="2024-02-29")
}

///|
/// `COUNT(DISTINCT x)` counts distinct non-NULL values; NULLs are not a value to count.
test "count distinct" {
  let db = Database::new()
  ignore(run(db, "create table t(a integer)"))
  ignore(run(db, "insert into t values (1), (1), (2), (null)"))
  inspect(text_of(run(db, "select count(distinct a) from t")), content="2")
  inspect(text_of(run(db, "select count(a) from t")), content="3")
  inspect(text_of(run(db, "select count(distinct 1)")), content="1")
  // `COUNT(DISTINCT *)` is rejected, matching DuckDB.
  match db.execute("select count(distinct *) from t") {
    Ok(_) => fail("count(distinct *) must not execute")
    Err(_) => ()
  }
}

///|
/// `quantile_cont` is exact: sort the group and interpolate, matching DuckDB's definition.
test "quantile_cont interpolates" {
  let db = Database::new()
  ignore(run(db, "create table q(v double)"))
  ignore(run(db, "insert into q values (1), (2), (3), (4)"))
  inspect(text_of(run(db, "select quantile_cont(v, 0) from q")), content="1")
  inspect(
    text_of(run(db, "select quantile_cont(v, 0.5) from q")),
    content="2.5",
  )
  inspect(text_of(run(db, "select quantile_cont(v, 1) from q")), content="4")
}

///|
/// Searched `CASE` picks the first true WHEN, else the ELSE, else NULL.
test "case when" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select case when 1 = 1 then 7 else 8 end")),
    content="7",
  )
  inspect(
    text_of(run(db, "select case when 1 = 2 then 7 else 8 end")),
    content="8",
  )
  inspect(text_of(run(db, "select case when 1 = 2 then 7 end")), content="NULL")
}

///|
/// `arg_max`/`arg_min` are not implemented, and that must stay an explicit refusal.
///
/// Pinned deliberately: these are the functions most likely to be implemented next, and a partial
/// implementation that answers plausibly rather than correctly is the failure mode this project has
/// hit three times. If this test starts failing because the functions now work, delete it and add a
/// real assertion -- do not update it to accept whatever comes back.
test "arg_max is refused rather than answered wrongly" {
  let db = Database::new()
  ignore(run(db, "create table t(v integer, k integer)"))
  ignore(run(db, "insert into t values (10, 1), (20, 2)"))
  match db.execute("select arg_max(v, k) from t") {
    Ok(output) => fail("arg_max must not be answered yet: " + text_of(output))
    Err(error) =>
      inspect(error.message().contains("not implemented"), content="true")
  }
}

///|
/// A date-only timestamp is midnight, and a one-digit hour is legal.
test "timestamp literal accepts date-only and one-digit hour" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select timestamp '1992-01-01'")),
    content="1992-01-01 00:00:00",
  )
  inspect(
    text_of(run(db, "select timestamp '2024-06-22 9:00:00'")),
    content="2024-06-22 09:00:00",
  )
}
///|
/// `CREATE SEQUENCE` and `nextval` are not implemented, and that must stay an explicit refusal.
///
/// Same reasoning as the `arg_max` guard: `nextval` is stateful per row and the scalar registry is
/// pure, so a partial implementation would be tempting and wrong. When this starts failing because
/// the feature works, replace it with a real assertion rather than relaxing it.
test "create sequence and nextval are refused rather than answered wrongly" {
  let db = Database::new()
  match db.execute("create sequence s") {
    Ok(_) => fail("create sequence must not be accepted yet")
    Err(_) => ()
  }
}
