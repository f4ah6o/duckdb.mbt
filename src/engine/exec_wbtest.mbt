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
/// A VALUES column whose cells are all NULL has the type NULL, and NULL is not a CAST
/// target. It must be built by copying the cells, not by casting them to themselves: the
/// identity cast used to be routed through `cast_scalar` and raised `CAST to NULL`.
/// Oracle-checked against DuckDB 2.0.1: the column's type is NULL, and `UNION ALL` over the
/// same shape keeps it NULL.
test "values with an all-NULL column builds and unions" {
  let db = Database::new()
  let output = run(
    db, "select a, b from (values (1, null), (2, null)) as t(a, b)",
  )
  inspect(output.names.join(","), content="a,b")
  inspect(text_of(output), content="1|NULL ; 2|NULL")
  inspect(
    text_of(
      run(
        db, "select a, b from (select * from (values (1, null), (2, null)) t(a, b) union all select * from (values (3, null)) u(a, b)) s",
      ),
    ),
    content="1|NULL ; 2|NULL ; 3|NULL",
  )
  // The unified type survives the union: both columns keep the types the VALUES built.
  inspect(
    text_of(
      run(
        db, "select typeof(a), typeof(b) from (values (1, null), (2, null)) t(a, b)",
      ),
    ),
    content="INTEGER|NULL ; INTEGER|NULL",
  )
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
/// `IS [NOT] TRUE` / `IS [NOT] FALSE` / `IS [NOT] UNKNOWN` is the TOTAL boolean test, not
/// `=` against a boolean. The first fourteen cases are test_boolean_test.test's own rows; the
/// rest are measured on 2.0.1 to pin the rule the desugaring rests on:
///
/// * `NULL IS TRUE` is false and `NULL IS NOT TRUE` is true, while `NULL = TRUE` is NULL.
/// * The operand is CAST to BOOLEAN first, so `42 IS TRUE`, `1.5 IS TRUE` and
///   `'nan'::DOUBLE IS TRUE` are true and `0 IS TRUE` / `'-0.0'::DOUBLE IS TRUE` are false.
/// * `IS UNKNOWN` is `IS NULL` with no cast: `DATE '2020-01-01' IS UNKNOWN` is false rather
///   than the DATE-to-BOOLEAN conversion error that `IS TRUE` raises.
test "IS TRUE/FALSE/UNKNOWN is a total predicate" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select true is true, false is true, null is true, 42 is true, 0 is true",
      ),
    ),
    content="true|false|false|true|false",
  )
  inspect(
    text_of(
      run(
        db, "select true is not true, false is not true, null is not true, 42 is not true, 0 is not true",
      ),
    ),
    content="false|true|true|false|true",
  )
  inspect(
    text_of(
      run(
        db, "select null is unknown, 42 is unknown, null is not unknown, 42 is not unknown",
      ),
    ),
    content="true|false|false|true",
  )
  inspect(
    text_of(
      run(db, "select null is false, 0 is false, 42 is false, 42 is not false"),
    ),
    content="false|true|false|true",
  )
  // The total rule is exactly where `=` differs: the NULL row is NULL for `=` and FALSE/TRUE
  // for the IS test.
  inspect(
    text_of(run(db, "select null = true, null is true, null is not true")),
    content="NULL|false|true",
  )
  // The CAST owns truthiness, so every numeric zero spelling is false and every non-zero is
  // true, including NaN; a VARCHAR goes through DuckDB's boolean text grammar.
  inspect(
    text_of(
      run(
        db, "select 'true' is true, 1.5 is true, '-0.0'::double is true, 'nan'::double is true",
      ),
    ),
    content="true|true|false|true",
  )
  // UNKNOWN is IS NULL and does not consult the cast.
  inspect(
    text_of(run(db, "select date '2020-01-01' is unknown")),
    content="false",
  )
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
test "cast: string to integer uses DuckDB's numeric grammar" {
  let db = Database::new()
  // Oracle-checked against DuckDB 2.0.1 (test_exponent_in_cast): the exponent form is a
  // number, and the surrounding whitespace is ignored.
  inspect(text_of(run(db, "select cast('1e1' as integer) as a")), content="10")
  inspect(
    text_of(run(db, "select cast('  1e1  ' as integer) as a")),
    content="10",
  )
  inspect(
    text_of(run(db, "select cast('1.5e1' as integer) as a")),
    content="15",
  )
  inspect(text_of(run(db, "select cast('1e1' as double) as a")), content="10")
  // Rounding is half away from zero, and it is decided on the EXACT digits: routing
  // '9223372036854775807.4' through a Double would overflow or drop the deciding digit.
  inspect(text_of(run(db, "select cast('1.5' as integer) as a")), content="2")
  inspect(text_of(run(db, "select cast('-1.5' as integer) as a")), content="-2")
  inspect(text_of(run(db, "select cast('.5' as integer) as a")), content="1")
  inspect(
    text_of(run(db, "select cast('9007199254740993' as bigint) as a")),
    content="9007199254740993",
  )
  inspect(
    text_of(run(db, "select cast('9223372036854775807.4' as bigint) as a")),
    content="9223372036854775807",
  )
  // Malformed or out-of-range text is a conversion error, not a plausible value.
  inspect(db.execute("select cast('e1' as integer)") is Err(_), content="true")
  inspect(db.execute("select cast('1e' as integer)") is Err(_), content="true")
  inspect(
    db.execute("select cast('1e100' as bigint)") is Err(_),
    content="true",
  )
  inspect(db.execute("select cast('  E1' as double)") is Err(_), content="true")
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
/// LIMIT and OFFSET: a NULL argument means "no restriction", and a value above the row budget
/// keeps every row.
///
/// Both were measured on the pinned 2.0.1 oracle while pinning `EXECUTE name(NULL)` (a prepared
/// statement is how a NULL reaches the clause without writing it): `SELECT * FROM range(3) LIMIT
/// NULL` returns all three rows, `LIMIT NULL OFFSET 1` returns rows 1 and 2, and `LIMIT
/// 9223372036854775807` returns all three. The engine used to raise "LIMIT must not be NULL" and
/// to narrow the BIGINT through Int32 (wrapping to -1 and returning no rows), which are the two
/// silent wrong answers this test pins shut.
test "limit and offset: NULL means no restriction and a huge value does not wrap" {
  let db = Database::new()
  let sql = "select x from (values (1), (2), (3)) as t(x)"
  inspect(text_of(run(db, sql + " limit null")), content="1 ; 2 ; 3")
  inspect(text_of(run(db, sql + " offset null")), content="1 ; 2 ; 3")
  inspect(text_of(run(db, sql + " limit null offset 1")), content="2 ; 3")
  inspect(text_of(run(db, sql + " limit 2 offset null")), content="1 ; 2")
  inspect(
    text_of(run(db, sql + " limit 9223372036854775807")),
    content="1 ; 2 ; 3",
  )
  inspect(text_of(run(db, sql + " offset 9223372036854775807")), content="")
  // A negative argument is still the Binder error DuckDB reports ("cannot be negative").
  let negative = db.execute(sql + " limit -1")
  inspect(negative is Err(_), content="true")
  match negative {
    Err(error) => inspect(error.category().name(), content="binder")
    Ok(_) => fail("a negative LIMIT must be rejected")
  }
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
  // A DISTINCT is implemented, so the same statement is an ordinary query here; the
  // refusal that used to guard this line is covered by the DISTINCT tests below.
  inspect(text_of(run(db, "select distinct 1 as a")), content="1")
  // `FROM (SELECT ...)` used to be refused as "subquery in FROM"; derived tables are
  // implemented, so this is now an ordinary query over the inner result. The remaining
  // FROM-clause refusals (LATERAL, redundant parentheses) are covered by derived_wbtest.mbt.
  inspect(text_of(run(db, "select * from (select 1) as s")), content="1")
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
  // `ALL` is DuckDB's explicit no-DISTINCT marker: `AVG(ALL x)` is `AVG(x)`. Measured on
  // 2.0.1, it is accepted in every aggregate's argument list, while `COUNT(ALL)` stays a parse
  // error ("ALL requires at least one argument") and is not silently read as `COUNT(*)`.
  inspect(
    text_of(
      run(
        db, "select count(all x) as c, sum(all x) as s, avg(all x) as a from (values (1), (2)) t(x)",
      ),
    ),
    content="2|3|1.5",
  )
  match db.execute("select count(all) from (values (1)) t(x)") {
    Ok(_) => fail("COUNT(ALL) must not be read as COUNT(*)")
    Err(error) => inspect(error.category().name(), content="parser")
  }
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
  // DuckDB replaces every non-overlapping occurrence, left to right. This used to pin
  // 'bXana' -- `String::replace` replaces only the first match -- which was a plausible wrong
  // value that stayed hidden behind the `rowid` refusal of the SQLLogicTest that exercises it.
  // Oracle 2.0.1: replace('banana','an','X') = bXXa, replace('aardvark','a','x') = xxrdvxrk.
  inspect(
    text_of(run(db, "select replace('banana', 'an', 'X')")),
    content=(
      #|bXXa
    ),
  )
  inspect(
    text_of(run(db, "select replace('aardvark', 'a', 'x')")),
    content="xxrdvxrk",
  )
  // Non-overlapping: 'aaaa' has two 'aa' matches, not three.
  inspect(text_of(run(db, "select replace('aaaa', 'aa', 'b')")), content="bb")
  // An empty source matches nothing in DuckDB; the input comes back unchanged.
  inspect(text_of(run(db, "select replace('abc', '', 'X')")), content="abc")
}

///|
/// A name DuckDB does not have is DuckDB's own Catalog error; a real DuckDB function this
/// engine has not implemented keeps a NAMED refusal. Both measured on 2.0.1:
/// `SELECT not_a_function(1)` is `Catalog Error: Scalar Function with name not_a_function does
/// not exist!`, while `SELECT uuid()` answers a UUID there. Reporting the second as a Catalog
/// error would claim DuckDB has no `uuid`, and reporting the first as a refusal would leave
/// nothing to implement.
test "scalar functions: unknown name is a Catalog error, unimplemented name stays a refusal" {
  let db = Database::new()
  match db.execute("select not_a_function(1)") {
    Ok(_) => fail("an unknown function must not execute")
    Err(error) => {
      inspect(error.category().name(), content="catalog")
      inspect(
        error
        .message()
        .contains("Scalar Function with name not_a_function does not exist"),
        content="true",
      )
    }
  }
  match db.execute("select uuid()") {
    Ok(_) => fail("uuid() is not implemented and must not execute")
    Err(error) => {
      inspect(error.category().name(), content="not_supported")
      inspect(
        error.message().contains("uuid is not implemented"),
        content="true",
      )
    }
  }
}

///|
/// An aggregate name is a call only when `(` follows it. DuckDB accepts a column that shares an
/// aggregate's name (`select sum from t(sum)`), and adding FIRST/LAST to the aggregate table
/// must not make those columns unreadable.
test "a bare aggregate name is a column reference" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select first from (values (1)) t(first)")),
    content="1",
  )
  inspect(
    text_of(run(db, "select last from (values (1)) t(last)")),
    content="1",
  )
  inspect(text_of(run(db, "select sum from (values (1)) t(sum)")), content="1")
  inspect(
    text_of(run(db, "select count from (values (1)) t(count)")),
    content="1",
  )
  // The call spelling still parses and still aggregates.
  inspect(
    text_of(run(db, "select count(*) from (values (1), (2)) t(x)")),
    content="2",
  )
}

///|
/// `range()` is a generated source: the node carries the parameters and the row count, and the
/// scan creates the rows it is asked for. That is why an empty range still has a schema and why
/// a prefix or a count does not pay for the whole range.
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
/// `range(DATE, DATE, INTERVAL step)` is the measured temporal overload: TIMESTAMP rows, START
/// inclusive, STOP exclusive, and `ceil(|stop - start| / |step|)` rows. The corpus's
/// `test_avg.test` builds its timestamp table with it, and the two averages below were measured
/// on 2.0.1 (30 rows averaging to 2024-11-15 12:00:00 and 206 rows averaging to 11:57:30).
test "range() over DATE bounds with an INTERVAL step yields timestamps" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select * from range('2024-11-01'::DATE, '2024-12-01'::DATE, INTERVAL 1 DAY) t(ts) limit 2",
      ),
    ),
    content="2024-11-01 00:00:00 ; 2024-11-02 00:00:00",
  )
  inspect(
    text_of(
      run(
        db, "select count(*), min(ts), max(ts) from range('2024-11-01'::DATE, '2024-12-01'::DATE, INTERVAL 1 DAY) t(ts)",
      ),
    ),
    content="30|2024-11-01 00:00:00|2024-11-30 00:00:00",
  )
  // A partial final step still counts: 24 hours by 5 gives 5 rows, and 24 by 25 gives 1 (the
  // inclusive start), while a start EQUAL to the stop gives none.
  inspect(
    text_of(
      run(
        db, "select count(*) from range(DATE '2024-11-01', DATE '2024-11-02', INTERVAL 5 HOUR)",
      ),
    ),
    content="5",
  )
  inspect(
    text_of(
      run(
        db, "select count(*) from range(DATE '2024-11-01', DATE '2024-11-02', INTERVAL 25 HOUR)",
      ),
    ),
    content="1",
  )
  inspect(
    text_of(
      run(
        db, "select count(*) from range(DATE '2024-11-01', DATE '2024-11-01', INTERVAL 1 DAY)",
      ),
    ),
    content="0",
  )
  inspect(
    text_of(
      run(
        db, "select count(*) from range(DATE '2024-11-02', DATE '2024-11-01', INTERVAL '-1 day')",
      ),
    ),
    content="1",
  )
  // The column is TIMESTAMP and keeps the range() naming rules.
  inspect(
    text_of(
      run(
        db, "select typeof(ts) from range(DATE '2024-11-01', DATE '2024-11-02', INTERVAL 1 HOUR) t(ts) limit 1",
      ),
    ),
    content="TIMESTAMP",
  )
  inspect(
    run(
      db, "select * from range(DATE '2024-11-01', DATE '2024-11-01', INTERVAL 1 DAY)",
    ).names.join(","),
    content="range",
  )
  // The corpus's second table: one day by 7 minutes is 206 rows (the last is 23:55).
  inspect(
    text_of(
      run(
        db, "select count(*), max(ts) from range('2024-11-01'::DATE, '2024-11-02'::DATE, INTERVAL 7 MINUTES) t(ts)",
      ),
    ),
    content="206|2024-11-01 23:55:00",
  )
  // Shapes whose row set is not a fixed number of microseconds or whose bounds are not
  // constants are refused by name, never approximated.
  inspect(
    refusal_of(
      db, "select * from range(DATE '2024-11-01', DATE '2024-12-01', INTERVAL 1 MONTH)",
    ).contains("calendar interval step"),
    content="true",
  )
  inspect(
    refusal_of(
      db, "select * from range(TIMESTAMP '2024-11-01', TIMESTAMP '2024-11-02', INTERVAL 1 HOUR)",
    ).contains("TIMESTAMP bound"),
    content="true",
  )
  // Measured on 2.0.1: a zero step is the Binder Error "interval cannot be 0!".
  match
    db.execute(
      "select * from range(DATE '2024-11-01', DATE '2024-11-02', INTERVAL 0 DAY)",
    ) {
    Ok(_) => fail("a zero interval step must not be accepted")
    Err(error) => inspect(error.category().name(), content="binder")
  }
  // A composite step whose fields point in opposite directions is DuckDB's Binder Error
  // "RANGE with composite interval that has mixed signs is not supported"; summing the fields
  // would answer rows for a statement DuckDB rejects.
  match
    db.execute(
      "select * from range(DATE '2024-11-01', DATE '2024-11-03', INTERVAL '1 day -2 hours')",
    ) {
    Ok(_) => fail("a mixed-sign interval step must not be accepted")
    Err(error) => {
      inspect(error.category().name(), content="binder")
      inspect(
        error
        .message()
        .contains("RANGE with composite interval that has mixed signs"),
        content="true",
      )
    }
  }
  // A same-sign composite step is a fixed length and does generate: 48 hours by 22 hours is 3
  // rows (0, 22 and 44 hours) on 2.0.1.
  inspect(
    text_of(
      run(
        db, "select count(*) from range(DATE '2024-11-01', DATE '2024-11-03', INTERVAL '22 hours')",
      ),
    ),
    content="3",
  )
}

///|
/// The generated source removed the parse-time 100000-row cap without raising it for a prefix.
/// A consumer that needs a prefix streams; one that needs every row for a blocking operator
/// gets the executor's measured bound, reported as a materialisation limit rather than a range
/// limit.
test "range() streams a prefix and refuses a large materialisation by name" {
  let db = Database::new()
  // The defect this fixes: a zero-row range used to lose its schema, because it was a VALUES
  // with no rows. The alias must still bind, and the empty result must be empty rather than
  // a binder error.
  inspect(text_of(run(db, "select i from range(0) t(i)")), content="")
  inspect(run(db, "select i from range(0) t(i)").names.join(","), content="i")
  // DuckDB 2.0.1 names the column after the table alias when there is no column alias, and
  // `range` when there is neither.
  inspect(run(db, "select * from range(3)").names.join(","), content="range")
  inspect(run(db, "select * from range(3) r").names.join(","), content="r")
  inspect(run(db, "select * from range(3) r(i)").names.join(","), content="i")
  // A prefix is generated, not materialised: the whole range would be refused below, and this
  // is the same range a LIMIT reads only three rows of.
  inspect(
    text_of(run(db, "select i from range(1600000) t(i) limit 3")),
    content="0 ; 1 ; 2",
  )
  // `count(*)` needs the count alone, so it streams any range the row counter can represent.
  inspect(
    text_of(run(db, "select count(*) from range(1600000)")),
    content="1600000",
  )
  // A blocking consumer still materialises, and the bound is the executor's measured budget,
  // stated with the exact number so the refusal names what it would take to read the query.
  let refusal = refusal_of(db, "select * from range(2000000)")
  inspect(refusal.contains("range() materialisation"), content="true")
  inspect(refusal.contains("1600000"), content="true")
  let just_past = refusal_of(db, "select * from range(1600001)")
  inspect(just_past.contains("1600001"), content="true")
  inspect(just_past.contains("1600000"), content="true")
  // A range wider than the 32-bit row counter is refused instead of being truncated to it.
  let too_wide = refusal_of(
    db, "select * from range(-9223372036854775808, 9223372036854775807)",
  )
  inspect(too_wide.contains("32-bit row counter"), content="true")
  // The parser refuses the shapes DuckDB does, without a plausible empty answer.
  inspect(
    refusal_of(db, "select * from range(1, 2, 3, 4)").contains(
      "one to three arguments",
    ),
    content="true",
  )
  // DuckDB 2.0.1 takes the FIRST column alias and ignores extras, and so does this.
  inspect(
    run(db, "select * from range(3) r(i, j)").names.join(","),
    content="i",
  )
  inspect(
    text_of(run(db, "select i from range(3) r(i, j)")),
    content="0 ; 1 ; 2",
  )
}

///|
/// A materialised range past the old 100000 bound is ONE typed BIGINT payload, not an array of
/// boxed scalars.
///
/// The old bound was the parse-time cap; the new one is a measured budget for the blocking
/// operator that consumes the rows. Whatever the bound is, the column must have the same
/// physical storage at 400000 rows as at 3: one `Int64` payload with a validity bitmap, and
/// every value must be exactly `start + i * step`. Building the same column through an
/// `Array[Scalar]` first is what made a previous cap raise cost 735 MB.
test "range() materialises a typed column past the old 100000 cap" {
  let db = Database::new()
  // range(0, 1200000, 3) is exactly the 400000-row bound: a step, not just a count, is pinned.
  let output = run(db, "select i from range(0, 1200000, 3) t(i)")
  inspect(output.names.join(","), content="i")
  inspect(output.types[0].sql_name(), content="BIGINT")
  // 400000 rows leave 196 chunk views: 195 full vectors and a 640-row tail.
  inspect(output.chunks.length(), content="196")
  inspect(output.chunks[0].row_count, content="2048")
  inspect(output.chunks[195].row_count, content="640")
  let first = output.chunks[0].columns[0]
  // The payload itself is typed and carries all 400000 values. A boxed `Scalar` per row would
  // have made this a scalar array, and this match would fail.
  match first.kind {
    Flat(ColumnData::Int64(values)) => {
      inspect(values.length(), content="400000")
      inspect(values[0].to_string(), content="0")
      inspect(values[1].to_string(), content="3")
      // Row 10243 is the third row of the sixth chunk: 10243 * 3.
      inspect(values[10243].to_string(), content="30729")
    }
    _ => fail("a materialised BIGINT range must be stored in one Int64 payload")
  }
  // Values across a chunk boundary and at the final row are generated, not truncated.
  inspect(
    output.chunks[5].columns[0].value_at(3).to_canonical_string(),
    content="30729",
  )
  inspect(
    output.chunks[195].columns[0].value_at(639).to_canonical_string(),
    content="1199997",
  )
  // Every row is valid: a generated range never invents a NULL.
  let mut nulls = 0
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      if chunk.columns[0].value_at(r).is_null() {
        nulls = nulls + 1
      }
    }
  }
  inspect(nulls, content="0")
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
  // The stored rows are the query's typed columns, not a row-by-row copy: a multi-chunk CTAS
  // must still hand out the identities the statement assigned, and a later append continues
  // from them instead of renumbering the stored rows.
  ignore(
    run(db, "create table big as select i, i * 2 as d from range(5000) r(i)"),
  )
  inspect(
    text_of(
      run(db, "select i, d from big where rowid = 0 or rowid = 4999 order by i"),
    ),
    content="0|0 ; 4999|9998",
  )
  ignore(run(db, "insert into big values (5000, 10000)"))
  inspect(
    text_of(run(db, "select i from big where rowid = 5000")),
    content="5000",
  )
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
/// INSERT is all-or-nothing. Oracle-checked against DuckDB 2.0.1 (node-api): both
/// `insert into t values (1), ('bad')` and an `insert into t select ...` with an uncastable
/// value fail with a Conversion Error and leave the table unchanged, including rows
/// committed by earlier statements. This engine used to keep the rows before the failing one,
/// which is a wrong database state -- worse than a wrong value, because it survives the
/// statement.
test "a failed insert leaves the table unchanged" {
  let db = Database::new()
  ignore(run(db, "create table t(i integer)"))
  match db.execute("insert into t values (1), ('bad')") {
    Ok(_) => fail("a failing cast must fail the whole INSERT")
    Err(error) => inspect(error.category() is Conversion, content="true")
  }
  inspect(text_of(run(db, "select * from t")), content="")
  // A later failure must not discard rows an earlier statement committed either.
  ignore(run(db, "insert into t values (7)"))
  match db.execute("insert into t values (2), ('bad')") {
    Ok(_) => fail("a failing cast must fail the whole INSERT")
    Err(_) => ()
  }
  inspect(text_of(run(db, "select * from t")), content="7")
  // A later row with the wrong width is the same kind of failure.
  match db.execute("insert into t values (8), (9, 10)") {
    Ok(_) => fail("a width mismatch must fail the whole INSERT")
    Err(_) => ()
  }
  inspect(text_of(run(db, "select * from t")), content="7")
  // INSERT ... SELECT casts every source column and is all-or-nothing the same way.
  ignore(run(db, "create table s(v varchar)"))
  ignore(run(db, "insert into s values ('2'), ('bad')"))
  match db.execute("insert into t select v from s") {
    Ok(_) => fail("a failing cast must fail the whole INSERT ... SELECT")
    Err(error) => inspect(error.category() is Conversion, content="true")
  }
  inspect(text_of(run(db, "select * from t")), content="7")
}

///|
/// `INSERT INTO t SELECT ...` casts every source column to the target column type, as DuckDB
/// does. Oracle-checked against DuckDB 2.0.1: `insert into t select v from s`, with `v`
/// VARCHAR and `i` INTEGER, stores 2 and 3; a width mismatch is a Binder Error that inserts
/// nothing. Before this, the query's raw values were appended without casting, so a VARCHAR
/// value landed in an INTEGER column and read back as 0.
test "insert into select casts to the target type and checks the width" {
  let db = Database::new()
  ignore(run(db, "create table t(i integer)"))
  ignore(run(db, "create table s(v varchar)"))
  ignore(run(db, "insert into s values ('2'), ('3')"))
  ignore(run(db, "insert into t select v from s"))
  inspect(text_of(run(db, "select * from t order by i")), content="2 ; 3")
  // A short query row must be refused, not padded with NULL: before the width check the
  // missing columns were stored as NULLs.
  ignore(run(db, "create table wide(a integer, b integer)"))
  match db.execute("insert into wide select 1") {
    Ok(_) => fail("a width mismatch must be refused")
    Err(error) => inspect(error.category() is Binder, content="true")
  }
  inspect(text_of(run(db, "select * from wide")), content="")
}

///|
/// `CREATE OR REPLACE TABLE` validates the new schema before it drops the old table.
/// Oracle-checked against DuckDB 2.0.1: a failing `create or replace table t (...)` leaves
/// the previous `t` and its rows in place. This engine used to forget `t` first, so a refused
/// replacement destroyed a table that the statement never replaced.
test "create or replace keeps the old table when the new schema is refused" {
  let db = Database::new()
  ignore(run(db, "create table t(i integer)"))
  ignore(run(db, "insert into t values (7)"))
  // The refused type is JSON: a DuckDB type this engine names but does not implement. DATE was
  // the example here until the temporal family's casts landed, and UUID until the UUID feature
  // landed; each time the refused type had to move to one that is still unimplemented, so the
  // case keeps exercising a refusal instead of becoming legal.
  match db.execute("create or replace table t (a integer, b json)") {
    Ok(_) => fail("JSON columns are refused")
    Err(error) => inspect(error.category() is NotSupported, content="true")
  }
  inspect(text_of(run(db, "select * from t")), content="7")
  // A plain CREATE TABLE that is refused must not create an empty table either.
  match db.execute("create table fresh (a json)") {
    Ok(_) => fail("JSON columns are refused")
    Err(_) => ()
  }
  inspect(db.execute("select * from fresh") is Err(_), content="true")
}

///|
/// Both execution routes implement `SELECT DISTINCT`, and they implement it the same way: a
/// duplicate is a row whose every output column is equal, NULL equals NULL, and the first
/// occurrence keeps its position. The rows are compared exactly, never by display text.
test "both executors agree that SELECT DISTINCT deduplicates" {
  let db = Database::new()
  ignore(run(db, "create table t(a integer, b varchar)"))
  ignore(
    run(
      db, "insert into t values (1, 'x'), (null, 'y'), (1, 'x'), (2, 'z'), (null, 'y'), (null, null)",
    ),
  )
  let queries : Array[String] = [
    "select distinct a from t order by a", "select distinct a, b from t order by a, b",
    "select distinct b from t", "select distinct a from t where a is not null order by a desc",
    "select distinct 1 + 1",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => text_of(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => text_of(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
  // NULL-safe duplicate elimination: three rows hold (NULL, 'y') and are one DISTINCT row
  // here, exactly as DuckDB groups them (oracle-checked).
  inspect(
    text_of(run(db, "select distinct a, b from t order by a nulls first, b")),
    // DuckDB's default NULL placement is NULLS LAST even for ASC, so (NULL, y) sorts before
    // (NULL, NULL) on the second key.
    content="NULL|y ; NULL|NULL ; 1|x ; 2|z",
  )
  // A LIMIT applies to the deduplicated rows. DuckDB answers `select distinct a ... limit 2`
  // with the first two DISTINCT values, which is what makes deduplication an operator below
  // the limit rather than a post-processing step.
  inspect(
    text_of(run(db, "select distinct a from t limit 2")),
    content="1 ; NULL",
  )
  // DISTINCT over a grouped query deduplicates the group results, exactly as it does any
  // other projection.
  inspect(
    text_of(
      run(
        db, "select distinct a from (values (1), (1), (2), (null)) v(a) group by a order by a",
      ),
    ),
    content="1 ; 2 ; NULL",
  )
  // A nested -0.0 equals 0.0 for duplicate elimination, matching the oracle (where DISTINCT
  // over [0.0] and [-0.0] answers one row). The bucket key normalizes zero per element so it
  // agrees with the exact comparison instead of splitting equal rows.
  inspect(
    text_of(
      run(
        db, "select distinct x from (values ([0.0::double]), ([-0.0::double])) t(x)",
      ),
    ),
    content="[0.0]",
  )
}

///|
/// An ORDER BY over a column DISTINCT does not project is a shape DuckDB answers -- it groups
/// by the output and orders by the first row of each group -- but this engine keeps no
/// per-group representative, so it refuses by name in BOTH routes instead of sorting by a value
/// it would have to drop. A key that binds to neither scope stays a binder error, because
/// DuckDB rejects it too.
test "SELECT DISTINCT refuses an ORDER BY it cannot reproduce by name" {
  let db = Database::new()
  ignore(run(db, "create table t(a integer, b integer)"))
  ignore(run(db, "insert into t values (1, 30), (1, 10), (2, 20), (null, 7)"))
  let sql = "select distinct a from t order by b"
  match db.execute(sql) {
    Ok(_) => fail("the plan path must not sort by a dropped column")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) =>
          inspect(
            feature,
            content="SELECT DISTINCT with ORDER BY on a column it does not project",
          )
        _ => fail("plan path classified it as " + error.category().name())
      }
  }
  match db.execute_reference(sql) {
    Ok(_) => fail("the reference path must not sort by a dropped column")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) =>
          inspect(
            feature,
            content="SELECT DISTINCT with ORDER BY on a column it does not project",
          )
        _ => fail("reference path classified it as " + error.category().name())
      }
  }
  // An unknown name is a rejection, not a missing feature.
  match db.execute("select distinct a from t order by nope") {
    Ok(_) => fail("an unknown ORDER BY column was accepted")
    Err(error) => inspect(error.category() is Binder, content="true")
  }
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
  // The simple form is DuckDB's own rewrite to an equality per arm: the oracle's logical plan
  // prints `CASE WHEN ((1 = 1)) THEN ...`, so these answers are the equality's answers.
  inspect(
    text_of(run(db, "select case 5 when 5 then 'five' else 'other' end")),
    content="five",
  )
  inspect(
    text_of(run(db, "select case 5 when 4 then 'four' else 'other' end")),
    content="other",
  )
  // A NULL base matches no arm, because `NULL = NULL` is NULL and never TRUE (2.0.1).
  inspect(
    text_of(run(db, "select case null when null then 1 else 2 end")),
    content="2",
  )
  // No arm at all is a parse error, as in DuckDB ("syntax error at or near END"), rather than
  // an empty CASE that would answer NULL.
  match db.execute("select case 1 end") {
    Ok(_) => fail("a CASE with no WHEN must not be answered")
    Err(error) => inspect(error.category().name(), content="parser")
  }
}

///|
/// A NULL branch adopts the one concrete type the other branches produce.
///
/// This is the widening the CTAS in DuckDB's own count_execution_paths.test needs:
/// `CASE WHEN i < 64 THEN i WHEN i < 128 THEN NULL ... END`. It is exact because a NULL arm
/// contributes no value. Two concrete numeric arms additionally take the common type the
/// oracle gives them (see the numeric-arms test below); a mixture of two concrete types the
/// rules cannot justify is refused by name rather than coerced.
test "case branches widen a NULL arm to the concrete branch type" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select case when x < 64 then x when x < 128 then null when x % 2 = 0 then x else null end as v from (values (1), (100), (128), (129)) t(x)",
      ),
    ),
    content="1 ; NULL ; 128 ; NULL",
  )
  // The widened type is the concrete one, and the NULL stays NULL rather than becoming 0.
  inspect(
    text_of(
      run(
        db, "select typeof(v) from (select case when 1 = 1 then 5 else null end as v) s",
      ),
    ),
    content="INTEGER",
  )
  // An ELSE arm of another type is refused, not silently converted: before this check the
  // string was labelled INTEGER and stored as 0, a plausible wrong value.
  match db.execute("select case when 1 = 1 then 1 else 'x' end") {
    Ok(_) => fail("a CASE with INTEGER and VARCHAR arms must not be answered")
    Err(error) =>
      inspect(
        error.message().contains("CASE branches of different types"),
        content="true",
      )
  }
  // The end-to-end shape DuckDB's file uses: a table whose column alternates values and NULLs.
  ignore(
    run(
      db, "create table count_validity as select i, case when i < 64 then i when i < 128 then null when i % 2 = 0 then i else null end as v from range(192) t(i)",
    ),
  )
  inspect(text_of(run(db, "select count(v) from count_validity")), content="96")
}

///|
/// `arg_max`/`arg_min` return the value from the row whose key is extreme.
///
/// This replaces the old explicit-refusal test, as its comment instructed: the function now
/// works, so the coverage asserts real answers instead of the absence of an answer. NULLs on
/// either side are ignored, no qualifying row yields NULL, and a tie keeps the earliest row so
/// the answer is deterministic rather than an accident of scan order.
test "arg_max and arg_min pick the row with the extreme key" {
  let db = Database::new()
  ignore(run(db, "create table t(v integer, k integer)"))
  ignore(run(db, "insert into t values (10, 1), (20, 2), (30, 3)"))
  inspect(text_of(run(db, "select arg_max(v, k) from t")), content="30")
  inspect(text_of(run(db, "select arg_min(v, k) from t")), content="10")
  // The key is an arbitrary expression, not only a column reference.
  inspect(text_of(run(db, "select arg_max(v, k * -1) from t")), content="10")
  inspect(text_of(run(db, "select arg_min(v, k * -1) from t")), content="30")
  // Grouped aggregation evaluates the key inside each group.
  ignore(run(db, "create table g(p integer, v integer, k integer)"))
  ignore(
    run(
      db, "insert into g values (1, 10, 1), (1, 20, 2), (2, 30, 1), (2, 40, 2)",
    ),
  )
  inspect(
    text_of(run(db, "select p, arg_max(v, k) from g group by p order by p")),
    content="1|20 ; 2|40",
  )
  // A NULL key or a NULL value disqualifies the row, as in DuckDB.
  ignore(run(db, "create table u(v integer, k integer)"))
  ignore(run(db, "insert into u values (1, null), (null, 2), (3, 4)"))
  inspect(text_of(run(db, "select arg_max(v, k) from u")), content="3")
  inspect(text_of(run(db, "select arg_min(v, k) from u")), content="3")
  // No qualifying row is NULL, not the first row of the table.
  inspect(
    text_of(run(db, "select arg_max(v, k) from u where v > 100")),
    content="NULL",
  )
  // A tie keeps the first row, deterministically.
  ignore(run(db, "create table tied(v integer, k integer)"))
  ignore(run(db, "insert into tied values (5, 1), (7, 1)"))
  inspect(text_of(run(db, "select arg_max(v, k) from tied")), content="5")
  inspect(text_of(run(db, "select arg_min(v, k) from tied")), content="5")
  // Both the value and the key may be expressions, not only column references.
  inspect(text_of(run(db, "select arg_max(v + 100, k) from t")), content="130")
  // The result type follows the value, so a VARCHAR value comes back as VARCHAR.
  ignore(run(db, "create table s(v varchar, k integer)"))
  ignore(run(db, "insert into s values ('a', 1), ('b', 2)"))
  inspect(text_of(run(db, "select arg_max(v, k) from s")), content="b")
  // DISTINCT on the keyed pair is refused explicitly rather than given a guessed meaning.
  match db.execute("select arg_max(distinct v, k) from t") {
    Ok(_) => fail("arg_max(distinct v, k) must not be answered")
    Err(error) =>
      inspect(error.message().contains("not supported"), content="true")
  }
  // The arity is enforced: neither the one-argument nor the three-argument form may be
  // accepted and answered with one of the two arguments silently ignored.
  match db.execute("select arg_max(v) from t") {
    Ok(_) => fail("arg_max(v) must not be accepted")
    Err(error) => inspect(error.category().name(), content="parser")
  }
  // The three-argument form returns a LIST of the values whose keys rank highest, and it is
  // implemented rather than refused: the count is part of the function, and the ORDER BY that
  // DuckDB accepts after it is a no-op once the selected keys are distinct.
  inspect(
    text_of(run(db, "select arg_max(v, k, 3) from t")),
    content="[30, 20, 10]",
  )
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
/// Fractional seconds render the way DuckDB does, and a fraction this engine cannot store is a
/// parse error rather than a rounded timestamp.
///
/// DuckDB prints a non-zero fraction with trailing zeros trimmed (`...:37.999`, `...:37.3`,
/// `...:37.000001`) and no fraction at all when it is zero. The rendering is checked against the
/// installed DuckDB 2.0.0, whose output for the same literals is exactly these strings.
test "timestamp literal carries fractional seconds" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select timestamp '1992-01-01 01:23:37.999'")),
    content="1992-01-01 01:23:37.999",
  )
  inspect(
    text_of(run(db, "select timestamp '1992-01-01 01:23:37.3'")),
    content="1992-01-01 01:23:37.3",
  )
  inspect(
    text_of(run(db, "select timestamp '1992-01-01 01:23:37.000001'")),
    content="1992-01-01 01:23:37.000001",
  )
  inspect(
    text_of(run(db, "select timestamp '1992-01-01 01:23:37.100000'")),
    content="1992-01-01 01:23:37.1",
  )
  inspect(
    text_of(run(db, "select timestamp '1992-01-01 01:23:37.000'")),
    content="1992-01-01 01:23:37",
  )
  // Trimming must only touch trailing zeros: leading zeros in a fraction are significant.
  inspect(
    text_of(run(db, "select timestamp '1992-01-01 00:00:00.012340'")),
    content="1992-01-01 00:00:00.01234",
  )
  inspect(
    text_of(run(db, "select timestamp '2024-06-22 9:00:00.5'")),
    content="2024-06-22 09:00:00.5",
  )
  inspect(timestamp_string(999000L), content="1970-01-01 00:00:00.999")
  inspect(timestamp_string(-1L), content="1969-12-31 23:59:59.999999")
  // A seventh digit is finer than a microsecond. DuckDB TRUNCATES it (`...9999999` prints
  // `...999999`), measured against 2.0.1, so the literal is accepted and the extra digit is
  // dropped rather than rounding a value the caller wrote.
  inspect(
    text_of(run(db, "select timestamp '1992-01-01 01:23:37.9999999'")),
    content="1992-01-01 01:23:37.999999",
  )
  // A dot followed by no digits is not a fraction.
  match db.execute("select timestamp '1992-01-01 01:23:37.'") {
    Ok(_) => fail("an empty fraction must not be accepted")
    Err(error) => inspect(error.category().name(), content="parser")
  }
}

///|
/// `CREATE SEQUENCE` and the sequence functions are real state, not a per-call guess.
///
/// This replaces the explicit-refusal test, as its comment instructed. The coverage is the state
/// itself: the same name returns 1 then 2, `currval` reports without advancing, one evaluation per
/// row advances once, and every form the engine does not implement -- an unknown name, a name that
/// is a table, a non-literal name, a wrong arity, an option clause, a duplicate name -- raises
/// instead of answering with a plausible number.
test "create sequence and nextval advance real state" {
  let db = Database::new()
  ignore(run(db, "create sequence s"))
  inspect(text_of(run(db, "select nextval('s')")), content="1")
  inspect(text_of(run(db, "select nextval('s')")), content="2")
  // currval neither advances nor invents: it is the last value nextval produced.
  inspect(text_of(run(db, "select currval('s')")), content="2")
  inspect(text_of(run(db, "select currval('s')")), content="2")
  inspect(text_of(run(db, "select nextval('s')")), content="3")
  // One evaluation per row: a five-row projection produces five consecutive values.
  ignore(run(db, "create table t(i integer)"))
  ignore(run(db, "insert into t values (1), (2), (3), (4), (5)"))
  inspect(
    text_of(run(db, "select nextval('s') from t order by i")),
    content="4 ; 5 ; 6 ; 7 ; 8",
  )
  inspect(text_of(run(db, "select currval('s')")), content="8")
  // A sequence belongs to its database, not to the process.
  let other = Database::new()
  ignore(run(other, "create sequence s"))
  inspect(text_of(run(other, "select nextval('s')")), content="1")
  inspect(text_of(run(db, "select nextval('s')")), content="9")
  // `nextval` inside an aggregate argument advances once per row it is evaluated over.
  ignore(run(other, "create sequence a"))
  inspect(text_of(run(other, "select avg(nextval('a'))")), content="1")
  inspect(text_of(run(other, "select avg(nextval('a'))")), content="2")
  // The reference path is the witness route for the plan, so it must read the same state rather
  // than refusing the query or inventing a number of its own.
  let witness = Database::new()
  ignore(run(witness, "create sequence w"))
  match witness.execute_reference("select nextval('w')") {
    Ok(output) => inspect(text_of(output), content="1")
    Err(error) => fail("the reference path refused nextval: " + error.message())
  }
  match witness.execute_reference("select currval('w')") {
    Ok(output) => inspect(text_of(output), content="1")
    Err(error) => fail("the reference path refused currval: " + error.message())
  }
  // The optimizer and the bounded executor must not change how many rows a volatile item sees.
  // Both configurations are separate databases here, so their sequence state is comparable; the
  // assertions are on the state left behind, which is where a rewrite mismatch would hide.
  let optimized = Database::new()
  ignore(run(optimized, "create sequence o"))
  ignore(run(optimized, "create table n(i integer)"))
  ignore(run(optimized, "insert into n values (1), (2), (3), (4)"))
  let plain = Database::with_optimizer(Database::new(), false)
  ignore(run(plain, "create sequence o"))
  ignore(run(plain, "create table n(i integer)"))
  ignore(run(plain, "insert into n values (1), (2), (3), (4)"))
  let limited = "select nextval('o') from n limit 2"
  inspect(text_of(run(optimized, limited)), content="1 ; 2")
  inspect(text_of(run(plain, limited)), content="1 ; 2")
  // A LIMIT over a projection evaluates only the rows it emits: the projection sits below the
  // limit in both configurations, so both leave the sequence at 2.
  inspect(text_of(run(optimized, "select currval('o')")), content="2")
  inspect(text_of(run(plain, "select currval('o')")), content="2")
  // A blocking operator below the projection makes the projection see every sorted row. The
  // optimizer must not move the limit under the projection here: that would advance the sequence
  // twice instead of once per row the unrewritten plan evaluates.
  let ordered = "select nextval('o') from n order by i limit 2"
  inspect(text_of(run(optimized, ordered)), content="3 ; 4")
  inspect(text_of(run(plain, ordered)), content="3 ; 4")
  inspect(text_of(run(optimized, "select currval('o')")), content="6")
  inspect(text_of(run(plain, "select currval('o')")), content="6")
  // A volatile WHERE predicate under a LIMIT must be evaluated once per input row, not once per
  // prefix the bounded executor happens to read.
  let filtered = "select i from n where nextval('o') = 7 limit 1"
  inspect(text_of(run(optimized, filtered)), content="1")
  inspect(text_of(run(plain, filtered)), content="1")
  inspect(text_of(run(optimized, "select currval('o')")), content="10")
  inspect(text_of(run(plain, "select currval('o')")), content="10")
  // An unknown name and a name that is a table are catalog errors, never a value.
  match db.execute("select nextval('missing')") {
    Ok(_) => fail("nextval on an unknown name must not answer")
    Err(error) => inspect(error.category() is Catalog, content="true")
  }
  match db.execute("select nextval('t')") {
    Ok(_) => fail("nextval on a table must not answer")
    Err(error) => inspect(error.category() is Catalog, content="true")
  }
  // A name computed per row cannot be resolved before execution, so it is refused explicitly.
  match db.execute("select nextval(1)") {
    Ok(_) => fail("nextval on a non-literal name must not answer")
    Err(error) => inspect(error.category() is Binder, content="true")
  }
  match db.execute("select nextval('s', 2)") {
    Ok(_) => fail("nextval with two arguments must not answer")
    Err(error) => inspect(error.category() is Binder, content="true")
  }
  // A sequence that never produced a value has no current value; 0 would be a guess.
  ignore(run(other, "create sequence fresh"))
  match other.execute("select currval('fresh')") {
    Ok(_) => fail("currval before nextval must not answer")
    Err(error) => inspect(error.category() is Catalog, content="true")
  }
  // START is real state: DuckDB's `START 10` makes the FIRST nextval answer 10 (measured on
  // 2.0.1), so parsing it and starting at 1 would be a plausible number with no basis.
  ignore(run(db, "create sequence g start with 10"))
  inspect(text_of(run(db, "select nextval('g')")), content="10")
  inspect(text_of(run(db, "select nextval('g')")), content="11")
  // The bare START spelling is the same statement.
  ignore(run(db, "create sequence h start 4"))
  inspect(text_of(run(db, "select nextval('h')")), content="4")
  // Below the default MINVALUE of 1 is DuckDB's own Parser rejection, not a clamped start.
  match db.execute("create sequence bad start 0") {
    Ok(_) => fail("START below MINVALUE must not be accepted")
    Err(error) => {
      inspect(error.category().name(), content="parser")
      inspect(
        error
        .message()
        .contains("START value (0) cannot be less than MINVALUE (1)"),
        content="true",
      )
    }
  }
  // The remaining options each change the values nextval answers, so they are refused by name
  // instead of parsed and dropped.
  match db.execute("create sequence g increment 2") {
    Ok(_) => fail("unimplemented CREATE SEQUENCE options must not be ignored")
    Err(error) => inspect(error.category() is NotSupported, content="true")
  }
  // Registering the same name twice is a catalog error, not a silent reuse.
  match db.execute("create sequence s") {
    Ok(_) => fail("a duplicate sequence name must not be accepted")
    Err(error) => inspect(error.category() is Catalog, content="true")
  }
}

///|
/// INTERVAL parses, stores and renders, and every operation this increment does not implement is
/// refused explicitly instead of answered with a plausible value.
///
/// The insert lists are the ones upstream `test_avg.test` uses, so the corpus steps that insert
/// intervals exercise the same text forms rather than a convenient subset.
test "interval values are stored, rendered and refused where unimplemented" {
  let db = Database::new()
  // Typed literals, both the quoted form and the `INTERVAL 1 DAY` shorthand.
  inspect(text_of(run(db, "select interval '1 day'")), content="1 day")
  inspect(text_of(run(db, "select interval '2 hours'")), content="02:00:00")
  inspect(text_of(run(db, "select interval 1 day")), content="1 day")
  inspect(text_of(run(db, "select interval 7 minutes")), content="00:07:00")
  inspect(
    text_of(run(db, "select cast('5 months 12 hours' as interval)")),
    content="5 months 12:00:00",
  )
  inspect(text_of(run(db, "select cast(null as interval)")), content="NULL")
  // A table stores the three fields by value, and reading them back renders them unchanged.
  ignore(run(db, "create table intervals(itvl interval)"))
  ignore(
    run(
      db, "insert into intervals values ('1 day'), ('30 days'), ('30 days'), ('30 days'), ('30 days')",
    ),
  )
  inspect(
    text_of(run(db, "select itvl from intervals")),
    content="1 day ; 30 days ; 30 days ; 30 days ; 30 days",
  )
  ignore(run(db, "create table interval_tbl(f1 interval)"))
  ignore(
    run(
      db, "insert into interval_tbl (f1) values ('@ 1 minute'), ('@ 5 hour'), ('@ 10 day'), ('@ 34 year'), ('@ 3 months'), ('@ 14 seconds ago'), ('1 day 2 hours 3 minutes 4 seconds'), ('6 years'), ('5 months'), ('5 months 12 hours')",
    ),
  )
  inspect(text_of(run(db, "select count(*) from interval_tbl")), content="10")
  // DISTINCT and COUNT use the canonical text, so the three fields stay distinguishable.
  inspect(
    text_of(run(db, "select count(distinct itvl) from intervals")),
    content="2",
  )
  inspect(text_of(run(db, "select count(itvl) from intervals")), content="5")
  // A typed literal inserts through the same interval path as an implicitly cast string.
  ignore(run(db, "insert into intervals values (interval '2 hours')"))
  inspect(text_of(run(db, "select count(*) from intervals")), content="6")
  inspect(
    text_of(run(db, "select f1 from interval_tbl")),
    content="00:01:00 ; 05:00:00 ; 10 days ; 34 years ; 3 months ; -00:00:14 ; 1 day 02:03:04 ; 6 years ; 5 months ; 5 months 12:00:00",
  )
  // A fractional quantity is a fraction of its unit, applied to the next smaller field; it is
  // no longer refused. Checked against DuckDB 2.0.1.
  inspect(
    text_of(run(db, "select interval '1.5 days'")),
    content="1 day 12:00:00",
  )
  // Malformed text is a parse or conversion error, never a zero or a truncated value.
  match db.execute("select interval '1-2'") {
    Ok(_) => fail("the SQL-standard year-month form must not be accepted")
    Err(error) => inspect(error.category() is Parser, content="true")
  }
  match db.execute("insert into interval_tbl values ('not an interval')") {
    Ok(_) => fail("unparseable interval text must not be inserted")
    Err(error) => inspect(error.category() is Conversion, content="true")
  }
  // `AVG` over an interval is implemented, so it moved out of the refusal list below and into
  // this answer. It is asserted as a VALUE, not as "no longer refused": the fieldwise division
  // rule is the whole feature, and 20 days 04:20:00 is what DuckDB 2.0.1 answers for the same
  // six rows (checked with the 2.0.1 library).
  inspect(
    text_of(run(db, "select avg(itvl) from intervals")),
    content="20 days 04:20:00",
  )
  inspect(
    text_of(run(db, "select typeof(avg(itvl)) from intervals")),
    content="INTERVAL",
  )
  // Addition, subtraction, comparison and the VARCHAR cast are implemented; each is asserted
  // as a VALUE (the oracle answers 2 days and true).
  inspect(
    text_of(run(db, "select interval '1 day' + interval '1 day'")),
    content="2 days",
  )
  inspect(
    text_of(run(db, "select interval '30 days' = interval '1 month'")),
    content="true",
  )
  inspect(
    text_of(run(db, "select cast(interval '1 day' as varchar)")),
    content="1 day",
  )
  // MIN/MAX order through the normalised comparison (oracle: min of 1 day and 2 hours is
  // 02:00:00), while SUM over INTERVAL is DuckDB's binder error and stays refused here.
  inspect(
    text_of(run(db, "select min(itvl) from intervals")),
    content="02:00:00",
  )
  inspect(
    text_of(run(db, "select max(itvl) from intervals")),
    content="30 days",
  )
  // INTERVAL * INTEGER is fieldwise and is implemented: each field scales on its own, and the
  // microseconds field does not carry into days (oracle: 1 day 12 hours doubled is 2 days 24
  // hours, printed exactly like that).
  inspect(text_of(run(db, "select interval '1 day' * 2")), content="2 days")
  inspect(
    text_of(run(db, "select 2 * interval '1 day 12:00:00'")),
    content="2 days 24:00:00",
  )
  // The remaining operations still refuse by name, so a missing feature never becomes a
  // plausible value.
  let refused : Array[String] = [
    // INTERVAL * DOUBLE carries a field's fraction into the next field in DuckDB, which is a
    // different rule from the integer one; it stays refused rather than approximated.
    "select cast(1 as interval)", "select interval '1 day' * 2.5", "select sum(itvl) from intervals",
  ]
  for sql in refused {
    match db.execute(sql) {
      Ok(_) => fail("'" + sql + "' must be refused, not answered")
      Err(error) => inspect(error.category() is NotSupported, content="true")
    }
  }
  // A column named `interval` still resolves as a column when no literal follows the word.
  ignore(run(db, "create table named(interval integer)"))
  ignore(run(db, "insert into named values (7)"))
  inspect(text_of(run(db, "select interval from named")), content="7")
}

///|
/// `AVG` over an INTERVAL is DuckDB's fieldwise division, not a conversion to one unit.
///
/// Every expectation below is what DuckDB 2.0.1 answered for the same rows. The odd-looking ones
/// exist because the rule is NOT "divide and round": six rows summing to one second average to
/// 166670 microseconds, where truncation gives 166666 and rounding gives 166667; a month remainder
/// becomes 30 days; a day remainder becomes microseconds; and the micros field is never
/// renormalised back into days, which is why the last case has a 36-hour time part.
test "avg over interval follows duckdb fieldwise division" {
  let db = Database::new()
  ignore(run(db, "create table iv(x interval)"))
  ignore(
    run(
      db, "insert into iv values ('1 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second')",
    ),
  )
  inspect(
    text_of(run(db, "select avg(x), typeof(avg(x)) from iv")),
    content="00:00:00.16667|INTERVAL",
  )
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(
    run(
      db, "insert into iv values ('1 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second')",
    ),
  )
  inspect(text_of(run(db, "select avg(x) from iv")), content="00:00:00.142858")
  // A month remainder becomes 30 days before the day division runs.
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(run(db, "insert into iv values ('1 month'), ('0 month'), ('0 month')"))
  inspect(text_of(run(db, "select avg(x) from iv")), content="10 days")
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(run(db, "insert into iv values ('1 month'), ('1 day'), ('0 day')"))
  inspect(text_of(run(db, "select avg(x) from iv")), content="10 days 08:00:00")
  // A day remainder becomes microseconds with its own integer division, so it does not have to
  // fill a whole day -- and the interval keeps a zero day field.
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(
    run(
      db, "insert into iv values ('2 days'), ('0 day'), ('0 day'), ('0 day'), ('0 day'), ('0 day'), ('0 day')",
    ),
  )
  inspect(text_of(run(db, "select avg(x) from iv")), content="06:51:25.714285")
  // Division truncates toward zero, which is what makes a negative interval split symmetrically.
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(
    run(db, "insert into iv values ('-1 second'), ('0 second'), ('0 second')"),
  )
  inspect(text_of(run(db, "select avg(x) from iv")), content="-00:00:00.333334")
  // AVG(DISTINCT) divides by the number of distinct non-NULL values, as DuckDB does.
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(
    run(db, "insert into iv values ('1 second'), ('0 second'), ('1 second')"),
  )
  inspect(
    text_of(run(db, "select avg(distinct x) from iv")),
    content="00:00:00.5",
  )
  // The micros field is not renormalised into days: 13 rows summing to 12 months, 11 days and
  // 4 seconds average to a 36-hour time part, which is DuckDB's own answer.
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(
    run(
      db, "insert into iv values ('12 months'), ('11 days'), ('4 seconds'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second'), ('0 second')",
    ),
  )
  inspect(
    text_of(run(db, "select avg(x) from iv")),
    content="27 days 36:55:23.384619",
  )
  // No non-NULL value is NULL, not the zero interval, for an empty group as well.
  ignore(run(db, "create or replace table iv(x interval)"))
  ignore(run(db, "insert into iv values (null), (null)"))
  inspect(text_of(run(db, "select avg(x) from iv")), content="NULL")
  inspect(
    text_of(run(db, "select avg(x) from iv where x is not null")),
    content="NULL",
  )
}

///|
test "create or replace table replaces, and its CTAS reads the old table" {
  let db = Database::new()
  ignore(run(db, "create table t (a integer)"))
  ignore(run(db, "insert into t values (1), (2)"))
  // Replacing with an explicit schema drops the rows and the old schema.
  ignore(run(db, "create or replace table t (a integer, b integer)"))
  inspect(text_of(run(db, "select count(*) from t")), content="0")
  inspect(run(db, "select a, b from t").names.join(","), content="a,b")
  // The CTAS query is evaluated against the OLD table, then the name is replaced.
  ignore(run(db, "create table u as select 1 as a"))
  ignore(run(db, "insert into u values (2)"))
  ignore(run(db, "create or replace table u as select a, a + 1 as b from u"))
  inspect(
    text_of(run(db, "select a, b from u order by a")),
    content="1|2 ; 2|3",
  )
  // Without OR REPLACE the same CTAS is still a catalog error.
  match db.execute("create table u as select 1 as a") {
    Ok(_) => fail("CREATE TABLE must not overwrite an existing table")
    Err(error) => inspect(error.category() is Catalog, content="true")
  }
  // OR REPLACE and IF NOT EXISTS contradict each other and are refused by name.
  match db.execute("create or replace table if not exists u (a integer)") {
    Ok(_) => fail("OR REPLACE with IF NOT EXISTS must be refused")
    Err(error) => inspect(error.category() is NotSupported, content="true")
  }
}

///|
/// `SET` accepts the inert settings as documented no-ops and refuses every setting that could
/// change a value or an error by name.
///
/// This engine executes every plan on one thread, so `threads` cannot change a value it
/// computes; the same argument covers the execution-strategy, verification, resource-limit and
/// profiling-output settings (see `session_noop_setting`). The settings that DO change what a
/// query returns are implemented in both states and carried by `Database` instead
/// (`integer_division`, `ieee_floating_point_ops`, `error_on_division_by_zero`, `default_order`,
/// `default_collation`, `max_expression_depth`, plus `order_by_non_integer_literal` and
/// `scalar_subquery_error_on_multiple_rows`); see `session_settings_wbtest.mbt` and
/// `session_collation_wbtest.mbt`. A setting this engine carries no rule for -- `timezone` --
/// is still refused BY NAME, because accepting and dropping it would report success for a
/// different answer.
test "SET accepts the inert settings as a no-op and refuses the rest by name" {
  let db = Database::new()
  // Both spellings DuckDB accepts, and the name is case-insensitive.
  inspect(rows_of(run(db, "SET threads = 4")).length(), content="0")
  ignore(run(db, "SET threads TO 1"))
  ignore(run(db, "set THREADS=8"))
  // The no-op really is a no-op: the next query answers exactly as before.
  inspect(text_of(run(db, "select 1 + 1 as a")), content="2")
  // RESET is the other half of the same setting: DuckDB accepts RESET threads (measured on
  // 2.0.1), and refusing the reset of a setting this engine already accepted would leave the
  // pair inconsistent.
  inspect(rows_of(run(db, "RESET threads")).length(), content="0")
  // The other inert settings are accepted too, and each really leaves the answer alone. A value
  // is not evaluated: the setting is a no-op either way, so no oracle rule is invented for it.
  for
    sql in [
      "SET debug_force_external = true", "SET debug_disable_optimizer = true", "SET disabled_optimizers = 'statistics_propagation'",
      "SET memory_limit = '500MB'", "SET profiling_renderer_settings = MAP {'operator_casing': 'upper'}",
      "SET debug_verify_serializer = true", "SET debug_verify_aggregate_state_export = true",
      "SET variant_minimum_shredding_size = 0", "RESET memory_limit",
    ] {
    inspect(rows_of(run(db, sql)).length(), content="0")
    inspect(text_of(run(db, "select 1 + 1 as a")), content="2")
  }
  // A setting that could change the answer is refused by name, not ignored.
  for
    (sql, name_) in [
      ("SET timezone = 'UTC'", "SET timezone"),
      ("SET threads_really = 4", "SET threads_really"),
      ("RESET not_a_setting", "RESET not_a_setting"),
    ] {
    match db.execute(sql) {
      Ok(_) => fail(sql + " must not be accepted")
      Err(error) => {
        inspect(error.category().name(), content="not_supported")
        inspect(error.message().contains(name_), content="true")
      }
    }
  }
  // The shape still has to be a SET: a missing value is a parse error, not a silent success.
  match db.execute("SET threads") {
    Ok(_) => fail("SET without a value must not be accepted")
    Err(error) => inspect(error.category().name(), content="parser")
  }
}

///|
/// `order_by_non_integer_literal` is a real boolean session setting, so it is implemented in
/// both states rather than accepted as a no-op.
///
/// DuckDB's default rejects a non-integer literal as an ORDER BY key; with the setting the same
/// key is a constant with no effect and the remaining keys decide the order. Both were measured
/// on 2.0.1, including the value forms (`true`, `1`, `'true'`) and RESET.
test "order_by_non_integer_literal switches the non-integer literal ORDER BY key" {
  let db = Database::new()
  let sql = "select a from (values (12), (11), (13)) t(a) order by 'hello world', a"
  // Default: rejected, by the rule the corpus's own `statement error` step names.
  match db.execute(sql) {
    Ok(_) =>
      fail("a non-integer literal ORDER BY key must be refused by default")
    Err(error) => {
      inspect(error.category().name(), content="binder")
      inspect(
        error.message().contains("ORDER BY non-integer literal has no effect"),
        content="true",
      )
    }
  }
  // 1.5, true and NULL are the same rule on 2.0.1, and none of them is a column name.
  for
    bad in [
      "select a from (values (12), (11), (13)) t(a) order by 1.5, a", "select a from (values (12), (11), (13)) t(a) order by true, a",
      "select a from (values (12), (11), (13)) t(a) order by null, a",
    ] {
    match db.execute(bad) {
      Ok(_) => fail(bad + " must be refused by default")
      Err(error) => inspect(error.category().name(), content="binder")
    }
  }
  // With the setting on, the literal key has no effect and the remaining key decides.
  ignore(run(db, "SET order_by_non_integer_literal = true"))
  inspect(text_of(run(db, sql)), content="11 ; 12 ; 13")
  inspect(
    text_of(
      run(db, "select a from (values (12), (11), (13)) t(a) order by 1.5, a"),
    ),
    content="11 ; 12 ; 13",
  )
  // The reference route applies the same rule, so the two executors agree.
  match db.execute_reference(sql) {
    Ok(output) => inspect(text_of(output), content="11 ; 12 ; 13")
    Err(error) =>
      fail("the reference route must accept it too: " + error.message())
  }
  // RESET restores the default.
  ignore(run(db, "RESET order_by_non_integer_literal"))
  match db.execute(sql) {
    Ok(_) => fail("RESET must restore the default rejection")
    Err(error) => inspect(error.category().name(), content="binder")
  }
  // Value forms measured on 2.0.1: 1/0 and 'true'/'false' as well as the boolean literal.
  ignore(run(db, "SET order_by_non_integer_literal = 1"))
  inspect(text_of(run(db, sql)), content="11 ; 12 ; 13")
  ignore(run(db, "SET order_by_non_integer_literal = 'false'"))
  match db.execute(sql) {
    Ok(_) => fail("'false' must switch the setting off")
    Err(error) => inspect(error.category().name(), content="binder")
  }
  match db.execute("SET order_by_non_integer_literal = 2") {
    Ok(_) => fail("2 is not a boolean setting value")
    Err(error) => inspect(error.category().name(), content="invalid_input")
  }
}

///|
test "integer division is //, not a comment" {
  let db = Database::new()
  // Oracle-checked against DuckDB 2.0: integer division truncates toward zero, so
  // -7 // 2 is -3 (not floor -4) and the result keeps an integer type.
  inspect(
    text_of(
      run(db, "select 7 // 2 as a, -7 // 2 as b, 7 // -2 as c, -7 // -2 as d"),
    ),
    content="3|-3|-3|3",
  )
  // The result type is the promoted integer type, and never DOUBLE.
  inspect(
    text_of(run(db, "select typeof(7 // 2) as t, typeof(7::bigint // 2) as u")),
    content="INTEGER|BIGINT",
  )
  // `//` binds like `*` and `/`: 2 + 7 // 2 is 2 + 3, and 7 // 2 * 3 is (7 // 2) * 3.
  inspect(
    text_of(run(db, "select 2 + 7 // 2 as a, 7 // 2 * 3 as b")),
    content="5|9",
  )
  // Comments still work: `--` to end of line and `/* */`, and a single `/` is still division.
  inspect(
    text_of(
      run(db, "select 1 -- two slashes in a comment are not an operator\n"),
    ),
    content="1",
  )
  inspect(text_of(run(db, "select /* 7 // 2 */ 8 / 2 as a")), content="4")
  // Division by zero and BIGINT overflow are errors, as DuckDB reports them.
  match db.execute("select 7 // 0 as a") {
    Err(error) => inspect(error.category() is InvalidInput, content="true")
    Ok(_) => fail("expected a division-by-zero error")
  }
  match db.execute("select (-9223372036854775808)::bigint // (-1) as a") {
    Err(error) => inspect(error.category() is InvalidInput, content="true")
    Ok(_) => fail("expected an overflow error")
  }
  // A non-integer operand is ordinary division with `/`'s measured result type, and a zero
  // divisor still raises (unlike `/`, which answers infinity). The full rule is pinned in
  // divide_mod_wbtest.mbt; this keeps the operator-level check next to the integer cases.
  inspect(
    text_of(
      run(
        db, "select 7.5 // 2 as a, 7.5::FLOAT // 2 as b, 7::DECIMAL(4,1) // 2 as c",
      ),
    ),
    content="3.75|3.75|3.5",
  )
  match db.execute("select 7.5 // 0 as a") {
    Ok(_) => fail("// by zero must be an invalid-input error")
    Err(error) => inspect(error.category() is InvalidInput, content="true")
  }
}

///|
/// INT64_MIN % -1 is 0 in DuckDB, and it has to be answered without a machine division:
/// on x86-64 idiv raises SIGFPE for this pair, while arm64 returns the wrapped 0. That
/// difference is why the native gates (ubuntu-latest) crashed on the ingested corpus and the
/// same run passed on macOS. Both execution routes are pinned because the columnar fast path
/// is a separate implementation from the scalar evaluator.
test "modulo of the 64-bit minimum by -1 is zero" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "select (-9223372036854775808)::bigint % (-1)::bigint as a"),
    ),
    content="0",
  )
  // The columnar route (a column operand, not two literals) used to be the one that crashed.
  ignore(run(db, "create table t(a bigint, b bigint)"))
  ignore(
    run(
      db, "insert into t values (-9223372036854775808, -1), (7, -1), (-9223372036854775808, 3)",
    ),
  )
  inspect(text_of(run(db, "select a % b as m from t")), content="0 ; 0 ; -2")
  // The 32-bit columnar path computes a 32-bit remainder and needs the same guard.
  ignore(run(db, "create table i(a integer, b integer)"))
  ignore(run(db, "insert into i values (-2147483648, -1)"))
  inspect(text_of(run(db, "select a % b as m from i")), content="0")
}

///|
/// The r / b overflow check in checked_mul divided INT64_MIN by -1 for this pair, which is
/// SIGFPE on x86-64 and a silent wrapped INT64_MIN on arm64. DuckDB reports it as out of range.
/// The check is pinned directly because a projected column takes the wrapping columnar path.
test "multiplying the 64-bit minimum by -1 is refused" {
  let failure = try {
    ignore(checked_mul(-9223372036854775808L, -1L))
    None
  } catch {
    error => Some(error)
  }
  match failure {
    None => fail("INT64_MIN * -1 was accepted")
    Some(EngineError::InvalidInput(_)) => ()
    Some(other) => fail("wrong error class: " + other.message())
  }
}

///|
test "CASE gives a NULL branch the other branches' type" {
  let db = Database::new()
  // Oracle-checked against DuckDB 2.0: an untyped NULL branch adopts the type of the other
  // branches, so this CASE is INTEGER and the ELSE NULL does not change that.
  inspect(
    text_of(
      run(
        db, "select case when 3 < 4 then 7 else null end as a, typeof(case when 3 < 4 then 7 else null end) as t",
      ),
    ),
    content="7|INTEGER",
  )
  // A NULL THEN branch adopts the ELSE branch's type as well.
  inspect(
    text_of(
      run(
        db, "select case when 3 > 4 then null else 9 end as a, typeof(case when 3 > 4 then null else 9 end) as t",
      ),
    ),
    content="9|INTEGER",
  )
  // A pair of INTEGER types widens with the same promotion arithmetic uses. 2.0.1's typeof is
  // BIGINT for INTEGER with BIGINT and SMALLINT for TINYINT with SMALLINT, and no value changes
  // (0 stays 0), which is what makes this widening exact enough to perform.
  inspect(
    text_of(
      run(
        db, "select case when true then 1 else 2::bigint end as a, typeof(case when true then 1 else 2::bigint end) as t",
      ),
    ),
    content="1|BIGINT",
  )
  inspect(
    text_of(
      run(
        db, "select case when false then 1::tinyint else 2::smallint end as a, typeof(case when false then 1::tinyint else 2::smallint end) as t",
      ),
    ),
    content="2|SMALLINT",
  )
  // A string arm is still refused by name rather than turned into 0: no common type exists
  // between INTEGER and VARCHAR in DuckDB's own rule either, and before this check the CASE
  // was labelled INTEGER and the string stored as 0.
  match db.execute("select case when true then 1 else 'x' end as a") {
    Ok(_) => fail("a CASE with INTEGER and VARCHAR arms must not be answered")
    Err(error) => {
      inspect(error.category() is NotSupported, content="true")
      inspect(
        error.message().contains("CASE branches of different types"),
        content="true",
      )
    }
  }
}

///|
/// The numeric common types a CASE gives arms of different types.
///
/// DuckDB casts every arm to the CASE's common type, and each type below was measured with
/// `typeof` over the CASE on the local `duckdb` CLI (v2.0.0); the corpus steps that needed the
/// rule are judged against the 2.0.1 oracle. The VALUES matter as much as the type: the DECIMAL
/// arm in a DOUBLE CASE contributes its decimal value, and the INTEGER arm in a DECIMAL CASE
/// contributes `1.00`, which is why the binder casts every arm to the result type.
test "CASE unifies numeric arms with the oracle's common types" {
  let db = Database::new()
  // DOUBLE absorbs DECIMAL: the test_kahan_precision.test shape. The `1.0` ELSE is DECIMAL(2,1),
  // the other arms are DOUBLE, and the result is DOUBLE with 1.0 as a DOUBLE.
  inspect(
    text_of(
      run(
        db, "select i, case when i = 0 then 1e16::double when i = 2 then -1e16::double else 1.0 end as v, typeof(case when i = 0 then 1e16::double when i = 2 then -1e16::double else 1.0 end) as t from range(4) r(i)",
      ),
    ),
    content="0|10000000000000000|DOUBLE ; 1|1|DOUBLE ; 2|-10000000000000000|DOUBLE ; 3|1|DOUBLE",
  )
  // DOUBLE absorbs an integer arm at every width: TINYINT, UTINYINT, BIGINT and HUGEINT beside
  // DOUBLE all answer DOUBLE, and the value is the widened one.
  for arm in ["1::tinyint", "1::utinyint", "1::bigint", "1::hugeint"] {
    let sql = "select case when true then " +
      arm +
      " else 2.0::double end as a, typeof(case when true then " +
      arm +
      " else 2.0::double end) as t"
    inspect(text_of(run(db, sql)), content="1|DOUBLE")
  }
  // FLOAT widens into DOUBLE too, and the widened arm keeps the FLOAT value.
  inspect(
    text_of(
      run(
        db, "select case when true then 1.5::float else 2.0::double end as a, typeof(case when true then 1.5::float else 2.0::double end) as t",
      ),
    ),
    content="1.5|DOUBLE",
  )
  // DECIMAL beside an integer takes decimal_common_type's width and scale: the larger
  // integer-digit count with the decimal's scale. The INTEGER arm becomes 1.0 / 1.00, exactly
  // the value the oracle prints.
  inspect(
    text_of(
      run(
        db, "select case when true then 1 else 2.5 end as a, typeof(case when true then 1 else 2.5 end) as t",
      ),
    ),
    content="1.0|DECIMAL(11,1)",
  )
  inspect(
    text_of(
      run(
        db, "select case when true then 1 else 2.55 end as a, typeof(case when true then 1 else 2.55 end) as t",
      ),
    ),
    content="1.00|DECIMAL(12,2)",
  )
  inspect(
    text_of(
      run(
        db, "select case when true then 123456.78 else 1::bigint end as a, typeof(case when true then 123456.78 else 1::bigint end) as t",
      ),
    ),
    content="123456.78|DECIMAL(21,2)",
  )
  inspect(
    text_of(
      run(
        db, "select case when true then 1.5 else 1::utinyint end as a, typeof(case when true then 1.5 else 1::utinyint end) as t",
      ),
    ),
    content="1.5|DECIMAL(4,1)",
  )
  // DECIMAL beside DECIMAL is the test_kurtosis.test / test_skewness.test shape: the THEN arm
  // is DECIMAL(8,2) and the ELSE arm's decimal arithmetic is DECIMAL(22,2), so the CASE is
  // DECIMAL(22,2) and the outer `::DOUBLE` sees one double per row (123520.78 for n = 4:
  // 123456.78 + 8 * 8).
  inspect(
    text_of(
      run(
        db, "select typeof(case when n % 8 < 4 then 123456.78 else 123456.78 + ((n * 7919) % 13)*((n * 7919) % 13) end) as t from range(1) r(n)",
      ),
    ),
    content="DECIMAL(22,2)",
  )
  inspect(
    text_of(
      run(
        db, "select (case when n % 8 < 4 then 123456.78 else 123456.78 + ((n * 7919) % 13)*((n * 7919) % 13) end)::double as d from range(5) r(n)",
      ),
    ),
    content="123456.78 ; 123456.78 ; 123456.78 ; 123456.78 ; 123520.78",
  )
  // The END-TO-END shape both corpus files use: a CTAS whose column is the CASE, cast to
  // DOUBLE. The type of the created column is the cast's, and the CASE no longer refuses.
  ignore(
    run(
      db, "create table kurt_shape as select n % 8 as g, (case when n % 8 < 4 then 123456.78 else 123456.78 + ((n * 7919) % 13)*((n * 7919) % 13) end)::double as x from range(200) r(n)",
    ),
  )
  inspect(
    text_of(
      run(
        db, "select typeof(x), count(*), count(distinct x) from kurt_shape group by 1",
      ),
    ),
    content="DOUBLE|200|13",
  )
  // A capped decimal width stays refused by name. DuckDB's answer depends on which side
  // carries the digits -- DECIMAL(38,0) beside DECIMAL(2,1) is DECIMAL(38,0), HUGEINT beside
  // DECIMAL(2,1) is DECIMAL(38,1) -- so the pair is not one rule, and it is refused rather
  // than guessed. FLOAT beside DECIMAL is a different refusal: the oracle answers FLOAT, whose
  // display this engine has not settled, so that pair is not attempted either.
  for
    bad in [
      "select case when true then 1::decimal(38,0) else 1.5 end", "select case when true then 1.5 else 1::hugeint end",
      "select case when true then 1.5 else 2.5::float end",
    ] {
    match db.execute(bad) {
      Ok(_) => fail(bad + " must be refused, not given an invented common type")
      Err(error) => {
        inspect(error.category() is NotSupported, content="true")
        inspect(
          error.message().contains("CASE branches of different types"),
          content="true",
        )
      }
    }
  }
}

///|
test "hugeint: minimum literal, typing, and exact ordering" {
  let db = Database::new()
  // Oracle-checked against DuckDB 2.0.1 (hugeint_order_by_extremes): the minimum literal is
  // HUGEINT, while the minimum BIGINT stays BIGINT because its magnitude fits in 64 bits.
  inspect(
    text_of(
      run(db, "select (-170141183460469231731687303715884105728)::hugeint as h"),
    ),
    content="-170141183460469231731687303715884105728",
  )
  inspect(
    text_of(
      run(db, "select typeof(-170141183460469231731687303715884105728) as t"),
    ),
    content="HUGEINT",
  )
  inspect(
    text_of(
      run(
        db, "select typeof(9223372036854775808) as t, typeof(-9223372036854775809) as u",
      ),
    ),
    content="HUGEINT|HUGEINT",
  )
  inspect(
    text_of(
      run(
        db, "select -9223372036854775808 as a, typeof(-9223372036854775808) as t",
      ),
    ),
    content="-9223372036854775808|BIGINT",
  )
  // Past HUGEINT's maximum the literal is UHUGEINT, which is now implemented: DuckDB types it
  // by the smallest type that holds it, so 2^127 is UHUGEINT rather than an error. The value is
  // checked exactly, and one more than 2^128-1 is refused by name (DuckDB's BIGNUM).
  inspect(
    text_of(
      run(
        db, "select 170141183460469231731687303715884105728, typeof(170141183460469231731687303715884105728)",
      ),
    ),
    content="170141183460469231731687303715884105728|UHUGEINT",
  )
  // One more than 2^128-1 is DuckDB's BIGNUM, now implemented exactly: the value is printed
  // without truncation and typed BIGNUM instead of being refused.
  inspect(
    text_of(
      run(
        db, "select 340282366920938463463374607431768211456, typeof(340282366920938463463374607431768211456)",
      ),
    ),
    content="340282366920938463463374607431768211456|BIGNUM",
  )
  inspect(
    db.execute("select -170141183460469231731687303715884105729") is Err(_),
    content="true",
  )
  // Ordering must compare the 128-bit integers exactly, in both directions.
  ignore(run(db, "create table h (a hugeint)"))
  ignore(
    run(
      db, "insert into h values ((-170141183460469231731687303715884105728)::hugeint), (-1111::hugeint), (-1::hugeint), (0::hugeint), (1::hugeint), (1111::hugeint)",
    ),
  )
  inspect(
    text_of(run(db, "select a from h order by a")),
    content="-170141183460469231731687303715884105728 ; -1111 ; -1 ; 0 ; 1 ; 1111",
  )
  inspect(
    text_of(run(db, "select a from h order by a desc")),
    content="1111 ; 1 ; 0 ; -1 ; -1111 ; -170141183460469231731687303715884105728",
  )
}

///|
test "select list: an alias is visible to later expressions" {
  let db = Database::new()
  // Oracle-checked against DuckDB 2.0.1 (test_scalar_projection).
  inspect(text_of(run(db, "select 1 as a, a * 2 as b")), content="1|2")
  inspect(
    text_of(run(db, "select 1 as a, a + 1 as b, b + 1 as c, c + 1")),
    content="1|2|3|4",
  )
  // An alias shadows an input column of the same name in later items; the expansion is the
  // earlier expression, not a read of the projection's own output.
  inspect(
    text_of(run(db, "select x as a, a + 1 from (values (5)) t(x)")),
    content="5|6",
  )
  // The most recent definition wins when an alias is reused.
  inspect(text_of(run(db, "select 1 as a, 2 as a, a + 1")), content="1|2|3")
  // Referencing the item's OWN alias is only an error when that name was already defined;
  // otherwise the name is the input column and the query is valid.
  inspect(db.execute("select 1 as a, a + 1 as a") is Err(_), content="true")
  inspect(
    text_of(run(db, "select a + 1 as a from (values (5)) t(a)")),
    content="6",
  )
}

///|
test "group by: ORDER BY resolves GROUP BY expressions, projected or not" {
  let db = Database::new()
  ignore(run(db, "create table g (i integer, j integer)"))
  ignore(run(db, "insert into g values (3, 4), (3, 5), (3, 7)"))
  // Oracle-checked: test_group_on_expression exercises all nine spellings of the same query,
  // with and without the table qualifier on each clause. DuckDB treats them as one expression.
  let spellings : Array[String] = [
    "select j * 2 from g group by j * 2 order by j * 2", "select g.j * 2 from g group by j * 2 order by j * 2",
    "select j * 2 from g group by g.j * 2 order by j * 2", "select j * 2 from g group by j * 2 order by g.j * 2",
    "select g.j * 2 from g group by j * 2 order by g.j * 2", "select j * 2 from g group by g.j * 2 order by g.j * 2",
    "select g.j * 2 from g group by g.j * 2 order by j * 2", "select g.j * 2 from g group by g.j * 2 order by g.j * 2",
    "select j * 2 as i from g group by j * 2 order by i",
  ]
  for sql in spellings {
    inspect(text_of(run(db, sql)), content="8 ; 10 ; 14")
  }
  // A GROUP BY expression that the select list does NOT project is still a legal ORDER BY key;
  // it is computed as a hidden aggregate item and projected away after the sort.
  inspect(
    text_of(run(db, "select sum(j) from g group by j * 2 order by j * 2")),
    content="4 ; 5 ; 7",
  )
  inspect(
    text_of(run(db, "select j * 2 + 0 from g group by j * 2 order by j * 2")),
    content="8 ; 10 ; 14",
  )
  // An aggregate key that the select list does not project is computed by the aggregate
  // operator, never evaluated per output row by the sort.
  inspect(
    text_of(run(db, "select count(*) from g group by j order by sum(j)")),
    content="1 ; 1 ; 1",
  )
  inspect(
    text_of(run(db, "select j from g group by j order by count(*)")),
    content="4 ; 5 ; 7",
  )
  // An input column that is not grouped is refused by name, not sorted by a guessed key.
  inspect(
    db.execute("select sum(j) from g group by j * 2 order by j") is Err(_),
    content="true",
  )
  inspect(
    db.execute("select sum(j) from g group by j * 2 order by 2") is Err(_),
    content="true",
  )
}

///|
test "order by: an expression is matched structurally, not by a placeholder name" {
  let db = Database::new()
  ignore(run(db, "create table s (a integer)"))
  ignore(run(db, "insert into s values (3), (1), (2)"))
  // The old resolver compared default output NAMES. Both unnamed expressions default to
  // "column1", so `order by -a` matched the aliased item `a * 0 as f` and sorted by the
  // constant. The rows must come out ordered by -a (3, 2, 1), not in insertion order.
  inspect(
    text_of(run(db, "select a, a * 0 as f from s order by -a")),
    content="3|0 ; 2|0 ; 1|0",
  )
}

///|
/// The slice family: the named array_slice/list_slice spelling shares the postfix bounds rule
/// and adds the optional step. Measured on 2.0.1: array_slice('hello',0,2) is 'he',
/// array_slice('hello',-4,-2) is 'ell', and list_slice([1,2,3,4,5],5,1,-1) is [5,4,3,2,1].
test "slice: the named form and its step" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "select array_slice('hello', 0, 2), array_slice('hello', -4, -2)"),
    ),
    content="he|ell",
  )
  inspect(
    text_of(run(db, "select list_slice([1, 2, 3, 4, 5], 5, 1, -1)")),
    content="[5, 4, 3, 2, 1]",
  )
  match db.execute("select array_slice('hello', 1, 3, 2)") {
    Ok(_) => fail("a step over a VARCHAR must be refused, as DuckDB refuses it")
    Err(error) =>
      inspect(
        error.message().contains("slice with a step over VARCHAR"),
        content="true",
      )
  }
}

///|
/// FLATTEN and LIST_ZIP: one level of concatenation, and aligned TUPLEs with a trailing
/// BOOLEAN truncation flag. Measured on 2.0.1: flatten([NULL,[1],[2,3],NULL]) is [1,2,3]
/// (a NULL CHILD contributes nothing) and list_zip([1,2],[3]) pads with NULL.
test "flatten and list_zip" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select flatten([NULL, [1], [2, 3], NULL])")),
    content="[1, 2, 3]",
  )
  inspect(
    text_of(run(db, "select flatten([[1, 2], [3, 4]])")),
    content="[1, 2, 3, 4]",
  )
  inspect(
    text_of(run(db, "select list_zip([1, 2], [3])")),
    content="[(1, 3), (2, NULL)]",
  )
  inspect(
    text_of(run(db, "select list_zip([1, 2], [3, 4], true)")),
    content="[(1, 3), (2, 4)]",
  )
}

///|
/// The aggregate families added from the audit: bitwise reductions, covariance, population
/// deviation, exact DECIMAL average, first non-NULL, most frequent, compensated sum and
/// product. The expectations are the oracle's values for the same inputs.
test "aggregate families: bitwise, covariance, decimal average, fsum" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select bit_and(i), bit_or(i), bit_xor(i) from (values (3),(7),(15)) t(i)",
      ),
    ),
    content="3|15|11",
  )
  inspect(
    text_of(run(db, "select covar_pop(3, 3), regr_count(1, 1)")),
    content="0|1",
  )
  inspect(
    text_of(
      run(
        db, "select decimal_average(x) from (values (3::DECIMAL(5,0)), (4::DECIMAL(5,0))) t(x)",
      ),
    ),
    content="4",
  )
  inspect(
    text_of(
      run(
        db, "select printf('%.17g', fsum(v)) from (values (1e16::DOUBLE), (1.0), (-1e16)) t(v)",
      ),
    ),
    content="1",
  )
  inspect(
    text_of(run(db, "select any_value(x) from (values (NULL), (2), (3)) t(x)")),
    content="2",
  )
  inspect(
    text_of(run(db, "select mode(x) from (values ('a'), ('b'), ('b')) t(x)")),
    content="b",
  )
}

///|
/// GROUP BY resolves a bare name against the FROM scope BEFORE a select-list alias. The old
/// resolver replaced it with the alias, so `select i % 4 i ... group by i` grouped by i % 4
/// (four groups) instead of the input i (eight); flatten.test's nested_lists exposed it.
test "group by: the FROM column wins over a select alias" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select i % 4 i, list(j order by j) from (values (0,0),(4,4),(0,8),(4,12)) t(i,j) group by i order by 2",
      ),
    ),
    content="0|[0, 8] ; 0|[4, 12]",
  )
}

///|
/// DuckDB accepts a TUPLE's VARCHAR rendering as STRUCT text positionally:
/// `'(1, 2)'::STRUCT(a INTEGER, b INTEGER)` is {a: 1, b: 2} on 2.0.1.
test "VARCHAR tuple text casts to a STRUCT positionally" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select ('(1, 2)'::STRUCT(a INTEGER, b INTEGER)).a")),
    content="1",
  )
}

///|
/// The statistics family used to be refused by name because the SQLLogicTest harness compared
/// a rounded expectation as exact text. The harness now applies DuckDB's own `ApproxEqual`
/// rule, so the family is implemented and its values are pinned in
/// aggregate_statistics_wbtest.mbt; this test keeps the historical reason from being
/// reintroduced as a refusal.
test "statistics aggregates answer instead of refusing" {
  let db = Database::new()
  for
    sql in [
      "select regr_slope(1, 1)", "select corr(1, 1)", "select var_pop(1)", "select kurtosis(1)",
      "select sem(1)",
    ] {
    match db.execute(sql) {
      Ok(_) => ()
      Err(error) => fail(sql + " must be answered: " + error.message())
    }
  }
}

///|
/// `list(DISTINCT x)` is refused without an order, because DuckDB returns the hash table's
/// order. With an aggregate ORDER BY over the argument itself the order IS defined, which is
/// the one form implemented (measured on the pinned lane: `[Social, Health, Environmental]`).
test "list(DISTINCT x) needs its ORDER BY to be the argument" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select list(distinct x order by x desc) from (values (1), (2), (1)) t(x)",
      ),
    ),
    content="[2, 1]",
  )
  match db.execute("select list(distinct x) from (values (1), (2), (1)) t(x)") {
    Ok(_) => fail("list(DISTINCT x) without an ORDER BY must stay refused")
    Err(error) => inspect(error.category().name(), content="not_supported")
  }
  // An ORDER BY outside the argument is DuckDB's binder error, not a guessed order.
  match
    db.execute(
      "select list(distinct x order by y) from (values (1, 2), (2, 1)) t(x, y)",
    ) {
    Ok(_) =>
      fail(
        "a DISTINCT aggregate ORDER BY outside the argument must be rejected",
      )
    Err(error) => inspect(error.category().name(), content="binder")
  }
}

///|
/// `BLOB || BLOB` concatenates BYTES and keeps the BLOB type; a BLOB beside a VARCHAR widens
/// to VARCHAR (DuckDB's implicit cast), which is why the two spellings disagree on `typeof`.
test "BLOB concatenation keeps bytes and the BLOB type" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select typeof('a'::blob || 'b'::blob)")),
    content="BLOB",
  )
  inspect(
    text_of(run(db, "select typeof('a'::blob || 'b')")),
    content="VARCHAR",
  )
  inspect(text_of(run(db, "select 'ab'::blob || 'cd'::blob")), content="abcd")
}

///|
/// `INSERT INTO t FROM <source>` inserts every column of the source, which is the statement
/// `INSERT INTO t SELECT * FROM <source>`. Oracle-checked against DuckDB 2.0.1: the row width
/// comes from the source, so a one-column source into a two-column table is a Binder error, and
/// an explicit column list applies to the FROM spelling exactly as it does to SELECT.
test "insert into from inserts every column of the source" {
  let db = Database::new()
  ignore(run(db, "create table t(i integer)"))
  ignore(run(db, "insert into t from range(3) r(i)"))
  inspect(text_of(run(db, "select * from t")), content="0 ; 1 ; 2")
  ignore(run(db, "create table wide(i integer, j integer)"))
  match db.execute("insert into wide from (values (1)) v(a)") {
    Ok(_) => fail("a one-column source into a two-column table must be refused")
    Err(error) => inspect(error.category() is Binder, content="true")
  }
  ignore(run(db, "insert into wide from (values (7, 8), (9, 10)) v(a, b)"))
  inspect(text_of(run(db, "select * from wide")), content="7|8 ; 9|10")
  // With a column list the source's first column lands in `j` and `i` stays NULL.
  ignore(run(db, "create table u(i integer, j integer)"))
  ignore(run(db, "insert into u (j) from (values (5)) v(a)"))
  ignore(run(db, "insert into u (j) select 6"))
  inspect(text_of(run(db, "select * from u")), content="NULL|5 ; NULL|6")
}

///|
/// `INSERT ... BY NAME` matches the query's output columns to the table's columns by NAME, so
/// the query order does not matter and a column the query does not name is stored as NULL.
/// Oracle-checked against DuckDB 2.0.1; `BY POSITION` is the default order whatever aliases the
/// query writes.
test "insert by name matches columns by name" {
  let db = Database::new()
  ignore(run(db, "create table t(i integer, j integer)"))
  ignore(run(db, "insert into t by name select 42 as j"))
  ignore(run(db, "insert into t by name select 84 as i"))
  ignore(run(db, "insert into t by name select 99 as j, 9 as i"))
  ignore(run(db, "insert into t by position select 1 as j, 10 as i"))
  inspect(
    text_of(run(db, "select * from t")),
    content="NULL|42 ; 84|NULL ; 9|99 ; 1|10",
  )
  // A quoted column name matches the table's column by its spelled name.
  ignore(
    run(
      db, "create table \"My Table\"(\"My Column 1\" integer, \"My Column 2\" integer)",
    ),
  )
  ignore(
    run(db, "insert into \"My Table\" by name select 1 as \"My Column 2\""),
  )
  inspect(text_of(run(db, "select * from \"My Table\"")), content="NULL|1")
  // A parenthesised SELECT is a body too.
  ignore(run(db, "insert into t by name (select 7 as i)"))
  inspect(text_of(run(db, "select * from t where i = 7")), content="7|NULL")
}

///|
/// The shapes `INSERT ... BY NAME` rejects. Each is DuckDB's own Binder error (measured on
/// 2.0.1), not a refusal, so the statement must fail AND leave the table unchanged.
test "insert by name refuses the shapes DuckDB rejects" {
  let db = Database::new()
  ignore(run(db, "create table t(i integer, j integer)"))
  for
    sql in [
      // A name the table does not have, including the rowid pseudo-column.
      "insert into t by name select 1 as xxx", "insert into t by name select 1 as rowid",
      // Two source columns of one name would write one target column twice.
       "insert into t by name select 1 as i, 2 as i",
      // A column list cannot be combined with BY NAME, and BY NAME needs a SELECT body.
       "insert into t by name (i) select 1 as j", "insert into t by name values (1, 2)",
      "insert into t by name (values (1, 2))",
      // An explicit column list cannot name one column twice either.
       "insert into t (i, i) select 1, 2",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("'" + sql + "' must be refused")
      Err(error) => inspect(error.category() is Binder, content="true")
    }
  }
  inspect(text_of(run(db, "select * from t")), content="")
}

///|
/// `OVERRIDING {SYSTEM|USER} VALUE` is accepted and ignored. The clause only picks whether an
/// identity column's value is used, and this engine refuses an IDENTITY column at CREATE, so for
/// every table it can create the clause is a no-op -- DuckDB's own rule for a non-identity
/// column (measured on 2.0.1). What is not a no-op is the combination with DEFAULT VALUES, which
/// DuckDB rejects, and `OVERRIDING VALUE`, which is not grammar.
test "overriding system or user value is accepted and ignored" {
  let db = Database::new()
  ignore(run(db, "create table strings(i varchar)"))
  ignore(run(db, "insert into strings overriding system value values (1)"))
  ignore(run(db, "insert into strings overriding user value select 2"))
  ignore(
    run(db, "insert into strings (i) overriding system value select 'three'"),
  )
  inspect(
    text_of(run(db, "select * from strings order by i")),
    content="1 ; 2 ; three",
  )
  match db.execute("insert into strings overriding value select 3") {
    Ok(_) => fail("OVERRIDING VALUE is not grammar")
    Err(error) => inspect(error.category() is Parser, content="true")
  }
  for
    sql in [
      "insert into strings overriding system value default values", "insert into strings overriding user value default values",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("OVERRIDING cannot be combined with DEFAULT VALUES")
      Err(error) => inspect(error.category() is Binder, content="true")
    }
  }
}

///|
test "eval: coalesce short-circuits per row and logical/case coerce integers" {
  let db = Database::new()
  // Constant COALESCE short-circuits before evaluating `'hello'::INT`.
  inspect(
    text_of(db.execute("SELECT COALESCE(1, 'hello'::INT)").unwrap()),
    content="1",
  )
  // Per-row COALESCE short-circuiting over mixed NULL and non-NULL rows.
  ignore(db.execute("CREATE TABLE co_t(id INTEGER, a INTEGER, b VARCHAR)"))
  ignore(
    db.execute(
      "INSERT INTO co_t VALUES (1, 10, 'bad'), (2, NULL, '20'), (3, 30, 'still_bad')",
    ),
  )
  inspect(
    text_of(
      db
      .execute("SELECT id, COALESCE(a, b::INT) FROM co_t ORDER BY id")
      .unwrap(),
    ),
    content="1|10 ; 2|20 ; 3|30",
  )
  // CASE truthiness & logical operator integer coercion.
  inspect(
    text_of(
      db
      .execute(
        "SELECT CASE WHEN 1 THEN 13 ELSE 12 END, CASE WHEN 0 THEN 13 ELSE 12 END, 1 AND 0, 0 OR 2",
      )
      .unwrap(),
    ),
    content="13|12|false|true",
  )
  // Unary plus on VARCHAR is a Binder Error, while numeric unary plus stays valid.
  match db.execute("SELECT +'hello'") {
    Err(Binder(_)) => ()
    _ => fail("expected Binder error for unary plus on VARCHAR")
  }
  inspect(
    text_of(db.execute("SELECT +42, +(-3.5)").unwrap()),
    content="42|-3.5",
  )
}

///|
test "numeric: implicit comparison cast, abs(-0.0), float division precision, and AVG(HUGEINT) overflow" {
  let db = Database::new()
  // 13-implicit-comparison-cast
  inspect(
    text_of(
      db
      .execute("SELECT '1000' > 20, DATE '2021-01-01' = '2021-01-01'")
      .unwrap(),
    ),
    content="true|true",
  )
  // 29-abs-negative-zero
  inspect(
    text_of(
      db
      .execute("SELECT abs('-0.0'::DOUBLE)::VARCHAR, 1.0 / abs('-0.0'::DOUBLE)")
      .unwrap(),
    ),
    content="0.0|Infinity",
  )
  // 39-float-overflow: FLOAT / FLOAT computes in single precision and overflows to Infinity.
  inspect(
    text_of(db.execute("SELECT 2e38::FLOAT / 0.1::FLOAT").unwrap()),
    content="Infinity",
  )
  // 44-hugeint-sum-overflow: AVG over HUGEINT detects 128-bit sum overflow.
  match
    db.execute(
      "SELECT AVG(170141183460469231731687303715884105727) FROM range(10)",
    ) {
    Err(InvalidInput(_)) => ()
    _ => fail("expected InvalidInput overflow error for AVG(HUGEINT)")
  }
}

///|
test "string: length counts Unicode code points and upper/lower fold non-ASCII" {
  let db = Database::new()
  inspect(
    text_of(
      db
      .execute(
        "SELECT upper('áaaá'), lower('S̈'), length('🤦🏼‍♂️')",
      )
      .unwrap(),
    ),
    content="ÁAAÁ|s̈|5",
  )
}
