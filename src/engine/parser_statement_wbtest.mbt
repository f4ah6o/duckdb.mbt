///|
/// Statement-form and FROM-item tests for the by-name refusals, plus the WITH clause.
///
/// Every expectation here is either oracle-checked against libduckdb 2.0.1 (the recorded corpus)
/// or derived from DuckDB's own parser: the refusals exist so that a statement this engine does
/// not implement is named instead of surfacing as "expected a statement", which the harness reads
/// as the rejection a `statement error` step asks for.

///|
/// The refusal feature name for a statement, or the empty string when it executed.
fn statement_refusal_feature(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => ""
    Err(error) =>
      match error {
        NotSupported(feature~, ..) => feature
        _ => "not a by-name refusal: " + error.message()
      }
  }
}

///|
test "statement forms this engine does not implement are refused by name" {
  let db = Database::new()
  for
    pair in [
      // BEGIN/COMMIT/ROLLBACK are now implemented. Their old entries are moved/covered alongside
      // the remaining still-refused statement forms so the by-name property keeps full coverage.
      ("SHOW TABLES", "statement: SHOW"),
      ("VACUUM", "statement: VACUUM"),
      ("COPY (SELECT 1) TO 'x.csv'", "statement: COPY"),
      ("ATTACH 'x.duckdb' AS other", "statement: ATTACH/DETACH"),
      ("EXPLAIN SELECT 1", "statement: EXPLAIN"),
      ("ALTER TABLE t ADD COLUMN c INTEGER", "statement: ALTER TABLE ADD"),
      ("DESCRIBE SELECT 1", "statement: DESCRIBE"),
      ("USE other", "statement: USE"),
    ] {
    let (sql, feature) = pair
    inspect(statement_refusal_feature(db, sql), content=feature)
  }
}

///|
/// PRAGMA is a statement form this engine implements, so the refusal is about the NAME: a
/// pragma whose setting this engine CARRIES changes the same session value its SET spelling
/// does, and one it carries no rule for (`timezone`) is still refused by name.
test "a PRAGMA is carried or refused by NAME, not by its form" {
  let db = Database::new()
  // Both spellings are accepted, and `default_order` changes the default sort direction,
  // exactly as the SET form does.
  for
    sql in [
      "PRAGMA default_order='DESCENDING'", "pragma default_order='ASC'", "SET default_order='ASCENDING'",
    ] {
    inspect(text_of(run(db, sql)), content="")
  }
  ignore(run(db, "PRAGMA default_order='DESCENDING'"))
  inspect(
    text_of(run(db, "select a from (values (12), (13), (11)) t(a) order by a")),
    content="13 ; 12 ; 11",
  )
  ignore(run(db, "RESET default_order"))
  inspect(
    text_of(run(db, "select a from (values (12), (13), (11)) t(a) order by a")),
    content="11 ; 12 ; 13",
  )
  // A pragma this engine carries NO rule for changes what a query means, so it stays
  // refused by name rather than accepted as a no-op.
  inspect(
    statement_refusal_feature(db, "PRAGMA timezone='Europe/Paris'"),
    content="PRAGMA timezone",
  )
  // The accepted pragmas are the inert execution/verification/profiling toggles.
  for
    sql in [
      "PRAGMA disable_verification", "PRAGMA threads=1", "PRAGMA debug_force_external=true",
      "PRAGMA disable_optimizer", "PRAGMA enable_optimizer", "PRAGMA enable_profiling = 'json'",
      "PRAGMA disable_profiling",
    ] {
    inspect(text_of(run(db, sql)), content="")
  }
  // A malformed pragma value stays a parse error, as it is in DuckDB.
  match db.execute("PRAGMA default_order())") {
    Ok(_) => fail("a malformed pragma must not be accepted")
    Err(error) => inspect(error.category().name(), content="parser")
  }
  // An unrecognised value is an invalid-input error, not a silently accepted default.
  match db.execute("PRAGMA default_order='UNKNOWN'") {
    Ok(_) => fail("an unrecognised default_order value must not be accepted")
    Err(error) => inspect(error.category().name(), content="invalid_input")
  }
}

///|
/// A second statement after the terminator. `Database::execute` splits the list and runs every
/// statement, returning the last result (see batch_wbtest.mbt for the separator rules and the
/// corpus shape). The ONE-STATEMENT parse entry still refuses a list by name: handing it one
/// means the caller wants a single statement, and a parse error would let a `statement error`
/// step pass on a command DuckDB accepts.
test "execute runs a statement list; the single-statement parse entry refuses it by name" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "CREATE TABLE t AS SELECT 1 AS a; INSERT INTO t VALUES (2)"),
    ),
    content="",
  )
  inspect(text_of(run(db, "SELECT a FROM t ORDER BY a")), content="1 ; 2")
  // One trailing semicolon is still the ordinary terminator.
  inspect(text_of(run(db, "SELECT 1;")), content="1")
  match parse_sql("SELECT 1; SELECT 2") {
    Ok(_) =>
      fail("the single-statement parse entry must not accept a statement list")
    Err(NotSupported(feature~, ..)) =>
      inspect(feature, content="multiple statements in one command")
    Err(error) =>
      fail("a statement list must be refused by name, got " + error.message())
  }
}

///|
/// WITH is a statement form, not decoration: a CTE names a query that a later FROM can read.
/// The bodies below are the corpus' shapes -- a VALUES list, a plain SELECT, a chain of CTEs --
/// and the expected values are the ones DuckDB returns for the same text.
test "WITH: a CTE is a query a later FROM can read" {
  let db = Database::new()
  inspect(
    text_of(run(db, "WITH t AS (SELECT 1 AS a) SELECT a FROM t")),
    content="1",
  )
  // A bare VALUES list in a CTE has positional column names, the same as the inline relation it
  // is: reading a named column needs the CTE's own column list, which is why upstream writes
  // `WITH t(a) AS (VALUES ...)` whenever it reads one by name.
  inspect(
    text_of(run(db, "WITH t AS (VALUES (1), (2)) SELECT * FROM t")),
    content="1 ; 2",
  )
  // A column list renames the body's output, exactly as it does on a derived table.
  inspect(
    text_of(run(db, "WITH t(a, b) AS (SELECT 1, 2) SELECT a, b FROM t")),
    content="1|2",
  )
  inspect(
    text_of(run(db, "WITH t(x) AS (VALUES (10), (20)) SELECT x FROM t")),
    content="10 ; 20",
  )
}

///|
test "WITH: later CTEs and the main query read earlier ones" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "WITH a AS (SELECT 1 AS x), b AS (SELECT x + 1 AS y FROM a) SELECT y FROM b",
      ),
    ),
    content="2",
  )
  // The same CTE read twice is the same rows both times, and a comma list is a cross join.
  inspect(
    text_of(run(db, "WITH t AS (SELECT 1 AS x) SELECT p.x, q.x FROM t p, t q")),
    content="1|1",
  )
  // A derived table sees the outer CTEs, and may open a CTE list of its own.
  inspect(
    text_of(
      run(db, "WITH o AS (SELECT 3 AS x) SELECT x FROM (SELECT x FROM o) q"),
    ),
    content="3",
  )
  inspect(
    text_of(
      run(db, "SELECT x FROM (WITH i AS (SELECT 4 AS x) SELECT x FROM i) q"),
    ),
    content="4",
  )
}

///|
/// MATERIALIZED chooses WHEN the body runs, not what it returns. Every CTE body this engine can
/// express is a deterministic query over the sources it names, so both spellings are accepted and
/// mean the same rows; the flag is not carried, which is why there is no third behaviour to test.
test "WITH: AS MATERIALIZED and AS NOT MATERIALIZED are the same rows" {
  let db = Database::new()
  for
    sql in [
      "WITH t AS MATERIALIZED (SELECT 7 AS x) SELECT x FROM t", "WITH t AS NOT MATERIALIZED (SELECT 7 AS x) SELECT x FROM t",
      "WITH t AS (SELECT 7 AS x) SELECT x FROM t",
    ] {
    inspect(text_of(run(db, sql)), content="7")
  }
}

///|
test "WITH: the CTE shadows a table of the same name, and a reference can rename columns" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE shadowed AS SELECT 1 AS a"))
  // Without the CTE the table is what FROM reads; with it the CTE wins, which is DuckDB's
  // resolution order (the table is still there afterwards).
  inspect(text_of(run(db, "SELECT a FROM shadowed")), content="1")
  inspect(
    text_of(run(db, "WITH shadowed AS (SELECT 99 AS a) SELECT a FROM shadowed")),
    content="99",
  )
  inspect(text_of(run(db, "SELECT a FROM shadowed")), content="1")
  inspect(
    text_of(run(db, "WITH t AS (SELECT 1 AS a) SELECT z FROM t AS q(z)")),
    content="1",
  )
}

///|
/// A WITH clause introduces SELECT or VALUES only, and a recursive body this executor has no
/// fixpoint rule for is refused by name instead of expanded once and answered with the first
/// iteration's rows.
test "a data-modifying WITH and a non-fixpoint recursion are refused by name" {
  let db = Database::new()
  inspect(
    statement_refusal_feature(
      // The fixpoint itself is implemented (see recursive_cte_wbtest.mbt); what stays refused is
      // a recursive body whose shape is not `<seed> UNION [ALL] <step>`, so the refusal this test
      // protects is still covered by a construct the engine does not answer.
      db, "WITH RECURSIVE r(i) AS (SELECT i FROM r) SELECT * FROM r",
    ),
    content="WITH RECURSIVE body that is not <seed> UNION [ALL] <step>",
  )
  ignore(run(db, "CREATE TABLE into_cte AS SELECT 1 AS a"))
  inspect(
    statement_refusal_feature(
      db, "WITH t AS (SELECT 1 AS a) INSERT INTO into_cte SELECT a FROM t",
    ),
    content="WITH introducing a non-SELECT statement",
  )
  // A body naming its own CTE is not a recursion here: the name enters scope only after the body
  // is parsed, so the reference is a missing table -- an error, not an endless expansion.
  let category = match
    db.execute("WITH t AS (SELECT a FROM t) SELECT a FROM t") {
    Ok(_) => "ok"
    Err(error) => error.category().name()
  }
  inspect(category, content="catalog")
}

///|
test "SELECT ALL is SELECT" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT ALL 1")), content="1")
  inspect(
    text_of(run(db, "SELECT ALL a FROM (VALUES (1), (1)) t(a) ORDER BY 1")),
    content="1 ; 1",
  )
}

///|
/// The FROM-clause refusals. These were trailing input before: the FROM item ended and the next
/// token was unparseable, so a JOIN and an UNNEST were reported as the same generic syntax error.
///
/// INNER / LEFT / RIGHT / FULL / CROSS / NATURAL / POSITIONAL joins are implemented now, so the
/// by-name refusal this test used to pin moved to the three join operators that are still not:
/// SEMI, ANTI and ASOF each change which side is projected or how a match is chosen, which is a
/// different row rule rather than a different spelling.
test "FROM-clause shapes this engine does not implement are refused by name" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE joined AS SELECT 1 AS a"))
  for
    pair in [
      ("SELECT * FROM joined a SEMI JOIN joined b ON a.a = b.a", "JOIN: SEMI"),
      ("SELECT * FROM joined a ANTI JOIN joined b ON a.a = b.a", "JOIN: ANTI"),
      ("SELECT * FROM joined a ASOF JOIN joined b ON a.a = b.a", "JOIN: ASOF"),
    ] {
    inspect(statement_refusal_feature(db, pair.0), content=pair.1)
  }
  // The implemented joins produce the rows they are supposed to, so the refusal above cannot be
  // a blanket one: this is the witness that naming SEMI/ANTI/ASOF is not covering for a JOIN
  // that also fails.
  inspect(
    text_of(run(db, "SELECT a.a, b.a FROM joined a JOIN joined b ON a.a = b.a")),
    content="1|1",
  )
  inspect(
    text_of(
      run(
        db, "SELECT x.a, y.a FROM joined x LEFT JOIN joined y ON x.a = y.a + 1",
      ),
    ),
    content="1|NULL",
  )
  inspect(
    text_of(run(db, "SELECT count(*) FROM joined a CROSS JOIN joined b")),
    content="1",
  )
  inspect(
    text_of(
      run(
        db, "SELECT count(*) FROM joined a FULL OUTER JOIN joined b ON a.a = b.a",
      ),
    ),
    content="1",
  )
  // `generate_series` and `UNNEST` are row producers now (see table_fn_wbtest.mbt); the
  // refusal this loop pins moved to the functions whose exact row set this engine cannot
  // reproduce, and each is named with its function so the report stays actionable.
  for
    pair in [
      (
        "SELECT * FROM test_vector_types(NULL::INT)", "table function in FROM: test_vector_types()",
      ),
      (
        "SELECT * FROM read_json('x.json')", "table function in FROM: read_json()",
      ),
      ("SELECT * FROM read_csv('x.csv')", "table function in FROM: read_csv()"),
    ] {
    inspect(statement_refusal_feature(db, pair.0), content=pair.1)
  }
  // The comma list itself is still a cross join, and an alias that is not a join keyword still
  // parses: the refusal must not swallow either.
  inspect(
    text_of(run(db, "SELECT a.a, b.a FROM joined a, joined b")),
    content="1|1",
  )
  inspect(text_of(run(db, "SELECT x.a FROM joined x")), content="1")
}

///|
/// The COLLATE and HAVING rows here moved from "not implemented" to implemented (the
/// expression forms and the column-definition form run; see the collation and HAVING whitebox
/// tests). The two stage combinations HAVING does not implement stay refused. A method call and
/// a non-integer interval multiplier are still trailing input refused by name.
test "expression and clause shapes are refused by name" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE collated AS SELECT 'a' AS s"))
  // A column collation is STORED now (the catalog records the name), and an unknown collation is
  // DuckDB's own Catalog error rather than a by-name refusal, so it is not asserted here.
  inspect(
    text_of(run(db, "CREATE TABLE c2 (s VARCHAR COLLATE NOCASE)")),
    content="",
  )
  inspect(
    statement_refusal_feature(
      db, "SELECT unnest([1, 2]) AS u GROUP BY u HAVING true",
    ),
    content="HAVING with unnest in the select list",
  )
  inspect(
    statement_refusal_feature(
      db, "SELECT s, row_number() OVER () AS rn FROM collated GROUP BY s HAVING true",
    ),
    content="HAVING with a window function",
  )
  inspect(
    statement_refusal_feature(db, "SELECT INTERVAL '1 day' * 2.5"),
    content="INTERVAL multiplication by a non-integer",
  )
  // The computed interval amount is implemented now, and both its spellings agree.
  inspect(text_of(run(db, "SELECT INTERVAL (2) HOUR")), content="02:00:00")
  // The literal spellings are untouched.
  inspect(text_of(run(db, "SELECT INTERVAL '1 day'")), content="1 day")
  inspect(text_of(run(db, "SELECT INTERVAL 1 DAY")), content="1 day")
}

///|
/// A refusal must be a `NotSupported`, never a parse error: the harness counts a parser failure as
/// the rejection a `statement error` step asks for, so a parse error on a statement DuckDB accepts
/// is a pass for the wrong reason. This is the property the whole change exists to preserve.

///|
/// CHECKPOINT flushes the write-ahead log. This engine keeps data in memory and has no WAL or
/// database file, so the statement is a documented no-op: DuckDB prints nothing, and a later query
/// must see exactly the data written before it.
test "CHECKPOINT is a documented no-op" {
  let db = Database::new()
  ignore(run(db, "create table chk (i integer)"))
  ignore(run(db, "insert into chk values (1), (2)"))
  inspect(rows_of(run(db, "CHECKPOINT")).length(), content="0")
  inspect(rows_of(run(db, "checkpoint;")).length(), content="0")
  inspect(text_of(run(db, "select sum(i) from chk")), content="3")
}

///|
test "every new refusal is NotSupported rather than a parse error" {
  let db = Database::new()
  for
    sql in [
      "PRAGMA timezone='Europe/Paris'", "SHOW TABLES", "VACUUM",
      // The recursion itself is implemented now; a recursive body with no UNION shape is the
      // same position with a fixpoint rule this executor still does not have, so the property
      // this test protects -- a refusal is NOT_SUPPORTED, never a parse error -- stays covered.
       "WITH RECURSIVE t(i) AS (SELECT i FROM t) SELECT * FROM t", "SELECT unnest([1, 2]) AS u GROUP BY u HAVING true",
      // The JOIN refusal this used to pin is retired: INNER joins are implemented. SEMI is the
      // same position with a row rule this engine still does not produce, so the property this
      // test protects -- a refusal is NOT_SUPPORTED, never a parse error -- stays covered.
       "SELECT * FROM a SEMI JOIN b ON a.x = b.x", "SELECT INTERVAL '1 day' * 2.5",
      "USE db",
    ] {
    let category = match db.execute(sql) {
      Ok(_) => "ok"
      Err(error) => error.category().name()
    }
    inspect(category, content="not_supported")
  }
}

///|
/// A FROM-first query is the same SELECT with its source written before the projection. The
/// clause ORDER is the measured one: the WHERE belongs after the select list, so the FROM-first
/// spelling `FROM t WHERE p SELECT x` is the parser error the oracle reports.
test "from-first queries are selects with the source written first" {
  let db = Database::new()
  inspect(
    text_of(run(db, "from range(3) t(a) select a order by a desc")),
    content="2 ; 1 ; 0",
  )
  // The SELECT list is optional: `FROM t` is `SELECT * FROM t`.
  inspect(text_of(run(db, "from range(2) t(a)")), content="0 ; 1")
  ignore(run(db, "create table f (a integer, b varchar)"))
  ignore(run(db, "insert into f values (1, 'x'), (2, 'y')"))
  inspect(text_of(run(db, "from f select b where a > 1")), content="y")
  // A parenthesised query is a FROM source here too.
  inspect(text_of(run(db, "from (select 1 as x) select x")), content="1")
  // The clauses keep their ordinary order: a WHERE before SELECT is not FROM-first syntax.
  match db.execute("from f where a > 0 select a") {
    Ok(_) => fail("a WHERE before SELECT is not a FROM-first query")
    Err(error) => inspect(error.category() is Parser, content="true")
  }
}

///|
/// `INSERT INTO t FROM <source>` is the same statement as `INSERT INTO t SELECT * FROM
/// <source>`, and `BY NAME` is a flag the executor reads. Both are carried in the one
/// `InsertSelect` node, so the executor has no second body shape to implement.
test "insert from and by name parse into the insert-select statement" {
  let from_statement = match parse_sql("insert into t from range(3) r(i)") {
    Ok(statement) => statement
    Err(error) => fail("unexpected error: " + error.message())
  }
  match from_statement {
    InsertSelect(table~, columns~, by_name~, query~, ..) => {
      inspect(table, content="t")
      inspect(columns.length(), content="0")
      inspect(by_name, content="false")
      match query.items[0] {
        Star => ()
        _ => fail("INSERT ... FROM must desugar to a SELECT *")
      }
      inspect(query.from is Some(_), content="true")
    }
    _ => fail("INSERT ... FROM must parse as InsertSelect")
  }
  match parse_sql("insert into t by name select 1 as j") {
    Ok(InsertSelect(by_name~, query~, ..)) => {
      inspect(by_name, content="true")
      inspect(query.items.length(), content="1")
    }
    Ok(_) => fail("INSERT ... BY NAME must parse as InsertSelect")
    Err(error) => fail("unexpected error: " + error.message())
  }
  // BY POSITION is the default order, so it carries no flag.
  match parse_sql("insert into t by position select 1") {
    Ok(InsertSelect(by_name~, ..)) => inspect(by_name, content="false")
    Ok(_) => fail("BY POSITION must parse as InsertSelect")
    Err(error) => fail("unexpected error: " + error.message())
  }
}

///|
/// The INSERT shapes this engine does not implement are refused by NAME, not left as parse
/// errors: a parse error would be the rejection a `statement error` step asks for, and the
/// statement is valid DuckDB.
test "unsupported INSERT shapes are refused by name" {
  let db = Database::new()
  // OR REPLACE is implemented now; the OTHER conflict actions are the refused shapes.
  inspect(
    statement_refusal_feature(db, "INSERT OR IGNORE INTO t VALUES (1)"),
    content="INSERT OR <conflict action>",
  )
  inspect(
    statement_refusal_feature(db, "INSERT INTO t DEFAULT VALUES"),
    content="INSERT ... DEFAULT VALUES",
  )
}

///|
/// A generated column is parsed (name plus expression) instead of being refused, because the
/// corpus' insert_by_name file CREATES such a table and only then expects the INSERT naming it to
/// be rejected. The statement reaches execution, which binds the expression and records the
/// column; that half is pinned in the database whitebox tests.
test "a generated column in CREATE TABLE parses with its expression" {
  match parse_sql("CREATE TABLE g (a INTEGER, b AS ((a)::DATE))") {
    Ok(CreateTable(columns~, generated~, ..)) => {
      inspect(columns.length(), content="2")
      inspect(generated.length(), content="1")
      let (index, expression) = generated[0]
      inspect(index, content="1")
      inspect(
        match expression {
          Cast(..) => true
          _ => false
        },
        content="true",
      )
    }
    Ok(_) =>
      fail("CREATE TABLE with a generated column must parse as CreateTable")
    Err(error) => fail("unexpected error: " + error.message())
  }
}

///|
/// A GENERATED column is computed from the row on every read, its type is the expression's bound
/// type, and an INSERT cannot write it. Measured on 2.0.1:
///
/// * `CREATE TABLE g (a INTEGER, b AS (a + 1), c INTEGER)` succeeds with b INTEGER;
/// * `INSERT INTO g (a, c) VALUES (1, 10)` stores a and c, and `SELECT *` answers 1, 2, 10;
/// * naming b in a BY NAME insert is the Binder error "Cannot insert into a generated column";
/// * a positional `INSERT ... VALUES` takes only the insertable columns (a and c here);
/// * a generated expression that reads ANOTHER generated column is refused BY NAME.
test "generated columns: created, computed on read, refused on insert" {
  let db = Database::new()
  inspect(
    list_run(db, "create table g (a INTEGER, b AS (a + 1), c INTEGER)"),
    content="(no rows)",
  )
  inspect(
    list_run(db, "insert into g (a, c) values (1, 10)"),
    content="(no rows)",
  )
  inspect(list_run(db, "select * from g"), content="1 | 2 | 10")
  inspect(list_run(db, "select typeof(b) from g"), content="INTEGER")
  // A later base column may be read: the expression is bound against the table's own schema.
  inspect(
    list_run(db, "create table g2 (a INTEGER, b AS (c + 1), c INTEGER)"),
    content="(no rows)",
  )
  inspect(list_run(db, "insert into g2 values (1, 10)"), content="(no rows)")
  inspect(list_run(db, "select * from g2"), content="1 | 11 | 10")
  // A generated column cannot be written by name or by an explicit column list.
  inspect(
    statement_refusal_feature(db, "insert into g by name select 5 as b"),
    content="not a by-name refusal: Cannot insert into a generated column",
  )
  inspect(
    list_run(db, "insert into g (a, b) values (5, 6)"),
    content="ERROR[binder]",
  )
  // A positional INSERT takes only the insertable columns, so two values are correct here.
  inspect(list_run(db, "insert into g values (2, 30)"), content="(no rows)")
  inspect(
    list_run(db, "select a, b, c from g order by a"),
    content="1 | 2 | 10\n2 | 3 | 30",
  )
  inspect(list_run(db, "insert into g values (7)"), content="ERROR[binder]")
  // Reading one generated column from another is the measured subset's named refusal.
  inspect(
    statement_refusal_feature(db, "create table g3 (a INTEGER, b AS (b + 1))"),
    content="generated column that reads another generated column",
  )
  // The corpus' own insert_by_name case: the table is created, and the BY NAME insert that
  // names the generated column is the statement error the file expects.
  inspect(
    list_run(
      db, "create table tbl (price INTEGER, total_price AS ((price)::DATE))",
    ),
    content="(no rows)",
  )
  inspect(
    statement_refusal_feature(
      db, "insert into tbl by name select 1 as total_price",
    ),
    content="not a by-name refusal: Cannot insert into a generated column",
  )
}

///|
/// `CREATE INDEX` is a physical access path: it changes no query's ROWS, only how they are
/// found, and this engine has no access paths to build. The statement is therefore validated
/// (the table must exist) and records nothing, the same rule the in-memory CHECKPOINT follows.
/// A UNIQUE index WOULD change which rows are accepted, so it stays a named refusal.
test "CREATE INDEX is a validated no-op" {
  let db = Database::new()
  inspect(text_of(run(db, "CREATE TABLE indexed (s VARCHAR)")), content="")
  inspect(text_of(run(db, "CREATE INDEX idx ON indexed (s)")), content="")
  inspect(
    text_of(run(db, "CREATE INDEX IF NOT EXISTS idx ON indexed (lower(s))")),
    content="",
  )
  inspect(
    text_of(run(db, "INSERT INTO indexed VALUES ('A'), ('b')")),
    content="",
  )
  // An index does not change the rows a query answers.
  inspect(text_of(run(db, "SELECT s FROM indexed ORDER BY s")), content="A ; b")
}
