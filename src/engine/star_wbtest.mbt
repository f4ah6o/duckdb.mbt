///|
/// Star-expression modifiers: `* LIKE`/`ILIKE`/`SIMILAR TO`, `EXCLUDE`, `REPLACE`, `RENAME`,
/// `COLUMNS(lambda ...)` and the alias applied to the expanded columns.
///
/// Every expected value and every refusal below was recorded from DuckDB 2.0.1. The parser keeps
/// the modifiers as data and expansion happens against the source schema, so the tests go
/// through the full statement rather than a parser-only helper.

///|
fn star_error_category(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => "ok"
    Err(error) => error.category().name()
  }
}

///|
fn star_fixture() -> Database raise {
  let db = Database::new()
  ignore(
    run(db, "CREATE TABLE integers(col1 INTEGER, col2 INTEGER, k INTEGER)"),
  )
  ignore(run(db, "INSERT INTO integers VALUES (1, 2, 3)"))
  // Two tables that share a column name: the fixture for every QUALIFIED star, where the answer
  // depends on which FROM item a column came from.
  ignore(run(db, "CREATE TABLE t1(id INTEGER, col1 INTEGER, col2 INTEGER)"))
  ignore(run(db, "INSERT INTO t1 VALUES (1, 10, 20)"))
  ignore(
    run(db, "CREATE TABLE t2(name VARCHAR, category VARCHAR, col2 INTEGER)"),
  )
  ignore(run(db, "INSERT INTO t2 VALUES ('foo', 'bar', 30)"))
  db
}

///|
test "star: LIKE, NOT LIKE, ILIKE and a filtering alias" {
  let db = star_fixture()
  inspect(text_of(run(db, "SELECT * LIKE 'col%' FROM integers")), content="1|2")
  inspect(
    run(db, "SELECT * LIKE 'col%' FROM integers").names.join(","),
    content="col1,col2",
  )
  inspect(
    text_of(run(db, "SELECT * NOT LIKE 'col%' FROM integers")),
    content="3",
  )
  // ILIKE folds ASCII case in the pattern and in the column names.
  inspect(
    text_of(run(db, "SELECT * ILIKE 'COL%' FROM integers")),
    content="1|2",
  )
  // The alias applies to EVERY expanded column, so duplicates are legal in the output.
  inspect(
    run(db, "SELECT * LIKE 'col%' AS val FROM integers").names.join(","),
    content="val,val",
  )
  inspect(
    text_of(
      run(
        db, "SELECT val FROM (SELECT * NOT LIKE '%number%' AS val FROM (SELECT 1 AS number1, 2 AS number2, 3 AS end))",
      ),
    ),
    content="3",
  )
  // ESCAPE: `\_` is a literal underscore, so only `_number2` matches.
  inspect(
    text_of(
      run(
        db, "SELECT * LIKE '\\_%' ESCAPE '\\' AS val FROM (SELECT 1 AS number1, 2 AS _number2)",
      ),
    ),
    content="2",
  )
  inspect(
    text_of(
      run(
        db, "SELECT * NOT LIKE '\\_%' ESCAPE '\\' AS val FROM (SELECT 1 AS number1, 2 AS _number2)",
      ),
    ),
    content="1",
  )
  inspect(
    text_of(
      run(
        db, "SELECT * ILIKE '\\_NUM%' ESCAPE '\\' AS val FROM (SELECT 1 AS number1, 2 AS _number2)",
      ),
    ),
    content="2",
  )
  inspect(
    text_of(
      run(
        db, "SELECT * NOT ILIKE '\\_NUM%' ESCAPE '\\' AS val FROM (SELECT 1 AS number1, 2 AS _number2)",
      ),
    ),
    content="1",
  )
  // A bare star with an alias is legal and names every column the same way.
  inspect(
    run(db, "SELECT * AS val FROM integers").names.join(","),
    content="val,val,val",
  )
}

///|
test "star: EXCLUDE, REPLACE and RENAME compose in DuckDB's grammar order" {
  let db = star_fixture()
  inspect(
    text_of(run(db, "SELECT * EXCLUDE (col1) FROM integers")),
    content="2|3",
  )
  inspect(
    text_of(run(db, "SELECT * EXCLUDE (col1) LIKE 'col%' FROM integers")),
    content="2",
  )
  inspect(
    text_of(run(db, "SELECT * REPLACE (col1 + 42 AS col1) FROM integers")),
    content="43|2|3",
  )
  // The REPLACE list's spelling is the output name, not the source column's.
  inspect(
    run(db, "SELECT * REPLACE (col1 + 42 AS COL1) FROM integers").names.join(
      ",",
    ),
    content="COL1,col2,k",
  )
  inspect(
    text_of(run(db, "SELECT * RENAME (col1 AS other_) FROM integers")),
    content="1|2|3",
  )
  inspect(
    run(db, "SELECT * RENAME (col1 AS other_) FROM integers").names.join(","),
    content="other_,col2,k",
  )
  // A RENAME target that does not exist is IGNORED, which is DuckDB's rule.
  inspect(
    text_of(run(db, "SELECT * RENAME (nope AS x) FROM integers")),
    content="1|2|3",
  )
  inspect(
    text_of(
      run(
        db, "SELECT * EXCLUDE (col1) REPLACE (col2 + 1 AS col2) RENAME (k AS kk) FROM integers",
      ),
    ),
    content="3|3",
  )
  // Match is case-insensitive.
  inspect(
    text_of(run(db, "SELECT * EXCLUDE (COL1) FROM integers")),
    content="2|3",
  )
}

///|
test "star: COLUMNS lambda binds the column NAME, not its value" {
  let db = star_fixture()
  // Oracle: COLUMNS(lambda x: x = 'col1') returns the column NAMED col1; if the lambda saw the
  // column VALUE, `x = 'col1'` could never be true for an INTEGER column.
  inspect(
    text_of(run(db, "SELECT COLUMNS(lambda x: x LIKE 'col%') FROM integers")),
    content="1|2",
  )
  inspect(
    text_of(run(db, "SELECT COLUMNS(lambda x: x = 'col1') FROM integers")),
    content="1",
  )
  inspect(
    text_of(run(db, "SELECT COLUMNS(lambda x: x LIKE '%2') FROM integers")),
    content="2",
  )
}

///|
test "star: refusals are by name and keep mismatch impossible" {
  let db = star_fixture()
  // SIMILAR TO is a full regular-expression match over the column NAME; it selects the two
  // `col` columns, and EXCLUDE removes one of them before the output is built.
  inspect(
    text_of(run(db, "SELECT * SIMILAR TO '.*col.*' FROM integers")),
    content="1|2",
  )
  inspect(
    text_of(
      run(db, "SELECT * EXCLUDE (col1) SIMILAR TO '.*col.*' FROM integers"),
    ),
    content="2",
  )
  // The parser errors DuckDB reports: a non-constant pattern, and REPLACE/RENAME combined with
  // a filtering operation.
  inspect(
    star_error_category(
      db, "SELECT * SIMILAR TO pattern FROM integers, (SELECT '.*col.*') t(pattern)",
    ),
    content="parser",
  )
  inspect(
    star_error_category(
      db, "SELECT * REPLACE (col1 + 42 AS col1) SIMILAR TO '.*col.*' FROM integers",
    ),
    content="parser",
  )
  inspect(
    star_error_category(
      db, "SELECT * RENAME (col1 AS other_) SIMILAR TO '.*col.*' FROM integers",
    ),
    content="parser",
  )
  // Binder errors: an unknown EXCLUDE target, and a filter that selects no column at all.
  inspect(
    star_error_category(db, "SELECT * EXCLUDE (nope) FROM integers"),
    content="binder",
  )
  inspect(
    star_error_category(db, "SELECT * LIKE 'zzz%' FROM integers"),
    content="binder",
  )
  // A qualified star expands against ONE FROM item: with two tables that share `col2`, the
  // filter over t1 must report t1's columns only (oracle: 10, 20).
  inspect(
    text_of(run(db, "SELECT t1.* LIKE 'col%' FROM t1, t2")),
    content="10|20",
  )
  inspect(text_of(run(db, "SELECT t2.* LIKE 'col%' FROM t1, t2")), content="30")
  inspect(
    text_of(run(db, "SELECT t1.* LIKE 'col%', t2.* LIKE 'col%' FROM t1, t2")),
    content="10|20|30",
  )
  // A bare star expands to the SOURCE columns, so two columns with the same name are two
  // distinct references (oracle: 10, 20, 30), and an unqualified reference is still ambiguous.
  inspect(
    text_of(run(db, "SELECT * LIKE 'col%' FROM t1, t2")),
    content="10|20|30",
  )
  inspect(star_error_category(db, "SELECT col2 FROM t1, t2"), content="binder")
  inspect(
    star_error_category(db, "SELECT t1.* EXCLUDE (name) FROM t1, t2"),
    content="binder",
  )
  inspect(
    star_error_category(db, "SELECT nope.* FROM t1, t2"),
    content="binder",
  )
}

///|
test "star: the plan path and the reference path agree" {
  let db = star_fixture()
  let queries : Array[String] = [
    "SELECT * LIKE 'col%' FROM integers", "SELECT * NOT LIKE 'col%' FROM integers",
    "SELECT * ILIKE 'COL%' FROM integers", "SELECT * EXCLUDE (col1) LIKE 'col%' FROM integers",
    "SELECT * EXCLUDE (col1) REPLACE (col2 + 1 AS col2) RENAME (k AS kk) FROM integers",
    "SELECT COLUMNS(lambda x: x LIKE 'col%') FROM integers", "SELECT * REPLACE (col1 + col2 AS col1) FROM integers",
    // Qualified stars go through the same expansion on both routes, and the references they
    // produce are resolved by the FROM item they came from, so a duplicated column name is not
    // ambiguous.
     "SELECT t1.* LIKE 'col%' FROM t1, t2", "SELECT t2.* LIKE 'col%' FROM t1, t2",
    "SELECT t1.* FROM t1, t2", "SELECT * LIKE 'col%' FROM t1, t2", "SELECT t1.* EXCLUDE (col2) FROM t1, t2",
    "SELECT t1.* LIKE 'col%' AS x FROM t1, t2",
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
}

///|
/// A star alias is a name TEMPLATE when the filter is SIMILAR TO: `\N` becomes the N-th
/// capture group of the column NAME, with 0 the whole match. Measured on 2.0.1, including the
/// group a pattern does not have (it renders empty rather than failing).
test "star: SIMILAR TO alias capture groups" {
  let db = Database::new()
  ignore(
    run(
      db, "CREATE TABLE numbers(number1 INTEGER, number2 INTEGER, tail INTEGER)",
    ),
  )
  ignore(run(db, "INSERT INTO numbers VALUES (1, 2, 3)"))
  inspect(
    run(db, "SELECT * SIMILAR TO 'number(\\d+)' AS 'c\\1' FROM numbers").names.join(
      ",",
    ),
    content="c1,c2",
  )
  // The outer query can name the renamed columns, which is what makes the template useful.
  inspect(
    text_of(
      run(
        db, "SELECT c2, c1 FROM (SELECT * SIMILAR TO 'number(\\d+)' AS 'c\\1' FROM numbers)",
      ),
    ),
    content="2|1",
  )
  // Group 0 is the whole match; a group the pattern does not have renders empty.
  inspect(
    run(db, "SELECT * SIMILAR TO 'number(\\d+)' AS 'n\\0' FROM numbers").names.join(
      ",",
    ),
    // Group 0 is the WHOLE match, so the name keeps its digits: measured on 2.0.1,
    // `AS 'n\0'` names number1 `nnumber1`.
    content="nnumber1,nnumber2",
  )
  inspect(
    run(db, "SELECT * SIMILAR TO 'number\\d' AS 'c\\1' FROM numbers").names.join(
      ",",
    ),
    content="c,c",
  )
  // A string alias without a regex names every selected column as written.
  inspect(
    run(db, "SELECT * AS 'x' FROM numbers").names.join(","),
    content="x,x,x",
  )
  // Without a regex the only escape is `\0`, and there it is the whole match: the column
  // name itself. Any other group is the binder error the oracle reports.
  inspect(
    run(db, "SELECT * LIKE 'number%' AS 'c\\0' FROM numbers").names.join(","),
    content="cnumber1,cnumber2",
  )
  inspect(
    star_error_category(db, "SELECT * LIKE 'number%' AS 'c\\1' FROM numbers"),
    content="binder",
  )
  // A BARE star's alias is literal, even with a `\0` in it (measured on 2.0.1).
  inspect(
    run(db, "SELECT * AS 'c\\0' FROM numbers").names.join(","),
    content="c\\0,c\\0,c\\0",
  )
}
