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
    // The COLUMNS spellings, the bare modifier spellings and a `*COLUMNS` argument expansion all
    // go through the same `expand_star_items` on both routes.
     "SELECT COLUMNS(* EXCLUDE (col1)) FROM integers", "SELECT COLUMNS(* REPLACE (col1 + 1 AS col1)) FROM integers",
    "SELECT * EXCLUDE col1 FROM integers", "SELECT * REPLACE col1 + 1 AS col1 FROM integers",
    "SELECT COALESCE(*COLUMNS(*)) FROM integers",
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

///|
/// `COLUMNS(<star>)` is the star expression written inside the COLUMNS wrapper: at the root of a
/// select list it expands to exactly the same columns, in the same order, with the same
/// modifiers. Every expectation was recorded from DuckDB 2.0.1.
test "star: COLUMNS(<star>) expands like the star it wraps" {
  let db = star_fixture()
  inspect(
    run(db, "SELECT COLUMNS(*) FROM integers").names.join(","),
    content="col1,col2,k",
  )
  inspect(text_of(run(db, "SELECT COLUMNS(*) FROM integers")), content="1|2|3")
  inspect(
    run(db, "SELECT COLUMNS(* EXCLUDE (col2)) FROM integers").names.join(","),
    content="col1,k",
  )
  // REPLACE reports the replacement's value under the replaced column's name. Measured on
  // 2.0.1: the qualifier inside COLUMNS is a FROM item, exactly as `t1.*` is.
  inspect(
    text_of(
      run(db, "SELECT COLUMNS(t1.* REPLACE (col1 + 40 AS col1)) FROM t1, t2"),
    ),
    content="1|50|20",
  )
  inspect(
    run(db, "SELECT COLUMNS(* RENAME col1 AS first) FROM integers").names.join(
      ",",
    ),
    content="first,col2,k",
  )
  // A comma join reports every source's columns in source order, exactly as `*` does.
  inspect(
    run(db, "SELECT COLUMNS(*) FROM t1, t2").names.join(","),
    content="id,col1,col2,name,category,col2",
  )
  // Every other COLUMNS form is refused by name rather than parsed as something else.
  inspect(
    star_error_category(db, "SELECT COLUMNS('col') FROM integers"),
    content="not_supported",
  )
}

///|
/// DuckDB accepts each star modifier in two spellings: the parenthesised LIST, and one bare
/// entry. Both are implemented; a bare entry takes exactly ONE name, so the comma that follows
/// starts another select item (measured on 2.0.1: `SELECT * EXCLUDE a, b FROM t(a, b, c)`
/// reports the three columns b, c, b).
test "star: bare EXCLUDE, REPLACE and RENAME take one entry" {
  let db = star_fixture()
  inspect(
    run(db, "SELECT * EXCLUDE col1 FROM integers").names.join(","),
    content="col2,k",
  )
  inspect(
    text_of(run(db, "SELECT * REPLACE col1 + 40 AS col1 FROM integers")),
    content="41|2|3",
  )
  inspect(
    run(db, "SELECT * RENAME col1 AS first FROM integers").names.join(","),
    content="first,col2,k",
  )
  // `REPLACE (expr) AS name` is the SAME single entry with a parenthesised expression; the
  // parenthesised LIST spelling `REPLACE (expr AS name)` replaces the same column.
  inspect(
    text_of(run(db, "SELECT * REPLACE (col1 + 40) AS col1 FROM integers")),
    content="41|2|3",
  )
  inspect(
    text_of(run(db, "SELECT * REPLACE (col1 + 40 AS col1) FROM integers")),
    content="41|2|3",
  )
  // The duplicate check is on the (qualifier, name) pair, and DuckDB quotes the written spelling.
  inspect(
    star_error_category(db, "SELECT * EXCLUDE (col1, col1) FROM integers"),
    content="parser",
  )
}

///|
/// A qualified EXCLUDE entry names the column that belongs to ONE FROM item. On a USING join the
/// key column is the one both qualifiers name, so naming BOTH removes it once. Recorded from 2.0.1.
test "star: a qualified EXCLUDE names one source's column" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INTEGER, j INTEGER, k INTEGER)"))
  ignore(run(db, "INSERT INTO integers VALUES (1, 2, 3)"))
  inspect(
    run(db, "SELECT * FROM integers i1 JOIN integers i2 USING (i)").names.join(
      ",",
    ),
    content="i,j,k,j,k",
  )
  // Naming every qualifier of the merged key removes it, leaving the two sources' own columns
  // in source order.
  inspect(
    text_of(
      run(
        db, "SELECT * EXCLUDE (i1.i, i2.i) FROM integers i1 JOIN integers i2 USING (i)",
      ),
    ),
    content="2|3|2|3",
  )
  // A non-merged column is addressed by its own qualifier and only that copy goes.
  inspect(
    text_of(
      run(
        db, "SELECT * EXCLUDE (i1.j) FROM integers i1 JOIN integers i2 USING (i)",
      ),
    ),
    content="1|3|2|3",
  )
  // Removing only ONE side of the merged key leaves the other side visible in DuckDB (five
  // columns, not four). This engine stores the key as ONE merged column, so it cannot leave
  // that side behind: refused by NAME, never answered with the wrong shape.
  inspect(
    star_error_category(
      db, "SELECT * EXCLUDE (i1.i) FROM integers i1 JOIN integers i2 USING (i)",
    ),
    content="not_supported",
  )
  // A qualified REPLACE/RENAME target is the same one-sided shape and is refused too.
  inspect(
    star_error_category(
      db, "SELECT * REPLACE (i1.j + 1 AS i1.j) FROM integers i1 JOIN integers i2 USING (i)",
    ),
    content="not_supported",
  )
  // A qualified name that matches nothing is the binder error DuckDB reports.
  inspect(
    star_error_category(
      db, "SELECT * EXCLUDE (i1.nope) FROM integers i1 JOIN integers i2 USING (i)",
    ),
    content="binder",
  )
}

///|
/// `*COLUMNS(<star>)` inside a call splices the selected columns into that call's argument
/// list. Measured on 2.0.1: `COALESCE(*COLUMNS(lambda c: ...))` over a relation whose a and c
/// are the matching columns answers 3, i.e. COALESCE(a, c).
test "star: *COLUMNS expands a call's argument list" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE t(a INTEGER, b INTEGER, c INTEGER)"))
  ignore(run(db, "INSERT INTO t VALUES (NULL, 2, 3)"))
  inspect(text_of(run(db, "SELECT COALESCE(*COLUMNS(*)) FROM t")), content="2")
  inspect(
    text_of(run(db, "SELECT COALESCE(*COLUMNS(* EXCLUDE (b))) FROM t")),
    content="3",
  )
  // The lambda form selects by column NAME, and the nested call is expanded where it sits.
  inspect(
    text_of(
      run(db, "SELECT COALESCE(*COLUMNS(lambda c: c = 'a' OR c = 'c')) FROM t"),
    ),
    content="3",
  )
  inspect(
    text_of(run(db, "SELECT abs(COALESCE(*COLUMNS(*))) FROM t")),
    content="2",
  )
  // At the root of a select list the marker is DuckDB's own binder error.
  inspect(
    star_error_category(db, "SELECT *COLUMNS(*) FROM t"),
    content="binder",
  )
  // An expansion followed by an operator has no call argument list to fill, and a marker
  // outside a select item's expression cannot be expanded either: both are refused by NAME.
  inspect(
    star_error_category(db, "SELECT COALESCE(*COLUMNS(*) + 1) FROM t"),
    content="not_supported",
  )
  inspect(
    star_error_category(
      db, "SELECT a FROM t WHERE COALESCE(*COLUMNS(*)) IS NULL",
    ),
    content="not_supported",
  )
}

///|
/// `regexp_matches(*, pattern)` / `regexp_full_match(*, pattern)`: the star written as a
/// FUNCTION's first argument. DuckDB measures this as a column-NAME filter that yields the
/// selected columns' values -- the same relation as `* ~ pattern` (partial) and
/// `* SIMILAR TO pattern` (full) -- and those are the only two functions that accept a star
/// there. The corpus's `SELECT column_name FROM (DESCRIBE SELECT regexp_full_match(*, 'b') FROM
/// t)` expects the column named `b`, so the full match and the naming must be exact.
test "star: a regexp function's star argument filters column names" {
  let db = star_fixture()
  // The full match selects col1 and col2; the values are the columns' values, not booleans.
  inspect(
    text_of(run(db, "SELECT regexp_full_match(*, 'col\\d') FROM integers")),
    content="1|2",
  )
  // regexp_matches is the PARTIAL match, so `col` selects the same two names here.
  inspect(
    text_of(run(db, "SELECT regexp_matches(*, 'col') FROM integers")),
    content="1|2",
  )
  // A partial match on `k` selects only the k column.
  inspect(
    text_of(run(db, "SELECT regexp_matches(*, 'k') FROM integers")),
    content="3",
  )
  // The star alias names every selected column, as it does for the other star filters.
  let aliased = run(
    db, "SELECT regexp_full_match(*, 'col\\d') AS x FROM integers",
  )
  inspect(aliased.names.join(","), content="x,x")
  inspect(text_of(aliased), content="1|2")
  // A full match that selects nothing is DuckDB's binder error, exactly like `* LIKE 'zzz%'`.
  inspect(
    star_error_category(db, "SELECT regexp_full_match(*, 'zzz') FROM integers"),
    content="binder",
  )
  // An option this engine's name filter cannot honour is refused by NAME, not dropped.
  inspect(
    star_error_category(
      db, "SELECT regexp_full_match(*, 'col', 'g') FROM integers",
    ),
    content="not_supported",
  )
}
