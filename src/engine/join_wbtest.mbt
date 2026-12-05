///|
/// JOIN tests.
///
/// Every expectation here was measured through @duckdb/node-api 2.0.1 rather than derived from
/// the SQL standard, so a row that looks surprising (a FULL OUTER join answering six rows from
/// four plus four; both key columns NULL on an unmatched pair) is pinned because the oracle
/// answers it that way.

///|
/// Two small tables with a shared key column, a NULL key, and a name column on each side:
/// `l` is (1,a) (2,b) (3,c) (NULL,n) and `r` is (2,B) (3,C) (4,D) (NULL,M).
fn join_fixture() -> Database {
  let db = Database::new()
  ignore(db.execute("CREATE TABLE l(i INTEGER, v VARCHAR)"))
  ignore(db.execute("CREATE TABLE r(i INTEGER, w VARCHAR)"))
  ignore(db.execute("INSERT INTO l VALUES (1,'a'),(2,'b'),(3,'c'),(NULL,'n')"))
  ignore(db.execute("INSERT INTO r VALUES (2,'B'),(3,'C'),(4,'D'),(NULL,'M')"))
  db
}

///|
/// Run on both routes and fail unless they agree, then return the rows.
///
/// The two routes share `join_relations`, so this is the witness that neither of them wraps it
/// in a different schema (a merged USING column's origins, a NULL-padded column's type) or a
/// different row order.
///
/// The ORDER BY keys in a test that uses this must be unqualified: this route's ORDER BY scope
/// carries no FROM qualifiers (a limitation that predates joins, since `FROM a, b ORDER BY a.x`
/// already hit it), while the plan path resolves them.
fn join_agrees(db : Database, sql : String) -> String raise {
  let planned = match db.execute(sql) {
    Ok(value) => text_of(value)
    Err(error) => "error: " + error.message()
  }
  let reference = match db.execute_reference(sql) {
    Ok(value) => text_of(value)
    Err(error) => "error: " + error.message()
  }
  if planned != reference {
    fail(sql + ": plan " + planned + " vs reference " + reference)
  }
  planned
}

///|
test "join: INNER matches equal keys only, and NULL is never equal" {
  let db = join_fixture()
  inspect(
    join_agrees(
      db, "SELECT l.i, l.v, r.i, r.w FROM l JOIN r ON l.i = r.i ORDER BY ALL",
    ),
    content="2|b|2|B ; 3|c|3|C",
  )
  // The NULL keys on both sides are not a match, which is SQL's \`=\` rule and the reason the
  // count is two rather than three.
  inspect(
    join_agrees(db, "SELECT count(*) FROM l JOIN r ON l.i = r.i"),
    content="2",
  )
  // `INNER` is the same operator; the word is optional.
  inspect(
    join_agrees(db, "SELECT count(*) FROM l INNER JOIN r ON l.i = r.i"),
    content="2",
  )
}

///|
test "join: LEFT keeps every left row and pads the right side with NULL" {
  let db = join_fixture()
  inspect(
    join_agrees(
      db, "SELECT l.i, r.i, l.v, r.w FROM l LEFT JOIN r ON l.i = r.i ORDER BY ALL",
    ),
    content="1|NULL|a|NULL ; 2|2|b|B ; 3|3|c|C ; NULL|NULL|n|NULL",
  )
}

///|
test "join: RIGHT and FULL OUTER pad the other side" {
  let db = join_fixture()
  inspect(
    join_agrees(
      db, "SELECT l.i, r.i FROM r RIGHT JOIN l ON l.i = r.i ORDER BY ALL",
    ),
    content="1|NULL ; 2|2 ; 3|3 ; NULL|NULL",
  )
  // FULL OUTER is the union of both paddings: six rows here -- 1, 2, 3, 4, and the two NULL-key
  // rows separately, because the two NULLs never match each other.
  inspect(
    join_agrees(
      db, "SELECT l.i, r.i FROM l FULL OUTER JOIN r ON l.i = r.i ORDER BY ALL",
    ),
    content="1|NULL ; 2|2 ; 3|3 ; NULL|4 ; NULL|NULL ; NULL|NULL",
  )
}

///|
test "join: CROSS JOIN is the product, with no condition" {
  let db = join_fixture()
  inspect(join_agrees(db, "SELECT count(*) FROM l CROSS JOIN r"), content="16")
  // A comma list is the same operator, so the two must agree.
  inspect(join_agrees(db, "SELECT count(*) FROM l, r"), content="16")
}

///|
test "join: USING merges the key column, which both qualifiers still name" {
  let db = Database::new()
  // Oracle (2.0.1): `SELECT *` is x then y then z; a.* is (x,y); b.* is (x,z); a.x and b.x are
  // both the merged value; an UNQUALIFIED x is unambiguous because there is one x column.
  inspect(
    join_agrees(
      db, "SELECT * FROM (VALUES (1,2)) a(x,y) JOIN (VALUES (1,3)) b(x,z) USING (x)",
    ),
    content="1|2|3",
  )
  inspect(
    join_agrees(
      db, "SELECT a.x, b.x FROM (VALUES (1,2)) a(x,y) JOIN (VALUES (1,3)) b(x,z) USING (x)",
    ),
    content="1|1",
  )
  inspect(
    join_agrees(
      db, "SELECT a.* FROM (VALUES (1,2)) a(x,y) JOIN (VALUES (1,3)) b(x,z) USING (x)",
    ),
    content="1|2",
  )
  inspect(
    join_agrees(
      db, "SELECT b.* FROM (VALUES (1,2)) a(x,y) JOIN (VALUES (1,3)) b(x,z) USING (x)",
    ),
    content="1|3",
  )
  inspect(
    join_agrees(
      db, "SELECT x FROM (VALUES (1,2)) a(x,y) JOIN (VALUES (1,3)) b(x,z) USING (x)",
    ),
    content="1",
  )
}

///|
test "join: NATURAL is USING over the shared column names" {
  let db = Database::new()
  inspect(
    join_agrees(
      db, "SELECT * FROM (VALUES (1,2)) a(x,y) NATURAL JOIN (VALUES (1,3)) b(x,z)",
    ),
    content="1|2|3",
  )
}

///|
test "join: POSITIONAL pairs rows by position and pads the shorter side" {
  let db = Database::new()
  inspect(
    join_agrees(
      db, "SELECT * FROM (VALUES (1),(2)) d(x) POSITIONAL JOIN (VALUES (10),(20),(30)) e(y) ORDER BY 1",
    ),
    content="1|10 ; 2|20 ; NULL|30",
  )
  inspect(
    join_agrees(
      db, "SELECT * FROM (VALUES (1),(2),(3)) d(x) POSITIONAL JOIN (VALUES (10)) e(y) ORDER BY 1",
    ),
    content="1|10 ; 2|NULL ; 3|NULL",
  )
}

///|
test "join: ambiguous names and missing keys are rejected, as the oracle rejects them" {
  let db = Database::new()
  match
    db.execute(
      "SELECT * FROM (VALUES (1)) a(x) JOIN (VALUES (1)) b(x) ON x = x",
    ) {
    Ok(_) => fail("an ambiguous unqualified join column must be rejected")
    Err(error) =>
      inspect(
        error.message(),
        content="Ambiguous reference to column name \"x\"",
      )
  }
  match
    db.execute(
      "SELECT * FROM (VALUES (1)) a(x) JOIN (VALUES (1)) b(x) USING (nope)",
    ) {
    Ok(_) => fail("a missing USING column must be rejected")
    Err(error) =>
      inspect(
        error.message(),
        content="Column \"nope\" does not exist on left side of join!",
      )
  }
}

///|
test "join: a third join continues the chain left to right" {
  let db = Database::new()
  inspect(
    join_agrees(
      db, "SELECT a.x, b.x, c.x FROM (VALUES (1),(2)) a(x) JOIN (VALUES (1)) b(x) ON a.x = b.x JOIN (VALUES (2)) c(x) ON a.x <> c.x",
    ),
    content="1|1|2",
  )
}

///|
test "join: JOIN binds tighter than the comma" {
  let db = Database::new()
  // `a, b JOIN c` is `a` cross `(b JOIN c)`: two rows, because b JOIN c is one row.
  inspect(
    join_agrees(
      db, "SELECT count(*) FROM (VALUES (1),(2)) a(x), (VALUES (1)) b(y) JOIN (VALUES (1)) c(z) ON b.y = c.z",
    ),
    content="2",
  )
}

///|
test "join: a qualified ORDER BY key names its own source, an unqualified one is ambiguous" {
  let db = Database::new()
  // Oracle: the two projections are (l.i, r.i) = (2,1) and (3,2), and both the qualified keys
  // and the positional key sort them the same way.
  let fixture = "SELECT l.i, r.i FROM (VALUES (2),(3)) l(i) JOIN (VALUES (1),(2)) r(i) ON l.i = r.i + 1"
  for suffix in [" ORDER BY l.i", " ORDER BY r.i", " ORDER BY 1"] {
    inspect(text_of(run(db, fixture + suffix)), content="2|1 ; 3|2")
  }
  // An unqualified `i` names two output columns. DuckDB rejects it as ambiguous; this engine's
  // ORDER BY binder reports the same rejection under its own message, so the CATEGORY is what is
  // pinned -- what must not happen is the query answering rows by silently picking one column.
  match db.execute(fixture + " ORDER BY i") {
    Ok(_) => fail("an ambiguous ORDER BY column must be rejected")
    Err(error) => inspect(error.category().name(), content="binder")
  }
}

///|
/// `USING` after a JOIN over two NAMED TABLES, not derived tables.
///
/// The alias parser used to take `USING` as the right table's alias (`FROM a JOIN b USING (h)`
/// parsed as `b AS using` plus trailing input), which is why test_hugeint_ops.test's
/// `SELECT * FROM hugeints JOIN hugeints2 USING (h)` refused. USING is a reserved keyword now,
/// so the clause is parsed as a clause.
test "join: USING over two named tables" {
  let db = Database::new()
  let _ = db.execute("CREATE TABLE a(h INTEGER)")
  let _ = db.execute("CREATE TABLE b(h INTEGER)")
  let _ = db.execute("INSERT INTO a VALUES (1)")
  let _ = db.execute("INSERT INTO b VALUES (1)")
  inspect(join_agrees(db, "SELECT * FROM a JOIN b USING (h)"), content="1")
  inspect(join_agrees(db, "SELECT h FROM a JOIN b USING (h)"), content="1")
  inspect(join_agrees(db, "SELECT a.h FROM a JOIN b USING (h)"), content="1")
}
