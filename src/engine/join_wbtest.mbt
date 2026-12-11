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

///|
test "join: hash join handles large equi-joins without materialising the Cartesian product" {
  let db = Database::new()
  // 5000 x 5000 = 25,000,000 pairs, well above cross_join_row_count's bound.
  inspect(
    join_agrees(
      db, "SELECT count(*) FROM range(5000) a(i) JOIN range(5000) b(i) ON a.i = b.i",
    ),
    content="5000",
  )
  inspect(
    join_agrees(
      db, "SELECT count(*) FROM range(5000) a(i) JOIN range(5000) b(i) USING (i)",
    ),
    content="5000",
  )
  inspect(
    join_agrees(
      db, "SELECT count(*) FROM range(5000) a(i) LEFT JOIN range(3000) b(i) ON a.i = b.i",
    ),
    content="5000",
  )
  inspect(
    join_agrees(
      db, "SELECT count(*) FROM range(3000) a(i) RIGHT JOIN range(5000) b(i) ON a.i = b.i",
    ),
    content="5000",
  )
  inspect(
    join_agrees(
      db, "SELECT count(*) FROM range(4000) a(i) FULL OUTER JOIN range(2000, 6000) b(i) ON a.i = b.i",
    ),
    content="6000",
  )
}

///|
test "join: hash join handles reversed keys, multi-column keys, and residual predicates" {
  let db = Database::new()
  ignore(db.execute("CREATE TABLE a(k1 INTEGER, k2 VARCHAR, v INTEGER)"))
  ignore(db.execute("CREATE TABLE b(k1 BIGINT, k2 VARCHAR, w INTEGER)"))
  ignore(
    db.execute(
      "INSERT INTO a VALUES (1,'x',10),(1,'x',20),(2,'y',30),(NULL,'x',40)",
    ),
  )
  ignore(
    db.execute(
      "INSERT INTO b VALUES (1,'x',15),(1,'z',5),(2,'y',25),(NULL,'x',1)",
    ),
  )
  // Reversed operand order, cross-width INTEGER=BIGINT, multi-column key, and residual `a.v < b.w`.
  inspect(
    join_agrees(
      db, "SELECT a.k1, a.k2, a.v, b.w FROM a JOIN b ON b.k1 = a.k1 AND a.k2 = b.k2 AND a.v < b.w ORDER BY ALL",
    ),
    content="1|x|10|15",
  )
  // LEFT JOIN with residual predicate keeps unmatched left rows (including where equi-key matched
  // but the residual predicate rejected the pair).
  inspect(
    join_agrees(
      db, "SELECT a.k1, a.v, b.w FROM a LEFT JOIN b ON b.k1 = a.k1 AND a.k2 = b.k2 AND a.v < b.w ORDER BY a.v",
    ),
    content="1|10|15 ; 1|20|NULL ; 2|30|NULL ; NULL|40|NULL",
  )
}

///|
test "join: hash join canonicalises -0.0 and validates empty-table binder errors" {
  let db = Database::new()
  ignore(db.execute("CREATE TABLE fl(x DOUBLE)"))
  ignore(db.execute("CREATE TABLE fr(x DOUBLE)"))
  ignore(db.execute("INSERT INTO fl VALUES (-0.0), (1.5)"))
  ignore(db.execute("INSERT INTO fr VALUES (0.0), (2.5)"))
  inspect(
    join_agrees(db, "SELECT count(*) FROM fl JOIN fr ON fl.x = fr.x"),
    content="1",
  )
  ignore(db.execute("CREATE TABLE empty_l(id INTEGER)"))
  ignore(db.execute("CREATE TABLE empty_r(id INTEGER)"))
  match
    db.execute(
      "SELECT * FROM empty_l JOIN empty_r ON empty_l.nope = empty_r.id",
    ) {
    Err(Binder(_)) => ()
    _ => fail("expected Binder error on empty join")
  }
}

///|
test "join: planner emits PJoin lowered to PhysicalHashJoin vs PhysicalNestedLoopJoin" {
  let db = Database::new()
  let _ = db.execute("CREATE TABLE a(id INTEGER, v VARCHAR)")
  let _ = db.execute("CREATE TABLE b(id INTEGER, w VARCHAR)")
  let _ = db.execute("CREATE TABLE c(id INTEGER, z INTEGER)")
  let _ = db.execute("INSERT INTO a VALUES (1, 'x'), (2, 'y')")
  let _ = db.execute("INSERT INTO b VALUES (1, 'p'), (3, 'q')")
  let _ = db.execute("INSERT INTO c VALUES (1, 10)")

  let plan_of = fn(sql : String) -> (String, String) raise EngineError {
    match parse_sql(sql) {
      Ok(Select(stmt)) => {
        let logical = plan_select(db, stmt)
        let physical = compile_physical(logical)
        (logical.describe(), physical.describe())
      }
      _ => raise EngineError::Internal(message="expected SELECT")
    }
  }

  // Equi-join ON -> PJoin -> PhysicalHashJoin
  let (l_eq, p_eq) = plan_of("SELECT a.id, b.w FROM a JOIN b ON a.id = b.id")
  assert_true(l_eq.contains("Join(INNER, "))
  assert_true(p_eq.contains("HashJoin(INNER, "))

  // LEFT JOIN USING -> PhysicalHashJoin(LEFT)
  let (_, p_using) = plan_of("SELECT id, v, w FROM a LEFT JOIN b USING (id)")
  assert_true(p_using.contains("HashJoin(LEFT, "))

  // NATURAL JOIN -> PhysicalHashJoin(INNER)
  let (_, p_nat) = plan_of("SELECT * FROM a NATURAL JOIN b")
  assert_true(p_nat.contains("HashJoin(INNER, "))

  // CROSS JOIN -> PhysicalNestedLoopJoin(CROSS)
  let (_, p_cross) = plan_of("SELECT a.id, b.id FROM a CROSS JOIN b")
  assert_true(p_cross.contains("NestedLoopJoin(CROSS, "))

  // Non-equi theta join -> PhysicalNestedLoopJoin(INNER)
  let (_, p_theta) = plan_of("SELECT a.id, b.id FROM a JOIN b ON a.id < b.id")
  assert_true(p_theta.contains("NestedLoopJoin(INNER, "))

  // Chained 3-way join -> nested HashJoin(LEFT, HashJoin(INNER, ...), ...)
  let (_, p_chain) = plan_of(
    "SELECT a.id, b.w, c.z FROM a JOIN b ON a.id = b.id LEFT JOIN c ON a.id = c.id",
  )
  assert_true(p_chain.contains("HashJoin(LEFT, HashJoin(INNER, "))

  // LIMIT 0 over join returns 0 rows with the exact joined schema via execute_physical_empty.
  let lim0 = run(db, "SELECT a.id, b.w FROM a JOIN b ON a.id = b.id LIMIT 0")
  inspect(lim0.names.join(","), content="id,w")
  inspect(text_of(lim0), content="")
}

///|
test "join: optimize_physical pushes side-local filters below joins safely" {
  let db = Database::new()
  let _ = db.execute("CREATE TABLE a(id INTEGER, x INTEGER, s VARCHAR)")
  let _ = db.execute("CREATE TABLE b(id INTEGER, y INTEGER, s VARCHAR)")
  let _ = db.execute("CREATE TABLE c(id INTEGER, z INTEGER)")
  let _ = db.execute(
    "INSERT INTO a VALUES (1, 10, '1'), (2, 20, '2'), (3, 30, 'bad')",
  )
  let _ = db.execute(
    "INSERT INTO b VALUES (1, 100, '10'), (2, 200, 'bad'), (4, 400, '40')",
  )
  let _ = db.execute("INSERT INTO c VALUES (1, 7), (2, 8)")

  let opt_desc = fn(sql : String) -> String raise EngineError {
    match parse_sql(sql) {
      Ok(Select(stmt)) => {
        let phys = compile_physical(plan_select(db, stmt))
        optimize_physical(phys).describe()
      }
      _ => raise EngineError::Internal(message="expected SELECT")
    }
  }

  // INNER JOIN: both left and right predicates push below HashJoin; outer Filter vanishes.
  let d_inner = opt_desc(
    "SELECT a.id, b.y FROM a JOIN b ON a.id = b.id WHERE a.x >= 10 AND b.y = 100",
  )
  assert_true(d_inner.contains("HashJoin(INNER, Filter(Scan("))
  assert_true(d_inner.contains("), Filter(Scan("))
  assert_false(d_inner.contains("Filter(HashJoin("))

  // LEFT JOIN: left predicate pushes below HashJoin; right predicate stays above.
  let d_left = opt_desc(
    "SELECT a.id, b.y FROM a LEFT JOIN b ON a.id = b.id WHERE a.x >= 10 AND b.y IS NULL",
  )
  assert_true(d_left.contains("Filter(HashJoin(LEFT, Filter(Scan("))
  inspect(
    join_agrees(
      db, "SELECT a.id, b.y FROM a LEFT JOIN b ON a.id = b.id WHERE a.x >= 10 AND b.y IS NULL",
    ),
    content="3|NULL",
  )

  // RIGHT JOIN: right predicate pushes below HashJoin; left predicate stays above.
  let d_right = opt_desc(
    "SELECT a.id, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE b.y >= 100 AND a.id IS NULL",
  )
  assert_true(d_right.contains("Filter(HashJoin(RIGHT, Scan("))
  assert_true(d_right.contains(", Filter(Scan("))
  inspect(
    join_agrees(
      db, "SELECT a.id, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE b.y >= 100 AND a.id IS NULL",
    ),
    content="NULL|4",
  )

  // FULL JOIN: neither side is pushed.
  let d_full = opt_desc(
    "SELECT a.id, b.id FROM a FULL JOIN b ON a.id = b.id WHERE a.id = 1 OR b.id = 4",
  )
  assert_true(d_full.contains("Filter(HashJoin(FULL, Scan("))

  // Chained 3-way INNER JOIN: predicates cascade down to all 3 scans.
  let d_chain = opt_desc(
    "SELECT a.id, b.y, c.z FROM a JOIN b ON a.id = b.id JOIN c ON b.id = c.id WHERE a.x = 10 AND b.y = 100 AND c.z = 7",
  )
  assert_true(d_chain.contains("HashJoin(INNER, HashJoin(INNER, Filter(Scan("))
  assert_false(d_chain.contains("Filter(HashJoin("))
  inspect(
    join_agrees(
      db, "SELECT a.id, b.y, c.z FROM a JOIN b ON a.id = b.id JOIN c ON b.id = c.id WHERE a.x = 10 AND b.y = 100 AND c.z = 7",
    ),
    content="1|100|7",
  )

  // Error-safety: a potentially throwing CAST(b.s AS INTEGER) is NOT pushed below the join
  // (b has row id=2 with s='bad', which is eliminated by a.x = 10 before the cast runs).
  let d_cast = opt_desc(
    "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.x = 10 AND CAST(b.s AS INTEGER) = 10",
  )
  assert_true(d_cast.contains("Filter(HashJoin(INNER, Filter(Scan("))
  inspect(
    join_agrees(
      db, "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.x = 10 AND CAST(b.s AS INTEGER) = 10",
    ),
    content="1",
  )
}

///|
test "join: filter pushdown does not push throwing VARCHAR=BOOLEAN comparisons below joins" {
  let db = Database::new()
  ignore(db.execute("CREATE TABLE a(id INTEGER, x INTEGER)"))
  ignore(db.execute("CREATE TABLE b(id INTEGER, s VARCHAR)"))
  ignore(db.execute("INSERT INTO a VALUES (1, 10), (2, 20)"))
  ignore(db.execute("INSERT INTO b VALUES (1, 'true'), (2, 'not_a_bool')"))

  let sql = "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.x = 10 AND b.s = true"
  match parse_sql(sql) {
    Ok(Select(stmt)) => {
      let opt = optimize_physical(compile_physical(plan_select(db, stmt))).describe()
      assert_true(opt.contains("Filter(HashJoin(INNER, Filter(Scan("))
    }
    _ => fail("expected SELECT")
  }
  inspect(join_agrees(db, sql), content="1")
}

///|
test "join: USING and NATURAL JOIN honor SET default_collation = 'nocase'" {
  let db = Database::new()
  ignore(db.execute("SET default_collation = 'nocase'"))
  ignore(db.execute("CREATE TABLE a(k VARCHAR, v INTEGER)"))
  ignore(db.execute("CREATE TABLE b(k VARCHAR, w INTEGER)"))
  ignore(db.execute("INSERT INTO a VALUES ('abc', 1), ('DEF', 2)"))
  ignore(db.execute("INSERT INTO b VALUES ('ABC', 10), ('xyz', 20)"))

  inspect(
    join_agrees(db, "SELECT k, v, w FROM a JOIN b USING (k) ORDER BY v"),
    content="abc|1|10",
  )
  inspect(
    join_agrees(db, "SELECT k, v, w FROM a NATURAL JOIN b ORDER BY v"),
    content="abc|1|10",
  )
}

///|
test "join: planner chooses HashJoin only when a hashable equi-key exists" {
  let db = Database::new()
  ignore(db.execute("CREATE TABLE a(id INTEGER, p DECIMAL(10, 2))"))
  ignore(db.execute("CREATE TABLE b(id INTEGER, p DECIMAL(10, 2))"))
  ignore(db.execute("INSERT INTO a VALUES (1, 1.50), (2, 2.50)"))
  ignore(db.execute("INSERT INTO b VALUES (1, 1.50), (2, 9.99)"))

  let phys_desc = fn(sql : String) -> String raise EngineError {
    match parse_sql(sql) {
      Ok(Select(stmt)) => compile_physical(plan_select(db, stmt)).describe()
      _ => raise EngineError::Internal(message="expected SELECT")
    }
  }

  // DECIMAL-only equi-join cannot use hash bucketing -> NestedLoopJoin.
  let d_dec = phys_desc("SELECT a.id FROM a JOIN b ON a.p = b.p")
  assert_true(d_dec.contains("NestedLoopJoin(INNER, "))
  assert_false(d_dec.contains("HashJoin("))
  inspect(
    join_agrees(db, "SELECT a.id FROM a JOIN b ON a.p = b.p"),
    content="1",
  )

  // DECIMAL-only USING -> NestedLoopJoin.
  let d_dec_using = phys_desc("SELECT a.id FROM a JOIN b USING (p)")
  assert_true(d_dec_using.contains("NestedLoopJoin(INNER, "))
  assert_false(d_dec_using.contains("HashJoin("))
  inspect(join_agrees(db, "SELECT a.id FROM a JOIN b USING (p)"), content="1")

  // Mixed INTEGER + DECIMAL equi-join -> HashJoin on INTEGER with DECIMAL as residual.
  let d_mix = phys_desc(
    "SELECT a.id FROM a JOIN b ON a.id = b.id AND a.p = b.p",
  )
  assert_true(d_mix.contains("HashJoin(INNER, "))
  inspect(
    join_agrees(db, "SELECT a.id FROM a JOIN b ON a.id = b.id AND a.p = b.p"),
    content="1",
  )
}
