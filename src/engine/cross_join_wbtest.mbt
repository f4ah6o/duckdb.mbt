///|
/// SQL's comma-separated FROM is a CROSS JOIN: every combination of one row from each item, in
/// FROM order. These expectations are oracle-checked against DuckDB 2.0.1 (@duckdb/node-api
/// 2.0.1-r.1), including the row ORDER: the RIGHT-hand items vary fastest.
test "comma from: cross join in from-major order" {
  let db = Database::new()
  let output = run(
    db, "select * from (values (1),(2)) a(x), (values ('a'),('b')) b(y)",
  )
  inspect(output.names.join(","), content="x,y")
  inspect(text_of(output), content="1|a ; 1|b ; 2|a ; 2|b")
  // Three items: the third varies fastest, then the second.
  let three = run(
    db, "select * from (values (1)) a(x), (values (1),(2)) b(y), (values ('p'),('q')) c(z)",
  )
  inspect(three.names.join(","), content="x,y,z")
  inspect(text_of(three), content="1|1|p ; 1|1|q ; 1|2|p ; 1|2|q")
  // ORDER BY applies to the joined output, by position and by name.
  inspect(
    text_of(
      run(
        db, "select * from (values (1),(2)) a(x), (values (10),(20)) b(y) order by y desc, x",
      ),
    ),
    content="1|20 ; 2|20 ; 1|10 ; 2|10",
  )
}

///|
/// A duplicated column name is kept twice by `SELECT *`, and a bare reference to it is
/// AMBIGUOUS: DuckDB answers "Binder Error: Ambiguous reference to column name" instead of
/// choosing a side, and so does this engine on both execution routes.
test "comma from: duplicate names are ambiguous, not leftmost" {
  let db = Database::new()
  let output = run(db, "select * from (values (1),(2)) t(x), (values (3)) u(x)")
  inspect(output.names.join(","), content="x,x")
  inspect(text_of(output), content="1|3 ; 2|3")
  for
    sql in [
      "select x from (values (1),(2)) t(x), (values (3),(4)) u(x)", "select * from (values (1)) a(x), (values (2)) b(x) where x = 1",
    ] {
    for route in [1, 2] {
      let result = if route == 1 {
        db.execute(sql)
      } else {
        db.execute_reference(sql)
      }
      match result {
        Ok(_) => fail("expected an ambiguous-reference error for: " + sql)
        Err(error) => {
          inspect(error.category() is Binder, content="true")
          inspect(
            error.message().contains("Ambiguous reference to column name"),
            content="true",
          )
        }
      }
    }
  }
  // ORDER BY binds through the generic sort-key resolution, which does not carry the ambiguity
  // wording, so only the rejection is asserted here. It IS a rejection on both routes even when
  // the join holds a single row: the sort keys are bound before the "nothing to sort" shortcut.
  for
    sql in [
      "select * from (values (1)) a(x), (values (2)) b(x) order by x", "select * from (values (1),(2)) a(x), (values (3),(4)) b(x) order by x",
    ] {
    for route in [1, 2] {
      let result = if route == 1 {
        db.execute(sql)
      } else {
        db.execute_reference(sql)
      }
      match result {
        Ok(_) => fail("expected an ambiguous-reference error for: " + sql)
        Err(error) => inspect(error.category() is Binder, content="true")
      }
    }
  }
  // A qualified reference to a name that is unique in scope still binds; the qualifier is not
  // a second name to check when only one column has that name.
  inspect(
    text_of(run(db, "select t.x from (values (1)) t(x), (values (2)) u(y)")),
    content="1",
  )
}

///|
/// The joined schema is the concatenation of the items' schemas, so a zero-row item makes the
/// whole join empty while the columns still bind.
test "comma from: an empty item empties the join but keeps the schema" {
  let db = Database::new()
  ignore(run(db, "create table cj_empty(y int)"))
  let output = run(
    db, "select * from (values (1),(2)) a(x), cj_empty b order by x",
  )
  inspect(output.names.join(","), content="x,y")
  inspect(text_of(output), content="")
}

///|
/// A stored table and a generated range are ordinary FROM items: only `a`-then-`,` made their
/// comma spelling a parse error before.
test "comma from: tables, values and range() join like any other source" {
  let db = Database::new()
  ignore(run(db, "create table cj_t(i int)"))
  ignore(run(db, "insert into cj_t values (1), (2)"))
  inspect(
    text_of(
      run(db, "select * from cj_t, (values ('p'),('q')) v(s) where i = 2"),
    ),
    content="2|p ; 2|q",
  )
  let ranged = run(db, "select * from range(2) a, range(2) b")
  inspect(ranged.names.join(","), content="a,b")
  inspect(text_of(ranged), content="0|0 ; 0|1 ; 1|0 ; 1|1")
}

///|
/// A product above the materialisation bound is refused by name, before either item is read:
/// this engine has no streaming nested loop, so the product is what it would allocate.
test "comma from: a product above the bound is refused by name" {
  let db = Database::new()
  for route in [1, 2] {
    let sql = "select * from range(2000) a, range(2000) b"
    let result = if route == 1 {
      db.execute(sql)
    } else {
      db.execute_reference(sql)
    }
    match result {
      Ok(_) => fail("expected the cross-join bound to refuse: " + sql)
      Err(error) => {
        inspect(error.category() is NotSupported, content="true")
        inspect(
          error.message().contains("cross join row count"),
          content="true",
        )
      }
    }
  }
}

///|
/// The plan path and the AST-walking reference path must answer the same query the same way:
/// they build the join from the same `CrossRef` node but through different executors.
test "comma from: both execution routes agree" {
  let db = Database::new()
  ignore(run(db, "create table cj_a(i int)"))
  ignore(run(db, "insert into cj_a values (1), (2), (3)"))
  ignore(run(db, "create table cj_b(s varchar)"))
  ignore(run(db, "insert into cj_b values ('x'), ('y')"))
  let queries : Array[String] = [
    "select * from cj_a, cj_b order by i, s", "select i, s from cj_a, cj_b where i > 1 order by i desc, s",
    "select * from cj_a a, cj_b b, (values (true),(false)) c(f) order by a.i, b.s, c.f",
    "select count(*) from cj_a, cj_b", "select * from cj_a, cj_b limit 3",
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
