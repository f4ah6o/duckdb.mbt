///|
fn vbool_assert_sql(
  db : Database,
  sql : String,
  expected : String,
  verified? : Bool,
) -> Unit raise {
  let saved = filter_route_hook.val
  defer {
    filter_route_hook.val = saved
  }
  for reference in [false, true] {
    let routes = []
    if verified is Some(_) {
      filter_route_hook.val = Some(fn(route) { routes.push(route) })
    }
    let result = if reference {
      db.execute_reference(sql)
    } else {
      db.execute(sql)
    }
    match result {
      Err(e) => fail(sql + ": " + e.message())
      Ok(o) => assert_eq(text_of(o), expected, msg=sql)
    }
    if verified is Some(route) {
      assert_true(routes.length() > 0, msg=sql)
      for observed in routes {
        assert_eq(observed, route, msg=sql)
      }
    }
  }
}

///|
test "vbool SQL observes verified and whole-expression fallback routes" {
  let db = Database::new()
  let source = "SELECT id FROM (VALUES (0,TRUE,'x',NULL),(1,FALSE,'y',TRUE),(2,NULL,'z',FALSE)) t(id,a,pad,b) WHERE "
  for
    (predicate, expected, verified) in [
      ("a OR (b AND NOT a)", "0 ; 1", true),
      ("a OR id = 1", "0 ; 1", false),
      ("id + 1 = 2", "1", false),
      ("a IS NULL", "2", false),
      ("id IN (SELECT 1)", "1", false),
      ("CAST(id AS BOOLEAN)", "1 ; 2", false),
      ("length(pad) > 0", "0 ; 1 ; 2", false),
      ("TRUE OR CAST(pad AS INTEGER) = 0", "0 ; 1 ; 2", false),
    ] {
    vbool_assert_sql(
      db,
      source + predicate + " ORDER BY id",
      expected,
      verified~,
    )
  }
}

///|
test "vbool sliced validity and chunk boundaries keep absolute order" {
  for n in [0, 65, 2047, 2048, 2049] {
    let validity = ValidityBitmap::all_valid(n + 3)
    let payload = FixedArray::make(n + 3, false)
    let expected = []
    for pos = 0; pos < n + 3; pos = pos + 1 {
      payload[pos] = pos % 5 != 0
      let valid = pos != 63 && pos != 64 && pos % 19 != 0
      validity.set(pos, valid)
      if pos >= 3 && valid && payload[pos] {
        expected.push(pos - 3)
      }
    }
    let bool_col = Column::from_data_with_validity(
      Boolean,
      Bool(payload),
      validity,
    ).slice(3, n)
    let rel : Relation = {
      names: ["id", "a"],
      types: [Integer, Boolean],
      columns: [
        Column::from_data(Integer, Int32(FixedArray::make(n, 0))),
        bool_col,
      ],
      row_count: n,
    }
    let a = BoundExpr::BColumn(1, Boolean)
    let predicate = BoundExpr::BBinary(Or, a, a, Boolean)
    let slots = []
    guard vbool_lower(predicate, slots) is Some(_) else {
      fail("did not lower duplicate reference")
    }
    assert_eq(slots, [1])
    assert_eq(filter_rows(rel, predicate), expected)
  }
}

///|
test "vbool literal-only selection uses row count rather than column extent" {
  for n in [0, 4, 2049] {
    let unit = Relation::unit(n)
    let selected = filter_rows(unit, BLiteral(Bool(true), Boolean))
    assert_eq(selected.length(), n)
    for i = 0; i < n; i = i + 1 {
      assert_eq(selected[i], i)
    }
    assert_eq(filter_rows(unit, BLiteral(Null, Boolean)), [])
    assert_eq(filter_rows(unit, BLiteral(Bool(false), Boolean)), [])
  }
}

///|
test "vbool dense slots follow first reference, not physical column order" {
  let col = fn(xs : FixedArray[Bool]) { Column::from_data(Boolean, Bool(xs)) }
  let rel : Relation = {
    names: ["a", "pad", "b"],
    types: [Boolean, Integer, Boolean],
    row_count: 3,
    columns: [
      col([true, false, true]),
      Column::from_data(Integer, Int32([0, 1, 2])),
      col([false, true, true]),
    ],
  }
  let a = BoundExpr::BColumn(0, Boolean)
  let b = BoundExpr::BColumn(2, Boolean)
  let p = BoundExpr::BBinary(
    And,
    b,
    BUnary(Not, BBinary(And, a, b, Boolean), Boolean),
    Boolean,
  )
  let slots = []
  guard vbool_lower(p, slots) is Some(_) else {
    fail("predicate did not lower")
  }
  assert_eq(slots, [2, 0])
  assert_eq(filter_rows(rel, p), [1])
}

///|
test "vbool cancellation at the next 2048-row block returns Interrupted" {
  let token = CancelToken::new()
  let previous = cancel_test_hook.val
  defer {
    cancel_test_hook.val = previous
  }
  let mut checks = 0
  cancel_test_hook.val = Some(fn() {
    checks += 1
    if checks == 2 {
      token.cancel()
    }
  })
  let interrupted = try {
    ignore(
      with_exec_context(
        {
          ..active_exec_context.val,
          cancel_token: Some(token),
          stream_token: None,
        },
        () => filter_rows(Relation::unit(2049), BLiteral(Bool(true), Boolean)),
      ),
    )
    false
  } catch {
    EngineError::Interrupted(_) => true
    _ => false
  }
  assert_true(interrupted)
  assert_eq(checks, 2)
}

///|
test "vbool streaming and count-only plans take the verified route" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE flags(id INTEGER, keep BOOLEAN)"))
  ignore(
    run(db, "INSERT INTO flags VALUES (41, TRUE), (42, NULL), (43, FALSE)"),
  )
  let routes = []
  let previous = filter_route_hook.val
  defer {
    filter_route_hook.val = previous
  }
  filter_route_hook.val = Some(fn(v) { routes.push(v) })
  let stream = match db.open_query("SELECT id FROM flags WHERE keep") {
    Ok(stream) => stream
    Err(e) => fail(e.message())
  }
  let (_, _, chunks) = drain_query_stream(stream)
  assert_eq(canonical_rows_from_chunks(chunks), ["41"])
  assert_true(routes.length() > 0)
  let before = routes.length()
  assert_eq(text_of(run(db, "SELECT count(*) FROM flags WHERE NOT keep")), "1")
  assert_true(routes.length() > before)
  for route in routes {
    assert_true(route)
  }
}

///|
test "vbool bounded LIMIT retries until a later prefix contains a match" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE sparse(id INTEGER, keep BOOLEAN)"))
  ignore(
    run(
      db, "INSERT INTO sparse VALUES (1,FALSE),(2,NULL),(3,FALSE),(4,TRUE),(5,FALSE)",
    ),
  )
  let sql = "SELECT id FROM sparse WHERE keep LIMIT 1"
  let routes = []
  let saved = filter_route_hook.val
  defer {
    filter_route_hook.val = saved
  }
  filter_route_hook.val = Some(fn(route) { routes.push(route) })
  assert_eq(text_of(run(db, sql)), "4")
  assert_true(routes.length() > 1)
  for route in routes {
    assert_true(route)
  }
  vbool_assert_sql(db, sql, "4", verified=true)
}

///|
test "vbool fallback retains no slots from supported siblings" {
  let col = BoundExpr::BColumn(0, Boolean)
  guard prepare_filter(BBinary(Or, col, BIsNull(col, false), Boolean))
    is Fallback(_) else {
    fail("partially lowered predicate")
  }
}

///|
test "vbool corruption raises internal even for zero rows" {
  let col = Column::from_data(Boolean, Bool([]))
  let rel : Relation = {
    names: ["a"],
    types: [Boolean],
    columns: [col],
    row_count: 0,
  }
  let a = BoundExpr::BColumn(0, Boolean)
  for
    (input, predicate) in [
      (rel, BColumn(1, Boolean)),
      (rel, BColumn(-1, Boolean)),
      ({ ..rel, types: [Integer], }, a),
      ({ ..rel, columns: [Column::from_data(Boolean, Int32([]))], }, a),
      ({ ..rel, columns: [{ ..col, offset: 1, }], }, a),
      (
        {
          ..rel,
          columns: [{ ..col, validity: ValidityBitmap::all_valid(2), }],
        },
        a,
      ),
      ({ ..rel, row_count: 1, }, a),
      // Impossible binder output, unlike a well-typed but unsupported node.
      (rel, BUnary(Not, BColumn(0, Integer), Boolean)),
      (rel, BUnary(Not, BLiteral(Bool(true), Boolean), Integer)),
      (
        {
          ..rel,
          columns: [{ ..col, validity: { length: 0, words: [0UL], }, }],
        },
        a,
      ),
    ] {
    let internal = try {
      ignore(filter_rows(input, predicate))
      false
    } catch {
      EngineError::Internal(_) => true
      _ => false
    }
    assert_true(internal)
  }
}
