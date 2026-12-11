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
      ("a OR id = 1", "0 ; 1", true),
      // A single arithmetic comparison now has its own checked route. Nesting
      // two additions still requires whole-expression fallback.
      ("(id + 1) + 1 = 3", "1", false),
      ("a IS NULL", "2", false),
      // Singleton IN can become equality upstream; keep the resulting
      // comparison outside the INTEGER-only subset for this fallback case.
      ("pad IN (SELECT 'y')", "1", false),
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
    guard vbool_lower(predicate, slots, []) is Some(_) else {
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
  guard vbool_lower(p, slots, []) is Some(_) else {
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
  let stream = match
    db.open_query("SELECT id FROM flags WHERE keep AND id >= 41") {
    Ok(stream) => stream
    Err(e) => fail(e.message())
  }
  let (_, _, chunks) = drain_query_stream(stream)
  assert_eq(canonical_rows_from_chunks(chunks), ["41"])
  assert_true(routes.length() > 0)
  let before = routes.length()
  assert_eq(
    text_of(run(db, "SELECT count(*) FROM flags WHERE NOT keep AND 42 < id")),
    "1",
  )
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
  let sql = "SELECT id FROM sparse WHERE keep AND id = 4 LIMIT 1"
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

///|
test "vbool binder shapes for negative SQL constants" {
  let schema : Schema = {
    names: ["score"],
    types: [Integer],
    origins: None,
    collations: None,
  }
  for rhs in ["-1", "-2147483648"] {
    guard parse_sql("SELECT score = " + rhs) is Ok(Select(stmt)) else {
      fail("parse")
    }
    guard stmt.items[0] is Item(expr~, ..) else { fail("item") }
    guard bind_expr(schema, expr) is BBinary(Eq, l, r, Boolean) else {
      fail("comparison")
    }
    if rhs == "-1" {
      assert_true(l is BColumn(0, Integer))
      assert_true(r is BUnary(Negate, BLiteral(Int(1L), Integer), Integer))
    } else {
      assert_true(l is BCast(BColumn(0, Integer), BigInt))
      assert_true(
        r is BUnary(Negate, BLiteral(Int(2147483648L), BigInt), BigInt),
      )
    }
    guard prepare_filter(BBinary(Eq, l, r, Boolean)) is Fallback(_) else {
      fail("negative SQL must not be folded")
    }
  }
}

///|
test "vbool INTEGER slices, NULLs and int32 endpoints across selection blocks" {
  for n in [0, 64, 2047, 2048, 2049] {
    let values = FixedArray::make(n + 5, 0)
    let validity = ValidityBitmap::all_valid(n + 5)
    let expected = []
    for pos = 0; pos < n + 5; pos = pos + 1 {
      let valid = pos % 17 != 0 && pos != 63 && pos != 64
      validity.set(pos, valid)
      values[pos] = if pos % 3 == 0 {
        -2147483648
      } else if pos % 3 == 1 {
        2147483647
      } else {
        0
      }
      if pos >= 5 && valid && values[pos] != 0 {
        expected.push(pos - 5)
      }
    }
    let rel : Relation = {
      names: ["score", "keep"],
      types: [Integer, Boolean],
      row_count: n,
      columns: [
        Column::from_data_with_validity(Integer, Int32(values), validity).slice(
          5, n,
        ),
        Column::from_data(Boolean, Bool(FixedArray::make(n, true))),
      ],
    }
    let score = BoundExpr::BColumn(0, Integer)
    let lo = BoundExpr::BBinary(
      LtEq,
      score,
      BLiteral(Int(-2147483648L), Integer),
      Boolean,
    )
    let hi = BoundExpr::BBinary(
      LtEq,
      BLiteral(Int(2147483647L), Integer),
      score,
      Boolean,
    )
    let p = BoundExpr::BBinary(
      And,
      BColumn(1, Boolean),
      BBinary(Or, lo, hi, Boolean),
      Boolean,
    )
    let bools = []
    let ints = []
    guard vbool_lower(p, bools, ints) is Some(_) else {
      fail("expected complete lowering")
    }
    assert_eq(bools, [1])
    assert_eq(ints, [0])
    assert_eq(filter_rows(rel, p), expected)
  }
}

///|
test "vbool INTEGER dense slots preserve independent physical columns" {
  let rel : Relation = {
    names: ["x", "pad", "y"],
    types: [Integer, Boolean, Integer],
    row_count: 4,
    columns: [
      Column::from_data(Integer, Int32([9, 0, 0, 9])),
      Column::from_data(Boolean, Bool([true, false, true, false])),
      Column::from_data(Integer, Int32([0, 1, 0, 1])),
    ],
  }
  let y = BoundExpr::BBinary(
    Gt,
    BColumn(2, Integer),
    BLiteral(Int(0L), Integer),
    Boolean,
  )
  let x = BoundExpr::BBinary(
    Lt,
    BLiteral(Int(1L), Integer),
    BColumn(0, Integer),
    Boolean,
  )
  let p = BoundExpr::BBinary(And, y, x, Boolean)
  let ints = []
  guard vbool_lower(p, [], ints) is Some(_) else {
    fail("expected INTEGER comparisons")
  }
  assert_eq(ints, [2, 0])
  assert_eq(filter_rows(rel, p), [3])
}

///|
test "vbool INTEGER comparisons reject corrupt payloads and leave unsupported shapes untouched" {
  let score = BoundExpr::BColumn(0, Integer)
  let p = BoundExpr::BBinary(Eq, score, BLiteral(Int(1L), Integer), Boolean)
  let col = Column::from_data(Integer, Int32([]))
  for
    c in [
      Column::from_data(Integer, Bool([])),
      { ..col, offset: 1, },
      { ..col, validity: ValidityBitmap::all_valid(1), },
    ] {
    let rel : Relation = {
      names: ["i"],
      types: [Integer],
      columns: [c],
      row_count: 0,
    }
    let internal = try {
      ignore(filter_rows(rel, p))
      false
    } catch {
      EngineError::Internal(_) => true
      _ => false
    }
    assert_true(internal)
  }
  for
    rhs in [
      score,
      BLiteral(Null, Integer),
      BLiteral(Int(2147483648L), Integer),
      BLiteral(Int(-2147483649L), Integer),
      BLiteral(Int(1L), BigInt),
    ] {
    guard prepare_filter(
        BBinary(And, p, BBinary(Eq, score, rhs, Boolean), Boolean),
      )
      is Fallback(_) else {
      fail("partial lowering")
    }
  }
}
