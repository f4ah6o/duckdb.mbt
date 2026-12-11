///|
test "varith binder and pre-adapter SQL contract" {
  let schema : Schema = {
    names: ["i"],
    types: [Integer],
    origins: None,
    collations: None,
  }
  for rhs in ["1", "-1", "2147483648", "i"] {
    guard parse_sql("select i + " + rhs) is Ok(Select(s)) else { fail("parse") }
    guard s.items[0] is Item(expr~, ..) else { fail("item") }
    let bound = bind_expr(schema, expr)
    match rhs {
      "1" =>
        assert_true(
          bound
          is BBinary(
            Add,
            BColumn(0, Integer),
            BLiteral(Int(1L), Integer),
            Integer,
          ),
        )
      "-1" =>
        assert_true(
          bound
          is BBinary(
            Add,
            BColumn(0, Integer),
            BUnary(Negate, _, Integer),
            Integer,
          ),
        )
      "2147483648" =>
        assert_true(
          bound
          is BBinary(
            Add,
            BCast(_, BigInt),
            BLiteral(Int(2147483648L), BigInt),
            BigInt,
          ),
        )
      _ =>
        assert_true(
          bound
          is BBinary(Add, BColumn(0, Integer), BColumn(0, Integer), Integer),
        )
    }
  }
  let db = Database::new()
  ignore(run(db, "create table nums(i INTEGER)"))
  ignore(run(db, "insert into nums values (3),(NULL),(2147483647)"))
  let routes = []
  let previous = filter_route_hook.val
  defer {
    filter_route_hook.val = previous
  }
  filter_route_hook.val = Some(fn(r) { routes.push(r) })
  for sql in ["select i+1 from nums", "select i from nums where i+1>2"] {
    for r in [db.execute(sql), db.execute_reference(sql)] {
      guard r is Err(EngineError::InvalidInput(message~)) else { fail(sql) }
      assert_eq(message, "out of range: integer arithmetic on INTEGER")
    }
  }
  // The same probe recorded [false, false] (two old fallbacks) before integration.
  assert_eq(routes, [])
  assert_eq(text_of(run(db, "select i-1 from nums")), "2 ; NULL ; 2147483646")
}

///|
test "varith sliced batches skip overflow payloads on either NULL side" {
  let a = BoundExpr::BColumn(0, Integer)
  let b = BoundExpr::BColumn(1, Integer)
  let sum = BoundExpr::BBinary(Add, a, b, Integer)
  let predicate = BBinary(Lt, BLiteral(Int(2L), Integer), sum, Boolean)
  let prepared = prepare_filter(predicate, arithmetic=true)
  for n in [0, 63, 64, 65, 2047, 2048, 2049, 4097] {
    let left = FixedArray::make(n + 7, 2147483647)
    let right = FixedArray::make(n + 3, 1)
    let lv = ValidityBitmap::all_valid(n + 7)
    let rv = ValidityBitmap::all_valid(n + 3)
    let rows = []
    for i = 0; i < n; i = i + 1 {
      match i % 3 {
        0 => lv.set(i + 7, false)
        1 => rv.set(i + 3, false)
        _ => {
          left[i + 7] = i
          rows.push(i)
        }
      }
    }
    let rel : Relation = {
      names: ["a", "b"],
      types: [Integer, Integer],
      row_count: n,
      columns: [
        Column::from_data_with_validity(Integer, Int32(left), lv).slice(7, n),
        Column::from_data_with_validity(Integer, Int32(right), rv).slice(3, n),
      ],
    }
    let out = varith_project(rel, sum)
    for i = 0; i < n; i = i + 1 {
      assert_eq(
        out.value_at(i).to_canonical_string(),
        if i % 3 == 2 {
          (i + 1).to_string()
        } else {
          "NULL"
        },
      )
    }
    assert_eq(prepared.select(rel), rows)
  }
}

///|
test "varith cancellation interrupts a later block" {
  for filter in [true, false] {
    let token = CancelToken::new()
    let previous = cancel_test_hook.val
    defer {
      cancel_test_hook.val = previous
    }
    let mut checks = 0
    cancel_test_hook.val = Some(fn() {
      checks += 1
      if checks == 3 {
        token.cancel()
      }
    })
    let interrupted = try {
      with_exec_context(
        {
          ..active_exec_context.val,
          cancel_token: Some(token),
          stream_token: None,
        },
        () => {
          let expr = BoundExpr::BBinary(
            Add,
            BLiteral(Int(1L), Integer),
            BLiteral(Int(0L), Integer),
            Integer,
          )
          let rel = Relation::unit(4097)
          if filter {
            ignore(
              filter_rows(
                rel,
                BBinary(Eq, expr, BLiteral(Int(1L), Integer), Boolean),
              ),
            )
          } else {
            ignore(varith_project(rel, expr))
          }
        },
      )
      false
    } catch {
      EngineError::Interrupted(_) => true
      _ => false
    }
    assert_true(interrupted)
    assert_eq(checks, 3)
  }
}

///|
test "varith lower is root-only and rejects non-exact Integer shapes" {
  let c = BoundExpr::BColumn(0, Integer)
  let lit = BoundExpr::BLiteral(Int(1L), Integer)
  let sum = BoundExpr::BBinary(Add, c, lit, Integer)
  let cmp = BoundExpr::BBinary(Eq, sum, lit, Boolean)
  for
    expr in [
      BBinary(Add, sum, c, Integer),
      BBinary(Add, c, BLiteral(Int(2147483648L), Integer), Integer),
      BBinary(Add, c, BLiteral(Null, Integer), Integer),
      BBinary(Modulo, c, lit, Integer),
      BBinary(Add, c, lit, BigInt),
      BBinary(Add, c, BCast(lit, Integer), Integer),
    ] {
    assert_true(varith_lower(expr) is None)
  }
  for
    expr in [
      BUnary(Not, cmp, Boolean),
      BBinary(Or, cmp, cmp, Boolean),
      BBinary(And, cmp, cmp, Boolean),
      BBinary(Eq, sum, c, Boolean),
      BBinary(Eq, sum, sum, Boolean),
    ] {
    assert_true(prepare_filter(expr, arithmetic=true) is Fallback(_))
  }
}

///|
test "varith bounded, lazy and count-only callers retain their evaluators" {
  let db = Database::new()
  ignore(run(db, "create table av(i integer)"))
  ignore(run(db, "insert into av values(1),(2147483647)"))
  let hits = []
  let saved = arith_route_hook.val
  defer {
    arith_route_hook.val = saved
  }
  arith_route_hook.val = Some(fn(filter, hit) { if hit { hits.push(filter) } })
  assert_eq(text_of(run(db, "select i+1 from av where i+1>0 limit 1")), "2")
  // The optimizer may put the projection *above* LIMIT; only the single kept row is then demanded.
  assert_false(hits.contains(true))
  hits.clear()
  guard db.open_query("select i-1 from av where i-1>=0") is Ok(stream) else {
    fail("open")
  }
  let (_, _, chunks) = drain_query_stream(stream)
  assert_eq(canonical_rows_from_chunks(chunks), ["0", "2147483646"])
  assert_eq(text_of(run(db, "select count(*) from av where i-1>=0")), "2")
  assert_eq(hits, [])
}

///|
test "varith inclusive Int32 endpoints are values" {
  let zero = BoundExpr::BLiteral(Int(0L), Integer)
  for v in [-2147483648L, 2147483647L] {
    let expr = BoundExpr::BBinary(Add, BLiteral(Int(v), Integer), zero, Integer)
    assert_true(varith_lower(expr) is Some(_))
    assert_eq(
      varith_project(Relation::unit(1), expr).value_at(0).to_canonical_string(),
      v.to_string(),
    )
  }
}

///|
test "varith table stream delays repeated-column overflow until later batch" {
  let db = Database::new()
  ignore(run(db, "create table late(a integer)"))
  ignore(run(db, "insert into late select i::integer from range(2049) t(i)"))
  ignore(run(db, "insert into late values(2147483647)"))
  for filter in [true, false] {
    let sql = if filter {
      "select a from late where a+a>=0"
    } else {
      "select a+a from late"
    }
    let hits = []
    let saved = arith_route_hook.val
    defer {
      arith_route_hook.val = saved
    }
    arith_route_hook.val = Some(fn(f, h) { if h { hits.push(f) } })
    guard db.stream(sql) is Ok(stream) else { fail("open") }
    let mut emitted = 0
    let overflow = try {
      while stream.next_chunk() is Some(chunk) {
        emitted += chunk.row_count
      }
      false
    } catch {
      EngineError::InvalidInput(message~) =>
        message == "out of range: integer arithmetic on INTEGER"
      _ => false
    }
    assert_true(overflow)
    assert_eq(emitted, 2048)
    assert_true(hits.length() >= 2)
    for hit in hits {
      assert_eq(hit, filter)
    }
  }
}
