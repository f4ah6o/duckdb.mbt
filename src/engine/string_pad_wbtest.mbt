///|
/// LPAD/RPAD, pinned to the 2.0.1 oracle: count < 1 is empty, a short count truncates to the
/// first code points, and the fill's PREFIX is used when padding.
test "lpad/rpad: padding, truncation and NULLs" {
  let db = Database::new()
  // Every NULL position answers NULL.
  inspect(
    text_of(
      run(
        db, "select lpad(NULL, 7, '-'), lpad('Base', NULL, '-'), lpad('Base', 7, NULL), lpad(NULL, NULL, NULL)",
      ),
    ),
    content="NULL|NULL|NULL|NULL",
  )
  inspect(
    text_of(
      run(
        db, "select rpad(NULL, 7, '-'), rpad('Base', NULL, '-'), rpad('Base', 7, NULL)",
      ),
    ),
    content="NULL|NULL|NULL",
  )
  inspect(
    text_of(
      run(
        db, "select lpad('Base', 7, '-'), lpad('Base', 4, '-'), lpad('Base', 2, ''), lpad('Base', -1, '-')",
      ),
    ),
    content="---Base|Base|Ba|",
  )
  inspect(
    text_of(
      run(
        db, "select rpad('Base', 7, '-'), rpad('Base', 4, '-'), rpad('Base', 2, ''), rpad('Base', -1, '-')",
      ),
    ),
    content="Base---|Base|Ba|",
  )
  // The fill is repeated and its prefix is used.
  inspect(
    text_of(
      run(
        db, "select lpad('Base', 7, '-|'), lpad('Base', 6, '-|'), lpad('Base', 5, '-|')",
      ),
    ),
    content="-|-Base|-|Base|-Base",
  )
  inspect(
    text_of(
      run(
        db, "select rpad('Base', 7, '-|'), rpad('Base', 6, '-|'), rpad('Base', 5, '-|')",
      ),
    ),
    content="Base-|-|Base-||Base-",
  )
  // Multi-byte strings and fills count code points.
  inspect(
    text_of(
      run(
        db, "select lpad('MotörHead', 16, 'RÄcks'), lpad('MotörHead', 12, 'RÄcks'), lpad('MotörHead', 10, 'RÄcks')",
      ),
    ),
    content="RÄcksRÄMotörHead|RÄcMotörHead|RMotörHead",
  )
  inspect(
    text_of(
      run(
        db, "select rpad('MotörHead', 16, 'RÄcks'), rpad('MotörHead', 12, 'RÄcks'), rpad('MotörHead', 10, 'RÄcks')",
      ),
    ),
    content="MotörHeadRÄcksRÄ|MotörHeadRÄc|MotörHeadR",
  )
  inspect(
    text_of(run(db, "select lpad('ab', 7, 'xy😀'), rpad('ab', 7, 'xy😀')")),
    content="xy😀xyab|abxy😀xy",
  )
  inspect(
    text_of(
      run(db, "select lpad('', 3, 'ab'), rpad('', 3, 'ab'), lpad('x', 3, 'ab')"),
    ),
    content="aba|aba|abx",
  )
  inspect(
    text_of(run(db, "select typeof(lpad('a', 3, 'x'))")),
    content="VARCHAR",
  )
}

///|
/// The count's declared type is INTEGER; SMALLINT/TINYINT are accepted by the implicit cast
/// DuckDB performs, BIGINT is not. Wrong arity, a non-VARCHAR string/fill, and an empty fill
/// when padding is needed are refused.
test "lpad/rpad: types and invalid padding are refused" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select lpad('Base', 7::SMALLINT, '-'), lpad('Base', 7::TINYINT, '-')",
      ),
    ),
    content="---Base|---Base",
  )
  for
    sql in [
      "select lpad()", "select lpad('a')", "select lpad('a', 2)", "select lpad('a', 3, 'x', 'y')",
      "select lpad(1, 2, 'x')", "select lpad('a', 3::BIGINT, 'x')", "select lpad('a', 3, 1)",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      // 2.0.1 rejects a call outside the one overload at BIND time ("No function matches the
      // given name and argument types"), so the category must be Binder. A NotSupported here
      // would be a refusal, and test_pad.test's `statement error` steps ask for a rejection.
      Err(error) => inspect(error.category() is Binder, content="true")
    }
  }
  // An empty fill, and a result above the maximum string size, are INVALID INPUT errors raised
  // while executing, not refusals: DuckDB computes the size then rejects it.
  for
    sql in [
      "select lpad('Hello', 10, '')", "select rpad('Hello', 10, '')", "select lpad('', 1100000000, '😀')",
      "select lpad('abc', 2147483647, 'xyz')",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(error) => inspect(error.category() is InvalidInput, content="true")
    }
  }
  // Truncation ignores the fill, so an empty fill is only invalid when padding is needed.
  inspect(
    text_of(run(db, "select lpad('abc', 3, ''), lpad('abc', 1, '')")),
    content="abc|a",
  )
  // An out-of-range count is refused before allocating anything.
  match db.execute("select lpad('a', 100000001, 'x')") {
    Ok(_) => fail("a result above the materialisation bound must be refused")
    Err(_) => ()
  }
}
