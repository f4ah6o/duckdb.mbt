///|
/// `trunc` over FLOAT and DOUBLE: the argument's width is kept, truncation is toward zero, and
/// the two-argument form follows DuckDB's `TruncOperatorPrecision` -- including the rule that a
/// non-finite intermediate returns the INPUT (which is what makes NaN and infinity pass
/// through). Measured on 2.0.1.
test "trunc: floating values keep their width and truncate toward zero" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select trunc(42.12345::DOUBLE), trunc(-42.12345::DOUBLE), trunc(0.0::DOUBLE), trunc(-0.9::DOUBLE)",
      ),
    ),
    content="42|-42|0|0",
  )
  inspect(
    text_of(
      run(
        db, "select typeof(trunc(1.5::FLOAT)), typeof(trunc(1.5::DOUBLE)), typeof(trunc(1.5::FLOAT, 2)), typeof(trunc(1.5::DOUBLE, NULL))",
      ),
    ),
    content="FLOAT|DOUBLE|FLOAT|DOUBLE",
  )
  inspect(
    text_of(
      run(
        db, "select trunc(42.12345::DOUBLE, 2), trunc(42.12345::DOUBLE, -1), trunc(-42.12345::DOUBLE, 2), trunc(-3.141592::DOUBLE, -1), trunc(127::DOUBLE, -1)",
      ),
    ),
    content="42.12|40|-42.12|0|120",
  )
  inspect(
    text_of(run(db, "select trunc(1.5::FLOAT, 2), trunc(127::FLOAT, -1)")),
    content="1.5|120",
  )
  // NaN and infinity reach the non-finite branch and come back unchanged.
  inspect(
    text_of(
      run(
        db, "select isnan(trunc('NAN'::DOUBLE)), trunc('infinity'::DOUBLE) > 1e307, trunc('-infinity'::DOUBLE) < -1e307, isnan(trunc('NAN'::FLOAT, 2)), trunc('infinity'::FLOAT, 2) > 1e30",
      ),
    ),
    content="true|true|true|true|true",
  )
  // A precision whose power of ten overflows keeps the input, not zero.
  inspect(
    text_of(
      run(
        db, "select trunc(1.2345::DOUBLE, 2147483647), trunc(1.2345::DOUBLE, -2147483647)",
      ),
    ),
    content="1.2345|1.2345",
  )
  // A NULL value or NULL precision is NULL; a non-numeric argument is a binder error.
  inspect(
    text_of(run(db, "select trunc(NULL::DOUBLE), trunc(1.5::DOUBLE, NULL)")),
    content="NULL|NULL",
  )
  match db.execute("select trunc('x')") {
    Ok(_) => fail("trunc over VARCHAR must stay a binder error")
    Err(error) => inspect(error.category().name(), content="binder")
  }
}
