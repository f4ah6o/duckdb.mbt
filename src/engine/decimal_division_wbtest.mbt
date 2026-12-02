///|
/// `decimal_division`, pinned against libduckdb 2.0.1.

///|
/// Run one query and render its rows, or name the error category. The category, not the message
/// text, is the part of a failure this project treats as contract.
fn decdiv_text(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => text_of(output)
    Err(error) => "ERR " + error.category().name()
  }
}

///|
/// The SQL expression for one explicit-scale division over DECIMAL(4,1) operands.
fn decdiv_scale_call(scale : String) -> String {
  "SELECT decimal_division(1.0::DECIMAL(4,1), 3.0::DECIMAL(4,1), " + scale + ")"
}

///|
test "decimal_division: derived scale and width match the oracle" {
  let db = Database::new()
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(10.00, 4.00), typeof(decimal_division(10.00, 4.00))",
    ),
    content="2.500000|DECIMAL(10,6)",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(12.34::DECIMAL(4,2), 3.5::DECIMAL(4,1)), typeof(decimal_division(12.34::DECIMAL(4,2), 3.5::DECIMAL(4,1)))",
    ),
    content="3.5257143|DECIMAL(10,7)",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(1000.000::DECIMAL(9,3), 4.00::DECIMAL(6,2)), typeof(decimal_division(1000.000::DECIMAL(9,3), 4.00::DECIMAL(6,2)))",
    ),
    content="250.0000000000|DECIMAL(18,10)",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(100000.00000::DECIMAL(15,5), 8.000::DECIMAL(12,3)), typeof(decimal_division(100000.00000::DECIMAL(15,5), 8.000::DECIMAL(12,3)))",
    ),
    content="12500.000000000000000000|DECIMAL(31,18)",
  )
}

///|
test "decimal_division: explicit scale sets the result scale" {
  let db = Database::new()
  let pair = "12.34::DECIMAL(4,2), 3.5::DECIMAL(4,1)"
  inspect(
    decdiv_text(
      db,
      "SELECT decimal_division(" +
      pair +
      ", 2), typeof(decimal_division(" +
      pair +
      ", 2))",
    ),
    content="3.53|DECIMAL(5,2)",
  )
  inspect(
    decdiv_text(
      db,
      "SELECT decimal_division(" +
      pair +
      ", 0), typeof(decimal_division(" +
      pair +
      ", 0))",
    ),
    content="4|DECIMAL(3,0)",
  )
  inspect(
    decdiv_text(db, "SELECT decimal_division(" + pair + ", 1)"),
    content="3.5",
  )
  inspect(
    decdiv_text(
      db,
      "SELECT decimal_division(" +
      pair +
      ", 10), typeof(decimal_division(" +
      pair +
      ", 10))",
    ),
    content="3.5257142857|DECIMAL(13,10)",
  )
  // A scale large enough to force DuckDB's hugeint compute path.
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(1.00::DECIMAL(3,2), 3.00::DECIMAL(3,2), 17), typeof(decimal_division(1.00::DECIMAL(3,2), 3.00::DECIMAL(3,2), 17))",
    ),
    content="0.33333333333333333|DECIMAL(20,17)",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(1.00::DECIMAL(3,2), 3.00::DECIMAL(3,2), 35), typeof(decimal_division(1.00::DECIMAL(3,2), 3.00::DECIMAL(3,2), 35))",
    ),
    content="0.33333333333333333333333333333333333|DECIMAL(38,35)",
  )
}

///|
test "decimal_division: quotient rounds half to even, not half away from zero" {
  let db = Database::new()
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(1::DECIMAL(2,0), 8::DECIMAL(1,0), 2), decimal_division(3::DECIMAL(2,0), 8::DECIMAL(1,0), 2), decimal_division(5::DECIMAL(2,0), 8::DECIMAL(1,0), 2), decimal_division(7::DECIMAL(2,0), 8::DECIMAL(1,0), 2)",
    ),
    content="0.12|0.38|0.62|0.88",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(-1::DECIMAL(2,0), 8::DECIMAL(1,0), 2), decimal_division(3::DECIMAL(2,0), -8::DECIMAL(1,0), 2), decimal_division(-5::DECIMAL(2,0), -8::DECIMAL(1,0), 2), decimal_division(-7::DECIMAL(2,0), 8::DECIMAL(1,0), 2)",
    ),
    content="-0.12|-0.38|0.62|-0.88",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(0.5::DECIMAL(2,1), 1.0::DECIMAL(2,1), 0), decimal_division(1.5::DECIMAL(2,1), 1.0::DECIMAL(2,1), 0), decimal_division(2.5::DECIMAL(2,1), 1.0::DECIMAL(2,1), 0), decimal_division(-2.5::DECIMAL(2,1), 1.0::DECIMAL(2,1), 0)",
    ),
    content="0|2|2|-2",
  )
}

///|
test "decimal_division: hugeint compute paths and exact wide operands" {
  let db = Database::new()
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(1::DECIMAL(19,0), 8::DECIMAL(19,0), 2), decimal_division(3::DECIMAL(19,0), 8::DECIMAL(19,0), 2)",
    ),
    content="0.12|0.38",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(10000000000000000000::DECIMAL(38,0), 20000000000000000000::DECIMAL(38,0), 0), decimal_division(30000000000000000000::DECIMAL(38,0), 20000000000000000000::DECIMAL(38,0), 0)",
    ),
    content="0|2",
  )
  // The divisor fits a uint64_t but not an int64_t.
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(9223372036854775808::DECIMAL(20,0), 18446744073709551614::DECIMAL(20,0), 0), decimal_division(27670116110564327421::DECIMAL(20,0), 18446744073709551614::DECIMAL(20,0), 0)",
    ),
    content="1|2",
  )
}

///|
test "decimal_division: integer arguments bind as DECIMAL(p, 0)" {
  let db = Database::new()
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(127, 4.00), decimal_division(10, 4)",
    ),
    content="31.750000|2.50000000000",
  )
  for
    ty in [
      "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER",
      "UBIGINT",
    ] {
    inspect(
      decdiv_text(db, "SELECT decimal_division(1::" + ty + ", 4.00)"),
      content="0.250000",
    )
  }
  // HUGEINT and UHUGEINT are DECIMAL(38,0), so the width fits only with a small result scale.
  for ty in ["HUGEINT", "UHUGEINT"] {
    inspect(
      decdiv_text(
        db,
        "SELECT decimal_division(10::" +
        ty +
        ", 4::DECIMAL(1,0), 0), typeof(decimal_division(10::" +
        ty +
        ", 4::DECIMAL(1,0), 0))",
      ),
      content="2|DECIMAL(38,0)",
    )
    inspect(
      decdiv_text(db, "SELECT decimal_division(1::" + ty + ", 4.00)"),
      content="ERR invalid_input",
    )
    inspect(
      decdiv_text(
        db,
        "SELECT decimal_division(170141183460469231731687303715884105727::" +
        ty +
        ", 2::DECIMAL(1,0), 0)",
      ),
      content="ERR conversion",
    )
  }
}

///|
test "decimal_division: result type combines the declared operand widths" {
  let db = Database::new()
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(1.5::DECIMAL(18,1), 4.00), typeof(decimal_division(1.5::DECIMAL(18,1), 4.00)), decimal_division(1::BIGINT, 4.00), typeof(decimal_division(1::BIGINT, 4.00)), decimal_division(1.5::DECIMAL(4,1), 4.00::DECIMAL(18,2)), typeof(decimal_division(1.5::DECIMAL(4,1), 4.00::DECIMAL(18,2)))",
    ),
    content="0.375000|DECIMAL(25,6)|0.250000|DECIMAL(27,6)|0.37500000000000000000|DECIMAL(25,20)",
  )
  inspect(
    decdiv_text(
      db, "CREATE TABLE cross_tier(x BIGINT, y INTEGER, dx DECIMAL(19,0), dy DECIMAL(10,0))",
    ),
    content="",
  )
  inspect(
    decdiv_text(db, "INSERT INTO cross_tier VALUES (10, 4, 10, 4)"),
    content="",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(x, y), typeof(decimal_division(x, y)), decimal_division(dx, dy), decimal_division(y, x) FROM cross_tier",
    ),
    content="2.50000000000|DECIMAL(30,11)|2.50000000000|0.40000000000000000000",
  )
}

///|
test "decimal_division: NULL propagates, and every refusal is named" {
  let db = Database::new()
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(NULL::DECIMAL(4,2), 3.0), typeof(decimal_division(NULL::DECIMAL(4,2), 3.0)), decimal_division(1.0::DECIMAL(4,1), 3.0::DECIMAL(4,1), NULL), typeof(decimal_division(1.0::DECIMAL(4,1), 3.0::DECIMAL(4,1), NULL))",
    ),
    content="NULL|DECIMAL(9,6)|NULL|NULL",
  )
  inspect(
    decdiv_text(db, "SELECT decimal_division(1.00, 0.00)"),
    content="ERR invalid_input",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(10000000000.00000000::DECIMAL(28,8), 4.00000::DECIMAL(20,5))",
    ),
    content="ERR invalid_input",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(3::DECIMAL(38,2), 16384::DECIMAL(37,2))",
    ),
    content="ERR invalid_input",
  )
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(9.99::DECIMAL(3,2), 0.1::DECIMAL(1,1), 0)",
    ),
    content="ERR invalid_input",
  )
  inspect(decdiv_text(db, decdiv_scale_call("-1")), content="ERR invalid_input")
  inspect(decdiv_text(db, decdiv_scale_call("39")), content="ERR invalid_input")
  // DuckDB's zero-width check runs before the MAX_WIDTH checks.
  inspect(
    decdiv_text(
      db, "SELECT decimal_division(NULL::DECIMAL(1,1), NULL::DECIMAL(1,0), 0)",
    ),
    content="ERR invalid_input",
  )
  // The scale parameter is INTEGER: a BIGINT scale and a DECIMAL operand are binder errors.
  inspect(decdiv_text(db, decdiv_scale_call("2::BIGINT")), content="ERR binder")
  inspect(
    decdiv_text(db, "SELECT decimal_division(1.5::DOUBLE, 3.0::DECIMAL(2,1))"),
    content="ERR binder",
  )
  // A non-constant scale is a binder error, as in DuckDB. Only a literal is folded here, so a
  // computed `2 + 0` is refused rather than read as a constant this binder never computed.
  inspect(
    decdiv_text(
      db, "CREATE TABLE scaled(a DECIMAL(4,1), b DECIMAL(4,1), s INTEGER)",
    ),
    content="",
  )
  inspect(
    decdiv_text(db, "SELECT decimal_division(a, b, s) FROM scaled"),
    content="ERR binder",
  )
  inspect(decdiv_text(db, decdiv_scale_call("2 + 0")), content="ERR binder")
  inspect(
    decdiv_text(db, "SELECT decimal_division(1.0::DECIMAL(4,1))"),
    content="ERR binder",
  )
}
