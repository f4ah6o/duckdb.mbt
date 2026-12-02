///|
/// Run one statement and render its result as canonical text, or its error category.
fn dt_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_canonical_string())
          }
          rows.push(cells.join(" | "))
        }
      }
      if rows.length() == 0 {
        "(no rows)"
      } else {
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// VARCHAR to DECIMAL: DuckDB's numeric grammar, exact rounding at the destination scale, and
/// the width check. Every expected value was recorded from DuckDB 2.0.1.
test "decimal text: string casts are exact and rounded" {
  let db = Database::new()
  // Plain values, a fraction, a leading or trailing decimal point, and padding spaces.
  inspect(
    dt_run(
      db, "select '1.5'::DECIMAL(10,2), '1'::DECIMAL(10,2), '.5'::DECIMAL(10,2), '1.'::DECIMAL(10,2)",
    ),
    content="1.50 | 1.00 | 0.50 | 1.00",
  )
  inspect(
    dt_run(
      db, "select '  12  '::DECIMAL(10,2), ' +12 '::DECIMAL(10,2), '-1 '::DECIMAL(10,2)",
    ),
    content="12.00 | 12.00 | -1.00",
  )
  // The rounding is half AWAY from zero at the destination scale, decided on the digits the
  // user wrote: 2.345 is 2.35, 2.344 is 2.34, and at scale 0 the ties go outwards.
  inspect(
    dt_run(
      db, "select '2.345'::DECIMAL(10,2), '2.344'::DECIMAL(10,2), '0.001'::DECIMAL(10,2)",
    ),
    content="2.35 | 2.34 | 0.00",
  )
  inspect(
    dt_run(
      db, "select '2.5'::DECIMAL(10,0), '0.5'::DECIMAL(10,0), '-0.5'::DECIMAL(10,0), '1.4'::DECIMAL(10,0)",
    ),
    content="3 | 1 | -1 | 1",
  )
  // An exponent moves the decimal point exactly; the width check counts the digits it moves.
  inspect(
    dt_run(
      db, "select '1e3'::DECIMAL, '1E3'::DECIMAL(4,0), '1.5e1'::DECIMAL(10,2), '1e-1'::DECIMAL(18,3)",
    ),
    content="1000.000 | 1000 | 15.00 | 0.100",
  )
  inspect(
    dt_run(db, "select '0.92e19'::DECIMAL(19,0)"),
    content="9200000000000000000",
  )
  inspect(
    dt_run(db, "select '0.92e19'::DECIMAL(17,0)"),
    content="ERROR[conversion]",
  )
  // A value far below the last representable digit is zero, not a rounding up.
  inspect(
    dt_run(
      db, "select '5.5e-11'::DECIMAL(18,4), '5e-5'::DECIMAL(18,4), '1e-9999'::DECIMAL(18,3)",
    ),
    content="0.0000 | 0.0001 | 0.000",
  )
  // Not a number: empty, whitespace, a bare sign or point, a second point, a comma, and a value
  // that needs more integer digits than the width allows.
  for
    text in [
      "''", "' '", "'.'", "'-'", "'+ '", "'abc'", "'1.2.3'", "'1,5'", "'999999999'",
      "'1e100'",
    ] {
    inspect(
      dt_run(db, "select " + text + "::DECIMAL(10,2)"),
      content="ERROR[conversion]",
    )
  }
  inspect(
    dt_run(db, "select '1e-9999999999'::DECIMAL(10,2)"),
    content="ERROR[conversion]",
  )
}

///|
/// VARCHAR to HUGEINT: the same grammar, rounded half away from zero, plus the 0x/0b integer
/// notation and the exact range check.
test "hugeint text: string casts are exact" {
  let db = Database::new()
  inspect(
    dt_run(
      db, "select '  12  '::HUGEINT, '1.5'::HUGEINT, '1e3'::HUGEINT, '0x10'::HUGEINT",
    ),
    content="12 | 2 | 1000 | 16",
  )
  inspect(
    dt_run(db, "select '170141183460469231731687303715884105727'::HUGEINT"),
    content="170141183460469231731687303715884105727",
  )
  inspect(
    dt_run(db, "select '170141183460469231731687303715884105728'::HUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(
    dt_run(db, "select '-170141183460469231731687303715884105728'::HUGEINT"),
    content="-170141183460469231731687303715884105728",
  )
  inspect(
    dt_run(db, "select '-170141183460469231731687303715884105729'::HUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(
    dt_run(db, "select '0x100000000000000000000000000000000'::HUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(dt_run(db, "select ''::HUGEINT"), content="ERROR[conversion]")
}

///|
/// DOUBLE to HUGEINT is exact: the value comes from the IEEE bits, not from the shortest decimal
/// spelling, and it rounds half to EVEN before the range check.
test "hugeint: floating sources are exact" {
  let db = Database::new()
  inspect(
    dt_run(db, "select 1e30::HUGEINT"),
    content="1000000000000000019884624838656",
  )
  inspect(
    dt_run(db, "select (-1.7014118346046923e38)::DOUBLE::HUGEINT"),
    content="-170141183460469231731687303715884105728",
  )
  inspect(
    dt_run(db, "select 1.7014118346046921e38::DOUBLE::HUGEINT"),
    content="170141183460469212842221372237303250944",
  )
  // 2^127 is one above HUGEINT's maximum; -0.5 rounds to -0 (in range) and -1.5 to -2.
  inspect(
    dt_run(db, "select 1.7014118346046923e38::DOUBLE::HUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(db.execute("select 1e300::DOUBLE::HUGEINT") is Err(_), content="true")
  inspect(
    dt_run(db, "select (-0.5)::DOUBLE::HUGEINT, (-1.5)::DOUBLE::HUGEINT"),
    content="0 | -2",
  )
  inspect(
    dt_run(
      db, "select 2.5::DECIMAL(2,1)::HUGEINT, (-2.5)::DECIMAL(2,1)::HUGEINT",
    ),
    content="3 | -3",
  )
}

///|
/// TRY_CAST answers NULL where the CONVERSION fails, and still refuses a cast the engine has no
/// rule for: DuckDB's TRY_CAST suppresses a cast failure, not a binder error.
test "try_cast: conversion failures are null, refusals are not" {
  let db = Database::new()
  inspect(
    dt_run(
      db, "select TRY_CAST('- ' AS DECIMAL(10,2)), TRY_CAST('999999999' AS DECIMAL(10,2)), TRY_CAST('1e3' AS DECIMAL(10,2))",
    ),
    content="NULL | NULL | 1000.00",
  )
  inspect(
    dt_run(
      db, "select TRY_CAST('abc' AS BIGINT), TRY_CAST('' AS UHUGEINT), TRY_CAST('0x100000000000000000000000000000000' AS UHUGEINT)",
    ),
    content="NULL | NULL | NULL",
  )
  inspect(
    dt_run(
      db, "select TRY_CAST('2.5' AS UHUGEINT), TRY_CAST(-2.5 AS UHUGEINT), TRY_CAST(NULL AS INTEGER)",
    ),
    content="3 | NULL | NULL",
  )
  // A successful cast keeps its value and its destination type.
  inspect(
    dt_run(
      db, "select TRY_CAST(42 AS UHUGEINT), typeof(TRY_CAST(42 AS UHUGEINT))",
    ),
    content="42 | UHUGEINT",
  )
  // String to BLOB is an implemented cast now, and its escape decoder fails as a CONVERSION
  // error, so TRY_CAST answers NULL exactly where the oracle does and keeps the value where
  // the oracle keeps it.
  inspect(
    dt_run(db, "select TRY_CAST('abc' AS BLOB), TRY_CAST('\\xZZ' AS BLOB)"),
    content="abc | NULL",
  )
  // TRY_CAST suppresses a CONVERSION failure, not a refusal: a cast the engine still has no
  // rule for stays an error, because NULL would dress a missing feature as a value.
  inspect(
    dt_run(
      db, "select TRY_CAST('550e8400-e29b-41d4-a716-446655440000'::UUID AS BLOB)",
    ),
    content="ERROR[not_supported]",
  )
}

///|
/// DECIMAL arithmetic RESULT TYPES follow DuckDB's width/scale rules (the value arithmetic is
/// still refused, so these are the `typeof` answers the binder folds).
test "decimal: arithmetic result types follow duckdb" {
  let db = Database::new()
  inspect(
    dt_run(
      db, "select typeof(1::DECIMAL(4,0) + 1::DECIMAL(4,0)), typeof(1::DECIMAL(18,0) + 1::DECIMAL(18,0))",
    ),
    content="DECIMAL(5,0) | DECIMAL(19,0)",
  )
  inspect(
    dt_run(
      db, "select typeof(1.0::DECIMAL(2,1) * 1.00::DECIMAL(3,2)), typeof(1.0::DECIMAL(2,1) + 1.00::DECIMAL(3,2))",
    ),
    content="DECIMAL(5,3) | DECIMAL(4,2)",
  )
  inspect(
    dt_run(
      db, "select typeof(1.0::DECIMAL(2,1) + 1::INTEGER), typeof(1.0::DECIMAL(2,1) * 1::BIGINT)",
    ),
    content="DECIMAL(12,1) | DECIMAL(21,1)",
  )
  inspect(
    dt_run(db, "select typeof(1.0::DECIMAL(2,1) + 1.5::DOUBLE)"),
    content="DOUBLE",
  )
  inspect(
    dt_run(db, "select typeof(1.0::DECIMAL(2,1) % 1.0::DECIMAL(10,2))"),
    content="DECIMAL(10,2)",
  )
  // A product whose scale would exceed 38 is an error, not a clamped type.
  inspect(
    dt_run(db, "select typeof(1.0::DECIMAL(38,37) * 1.0::DECIMAL(38,37))"),
    content="ERROR[invalid_input]",
  )
}
