///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// The category rather than the message is compared because that is the part of the error
/// contract the differential harness compares too. Every expected value below was recorded
/// from DuckDB 2.0.1 through @duckdb/node-api; the CAST and overflow rules are pinned in the
/// comments where they are not obvious.
fn uh_run(db : Database, sql : String) -> String {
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
/// An integer literal is typed by the smallest type that holds it; past HUGEINT's maximum the
/// type is UHUGEINT (oracle-checked with `typeof`).
test "uhugeint: literal typing follows duckdb" {
  let db = Database::new()
  inspect(
    uh_run(db, "select typeof(170141183460469231731687303715884105727)"),
    content="HUGEINT",
  )
  inspect(
    uh_run(db, "select typeof(170141183460469231731687303715884105728)"),
    content="UHUGEINT",
  )
  inspect(
    uh_run(db, "select typeof(340282366920938463463374607431768211455)"),
    content="UHUGEINT",
  )
  inspect(
    uh_run(db, "select 340282366920938463463374607431768211455"),
    content="340282366920938463463374607431768211455",
  )
  // Wider than UHUGEINT is DuckDB's BIGNUM, which is now implemented exactly: the literal is
  // typed BIGNUM (oracle-checked) and every digit is printed, never wrapped or refused.
  inspect(
    uh_run(db, "select 340282366920938463463374607431768211456"),
    content="340282366920938463463374607431768211456",
  )
  inspect(
    uh_run(db, "select typeof(340282366920938463463374607431768211456)"),
    content="BIGNUM",
  )
}

///|
/// VARCHAR to UHUGEINT: the numeric grammar, the 0x/0b integer notation, and the exact range
/// check (overflow and negative values are conversion errors, never wraps).
test "uhugeint: string casts are exact" {
  let db = Database::new()
  inspect(uh_run(db, "select '7'::UHUGEINT"), content="7")
  inspect(uh_run(db, "select '0'::UHUGEINT, '-0'::UHUGEINT"), content="0 | 0")
  inspect(
    uh_run(db, "select '340282366920938463463374607431768211455'::UHUGEINT"),
    content="340282366920938463463374607431768211455",
  )
  inspect(
    uh_run(db, "select '340282366920938463463374607431768211456'::UHUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(uh_run(db, "select '-1'::UHUGEINT"), content="ERROR[conversion]")
  inspect(
    uh_run(db, "select '-1267650600228229401496703205376'::UHUGEINT"),
    content="ERROR[conversion]",
  )
  // The string grammar accepts a fraction and an exponent and rounds half AWAY from zero.
  inspect(
    uh_run(db, "select '1.5'::UHUGEINT, '1e3'::UHUGEINT"),
    content="2 | 1000",
  )
  // Hexadecimal and binary, with single underscores between digits.
  inspect(
    uh_run(
      db, "select '0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF'::UHUGEINT, '0b11111111'::UHUGEINT, '0x1_0'::UHUGEINT",
    ),
    content="340282366920938463463374607431768211455 | 255 | 16",
  )
  inspect(
    uh_run(db, "select '0x100000000000000000000000000000000'::UHUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(uh_run(db, "select '0x10 '::UHUGEINT"), content="ERROR[conversion]")
}

///|
/// Arithmetic is checked, not wrapped: DuckDB raises an out-of-range error on overflow and on
/// subtraction below zero, and division by zero is an invalid-input error.
test "uhugeint: arithmetic overflow is refused" {
  let db = Database::new()
  inspect(uh_run(db, "select 42::UHUGEINT + 42::UHUGEINT"), content="84")
  inspect(
    uh_run(
      db, "select '100000000000000000000'::UHUGEINT + '100000000000000000000'::UHUGEINT",
    ),
    content="200000000000000000000",
  )
  // An untyped integer literal beside an UHUGEINT is bound AS UHUGEINT, which keeps the exact
  // value: a DOUBLE promotion would have rounded it to 3.402823669209385e+38.
  inspect(
    uh_run(db, "select '340282366920938463463374607431768211454'::UHUGEINT + 1"),
    content="340282366920938463463374607431768211455",
  )
  inspect(uh_run(db, "select 1 - 1::UHUGEINT"), content="0")
  inspect(
    uh_run(
      db, "select '340282366920938463463374607431768211455'::UHUGEINT + '10'::UHUGEINT",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    uh_run(db, "select '0'::UHUGEINT - '1'::UHUGEINT"),
    content="ERROR[invalid_input]",
  )
  inspect(uh_run(db, "select 100::UHUGEINT * 50::UHUGEINT"), content="5000")
  inspect(
    uh_run(
      db, "select '340282366920938463463374607431768211455'::UHUGEINT * 2::UHUGEINT",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(uh_run(db, "select 100::UHUGEINT // 20::UHUGEINT"), content="5")
  inspect(uh_run(db, "select 90::UHUGEINT % 20::UHUGEINT"), content="10")
  inspect(
    uh_run(db, "select 100::UHUGEINT // 0::UHUGEINT"),
    content="ERROR[invalid_input]",
  )
  inspect(
    uh_run(db, "select 100::UHUGEINT % 0::UHUGEINT"),
    content="ERROR[invalid_input]",
  )
  // Negating a non-zero unsigned value leaves the type's range; -0 stays 0.
  inspect(uh_run(db, "select -(0::UHUGEINT)"), content="0")
  inspect(uh_run(db, "select -(50::UHUGEINT)"), content="ERROR[invalid_input]")
  inspect(uh_run(db, "select abs('100'::UHUGEINT)"), content="100")
}

///|
/// Comparisons are exact and unsigned: an UHUGEINT above 2^63 compares as its full value, and a
/// mixed comparison with INTEGER/HUGEINT is decided by value rather than by type order.
test "uhugeint: comparisons are exact" {
  let db = Database::new()
  inspect(
    uh_run(
      db, "select '5'::UHUGEINT <> '5'::UHUGEINT, '5'::UHUGEINT <> '18446744073709551621'::UHUGEINT",
    ),
    content="false | true",
  )
  inspect(
    uh_run(db, "select '18446744073709551621'::UHUGEINT > 9223372036854775807"),
    content="true",
  )
  inspect(
    uh_run(db, "select 1::UHUGEINT = 1, 1::UHUGEINT = 1::HUGEINT"),
    content="true | true",
  )
}

///|
/// CAST out of UHUGEINT: the destination width is checked, so a value that does not fit is a
/// conversion error rather than a wrapped integer.
test "uhugeint: casts out are range-checked" {
  let db = Database::new()
  inspect(
    uh_run(db, "select 42::UHUGEINT::TINYINT, 42::UHUGEINT::SMALLINT"),
    content="42 | 42",
  )
  inspect(uh_run(db, "select 127::UHUGEINT::TINYINT"), content="127")
  inspect(
    uh_run(db, "select 128::UHUGEINT::TINYINT"),
    content="ERROR[conversion]",
  )
  inspect(uh_run(db, "select 32767::UHUGEINT::SMALLINT"), content="32767")
  inspect(
    uh_run(db, "select 32768::UHUGEINT::SMALLINT"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(db, "select 2147483647::UHUGEINT::INTEGER"),
    content="2147483647",
  )
  inspect(
    uh_run(db, "select 2147483648::UHUGEINT::INTEGER"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(db, "select 9223372036854775807::UHUGEINT::BIGINT"),
    content="9223372036854775807",
  )
  inspect(
    uh_run(db, "select '9223372036854775808'::UHUGEINT::BIGINT"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(
      db, "select '340282366920938463463374607431768211455'::UHUGEINT::HUGEINT",
    ),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(
      db, "select '340282366920938463463374607431768211455'::UHUGEINT::VARCHAR",
    ),
    content="340282366920938463463374607431768211455",
  )
  inspect(uh_run(db, "select 42::UHUGEINT::DECIMAL(10,2)"), content="42.00")
  inspect(
    uh_run(
      db, "select '340282366920938463463374607431768211455'::UHUGEINT::DECIMAL(38,0)",
    ),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(
      db, "select '340282366920938463463374607431768211455'::UHUGEINT::DOUBLE",
    ),
    content="3.402823669209385e+38",
  )
  // 2^128-1 is beyond FLOAT's largest finite value, so FLOAT answers inf (oracle-checked). The
  // comparison against 1/0.0 asserts the VALUE is infinite; the engine's canonical text form for
  // a FLOAT is MoonBit's spelling, not DuckDB's display text, so it is not the assertion here.
  inspect(
    uh_run(
      db, "select '340282366920938463463374607431768211455'::UHUGEINT::FLOAT = 1.0::DOUBLE / 0.0::DOUBLE",
    ),
    content="true",
  )
  inspect(
    uh_run(db, "select 1::UHUGEINT::BOOLEAN, 0::UHUGEINT::BOOLEAN"),
    content="true | false",
  )
}

///|
/// CAST into UHUGEINT from floating, decimal and exact-integer sources.
///
/// A floating source rounds half to EVEN before the range check (2^128 is out of range, the
/// largest DOUBLE below it is not); a DECIMAL source rounds half AWAY from zero; a negative
/// signed source is a conversion error.
test "uhugeint: casts in are exact" {
  let db = Database::new()
  inspect(
    uh_run(db, "select 42::TINYINT::UHUGEINT, 42::DOUBLE::UHUGEINT"),
    content="42 | 42",
  )
  inspect(
    uh_run(db, "select (-42)::INTEGER::UHUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(db, "select (-42)::BIGINT::UHUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(db, "select (-1)::HUGEINT::UHUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(
      db, "select 170141183460469231731687303715884105727::HUGEINT::UHUGEINT",
    ),
    content="170141183460469231731687303715884105727",
  )
  inspect(
    uh_run(db, "select (-0.5)::DOUBLE::UHUGEINT, 0.5::DOUBLE::UHUGEINT"),
    content="0 | 0",
  )
  inspect(
    uh_run(db, "select (-0.5000000000000001)::DOUBLE::UHUGEINT"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(db, "select 1.7014118346046923e38::DOUBLE::UHUGEINT"),
    content="170141183460469231731687303715884105728",
  )
  inspect(
    uh_run(db, "select 3.4028236692093843e38::DOUBLE::UHUGEINT"),
    content="340282366920938425684442744474606501888",
  )
  // 2^128 is one above UHUGEINT's maximum.
  inspect(
    uh_run(db, "select 3.402823669209385e38::DOUBLE::UHUGEINT"),
    content="ERROR[conversion]",
  )
  // A DECIMAL source rounds half AWAY from zero: 2.5 is 3, -1.5 is -2 and therefore out of range.
  inspect(uh_run(db, "select 2.5::DECIMAL(2,1)::UHUGEINT"), content="3")
  inspect(uh_run(db, "select 2.4::DECIMAL(2,1)::UHUGEINT"), content="2")
  inspect(
    uh_run(db, "select (-1.5)::DECIMAL(2,1)::UHUGEINT"),
    content="ERROR[conversion]",
  )
}

///|
/// DOUBLE to a signed integer rounds half to EVEN: DuckDB's rule for a floating source, and not
/// the half-away-from-zero rule the STRING grammar uses.
test "cast: double to integer rounds half to even" {
  let db = Database::new()
  inspect(
    uh_run(
      db, "select 2.5::DOUBLE::BIGINT, 3.5::DOUBLE::BIGINT, 1.5::DOUBLE::BIGINT, 0.5::DOUBLE::BIGINT",
    ),
    content="2 | 4 | 2 | 0",
  )
  inspect(
    uh_run(
      db, "select (-2.5)::DOUBLE::BIGINT, (-1.5)::DOUBLE::BIGINT, (-0.5)::DOUBLE::BIGINT",
    ),
    content="-2 | -2 | 0",
  )
  // The string grammar is the other rule: half AWAY from zero.
  inspect(
    uh_run(db, "select '2.5'::BIGINT, '-2.5'::BIGINT, '1.5'::BIGINT"),
    content="3 | -3 | 2",
  )
  inspect(
    uh_run(db, "select 1e19::DOUBLE::BIGINT"),
    content="ERROR[conversion]",
  )
  inspect(
    uh_run(db, "select (-9223372036854775808.0)::DOUBLE::BIGINT"),
    content="-9223372036854775808",
  )
}
