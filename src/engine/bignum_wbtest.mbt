///|
/// Run one statement and render its result as canonical text, or its error category.
fn bignum_run(db : Database, sql : String) -> String {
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
/// The largest DOUBLE, as an exact integer literal: 179...368 is the value of max DOUBLE and
/// 179...3700 is the first integer above it. Both are DuckDB 2.0.1's own test literals.
let max_double_integer : String = "179769313486231570814527423731704356798070567525844996598917476803157260780028538760589558632766878171540458953514382464234321326889464182768467546703537516986049910576551282076245490090389328944075868508455133942304583236903222948165808559332123348274797826204144723168738177180919299881250404026184124858368"

///|
/// One above it: the first integer a DOUBLE cannot represent, finite.
let max_double_overflow : String = "1797693134862315708145274237317043567980705675258449965989174768031572607800285387605895586327668781715404589535143824642343213268894641827684675467035375169860499105765512820762454900903893289440758685084551339423045832369032229481658085593321233482747978262041447231687381771809192998812504040261841248583700"

///|
/// BIGNUM is DuckDB's arbitrary-precision integer: a literal wider than UHUGEINT is typed
/// BIGNUM (VARINT is the same type) and printed exactly. Oracle-checked against 2.0.1.
test "bignum: literal typing and exact printing" {
  let db = Database::new()
  inspect(
    bignum_run(
      db, "select 340282366920938463463374607431768211456, typeof(340282366920938463463374607431768211456)",
    ),
    content="340282366920938463463374607431768211456 | BIGNUM",
  )
  inspect(
    bignum_run(
      db, "select -340282366920938463463374607431768211456, typeof(-340282366920938463463374607431768211456)",
    ),
    content="-340282366920938463463374607431768211456 | BIGNUM",
  )
  // VARINT is DuckDB's backwards-compatible alias for BIGNUM.
  inspect(bignum_run(db, "select typeof('0'::VARINT)"), content="BIGNUM")
  inspect(bignum_run(db, "select typeof(1::BIGNUM)"), content="BIGNUM")
  // CAST to VARCHAR keeps every digit.
  inspect(
    bignum_run(db, "select (340282366920938463463374607431768211456)::varchar"),
    content="340282366920938463463374607431768211456",
  )
}

///|
/// VARCHAR to BIGNUM rounds the fractional part HALF AWAY FROM ZERO and refuses anything that
/// is not a number. Every expected value is DuckDB 2.0.1's own test file's.
test "bignum: string casts round half away from zero" {
  let db = Database::new()
  inspect(
    bignum_run(
      db, "select '-0'::BIGNUM, '+0'::BIGNUM, '+0'::VARINT, '-0010'::BIGNUM, '-0010.'::BIGNUM",
    ),
    content="0 | 0 | 0 | -10 | -10",
  )
  inspect(
    bignum_run(
      db, "select '-0010.5'::BIGNUM, '-0010.4999'::BIGNUM, '0010.5'::BIGNUM, '0010.4999'::BIGNUM",
    ),
    content="-11 | -10 | 11 | 10",
  )
  inspect(
    bignum_run(
      db, "select '0.5'::BIGNUM, '-0.5'::BIGNUM, '+0.5'::BIGNUM, '0.'::BIGNUM, '.5'::BIGNUM, '-.5'::BIGNUM",
    ),
    content="1 | -1 | 1 | 0 | 1 | -1",
  )
  inspect(
    bignum_run(
      db, "select '-0010.2'::BIGNUM, '-0010.9'::BIGNUM, '0010.2'::BIGNUM, '0010.9'::BIGNUM, (-0)::BIGNUM",
    ),
    content="-10 | -11 | 10 | 11 | 0",
  )
}

///|
/// Every malformed string is a conversion error, never a partially parsed number.
test "bignum: malformed strings are conversion errors" {
  let db = Database::new()
  for
    text in [
      "", "-", ".", "+-0", "-+0", "00-0010", "bla", "1000bla", "1000.bla", "1000...",
      "1000.0.0",
    ] {
    inspect(
      bignum_run(db, "select '" + text + "'::BIGNUM"),
      content="ERROR[conversion]",
    )
  }
}

///|
/// BIGNUM to DOUBLE converts to the nearest DOUBLE and refuses a value above the largest one
/// instead of answering infinity. Both literals are 2.0.1's own bignum test cases.
test "bignum: double casts are nearest and range-checked" {
  let db = Database::new()
  inspect(
    bignum_run(
      db, "select ('340282366920938463463374607431768211455'::BIGNUM)::DOUBLE = 3.402823669209385e38",
    ),
    content="true",
  )
  inspect(
    bignum_run(
      db,
      "select (" +
      max_double_integer +
      "::BIGNUM)::DOUBLE = 1.7976931348623157e308",
    ),
    content="true",
  )
  inspect(
    bignum_run(db, "select (" + max_double_overflow + "::BIGNUM)::DOUBLE"),
    content="ERROR[conversion]",
  )
}

///|
/// BIGNUM compares exactly: with another BIGNUM and with any integer type, including UHUGEINT,
/// with no floating point in the path.
test "bignum: comparison and equality are exact" {
  let db = Database::new()
  inspect(
    bignum_run(
      db, "select 340282366920938463463374607431768211456 = 340282366920938463463374607431768211456",
    ),
    content="true",
  )
  inspect(
    bignum_run(
      db, "select 340282366920938463463374607431768211456 = 340282366920938463463374607431768211455",
    ),
    content="false",
  )
  inspect(
    bignum_run(
      db, "select 340282366920938463463374607431768211456 > 340282366920938463463374607431768211455",
    ),
    content="true",
  )
  inspect(
    bignum_run(
      db, "select 340282366920938463463374607431768211456 > 1, -340282366920938463463374607431768211456 < 0",
    ),
    content="true | true",
  )
}

///|
/// `+` and `-` are exact over BIGNUM, and `*` resolves to DOUBLE (DuckDB's own result type), so
/// the arithmetic gap this test used to name is closed. The NARROWING cast is implemented too,
/// exactly and range checked against the destination (DuckDB 2.0.1's BignumCastSwitch), so the
/// test pins the in-range value and the out-of-range conversion error instead of a refusal.
test "bignum: addition is exact and narrowing casts are range checked" {
  let db = Database::new()
  inspect(
    bignum_run(db, "select 340282366920938463463374607431768211456 + 1"),
    content="340282366920938463463374607431768211457",
  )
  inspect(
    bignum_run(db, "select typeof(340282366920938463463374607431768211456 + 1)"),
    content="BIGNUM",
  )
  // DuckDB binds BIGNUM * BIGNUM to DOUBLE, so the result type is DOUBLE rather than an exact
  // product; the value is the floating one, and this engine matches that rule.
  inspect(
    bignum_run(db, "select typeof(2::BIGNUM * 3::BIGNUM)"),
    content="DOUBLE",
  )
  inspect(bignum_run(db, "select ('123'::BIGNUM)::BIGINT"), content="123")
  inspect(
    bignum_run(
      db, "select ('340282366920938463463374607431768211456'::BIGNUM)::BIGINT",
    ),
    content="ERROR[conversion]",
  )
  // DECIMAL is not a BIGNUM target in DuckDB either: its cast switch leaves that pair to the
  // "Unimplemented type for cast" error, which is a CONVERSION here, not a refusal.
  inspect(
    bignum_run(db, "select ('1'::BIGNUM)::DECIMAL(5,2)"),
    content="ERROR[conversion]",
  )
}

///|
/// A BIGNUM column keeps every digit through storage, ORDER BY and typeof -- the column payload
/// is an exact BigInt and never a 128-bit truncation.
test "bignum: a column round-trips exactly" {
  let db = Database::new()
  let _ = bignum_run(db, "create table b(x bignum)")
  let _ = bignum_run(
    db, "insert into b values (340282366920938463463374607431768211456), (-1)",
  )
  inspect(
    bignum_run(db, "select x from b order by x"),
    content="-1\n340282366920938463463374607431768211456",
  )
  inspect(bignum_run(db, "select typeof(x) from b limit 1"), content="BIGNUM")
}

///|
/// BIGNUM beside a FLOAT or DOUBLE, measured on 2.0.1: the implicit cast is DIRECTIONAL and
/// neither direction is an approximation of the other.
///
/// A FLOAT partner is cast UP to BIGNUM, so the fractional value rounds half to even first:
/// `2::BIGNUM = 1.5::FLOAT` is true (1.5 rounds to 2) and `3::BIGNUM = 2.5::FLOAT` is false
/// (2.5 rounds to 2). A DOUBLE partner casts the BIGNUM DOWN to DOUBLE, so a BIGNUM that DOUBLE
/// cannot hold exactly compares equal to the DOUBLE that holds its rounding:
/// `9007199254740993::BIGNUM = 9007199254740992.0::DOUBLE` is true.
test "bignum: comparison with FLOAT and DOUBLE follows DuckDB's directional cast" {
  let db = Database::new()
  inspect(bignum_run(db, "select 2::BIGNUM = 1.5::FLOAT"), content="true")
  inspect(bignum_run(db, "select 3::BIGNUM = 2.5::FLOAT"), content="false")
  inspect(bignum_run(db, "select 0::BIGNUM = 0.5::FLOAT"), content="true")
  inspect(bignum_run(db, "select -2::BIGNUM = -1.5::FLOAT"), content="true")
  // The FLOAT direction stays exact for a value beyond DOUBLE's range: no conversion error.
  inspect(
    bignum_run(db, "select (('1' || repeat('0', 400))::BIGNUM) = 1::FLOAT"),
    content="false",
  )
  inspect(
    bignum_run(
      db, "select 9007199254740993::BIGNUM = 9007199254740992.0::DOUBLE",
    ),
    content="true",
  )
  inspect(bignum_run(db, "select 1::BIGNUM = 1.5::DOUBLE"), content="false")
  inspect(bignum_run(db, "select 1::BIGNUM < 1.5::DOUBLE"), content="true")
  // Out of DOUBLE's range, the DOWN cast is the conversion error a CAST raises.
  inspect(
    bignum_run(db, "select (('1' || repeat('0', 400))::BIGNUM) < 1e308"),
    content="ERROR[conversion]",
  )
  // The quoted-function spelling evaluates the values directly and must agree.
  inspect(bignum_run(db, "select \"=\"(2::BIGNUM, 1.5::FLOAT)"), content="true")
  // A DECIMAL partner stays a rejection, exactly as the oracle reports it.
  inspect(
    bignum_run(db, "select 1::BIGNUM = 1.5::DECIMAL(2,1)"),
    content="ERROR[binder]",
  )
  // The corpus line that needed this rule: a 275-digit constant against 1e274.
  inspect(
    bignum_run(db, "select (('1' || repeat('0', 274))::BIGNUM) = 1e274"),
    content="true",
  )
}
