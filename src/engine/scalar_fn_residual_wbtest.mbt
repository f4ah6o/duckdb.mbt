///|
/// The error CATEGORY name of a refused statement, failing the test when it succeeds.
///
/// Categories are part of the observable contract: the SQLLogicTest harness counts a Binder
/// rejection as a correctly refused step and a NotSupported refusal as an unimplemented
/// feature, so a category regression turns a refusal into a phantom pass or vice versa. These
/// tests assert the category, not merely that something failed.
fn error_name(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(_) => {
      fail("expected an error for '" + sql + "', but it executed")
      ""
    }
    Err(error) => error.category().name()
  }
}

///|
/// `isfinite(x)`: the measured 2.0.1 rules -- FALSE for an infinity and for a NaN, BOOLEAN for
/// the floating types, integers, DECIMAL, DATE and the timestamp family (whose unit's INT64
/// sentinel is the infinity), NULL for NULL, and no overload at all for TIME.
test "isfinite reports the infinities of its argument's type" {
  let db = Database::new()
  let read = fn(sql) {
    match db.execute(sql) {
      Ok(output) => text_of(output)
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  inspect(
    read(
      "SELECT isfinite(1.5), isfinite(1.0/0.0), isfinite('nan'::DOUBLE), isfinite(-1.0/0.0)",
    ),
    content="true|false|false|false",
  )
  inspect(
    read(
      "SELECT isfinite('infinity'::TIMESTAMP), isfinite('-infinity'::TIMESTAMP), isfinite(TIMESTAMP '2000-01-01')",
    ),
    content="false|false|true",
  )
  inspect(
    read(
      "SELECT isfinite(DATE '2020-01-01'), isfinite(1), isfinite(NULL), isfinite('infinity'::TIMESTAMPTZ)",
    ),
    content="true|true|NULL|false",
  )
  inspect(
    read("SELECT isfinite(TIME '12:00:00')"),
    content="ERROR[binder] No function matches the given name and argument types 'isfinite(TIME)'. You might need to add explicit type casts.",
  )
}

///|
/// INSTR: 1-based CODE POINT position, 0 when absent, empty needle at 1, NULL propagates.
/// Oracle-checked against 2.0.1 (instr('äbc','b') is 2, so the count is code points).
test "instr: positions, NULL and arity" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select instr('hello','ll'), instr('hello','z')")),
    content="3|0",
  )
  inspect(
    text_of(run(db, "select instr('',''), instr('abc',''), instr('','a')")),
    content="1|1|0",
  )
  inspect(
    text_of(run(db, "select instr('äbc','b'), instr('aaa','aa')")),
    content="2|1",
  )
  inspect(
    text_of(
      run(db, "select instr(NULL,'a'), instr('a',NULL), typeof(instr('a','b'))"),
    ),
    content="NULL|NULL|BIGINT",
  )
  // 2.0.1 binds instr only for VARCHAR: an INTEGER argument is a binder error, not a cast.
  inspect(error_name(db, "select instr(1, 'a')"), content="binder")
  inspect(error_name(db, "select instr('a')"), content="binder")
}

///|
/// EDITDIST3 is DuckDB's third spelling of the plain Levenshtein distance: oracle-checked that
/// transpositions cost two ('ab'/'ba' is 2, so it is not Damerau) and that it counts code
/// points. It binds exactly two VARCHAR arguments and returns BIGINT.
test "editdist3: plain Levenshtein, NULL and arity" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select editdist3('hallo','hello'), editdist3('ab','ba'), editdist3('kitten','sitting'), editdist3('','abc')",
      ),
    ),
    content="1|2|3|3",
  )
  inspect(
    text_of(
      run(
        db, "select editdist3(NULL,'a'), editdist3('a',NULL), typeof(editdist3('a','b'))",
      ),
    ),
    content="NULL|NULL|BIGINT",
  )
  inspect(error_name(db, "select editdist3('a')"), content="binder")
  inspect(error_name(db, "select editdist3(1, 2)"), content="binder")
}

///|
/// BIT_COUNT counts the one bits of the value's representation at its SOURCE type's width, so a
/// narrow negative counts only its own bits: the corpus pins bit_count(-59::TINYINT) at 4 and
/// bit_count(-517::SMALLINT) at 14, not the 60 and 62 a 64-bit payload would give.
test "bit_count: source-width ones, negatives, result types" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select bit_count(31::tinyint), bit_count(1023::smallint), bit_count(11834119), bit_count(50827156903621017::bigint), bit_count(3141592653589793238462643383279528841::hugeint)",
      ),
    ),
    content="5|10|11|27|67",
  )
  inspect(
    text_of(
      run(
        db, "select bit_count(-59::tinyint), bit_count(-517::smallint), bit_count(-575693), bit_count(-9876543210::bigint), bit_count(-148873535527910577765226390751398592512::hugeint)",
      ),
    ),
    content="4|14|24|49|2",
  )
  inspect(
    text_of(
      run(
        db, "select bit_count(-1::bigint), bit_count(-1::hugeint), bit_count(NULL), typeof(bit_count(5::tinyint)), typeof(bit_count(5::hugeint))",
      ),
    ),
    content="64|128|NULL|TINYINT|SMALLINT",
  )
  // 2.0.1 has no UHUGEINT overload and no implicit cast from a DECIMAL: both are binder errors.
  inspect(error_name(db, "select bit_count(5::uhugeint)"), content="binder")
  inspect(error_name(db, "select bit_count(5.5)"), content="binder")
}

///|
/// XOR over the integer family, with the arithmetic promotion rule. The 128-bit path must
/// normalise back into the signed range: `@big.BigInt` is unbounded, and lxor of two positive
/// values can set bit 127, which would be a positive number where DuckDB has a negative one.
test "xor: promoted type and exact 128-bit result" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select xor(1::HUGEINT, 3::HUGEINT), xor(51290852742897895128414::HUGEINT, 4923847238975289723895239078235::HUGEINT)",
      ),
    ),
    content="2|4923847209683845697897960590341",
  )
  inspect(
    text_of(
      run(
        db, "select xor(-1::tinyint, 1::tinyint), xor(-1::hugeint, 1::hugeint), xor(18446744073709551615::ubigint, 1::ubigint)",
      ),
    ),
    content="-2|-2|18446744073709551614",
  )
  inspect(
    text_of(
      run(
        db, "select typeof(xor(1::tinyint,3::smallint)), typeof(xor(1::integer,3::bigint)), typeof(xor(1,3)), typeof(xor(NULL,NULL)), typeof(xor(NULL, 1::integer))",
      ),
    ),
    content="SMALLINT|BIGINT|INTEGER|BIGINT|INTEGER",
  )
  // 2.0.1 has no UHUGEINT/signed overload and no BOOLEAN overload.
  inspect(
    error_name(db, "select xor(1::integer, 3::uhugeint)"),
    content="binder",
  )
  inspect(error_name(db, "select xor(true, false)"), content="binder")
}

///|
/// MAKE_TIMESTAMP: the one-argument microsecond form and the six-field form. The rules are
/// oracle-checked: fractional seconds round half away from zero, hour 24 and second 60 are
/// legal only while the whole time of day stays within one day, and a bad calendar date is a
/// Conversion error (not NULL).
test "make_timestamp: both forms and the range checks" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select make_timestamp(2024,1,2,3,4,5), make_timestamp(1704164645000000)",
      ),
    ),
    content="2024-01-02 03:04:05|2024-01-02 03:04:05",
  )
  inspect(
    text_of(run(db, "select make_timestamp(2024,1,2,3,4,5.9999999)")),
    content="2024-01-02 03:04:06",
  )
  // 24:00:00 and the leap-second 60 both roll the date forward, exactly as 2.0.1 does.
  inspect(
    text_of(
      run(
        db, "select make_timestamp(2024,1,2,24,0,0), make_timestamp(2024,1,2,23,59,60)",
      ),
    ),
    content="2024-01-03 00:00:00|2024-01-03 00:00:00",
  )
  inspect(
    text_of(run(db, "select make_timestamp(NULL,1,2,3,4,5)")),
    content="NULL",
  )
  inspect(
    error_name(db, "select make_timestamp(2024,13,2,3,4,5)"),
    content="conversion",
  )
  inspect(
    error_name(db, "select make_timestamp(2024,1,2,24,30,0)"),
    content="conversion",
  )
  inspect(
    error_name(db, "select make_timestamp(2024,1,2,3,4,61)"),
    content="conversion",
  )
  inspect(
    error_name(db, "select make_timestamp(2024::hugeint,1,2,3,4,5)"),
    content="binder",
  )
}

///|
/// TRY_STRPTIME answers NULL when the text does not match and TIMESTAMP when it does. The
/// format must be constant (a Binder error otherwise, as in 2.0.1), missing date fields default
/// to 1900-01-01, and a specifier this engine does not implement is refused by name.
test "try_strptime: matching, NULLs and format rules" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select try_strptime('2024-01-02','%Y-%m-%d'), try_strptime('invalid','%Y-%m-%d'), try_strptime('2024-1-2','%Y-%m-%d')",
      ),
    ),
    content="2024-01-02 00:00:00|NULL|2024-01-02 00:00:00",
  )
  inspect(
    text_of(
      run(
        db, "select try_strptime('2024-01-02 03:04:05.123456','%Y-%m-%d %H:%M:%S.%f'), try_strptime('03','%H'), try_strptime('24-01-02','%y-%m-%d')",
      ),
    ),
    content="2024-01-02 03:04:05.123456|1900-01-01 03:00:00|2024-01-02 00:00:00",
  )
  inspect(
    text_of(
      run(
        db, "select try_strptime('2024-13-02','%Y-%m-%d'), try_strptime('2024-01-02 24:00:00','%Y-%m-%d %H:%M:%S'), try_strptime('2024-01-02x','%Y-%m-%d')",
      ),
    ),
    content="NULL|NULL|NULL",
  )
  inspect(
    text_of(
      run(
        db, "select try_strptime(' 2024-01-02 ','%Y-%m-%d'), try_strptime('2024-01-02   03','%Y-%m-%d %H')",
      ),
    ),
    content="2024-01-02 00:00:00|2024-01-02 03:00:00",
  )
  // 2.0.1 supports %j; this engine does not, so it says so instead of answering a wrong day.
  inspect(
    error_name(db, "select try_strptime('2024-002', '%Y-%j')"),
    content="not_supported",
  )
  inspect(error_name(db, "select try_strptime('2024')"), content="binder")
}

///|
/// `constant_or_null(x, y, ...)` answers x when every other argument is non-NULL and NULL
/// otherwise. Its TYPE is x's own type, except that an UNTYPED NULL anywhere in the argument
/// list makes the folded result untyped: measured on 2.0.1, typeof(constant_or_null(true, NULL))
/// is NULL while typeof(constant_or_null(true, NULL::INT)) is BOOLEAN.
test "constant_or_null: untyped NULL argument makes the result untyped" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select typeof(constant_or_null(true, 1)), typeof(constant_or_null(true, NULL::INT))",
      ),
    ),
    content="BOOLEAN|BOOLEAN",
  )
  inspect(
    text_of(run(db, "select typeof(constant_or_null(true, NULL)) = 'NULL'")),
    content="true",
  )
  inspect(
    text_of(
      run(
        db, "select constant_or_null(true, NULL), constant_or_null(1::BIGINT, 2, NULL::VARCHAR)",
      ),
    ),
    content="NULL|NULL",
  )
}
