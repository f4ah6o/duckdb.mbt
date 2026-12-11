///|
/// HASH, pinned against the DuckDB 2.0.1 oracle. Every expected UBIGINT below is the oracle's
/// own output; the implementation is reproduced from the pinned source in hash_value.mbt.
///

///|
test "hash: scalar widths and NULL" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash(NULL)")), "13787848793156543929")
  assert_eq(
    text_of(run(db, "SELECT hash(NULL::BIGINT)")),
    "13787848793156543929",
  )
  assert_eq(text_of(run(db, "SELECT hash(0::TINYINT)")), "0")
  assert_eq(text_of(run(db, "SELECT hash(1::TINYINT)")), "4717996019076358352")
  assert_eq(
    text_of(run(db, "SELECT hash((-1)::TINYINT)")),
    "4739667815145166545",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1)::SMALLINT)")),
    "4739667815145166545",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1)::INTEGER)")),
    "4739667815145166545",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1)::BIGINT)")),
    "4939931809569846361",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(255::UTINYINT)")),
    "13381090676719377747",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(65535::USMALLINT)")),
    "13561907019131552432",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(4294967295::UINTEGER)")),
    "4739667815145166545",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(18446744073709551615::UBIGINT)")),
    "4939931809569846361",
  )
  assert_eq(text_of(run(db, "SELECT hash(TRUE)")), "4717996019076358352")
  assert_eq(text_of(run(db, "SELECT hash(FALSE)")), "0")
}

///|
test "hash: HUGEINT and UHUGEINT are the XOR of the two halves" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash(1::HUGEINT)")), "4717996019076358352")
  // Both halves of -1 are all ones, so their hashes XOR to zero.
  assert_eq(text_of(run(db, "SELECT hash((-1)::HUGEINT)")), "0")
  assert_eq(
    text_of(
      run(db, "SELECT hash(170141183460469231731687303715884105727::HUGEINT)"),
    ),
    "17464040461585920464",
  )
  assert_eq(text_of(run(db, "SELECT hash(1::UHUGEINT)")), "4717996019076358352")
  assert_eq(
    text_of(
      run(db, "SELECT hash(340282366920938463463374607431768211455::UHUGEINT)"),
    ),
    "0",
  )
  assert_eq(
    text_of(
      run(db, "SELECT hash('00000000-0000-0000-0000-000000000001'::UUID)"),
    ),
    "3692349012117518599",
  )
}

///|
test "hash: FLOAT and DOUBLE canonicalise zero and NaN" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash(1.5::FLOAT)")), "877323241837685928")
  assert_eq(text_of(run(db, "SELECT hash(1.5::DOUBLE)")), "1706605666616485939")
  assert_eq(text_of(run(db, "SELECT hash((-0.0)::FLOAT)")), "0")
  assert_eq(text_of(run(db, "SELECT hash((-0.0)::DOUBLE)")), "0")
  assert_eq(
    text_of(run(db, "SELECT hash('nan'::DOUBLE)")),
    "9170934016072976158",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('nan'::FLOAT)")),
    "9347582828546182512",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('inf'::FLOAT)")),
    "1754646483675371856",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('-inf'::FLOAT)")),
    "11319960982588529781",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('inf'::DOUBLE)")),
    "7827579316965298785",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('-inf'::DOUBLE)")),
    "4309491941538005919",
  )
}

///|
test "hash: VARCHAR inline and HashBytes paths" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash('')")), "5104928228550385088")
  assert_eq(text_of(run(db, "SELECT hash('a')")), "12561829011207016135")
  assert_eq(text_of(run(db, "SELECT hash('abc')")), "1924864467101078684")
  assert_eq(text_of(run(db, "SELECT hash('TGTA')")), "2473061308111828075")
  assert_eq(text_of(run(db, "SELECT hash('ABCDEFGH')")), "7448595687390291381")
  assert_eq(
    text_of(run(db, "SELECT hash('ABCDEFGHI')")),
    "13149830893049409361",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('abcdefghijkl')")),
    "5942002808662391075",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('abcdefghijklm')")),
    "16634264210265291266",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('abcdefghijklmnopqrstuvwx')")),
    "4064515402997524727",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('0123456789ab')")),
    "2494618253635021332",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('0123456789abc')")),
    "13963682701155405597",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('0123456789abcdef')")),
    "9225108017397213518",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('0123456789abcdefg')")),
    "7756446128015861290",
  )
}

///|
test "hash: DECIMAL hashes the unscaled integer at the precision's physical width" {
  let db = Database::new()
  assert_eq(
    text_of(run(db, "SELECT hash(1.23::DECIMAL(5,2))")),
    "18117611586692784791",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(1.23::DECIMAL(38,2))")),
    "18117611586692784791",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1.23)::DECIMAL(3,2))")),
    "5541414620033217134",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1.23)::DECIMAL(9,2))")),
    "5541414620033217134",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1.23)::DECIMAL(10,2))")),
    "14890405238464982994",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1.23)::DECIMAL(18,2))")),
    "14890405238464982994",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1.23)::DECIMAL(19,2))")),
    "9956176080446561163",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1.23)::DECIMAL(38,2))")),
    "9956176080446561163",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(123.456::DECIMAL(38,3))")),
    "4503191581844798335",
  )
}

///|
test "hash: DATE, TIMESTAMP, TIME, TIMETZ" {
  let db = Database::new()
  assert_eq(
    text_of(run(db, "SELECT hash(DATE '2022-02-12')")),
    "12377411435774513606",
  )
  assert_eq(text_of(run(db, "SELECT hash(DATE '1970-01-01')")), "0")
  assert_eq(
    text_of(run(db, "SELECT hash(DATE '1969-12-31')")),
    "4739667815145166545",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(TIMESTAMP '2022-02-12 12:34:56.789012')")),
    "6795922484182260010",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(TIMESTAMP_S '2022-02-12 12:34:56')")),
    "12144156616055386683",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(TIMESTAMP_MS '2022-02-12 12:34:56.789')")),
    "16770237142899058920",
  )
  assert_eq(
    text_of(
      run(db, "SELECT hash(TIMESTAMP_NS '2022-02-12 12:34:56.789012345')"),
    ),
    "17248749867033414057",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(TIMESTAMPTZ '2022-02-12 12:34:56+01')")),
    "17028115182718308213",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(TIME '12:34:56.789012')")),
    "13945633247287437830",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(TIME_NS '12:34:56.789012345')")),
    "1566154783262859043",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('12:34:56+01'::TIMETZ)")),
    "8398065135405434770",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('12:00:00+01'::TIMETZ)")),
    "6264095522816923064",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('11:00:00+00'::TIMETZ)")),
    "11523510994139077602",
  )
}

///|
test "hash: INTERVAL hashes its normalised fields" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash(INTERVAL '0 seconds')")), "0")
  // 1 month and 30 days normalise to the same (months, days, micros) triple.
  assert_eq(
    text_of(run(db, "SELECT hash(INTERVAL '1 month')")),
    "4717996019076358352",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(INTERVAL '30 days')")),
    "4717996019076358352",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(INTERVAL '-1 month')")),
    "4939931809569846361",
  )
  assert_eq(
    text_of(
      run(db, "SELECT hash(INTERVAL '1 day 2 hours 3 minutes 4.5 seconds')"),
    ),
    "13176063385135665856",
  )
  assert_eq(
    text_of(
      run(db, "SELECT hash(INTERVAL '1 year 2 months 3 days 4 microseconds')"),
    ),
    "2985333655031505678",
  )
}

///|
test "hash: BIT expands to its byte-comparable form" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash('0101'::BIT)")), "6078498433867677976")
  assert_eq(text_of(run(db, "SELECT hash(''::BIT)")), "15543522132839441718")
  assert_eq(text_of(run(db, "SELECT hash(NULL::BIT)")), "13787848793156543929")
  assert_eq(
    text_of(run(db, "SELECT hash('0101'::BIT, '0110'::BIT)")),
    "17120382496808157869",
  )
}

///|
test "hash: LIST, ARRAY, STRUCT, TUPLE and MAP fold their children" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash([1])")), "4717996019076358352")
  assert_eq(text_of(run(db, "SELECT hash([1, 2])")), "6530802887144669425")
  assert_eq(text_of(run(db, "SELECT hash([1, 2, 3])")), "12722334483198565868")
  assert_eq(
    text_of(run(db, "SELECT hash([1, 2, 3, 4, 5])")),
    "6649915151332802727",
  )
  assert_eq(
    text_of(run(db, "SELECT hash([]::INTEGER[])")),
    "13787848793156543929",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(NULL::INTEGER[])")),
    "13787848793156543929",
  )
  assert_eq(text_of(run(db, "SELECT hash([1, NULL])")), "17970267147294058266")
  assert_eq(text_of(run(db, "SELECT hash([NULL])")), "13787848793156543929")
  assert_eq(text_of(run(db, "SELECT hash(['TGTA'])")), "2473061308111828075")
  assert_eq(
    text_of(run(db, "SELECT hash([1, 2]::INTEGER[2])")),
    "6530802887144669425",
  )
  assert_eq(
    text_of(run(db, "SELECT hash([NULL, 1]::INTEGER[2])")),
    "188980735975220076",
  )
  assert_eq(
    text_of(run(db, "SELECT hash([1, NULL]::INTEGER[2])")),
    "17970267147294058266",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'i': 5, 's': 'string'})")),
    "312378390946197788",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'i': -2, 's': NULL})")),
    "13311620765177879553",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'i': NULL, 's': 'not null'})")),
    "12187543307399756733",
  )
  // A NULL struct hashes as a struct of NULL fields, not as the NULL hash.
  assert_eq(
    text_of(run(db, "SELECT hash({'i': NULL, 's': NULL})")),
    "18212156630472451589",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(NULL::STRUCT(i INTEGER, s VARCHAR))")),
    "18212156630472451589",
  )
  assert_eq(text_of(run(db, "SELECT hash(ROW(1, 2))")), "6530802887144669425")
  assert_eq(
    text_of(
      run(db, "SELECT hash({'a': 1, 'b': 2}::STRUCT(a INTEGER, b INTEGER))"),
    ),
    "6530802887144669425",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(MAP([1], ['TGTA']))")),
    "7235425910004250312",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(MAP([1, 2], ['CGGT', 'CCTC']))")),
    "1011047862598495049",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(MAP([]::INTEGER[], []::VARCHAR[]))")),
    "13787848793156543929",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(MAP([1, 2, 3], ['TCTA', NULL, 'CGGT']))")),
    "6001596667924474868",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(MAP([1, 2], ['a', NULL]))")),
    "85356575940317632",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'x': [{'l4': [52, 53]}, {'l4': [54, 55]}]})")),
    "14225696893928945203",
  )
}

///|
test "hash: several arguments fold with CombineHashScalar" {
  let db = Database::new()
  assert_eq(text_of(run(db, "SELECT hash(1, 2)")), "6530802887144669425")
  assert_eq(text_of(run(db, "SELECT hash(1, 2, 3)")), "12722334483198565868")
  assert_eq(text_of(run(db, "SELECT hash(NULL, NULL)")), "18212156630472451589")
  assert_eq(
    text_of(run(db, "SELECT hash(0, 'x', 1::TINYINT)")),
    "5925519331309357277",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(0, 'x', 1::BIGINT)")),
    "5925519331309357277",
  )
}

///|
test "hash: refusals are by name, and zero arguments is a binder error" {
  let db = Database::new()
  let feature_of = fn(sql : String) -> String raise EngineError {
    match db.execute(sql) {
      Ok(_) =>
        raise EngineError::Internal(message="expected a refusal for " + sql)
      Err(NotSupported(feature~, ..)) => feature
      Err(error) =>
        raise EngineError::Internal(
          message=sql + " failed as " + error.category().name(),
        )
    }
  }
  assert_eq(
    feature_of("SELECT hash(1::BIGNUM)"),
    "scalar function: hash over BIGNUM",
  )
  // VARIANT is no longer refused: 2.0.1 pushes variant_comparator into HASH, and
  // variant_comparator.mbt reproduces that encoding (see variant_comparator_wbtest.mbt).
  assert_eq(
    feature_of("SELECT hash({'a': NULL::BIGNUM})"),
    "scalar function: hash over BIGNUM",
  )
  // A collated argument is no longer refused: 2.0.1 pushes the collation into HASH and hashes
  // the NORMALISED text, which is what the binder rewrites the argument to (see
  // collation_normalised_for_hash); the measured equalities are asserted in
  // collation_wbtest.mbt.
  assert_eq(named_arg_category(db, "SELECT hash()"), "binder")
}

///|
/// A `COLLATE` inside HASH's argument is pushed into the hash: 2.0.1 hashes the NORMALISED
/// text, which is why `hash('A' COLLATE NOCASE) = hash('a' COLLATE NOCASE)` and the struct form
/// are true while `hash('A' COLLATE NOCASE) = hash('A')` is false. The binder rewrites the
/// argument to its normalised form, and the rewrite reaches a STRUCT/LIST literal's fields since
/// the collation travels with the field value.
test "hash pushes a COLLATE into its argument" {
  let db = Database::new()
  assert_eq(
    text_of(
      run(
        db, "SELECT hash('A' COLLATE NOCASE) = hash('a' COLLATE NOCASE), hash('é' COLLATE NOACCENT) = hash('e' COLLATE NOACCENT), hash({'s': 'A' COLLATE NOCASE}) = hash({'s': 'a' COLLATE NOCASE}), hash('A' COLLATE NOCASE) = hash('b' COLLATE NOCASE)",
      ),
    ),
    "true|true|true|false",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('A' COLLATE NOCASE) = hash('A')")),
    "false",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('A' COLLATE NOCASE) = hash(lower('A'))")),
    "true",
  )
  assert_eq(
    text_of(
      run(db, "SELECT hash(['A' COLLATE NOCASE]) = hash(['a' COLLATE NOCASE])"),
    ),
    "true",
  )
  assert_eq(
    text_of(
      run(
        db, "SELECT hash('A' || 'b' COLLATE NOCASE) = hash('a' || 'b' COLLATE NOCASE)",
      ),
    ),
    "true",
  )
}
