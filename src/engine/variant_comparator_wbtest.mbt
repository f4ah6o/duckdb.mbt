///|
/// The HASH of a VARIANT, pinned against DuckDB 2.0.1.
///
/// 2.0.1 pushes `variant_comparator` into HASH, so `hash(v)` is `HashBytes` of the variant's
/// byte-comparable encoding. Every expected number below is the oracle's own
/// `SELECT hash(<expr>)` value from `@duckdb/node-api` 2.0.1, so these tests pin the encoding
/// BYTE FOR BYTE (not merely its equality relations): the implementation lives in
/// variant_comparator.mbt.
///
/// The last two tests pin the RELATIONS the corpus asserts: values that compare equal hash
/// equally, values of different variant ranks/labels hash differently, and the same holds with
/// variants nested inside lists, structs and maps.

///|
test "variant hash: one pinned hash per variant rank" {
  let db = Database::new()
  assert_eq(
    text_of(run(db, "SELECT hash(NULL::VARIANT)")),
    "13787848793156543929",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(TRUE::VARIANT)")),
    "9931291025577357766",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(FALSE::VARIANT)")),
    "6945281302092525881",
  )
  // NUMBER: every integer width, DECIMAL and BIGNUM with the same value is one encoding.
  assert_eq(
    text_of(run(db, "SELECT hash(0::INTEGER::VARIANT)")),
    "9538635424358573218",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(1::TINYINT::VARIANT)")),
    "2153693735294362390",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(2::INTEGER::VARIANT)")),
    "2573302234078700782",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-1)::INTEGER::VARIANT)")),
    "16687605918362073588",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(1::BIGINT::VARIANT)")),
    "2153693735294362390",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(1::UINTEGER::VARIANT)")),
    "2153693735294362390",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(1.00::DECIMAL(5,2)::VARIANT)")),
    "2153693735294362390",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(1::BIGNUM::VARIANT)")),
    "2153693735294362390",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(12.34::DECIMAL(4,2)::VARIANT)")),
    "1035596370328488873",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(0.1::DECIMAL(2,1)::VARIANT)")),
    "5145422781474531973",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(100000::INTEGER::VARIANT)")),
    "1255258145449357259",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(9223372036854775807::BIGINT::VARIANT)")),
    "18112639164976689893",
  )
  // REAL: FLOAT and DOUBLE share one rank; ±0 is one key.
  assert_eq(
    text_of(run(db, "SELECT hash(1.0::DOUBLE::VARIANT)")),
    "5134126153892969716",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(1.0::FLOAT::VARIANT)")),
    "5134126153892969716",
  )
  assert_eq(
    text_of(run(db, "SELECT hash((-2.5)::DOUBLE::VARIANT)")),
    "12261546923615030959",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(0.0::DOUBLE::VARIANT)")),
    "4577087216614487451",
  )
  // STRING, BLOB, UUID.
  assert_eq(
    text_of(run(db, "SELECT hash('x'::VARIANT)")),
    "11643911728603471964",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(''::VARIANT)")),
    "13022896684633308145",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('1'::VARIANT)")),
    "2160478499976837013",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('é'::VARIANT)")),
    "400544683841157035",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('ab'::BLOB::VARIANT)")),
    "17758784446589531874",
  )
  assert_eq(
    text_of(
      run(
        db, "SELECT hash('00000000-0000-0000-0000-000000000001'::UUID::VARIANT)",
      ),
    ),
    "11510144861716941387",
  )
  // The temporal ranks and INTERVAL.
  assert_eq(
    text_of(run(db, "SELECT hash('1970-01-02'::DATE::VARIANT)")),
    "7619900749168315638",
  )
  assert_eq(
    text_of(
      run(db, "SELECT hash('1970-01-01 00:00:00.000001'::TIMESTAMP::VARIANT)"),
    ),
    "2892510936241000441",
  )
  assert_eq(
    text_of(
      run(
        db, "SELECT hash('1970-01-01 00:00:00.000001+00'::TIMESTAMPTZ::VARIANT)",
      ),
    ),
    "17944663142643854053",
  )
  assert_eq(
    text_of(run(db, "SELECT hash('00:00:00.000001'::TIME::VARIANT)")),
    "15569823676315375931",
  )
  assert_eq(
    text_of(
      run(db, "SELECT hash('1 month 1 day 1 microsecond'::INTERVAL::VARIANT)"),
    ),
    "16292046501995348639",
  )
}

///|
test "variant hash: nested containers and several arguments" {
  let db = Database::new()
  assert_eq(
    text_of(run(db, "SELECT hash([1,2]::VARIANT)")),
    "18291691156519579065",
  )
  assert_eq(
    text_of(run(db, "SELECT hash([NULL]::VARIANT)")),
    "18320910511923653309",
  )
  assert_eq(
    text_of(run(db, "SELECT hash([[1],[2,3]]::VARIANT)")),
    "15520832087956055341",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'a':1}::VARIANT)")),
    "8511944917803902266",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'b':2,'a':1}::VARIANT)")),
    "438247630754848061",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'a':NULL}::VARIANT)")),
    "5618429267026671072",
  )
  assert_eq(
    text_of(run(db, "SELECT hash({'a':{'b':[1,2]}}::VARIANT)")),
    "10662720233127604828",
  )
  // A STRUCT with a VARIANT field hashes the field by the variant rule; the whole struct then
  // folds with CombineHashScalar, exactly as any other struct.
  assert_eq(
    text_of(run(db, "SELECT hash({'a': 1::TINYINT::VARIANT, 'b': 'x'})")),
    "4400587658147179246",
  )
  // A variant of a struct.
  assert_eq(
    text_of(
      run(db, "SELECT hash({'a': 1::TINYINT, 'b': [2::SMALLINT]}::VARIANT)"),
    ),
    "151614777591642722",
  )
  // Several arguments fold left; a variant argument contributes its own hash.
  assert_eq(
    text_of(run(db, "SELECT hash(1::TINYINT::VARIANT, 'x')")),
    "4400587658147179246",
  )
  assert_eq(
    text_of(run(db, "SELECT hash(0, 'x', 1::TINYINT::VARIANT)")),
    "1054239256292297499",
  )
}

///|
test "variant hash: the corpus's comparison-key relations" {
  let db = Database::new()
  assert_eq(
    text_of(
      run(
        db, "CREATE TABLE vals AS SELECT * FROM (VALUES (1::TINYINT::VARIANT, 'i8'), (1::BIGINT::VARIANT, 'i64'), (1::UINTEGER::VARIANT, 'u32'), (1.00::DECIMAL(5,2)::VARIANT, 'dec'), (1::BIGNUM::VARIANT, 'bignum'), (1.0::DOUBLE::VARIANT, 'dbl'), (1.0::FLOAT::VARIANT, 'flt'), (2::INTEGER::VARIANT, 'two'), ('1'::VARIANT, 'str')) t(v, label)",
      ),
    ),
    "",
  )
  // The equality classes are {integers, decimal, bignum}, {float, double}, {'1'}, {2}.
  assert_eq(
    text_of(run(db, "SELECT count(*) FROM vals a JOIN vals b ON a.v = b.v")),
    "31",
  )
  assert_eq(
    text_of(
      run(
        db, "SELECT count(*) FROM vals a JOIN vals b ON a.v = b.v WHERE hash(a.v) <> hash(b.v)",
      ),
    ),
    "0",
  )
  assert_eq(
    text_of(
      run(
        db, "SELECT count(*) FROM vals a JOIN vals b ON hash(a.v) = hash(b.v) WHERE a.v <> b.v",
      ),
    ),
    "0",
  )
  assert_eq(
    text_of(
      run(
        db, "SELECT count(DISTINCT v), count(DISTINCT hash(v)), count(DISTINCT hash(v, label = 'two')) FROM vals",
      ),
    ),
    "4|4|4",
  )
  assert_eq(
    text_of(
      run(
        db, "SELECT list(label ORDER BY label), count(*) FROM vals GROUP BY hash(v) ORDER BY ALL",
      ),
    ),
    "[bignum, dec, i64, i8, u32]|5 ; [dbl, flt]|2 ; [str]|1 ; [two]|1",
  )
}

///|
test "variant hash: equal variants hash equally and different ones do not" {
  let db = Database::new()
  // One NUMBER encoding across integer widths, DECIMAL and BIGNUM.
  assert_eq(
    text_of(
      run(
        db, "SELECT hash(1::TINYINT::VARIANT) = hash(1::BIGINT::VARIANT), hash(1::UINTEGER::VARIANT) = hash(1.00::DECIMAL(5,2)::VARIANT), hash(1::INTEGER::VARIANT) = hash(1::BIGNUM::VARIANT)",
      ),
    ),
    "true|true|true",
  )
  // FLOAT and DOUBLE share the REAL rank; a REAL and a NUMBER do not.
  assert_eq(
    text_of(
      run(
        db, "SELECT hash(1.0::FLOAT::VARIANT) = hash(1.0::DOUBLE::VARIANT), hash(1::VARIANT) = hash(1.0::DOUBLE::VARIANT), hash('1'::VARIANT) = hash(1::VARIANT)",
      ),
    ),
    "true|false|false",
  )
  // Distinct labels of one object differ, and key order does not matter.
  assert_eq(
    text_of(
      run(
        db, "SELECT hash({'a': 1}::VARIANT) = hash({'a': 2}::VARIANT), hash({'a': 1, 'b': 2}::VARIANT) = hash({'b': 2, 'a': 1}::VARIANT)",
      ),
    ),
    "false|true",
  )
  // NULL is the NULL hash, and a nested NULL variant is the nested-null key.
  assert_eq(
    text_of(
      run(
        db, "SELECT hash(NULL::VARIANT) = hash(NULL), hash({'a': NULL::VARIANT}) = hash({'a': NULL::INTEGER})",
      ),
    ),
    "true|true",
  )
  // The same relations hold when the variant is nested inside LIST, STRUCT, TUPLE and ARRAY.
  assert_eq(
    text_of(
      run(
        db, "SELECT hash([1::TINYINT::VARIANT]) = hash([1::BIGINT::VARIANT]), hash({'a': 1::TINYINT::VARIANT}) = hash({'a': 1::BIGINT::VARIANT}), hash((1::TINYINT::VARIANT, 'x')) = hash((1::BIGINT::VARIANT, 'x'))",
      ),
    ),
    "true|true|true",
  )
  // A MAP is the exception: 2.0.1 hashes a variant inside a MAP by its physical representation
  // instead of pushing variant_comparator into it, so the maps compare EQUAL while their hashes
  // differ (measured: MAP {'k': 1::TINYINT::VARIANT} and MAP {'k': 1::BIGINT::VARIANT} hash to
  // 16142597579826029915 and 2259590311795617511). That representation is not modelled here, so
  // a variant under a MAP is refused by name rather than answered with a different hash.
  match db.execute("SELECT hash(MAP {'k': 1::TINYINT::VARIANT})") {
    Err(NotSupported(feature~, ..)) =>
      assert_eq(feature, "scalar function: hash over a MAP with a VARIANT")
    _ => fail("expected hash over a VARIANT under a MAP to be refused by name")
  }
  // Variant elements inside a list of variants keep the same classes.
  assert_eq(
    text_of(
      run(
        db, "SELECT hash([1::TINYINT::VARIANT, NULL]) = hash([1.00::DECIMAL(5,2)::VARIANT, NULL]), hash([1::UINTEGER::VARIANT, 2::INTEGER::VARIANT]::VARIANT[2]) = hash([1::BIGNUM::VARIANT, 2.0::DECIMAL(3,1)::VARIANT]::VARIANT[2])",
      ),
    ),
    "true|true",
  )
  // Every variant rank differs, so the GROUP BY/JOIN keys cannot collide across ranks.
  assert_eq(
    text_of(
      run(
        db, "SELECT count(DISTINCT hash(x)) FROM (VALUES (TRUE::VARIANT), (1::VARIANT), (1.0::DOUBLE::VARIANT), ('1'::VARIANT), ('\\x01'::BLOB::VARIANT), (DATE '2020-01-01'::VARIANT), ([1]::VARIANT), ({'a': 1}::VARIANT)) t(x)",
      ),
    ),
    "8",
  )
}
