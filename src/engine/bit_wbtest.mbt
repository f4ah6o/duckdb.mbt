///|
/// BIT: the value type, its text, its casts, its comparison/order, and the functions over it.
/// Every expectation is oracle-checked on DuckDB 2.0.1.
test "bit: text, casts and comparison" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT typeof('0101'::BIT)")), content="BIT")
  inspect(text_of(run(db, "SELECT typeof(NULL::BIT)")), content="BIT")
  inspect(text_of(run(db, "SELECT '0101'::BIT::VARCHAR")), content="0101")
  // The empty VARCHAR is the one-bit zero; the empty BLOB is a conversion error.
  inspect(text_of(run(db, "SELECT ''::BIT::VARCHAR")), content="0")
  inspect(text_of(run(db, "SELECT bit_length(''::BIT)")), content="1")
  inspect(named_arg_category(db, "SELECT '012'::BIT"), content="conversion")
  inspect(named_arg_category(db, "SELECT ''::BLOB::BIT"), content="conversion")
  inspect(
    text_of(run(db, "SELECT TRY_CAST(''::BLOB AS BIT)::VARCHAR")),
    content="NULL",
  )
  // BLOB <-> BIT is eight bits per byte, most significant first.
  inspect(
    text_of(run(db, "SELECT '\\x41'::BLOB::BIT::VARCHAR")),
    content="01000001",
  )
  inspect(
    text_of(run(db, "SELECT '0101'::BIT::BLOB::VARCHAR")),
    content="\\x05",
  )
  // Integer casts use the type's OWN width and two's complement.
  inspect(
    text_of(run(db, "SELECT 5::TINYINT::BIT::VARCHAR")),
    content="00000101",
  )
  inspect(
    text_of(run(db, "SELECT (-1)::TINYINT::BIT::VARCHAR")),
    content="11111111",
  )
  inspect(text_of(run(db, "SELECT '11111111'::BIT::TINYINT")), content="-1")
  inspect(text_of(run(db, "SELECT '1'::BIT::TINYINT")), content="1")
  inspect(
    named_arg_category(db, "SELECT '111111111'::BIT::TINYINT"),
    content="conversion",
  )
  // Equality needs the same LENGTH and the same bits; order is lexicographic with 0 < 1 and a
  // shorter prefix first (oracle: '01' < '1' is true, '1' = '01' is false).
  inspect(text_of(run(db, "SELECT '0101'::BIT = '0101'::BIT")), content="true")
  inspect(text_of(run(db, "SELECT '0101'::BIT < '0110'::BIT")), content="true")
  inspect(text_of(run(db, "SELECT '01'::BIT = '1'::BIT")), content="false")
  inspect(text_of(run(db, "SELECT '01'::BIT < '1'::BIT")), content="true")
  // BIT[] goes through the ordinary list machinery, and TRY_CAST nulls a failed ELEMENT.
  inspect(
    text_of(run(db, "SELECT TRY_CAST([''::BLOB] AS BIT[])::VARCHAR")),
    content="[NULL]",
  )
  // A table stores the value, and a string insert casts through the same rule.
  ignore(run(db, "CREATE TABLE bits(b BIT)"))
  ignore(run(db, "INSERT INTO bits VALUES ('1110101011'), ('0111010101')"))
  inspect(
    text_of(run(db, "SELECT b FROM bits")),
    content="1110101011 ; 0111010101",
  )
}

///|
/// The functions over BIT: bit_count/bit_length answer BIGINT, get_bit reads from the LEFT, and
/// the three bitwise aggregates fold equal-length bitstrings.
test "bit: bit_count, bit_length, get_bit and the bitwise aggregates" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "SELECT bit_count('010110'::BIT), bit_length('010110'::BIT)"),
    ),
    content="3|6",
  )
  inspect(
    text_of(
      run(
        db, "SELECT typeof(bit_count('0101'::BIT)), typeof(bit_length('0101'::BIT))",
      ),
    ),
    content="BIGINT|BIGINT",
  )
  inspect(
    text_of(
      run(db, "SELECT get_bit('010110'::BIT, 0), get_bit('010110'::BIT, 1)"),
    ),
    content="0|1",
  )
  inspect(
    named_arg_category(db, "SELECT get_bit('0101'::BIT, 4)"),
    content="invalid_input",
  )
  inspect(
    text_of(
      run(
        db, "SELECT BIT_AND('0101'::BIT), BIT_OR('0101'::BIT), BIT_XOR('0101'::BIT)",
      ),
    ),
    content="0101|0101|0101",
  )
  ignore(run(db, "CREATE TABLE bx(b BIT)"))
  ignore(run(db, "INSERT INTO bx VALUES ('0101'), ('0110'), (NULL)"))
  inspect(
    text_of(run(db, "SELECT BIT_AND(b), BIT_OR(b), BIT_XOR(b) FROM bx")),
    content="0100|0111|0011",
  )
  inspect(
    named_arg_category(
      db, "SELECT BIT_OR(x) FROM (VALUES ('0101'::BIT), ('00110'::BIT)) t(x)",
    ),
    content="invalid_input",
  )
}

///|
/// bitstring_agg: the default range is the group's observed min/max, an explicit range is
/// honoured, a range longer than INT32_MAX is out of range, and an all-NULL group is NULL.
test "bit: bitstring_agg ranges" {
  let db = Database::new()
  ignore(
    run(
      db, "CREATE TABLE bt AS SELECT v::TINYINT v FROM (VALUES (-100), (5), (100)) x(v)",
    ),
  )
  inspect(
    text_of(
      run(
        db, "SELECT bit_count(bitstring_agg(v)), bit_length(bitstring_agg(v)) FROM bt",
      ),
    ),
    content="3|201",
  )
  inspect(
    text_of(
      run(
        db, "SELECT bit_length(bitstring_agg(v, (-128)::TINYINT, 127::TINYINT)) FROM bt",
      ),
    ),
    content="256",
  )
  inspect(
    text_of(
      run(
        db, "SELECT bitstring_agg(v, 0::BIGINT, 7::BIGINT)::VARCHAR FROM (VALUES (1::BIGINT), (3::BIGINT)) t(v)",
      ),
    ),
    content="01010000",
  )
  inspect(
    text_of(
      run(
        db, "SELECT bitstring_agg(v)::VARCHAR FROM (VALUES (NULL::BIGINT)) t(v)",
      ),
    ),
    content="NULL",
  )
  ignore(
    run(
      db, "CREATE TABLE bb AS SELECT v::BIGINT v FROM (VALUES (-9223372036854775808), (9223372036854775807)) x(v)",
    ),
  )
  inspect(
    named_arg_category(db, "SELECT bitstring_agg(v) FROM bb"),
    content="conversion",
  )
}
