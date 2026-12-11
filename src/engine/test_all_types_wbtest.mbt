///|
/// The `test_all_types()` fixture's shape, pinned against the pinned 2.0.1 oracle.

///|
/// `test_all_types()`: the fixture's own shape and cells, pinned against the 2.0.1 oracle.
test "test_all_types exposes the fixture's 59 columns and three rows" {
  let db = Database::new()
  let read = fn(sql) {
    match db.execute(sql) {
      Ok(output) => text_of(output)
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  inspect(read("SELECT count(*) FROM test_all_types()"), content="3")
  // The first row is every type's minimum, the second its maximum, the third NULL.
  inspect(
    read("SELECT bool, tinyint, int, bigint FROM test_all_types()"),
    content="false|-128|-2147483648|-9223372036854775808 ; true|127|2147483647|9223372036854775807 ; NULL|NULL|NULL|NULL",
  )
  inspect(
    read(
      "SELECT hugeint::VARCHAR FROM test_all_types() WHERE tinyint IS NOT NULL",
    ),
    content="-170141183460469231731687303715884105728 ; 170141183460469231731687303715884105727",
  )
  // The UNION column is materialised by SELECT * / CTAS; its SQL-level type syntax and the
  // union_value/union_extract functions are still unimplemented (a named backlog item).
  inspect(
    read(
      "CREATE TABLE all_types AS SELECT * FROM test_all_types(); SELECT count(*) FROM all_types",
    ),
    content="3",
  )
  // The BIT and UUID columns, whose values the fixture pins exactly.
  inspect(
    read(
      "SELECT bit::VARCHAR, uuid::VARCHAR FROM test_all_types() WHERE tinyint IS NOT NULL",
    ),
    content="0010001001011100010101011010111|00000000-0000-0000-0000-000000000000 ; 10101|ffffffff-ffff-ffff-ffff-ffffffffffff",
  )
  // The enum columns carry their full label lists (300 and 70000 labels).
  inspect(
    read(
      "SELECT small_enum::VARCHAR, medium_enum::VARCHAR FROM test_all_types() WHERE tinyint IS NOT NULL",
    ),
    content="DUCK_DUCK_ENUM|enum_0 ; GOOSE|enum_299",
  )
  // A cast the oracle rejects stays a real error rather than a refusal.
  inspect(
    read("SELECT bool::bignum FROM test_all_types() LIMIT 1"),
    content="ERROR[conversion] Unimplemented type for cast (BOOLEAN -> BIGNUM)",
  )
  // The widened BIGNUM cells are DuckDB's minimum and maximum: a 20 201 779-digit magnitude
  // (8 388 607 data bytes of 0xFF). Rendering one here would allocate ~20 MB per cell, so the
  // pinned facts are the fixture's shape and the corpus's own +-1 steps, which overflow exactly
  // because the magnitude sits AT the byte bound.
  inspect(
    read(
      "SELECT count(*), typeof(bignum) FROM test_all_types(use_large_bignum := true)",
    ),
    content="3|BIGNUM",
  )
  inspect(
    read(
      "SELECT bignum + '-1'::BIGNUM FROM test_all_types(use_large_bignum := true) LIMIT 1",
    ),
    content="ERROR[invalid_input] Underflow in Bignum Operation. A Bignum can hold max 8388607 data bytes. Current bignum has 8388608 bytes.",
  )
  inspect(
    read(
      "SELECT bignum + '1'::BIGNUM FROM test_all_types(use_large_bignum := true) LIMIT 1 OFFSET 1",
    ),
    content="ERROR[invalid_input] Overflow in Bignum Operation. A Bignum can hold max 8388607 data bytes. Current bignum has 8388608 bytes.",
  )
}
