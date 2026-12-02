///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// A local copy of the helper the other engine whitebox tests use: the category is the part of
/// the error contract the differential harness compares.
fn unsigned_run(db : Database, sql : String) -> String {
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
/// The unsigned widths are real logical types: name, range, rendering and the lowercase
/// spellings the corpus uses. Every expected value is DuckDB 2.0.1's, recorded through
/// @duckdb/node-api.
test "unsigned integers: types, aliases and rendering" {
  let db = Database::new()
  inspect(
    unsigned_run(
      db, "select typeof(1::utinyint), typeof(1::usmallint), typeof(1::uinteger), typeof(1::ubigint)",
    ),
    content="UTINYINT | USMALLINT | UINTEGER | UBIGINT",
  )
  // DuckDB's uint8/uint16/uint32/uint64 aliases are the same four types.
  inspect(
    unsigned_run(
      db, "select typeof(1::uint8), typeof(1::uint16), typeof(1::uint32), typeof(1::uint64)",
    ),
    content="UTINYINT | USMALLINT | UINTEGER | UBIGINT",
  )
  inspect(
    unsigned_run(
      db, "select 255::utinyint, 65535::usmallint, 4294967295::uinteger, 18446744073709551615::ubigint",
    ),
    content="255 | 65535 | 4294967295 | 18446744073709551615",
  )
  // UBIGINT keeps its twenty-digit value out of the signed 64-bit range, exactly.
  inspect(
    unsigned_run(db, "select 18446744073709551615::ubigint::varchar"),
    content="18446744073709551615",
  )
  // printf sees the same integer value: UINT8 prints as a hex width-2 value.
  inspect(
    unsigned_run(
      db, "select printf('%x', 255::utinyint), printf('%x', 65535::usmallint), printf('%x', 4294967295::uinteger)",
    ),
    content="ff | ffff | ffffffff",
  )
  inspect(
    unsigned_run(db, "select printf('%d', 18446744073709551615::ubigint)"),
    content="18446744073709551615",
  )
}

///|
/// Casts are exact and range-checked in both directions, never a relabel and never a wrap.
test "unsigned integers: checked casts" {
  let db = Database::new()
  // Into the unsigned widths: a value that does not fit is a conversion error.
  inspect(
    unsigned_run(db, "select 256::usmallint::utinyint"),
    content="ERROR[conversion]",
  )
  inspect(unsigned_run(db, "select 5::usmallint::utinyint"), content="5")
  inspect(
    unsigned_run(db, "select 300::integer::utinyint"),
    content="ERROR[conversion]",
  )
  inspect(
    unsigned_run(db, "select (-1)::integer::ubigint"),
    content="ERROR[conversion]",
  )
  // A floating source rounds half away from zero, which is what 2.0.1 does.
  inspect(
    unsigned_run(db, "select 1.5::utinyint, 2.5::utinyint"),
    content="2 | 3",
  )
  // Out of the unsigned widths: the destination range is checked against the exact value.
  inspect(
    unsigned_run(db, "select 255::utinyint::tinyint"),
    content="ERROR[conversion]",
  )
  inspect(unsigned_run(db, "select 255::utinyint::smallint"), content="255")
  inspect(
    unsigned_run(db, "select 4294967295::uinteger::integer"),
    content="ERROR[conversion]",
  )
  inspect(
    unsigned_run(db, "select 18446744073709551615::ubigint::bigint"),
    content="ERROR[conversion]",
  )
  // The exact conversions keep their value and their type.
  inspect(
    unsigned_run(db, "select 255::utinyint::decimal(5,2)"),
    content="255.00",
  )
  inspect(
    unsigned_run(db, "select 0::ubigint::boolean, 1::utinyint::boolean"),
    content="false | true",
  )
  inspect(
    unsigned_run(db, "select '18446744073709551615'::ubigint::varchar"),
    content="18446744073709551615",
  )
}

///|
/// Arithmetic keeps the unsigned type and is range-checked against it: DuckDB raises an
/// out-of-range error rather than wrapping. Promotions are the oracle's pair by pair.
test "unsigned integers: checked arithmetic and promotion" {
  let db = Database::new()
  inspect(unsigned_run(db, "select 254::utinyint + 1::utinyint"), content="255")
  inspect(
    unsigned_run(db, "select 255::utinyint + 1::utinyint"),
    content="ERROR[invalid_input]",
  )
  inspect(
    unsigned_run(db, "select 1::utinyint - 2::utinyint"),
    content="ERROR[invalid_input]",
  )
  inspect(
    unsigned_run(db, "select 65535::usmallint * 2::usmallint"),
    content="ERROR[invalid_input]",
  )
  inspect(
    unsigned_run(db, "select 4294967295::uinteger + 1::uinteger"),
    content="ERROR[invalid_input]",
  )
  inspect(
    unsigned_run(db, "select 18446744073709551615::ubigint + 1::ubigint"),
    content="ERROR[invalid_input]",
  )
  inspect(
    unsigned_run(
      db, "select 100::utinyint // 7::utinyint, 100::utinyint % 7::utinyint",
    ),
    content="14 | 2",
  )
  inspect(
    unsigned_run(db, "select 18446744073709551615::ubigint % 10::ubigint"),
    content="5",
  )
  // DuckDB's arithmetic promotions for mixed signedness, checked pair by pair.
  inspect(
    unsigned_run(
      db, "select typeof(1::utinyint + 1::utinyint), typeof(1::utinyint + 1::smallint), typeof(1::uinteger + 1::integer), typeof(1::ubigint + 1::bigint)",
    ),
    content="UTINYINT | SMALLINT | BIGINT | HUGEINT",
  )
  // A typed UINT8 value is above TINYINT's range, so the comparison is exact.
  inspect(
    unsigned_run(db, "select 255::utinyint > 127::tinyint"),
    content="true",
  )
  inspect(
    unsigned_run(
      db, "select 18446744073709551615::ubigint > 9223372036854775807::bigint",
    ),
    content="true",
  )
  // Negation leaves the unsigned range; DuckDB reports an out-of-range error, even for zero.
  inspect(
    unsigned_run(db, "select -1::utinyint"),
    content="ERROR[invalid_input]",
  )
}

///|
/// The histogram sentinel of an unsigned type is its maximum, like the signed types'.
test "unsigned integers: histogram sentinel" {
  let db = Database::new()
  inspect(
    unsigned_run(
      db, "select is_histogram_other_bin(255::utinyint), is_histogram_other_bin(65535::usmallint), is_histogram_other_bin(4294967295::uinteger), is_histogram_other_bin(18446744073709551615::ubigint)",
    ),
    content="true | true | true | true",
  )
  inspect(
    unsigned_run(db, "select is_histogram_other_bin(254::utinyint)"),
    content="false",
  )
}
