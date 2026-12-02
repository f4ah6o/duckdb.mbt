///|
/// Flatten a query result into canonical text rows, with NULL spelled out.
///
/// Local to this file: a `_wbtest.mbt` file shares the package namespace, so the helpers here
/// carry a UUID prefix instead of shadowing the ones in exec_wbtest.mbt.
fn uuid_rows(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_canonical_string())
      }
      rows.push(cells.join("|"))
    }
  }
  rows.join(" ; ")
}

///|
fn uuid_run(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(output) => uuid_rows(output)
    Err(error) => fail("unexpected error for '" + sql + "': " + error.message())
  }
}

///|
fn uuid_fail(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(output) =>
      fail("expected an error for '" + sql + "', got: " + uuid_rows(output))
    Err(error) => error.category().name() + "|" + error.message()
  }
}

///|
/// Rendering is the canonical lowercase 8-4-4-4-12 text, never the decimal 128-bit number.
/// Every expected string below is the pinned 2.0.1 oracle's answer for the same SELECT.
test "uuid renders canonically and types as UUID" {
  let db = Database::new()
  inspect(
    uuid_run(db, "select '00112233-4455-6677-8899-aabbccddeeff'::uuid"),
    content="00112233-4455-6677-8899-aabbccddeeff",
  )
  inspect(
    uuid_run(db, "select '00000000-0000-0000-0000-000000000000'::uuid"),
    content="00000000-0000-0000-0000-000000000000",
  )
  inspect(
    uuid_run(db, "select 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid"),
    content="ffffffff-ffff-ffff-ffff-ffffffffffff",
  )
  inspect(
    uuid_run(db, "select typeof('00112233-4455-6677-8899-aabbccddeeff'::uuid)"),
    content="UUID",
  )
  // The GUID alias is DuckDB's own spelling of the same type.
  inspect(
    uuid_run(db, "select typeof('00112233-4455-6677-8899-aabbccddeeff'::guid)"),
    content="UUID",
  )
}

///|
/// All three measured spellings parse: canonical, braced, and bare 32 hex digits. Hyphens are
/// skipped anywhere inside the body and hex digits are case-insensitive; measured on 2.0.1,
/// `'0011223344556-677-8899-aabbccddeeff'::UUID` is accepted too.
test "uuid parses every spelling the oracle accepts" {
  let db = Database::new()
  let canonical = "00112233-4455-6677-8899-aabbccddeeff"
  inspect(
    uuid_run(db, "select '00112233445566778899aabbccddeeff'::uuid"),
    content=canonical,
  )
  inspect(
    uuid_run(db, "select '{00112233-4455-6677-8899-aabbccddeeff}'::uuid"),
    content=canonical,
  )
  inspect(
    uuid_run(db, "select '{00112233445566778899aabbccddeeff}'::uuid"),
    content=canonical,
  )
  inspect(
    uuid_run(db, "select '00112233-4455-6677-8899-AABBCCDDEEFF'::uuid"),
    content=canonical,
  )
  inspect(
    uuid_run(db, "select '0011223344556-677-8899-aabbccddeeff'::uuid"),
    content=canonical,
  )
}

///|
/// The bit cast is the identity on the NATURAL 128-bit value, which is what `UUID::UHUGEINT`
/// returns on 2.0.1 (the all-ones UUID is 2^128-1, not a sign-flipped number).
test "uuid bit casts to and from uhugeint exactly" {
  let db = Database::new()
  inspect(
    uuid_run(
      db, "select '00000000-0000-0000-0000-000000000000'::uuid::uhugeint",
    ),
    content="0",
  )
  inspect(
    uuid_run(
      db, "select 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid::uhugeint",
    ),
    content="340282366920938463463374607431768211455",
  )
  // 0x00112233... as an unsigned 128-bit integer.
  inspect(
    uuid_run(
      db, "select '00112233-4455-6677-8899-aabbccddeeff'::uuid::uhugeint",
    ),
    content="88962710306127702866241727433142015",
  )
  inspect(
    uuid_run(db, "select 123456789::uhugeint::uuid"),
    content="00000000-0000-0000-0000-0000075bcd15",
  )
  inspect(
    uuid_run(
      db, "select 340282366920938463463374607431768211455::uhugeint::uuid::uhugeint",
    ),
    content="340282366920938463463374607431768211455",
  )
  // NULL of either type stays NULL through the cast, in both directions.
  inspect(uuid_run(db, "select null::uuid::uhugeint"), content="NULL")
  inspect(uuid_run(db, "select null::uhugeint::uuid"), content="NULL")
}

///|
/// An invalid string is a CONVERSION failure for CAST and NULL for TRY_CAST, which is the
/// distinction the corpus step `try_cast(try_cast(...))` depends on.
test "uuid text conversion fails as a conversion and try_cast answers null" {
  let db = Database::new()
  inspect(
    uuid_fail(db, "select 'zz'::uuid"),
    content="conversion|Could not convert string 'zz' to UUID",
  )
  inspect(
    uuid_fail(db, "select ''::uuid"),
    content="conversion|Could not convert string '' to UUID",
  )
  inspect(
    uuid_fail(db, "select '{0011}2233445566778899aabbccddeeff'::uuid"),
    content="conversion|Could not convert string '{0011}2233445566778899aabbccddeeff' to UUID",
  )
  // A wrong digit count is refused, never zero-padded into a different identifier.
  inspect(
    uuid_fail(db, "select '00112233445566778899aabbccddee'::uuid"),
    content="conversion|Could not convert string '00112233445566778899aabbccddee' to UUID",
  )
  inspect(uuid_run(db, "select try_cast('zz' as uuid)"), content="NULL")
  inspect(
    uuid_run(
      db, "select try_cast(try_cast('12345678-1234-5678-1234-567812345678'::uuid as uhugeint) as uuid)",
    ),
    content="12345678-1234-5678-1234-567812345678",
  )
}

///|
/// UUID is not a number. Every other conversion is DuckDB's own CONVERSION error whose wording
/// is part of the observable answer, and it must NOT be a NotSupported refusal: the corpus has
/// two `statement error` steps for exactly these casts.
test "cast between uuid and the integer types is the oracle conversion error" {
  let db = Database::new()
  inspect(
    uuid_fail(
      db, "select '00000000-0000-0000-0000-000000000000'::uuid::hugeint",
    ),
    content="conversion|Unimplemented type for cast (UUID -> HUGEINT)",
  )
  inspect(
    uuid_fail(db, "select 0::hugeint::uuid"),
    content="conversion|Unimplemented type for cast (HUGEINT -> UUID)",
  )
  inspect(
    uuid_fail(db, "select 1::uuid"),
    content="conversion|Unimplemented type for cast (INTEGER -> UUID)",
  )
  inspect(
    uuid_fail(db, "select 5::ubigint::uuid"),
    content="conversion|Unimplemented type for cast (UBIGINT -> UUID)",
  )
  inspect(
    uuid_fail(
      db, "select '550e8400-e29b-41d4-a716-446655440000'::uuid::ubigint",
    ),
    content="conversion|Unimplemented type for cast (UUID -> UBIGINT)",
  )
  inspect(
    uuid_fail(db, "select '550e8400-e29b-41d4-a716-446655440000'::uuid::double"),
    content="conversion|Unimplemented type for cast (UUID -> DOUBLE)",
  )
  inspect(
    uuid_fail(db, "select '550e8400-e29b-41d4-a716-446655440000'::uuid::bignum"),
    content="conversion|Unimplemented type for cast (UUID -> BIGNUM)",
  )
  // TRY_CAST suppresses a CONVERSION failure, so it answers NULL here instead of the refusal.
  inspect(uuid_run(db, "select try_cast(1 as uuid)"), content="NULL")
}

///|
/// UUID to BLOB is a real conversion in DuckDB (the 16 big-endian bytes), so it is refused by
/// NAME rather than dressed as the oracle's conversion error. Answering the bytes without
/// DuckDB's blob display rules would be a plausible wrong rendering.
test "cast from uuid to blob is refused by name" {
  let db = Database::new()
  match
    db.execute("select '550e8400-e29b-41d4-a716-446655440000'::uuid::blob") {
    Ok(_) => fail("expected a refusal for UUID::BLOB")
    Err(error) => {
      inspect(error.category().name(), content="not_supported")
      inspect(
        error.message(),
        content="CAST from UUID to BLOB is not supported: DuckDB returns the 16 bytes of the identifier; BLOB construction from a 128-bit value is not implemented",
      )
    }
  }
}

///|
/// Ordering is the natural unsigned 128-bit order, measured on 2.0.1: 80000000-... sorts AFTER
/// 7fffffff-.... NULL sorts last ascending, as everywhere else in the engine, and the oracle
/// agrees. MIN/MAX, DISTINCT, GROUP BY and IS DISTINCT FROM use the same exact payload.
test "uuid compares and orders exactly, with the oracle placement of NULL" {
  let db = Database::new()
  inspect(
    uuid_run(
      db, "select '00000000-0000-0000-0000-000000000001'::uuid < '80000000-0000-0000-0000-000000000000'::uuid",
    ),
    content="true",
  )
  inspect(
    uuid_run(
      db, "select '550e8400-e29b-41d4-a716-446655440000'::uuid = '550e8400-e29b-41d4-a716-446655440000'::uuid",
    ),
    content="true",
  )
  inspect(
    uuid_run(
      db, "select v from (values ('80000000-0000-0000-0000-000000000000'::uuid), ('00000000-0000-0000-0000-000000000001'::uuid), (NULL), ('7fffffff-ffff-ffff-ffff-ffffffffffff'::uuid)) t(v) order by v",
    ),
    content="00000000-0000-0000-0000-000000000001 ; 7fffffff-ffff-ffff-ffff-ffffffffffff ; 80000000-0000-0000-0000-000000000000 ; NULL",
  )
  inspect(
    uuid_run(
      db, "select min(v), max(v), count(v), count(distinct v) from (values ('80000000-0000-0000-0000-000000000000'::uuid), ('00000000-0000-0000-0000-000000000001'::uuid), (NULL)) t(v)",
    ),
    content="00000000-0000-0000-0000-000000000001|80000000-0000-0000-0000-000000000000|2|2",
  )
  inspect(
    uuid_run(
      db, "select v, count(*) from (values ('00000000-0000-0000-0000-000000000001'::uuid), ('00000000-0000-0000-0000-000000000001'::uuid)) t(v) group by v",
    ),
    content="00000000-0000-0000-0000-000000000001|2",
  )
  inspect(
    uuid_run(
      db, "select v is distinct from '00000000-0000-0000-0000-000000000001'::uuid from (values ('00000000-0000-0000-0000-000000000001'::uuid), ('80000000-0000-0000-0000-000000000000'::uuid), (NULL)) t(v)",
    ),
    content="false ; true ; true",
  )
}

///|
/// A UUID column round-trips through a table, because the storage is the shared 128-bit payload
/// and the logical type is what re-attaches the display form.
test "uuid stores and reads back through a table" {
  let db = Database::new()
  ignore(uuid_run(db, "create table u (id integer, v uuid)"))
  ignore(
    uuid_run(
      db, "insert into u values (1, '80000000-0000-0000-0000-000000000000'), (2, '00112233-4455-6677-8899-aabbccddeeff'), (3, NULL)",
    ),
  )
  inspect(
    uuid_run(db, "select id, v from u order by id"),
    content="1|80000000-0000-0000-0000-000000000000 ; 2|00112233-4455-6677-8899-aabbccddeeff ; 3|NULL",
  )
  inspect(
    uuid_run(db, "select v::uhugeint from u order by id"),
    content="170141183460469231731687303715884105728 ; 88962710306127702866241727433142015 ; NULL",
  )
  // The display form is 36 characters even though the value is 128 bits.
  inspect(
    uuid_run(db, "select length(v::varchar) from u order by id"),
    content="36 ; 36 ; NULL",
  )
}

///|
/// UUID formats as its canonical TEXT, matching the oracle for both spellings: measured on
/// 2.0.1, format('{}', uuid) is the 8-4-4-4-12 text and format('{:d}', uuid) is refused as an
/// "Invalid type specifier ... type string".
test "uuid formats as text and concatenates" {
  let db = Database::new()
  inspect(
    uuid_run(
      db, "select format('{}', '550e8400-e29b-41d4-a716-446655440000'::uuid)",
    ),
    content="550e8400-e29b-41d4-a716-446655440000",
  )
  inspect(
    uuid_run(db, "select 'u=' || '550e8400-e29b-41d4-a716-446655440000'::uuid"),
    content="u=550e8400-e29b-41d4-a716-446655440000",
  )
}
