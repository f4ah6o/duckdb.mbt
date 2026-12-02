///|
/// BLOB semantics pinned against the libduckdb 2.0.1 oracle.
///
/// Every rule below was measured through `duckdb_value_varchar` on the pinned library, which
/// is the text SQLLogicTest compares: the escaped display form, the escape decoder's
/// CONVERSION errors, the element rule inside a list and a struct, the bytewise order, and
/// the fact that `length(BLOB)` has no overload.

///|
/// Render a query's rows with DuckDB's display text, or the error category name.
fn blob_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_duckdb_string())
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
/// The display rule: printable ASCII verbatim except `'` and `\`, everything else `\xNN`
/// with upper-case hex digits. Oracle-checked byte by byte on 2.0.1.
test "blob: display escapes exactly the oracle's byte set" {
  let db = Database::new()
  inspect(blob_run(db, "SELECT BLOB '\\x00hello'"), content="\\x00hello")
  inspect(
    blob_run(db, "SELECT printf('%s', BLOB '\\x01\\xa0')"),
    content="\\x01\\xA0",
  )
  inspect(
    blob_run(
      db, "SELECT CAST('\\x00\\x09\\x0a\\x1f\\x20\\x27\\x5c\\x7e\\x7f\\x80\\xff'::BLOB AS VARCHAR)",
    ),
    content="\\x00\\x09\\x0A\\x1F \\x27\\x5C~\\x7F\\x80\\xFF",
  )
  // A printable quote and a printable backslash are escaped on purpose: the escape marker
  // must never appear raw, and a raw quote would make the text ambiguous when nested.
  // The third value is the byte 0x5C followed by the three ASCII bytes x41, so its rendering
  // starts with the escaped backslash: \x5Cx41.
  inspect(
    blob_run(db, "SELECT 'a''b'::BLOB, '\\x5c'::BLOB, '\\x5cx41'::BLOB"),
    content="a\\x27b | \\x5C | \\x5Cx41",
  )
  // The display text is injective, so it is also the equality key: these are different cells.
  inspect(
    blob_run(
      db, "SELECT '\\x5c'::BLOB = BLOB 'x5C', '\\x5Cx5C'::BLOB = BLOB '\\x5C\\x5C'",
    ),
    content="false | false",
  )
}

///|
/// `BLOB '...'` and `'...'::BLOB` are the same decoder, and both decode ONLY `\xHH`.
test "blob: literal and cast share the escape decoder" {
  let db = Database::new()
  inspect(
    blob_run(db, "SELECT typeof(BLOB 'A'), BLOB '\\x41' = '\\x41'::BLOB"),
    content="BLOB | true",
  )
  inspect(
    blob_run(db, "SELECT 'A'::BLOB = BLOB 'A', 'A'::BLOB = BLOB 'a'"),
    content="true | false",
  )
  inspect(
    blob_run(db, "SELECT BLOB '\\xAF', '\\xaf'::BLOB"),
    content="\\xAF | \\xAF",
  )
  // An escape is exactly `\x` plus two hex digits; everything else is a CONVERSION error.
  inspect(blob_run(db, "SELECT BLOB '\\x4'"), content="ERROR[conversion]")
  inspect(blob_run(db, "SELECT BLOB '\\xZZ'"), content="ERROR[conversion]")
  inspect(blob_run(db, "SELECT BLOB '\\X41'"), content="ERROR[conversion]")
  inspect(blob_run(db, "SELECT '\\x4g'::BLOB"), content="ERROR[conversion]")
  // A backslash is NOT self-escaping in DuckDB: `'\\'::BLOB` is an error, not one byte.
  inspect(blob_run(db, "SELECT '\\\\'::BLOB"), content="ERROR[conversion]")
  // A raw non-ASCII byte must be escaped, so a bare 'é' is an error too.
  inspect(blob_run(db, "SELECT 'é'::BLOB"), content="ERROR[conversion]")
  // TRY_CAST suppresses a conversion failure, and only a conversion failure.
  inspect(
    blob_run(db, "SELECT TRY_CAST('\\xZZ' AS BLOB), TRY_CAST('abc' AS BLOB)"),
    content="NULL | abc",
  )
}

///|
/// Only VARCHAR converts to BLOB; every other source is the oracle's conversion error.
test "blob: casts from non-text sources are conversion errors" {
  let db = Database::new()
  inspect(blob_run(db, "SELECT 1::BLOB"), content="ERROR[conversion]")
  inspect(blob_run(db, "SELECT true::BLOB"), content="ERROR[conversion]")
  inspect(blob_run(db, "SELECT 1::UBIGINT::BLOB"), content="ERROR[conversion]")
  inspect(
    blob_run(db, "SELECT CAST(NULL AS BLOB), typeof(CAST(NULL AS BLOB))"),
    content="NULL | BLOB",
  )
  inspect(blob_run(db, "SELECT BLOB 'A'::BLOB"), content="A")
}

///|
/// Inside a list or a struct the displayed BLOB text is quoted and its backslashes doubled,
/// exactly as the VARCHAR element rule does. Oracle-checked: `[BLOB 'A', BLOB '\x01']`
/// renders `[A, '\\x01']`.
test "blob: the nested element rule quotes and doubles" {
  let db = Database::new()
  inspect(
    blob_run(
      db, "SELECT [BLOB '\\x00', BLOB 'A', BLOB 'a b', BLOB '{a: 1}', BLOB 'a''b']",
    ),
    content="['\\\\x00', A, a b, '{a: 1}', 'a\\\\x27b']",
  )
  inspect(
    blob_run(db, "SELECT {'k': BLOB '\\x01'}"),
    content="{'k': '\\\\x01'}",
  )
  inspect(
    blob_run(db, "SELECT [NULL::BLOB], [''::BLOB]"),
    content="[NULL] | ['']",
  )
  // The corpus step this unlocks: list_where over BLOB values.
  inspect(
    blob_run(
      db, "SELECT list_where(['{a: 1}'::BLOB, '{a: 3}'::BLOB], [true, false])",
    ),
    content="['{a: 1}']",
  )
}

///|
/// BLOB order is bytewise, which is what DuckDB's memcmp gives: the first differing byte
/// decides and a proper prefix sorts first. Measured on 2.0.1.
test "blob: bytewise order, never length-first and never text order" {
  let db = Database::new()
  inspect(
    blob_run(
      db, "SELECT ''::BLOB < 'A'::BLOB, 'A'::BLOB < 'a'::BLOB, 'a'::BLOB < 'ab'::BLOB",
    ),
    content="true | true | true",
  )
  inspect(
    blob_run(
      db, "SELECT 'ab'::BLOB < 'a'::BLOB, '\\x00'::BLOB < '\\x00\\x00'::BLOB, '\\xff'::BLOB > 'A'::BLOB",
    ),
    content="false | true | true",
  )
  inspect(
    blob_run(
      db, "SELECT CAST(b AS VARCHAR) FROM (VALUES (BLOB '\\x00'), (BLOB 'A'), (BLOB 'ab'), (BLOB 'a'), (BLOB '\\xff')) t(b) ORDER BY b",
    ),
    content="\\x00\nA\na\nab\n\\xFF",
  )
}

///|
/// `format('{}')` and `printf('%s')` print the display text; padding applies to that text.
/// `length(BLOB)` has no overload in 2.0.1, so it must stay a binder error rather than
/// answer a byte count that DuckDB refuses.
test "blob: formatting text and the absent length overload" {
  let db = Database::new()
  inspect(
    blob_run(db, "SELECT format('{}', BLOB '\\x00hello')"),
    content="\\x00hello",
  )
  inspect(
    blob_run(db, "SELECT format('{:>10}', BLOB 'A')"),
    content="         A",
  )
  inspect(
    blob_run(
      db, "SELECT printf('%s|%10s|%-3s', BLOB '\\x01\\xa0', BLOB 'A', BLOB 'xyz')",
    ),
    content="\\x01\\xA0|         A|xyz",
  )
  inspect(blob_run(db, "SELECT length(BLOB 'ab')"), content="ERROR[binder]")
  inspect(blob_run(db, "SELECT length([1, 2, 3])"), content="3")
  inspect(
    blob_run(
      db, "SELECT count(DISTINCT b) FROM (VALUES (BLOB 'a'), (BLOB '\\x61'), (BLOB 'A')) t(b)",
    ),
    content="2",
  )
}
