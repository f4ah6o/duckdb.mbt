///|
/// Subscript and slice tests: `s[i]`, `s[begin:end]` and `list[i]` / `list[begin:end]`.
///
/// Every expected value below was recorded from DuckDB 2.0.1 (the pinned oracle). The two forms
/// are DIFFERENT operations and are deliberately not routed through one node:
///
///   * `x[i]` is array_extract: 1-based, 0 selects nothing, a negative index counts from the end,
///     and an out-of-range index answers the EMPTY STRING for a VARCHAR but NULL for a LIST;
///   * `x[begin:end]` is array_slice: 1-based INCLUSIVE on both ends, a begin below 1 clamps to
///     1, an end past the length clamps to the length, and begin > end is empty. So
///     `'hello'[0:2]` is 'he' while `'hello'[0]` is ''.

///|
/// The error category of a statement, which is how the SQLLogicTest harness classifies a
/// refusal: NotSupported is a missing feature and Parser/Binder is a rejected statement.
fn subscript_error_category(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => "ok"
    Err(error) => error.category().name()
  }
}

///|
test "slice: 1-based inclusive ends, clamping, negatives and open ends" {
  let db = Database::new()
  // Constant bounds, oracle-recorded.
  inspect(text_of(run(db, "SELECT 'hello'[0:2]")), content="he")
  inspect(text_of(run(db, "SELECT 'hello'[1:3]")), content="hel")
  inspect(text_of(run(db, "SELECT 'hello'[2:3]")), content="el")
  inspect(text_of(run(db, "SELECT 'hello'[0:1]")), content="h")
  inspect(text_of(run(db, "SELECT 'hello'[1:0]")), content="")
  inspect(text_of(run(db, "SELECT 'hello'[0:0]")), content="")
  // Negative bounds count from the end; the begin clamps to 1.
  inspect(text_of(run(db, "SELECT 'hello'[-2:]")), content="lo")
  inspect(text_of(run(db, "SELECT 'hello'[-4:-2]")), content="ell")
  inspect(text_of(run(db, "SELECT 'hello'[0:-1]")), content="hello")
  inspect(text_of(run(db, "SELECT 'hello'[-6:]")), content="hello")
  inspect(text_of(run(db, "SELECT 'hello'[-7:]")), content="hello")
  // Open ends: an omitted begin is 1, an omitted end is the source length.
  inspect(text_of(run(db, "SELECT 'hello'[2:]")), content="ello")
  inspect(text_of(run(db, "SELECT 'hello'[:]")), content="hello")
  inspect(text_of(run(db, "SELECT 'MotörHead'[:5]")), content="Motör")
  // Out-of-range bounds clamp rather than erroring, including 32-bit-overflowing values.
  inspect(text_of(run(db, "SELECT 'hello'[(2147483647-1):1]")), content="")
  inspect(text_of(run(db, "SELECT 'hello'[(2147483647-1):-1]")), content="")
  inspect(text_of(run(db, "SELECT 'hello'[-2147483647:-1]")), content="hello")
  inspect(
    text_of(run(db, "SELECT 'hello'[-2147483647:-2147483647]")),
    content="",
  )
  inspect(text_of(run(db, "SELECT 'hello'[3000000000:2]")), content="")
  inspect(text_of(run(db, "SELECT 'hello'[-3000000000:2]")), content="he")
  inspect(text_of(run(db, "SELECT 'hello'[1:3000000000]")), content="hello")
  // `'b'` is the length-1 edge: begin 0 clamps, end past the length clamps, begin > length is empty.
  inspect(
    text_of(run(db, "SELECT 'b'[0:2], 'b'[1:3], 'b'[2:3]")),
    content="b|b|",
  )
  // The cast must be parenthesised; `x::TYPE[1:3]` is a parser error in DuckDB too.
  inspect(text_of(run(db, "SELECT ('hello'::VARCHAR)[1:3]")), content="hel")
  inspect(
    subscript_error_category(db, "SELECT NULL::VARCHAR[1:2]"),
    content="parser",
  )
}

///|
test "slice: list form, columns, NULL propagation and Unicode code points" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "SELECT [1,2,3][1:2], [1,2,3][-2:], [1,2,3][2:1], [1,2,3][:]"),
    ),
    content="[1, 2]|[2, 3]|[]|[1, 2, 3]",
  )
  inspect(text_of(run(db, "SELECT '🦆ab'[0:0], 'abc'[0:0]")), content="|")
  ignore(
    run(db, "CREATE TABLE strings(s VARCHAR, off INTEGER, length INTEGER)"),
  )
  ignore(
    run(
      db, "INSERT INTO strings VALUES ('hello', 0, 2), ('world', 1, 3), ('b', 0, 1), (NULL, 1, 2)",
    ),
  )
  inspect(
    text_of(run(db, "SELECT s[off:length+off] FROM strings")),
    content="he ; worl ; b ; NULL",
  )
  inspect(
    text_of(run(db, "SELECT s[off:2+off] FROM strings")),
    content="he ; wor ; b ; NULL",
  )
  inspect(
    text_of(run(db, "SELECT 'hello'[off:length+off] FROM strings")),
    content="he ; hell ; h ; hel",
  )
  // A NULL bound (through NULL arithmetic) answers NULL, which is why an omitted end cannot be
  // represented as a NULL.
  inspect(
    text_of(run(db, "SELECT 'hello'[NULL:length+NULL] FROM strings")),
    content="NULL ; NULL ; NULL ; NULL",
  )
  inspect(
    text_of(run(db, "SELECT 'hello'[off:NULL+off] FROM strings")),
    content="NULL ; NULL ; NULL ; NULL",
  )
  inspect(
    text_of(run(db, "SELECT 'hello'[off+1:NULL+off] FROM strings")),
    content="NULL ; NULL ; NULL ; NULL",
  )
}

///|
test "subscript: string and list index rules differ, as in array_extract" {
  let db = Database::new()
  // VARCHAR: 1-based, 0 selects nothing, negatives from the end, out of range is the EMPTY STRING.
  inspect(text_of(run(db, "SELECT 'hello'[1]")), content="h")
  inspect(text_of(run(db, "SELECT 'hello'[2]")), content="e")
  inspect(text_of(run(db, "SELECT 'hello'[0]")), content="")
  inspect(text_of(run(db, "SELECT 'hello'[-1]")), content="o")
  inspect(text_of(run(db, "SELECT 'hello'[6]")), content="")
  inspect(text_of(run(db, "SELECT 'hello'[1][1]")), content="h")
  // LIST: out of range is NULL, not an empty value.
  inspect(
    text_of(run(db, "SELECT [1,2,3][1], [1,2,3][-1], [1,2,3][0], [1,2,3][4]")),
    content="1|3|NULL|NULL",
  )
  inspect(text_of(run(db, "SELECT 'hello'[null]")), content="NULL")
  // The postfix form refuses a non-integer index at bind time, exactly like array_extract.
  inspect(
    subscript_error_category(db, "SELECT 'hello'[1.5]"),
    content="not_supported",
  )
  // A strided slice is not implemented and is refused by name rather than truncated.
  inspect(
    subscript_error_category(db, "SELECT 'hello'[1:2:3]"),
    content="not_supported",
  )
  // An empty subscript is a parser error, as in DuckDB.
  inspect(subscript_error_category(db, "SELECT 'hello'[]"), content="parser")
  // The result type follows DuckDB: an untyped NULL source is the NULL type, while a NULL
  // BOUND on a VARCHAR source is still VARCHAR (the value is NULL either way). DuckDB spells
  // the NULL type as "NULL" in typeof output; this engine's typeof prints NULL unquoted, a
  // pre-existing spelling difference covered by the typeof tests rather than by this one.
  inspect(
    text_of(
      run(
        db, "SELECT typeof(NULL[1:2]), typeof(NULL[1]), typeof('hello'[NULL:2])",
      ),
    ),
    content="NULL|VARCHAR|VARCHAR",
  )
}

///|
test "arithmetic: an untyped NULL beside an integer takes the integer's type" {
  // This is what makes the NULL-bound slice queries above legal at all: the binder used to
  // reject `length + NULL` because NULL is not a numeric type. Oracle-checked: the value is
  // NULL and typeof(NULL + 1) is INTEGER, typeof(NULL + 1::BIGINT) is BIGINT, and
  // typeof(NULL + NULL) is BIGINT.
  let db = Database::new()
  inspect(
    text_of(run(db, "SELECT 1 + NULL, NULL + 1, NULL + NULL, NULL % 2")),
    content="NULL|NULL|NULL|NULL",
  )
  inspect(
    text_of(
      run(db, "SELECT typeof(1 + NULL), typeof(NULL + NULL), typeof(NULL / 2)"),
    ),
    content="INTEGER|BIGINT|DOUBLE",
  )
}
