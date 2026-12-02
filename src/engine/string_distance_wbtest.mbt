///|
/// Fuzzy string distance, pinned to the 2.0.1 oracle case by case.
///
/// The edge cases are the point: NULL on either side is NULL, the empty string is a real
/// argument, and the unit is the Unicode code point (not the byte and not the UTF-16 unit).
test "levenshtein: oracle-pinned values, NULL, empty and Unicode" {
  let db = Database::new()
  inspect(text_of(run(db, "select levenshtein('hallo', 'hallo')")), content="0")
  inspect(text_of(run(db, "select levenshtein('hallo', 'hello')")), content="1")
  inspect(text_of(run(db, "select levenshtein('hello', 'hallo')")), content="1")
  inspect(text_of(run(db, "select levenshtein('kitten', 'sitting')")), content="3")
  inspect(text_of(run(db, "select levenshtein('lawn', 'flaw')")), content="2")
  // NULL on either side answers NULL; NULL is not the empty string.
  inspect(text_of(run(db, "select levenshtein(NULL, 'hi')")), content="NULL")
  inspect(text_of(run(db, "select levenshtein('hi', NULL)")), content="NULL")
  inspect(text_of(run(db, "select levenshtein(NULL, NULL)")), content="NULL")
  inspect(text_of(run(db, "select levenshtein('', NULL)")), content="NULL")
  // The empty string is a value: distance to 'hi' is 2.
  inspect(text_of(run(db, "select levenshtein('', 'hi')")), content="2")
  inspect(text_of(run(db, "select levenshtein('hi', '')")), content="2")
  inspect(text_of(run(db, "select levenshtein('', '')")), content="0")
  // Code points, not bytes: umlaut is one character, the duck is one character.
  inspect(text_of(run(db, "select levenshtein('ä', 'a')")), content="1")
  inspect(text_of(run(db, "select levenshtein('🦆', 'a')")), content="1")
  inspect(text_of(run(db, "select levenshtein('a🦆b', 'ab')")), content="1")
  inspect(text_of(run(db, "select levenshtein('日本', '本日')")), content="2")
  // The result type is BIGINT, as DuckDB reports.
  inspect(text_of(run(db, "select typeof(levenshtein('a', 'b'))")), content="BIGINT")
}

///|
/// Wrong arity and non-VARCHAR arguments are refused, not coerced: 2.0.1 has a single
/// (VARCHAR, VARCHAR) -> BIGINT overload, and an INTEGER argument is a binder error there.
test "fuzzy distance: arity and argument types are refused, not guessed" {
  let db = Database::new()
  for sql in [
    "select levenshtein('one')",
    "select levenshtein()",
    "select levenshtein('one', 'two', 'three')",
    "select levenshtein(1, 2)",
  ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(_) => ()
    }
  }
}

///|
/// The distance helpers themselves, independent of SQL: these are the units the tests above
/// pin through the engine, and a table row must see the same values as a literal.
test "fuzzy distance: helper functions match the SQL values" {
  inspect(levenshtein_distance("kitten", "sitting"), content="3")
  inspect(levenshtein_distance("", ""), content="0")
  inspect(levenshtein_distance("🦆", "a"), content="1")
}