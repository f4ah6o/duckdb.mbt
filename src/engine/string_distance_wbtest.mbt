///|
/// Fuzzy string distance, pinned to the 2.0.1 oracle case by case.
///
/// The edge cases are the point: NULL on either side is NULL, the empty string is a real
/// argument, the unit is the Unicode code point (not the byte and not the UTF-16 unit), and
/// damerau_levenshtein is the UNRESTRICTED form -- 'CA' vs 'ABC' is 2, where the restricted
/// optimal-string-alignment variant answers 3.
test "levenshtein: oracle-pinned values, NULL, empty and Unicode" {
  let db = Database::new()
  inspect(text_of(run(db, "select levenshtein('hallo', 'hallo')")), content="0")
  inspect(text_of(run(db, "select levenshtein('hallo', 'hello')")), content="1")
  inspect(text_of(run(db, "select levenshtein('hello', 'hallo')")), content="1")
  inspect(
    text_of(run(db, "select levenshtein('kitten', 'sitting')")),
    content="3",
  )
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
  inspect(
    text_of(run(db, "select levenshtein('日本', '本日')")),
    content="2",
  )
  // The result type is BIGINT, as DuckDB reports.
  inspect(
    text_of(run(db, "select typeof(levenshtein('a', 'b'))")),
    content="BIGINT",
  )
}

///|
/// damerau_levenshtein accepts adjacent transpositions; the values below distinguish the
/// unrestricted form from the optimal-string-alignment simplification.
test "damerau_levenshtein: transpositions and Unicode" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select damerau_levenshtein('out', 'out')")),
    content="0",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('three', 'there')")),
    content="1",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('potion', 'option')")),
    content="1",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('letter', 'lettre')")),
    content="1",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('out', 'to')")),
    content="2",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('laos', 'also')")),
    content="2",
  )
  // Unrestricted Damerau: CA -> ABC in 2 (restricted would say 3).
  inspect(
    text_of(run(db, "select damerau_levenshtein('CA', 'ABC')")),
    content="2",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('a cat', 'an act')")),
    content="2",
  )
  // Adjacent transposition is one edit.
  inspect(
    text_of(run(db, "select damerau_levenshtein('ab', 'ba')")),
    content="1",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('teh', 'the')")),
    content="1",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('abc', 'acb')")),
    content="1",
  )
  // Unicode: 日本 -> 本日 is one transposition; ä is one code point.
  inspect(
    text_of(run(db, "select damerau_levenshtein('日本', '本日')")),
    content="1",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('ä', 'a')")),
    content="1",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('🦆', '🦆')")),
    content="0",
  )
  // Empty and NULL behave exactly like levenshtein.
  inspect(
    text_of(run(db, "select damerau_levenshtein('', 'great')")),
    content="5",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('great', '')")),
    content="5",
  )
  inspect(text_of(run(db, "select damerau_levenshtein('', '')")), content="0")
  inspect(
    text_of(run(db, "select damerau_levenshtein(NULL, 'drive')")),
    content="NULL",
  )
  inspect(
    text_of(run(db, "select damerau_levenshtein('drive', NULL)")),
    content="NULL",
  )
  inspect(
    text_of(run(db, "select typeof(damerau_levenshtein('a', 'b'))")),
    content="BIGINT",
  )
}

///|
/// Wrong arity and non-VARCHAR arguments are refused, not coerced: 2.0.1 has a single
/// (VARCHAR, VARCHAR) -> BIGINT overload, and an INTEGER argument is a binder error there.
test "fuzzy distance: arity and argument types are refused, not guessed" {
  let db = Database::new()
  for
    sql in [
      "select levenshtein('one')", "select levenshtein()", "select levenshtein('one', 'two', 'three')",
      "select levenshtein(1, 2)", "select damerau_levenshtein('one')", "select damerau_levenshtein()",
      "select damerau_levenshtein(1, 2)",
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
  inspect(damerau_levenshtein_distance("CA", "ABC"), content="2")
  inspect(damerau_levenshtein_distance("a cat", "an act"), content="2")
  inspect(damerau_levenshtein_distance("🦆", "🦆"), content="0")
}
