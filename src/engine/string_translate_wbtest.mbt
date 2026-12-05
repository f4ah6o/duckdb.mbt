///|
/// TRANSLATE, pinned to the 2.0.1 oracle: positional character mapping, deletion when the
/// target string is shorter, first mapping wins for a duplicated source character, and Unicode
/// code points as the unit.
test "translate: mapping, deletion and duplicates" {
  let db = Database::new()
  inspect(text_of(run(db, "select translate('12', '2', 'a')")), content="1a")
  inspect(
    text_of(run(db, "select translate('abcde', 'abcde', 'fghij')")),
    content="fghij",
  )
  inspect(
    text_of(run(db, "select translate('abcde', 'aabcc', '14235')")),
    content="123de",
  )
  inspect(
    text_of(
      run(db, "select translate('https://dxyzdb.org', 'zyx.orghttps:/', 'kcu')"),
    ),
    content="duckdb",
  )
  inspect(
    text_of(run(db, "select translate('12345', '14367', 'ax')")),
    content="a2x5",
  )
  inspect(
    text_of(run(db, "select translate('hacco worcdxxx', 'acx2', 'el')")),
    content="hello world",
  )
  inspect(
    text_of(run(db, "select translate('hacCo worcd', 'acC', 'ellaabb')")),
    content="hello world",
  )
  // Empty source or target: no mapping, or delete every mapped character.
  inspect(
    text_of(
      run(
        db, "select translate('abc', '', 'x'), translate('abc', 'a', ''), translate('abc', 'ab', 'X')",
      ),
    ),
    content="abc|bc|Xc",
  )
  // NULL in any position answers NULL.
  inspect(
    text_of(
      run(
        db, "select translate(NULL, 'a', 'b'), translate('a', NULL, 'b'), translate('a', 'b', NULL)",
      ),
    ),
    content="NULL|NULL|NULL",
  )
  inspect(
    text_of(run(db, "select typeof(translate('a', 'a', 'b'))")),
    content="VARCHAR",
  )
}

///|
/// Multi-byte characters are single units and the mapping is per character, not per byte.
test "translate: Unicode characters" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select translate('RÄcks', 'Ä', 'A')")),
    content="RAcks",
  )
  inspect(
    text_of(run(db, "select translate('🦆', '🦆', 'D')")),
    content="D",
  )
  inspect(
    text_of(run(db, "select translate('MotörHeadΩ', 'aeΩ', 'eÄ')")),
    content="MotörHÄed",
  )
  inspect(
    text_of(run(db, "select translate('This is 🐱.', '🐱', '🦆')")),
    content="This is 🦆.",
  )
  inspect(
    text_of(
      run(
        db, "select translate('Äañt₡Xá你好世界我', 'ñá世界我xyz', 'naDBá')",
      ),
    ),
    content="Äant₡Xa你好DBá",
  )
}

///|
/// Wrong arity and non-VARCHAR arguments are refused rather than coerced, as BINDER errors: the
/// oracle reports "Binder Error: No function matches the given name and argument types" for
/// both translate(1) and translate(1, 2, 3, 4). NotSupported would be a refusal, and the corpus's
/// `statement error` steps ask for a rejection.
test "translate: arity and argument types are refused" {
  let db = Database::new()
  for
    sql in [
      "select translate('a')", "select translate('a', 'b')", "select translate('a', 'b', 'c', 'd')",
      "select translate(1, 2, 3)",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(error) => inspect(error.category() is Binder, content="true")
    }
  }
}
