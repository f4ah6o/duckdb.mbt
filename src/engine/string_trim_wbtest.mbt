///|
/// TRIM/LTRIM/RTRIM, pinned to the 2.0.1 oracle. The one-argument form strips SPACES only
/// (not tabs); the two-argument form strips a SET of characters.
test "trim: one argument strips spaces only" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select trim(''), trim('Neither'), trim(' Leading'), trim('Trailing   '), trim(' Both '), trim(NULL), trim('     ')",
      ),
    ),
    content="|Neither|Leading|Trailing|Both|NULL|",
  )
  inspect(
    text_of(
      run(
        db, "select ltrim(' Leading'), rtrim('Trailing   '), ltrim('     '), rtrim('    ')",
      ),
    ),
    content="Leading|Trailing||",
  )
  // A tab is not a space: DuckDB's TRIM does not remove it.
  inspect(text_of(run(db, "select trim('\t x \t')")), content="\t x \t")
}

///|
/// The two-argument form takes a character SET, not a substring, and works on Unicode code
/// points. NULL on either side answers NULL.
test "trim: two arguments take a character set" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select ltrim('hello', 'ho'), rtrim('hello', 'ho'), trim('hello', 'ho')",
      ),
    ),
    content="ello|hell|ell",
  )
  inspect(
    text_of(
      run(db, "select ltrim('papapapa', 'pa'), trim('blaHblabla', 'bla')"),
    ),
    content="|H",
  )
  // An empty character set trims nothing (it is not the same as NULL).
  inspect(
    text_of(
      run(
        db, "select trim('blabla', ''), ltrim('blabla', ''), rtrim('blabla', '')",
      ),
    ),
    content="blabla|blabla|blabla",
  )
  inspect(
    text_of(run(db, "select trim('blabla', NULL), trim(NULL, 'blabla')")),
    content="NULL|NULL",
  )
  // Multi-byte characters are single code points, and the set is matched per character.
  inspect(
    text_of(
      run(
        db, "select ltrim('mühleisen', 'mün'), rtrim('mühleisen', 'mün'), trim('mühleisen', 'mün')",
      ),
    ),
    content="hleisen|mühleise|hleise",
  )
  inspect(
    text_of(run(db, "select trim('🦆🦆abc🦆', '🦆')")),
    content="abc",
  )
  inspect(text_of(run(db, "select typeof(trim('a'))")), content="VARCHAR")
}

///|
/// Wrong arity and non-VARCHAR arguments are refused rather than coerced, and the refusal is a
/// BINDER error: 2.0.1 answers "Binder Error: No function matches the given name and argument
/// types", so the category must not be NotSupported. A `statement error` SQLLogicTest step asks
/// for exactly this rejection, and a NotSupported there would be a refusal scored as a pass.
test "trim: arity and argument types are refused" {
  let db = Database::new()
  for
    sql in [
      "select trim()", "select trim('a', 'b', 'c')", "select ltrim()", "select ltrim('a', 'b', 'c')",
      "select rtrim()", "select rtrim('a', 'b', 'c')", "select trim(1)", "select ltrim(1)",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(error) => inspect(error.category() is Binder, content="true")
    }
  }
}
