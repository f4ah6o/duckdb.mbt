///|
/// upper/lower on ASCII keeps working; a non-ASCII string is refused by name instead of
/// returning the character unmapped.
test "case conversion: ASCII works, non-ASCII is refused" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select upper('hello'), lower('WORLD'), ucase('abc'), lcase('ABC')",
      ),
    ),
    content="HELLO|world|ABC|abc",
  )
  inspect(
    text_of(run(db, "select upper(NULL), lower(NULL)")),
    content="NULL|NULL",
  )
  // DuckDB answers 'MOTÖRHEAD'; MoonBit's ASCII-only to_upper would answer 'MOTöRHEAD'.
  // That wrong value is now a named refusal.
  for
    sql in [
      "select upper('MotörHead')", "select lower('RÄCKS')", "select ucase('日本')",
      "select upper('ß')",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("a non-ASCII case conversion must be refused: " + sql)
      Err(error) =>
        if !error.message().contains("non-ASCII case mapping") {
          fail("wrong refusal for " + sql + ": " + error.message())
        }
    }
  }
}
