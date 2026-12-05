///|
/// JACCARD, pinned to the 2.0.1 oracle: the similarity of the two CHARACTER SETS, a DOUBLE.
/// It is not a bigram or multiset similarity: jaccard('hello','hallo') is 3/5 = 0.6 because
/// {h,e,l,o} and {h,a,l,o} share three of five characters.
test "jaccard: character-set similarity" {
  let db = Database::new()
  inspect(text_of(run(db, "select jaccard('hello', 'hello')")), content="1")
  inspect(text_of(run(db, "select jaccard('hello', 'hallo')")), content="0.6")
  inspect(text_of(run(db, "select jaccard('ab', 'aabb')")), content="1")
  inspect(text_of(run(db, "select jaccard('aabb', 'ab')")), content="1")
  inspect(text_of(run(db, "select jaccard('ab', 'cd')")), content="0")
  inspect(
    text_of(run(db, "select jaccard('ab', 'aabbcc')")),
    content="0.6666666666666666",
  )
  inspect(
    text_of(run(db, "select jaccard('aabbccddeeff', 'ab')")),
    content="0.3333333333333333",
  )
  // Duplicates do not matter: the set of characters is what is compared.
  inspect(
    text_of(run(db, "select jaccard('ababababababba', 'ab')")),
    content="1",
  )
  // Unicode character sets, not byte sets.
  inspect(text_of(run(db, "select jaccard('ä', 'a')")), content="0")
  inspect(text_of(run(db, "select jaccard('ä', 'ä')")), content="1")
  inspect(text_of(run(db, "select jaccard('日本', '本')")), content="0.5")
  inspect(
    text_of(run(db, "select typeof(jaccard('ab', 'cd'))")),
    content="DOUBLE",
  )
}

///|
/// NULL propagates; an EMPTY argument is an Invalid Input error in 2.0.1, not similarity 0.
test "jaccard: NULL propagates and the empty string is an error" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select jaccard('hello', NULL), jaccard(NULL, 'hello'), jaccard(NULL, NULL)",
      ),
    ),
    content="NULL|NULL|NULL",
  )
  for
    sql in [
      "select jaccard('hello', '')", "select jaccard('', 'hello')", "select jaccard('', '')",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("an empty argument must be refused: " + sql)
      Err(error) =>
        if !error.message().contains("too short") {
          fail("wrong refusal for " + sql + ": " + error.message())
        }
    }
  }
  for
    sql in [
      "select jaccard('a')", "select jaccard('a', 'b', 'c')", "select jaccard(1, 2)",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(_) => ()
    }
  }
}
