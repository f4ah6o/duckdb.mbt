///|
/// VARCHAR comparison is code-point order, as DuckDB does it, not MoonBit's built-in shortlex
/// order (length first). These values are the ones the pinned 2.0.1 oracle answers.
test "varchar comparison: code point, not shortlex" {
  let db = Database::new()
  // Shortlex would answer false for both of the first two.
  inspect(
    text_of(run(db, "select 'z' > 'aa' as a, 'aa' < 'z' as b, 'a' < 'ab' as c")),
    content="true|true|true",
  )
  inspect(
    text_of(run(db, "select 'ä' > 'z' as a, '🦆' > 'z' as b, 'A' < 'a' as c")),
    content="true|true|true",
  )
}

///|
/// ORDER BY over VARCHAR columns uses the same order: 'fellow' sorts between 'fello' and
/// 'hallo', even though it is longer. Before this fix the engine put it last, which turned a
/// query that used to be refused into a wrong answer.
test "order by varchar: longer string sorts between, not last" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db,
        "select s from (values ('hello'),('hallo'),('aloha'),('fello'),('fellow'),('ducks')) t(s) order by s",
      ),
    ),
    content="aloha ; ducks ; fello ; fellow ; hallo ; hello",
  )
  inspect(
    text_of(
      run(
        db,
        "select s from (values ('b'),('aa'),('z'),('ä'),('🦆'),('A'),('a')) t(s) order by s",
      ),
    ),
    content="A ; a ; aa ; b ; z ; ä ; 🦆",
  )
}

///|
/// MIN/MAX are order-based too, so they answer the code-point extremes rather than the shortest
/// and longest strings.
test "min/max varchar: code-point extremes" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db,
        "select min(s), max(s) from (values ('hello'),('hallo'),('aloha'),('fello'),('fellow'),('ducks')) t(s)",
      ),
    ),
    content="aloha|hello",
  )
}
