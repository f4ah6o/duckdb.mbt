///|
/// LIST_UNIQUE / ARRAY_UNIQUE count DISTINCT non-NULL elements. Oracle-pinned edge cases:
/// NULL list is NULL, empty and all-NULL lists are 0, NULL elements never count, and NaN
/// compares equal to NaN for distinctness.
test "list_unique: distinct non-NULL element count" {
  let db = Database::new()
  inspect(text_of(run(db, "select list_unique(NULL)")), content="NULL")
  inspect(
    text_of(run(db, "select list_unique([NULL]), list_unique([])")),
    content="0|0",
  )
  inspect(
    text_of(run(db, "select list_unique([1, 1, 2, 2, 2, 3])")),
    content="3",
  )
  inspect(
    text_of(run(db, "select list_unique([1, 1, NULL, 2, 2, 2, 3, NULL, NULL])")),
    content="3",
  )
  inspect(
    text_of(run(db, "select list_unique([1, 1, -5, 10, 10, 2])")),
    content="4",
  )
  inspect(
    text_of(run(db, "select list_unique([true, true, false, NULL])")),
    content="2",
  )
  inspect(
    text_of(run(db, "select list_unique(['aa', 'aa', 'cd', NULL, '42'])")),
    content="3",
  )
  inspect(text_of(run(db, "select array_unique([1, 2, 2, NULL])")), content="2")
  inspect(text_of(run(db, "select list_unique([1.0, 1.0, 2.0])")), content="2")
  // NaN equals NaN for DISTINCT, exactly as it does for the engine's DISTINCT.
  inspect(
    text_of(
      run(db, "select list_unique([1::double, 'nan'::double, 'nan'::double])"),
    ),
    content="2",
  )
  inspect(text_of(run(db, "select typeof(list_unique([1]))")), content="BIGINT")
}

///|
/// Arity and argument type are checked: list_unique takes exactly one LIST.
test "list_unique: arity and argument type are refused" {
  let db = Database::new()
  for
    sql in [
      "select list_unique()", "select list_unique([1, 2], 2)", "select list_unique(NULL::tinyint)",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(_) => ()
    }
  }
}
