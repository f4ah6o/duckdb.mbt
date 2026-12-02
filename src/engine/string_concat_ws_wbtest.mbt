///|
/// CONCAT_WS: NULL skipping, NULL separator, lists, and the cast rendering of non-strings.
/// Every value here was checked against the pinned 2.0.1 oracle.
test "concat_ws: separator, NULLs, empty strings" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select concat_ws(',', 'a', 'b', 'c')")),
    content="a,b,c",
  )
  inspect(text_of(run(db, "select concat_ws('', 'a', 'b')")), content="ab")
  // A NULL argument is skipped; it does not leave an empty field behind.
  inspect(
    text_of(run(db, "select concat_ws(',', 'a', NULL, 'b')")),
    content="a,b",
  )
  inspect(text_of(run(db, "select concat_ws(',', NULL, 'a')")), content="a")
  inspect(text_of(run(db, "select concat_ws(',', 'a', NULL)")), content="a")
  // Empty strings are values and DO get separators.
  inspect(text_of(run(db, "select concat_ws(',', '', '')")), content=",")
  inspect(text_of(run(db, "select concat_ws(',', '', '', '')")), content=",,")
  // All-NULL is the empty string, not NULL.
  inspect(text_of(run(db, "select concat_ws(',', NULL, NULL)")), content="")
  inspect(text_of(run(db, "select concat_ws(',', NULL)")), content="")
  // A NULL separator makes the whole answer NULL.
  inspect(text_of(run(db, "select concat_ws(NULL, 'hello')")), content="NULL")
  inspect(text_of(run(db, "select concat_ws(NULL, 'a', 'b')")), content="NULL")
}

///|
/// CONCAT_WS flattens a LIST one level, skips NULL elements, and ignores empty lists.
test "concat_ws: LIST arguments are flattened" {
  let db = Database::new()
  inspect(text_of(run(db, "select concat_ws(',', [1, 2, 3])")), content="1,2,3")
  inspect(
    text_of(run(db, "select concat_ws(',', ['a', NULL, 'b'])")),
    content="a,b",
  )
  inspect(
    text_of(run(db, "select concat_ws(',', ['a', 'b'], 'c')")),
    content="a,b,c",
  )
  inspect(
    text_of(run(db, "select concat_ws(',', 'a', ['b', 'c'])")),
    content="a,b,c",
  )
  inspect(text_of(run(db, "select concat_ws(',', [], 'a')")), content="a")
  inspect(text_of(run(db, "select concat_ws(',', [NULL, NULL])")), content="")
  // A nested list cannot be flattened into text; 2.0.1 refuses it too.
  match db.execute("select concat_ws(',', [['a'], ['b']])") {
    Ok(_) => fail("a nested LIST must not be flattened")
    Err(_) => ()
  }
}

///|
/// Non-string arguments are rendered with CAST(value AS VARCHAR), as DuckDB does.
test "concat_ws: non-string arguments render as VARCHAR" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select concat_ws(',', 1, true, 1.5)")),
    content="1,true,1.5",
  )
  inspect(text_of(run(db, "select concat_ws(',', 1.5::DOUBLE)")), content="1.5")
  inspect(
    text_of(run(db, "select concat_ws(',', NULL::INTEGER, 'x')")),
    content="x",
  )
  inspect(
    text_of(run(db, "select typeof(concat_ws(',', 'a'))")),
    content="VARCHAR",
  )
}

///|
/// Arity and separator type are checked: concat_ws needs a VARCHAR separator and at least one
/// value, and 2.0.1 does not implicitly cast the separator.
test "concat_ws: arity and separator type are refused" {
  let db = Database::new()
  for
    sql in [
      "select concat_ws()", "select concat_ws(',')", "select concat_ws(1, 'a')",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(_) => ()
    }
  }
}
