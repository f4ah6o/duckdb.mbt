///|
/// BAR, pinned to the 2.0.1 values from test_bar.test: eighths of a block, spaces to the
/// integer width, and the reversed / NaN / out-of-range cases.
test "bar: blocks, padding and out-of-range values" {
  let db = Database::new()
  inspect(text_of(run(db, "select bar(9, 10, 20)")), content=" ".repeat(80))
  inspect(
    text_of(run(db, "select bar(120, -10, 100, 10)")),
    content="█".repeat(10),
  )
  inspect(text_of(run(db, "select bar(40, 20, 0)")), content="█".repeat(80))
  inspect(text_of(run(db, "select bar(100, 200, 0)")), content=" ".repeat(80))
  inspect(text_of(run(db, "select bar(-10, 20, 0)")), content=" ".repeat(80))
  inspect(
    text_of(run(db, "select bar(1, 0, 10)")),
    content="█".repeat(8) + " ".repeat(72),
  )
  inspect(text_of(run(db, "select bar(1, 0, 10, 1)")), content=" ")
  // x <= min (including min == max) is an empty bar of the integer width.
  inspect(
    text_of(run(db, "select bar(10, 10, 10, 10)")),
    content=" ".repeat(10),
  )
  inspect(
    text_of(run(db, "select bar(NULL, 0, 10), bar(1, NULL, 10)")),
    content="NULL|NULL",
  )
}

///|
/// A fractional width writes a partial block and does not pad past the integer width.
test "bar: partial blocks" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select bar(1, 0, 1, 1.125), bar(1, 0, 1, 1.25), bar(1, 0, 1, 1.5), bar(1, 0, 1, 1.875), bar(1, 0, 1, 2)",
      ),
    ),
    content="█▏|█▎|█▌|█▉|██",
  )
  let wide = text_of(run(db, "select bar(1, 0, 10, 1000)"))
  inspect(wide.length(), content="1000")
  inspect(wide.has_prefix("█".repeat(100)), content="true")
  inspect(wide.has_suffix(" ".repeat(900)), content="true")
}

///|
/// The per-row values from test_bar.test: x*x over 0..10 at the default width 80.
test "bar: one row per input value" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select bar(x * x, 0, 100) from range(0, 6) t(x)")),
    content=" ".repeat(80) +
      " ; " +
      "▊" +
      " ".repeat(79) +
      " ; " +
      "███▏" +
      " ".repeat(76) +
      " ; " +
      "███████▏" +
      " ".repeat(72) +
      " ; " +
      "████████████▊" +
      " ".repeat(67) +
      " ; " +
      "████████████████████" +
      " ".repeat(60),
  )
}

///|
/// Width validation happens before any bar is built.
test "bar: width and argument errors" {
  let db = Database::new()
  for
    sql in [
      "select bar(1, 0, 10, 0.99)", "select bar(1, 0, 10, 0)", "select bar(1, 0, 10, 1001)",
      "select bar(1, 0, 10, 0.5, 2)", "select bar('a', 0, 10)",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("expected a refusal for: " + sql)
      Err(_) => ()
    }
  }
}
