///|
/// Batch execution: a semicolon-separated string runs every statement in it, in order, and the
/// call returns the last statement's output -- DuckDB's one-command-many-statements form.
///
/// The corpus case that motivated it is test_hugeint_ops.test's
/// `CREATE TABLE hugeints2(h HUGEINT); INSERT INTO hugeints2 VALUES (42::HUGEINT);` (and the
/// UHUGEINT twin), whose following query steps read the table, so both halves must run.
///
/// The separator rules are measured on DuckDB 2.0 (the local CLI is 2.0.0; the corpus cases
/// themselves carry the pinned 2.0.1 expectations): a top-level `;` alone divides, an empty
/// statement is ignored, and a failure stops the batch after the statements before it have run.

///|
/// Split a SQL string and render the pieces as one snapshot string, trimmed and separated.
fn statement_pieces_of(sql : String) -> String raise {
  match split_sql_statements(sql) {
    Ok(statements) => {
      let pieces : Array[String] = []
      for statement in statements {
        pieces.push(statement.trim().to_owned())
      }
      pieces.join(" | ")
    }
    Err(error) =>
      fail("unexpected split error for '" + sql + "': " + error.message())
  }
}

///|
test "a semicolon inside a literal, identifier, comment or parentheses does not split" {
  // A `;` in a value is a character, not a boundary.
  inspect(statement_pieces_of("SELECT ';'"), content="SELECT ';'")
  inspect(statement_pieces_of("SELECT 'a'';b'"), content="SELECT 'a'';b'")
  // E'' is the one literal where a backslash escapes the quote, so that `;` is still inside.
  inspect(statement_pieces_of("SELECT E'a\\';b'"), content="SELECT E'a\\';b'")
  // A quoted identifier keeps its `;` too.
  inspect(
    statement_pieces_of("SELECT 1 AS \"a;b\""),
    content="SELECT 1 AS \"a;b\"",
  )
  // Dollar-quoted bodies are taken verbatim, `;` included, for both the empty and a named tag.
  inspect(statement_pieces_of("SELECT $$a;b$$"), content="SELECT $$a;b$$")
  inspect(
    statement_pieces_of("SELECT $tag$a;b$tag$"),
    content="SELECT $tag$a;b$tag$",
  )
  // Comments are text, and DuckDB nests block comments: the inner `*/` closes only the inner
  // comment, so the `;` after it is still commented out (measured on 2.0.0).
  inspect(
    statement_pieces_of("SELECT 1 -- ; comment"),
    content="SELECT 1 -- ; comment",
  )
  inspect(statement_pieces_of("SELECT 1 /* ; */"), content="SELECT 1 /* ; */")
  inspect(
    statement_pieces_of("SELECT 1 /* a /* b */ ; */"),
    content="SELECT 1 /* a /* b */ ; */",
  )
  // A parenthesised body is not a statement list: DuckDB rejects `SELECT (1;2)` in the parser,
  // so the `;` has to stay in the one statement and surface as that parse error.
  inspect(statement_pieces_of("SELECT (1;2)"), content="SELECT (1;2)")
}

///|
test "a top-level semicolon divides, and empty statements are dropped" {
  inspect(
    statement_pieces_of("SELECT 1; SELECT 2"),
    content="SELECT 1 | SELECT 2",
  )
  inspect(statement_pieces_of("SELECT 1;"), content="SELECT 1")
  inspect(statement_pieces_of("SELECT 1;;"), content="SELECT 1")
  inspect(
    statement_pieces_of("SELECT 1; ; SELECT 2;"),
    content="SELECT 1 | SELECT 2",
  )
  inspect(statement_pieces_of("; SELECT 1"), content="SELECT 1")
  // A command that is only separators and comments has no statement at all.
  inspect(statement_pieces_of(";"), content="")
  inspect(statement_pieces_of(";;"), content="")
  inspect(statement_pieces_of(" ; ; "), content="")
  inspect(statement_pieces_of(""), content="")
  inspect(statement_pieces_of("-- only a comment"), content="")
  // A trailing comment is not a second statement.
  inspect(
    statement_pieces_of("SELECT 1; -- trailing ; comment"),
    content="SELECT 1",
  )
  inspect(statement_pieces_of("SELECT 1; /* trailing ; */"), content="SELECT 1")
  // Statements keep their own leading text, so a comment between them stays with the second.
  inspect(
    statement_pieces_of("SELECT 1; -- why\n SELECT 2"),
    content="SELECT 1 | -- why\n SELECT 2",
  )
}

///|
test "a batch runs every statement and returns the last output" {
  let db = Database::new()
  inspect(text_of(run(db, "SELECT 1; SELECT 2")), content="2")
  // The hugeint corpus shape: the table the INSERT fills is the one the query reads.
  ignore(
    run(
      db, "CREATE TABLE hugeints2(h HUGEINT); INSERT INTO hugeints2 VALUES (42::HUGEINT);",
    ),
  )
  inspect(text_of(run(db, "SELECT * FROM hugeints2")), content="42")
  // The last statement's output wins even when it is a DDL's empty output.
  inspect(
    text_of(run(db, "SELECT 1; CREATE TABLE last_ddl AS SELECT 1")),
    content="",
  )
  inspect(text_of(run(db, "SELECT count(*) FROM last_ddl")), content="1")
  // An empty command is not an error.
  for sql in [";", ";;", "", "-- only a comment"] {
    inspect(text_of(run(db, sql)), content="")
  }
}

///|
test "the first failure stops the batch; statements before it stay applied" {
  let db = Database::new()
  // A parse error in the second statement: the first one ran, which is DuckDB's measured
  // behavior (a table created by the first statement of such a batch exists afterwards).
  match db.execute("CREATE TABLE before_parse AS SELECT 1 AS a; SELEC 2") {
    Ok(_) => fail("a malformed second statement must not be accepted")
    Err(error) => inspect(error.category().name(), content="parser")
  }
  inspect(text_of(run(db, "SELECT count(*) FROM before_parse")), content="1")
  // An execution error in the middle: the statement after it does not run.
  match
    db.execute(
      "CREATE TABLE batch_kept AS SELECT 1 AS a; INSERT INTO nope VALUES (1); CREATE TABLE batch_later AS SELECT 2",
    ) {
    Ok(_) => fail("a batch with a failing statement must not be accepted")
    Err(error) => inspect(error.category().name(), content="catalog")
  }
  inspect(text_of(run(db, "SELECT count(*) FROM batch_kept")), content="1")
  match db.execute("SELECT count(*) FROM batch_later") {
    Ok(_) => fail("a statement after the failing one must not run")
    Err(error) => inspect(error.category().name(), content="catalog")
  }
}

///|
test "an unterminated literal or comment rejects the whole batch before any statement runs" {
  let db = Database::new()
  // DuckDB scans the whole string before it executes any of it (measured on 2.0.0: a batch whose
  // second statement has an unterminated quote does not create the table its first statement
  // defines).
  for
    sql in [
      "CREATE TABLE before_quote AS SELECT 1 AS a; SELECT 'unterminated", "CREATE TABLE before_comment AS SELECT 1 AS a; /* unterminated",
      "CREATE TABLE before_dollar AS SELECT 1 AS a; SELECT $$unterminated",
    ] {
    match db.execute(sql) {
      Ok(_) => fail("an unterminated literal or comment must be rejected")
      Err(error) => inspect(error.category().name(), content="parser")
    }
  }
  for table_name in ["before_quote", "before_comment", "before_dollar"] {
    match db.execute("SELECT count(*) FROM " + table_name) {
      Ok(_) =>
        fail(
          "a rejected batch must not have run its first statement: " +
          table_name,
        )
      Err(error) => inspect(error.category().name(), content="catalog")
    }
  }
}
