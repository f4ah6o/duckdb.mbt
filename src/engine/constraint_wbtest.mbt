///|
/// `CREATE TABLE` column constraints: NOT NULL and UNIQUE are parsed, recorded on the table,
/// and enforced on every stored row.
///
/// Measured on DuckDB 2.0.0: a NULL in a NOT NULL column is
/// `NOT NULL constraint failed: <table>.<column>`, a duplicate value in a UNIQUE column is
/// `Duplicate key "<column>: <value>" violates unique constraint.`, several NULLs are allowed
/// in a UNIQUE column, and both checks apply to UPDATE as well as INSERT. Errors are compared
/// by category, never by message text; the message is asserted here only to pin which
/// constraint fired.

///|
/// Run one statement and render its rows, or the error category plus message.
fn ct_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_duckdb_string())
          }
          rows.push(cells.join(" | "))
        }
      }
      if rows.length() == 0 {
        "(no rows)"
      } else {
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
  }
}

///|
/// Column DEFAULTs, measured on 2.0.1: an INSERT that does not write a column stores its
/// default (NULL when it has none), `INSERT ... (cols)` fills the rest from their defaults, a
/// default that cannot be cast to the column type is a Conversion error at CREATE, and a
/// positional INSERT still requires one value per column (DuckDB: "table d has 2 columns but 1
/// values were supplied").
test "column DEFAULTs fill the columns an INSERT does not write" {
  let db = Database::new()
  inspect(
    ct_run(
      db, "CREATE TABLE s(i ROW(a INT, b INT, c INT) DEFAULT ({'a': 7}), j INT DEFAULT 42, k INT DEFAULT 99)",
    ),
    content="(no rows)",
  )
  inspect(
    ct_run(db, "INSERT INTO s BY NAME SELECT {'b': 12} AS i, 10 AS k"),
    content="(no rows)",
  )
  inspect(
    ct_run(db, "INSERT INTO s BY NAME SELECT {'a': 11} AS i"),
    content="(no rows)",
  )
  inspect(
    ct_run(db, "SELECT * FROM s ORDER BY k, i.a NULLS LAST"),
    content="{'a': NULL, 'b': 12, 'c': NULL} | 42 | 10\n{'a': 11, 'b': NULL, 'c': NULL} | 42 | 99",
  )
  inspect(
    ct_refusal(db, "CREATE TABLE bad(x INT DEFAULT 'abc')"),
    content="ERROR[conversion] could not cast 'abc' to BIGINT",
  )
}

///|
/// The feature name of a named refusal, or the plain error category when it is not one.
fn ct_refusal(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(_) => "PASSED"
    Err(error) =>
      match error {
        NotSupported(feature~, ..) => feature
        _ => "ERROR[" + error.category().name() + "] " + error.message()
      }
  }
}

///|
fn ct_kind_text(kind : ColumnConstraintKind) -> String {
  match kind {
    NotNull => "NOT NULL"
    Unique => "UNIQUE"
    PrimaryKey => "PRIMARY KEY"
  }
}

///|
test "CREATE TABLE records column NOT NULL and UNIQUE and enforces them on INSERT" {
  let db = Database::new()
  inspect(
    ct_run(
      db, "CREATE TABLE IF NOT EXISTS presentations(presentation_date DATE NOT NULL UNIQUE, author VARCHAR NOT NULL, title VARCHAR NOT NULL, bio VARCHAR, abstract VARCHAR, zoom_link VARCHAR)",
    ),
    content="(no rows)",
  )
  // The constraints are recorded on the catalog entry, not parsed and dropped.
  let recorded : Array[String] = []
  for constraint in db.tables[0].constraints {
    recorded.push(constraint.column + ":" + ct_kind_text(constraint.kind))
  }
  inspect(
    recorded.join(", "),
    content="presentation_date:NOT NULL, presentation_date:UNIQUE, author:NOT NULL, title:NOT NULL",
  )
  inspect(
    ct_run(
      db, "INSERT INTO presentations VALUES ('2020-05-29', 'Eduardo Pena', 'Analytical Query Processing', NULL, 'abstract', 'https://zoom.us/j/7845983526')",
    ),
    content="(no rows)",
  )
  // A NULL in a NOT NULL column is a constraint error, and the message names the column.
  inspect(
    ct_run(
      db, "INSERT INTO presentations VALUES (NULL, 'x', 'y', NULL, NULL, NULL)",
    ),
    content="ERROR[constraint] NOT NULL constraint failed: presentations.presentation_date",
  )
  inspect(
    ct_run(
      db, "INSERT INTO presentations VALUES ('2020-05-30', NULL, 'y', NULL, NULL, NULL)",
    ),
    content="ERROR[constraint] NOT NULL constraint failed: presentations.author",
  )
  // A duplicate value in a UNIQUE column is a constraint error.
  inspect(
    ct_run(
      db, "INSERT INTO presentations VALUES ('2020-05-29', 'Other', 'Other title', NULL, NULL, NULL)",
    ),
    content="ERROR[constraint] Duplicate key \"presentation_date: 2020-05-29\" violates unique constraint.",
  )
  // The failed inserts left the table unchanged.
  inspect(ct_run(db, "SELECT count(*) FROM presentations"), content="1")
}

///|
test "UNIQUE permits several NULLs but not two equal non-NULL values in one statement" {
  let db = Database::new()
  ignore(ct_run(db, "CREATE TABLE q(a INTEGER UNIQUE)"))
  inspect(ct_run(db, "INSERT INTO q VALUES (NULL)"), content="(no rows)")
  inspect(ct_run(db, "INSERT INTO q VALUES (NULL)"), content="(no rows)")
  inspect(ct_run(db, "SELECT count(*) FROM q"), content="2")
  inspect(
    ct_run(db, "INSERT INTO q VALUES (1), (1)"),
    content="ERROR[constraint] PRIMARY KEY or UNIQUE constraint violation: duplicate key \"1\"",
  )
  // A staged multi-row insert is all-or-nothing: the first row is not kept when the second fails.
  inspect(ct_run(db, "SELECT count(*) FROM q"), content="2")
  inspect(ct_run(db, "INSERT INTO q VALUES (1)"), content="(no rows)")
  inspect(
    ct_run(db, "INSERT INTO q SELECT 1 FROM range(1) t(i)"),
    content="ERROR[constraint] Duplicate key \"a: 1\" violates unique constraint.",
  )
}

///|
test "UPDATE honours the same constraints; DELETE does not need to" {
  let db = Database::new()
  ignore(ct_run(db, "CREATE TABLE q(a INTEGER NOT NULL UNIQUE)"))
  ignore(ct_run(db, "INSERT INTO q VALUES (1), (2)"))
  inspect(
    ct_run(db, "UPDATE q SET a = NULL WHERE a = 2"),
    content="ERROR[constraint] NOT NULL constraint failed: q.a",
  )
  inspect(
    ct_run(db, "UPDATE q SET a = 1 WHERE a = 2"),
    content="ERROR[constraint] Duplicate key \"a: 1\" violates unique constraint.",
  )
  // A rewrite that keeps the rows distinct succeeds.
  inspect(ct_run(db, "UPDATE q SET a = 3 WHERE a = 2"), content="1")
  inspect(ct_run(db, "SELECT a FROM q ORDER BY a"), content="1\n3")
  // DELETE removes rows and keeps the surviving state valid.
  inspect(ct_run(db, "DELETE FROM q WHERE a = 1"), content="1")
  inspect(ct_run(db, "SELECT a FROM q ORDER BY a"), content="3")
  inspect(ct_run(db, "INSERT INTO q VALUES (1)"), content="(no rows)")
}

///|
/// A COLUMN-level `PRIMARY KEY` is NOT NULL plus UNIQUE, with DuckDB's own sentences for each.
/// Every expectation below was measured on 2.0.1: a NULL is the NOT NULL failure, a duplicate
/// against a stored row is `Duplicate key "... " violates primary key constraint.`, and a
/// duplicate inside one INSERT is the batch sentence.
test "PRIMARY KEY is NOT NULL plus UNIQUE, with the primary-key message" {
  let db = Database::new()
  inspect(
    ct_run(db, "CREATE TABLE tbl2 (a INTEGER, b INTEGER PRIMARY KEY)"),
    content="(no rows)",
  )
  let recorded : Array[String] = []
  for constraint in db.tables[0].constraints {
    recorded.push(constraint.column + ":" + ct_kind_text(constraint.kind))
  }
  inspect(recorded.join(", "), content="b:PRIMARY KEY")
  // PRIMARY KEY implies NOT NULL, and DuckDB words it as the NOT NULL failure.
  inspect(
    ct_run(db, "INSERT INTO tbl2 VALUES (NULL, NULL)"),
    content="ERROR[constraint] NOT NULL constraint failed: tbl2.b",
  )
  // A non-NULL key is accepted, including through `INSERT ... BY NAME`.
  inspect(
    ct_run(db, "INSERT INTO tbl2 BY NAME (SELECT 22 AS b)"),
    content="(no rows)",
  )
  inspect(ct_run(db, "SELECT a, b FROM tbl2"), content="NULL | 22")
  // A duplicate against a STORED row names the column and says "primary key".
  inspect(
    ct_run(db, "INSERT INTO tbl2 VALUES (1, 22)"),
    content="ERROR[constraint] Duplicate key \"b: 22\" violates primary key constraint.",
  )
  // A duplicate inside ONE batch keeps DuckDB's multi-row sentence (no column, no period).
  inspect(
    ct_run(db, "INSERT INTO tbl2 VALUES (1, 30), (2, 30)"),
    content="ERROR[constraint] PRIMARY KEY or UNIQUE constraint violation: duplicate key \"30\"",
  )
  // The failed batches left the table unchanged.
  inspect(ct_run(db, "SELECT count(*) FROM tbl2"), content="1")
}

///|
/// The PRIMARY KEY rules apply to UPDATE and to the ALTER COLUMN TYPE rejection, exactly as the
/// UNIQUE ones do (measured on 2.0.1).
test "PRIMARY KEY applies to UPDATE and refuses ALTER COLUMN TYPE" {
  let db = Database::new()
  inspect(
    ct_run(db, "CREATE TABLE z(a INTEGER PRIMARY KEY)"),
    content="(no rows)",
  )
  inspect(ct_run(db, "INSERT INTO z VALUES (1), (2)"), content="(no rows)")
  inspect(
    ct_run(db, "UPDATE z SET a = NULL WHERE a = 2"),
    content="ERROR[constraint] NOT NULL constraint failed: z.a",
  )
  inspect(
    ct_run(db, "UPDATE z SET a = 1 WHERE a = 2"),
    content="ERROR[constraint] Duplicate key \"a: 1\" violates primary key constraint.",
  )
  inspect(ct_run(db, "UPDATE z SET a = 3 WHERE a = 2"), content="1")
  inspect(ct_run(db, "SELECT a FROM z ORDER BY a"), content="1\n3")
  // Changing the type of a PRIMARY KEY column is DuckDB's Binder error (one message for UNIQUE
  // and PRIMARY KEY).
  inspect(
    ct_run(db, "ALTER TABLE z ALTER COLUMN a TYPE BIGINT USING (a)"),
    content="ERROR[binder] Cannot change the type of a column that has a UNIQUE or PRIMARY KEY constraint specified",
  )
}

///|
test "constraint forms this engine does not record are refused by name" {
  let db = Database::new()
  // DEFAULT is implemented now (the INSERT that omits the column stores it), so the refused
  // shape here is CHECK, which would have to be evaluated on every stored row.
  inspect(
    ct_refusal(db, "CREATE TABLE p(a INTEGER CHECK (a > 0))"),
    content="column constraint: CHECK",
  )
  // A TABLE-level PRIMARY KEY names a column SET (multi-column keys included), which is a
  // different constraint from the column-level form implemented above; it stays refused.
  inspect(
    ct_refusal(db, "CREATE TABLE p(a INTEGER, b INTEGER, PRIMARY KEY (a, b))"),
    content="table-level constraint in CREATE TABLE",
  )
  inspect(
    ct_refusal(db, "CREATE TABLE p(a INTEGER, UNIQUE (a))"),
    content="table-level constraint in CREATE TABLE",
  )
  // `PRIMARY` without the KEY word is a syntax error in DuckDB (measured on 2.0.1), not a
  // constraint with an implied KEY.
  let missing_key = match db.execute("CREATE TABLE p(a INTEGER PRIMARY)") {
    Ok(_) => "PASSED"
    Err(error) => error.category().name()
  }
  inspect(missing_key, content="parser")
  // Explicit NULL is DuckDB's spelling of the default and records nothing.
  inspect(ct_run(db, "CREATE TABLE p(a INTEGER NULL)"), content="(no rows)")
  inspect(ct_run(db, "INSERT INTO p VALUES (NULL)"), content="(no rows)")
}
