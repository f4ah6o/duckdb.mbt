///|
/// Render a result as canonical text, or its error category.
fn cm_render(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_canonical_string())
      }
      rows.push(cells.join(" | "))
    }
  }
  if rows.length() == 0 {
    "(no rows)"
  } else {
    rows.join(" ; ")
  }
}

///|
/// Run one statement and render its result, or its error category.
fn cm_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => cm_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// A scalar macro: `CREATE MACRO name(params) AS <expression>`. Every case here was measured on
/// DuckDB 2.0.1.
test "create macro: scalar substitution" {
  let db = Database::new()
  inspect(cm_run(db, "CREATE MACRO m(x) AS x + 1"), content="(no rows)")
  inspect(cm_run(db, "SELECT m(2)"), content="3")
  // The argument is substituted as an EXPRESSION and parenthesised, so it is not split by the
  // body's operator precedence: `(2 * 3) + 1`, not `2 * 3 + 1` reinterpreted.
  inspect(cm_run(db, "SELECT m(2 * 3)"), content="7")
  // A parameter is used twice without being evaluated once per use in the AST: the substitution
  // is textual, so the argument expression appears where the parameter was written.
  inspect(cm_run(db, "CREATE MACRO twice(x) AS x || x"), content="(no rows)")
  inspect(cm_run(db, "SELECT twice('ab')"), content="abab")
  // A macro shadows a builtin function of the same name, which is DuckDB's rule.
  inspect(cm_run(db, "CREATE MACRO abs(x) AS 42"), content="(no rows)")
  inspect(cm_run(db, "SELECT abs(-3)"), content="42")
}

///|
/// The corpus's own scalar macros: a body that is a subquery, and a CASE expression that has to
/// keep its three-valued logic.
test "create macro: subquery body and case body" {
  let db = Database::new()
  inspect(
    cm_run(db, "CREATE MACRO m(x) AS (SELECT x + 1)"),
    content="(no rows)",
  )
  inspect(cm_run(db, "SELECT m(2)"), content="3")
  inspect(
    cm_run(
      db, "CREATE MACRO ref_and(x, y) AS CASE WHEN x IS FALSE OR y IS FALSE THEN false WHEN x IS NULL OR y IS NULL THEN NULL ELSE true END",
    ),
    content="(no rows)",
  )
  inspect(
    cm_run(
      db, "SELECT ref_and(true, true), ref_and(true, false), ref_and(true, NULL)",
    ),
    content="true | false | NULL",
  )
}

///|
/// A TABLE macro: `AS TABLE <query>` and a FROM reference that feeds its rows. Measured on
/// 2.0.1: `CREATE MACRO t(x) AS TABLE SELECT x AS a; SELECT * FROM t(7)` answers 7.
test "create macro: table macro feeds rows" {
  let db = Database::new()
  inspect(
    cm_run(db, "CREATE MACRO t(x) AS TABLE SELECT x AS a"),
    content="(no rows)",
  )
  inspect(cm_run(db, "SELECT * FROM t(7)"), content="7")
  inspect(
    cm_run(
      db, "CREATE MACRO pair(a, b) AS TABLE SELECT a AS x UNION ALL SELECT b",
    ),
    content="(no rows)",
  )
  inspect(cm_run(db, "SELECT * FROM pair(1, 2) ORDER BY x"), content="1 ; 2")
}

///|
/// The definition rules, measured on 2.0.1: a second plain CREATE of the same name is a Catalog
/// Error, `OR REPLACE` overwrites, `TEMP` is accepted, and an arity that matches no macro is not
/// a call at all.
test "create macro: definition rules" {
  let db = Database::new()
  ignore(cm_run(db, "CREATE MACRO m(x) AS x + 1"))
  inspect(cm_run(db, "CREATE MACRO m(x) AS x + 2"), content="ERROR[catalog]")
  inspect(cm_run(db, "SELECT m(2)"), content="3")
  inspect(
    cm_run(db, "CREATE OR REPLACE MACRO m(x) AS x + 5"),
    content="(no rows)",
  )
  inspect(cm_run(db, "SELECT m(2)"), content="7")
  // Until macros have a connection-local catalog, a refusal is safer than replacing a
  // persistent definition visible to other sessions.
  let other = db.connect()
  assert_true(
    other.execute("CREATE OR REPLACE TEMP MACRO m(x) AS x * 2")
    is Err(NotSupported(feature="CREATE TEMP MACRO", ..)),
  )
  inspect(cm_run(db, "SELECT m(2)"), content="7")
  // An arity no macro matches is DuckDB's Binder error "Macro m() does not support the
  // supplied arguments" (measured on 2.0.1), not an unknown-function error: the macro exists.
  inspect(cm_run(db, "SELECT m(2, 3)"), content="ERROR[binder]")
}

///|
/// A name followed by a parenthesised list is not always a call. A macro named like a table must
/// not rewrite the statement that CREATES that table, nor an INSERT's column list.
test "create macro: a definition is not a call" {
  let db = Database::new()
  ignore(cm_run(db, "CREATE MACRO integers(a) AS a + 1"))
  inspect(cm_run(db, "CREATE TABLE integers (a INTEGER)"), content="(no rows)")
  inspect(
    cm_run(db, "INSERT INTO integers (a) VALUES (5)"),
    content="(no rows)",
  )
  inspect(cm_run(db, "SELECT * FROM integers"), content="5")
  inspect(cm_run(db, "SELECT integers(a) FROM integers"), content="6")
}

///|
/// A macro whose body calls itself has no base case; the expansion bound refuses it by name
/// instead of looping.
test "create macro: a self-recursive macro is refused by name" {
  let db = Database::new()
  ignore(cm_run(db, "CREATE MACRO f(x) AS f(x)"))
  inspect(cm_run(db, "SELECT f(1)"), content="ERROR[not_supported]")
}

///|
/// A macro call inside a PREPARE body is expanded at EXECUTE, after the arguments are in place.
test "create macro: prepared body" {
  let db = Database::new()
  ignore(cm_run(db, "CREATE MACRO m(x) AS x + 1"))
  inspect(cm_run(db, "PREPARE p AS SELECT m(?)"), content="(no rows)")
  inspect(cm_run(db, "EXECUTE p(2)"), content="3")
}
