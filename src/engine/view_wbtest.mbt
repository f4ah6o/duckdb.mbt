///|
/// Render a result as canonical text, or its error category.
fn vw_render(output : QueryOutput) -> String {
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
fn vw_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => vw_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// A view is created, read, replaced and dropped. Every expectation here was measured on DuckDB
/// 2.0.1 through @duckdb/node-api.
test "create view: rows, replacement and drops" {
  let db = Database::new()
  inspect(
    vw_run(db, "CREATE TABLE t(a INTEGER, b VARCHAR)"),
    content="(no rows)",
  )
  inspect(vw_run(db, "INSERT INTO t VALUES (1, 'x')"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE VIEW v AS SELECT a, b, a + 1 AS c FROM t"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT * FROM v"), content="1 | x | 2")
  // A plain CREATE of an existing view is a Catalog error, and the old definition stays.
  inspect(
    vw_run(db, "CREATE VIEW v AS SELECT a FROM t"),
    content="ERROR[catalog]",
  )
  inspect(vw_run(db, "SELECT * FROM v"), content="1 | x | 2")
  // OR REPLACE switches the definition, column names included.
  inspect(
    vw_run(db, "CREATE OR REPLACE VIEW v AS SELECT b AS bb FROM t"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT * FROM v"), content="x")
  inspect(vw_run(db, "SELECT a FROM v"), content="ERROR[binder]")
  // DROP TABLE names a table; the object is a view, so the kind mismatch is an error even with
  // IF EXISTS (measured). DROP VIEW removes it.
  inspect(vw_run(db, "DROP TABLE v"), content="ERROR[catalog]")
  inspect(vw_run(db, "DROP VIEW IF EXISTS v"), content="(no rows)")
  inspect(vw_run(db, "DROP VIEW IF EXISTS v"), content="(no rows)")
  inspect(vw_run(db, "DROP VIEW v"), content="ERROR[catalog]")
}

///|
/// DuckDB binds the body at CREATE but re-binds it at every reference. Both halves are visible:
/// a view naming a missing table is rejected by the CREATE, and a view whose base is dropped
/// later becomes a Catalog error only when it is read.
test "create view: bound at create, re-bound at use" {
  let db = Database::new()
  inspect(
    vw_run(db, "CREATE VIEW missing AS SELECT * FROM nope"),
    content="ERROR[catalog]",
  )
  inspect(vw_run(db, "CREATE TABLE base(a INTEGER)"), content="(no rows)")
  inspect(vw_run(db, "INSERT INTO base VALUES (1)"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE VIEW vb AS SELECT * FROM base"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT * FROM vb"), content="1")
  inspect(vw_run(db, "DROP TABLE base"), content="(no rows)")
  inspect(vw_run(db, "SELECT * FROM vb"), content="ERROR[catalog]")
  // Re-creating the base with an extra column makes it appear in the view's `SELECT *`: the
  // view is not a snapshot of the schema it was created against.
  inspect(
    vw_run(db, "CREATE TABLE base(a INTEGER, b INTEGER)"),
    content="(no rows)",
  )
  inspect(vw_run(db, "INSERT INTO base VALUES (2, 3)"), content="(no rows)")
  inspect(vw_run(db, "SELECT * FROM vb"), content="2 | 3")
  // A view whose body names a missing column is a Binder error at CREATE.
  inspect(
    vw_run(db, "CREATE VIEW bad AS SELECT nope FROM base"),
    content="ERROR[binder]",
  )
}

///|
/// The column alias list is a positional PREFIX: fewer names than columns renames the first
/// ones and leaves the rest (measured on 2.0.1), while more names than columns is a Binder
/// error.
test "create view: column alias list" {
  let db = Database::new()
  inspect(
    vw_run(db, "CREATE TABLE ct(a INTEGER, b VARCHAR)"),
    content="(no rows)",
  )
  inspect(vw_run(db, "INSERT INTO ct VALUES (1, 'x')"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE VIEW vc2(x) AS SELECT a, b FROM ct"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT x, b FROM vc2"), content="1 | x")
  inspect(vw_run(db, "SELECT * FROM vc2"), content="1 | x")
  inspect(
    vw_run(db, "CREATE VIEW vc3(x, y, z) AS SELECT a FROM ct"),
    content="ERROR[binder]",
  )
  // An empty list is a syntax error, not "no aliases".
  inspect(
    vw_run(db, "CREATE VIEW vc0() AS SELECT a FROM ct"),
    content="ERROR[parser]",
  )
}

///|
/// TEMP objects live in the session schema and shadow the persistent object of the same name;
/// DROP removes the shadow first (measured on 2.0.1).
test "create view: temp table and temp view scoping" {
  let db = Database::new()
  inspect(vw_run(db, "CREATE TABLE t(a INTEGER)"), content="(no rows)")
  inspect(vw_run(db, "INSERT INTO t VALUES (1)"), content="(no rows)")
  inspect(vw_run(db, "CREATE TEMP TABLE t(a INTEGER)"), content="(no rows)")
  inspect(vw_run(db, "INSERT INTO t VALUES (2)"), content="(no rows)")
  inspect(vw_run(db, "SELECT * FROM t"), content="2")
  inspect(
    vw_run(db, "CREATE VIEW v AS SELECT 'main' AS w"),
    content="(no rows)",
  )
  inspect(
    vw_run(db, "CREATE TEMP VIEW v AS SELECT 'temp' AS w"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT * FROM v"), content="temp")
  inspect(vw_run(db, "DROP VIEW v"), content="(no rows)")
  inspect(vw_run(db, "SELECT * FROM v"), content="main")
  inspect(vw_run(db, "DROP TABLE t"), content="(no rows)")
  inspect(vw_run(db, "SELECT * FROM t"), content="1")
}

///|
/// The name space is shared between tables and views: creating one kind over the other is a
/// Catalog error, and so is replacing across kinds.
test "create view: shared name space across object kinds" {
  let db = Database::new()
  inspect(vw_run(db, "CREATE TABLE otbl(a INTEGER)"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE VIEW otbl AS SELECT 1 AS z"),
    content="ERROR[catalog]",
  )
  inspect(
    vw_run(db, "CREATE OR REPLACE VIEW otbl AS SELECT 1 AS z"),
    content="ERROR[catalog]",
  )
  inspect(vw_run(db, "SELECT * FROM otbl"), content="(no rows)")
  inspect(vw_run(db, "CREATE VIEW oview AS SELECT 1 AS q"), content="(no rows)")
  inspect(vw_run(db, "CREATE TABLE oview(x INTEGER)"), content="ERROR[catalog]")
  inspect(
    vw_run(db, "CREATE OR REPLACE TABLE oview AS SELECT 2 AS w"),
    content="ERROR[catalog]",
  )
  inspect(vw_run(db, "DROP VIEW otbl"), content="ERROR[catalog]")
}

///|
/// `CREATE TABLE ... AS SELECT` derives its column types from the query; TEMP CTAS is the
/// session-schema spelling of the same statement.
test "create table as select: inferred column types" {
  let db = Database::new()
  inspect(
    vw_run(
      db, "CREATE TABLE c1 AS SELECT 1 AS i, 1.5 AS d, 'x' AS s, true AS bo",
    ),
    content="(no rows)",
  )
  inspect(
    vw_run(db, "SELECT typeof(i), typeof(d), typeof(s), typeof(bo) FROM c1"),
    content="INTEGER | DECIMAL(2,1) | VARCHAR | BOOLEAN",
  )
  inspect(
    vw_run(db, "CREATE TEMP TABLE c2 AS SELECT 7 AS i"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT typeof(i) FROM c2"), content="INTEGER")
  inspect(vw_run(db, "CREATE TABLE c3 AS SELECT 1 AS x"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE OR REPLACE TABLE c3 AS SELECT 'a' AS y"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT typeof(y), y FROM c3"), content="VARCHAR | a")
  // A TEMP table of a persistent name is allowed: the schemas are separate, and the temp one
  // shadows the persistent one in unqualified lookups.
  inspect(
    vw_run(db, "CREATE TEMP TABLE c3 AS SELECT 9 AS t"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT t FROM c3"), content="9")
}

///|
/// A view may read another view, and its columns carry the qualifier of the view name (or of
/// the FROM alias).
test "create view: view over view and qualifiers" {
  let db = Database::new()
  inspect(vw_run(db, "CREATE VIEW vv1 AS SELECT 1 AS a"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE VIEW vv2 AS SELECT a + 1 AS b FROM vv1"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT * FROM vv2"), content="2")
  inspect(vw_run(db, "SELECT vv2.b FROM vv2"), content="2")
  inspect(vw_run(db, "SELECT x.b FROM vv2 x"), content="2")
  inspect(vw_run(db, "SELECT * FROM vv2 WHERE b = 2"), content="2")
}

///|
/// A view that names itself (directly or through another view) is ACCEPTED at CREATE -- the body
/// binds against the previous definition -- and refused with a Binder error at the next
/// reference, which is what DuckDB 2.0.1 measures: "infinite recursion detected: attempting to
/// recursively bind view". The engine expands a view where it is named, so the refusal has to be
/// explicit; without it the expansion would exhaust the stack.
test "create view: self-reference is refused at the reference" {
  let db = Database::new()
  inspect(vw_run(db, "CREATE TABLE base(a INTEGER)"), content="(no rows)")
  inspect(vw_run(db, "INSERT INTO base VALUES (1)"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE VIEW sv AS SELECT * FROM base"),
    content="(no rows)",
  )
  inspect(
    vw_run(db, "CREATE OR REPLACE VIEW sv AS SELECT a + 10 AS a FROM sv"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT * FROM sv"), content="ERROR[binder]")
  // The failure path leaves the catalog usable: the expansion stack is emptied again.
  inspect(vw_run(db, "SELECT 1"), content="1")
  // Mutual recursion has the same rule.
  inspect(vw_run(db, "CREATE VIEW va AS SELECT 1 AS x"), content="(no rows)")
  inspect(vw_run(db, "CREATE VIEW vb AS SELECT * FROM va"), content="(no rows)")
  inspect(
    vw_run(db, "CREATE OR REPLACE VIEW va AS SELECT * FROM vb"),
    content="(no rows)",
  )
  inspect(vw_run(db, "SELECT * FROM va"), content="ERROR[binder]")
  inspect(vw_run(db, "SELECT 2"), content="2")
  // The reference path refuses it the same way, so neither route can recurse silently.
  match db.execute_reference("SELECT * FROM vb") {
    Ok(_) => fail("the reference path expanded a recursive view")
    Err(error) => inspect(error.category().name(), content="binder")
  }
}
