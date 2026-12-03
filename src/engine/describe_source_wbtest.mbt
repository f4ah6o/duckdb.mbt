///|
/// `FROM (DESCRIBE <query>)`: DuckDB's DESCRIBE relation as a FROM source.
///
/// The expected values were recorded from DuckDB 2.0.1 (the pinned oracle), whose output columns
/// are `column_name`, `column_type`, `null`, `key`, `default`, `extra`, all VARCHAR. The corpus
/// expectations for `select_star_similar_to_full_match.test` are the judged authority for the
/// shape that motivated this: `SELECT column_name FROM (DESCRIBE SELECT * SIMILAR TO 'b' FROM t)`.

///|
test "describe source: the six columns and their values" {
  let db = Database::new()
  let output = run(db, "SELECT * FROM (DESCRIBE SELECT 1 AS a)")
  inspect(
    output.names.join(","),
    content="column_name,column_type,null,key,default,extra",
  )
  inspect(
    output.types.map(fn(type_) { type_.sql_name() }).join(","),
    content="VARCHAR,VARCHAR,VARCHAR,VARCHAR,VARCHAR,VARCHAR",
  )
  // A query's columns are always nullable and carry no key, default or extra.
  inspect(text_of(output), content="a|INTEGER|YES|NULL|NULL|NULL")
}

///|
test "describe source: one row per output column, in projection order" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT column_name, column_type FROM (DESCRIBE SELECT 1 AS a, 'x' AS b, NULL AS c, 1.5 AS d, true AS e, DATE '2020-01-01' AS f)",
      ),
    ),
    // The untyped NULL column prints its unspellable type QUOTED, as DuckDB does.
    content="a|INTEGER ; b|VARCHAR ; c|\"NULL\" ; d|DECIMAL(2,1) ; e|BOOLEAN ; f|DATE",
  )
}

///|
/// DESCRIBE answers a query's SCHEMA, so the inner query is planned but not evaluated: a value
/// that would raise at execution must still be describable. DuckDB 2.0.1 measures exactly this
/// (`DESCRIBE SELECT 1/0 AS a` reports DOUBLE).
test "describe source: the inner query is not evaluated" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "SELECT column_name, column_type FROM (DESCRIBE SELECT 1/0 AS a)"),
    ),
    content="a|DOUBLE",
  )
}

///|
/// A column list on the source renames the six DESCRIBE columns, like any derived table.
test "describe source: an alias column list renames the columns" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "SELECT name FROM (DESCRIBE SELECT 1 AS a) d(name, ty, nullable, key, default_, extra)",
      ),
    ),
    content="a",
  )
}

///|
/// The relation is the query's schema, not its rows: the same DESCRIBE answers one row whether
/// the described query would return zero, one or many rows.
test "describe source: rows do not affect the description" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE t(ab INTEGER, b INTEGER, bc INTEGER)"))
  ignore(run(db, "INSERT INTO t VALUES (1, 2, 3), (4, 5, 6)"))
  // The corpus shape: `* SIMILAR TO` full-matches the column NAME, so only `b` is described.
  inspect(
    text_of(
      run(
        db, "SELECT column_name FROM (DESCRIBE SELECT * SIMILAR TO 'b' FROM t)",
      ),
    ),
    content="b",
  )
  inspect(
    text_of(
      run(
        db, "SELECT column_name FROM (DESCRIBE SELECT regexp_full_match(*, 'b') FROM t)",
      ),
    ),
    content="b",
  )
  // A table with no rows describes identically to one with rows.
  ignore(run(db, "CREATE TABLE empty_t(ab INTEGER, b INTEGER, bc INTEGER)"))
  inspect(
    text_of(
      run(
        db, "SELECT column_name FROM (DESCRIBE SELECT * SIMILAR TO 'b.*' FROM empty_t) ORDER BY 1",
      ),
    ),
    content="b ; bc",
  )
}

///|
/// Both execution routes see the same DESCRIBE relation: the reference path computes the schema
/// through the same plan-derived names and types, so a schema is never answered differently by
/// the route that walks the AST.
test "describe source: the reference path agrees with the plan path" {
  let db = Database::new()
  let sql = "SELECT column_name, column_type, null, key, default, extra FROM (DESCRIBE SELECT 1 AS a, 'x' AS b) d ORDER BY column_name"
  let planned = text_of(run(db, sql))
  let reference = match db.execute_reference(sql) {
    Ok(output) => text_of(output)
    Err(error) => fail("the reference route refused: " + error.message())
  }
  inspect(reference, content=planned)
}

///|
/// Only a QUERY is implemented. `DESCRIBE <table>` reports catalogue details (key, default and
/// per-column nullability) this engine does not model, so it is refused by name instead of being
/// answered from a guessed schema.
test "describe source: DESCRIBE of a table is refused by name" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE t(ab INTEGER, b INTEGER)"))
  match db.execute("SELECT * FROM (DESCRIBE t)") {
    Ok(_) => fail("DESCRIBE of a table was accepted")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) =>
          inspect(feature, content="DESCRIBE of a table or view")
        _ => fail("DESCRIBE of a table failed as " + error.category().name())
      }
  }
}

///|
/// `SUMMARIZE` is its own statement with its own statistics columns, not a schema relation. It
/// stays refused by name so the unsupported report names the missing feature.
test "describe source: SUMMARIZE as a FROM source is refused by name" {
  let db = Database::new()
  match db.execute("SELECT column_name FROM (SUMMARIZE (SELECT 1))") {
    Ok(_) => fail("SUMMARIZE as a FROM source was accepted")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) => inspect(feature, content="SUMMARIZE")
        _ => fail("SUMMARIZE failed as " + error.category().name())
      }
  }
}
