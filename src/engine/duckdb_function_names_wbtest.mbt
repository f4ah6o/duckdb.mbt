///|
/// The error one statement answers, failing the test if it succeeded.
fn function_name_error(db : Database, sql : String) -> EngineError raise {
  match db.execute(sql) {
    Ok(_) => fail("expected an error for '" + sql + "'")
    Err(error) => error
  }
}

///|
/// The generated name table must be strictly sorted by code units: the membership test is a
/// binary search, and `String::compare` is SHORTLEX (length first), so a table that looked
/// sorted to `compare` would still be searched wrongly.
test "duckdb function names: the measured table is sorted for the binary search" {
  let names = duckdb_function_names
  inspect(names.length() > 1000, content="true")
  let mut strictly_sorted = true
  for i = 1; i < names.length(); i = i + 1 {
    if names[i - 1].lexical_compare(names[i]) >= 0 {
      strictly_sorted = false
    }
  }
  inspect(strictly_sorted, content="true")
  // Membership is decided on the lower-cased name, like DuckDB's own case-insensitive lookup.
  inspect(is_known_duckdb_function_name("abs"), content="true")
  inspect(is_known_duckdb_function_name("ABS"), content="true")
  inspect(is_known_duckdb_function_name("uuid"), content="true")
  inspect(is_known_duckdb_function_name("array_distance"), content="true")
  inspect(is_known_duckdb_function_name("variance"), content="true")
  inspect(is_known_duckdb_function_name("list_sum"), content="true")
  // A name DuckDB 2.0.1 does not have, and a plausible misspelling of `replace`.
  inspect(is_known_duckdb_function_name("replacezxcv"), content="false")
  inspect(is_known_duckdb_function_name("not_a_function"), content="false")
  inspect(is_known_duckdb_function_name("list_length"), content="false")
}

///|
/// Syntax-level forms DuckDB resolves without a `duckdb_functions()` row must still count as
/// known names: their absence from the table is not evidence that DuckDB lacks them, and the
/// engine's parser represents several of them as call nodes.
test "duckdb function names: syntax-level forms are known without a catalog row" {
  for
    name in [
      "grouping", "grouping_id", "try", "any", "all", "some", "cube", "rollup",
    ] {
    inspect(is_known_duckdb_function_name(name), content="true")
  }
}

///|
/// A name DuckDB does not have is the Catalog error, with DuckDB's measured wording. Measured on
/// 2.0.1: `SELECT replacezxcv('a', 'b')` is `Catalog Error: Scalar Function with name
/// replacezxcv does not exist!`, and the struct-field spelling
/// `filename.replacezxcv('a', 'b')` answers the same base message.
test "duckdb function names: a name DuckDB lacks is a Catalog error" {
  let db = Database::new()
  let error = function_name_error(db, "select replacezxcv('a', 'b')")
  inspect(error.category().name(), content="catalog")
  inspect(
    error
    .message()
    .contains("Scalar Function with name replacezxcv does not exist!"),
    content="true",
  )
  let dotted = function_name_error(
    db, "select filename.replacezxcv('a', 'b') from (values ('xxxx')) t(\"filename\")",
  )
  inspect(dotted.category().name(), content="catalog")
  inspect(
    dotted
    .message()
    .contains("Scalar Function with name replacezxcv does not exist!"),
    content="true",
  )
}

///|
/// A REAL DuckDB function this engine has not implemented must not become a Catalog error: the
/// engine refuses it by name, so the gap stays a task instead of claiming DuckDB has no such
/// function. Measured on 2.0.1: `uuid()` and `json_extract('{}', '$')` both
/// execute there.
test "duckdb function names: an unimplemented function stays a named refusal" {
  let db = Database::new()
  for sql in ["select uuid()", "select json_extract('{}', '$')"] {
    let error = function_name_error(db, sql)
    inspect(error.category().name(), content="not_supported")
  }
  // The parser records grouping-set syntax as call nodes rather than as unknown names, so a shape
  // the expansion cannot answer stays a named refusal. CUBE/ROLLUP/GROUPING SETS over plain
  // columns ARE implemented (their own wbtest covers the measured rows); an expression key is
  // the refusal, because the keys are matched to GROUPING() by column name.
  let cube = function_name_error(
    db, "select g from (values (1)) t(g) group by grouping sets ((g + 1), ())",
  )
  inspect(cube.category().name(), content="not_supported")
  let quantified = function_name_error(db, "select 1 > any([1, 2])")
  inspect(quantified.category().name(), content="not_supported")
}

///|
/// A macro that exists with a different arity is DuckDB's Binder error, not an unknown name:
/// measured on 2.0.1, `CREATE MACRO m(x) AS x + 1; SELECT m(2, 3)` is `Binder Error: Macro m()
/// does not support the supplied arguments.`
test "duckdb function names: a macro's arity mismatch is a Binder error" {
  let db = Database::new()
  match db.execute("CREATE MACRO m(x) AS x + 1") {
    Ok(_) => ()
    Err(error) => fail("macro creation failed: " + error.message())
  }
  let error = function_name_error(db, "SELECT m(2, 3)")
  inspect(error.category().name(), content="binder")
  inspect(
    error
    .message()
    .contains("Macro m() does not support the supplied arguments"),
    content="true",
  )
}
