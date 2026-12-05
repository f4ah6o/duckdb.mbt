///|
/// Run one statement and render its result as canonical text, or its error category.
fn alias_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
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
      rows.join(" ; ")
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `CREATE TYPE <name> AS <non-ENUM type>` builds DuckDB's ALIAS type.
///
/// Measured on 2.0.1: an alias IS its base type. `typeof(1::no_modifiers)` is INTEGER, arithmetic
/// on the value is the base type's arithmetic, and the name is accepted wherever a type name is
/// (a column declaration, a LIST element). The expectations below are the oracle's answers.
test "type alias: a non-ENUM CREATE TYPE is its base type" {
  let db = Database::new()
  inspect(alias_run(db, "create type no_modifiers as integer"), content="")
  inspect(
    alias_run(db, "select typeof(1::no_modifiers), typeof(null::no_modifiers)"),
    content="INTEGER | INTEGER",
  )
  inspect(alias_run(db, "select 1::no_modifiers + 1"), content="2")
  inspect(
    alias_run(db, "create table alias_tbl (a no_modifiers, l no_modifiers[])"),
    content="",
  )
  inspect(alias_run(db, "insert into alias_tbl values (7, [1, 2])"), content="")
  inspect(
    alias_run(db, "select typeof(a), typeof(l), a, l from alias_tbl"),
    content="INTEGER | INTEGER[] | 7 | [1, 2]",
  )
  // An alias of a composite type resolves to the same composite type.
  inspect(alias_run(db, "create type ints as integer[]"), content="")
  inspect(alias_run(db, "select typeof([1, 2]::ints)"), content="INTEGER[]")
}

///|
/// The user-type namespace is shared with the ENUM types, `OR REPLACE` may change either kind into
/// the other, and a built-in type name is already taken. An alias takes no type parameters.
///
/// Measured on 2.0.1: `CREATE TYPE integer AS BIGINT` is the Catalog error
/// `Type with name "integer" already exists!`, a second `CREATE TYPE` of a live name is the same
/// error, and `NULL::no_modifiers(1)` is the Binder error
/// `Type "no_modifiers" does not take any type parameters`.
test "type alias: namespace, OR REPLACE and parameters" {
  let db = Database::new()
  // OR REPLACE changes the base type in place.
  inspect(alias_run(db, "create type nn as bigint"), content="")
  inspect(alias_run(db, "select typeof(1::nn)"), content="BIGINT")
  inspect(alias_run(db, "create type nn as integer"), content="ERROR[catalog]")
  inspect(alias_run(db, "select typeof(1::nn)"), content="BIGINT")
  inspect(alias_run(db, "create or replace type nn as integer"), content="")
  inspect(alias_run(db, "select typeof(1::nn)"), content="INTEGER")
  // A built-in type name is never available to a user type, and the failed CREATE leaves the
  // built-in alone.
  inspect(
    alias_run(db, "create type integer as bigint"),
    content="ERROR[catalog]",
  )
  inspect(alias_run(db, "select typeof(1::integer)"), content="INTEGER")
  // ENUM and ALIAS share one namespace, and OR REPLACE crosses kinds both ways.
  inspect(alias_run(db, "create type mood as enum('sad', 'ok')"), content="")
  inspect(alias_run(db, "create or replace type mood as integer"), content="")
  inspect(alias_run(db, "select typeof(1::mood)"), content="INTEGER")
  inspect(alias_run(db, "create type mood2 as integer"), content="")
  inspect(
    alias_run(db, "create or replace type mood2 as enum('x', 'y')"),
    content="",
  )
  inspect(
    alias_run(db, "select typeof('x'::mood2), 'x'::mood2::varchar"),
    content="ENUM('x', 'y') | x",
  )
  // An alias has no type parameters, so a parenthesised argument list is the oracle's Binder error
  // rather than a silently ignored modifier.
  inspect(alias_run(db, "create type no_params as integer"), content="")
  inspect(alias_run(db, "select null::no_params(1)"), content="ERROR[binder]")
}
