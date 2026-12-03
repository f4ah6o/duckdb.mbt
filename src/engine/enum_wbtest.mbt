///|
/// Run one statement and render its result as canonical text, or its error category.
fn enum_run(db : Database, sql : String) -> String {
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
/// An ENUM orders by LABEL INDEX, not by label text. Every expectation below was recorded from
/// DuckDB 2.0.1.
test "enum: label order, rendering and typeof" {
  let db = Database::new()
  inspect(
    enum_run(db, "create type mood as enum('sad','ok','happy')"),
    content="",
  )
  inspect(
    enum_run(db, "select typeof('sad'::mood)"),
    content="ENUM('sad', 'ok', 'happy')",
  )
  inspect(
    enum_run(db, "select 'happy'::mood::varchar, 'sad'::mood"),
    content="happy | sad",
  )
  // Lexical order would answer happy, ok, sad. The oracle answers sad, ok, happy (index order).
  inspect(
    enum_run(
      db, "select v::varchar from (values ('happy'::mood), ('sad'::mood), ('ok'::mood)) t(v) order by v",
    ),
    content="sad ; ok ; happy",
  )
  inspect(
    enum_run(
      db, "select min(v)::varchar, max(v)::varchar from (values ('happy'::mood), ('sad'::mood), ('ok'::mood)) t(v)",
    ),
    content="sad | happy",
  )
  inspect(
    enum_run(
      db, "select 'happy'::mood < 'ok'::mood, 'sad'::mood < 'happy'::mood",
    ),
    content="false | true",
  )
}

///|
/// An enum column and a LIST of enums: the label renders as itself inside the list, and the
/// label index decides the order.
test "enum: a column, a list column and list functions" {
  let db = Database::new()
  ignore(enum_run(db, "create type mood as enum('sad','ok','happy')"))
  ignore(enum_run(db, "create table enums (e mood[])"))
  inspect(
    enum_run(db, "insert into enums values (['happy','ok']), (['sad'])"),
    content="",
  )
  inspect(enum_run(db, "select e from enums"), content="[happy, ok] ; [sad]")
  inspect(
    enum_run(db, "select list_where(e, [true, false]) from enums"),
    content="[happy] ; [sad]",
  )
  inspect(
    enum_run(db, "select list_unique(['ok'::mood, 'ok'::mood, 'sad'::mood])"),
    content="2",
  )
}

///|
/// Bad labels, duplicate labels, a second CREATE of the same name and a cast between different
/// enums are all rejections, exactly as the oracle reports them -- never a value.
test "enum: invalid labels and cross-enum casts are rejections" {
  let db = Database::new()
  ignore(enum_run(db, "create type mood as enum('sad','ok','happy')"))
  ignore(enum_run(db, "create type ab as enum('a','b')"))
  inspect(enum_run(db, "select 'nope'::mood"), content="ERROR[conversion]")
  inspect(enum_run(db, "select 'sad'::mood::ab"), content="ERROR[conversion]")
  inspect(
    enum_run(db, "create type dup as enum('x','x')"),
    content="ERROR[invalid_input]",
  )
  inspect(
    enum_run(db, "create type mood as enum('sad')"),
    content="ERROR[catalog]",
  )
  // An empty enum accepts no label at all.
  ignore(enum_run(db, "create type empty_enum as enum ()"))
  inspect(enum_run(db, "select ''::empty_enum"), content="ERROR[conversion]")
  // A non-ENUM CREATE TYPE is an ALIAS type now (see type_alias_wbtest.mbt). What stays a
  // rejection in the user-type namespace is a name DuckDB's built-in types already own: measured
  // on 2.0.1, `CREATE TYPE integer AS ENUM ('a')` is the Catalog error
  // `Type with name "integer" already exists!`, never a type that shadows INTEGER.
  inspect(
    enum_run(db, "create type integer as enum('a')"),
    content="ERROR[catalog]",
  )
}

///|
/// The inline type spelling `ENUM('a','b')` is the same type as a CREATE TYPE enum, and an enum
/// compared with text compares by the label.
test "enum: inline ENUM type and text comparison" {
  let db = Database::new()
  inspect(
    enum_run(
      db, "select 'b'::ENUM('a','b') = 'b', 'b'::ENUM('a','b') = 'b'::ENUM('a','b'), 'a'::ENUM('a','b') is distinct from 'b'",
    ),
    content="true | true | true",
  )
  inspect(
    enum_run(db, "select typeof(('b'::ENUM('a','b')))"),
    content="ENUM('a', 'b')",
  )
}
