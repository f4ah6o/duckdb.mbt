///|
/// Render one result as canonical text, row per line, or the error category.
///
/// The category rather than the message is compared because that is the part of the error
/// contract the differential harness also compares.
fn struct_render(output : QueryOutput) -> String {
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
    rows.join("\n")
  }
}

///|
/// Run one statement through the plan path and render it.
fn struct_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => struct_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// Run one statement through the AST-walking reference path and render it.
fn struct_run_reference(db : Database, sql : String) -> String {
  match db.execute_reference(sql) {
    Ok(output) => struct_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// A STRUCT renders and types the way DuckDB 2.0.1 does.
///
/// Every expected string here was checked against the pinned oracle, not derived from the
/// implementation: the field names are single-quoted, the values use the nested rules (a
/// VARCHAR is quoted only when it needs to be, a TIMESTAMP is always quoted), and typeof spells
/// the fields in declaration order with a NULL field type quoted as "NULL".
test "struct: literals, typeof and rendering" {
  let db = Database::new()
  inspect(
    struct_run(db, "select {'i': 5, 's': 'string'}"),
    content="{'i': 5, 's': string}",
  )
  inspect(
    struct_run(db, "select typeof({'i': 5, 's': 'string'})"),
    content="STRUCT(i INTEGER, s VARCHAR)",
  )
  // struct_pack's named arguments are the same constructor as the brace literal, so the two
  // spellings must produce the same value AND the same field order.
  let literal = struct_run(db, "select {'i': 5, 's': 'string'}")
  let packed = struct_run(db, "select struct_pack(i := 5, s := 'string')")
  inspect(literal, content=packed)
  inspect(
    struct_run(db, "select typeof(struct_pack(i := 5, s := 'x'))"),
    content="STRUCT(i INTEGER, s VARCHAR)",
  )
  inspect(struct_run(db, "select {'a': {'b': 1}}"), content="{'a': {'b': 1}}")
  inspect(
    struct_run(db, "select typeof({'a': {'b': 1}})"),
    content="STRUCT(a STRUCT(b INTEGER))",
  )
  inspect(struct_run(db, "select {'a': [1, 2]}"), content="{'a': [1, 2]}")
  inspect(
    struct_run(db, "select typeof({'a': [1, 2]})"),
    content="STRUCT(a INTEGER[])",
  )
  inspect(struct_run(db, "select {'a': NULL}"), content="{'a': NULL}")
  inspect(
    struct_run(db, "select typeof({'a': NULL})"),
    content="STRUCT(a \"NULL\")",
  )
  inspect(struct_run(db, "select [{'a': 1}]"), content="[{'a': 1}]")
  inspect(struct_run(db, "select {'a': 1.0::DOUBLE}"), content="{'a': 1.0}")
  inspect(
    struct_run(db, "select {'a': 1::DECIMAL(10,2)}"),
    content="{'a': 1.00}",
  )
  inspect(
    struct_run(db, "select {'a': date '2020-01-01'}"),
    content="{'a': 2020-01-01}",
  )
  inspect(
    struct_run(db, "select cast({'a': 1} as varchar)"),
    content="{'a': 1}",
  )
  // The type spelling is a type, not a value: STRUCT(...) and ROW(...) name the same type, which
  // is what lets a column be declared either way.
  inspect(
    struct_run(db, "select typeof(null::struct(a integer, b varchar))"),
    content="STRUCT(a INTEGER, b VARCHAR)",
  )
  inspect(
    struct_run(db, "select typeof(null::row(a integer, b varchar))"),
    content="STRUCT(a INTEGER, b VARCHAR)",
  )
}

///|
/// A VARCHAR inside a LIST or STRUCT is quoted only when it must be, and escaped inside the
/// quotes. Measured against 2.0.1: an empty string and any of , ' " { } [ ] : ( ) = backslash,
/// newline or tab force quoting; a space, |, - , . and ; do not.
test "struct: nested string quoting" {
  inspect(nested_string_text("a b"), content="a b")
  inspect(nested_string_text("a|b"), content="a|b")
  inspect(nested_string_text("a,b"), content="'a,b'")
  inspect(nested_string_text(""), content="''")
  inspect(nested_string_text("it's"), content="'it\\'s'")
  inspect(nested_string_text("a:b"), content="'a:b'")
  let db = Database::new()
  inspect(struct_run(db, "select {'a': 'x,y'}"), content="{'a': 'x,y'}")
  inspect(struct_run(db, "select {'a': 'x y'}"), content="{'a': x y}")
  inspect(struct_run(db, "select ['x,y']"), content="['x,y']")
  inspect(struct_run(db, "select [{'a': 'x,y'}]"), content="[{'a': 'x,y'}]")
}

///|
/// Field access: by name, case-insensitively, chained, and on any expression that has a struct
/// type -- not only on a bare column.
test "struct: field access resolves a name to a position" {
  let db = Database::new()
  inspect(struct_run(db, "select {'i': 1, 'j': 2}.i"), content="1")
  inspect(struct_run(db, "select {'i': 1, 'j': 2}.j"), content="2")
  // DuckDB matches a field name case-insensitively; the field keeps the spelling it was declared
  // with, which is what typeof and the rendering show.
  inspect(struct_run(db, "select {'A': 1}.a"), content="1")
  inspect(struct_run(db, "select s.a from (select {'a': 41} s)"), content="41")
  inspect(
    struct_run(db, "select s.x.y from (select {'x': {'y': 7}} s)"),
    content="7",
  )
  inspect(struct_run(db, "select {'a': [1, 2]}.a"), content="[1, 2]")
  inspect(
    struct_run(db, "select s.a + 1 from (select {'a': 41} s)"),
    content="42",
  )
  // A name that is not a field is a binder error, not a NULL: DuckDB says the key is missing.
  inspect(struct_run(db, "select {'a': 1}.z"), content="ERROR[binder]")
  inspect(struct_run(db, "select (1).a"), content="ERROR[binder]")
  // struct_pack refuses a duplicate name for the same reason the literal does.
  inspect(struct_run(db, "select {'a': 1, 'a': 2}"), content="ERROR[binder]")
  inspect(
    struct_run(db, "select struct_pack(a := 1, a := 2)"),
    content="ERROR[binder]",
  )
}

///|
/// The columnar payload is positional, and reading a row re-attaches the DECLARED field names.
///
/// This is the invariant that keeps a field reorder visible instead of silent: a value stored
/// with the wrong names still renders under the column type's names, so the values appear under
/// the fields the schema says they belong to.
test "struct: the column type owns the field names" {
  let declared : LogicalType = LogicalType::Struct([
    { name: "a", type_: LogicalType::Integer, },
    { name: "b", type_: LogicalType::Varchar, },
  ])
  let column : Column = column_from_scalars(declared, [
    Scalar::Struct([
      ("not-the-name", Scalar::Int(9L)),
      ("also-wrong", Scalar::String("x")),
    ]),
  ])
  inspect(
    column.logical_type.sql_name(),
    content="STRUCT(a INTEGER, b VARCHAR)",
  )
  inspect(column.value_at(0).to_canonical_string(), content="{'a': 9, 'b': x}")
  // A gather and a slice move the positional row without touching the schema.
  inspect(
    column.gather([0]).value_at(0).to_canonical_string(),
    content="{'a': 9, 'b': x}",
  )
  inspect(
    column.slice(0, 1).value_at(0).to_canonical_string(),
    content="{'a': 9, 'b': x}",
  )
  // Appending keeps the declared type and stores only the values.
  let grown = column.append([
    Scalar::Struct([("a", Scalar::Int(1L)), ("b", Scalar::Null)]),
  ])
  inspect(grown.row_count(), content="2")
  inspect(
    grown.value_at(1).to_canonical_string(),
    content="{'a': 1, 'b': NULL}",
  )
  // A NULL row has no field to read.
  let with_null = column_from_scalars(declared, [Scalar::Null])
  inspect(with_null.value_at(0).to_canonical_string(), content="NULL")
}

///|
/// Structs are stored in a table, survive insert and CTAS, and come back typed.
test "struct: table storage and VALUES unification" {
  let db = Database::new()
  inspect(
    struct_run(db, "create table t (s struct(i integer, name varchar))"),
    content="(no rows)",
  )
  inspect(
    struct_run(db, "insert into t values ({'i': 1, 'name': 'one'}), (null)"),
    content="(no rows)",
  )
  inspect(
    struct_run(db, "select s, typeof(s) from t"),
    content="{'i': 1, 'name': one} | STRUCT(i INTEGER, name VARCHAR)\nNULL | STRUCT(i INTEGER, name VARCHAR)",
  )
  inspect(struct_run(db, "select s.name from t where s.i = 1"), content="one")
  // A VALUES column unifies a NULL field type with the concrete one, which is what the oracle
  // does: ({'i': 2, 's': NULL}) beside ({'i': 1, 's': 'x'}) is one STRUCT(i INTEGER, s VARCHAR)
  // column, not a mixture to refuse.
  inspect(
    struct_run(
      db, "create table u as select * from (values ({'i': 1, 's': 'x'}), ({'i': 2, 's': null}), ({'i': null, 's': 'y'}), (null)) tbl(s)",
    ),
    content="(no rows)",
  )
  inspect(
    struct_run(db, "select s from u"),
    content="{'i': 1, 's': x}\n{'i': 2, 's': NULL}\n{'i': NULL, 's': y}\nNULL",
  )
  inspect(
    struct_run(db, "select typeof(s) from u limit 1"),
    content="STRUCT(i INTEGER, s VARCHAR)",
  )
}

///|
/// Equality and ordering are DuckDB's NESTED rules, measured on 2.0.1: a NULL field equals another
/// NULL field and sorts after every non-NULL value. That is not SQL's three-valued comparison --
/// a NULL struct VALUE still makes the whole comparison NULL, which is checked here too.
test "struct: equality and ordering" {
  let db = Database::new()
  inspect(struct_run(db, "select {'a': 1} = {'a': 1}"), content="true")
  inspect(struct_run(db, "select {'a': 1} = {'a': 2}"), content="false")
  inspect(struct_run(db, "select {'a': NULL} = {'a': NULL}"), content="true")
  inspect(struct_run(db, "select {'a': NULL} = {'a': 1}"), content="false")
  inspect(
    struct_run(db, "select {'a': 1} is distinct from {'a': 1}"),
    content="false",
  )
  inspect(
    struct_run(db, "select null::struct(a integer) = null::struct(a integer)"),
    content="NULL",
  )
  inspect(struct_run(db, "select {'a': 1} is null"), content="false")
  inspect(
    struct_run(db, "select null::struct(a integer) is null"),
    content="true",
  )
  // A column of one struct type orders NULL fields last, which is only reachable when both sides
  // share the type (a same-typed column, not two differently-typed literals).
  ignore(struct_run(db, "create table o (s struct(a integer))"))
  ignore(
    struct_run(db, "insert into o values ({'a': null}), ({'a': 2}), ({'a': 1})"),
  )
  inspect(struct_run(db, "select s.a from o order by s"), content="1\n2\nNULL")
  // Two structs whose field types differ are refused by name rather than compared with a
  // coercion this engine has not verified. DuckDB answers this one with its own widening.
  inspect(
    struct_run(db, "select {'a': 1} = {'a': 1.0}"),
    content="ERROR[binder]",
  )
  // Two structs with DIFFERENT field names are compared after a cast to the union of their
  // fields, where a missing field is NULL (measured on 2.0.1: {'a': 1} = {'b': 1} is false).
  inspect(struct_run(db, "select {'a': 1} = {'b': 1}"), content="false")
}

///|
/// A struct is a grouping key and a set-operation value, compared as a whole value.
test "struct: grouping and set operations" {
  let db = Database::new()
  ignore(
    struct_run(
      db, "create table g as select * from (values ({'a': 1}), ({'a': 1}), ({'a': 2}), (null)) t(s)",
    ),
  )
  // The COUNT distinguishes the groups without relying on how a tie between a struct and a NULL
  // sorts, which is a separate rule; the struct ordering itself is checked below.
  inspect(
    struct_run(db, "select count(*) from g group by s order by count(*) desc"),
    content="2\n1\n1",
  )
  inspect(
    struct_run(db, "select s from g where s is not null order by s"),
    content="{'a': 1}\n{'a': 1}\n{'a': 2}",
  )
  // UNION removes duplicates by VALUE, so two equal structs are one row.
  inspect(
    struct_run(db, "select {'a': 1} union select {'a': 1}"),
    content="{'a': 1}",
  )
  inspect(
    struct_run(db, "select {'a': 1} union all select {'a': 2}"),
    content="{'a': 1}\n{'a': 2}",
  )
  inspect(
    struct_run(db, "select {'a': NULL} union select {'a': NULL}"),
    content="{'a': NULL}",
  )
}

///|
/// The plan path and the AST-walking reference path must answer a struct query the same way.
///
/// This is the requirement that a nested type which disagrees between the two routes is worse
/// than a refusal: the witness is cheap only because both routes share binding and evaluation,
/// which is exactly what has to be proven rather than assumed.
test "struct: plan path and reference path agree" {
  let db = Database::new()
  ignore(struct_run(db, "create table r (s struct(i integer, xs integer[]))"))
  ignore(
    struct_run(
      db, "insert into r values ({'i': 1, 'xs': [1, 2]}), ({'i': 2, 'xs': []}), (null)",
    ),
  )
  let queries : Array[String] = [
    "select {'a': 1, 'b': 'x'}", "select {'a': {'b': 1}}", "select {'a': [1, 2]}",
    "select typeof({'a': {'b': 1}})", "select {'i': 1, 'j': 2}.j", "select s.i from r order by s.i",
    "select s from r order by s", "select s.xs from r where s.i = 1", "select {'a': 1} = {'a': 1}",
    "select count(*) from r where s is not null", "select [{'a': 1}, {'a': 2}]",
  ]
  // A set operation is left out on purpose: the AST-walking reference path refuses UNION by
  // name (that refusal predates structs), so the two routes are not both claiming an answer.
  // The struct VALUE's deduplication by UNION is checked in the grouping test instead.
  for sql in queries {
    let planned = struct_run(db, sql)
    let reference = struct_run_reference(db, sql)
    // The query is part of the compared text so a disagreement names itself.
    inspect(sql + " => " + planned, content=sql + " => " + reference)
  }
}

///|
/// Struct operations this engine does not implement are refused by NAME, not approximated.
test "struct: unsupported operations are refused by name" {
  let db = Database::new()
  // A struct cast pairs fields BY NAME and converts each one, so INTEGER -> BIGINT is answered
  // rather than refused (measured on 2.0.1: {'a': 1}::STRUCT(a BIGINT) is {'a': 1}).
  inspect(
    struct_run(db, "select cast({'a': 1} as struct(a bigint))"),
    content="{'a': 1}",
  )
  // printf's argument coercion is a separate contract from the column renderer.
  inspect(
    struct_run(db, "select printf('{}', {'a': 1})"),
    content="ERROR[not_supported]",
  )
  // ROW(...) as a VALUE is a TUPLE in DuckDB, not a STRUCT, so it answers the TUPLE type and
  // renders positionally (oracle: typeof is TUPLE(INTEGER, INTEGER) and the value is (1, 2)).
  // Answering a STRUCT here would be a wrong type under a right-looking value.
  inspect(
    struct_run(db, "select typeof(row(1, 2)), row(1, 2)"),
    content="TUPLE(INTEGER, INTEGER) | (1, 2)",
  )
  // A TUPLE casts positionally into a STRUCT of the same width; a width mismatch is rejected.
  inspect(
    struct_run(db, "select cast(row(1, 2) as struct(a integer, b integer))"),
    content="{'a': 1, 'b': 2}",
  )
  inspect(
    struct_run(db, "select cast(row(1, 2) as struct(a integer))"),
    content="ERROR[binder]",
  )
}

///|
/// A QUALIFIED field read inside an aggregate argument -- `sum(r.x)` -- resolves through the
/// same rule a select-list `r.x` does.
///
/// It used to be a Binder error: the aggregate path asked the unbound evaluator for the
/// argument's type and its column, and that lookup knew plain column names only. `SELECT r.x`
/// worked while `SELECT sum(r.x)` did not.
test "struct field inside an aggregate argument" {
  let db = Database::new()
  inspect(
    struct_run(
      db, "create table struct_agg as select i, {'x': i, 'y': i::VARCHAR} as r from range(6) t(i)",
    ),
    content="(no rows)",
  )
  inspect(
    struct_run(db, "select sum(r.x), count(r.x), max(r.x) from struct_agg"),
    content="15 | 6 | 5",
  )
  inspect(
    struct_run(
      db, "select count(*), bool_and(r.x >= 0), bool_or(r.x = 3) from struct_agg",
    ),
    content="6 | true | true",
  )
}
