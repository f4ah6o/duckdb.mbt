///|
/// VARCHAR -> STRUCT casting and the struct key renderer, pinned against the 2.0.1 oracle.
///
/// Struct text is keyed by NAME, not by position, so the rules that decide behavior are which
/// keys are accepted, what a missing key means, and how quotes and escapes nest. Every expected
/// value below is the oracle's answer.

///|
/// The cast result text, or `ERR[<category>]` when the cast refuses or fails.
fn struct_cast_text(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(out) => {
      let cells : Array[String] = []
      for chunk in out.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_canonical_string())
          }
        }
      }
      cells.join(" | ")
    }
    Err(error) => "ERR[" + error.category().name() + "]"
  }
}

///|
/// A struct text fills the DECLARED fields by name, in declaration order, and an omitted field
/// is NULL. Values nest: a field may be a list, a struct, or a quoted string.
test "varchar to struct: cast rules" {
  let db = Database::new()
  inspect(
    struct_cast_text(db, "SELECT '{key_A:0}'::STRUCT(key_A INT)"),
    content="{'key_A': 0}",
  )
  inspect(
    struct_cast_text(
      db, "SELECT '{key_A: 2, key_B: 46, key_C: -3000}'::STRUCT(key_A INT, key_B INT, key_C INT)",
    ),
    content="{'key_A': 2, 'key_B': 46, 'key_C': -3000}",
  )
  // The result is in DECLARATION order, not text order.
  inspect(
    struct_cast_text(db, "SELECT '{a: 1, b: 2}'::STRUCT(b INT, a INT)"),
    content="{'b': 2, 'a': 1}",
  )
  // An omitted field is NULL; an empty struct is every field NULL; an empty value is "".
  inspect(
    struct_cast_text(db, "SELECT '{b: 2}'::STRUCT(a INT, b INT)"),
    content="{'a': NULL, 'b': 2}",
  )
  inspect(
    struct_cast_text(db, "SELECT '{}'::STRUCT(a INT)"),
    content="{'a': NULL}",
  )
  inspect(
    struct_cast_text(db, "SELECT '{a:}'::STRUCT(a VARCHAR)"),
    content="{'a': ''}",
  )
  // Nested values: a struct field and a list field go through their own split rules.
  inspect(
    struct_cast_text(
      db, "SELECT '{a:{c:1}, b:900}'::STRUCT(a STRUCT(c INT), b INT)",
    ),
    content="{'a': {'c': 1}, 'b': 900}",
  )
  inspect(
    struct_cast_text(db, "SELECT '{a: [1,2]}'::STRUCT(a INT[])"),
    content="{'a': [1, 2]}",
  )
  // Whitespace around a key and around a value is not part of either.
  inspect(
    struct_cast_text(db, "SELECT '{ a : 1 }'::STRUCT(a INT)"),
    content="{'a': 1}",
  )
  // A NULL struct text stays NULL.
  inspect(
    struct_cast_text(db, "SELECT CAST(NULL AS STRUCT(a INT))"),
    content="NULL",
  )
}

///|
/// What a struct text may NOT say. Every one of these is a Conversion error in DuckDB, never a
/// refusal: a refusal here would turn the oracle's rejection into a wrong answer.
test "varchar to struct: rejection rules" {
  let db = Database::new()
  // A key the type does not declare.
  inspect(
    struct_cast_text(db, "SELECT '{a: 1, z: 2}'::STRUCT(a INT)"),
    content="ERR[conversion]",
  )
  // A key twice.
  inspect(
    struct_cast_text(db, "SELECT '{a: 1, a: 2}'::STRUCT(a INT)"),
    content="ERR[conversion]",
  )
  // A trailing comma.
  inspect(
    struct_cast_text(db, "SELECT '{a: 1,}'::STRUCT(a INT)"),
    content="ERR[conversion]",
  )
  // Keys are matched case-SENSITIVELY.
  inspect(
    struct_cast_text(db, "SELECT '{A: 1}'::STRUCT(a INT)"),
    content="ERR[conversion]",
  )
  // A quote inside an unquoted value ends nothing: the text is unbalanced.
  inspect(
    struct_cast_text(
      db, "SELECT '{name: \"John \"Doe\"}'::STRUCT(name VARCHAR)",
    ),
    content="ERR[conversion]",
  )
  // A second key with no colon.
  inspect(
    struct_cast_text(
      db, "SELECT '{name: John, age, 30}'::STRUCT(name VARCHAR, age INT)",
    ),
    content="ERR[conversion]",
  )
  // The first COLON ends a key even when it is backslash-escaped, so this does not name
  // the field "name:".
  inspect(
    struct_cast_text(
      db, "SELECT '{name\\:: test, value: 30}'::STRUCT(\"name:\" VARCHAR, value INT)",
    ),
    content="ERR[conversion]",
  )
  // Trailing input after the closing brace.
  inspect(
    struct_cast_text(
      db, "SELECT '{name: Alice, age: 30})'::STRUCT(name VARCHAR, age INT)",
    ),
    content="ERR[conversion]",
  )
  // An unterminated quoted value.
  inspect(
    struct_cast_text(
      db, "SELECT '{name: \"John, age: 30}'::STRUCT(name VARCHAR, age INT)",
    ),
    content="ERR[conversion]",
  )
  // Not a struct at all.
  inspect(
    struct_cast_text(db, "SELECT '[1]'::STRUCT(a INT)"),
    content="ERR[conversion]",
  )
}

///|
/// TRY_CAST nulls the FIELD that failed, not the struct, and nulls the whole value only when the
/// text cannot be split at all. Measured on 2.0.1.
test "varchar to struct: try cast per field" {
  let db = Database::new()
  inspect(
    struct_cast_text(db, "SELECT TRY_CAST('{a: X}' AS STRUCT(a INT))"),
    content="{'a': NULL}",
  )
  inspect(
    struct_cast_text(
      db, "SELECT TRY_CAST('{a: X}' AS STRUCT(a INT, b VARCHAR))",
    ),
    content="{'a': NULL, 'b': NULL}",
  )
  inspect(
    struct_cast_text(db, "SELECT TRY_CAST('[1]' AS STRUCT(a INT))"),
    content="NULL",
  )
}

///|
/// A struct field NAME is always quoted and its backslash and apostrophe are escaped, which is
/// the STRUCT_KEY form of DuckDB's escaping (a value is quoted only when it would be misread).
test "struct key rendering escapes quotes and backslashes" {
  let db = Database::new()
  inspect(struct_key_text("a"), content="'a'")
  inspect(struct_key_text("a b"), content="'a b'")
  inspect(struct_key_text("a'b"), content="'a\\'b'")
  inspect(struct_key_text("a\\b"), content="'a\\\\b'")
  // The same rule through the cast: the oracle prints the name with the backslash doubled.
  inspect(
    struct_cast_text(
      db, "SELECT '{backslash\\name: John, age: 30}'::STRUCT(\"backslash\\name\" VARCHAR, age INT)",
    ),
    content="{'backslash\\\\name': John, 'age': 30}",
  )
}
