///|
/// VARCHAR -> LIST casting and the list text splitter, pinned against the 2.0.1 oracle.
///
/// The cases are the ones that decide a rule rather than merely exercise it: the splitter's
/// whitespace/quote/backslash rules, the NULL keyword, the malformed texts DuckDB rejects, and
/// TRY_CAST's per-element rule.

///|
/// The canonical text of a cast result, or `ERR[<category>]` when the cast refuses or fails.
fn list_cast_text(sql_engine : Database, sql : String) -> String {
  match sql_engine.execute(sql) {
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
/// The element texts the splitter produces, with `NULL` for a SQL NULL element and `!` for
/// malformed text (so a failure is a value a snapshot can pin, not an exception).
fn split_text(input : String) -> String {
  match split_list_text(input) {
    None => "!"
    Some(parts) =>
      parts
      .map(fn(part) {
        match part {
          ListTextNull => "NULL"
          ListTextText(text) => text
        }
      })
      .join("|")
  }
}

///|
/// The splitter separates elements and resolves quoting, and NOTHING else: an unquoted
/// backslash is an ordinary character, `NULL` is a SQL NULL, and a quoted `'NULL'` is text.
test "list text: splitting rules" {
  // A bare element ends at the comma, so the backslash stays in the value. DuckDB answers
  // [hello\ world] as one element, but [hello\,world] as hello\ , world, test.
  inspect(split_text("[hello, world]"), content="hello|world")
  inspect(split_text("[hello\\ world, world]"), content="hello\\ world|world")
  inspect(split_text("[hello\\,world, test]"), content="hello\\|world|test")
  // Inside quotes a backslash DOES escape, so the comma belongs to the value.
  inspect(split_text("[\"hello\\,world\", test]"), content="hello,world|test")
  inspect(
    split_text("[\"escaped\\\\backslash\", test]"),
    content="escaped\\backslash|test",
  )
  // Brackets nest as scopes: a comma inside one does not split, and an unclosed one fails.
  inspect(
    split_text("[nested[brackets], test]"),
    content="nested[brackets]|test",
  )
  inspect(split_text("[nested[bracket, test]"), content="!")
  // A quote inside an unquoted element is a quote, not a literal.
  inspect(
    split_text("[nested\"[\"bracket, test]"),
    content="nested[bracket|test",
  )
  // A quote inside a bracket scope is a REAL quote in 2.0.1: it is kept in the text and it
  // protects the '}' in its run from closing the scope. Reading the quote only at the top
  // level (the 1.4.x rule) drops the closing quote, and the struct text downstream then has
  // no value. Measured on the oracle.
  inspect(split_text("[{\"name\":\"a}b\"}]"), content="{\"name\":\"a}b\"}")
  // Whitespace is dropped around an element but kept inside quotes.
  inspect(split_text("[  a  ,  ]"), content="a|")
  inspect(split_text("[\"   hello\"]"), content="   hello")
  // The empty list, and the trailing comma that adds an empty element.
  inspect(split_text("[]"), content="")
  inspect(split_text("[  ]"), content="")
  inspect(split_text("[,]"), content="|")
  inspect(split_text("[a,]"), content="a|")
  // NULL in any case is SQL NULL; quoted it is the four-character string.
  inspect(
    split_text("[NULL, null, NuLl, 'null', \"NULL\"]"),
    content="NULL|NULL|NULL|null|NULL",
  )
  // Anything that is not a list at all.
  inspect(split_text(""), content="!")
  inspect(split_text("Hello World"), content="!")
  inspect(split_text("{[3]}"), content="!")
  inspect(split_text("[3]]"), content="!")
  inspect(split_text("[3], [[]"), content="!")
}

///|
/// CAST VARCHAR -> LIST: one element per part, converted through the scalar rule, and a
/// malformed text is a Conversion error (never a refusal, which would hide a real failure).
test "varchar to list: cast rules" {
  let db = Database::new()
  inspect(
    list_cast_text(db, "SELECT '[12,13,14]'::INT[]"),
    content="[12, 13, 14]",
  )
  inspect(list_cast_text(db, "SELECT '[]'::INT[]"), content="[]")
  inspect(
    list_cast_text(db, "SELECT '[[1, 2, 3], [], NULL, [NULL]]'::INT[][]"),
    content="[[1, 2, 3], [], NULL, [NULL]]",
  )
  // A NULL list stays NULL, and a NULL element stays a NULL element of the element type.
  inspect(list_cast_text(db, "SELECT CAST(NULL AS INT[])"), content="NULL")
  inspect(list_cast_text(db, "SELECT '[NULL]'::INT[]"), content="[NULL]")
  inspect(list_cast_text(db, "SELECT '[]'::INT[][]"), content="[]")
  // The element rule is the ordinary scalar rule, so an element that cannot convert is a
  // Conversion error for the whole value.
  inspect(
    list_cast_text(db, "SELECT '[0,1,,3]'::INT[]"),
    content="ERR[conversion]",
  )
  inspect(
    list_cast_text(db, "SELECT 'Hello World'::INT[]"),
    content="ERR[conversion]",
  )
  // VARCHAR elements keep their text: a quoted element is unescaped, a NULL keyword is NULL.
  inspect(
    list_cast_text(db, "SELECT '[NULL, , NULL]'::VARCHAR[]"),
    content="[NULL, '', NULL]",
  )
}

///|
/// TRY_CAST confines a conversion failure to the ELEMENT it came from, so a partly valid list
/// keeps its valid elements. Measured on 2.0.1: [1, 2, NULL, 2], not NULL.
test "varchar to list: try cast per element" {
  let db = Database::new()
  inspect(
    list_cast_text(db, "SELECT TRY_CAST('[1,2,X,2]' AS INT[])"),
    content="[1, 2, NULL, 2]",
  )
  inspect(
    list_cast_text(db, "SELECT TRY_CAST('[[1,2],[3,X],Y]' AS INT[][])"),
    content="[[1, 2], [3, NULL], NULL]",
  )
  // A text that cannot be split at all nulls the value it belongs to.
  inspect(
    list_cast_text(db, "SELECT TRY_CAST('Hello World' AS INT[])"),
    content="NULL",
  )
  // A MAP element now casts: the text "1" is not map text, so the ELEMENT is NULL and the list
  // survives, exactly as the 2.0.1 oracle answers (measured: [NULL]).
  inspect(
    list_cast_text(db, "SELECT TRY_CAST('[1]' AS MAP(VARCHAR, INTEGER)[])"),
    content="[NULL]",
  )
  // A refused cast stays refused: TRY_CAST suppresses a conversion failure, not a missing type.
  // JSON is a DuckDB type this engine does not implement, and the refusal must survive.
  inspect(
    list_cast_text(db, "SELECT TRY_CAST('[1]' AS JSON[])"),
    content="ERR[not_supported]",
  )
}

///|
/// LIST -> VARCHAR is the display conversion, so a list value survives a text round trip.
test "list to varchar: display text" {
  let db = Database::new()
  inspect(list_cast_text(db, "SELECT [1, 2]::VARCHAR"), content="[1, 2]")
  inspect(
    list_cast_text(db, "SELECT ['a b', 'a,b']::VARCHAR"),
    content="[a b, 'a,b']",
  )
  // A nested list is written bare: each level writes its own brackets.
  inspect(
    list_cast_text(db, "SELECT [[1, 2], [3]]::VARCHAR"),
    content="[[1, 2], [3]]",
  )
  // A text that needs quoting is quoted, so the list survives text -> list -> text.
  inspect(
    list_cast_text(db, "SELECT ('[a, b]'::VARCHAR[]::VARCHAR)"),
    content="[a, b]",
  )
}

///|
/// Two element-rendering rules the cast path depends on, both measured on 2.0.1: a FLOAT element
/// prints its own shortest round-trip text, and a DATE near the int32 day limit renders instead
/// of wrapping.
test "list element rendering: float and extreme date" {
  let db = Database::new()
  // FLOAT is not DOUBLE with fewer digits: 0.9 as FLOAT is 0.9, while its DOUBLE expansion is
  // 0.8999999761581421, and 123456789 as FLOAT is 123456790.0.
  inspect(
    list_cast_text(db, "SELECT [0.9::FLOAT, 8::FLOAT, 123456789::FLOAT]"),
    content="[0.9, 8.0, 123456790.0]",
  )
  // 2147483646 days after the epoch is 5881580-07-10. Computed in 32 bits it wrapped to
  // -5877641-06-21, which is a wrong value, not a missing feature.
  inspect(
    list_cast_text(db, "SELECT DATE '5881580-07-10'"),
    content="5881580-07-10",
  )
  inspect(list_cast_text(db, "SELECT DATE '1970-01-01'"), content="1970-01-01")
}

///|
/// The renderer's quoting rule, which is what makes a list round-trip through text: an element
/// that would be split, trimmed or read as NULL is quoted.
test "nested string text: quoting rule" {
  // A leading or trailing space would be trimmed by the splitter, so it is quoted.
  inspect(nested_string_text(" a"), content="' a'")
  inspect(nested_string_text("a "), content="'a '")
  // A TAB counts as whitespace too, and is not quoted in the middle.
  inspect(nested_string_text("\ta"), content="'\ta'")
  inspect(nested_string_text("a\tb"), content="a\tb")
  // A bare NULL would read back as SQL NULL.
  inspect(nested_string_text("NULL"), content="'NULL'")
  inspect(nested_string_text("nUlL"), content="'nUlL'")
  inspect(nested_string_text("NULLz"), content="NULLz")
  // A backslash is quoted (2.0.1 does, unlike 1.4.x) so the escape cannot be misread.
  inspect(nested_string_text("a\\b"), content="'a\\\\b'")
}
