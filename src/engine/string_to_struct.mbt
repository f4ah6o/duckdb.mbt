///|
/// One declared field of a parsed struct text: SQL NULL, or the field's text.
priv enum StructTextField {
  StructTextFieldNull
  StructTextFieldText(String)
}

///|
/// Split DuckDB's textual STRUCT representation into one text (or NULL) per DECLARED field.
///
/// Ported from DuckDB 2.0.1's `VectorStringToStruct::SplitStruct`
/// (`src/function/cast/vector_cast_helpers.cpp`). `names` are the target type's field names in
/// declaration order, and the result is in that same order; a field the text does not mention is
/// NULL, which is DuckDB's answer for `{b: 2}` as STRUCT(a INTEGER, b INTEGER). `None` is the
/// Conversion error DuckDB raises for text that is not a well-formed struct of this type.
///
/// Rules that are easy to get wrong, all measured on 2.0.1:
///   * a key is matched NAME BY NAME and case-SENSITIVELY, and a key that is not a declared
///     field fails the whole cast (`{a: 1, z: 2}` as STRUCT(a INTEGER) is an error);
///   * a field the text omits is NULL, but a key the type does not have is an error, so the two
///     directions are not symmetric;
///   * a key is scanned WITHOUT scope tracking, so `{name}` and `user(name)` are ordinary names,
///     while a value's brackets DO nest;
///   * `{}` is every field NULL, and `{a:}` is the empty string;
///   * the first unescaped `:` ends the key, so `{name\:: test}` does not name the field `name:`.
fn split_struct_text(
  text : String,
  names : Array[String],
) -> Array[StructTextField]? {
  let chars = text.to_array()
  let n = chars.length()
  let out : Array[StructTextField] = Array::make(
    names.length(),
    StructTextFieldNull,
  )
  let assigned : Array[Bool] = Array::make(names.length(), false)
  let mut pos = 0
  let mut escaped = false
  while pos < n && list_text_space(chars[pos]) {
    pos = pos + 1
    escaped = false
  }
  // Only the named form is produced by this engine: a TUPLE has its own positional rule.
  if pos == n || chars[pos] != '{' {
    return None
  }
  pos = pos + 1
  while pos < n && list_text_space(chars[pos]) {
    pos = pos + 1
    escaped = false
  }
  if pos < n && chars[pos] == '}' {
    pos = pos + 1
    while pos < n && list_text_space(chars[pos]) {
      pos = pos + 1
      escaped = false
    }
    // An empty struct is every declared field NULL, not zero fields.
    if pos != n {
      return None
    }
    return Some(out)
  }
  while pos < n {
    let mut key_start = -1
    let mut key_end = -1
    while pos < n && chars[pos] != ':' {
      let ch = chars[pos]
      let mut set_escaped = false
      if escaped {
        if key_start < 0 {
          key_start = pos
        }
        key_end = pos
      } else if ch == '"' || ch == '\'' {
        if key_start < 0 {
          key_start = pos
        }
        let close = list_text_skip_to_close_quotes(chars, pos)
        if close < 0 {
          return None
        }
        key_end = close
        pos = close
      } else if ch == '\\' {
        if key_start < 0 {
          key_start = pos
        }
        set_escaped = true
        key_end = pos
      } else if !list_text_space(ch) {
        if key_start < 0 {
          key_start = pos
        }
        key_end = pos
      }
      escaped = set_escaped
      pos = pos + 1
    }
    if pos == n || key_start < 0 {
      return None
    }
    // A key may not be NULL: the NULL keyword is not a field name.
    if list_text_is_null(chars, key_start, key_end + 1) {
      return None
    }
    let key = list_text_element_text(chars, key_start, key_end + 1, false)
    let mut field_index = -1
    for i = 0; i < names.length(); i = i + 1 {
      if names[i] == key {
        field_index = i
        break
      }
    }
    if field_index < 0 {
      return None
    }
    // The value starts after the colon and any whitespace.
    pos = pos + 1
    while pos < n && list_text_space(chars[pos]) {
      pos = pos + 1
      escaped = false
    }
    let mut start_pos = -1
    let mut end_pos = -1
    while pos < n && chars[pos] != ',' && chars[pos] != '}' {
      let (next, start, end, next_escaped, failed) = list_text_value_step(
        chars, pos, escaped, start_pos, end_pos,
      )
      if failed {
        return None
      }
      start_pos = start
      end_pos = end
      escaped = next_escaped
      pos = next
    }
    if pos == n {
      return None
    }
    // A field the same text names twice is a malformed struct, not a last-write-wins value:
    // measured on 2.0.1, '{a: 1, a: 2}' as STRUCT(a INTEGER) is a Conversion error.
    if assigned[field_index] {
      return None
    }
    assigned[field_index] = true
    if start_pos < 0 {
      // An empty value is the empty STRING, not NULL: '{a:}' as STRUCT(a VARCHAR) is {'a': ''}.
      out[field_index] = StructTextFieldText("")
    } else if list_text_is_null(chars, start_pos, end_pos + 1) {
      out[field_index] = StructTextFieldNull
    } else {
      out[field_index] = StructTextFieldText(
        list_text_element_text(chars, start_pos, end_pos + 1, true),
      )
    }
    if chars[pos] == '}' {
      break
    }
    pos = pos + 1
    while pos < n && list_text_space(chars[pos]) {
      pos = pos + 1
      escaped = false
    }
  }
  pos = pos + 1
  while pos < n && list_text_space(chars[pos]) {
    pos = pos + 1
    escaped = false
  }
  if pos != n {
    return None
  }
  Some(out)
}

///|
/// Split DuckDB's TUPLE text -- `(1, 2)`, `('14:59:37',)` -- positionally into the DECLARED
/// fields of a STRUCT. This is the other spelling DuckDB accepts when a VARCHAR is cast to a
/// STRUCT: measured on 2.0.1, `'(1, 2)'::STRUCT(a INTEGER, b INTEGER)` is {a: 1, b: 2}, and it
/// is what a TUPLE's own VARCHAR rendering round-trips through (`list_zip(...)::VARCHAR`
/// renders `[('14:59:37',)]`). The single-element spelling's trailing comma is the arity
/// marker, not an empty second field. A count that does not match the destination struct is
/// the same Conversion error as malformed text, never a refusal.
fn split_tuple_text(
  text : String,
  names : Array[String],
) -> Array[StructTextField]? {
  let chars = text.to_array()
  let n = chars.length()
  let mut pos = 0
  while pos < n && list_text_space(chars[pos]) {
    pos = pos + 1
  }
  if pos == n || chars[pos] != '(' {
    return None
  }
  let close = list_text_skip_to_close(chars, pos, false)
  if close < 0 {
    return None
  }
  let mut end = close + 1
  while end < n && list_text_space(chars[end]) {
    end = end + 1
  }
  if end != n {
    return None
  }
  // The body is everything between the parentheses, with the single-element arity comma
  // removed. A body that is only whitespace is an empty tuple.
  let mut body_start = pos + 1
  let mut body_end = close
  while body_start < body_end && list_text_space(chars[body_start]) {
    body_start = body_start + 1
  }
  while body_end > body_start && list_text_space(chars[body_end - 1]) {
    body_end = body_end - 1
  }
  if body_end > body_start && chars[body_end - 1] == ',' {
    body_end = body_end - 1
    while body_end > body_start && list_text_space(chars[body_end - 1]) {
      body_end = body_end - 1
    }
  }
  if body_start == body_end {
    if names.length() == 0 {
      let empty : Array[StructTextField] = []
      return Some(empty)
    }
    return None
  }
  let builder = StringBuilder()
  let mut at = body_start
  while at < body_end {
    builder.write_char(chars[at])
    at = at + 1
  }
  let body = builder.to_string()
  let elements = match split_list_text("[" + body + "]") {
    Some(values) => values
    None => return None
  }
  if elements.length() != names.length() {
    return None
  }
  let out : Array[StructTextField] = []
  for element in elements {
    match element {
      ListTextNull => out.push(StructTextFieldNull)
      ListTextText(field_text) => out.push(StructTextFieldText(field_text))
    }
  }
  Some(out)
}

///|
/// The STRUCT text splitter with DuckDB's positional TUPLE spelling as a fallback: both
/// spellings name a STRUCT value, and the cast must accept either.
fn split_struct_or_tuple_text(
  text : String,
  names : Array[String],
) -> Array[StructTextField]? {
  match split_struct_text(text, names) {
    Some(fields) => Some(fields)
    None => split_tuple_text(text, names)
  }
}
