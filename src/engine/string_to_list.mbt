///|
/// One element of a split list text: SQL NULL, or the element's text.
///
/// The text is kept rather than converted because DuckDB splits the value first and then
/// casts every element through the ordinary child rule; doing both in one pass would make the
/// element rule differ from the scalar rule.
priv enum ListTextElement {
  ListTextNull
  ListTextText(String)
}

///|
/// Whether `c` is one of the whitespace characters DuckDB skips between list elements.
///
/// This is `StringUtil::CharacterIsSpace` (space, tab, newline, vertical tab, form feed,
/// carriage return), not a Unicode whitespace predicate: the set decides where an element
/// starts, and `[<tab>]` must be an EMPTY nested list rather than a one-element list holding
/// a tab. The six code points are written numerically so the set cannot drift.
fn list_text_space(c : Char) -> Bool {
  let code = c.to_int()
  code == 32 ||
  code == 9 ||
  code == 10 ||
  code == 11 ||
  code == 12 ||
  code == 13
}

///|
/// Index of the closing quote of the quoted section that starts at `pos`, or -1.
///
/// `pos` points at the opening quote. A backslash escapes the character after it only when it
/// is itself not escaped, which is what makes `["a\\"]` one escaped backslash followed by the
/// closing quote rather than an escaped quote.
fn list_text_skip_to_close_quotes(chars : Array[Char], pos : Int32) -> Int32 {
  let n = chars.length()
  let quote = chars[pos]
  let mut i = pos + 1
  let mut escaped = false
  while i < n {
    let mut set_escaped = false
    if chars[i] == '\\' {
      if !escaped {
        set_escaped = true
      }
    } else if chars[i] == quote && !escaped {
      return i
    }
    escaped = set_escaped
    i = i + 1
  }
  -1
}

///|
/// Index of the bracket that closes the scope opened at `pos`, or -1.
///
/// `pos` points at `[`, `{` or `(`. Scopes nest, and a quoted section inside one is skipped as
/// a unit, so `[nested[brackets], test]` is one element while `[nested[bracket, test]` is
/// malformed. A backslash outside quotes does not escape a bracket (DuckDB notes that
/// backslashes cannot be escaped outside quotes); it only suppresses the quote that would
/// follow it.
fn list_text_skip_to_close(
  chars : Array[Char],
  pos : Int32,
  escaped0 : Bool,
) -> Int32 {
  let n = chars.length()
  let brackets : Array[Char] = []
  let mut idx = pos
  let mut escaped = escaped0
  while idx < n {
    let mut set_escaped = false
    let ch = chars[idx]
    if ch == '"' || ch == '\'' {
      if !escaped {
        let close = list_text_skip_to_close_quotes(chars, idx)
        if close < 0 {
          return -1
        }
        idx = close
      }
    } else if ch == '{' {
      brackets.push('}')
    } else if ch == '(' {
      brackets.push(')')
    } else if ch == '[' {
      brackets.push(']')
    } else if brackets.length() > 0 && ch == brackets[brackets.length() - 1] {
      ignore(brackets.pop())
      if brackets.length() == 0 {
        return idx
      }
    } else if ch == '\\' {
      set_escaped = true
    }
    escaped = set_escaped
    idx = idx + 1
  }
  -1
}

///|
/// Advance over one character of an element. Returns `(pos, start, end, escaped, failed)`.
///
/// `start` and `end` are the first and last SIGNIFICANT character of the element seen so far
/// (-1 = none), which is how trailing whitespace is excluded without trimming the element's
/// interior; `end` is inclusive. `pos` is where the NEXT step starts: a quoted section or a
/// bracket scope is skipped as a unit, which is what makes `[a,b]` one element and not two.
fn list_text_value_step(
  chars : Array[Char],
  pos : Int32,
  escaped : Bool,
  start_pos : Int32,
  end_pos : Int32,
) -> (Int32, Int32, Int32, Bool, Bool) {
  let ch = chars[pos]
  let mut start = start_pos
  let mut end = end_pos
  let mut next = pos + 1
  if ch == '"' || ch == '\'' {
    if start < 0 {
      start = pos
    }
    if escaped {
      end = pos
    } else {
      let close = list_text_skip_to_close_quotes(chars, pos)
      if close < 0 {
        return (next, start, end, false, true)
      }
      end = close
      next = close + 1
    }
  } else if ch == '{' || ch == '(' || ch == '[' {
    if start < 0 {
      start = pos
    }
    let close = list_text_skip_to_close(chars, pos, escaped)
    if close < 0 {
      return (next, start, end, false, true)
    }
    end = close
    next = close + 1
  } else if ch == '\\' {
    if start < 0 {
      start = pos
    }
    return (next, start, pos, true, false)
  } else if !list_text_space(ch) {
    if start < 0 {
      start = pos
    }
    end = pos
  }
  (next, start, end, false, false)
}

///|
/// Whether a whole string is the four-letter NULL keyword, in any case.
///
/// The display rule needs this on a finished string (a list element that is the TEXT null must
/// be quoted so it cannot be read back as SQL NULL); the splitter needs the same predicate on a
/// slice of the list text, which `list_text_is_null` does.
fn list_text_is_null_keyword(value : String) -> Bool {
  let mut i = 0
  for ch in value {
    let expected = if i == 0 {
      110
    } else if i == 1 {
      117
    } else if i == 2 || i == 3 {
      108
    } else {
      return false
    }
    if !list_text_ci_char(ch, expected) {
      return false
    }
    i = i + 1
  }
  i == 4
}

///|
/// Whether `chars[start ..< end]` is DuckDB's NULL keyword, matched case-insensitively.
///
/// The check runs on the element's significant characters only, so ` NULL ` is NULL while a
/// quoted `'NULL'` is the four-character string.
fn list_text_is_null(chars : Array[Char], start : Int32, end : Int32) -> Bool {
  if end - start != 4 {
    return false
  }
  // 'n', 'u', 'l', 'l' in ASCII, upper or lower case. Written as code points because Char has
  // no case-folding conversion here and the keyword is four fixed ASCII letters.
  list_text_ci_char(chars[start], 110) &&
  list_text_ci_char(chars[start + 1], 117) &&
  list_text_ci_char(chars[start + 2], 108) &&
  list_text_ci_char(chars[start + 3], 108)
}

///|
/// Whether c is the lower-case ASCII letter expected, in either case.
fn list_text_ci_char(c : Char, expected : Int32) -> Bool {
  let code = c.to_int()
  code == expected || code == expected - 32
}

///|
/// The element text of one value: drop the quoting quotes, resolve escapes, keep brackets.
///
/// Ported from DuckDB 2.0.1's `HandleString`. Quotes and backslash escapes are recognised only
/// at the element's top level (`scopes` empty), so a quote that is part of a nested bracket
/// scope is an ordinary character.
fn list_text_element_text(
  chars : Array[Char],
  start : Int32,
  end : Int32,
  respect_scopes : Bool,
) -> String {
  let sb = StringBuilder()
  let scopes : Array[Char] = []
  let mut escaped = false
  let mut quoted = false
  let mut quote_char = 'a'
  let mut i = start
  while i < end {
    let ch = chars[i]
    if !escaped {
      let next_quote = if i + 1 < end {
        let nxt = chars[i + 1]
        nxt == '\'' || nxt == '"'
      } else {
        false
      }
      if scopes.length() == 0 && ch == '\\' && (quoted || next_quote) {
        escaped = true
        i = i + 1
        continue
      }
      // A quote opens or closes a quoted section EVEN INSIDE A BRACKET SCOPE, but the quote
      // characters are dropped only at the element's top level. That is 2.0.1's rule, and it
      // is not 1.4.x's: measured on the oracle, '{"name":"a}b"}' as a LIST element is
      // exactly that text -- quotes kept, and the '}' inside the quoted run does not close the
      // scope. Reading the quote only at the top level loses the closing quote, which then
      // makes the struct text unparseable downstream.
      if ch == '\'' || ch == '"' {
        if quoted && ch == quote_char {
          quoted = false
          if scopes.length() == 0 {
            i = i + 1
            continue
          }
        } else if !quoted {
          quoted = true
          quote_char = ch
          if scopes.length() == 0 {
            i = i + 1
            continue
          }
        }
      }
      if !quoted && scopes.length() > 0 && ch == scopes[scopes.length() - 1] {
        ignore(scopes.pop())
      }
      // A STRUCT KEY is scanned with RESPECT_SCOPES off: brackets in a key are ordinary
      // characters, which is what lets a field be named `{name}` or `user(name)`.
      if respect_scopes && !quoted && (ch == '[' || ch == '{' || ch == '(') {
        if ch == '[' {
          scopes.push(']')
        } else if ch == '{' {
          scopes.push('}')
        } else {
          scopes.push(')')
        }
      }
      sb.write_char(ch)
    } else {
      sb.write_char(ch)
      escaped = false
    }
    i = i + 1
  }
  sb.to_string()
}

///|
/// Split DuckDB's textual list representation into its elements; `None` when it is not a list.
///
/// Ported from DuckDB 2.0.1's `VectorStringToList::SplitStringList` (and
/// `SplitStringListInternal`), the rule behind `'[12,13,14]'::INT[]`. `None` is what DuckDB
/// reports as "Type VARCHAR with value ... can't be cast to the destination type ...": a
/// Conversion error, never a refusal.
///
/// Rules that are easy to get wrong, all measured on 2.0.1 through the oracle:
///   * `[  ]` and `[]` are the empty list, but `[,]` is two empty strings;
///   * a trailing comma adds an empty element (`[a,]` is `[a, '']`);
///   * whitespace around an element is dropped, whitespace inside quotes is kept;
///   * a backslash escapes only inside quotes, or before a quote character, so
///     `[hello\,world]` is three elements (`hello\`, `world`, ...) rather than one;
///   * `NULL` in any case is a SQL NULL element, `'NULL'` is the string.
fn split_list_text(text : String) -> Array[ListTextElement]? {
  let chars : Array[Char] = []
  for c in text {
    chars.push(c)
  }
  let n = chars.length()
  let mut pos = 0
  let mut escaped = false
  while pos < n && list_text_space(chars[pos]) {
    pos = pos + 1
    escaped = false
  }
  if pos == n || chars[pos] != '[' {
    return None
  }
  pos = pos + 1
  while pos < n && list_text_space(chars[pos]) {
    pos = pos + 1
    escaped = false
  }
  let out : Array[ListTextElement] = []
  let mut seen_value = false
  while pos < n {
    let mut start_pos = -1
    let mut end_pos = -1
    while pos < n && chars[pos] != ',' && chars[pos] != ']' {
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
    if chars[pos] != ']' || start_pos >= 0 || seen_value {
      if start_pos < 0 {
        out.push(ListTextText(""))
      } else if list_text_is_null(chars, start_pos, end_pos + 1) {
        out.push(ListTextNull)
      } else {
        out.push(
          ListTextText(
            list_text_element_text(chars, start_pos, end_pos + 1, true),
          ),
        )
      }
      seen_value = true
    }
    if chars[pos] == ']' {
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
