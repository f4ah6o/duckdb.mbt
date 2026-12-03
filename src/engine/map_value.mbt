///|
/// One value slot of a MAP text literal: the text between `=` and `,`/`}`, or SQL NULL when the
/// text is exactly `null` (case-insensitive, unquoted) -- DuckDB's map-split rule.
priv enum MapTextValue {
  MapTextNull
  MapTextText(String)
}

///|
/// Scanner over DuckDB's MAP text form, `{key=value, ...}`.
///
/// This is a direct port of the pinned oracle's `SplitStringMapInternal` /
/// `ValueStateTransition` / `HandleString` (src/function/cast/vector_cast_helpers.cpp at
/// 2.0.1). It is a port rather than a re-derivation because every branch is observable: an
/// escaped `}` still ENDS a value, an unescaped `,` inside a value splits the entry, a quoted
/// key keeps its spaces, and a backslash drops only before a quote outside quotes. A simpler
/// splitter would answer a different map for the same text.
priv struct MapTextScanner {
  buf : Array[Char]
  mut pos : Int32
  mut escaped : Bool
  mut failed : Bool
}

///|
fn MapTextScanner::new(text : String) -> MapTextScanner {
  { buf: text.to_array(), pos: 0, escaped: false, failed: false, }
}

///|
fn MapTextScanner::length(self : MapTextScanner) -> Int32 {
  self.buf.length()
}

///|
/// `SkipWhitespace`: advance over ASCII whitespace and clear the escape state.
fn MapTextScanner::skip_whitespace(self : MapTextScanner) -> Unit {
  while self.pos < self.buf.length() && map_char_is_space(self.buf[self.pos]) {
    self.pos = self.pos + 1
    self.escaped = false
  }
}

///|
/// `SkipToCloseQuotes`: leave `pos` on the closing quote, or fail when the text ends first.
fn MapTextScanner::skip_to_close_quotes(self : MapTextScanner) -> Bool {
  let quote = self.buf[self.pos]
  self.pos = self.pos + 1
  while self.pos < self.buf.length() {
    let mut set_escaped = false
    if self.buf[self.pos] == '\\' {
      if !self.escaped {
        set_escaped = true
      }
    } else if self.buf[self.pos] == quote && !self.escaped {
      return true
    }
    self.escaped = set_escaped
    self.pos = self.pos + 1
  }
  false
}

///|
/// `SkipToClose`: leave `pos` on the matching close bracket of a nested value.
fn MapTextScanner::skip_to_close(self : MapTextScanner) -> Bool {
  let brackets : Array[Char] = []
  while self.pos < self.buf.length() {
    let ch = self.buf[self.pos]
    let mut set_escaped = false
    if ch == '"' || ch == '\'' {
      if !self.escaped {
        if !self.skip_to_close_quotes() {
          return false
        }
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
        return true
      }
    } else if ch == '\\' {
      //! Backslashes are not escapes outside quotes: they cannot escape brackets, exactly as
      //! the oracle notes.
      set_escaped = true
    }
    self.escaped = set_escaped
    self.pos = self.pos + 1
  }
  false
}

///|
/// `ValueStateTransition`: one step of a key or value scan.
///
/// `start` is `-1` until the first significant character (or opening quote/bracket); `end_pos`
/// is the last significant position. The caller uses `start` to decide empty vs present.
fn MapTextScanner::value_state_transition(
  self : MapTextScanner,
  start : Int32,
  end_pos : Int32,
) -> (Int32, Int32) {
  let ch = self.buf[self.pos]
  let mut next_start = start
  let mut next_end = end_pos
  let mut set_escaped = false
  if ch == '"' || ch == '\'' {
    if next_start < 0 {
      next_start = self.pos
    }
    if !self.escaped {
      if !self.skip_to_close_quotes() {
        self.failed = true
        return (next_start, next_end)
      }
    }
    next_end = self.pos
  } else if ch == '{' || ch == '(' || ch == '[' {
    if next_start < 0 {
      next_start = self.pos
    }
    if !self.skip_to_close() {
      self.failed = true
      return (next_start, next_end)
    }
    next_end = self.pos
  } else if ch == '\\' {
    if next_start < 0 {
      next_start = self.pos
    }
    set_escaped = true
    next_end = self.pos
  } else if !map_char_is_space(ch) {
    if next_start < 0 {
      next_start = self.pos
    }
    next_end = self.pos
  }
  self.escaped = set_escaped
  self.pos = self.pos + 1
  (next_start, next_end)
}

///|
/// `HandleString`: the text of one key or value, with its surrounding quotes removed and its
/// escapes decoded by the oracle's rule.
fn map_handle_string(buf : Array[Char], start : Int32, end : Int32) -> String {
  let sb = StringBuilder()
  let mut escaped = false
  let mut quoted = false
  let mut quote_char = '\u{0}'
  let scopes : Array[Char] = []
  let mut i = start
  while i < end {
    let ch = buf[i]
    if !escaped {
      if ch == '\\' {
        if quoted ||
          (
            scopes.length() == 0 &&
            i + 1 < end &&
            (buf[i + 1] == '\'' || buf[i + 1] == '"')
          ) {
          escaped = true
          if scopes.length() > 0 {
            sb.write_char(ch)
          }
          i = i + 1
          continue
        }
      }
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
      if !quoted && (ch == '[' || ch == '{' || ch == '(') {
        //! `RESPECT_SCOPES` is true for MAP keys and values.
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
/// Whether a key/value slice is DuckDB's `IsNull`: exactly four characters spelling `null` in
/// any case. A quoted `'null'` is longer than four characters and is therefore the TEXT
/// "null", not SQL NULL.
fn map_text_is_null(buf : Array[Char], start : Int32, end : Int32) -> Bool {
  if end - start != 4 {
    return false
  }
  let lowered = StringBuilder()
  let mut i = start
  while i < end {
    lowered.write_char(buf[i])
    i = i + 1
  }
  lowered.to_string().to_lower() == "null"
}

///|
/// Split a VARCHAR into MAP entries, or `None` when the text is not a well-formed map or a key
/// is the unquoted word `null` (a NULL key, which DuckDB refuses).
///
/// A NULL VALUE is `MapTextNull`; a malformed text, a NULL key, an unterminated quote/bracket or
/// trailing input after `}` are all `None`, which the caller turns into a Conversion error for
/// CAST and into SQL NULL for TRY_CAST.
fn split_map_text(text : String) -> Array[(String, MapTextValue)]? {
  let scanner = MapTextScanner::new(text)
  let buf = scanner.buf
  let len = scanner.length()
  scanner.skip_whitespace()
  if scanner.pos == len || buf[scanner.pos] != '{' {
    return None
  }
  scanner.pos = scanner.pos + 1
  scanner.skip_whitespace()
  if scanner.pos == len {
    return None
  }
  if buf[scanner.pos] == '}' {
    scanner.pos = scanner.pos + 1
    scanner.skip_whitespace()
    return if scanner.pos == len { Some([]) } else { None }
  }
  let entries : Array[(String, MapTextValue)] = []
  while scanner.pos < len {
    let mut start = -1
    let mut end_pos = -1
    while scanner.pos < len && buf[scanner.pos] != '=' {
      let (next_start, next_end) = scanner.value_state_transition(
        start, end_pos,
      )
      start = next_start
      end_pos = next_end
      if scanner.failed {
        return None
      }
    }
    if scanner.pos == len {
      return None
    }
    let key_start = if start < 0 { 0 } else { start }
    let key_end = if start < 0 { 0 } else { end_pos + 1 }
    if map_text_is_null(buf, key_start, key_end) {
      return None
    }
    let key = map_handle_string(buf, key_start, key_end)
    scanner.pos = scanner.pos + 1
    scanner.skip_whitespace()
    start = -1
    end_pos = -1
    while scanner.pos < len &&
          buf[scanner.pos] != ',' &&
          buf[scanner.pos] != '}' {
      let (next_start, next_end) = scanner.value_state_transition(
        start, end_pos,
      )
      start = next_start
      end_pos = next_end
      if scanner.failed {
        return None
      }
    }
    if scanner.pos == len {
      return None
    }
    let value = if start < 0 {
      MapTextText("")
    } else if map_text_is_null(buf, start, end_pos + 1) {
      MapTextNull
    } else {
      MapTextText(map_handle_string(buf, start, end_pos + 1))
    }
    entries.push((key, value))
    if buf[scanner.pos] == '}' {
      break
    }
    scanner.pos = scanner.pos + 1
    scanner.skip_whitespace()
  }
  scanner.pos = scanner.pos + 1
  scanner.skip_whitespace()
  if scanner.pos == len {
    Some(entries)
  } else {
    None
  }
}
