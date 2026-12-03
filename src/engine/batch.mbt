///|
/// A semicolon-separated statement list, split into the statements DuckDB would run.
///
/// DuckDB executes every statement in one SQL string, in order, and returns the last result
/// (measured on 2.0.0: `SELECT 1; SELECT 2` answers 2). `Database::execute` therefore runs the
/// list this function returns and keeps the last output; everything that distinguishes a
/// statement from a value belongs to the lexer and the parser, so this file only decides where
/// one statement ENDS.
///
/// The separator is a top-level `;` only. One inside a string literal, a quoted identifier, a
/// dollar-quoted body, a comment or a parenthesised expression is not a boundary -- DuckDB's own
/// parser draws exactly that line (measured: `SELECT (1;2)` is a syntax error rather than two
/// statements, while `SELECT ';'` and `SELECT $$a;b$$` are values).
///
/// A statement holding only whitespace and comments is dropped, so `SELECT 1;;` is one statement
/// and `;` alone is none.

///|
/// The index just past a quoted run that starts at `start`, or `None` when it never closes.
///
/// `backslash` selects DuckDB's E'' rule: there a backslash escapes the NEXT character, so the
/// quote in `E'a\';b'` does not end the literal. Plain `'...'` and `"..."` have no backslash
/// escape -- only the doubled quote -- which is why the flag exists instead of one shared rule.
fn skip_quoted_run(
  chars : Array[Char],
  start : Int32,
  quote : Char,
  backslash : Bool,
) -> Int32? {
  let n = chars.length()
  let mut i = start + 1
  while i < n {
    let c = chars[i]
    if c == quote {
      if i + 1 < n && chars[i + 1] == quote {
        i = i + 2
      } else {
        return Some(i + 1)
      }
    } else if backslash && c == '\\' && i + 1 < n {
      i = i + 2
    } else {
      i = i + 1
    }
  }
  None
}

///|
/// The index just past a `$tag$ ... $tag$` body that starts at `start`.
///
/// `Ok(None)` when the `$` does not open a dollar-quoted literal: `$1` and `$name` are statement
/// parameters, and a lone `$` is a character the parser judges. `Err` when the opener has no
/// closing delimiter -- like the lexer, the statement list is rejected before any of it runs,
/// which is what DuckDB does for an unterminated literal in ANY statement (measured: a batch whose
/// second statement has an unterminated quote creates the table its first statement defines
/// nowhere).
fn dollar_quote_end(
  chars : Array[Char],
  start : Int32,
) -> Result[Int32?, EngineError] {
  let n = chars.length()
  let mut tag_end = start + 1
  if tag_end < n && chars[tag_end] == '$' {
    // `$$ ... $$`: an empty tag, the spelling the corpus uses.
    ()
  } else if tag_end < n &&
    (chars[tag_end].is_ascii_alphabetic() || chars[tag_end] == '_') {
    let mut j = tag_end
    while j < n &&
          (
            chars[j].is_ascii_alphabetic() ||
            chars[j].is_ascii_digit() ||
            chars[j] == '_'
          ) {
      j = j + 1
    }
    if j < n && chars[j] == '$' {
      tag_end = j
    } else {
      // `$name` with no closing `$` is a parameter, not an opener.
      return Ok(None)
    }
  } else {
    return Ok(None)
  }
  let tag_body = slice_chars(chars, start + 1, tag_end)
  let tag_length = tag_body.length()
  let mut k = tag_end + 1
  while k < n {
    if chars[k] == '$' &&
      k + 1 + tag_length < n &&
      chars[k + 1 + tag_length] == '$' &&
      slice_chars(chars, k + 1, k + 1 + tag_length) == tag_body {
      return Ok(Some(k + tag_length + 2))
    }
    k = k + 1
  }
  Err(EngineError::parse_at("unterminated dollar-quoted string", start))
}

///|
/// Split one SQL string into the statements to execute, in order.
fn split_sql_statements(sql : String) -> Result[Array[String], EngineError] {
  let chars : Array[Char] = []
  for c in sql {
    chars.push(c)
  }
  let n = chars.length()
  let statements : Array[String] = []
  let mut i = 0
  // The first character of the statement being scanned: the piece between two separators keeps
  // its leading whitespace, which the parser ignores anyway.
  let mut start = 0
  // Parenthesis depth. A `;` inside a parenthesised expression is NOT a separator; DuckDB
  // rejects it in the parser instead (`SELECT (1;2)` is a syntax error), and splitting there
  // would answer a different question than the one asked.
  let mut depth = 0
  // Whether the statement being scanned has a real token yet. Comments and whitespace do not
  // set it, which is what makes an empty statement between separators benign.
  let mut content = false
  while i < n {
    let c = chars[i]
    if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
      i = i + 1
    } else if c == '-' && i + 1 < n && chars[i + 1] == '-' {
      // Line comment, to the end of the line (a `;` inside it is text).
      i = i + 2
      while i < n && chars[i] != '\n' {
        i = i + 1
      }
    } else if c == '/' && i + 1 < n && chars[i + 1] == '*' {
      let comment_start = i
      i = i + 2
      // DuckDB nests block comments, so a `*/` closes only the innermost one (measured on
      // 2.0.0: `SELECT 1 /* a /* b */ ; */` runs and the `;` stays commented).
      let mut open = 1
      while i < n && open > 0 {
        if chars[i] == '/' && i + 1 < n && chars[i + 1] == '*' {
          open = open + 1
          i = i + 2
        } else if chars[i] == '*' && i + 1 < n && chars[i + 1] == '/' {
          open = open - 1
          i = i + 2
        } else {
          i = i + 1
        }
      }
      if open > 0 {
        return Err(
          EngineError::parse_at("unterminated block comment", comment_start),
        )
      }
    } else if c == '\'' {
      content = true
      match skip_quoted_run(chars, i, '\'', false) {
        Some(end) => i = end
        None =>
          return Err(EngineError::parse_at("unterminated string literal", i))
      }
    } else if (c == 'E' || c == 'e') && i + 1 < n && chars[i + 1] == '\'' {
      // Only at a token start: the identifier scan below consumes a word such as `abcE` whole,
      // so this arm sees an `E` that the lexer also reads as the start of an E'' literal.
      content = true
      // The literal's own opening quote is at `i + 1`; the function counts from there.
      match skip_quoted_run(chars, i + 1, '\'', true) {
        Some(end) => i = end
        None =>
          return Err(EngineError::parse_at("unterminated string literal", i))
      }
    } else if c == '"' {
      content = true
      match skip_quoted_run(chars, i, '"', false) {
        Some(end) => i = end
        None =>
          return Err(EngineError::parse_at("unterminated quoted identifier", i))
      }
    } else if c == '$' {
      content = true
      match dollar_quote_end(chars, i) {
        Ok(Some(end)) => i = end
        Ok(None) => i = i + 1
        Err(error) => return Err(error)
      }
    } else if c == ';' && depth == 0 {
      if content {
        statements.push(slice_chars(chars, start, i))
        content = false
      }
      i = i + 1
      start = i
    } else if c == '(' {
      depth = depth + 1
      content = true
      i = i + 1
    } else if c == ')' {
      if depth > 0 {
        depth = depth - 1
      }
      content = true
      i = i + 1
    } else {
      content = true
      if c.is_ascii_alphabetic() || c == '_' {
        // Words are consumed whole so the E'' arm above only fires at a token start.
        while i < n &&
              (
                chars[i].is_ascii_alphabetic() ||
                chars[i].is_ascii_digit() ||
                chars[i] == '_'
              ) {
          i = i + 1
        }
      } else {
        i = i + 1
      }
    }
  }
  if content {
    statements.push(slice_chars(chars, start, n))
  }
  Ok(statements)
}
