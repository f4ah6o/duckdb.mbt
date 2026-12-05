///|
/// LIKE / ILIKE / GLOB pattern matching.
///
/// The three matchers are iterative with one backtrack point per preceding `*`/`%`, so a
/// pattern such as `'%%%a%%%b%%a%b%%%%%a%c%%'` is O(text * pattern) rather than exponential.
/// They work on Unicode code points, which is what DuckDB counts.

///|
/// One character compared for equality, honouring ILIKE's case folding.
///
/// The fold is DuckDB's SIMPLE LOWERCASE mapping, measured over every code point by
/// scripts/generate_case_tables.mjs, and it is applied to both operands and to the ESCAPE
/// character. It is NOT Unicode case folding: 'ß' does not match 'SS', 'ı' does not match 'I'
/// and 'ς' does not match 'Σ' (oracle-checked; see case.mbt). Using upper() instead would
/// answer true for those two pairs, which is why the fold is lower and nothing else.
fn pattern_char_equal(a : Char, b : Char, case_insensitive : Bool) -> Bool {
  if case_insensitive {
    unicode_lower_char(a) == unicode_lower_char(b)
  } else {
    a == b
  }
}

///|
/// The escape character of a LIKE/ILIKE pattern: `None` for the empty string, `Some(c)` for one
/// code point.
///
/// Oracle-checked: DuckDB accepts '' and ONE UTF-8 BYTE, and rejects anything longer -- a
/// multi-byte character such as 'Σ' is refused even though it is one code point
/// (`'abc' LIKE 'abc' ESCAPE 'Σ'` errors in 2.0.1). The check is therefore on the byte length,
/// which for a single code point means "ASCII". This matters for ILIKE: the oracle lowercases
/// the pattern before matching, so the escape is folded too, and an escape character that is
/// always ASCII can only collide with an ASCII pattern character.
fn like_escape_char(value : String) -> Char? raise EngineError {
  let chars = value.to_array()
  if chars.length() == 0 {
    None
  } else if chars.length() == 1 && chars[0].to_int() < 128 {
    Some(chars[0])
  } else {
    raise EngineError::InvalidInput(
      message="Invalid escape string. Escape string must be empty or one character.",
    )
  }
}

///|
/// Whether `text` matches a LIKE pattern (`%` any sequence, `_` one character).
///
/// The trailing-escape error is raised LAZILY, which is DuckDB's behaviour: the oracle
/// answers false for `'xyz' LIKE 'abc#' ESCAPE '#'` (the literal mismatch is found first) and
/// errors for `'abcd' LIKE 'abc#' ESCAPE '#'` (the trailing escape is reached).
fn like_match(
  text : Array[Char],
  pattern : Array[Char],
  escape : Char?,
  case_insensitive : Bool,
) -> Bool raise EngineError {
  let n = text.length()
  let m = pattern.length()
  let mut i = 0
  let mut j = 0
  // The last `%` seen, and the text offset it started trying from.
  let mut star_j = -1
  let mut star_i = 0
  while i < n {
    let mut advanced = false
    if j < m {
      let p = pattern[j]
      // ILIKE folds the pattern before matching, and the oracle lowercases the ESCAPE value
      // with it, so escape detection uses the same comparison as a literal character. (Oracle:
      // 'ab' ILIKE 'aA' ESCAPE 'A' is false, not the raw-pattern trailing-escape error.)
      let is_escape = match escape {
        Some(e) => pattern_char_equal(p, e, case_insensitive)
        None => false
      }
      if is_escape {
        if j + 1 >= m {
          raise EngineError::InvalidInput(
            message="Like pattern must not end with escape character",
          )
        }
        if pattern_char_equal(text[i], pattern[j + 1], case_insensitive) {
          i = i + 1
          j = j + 2
          advanced = true
        }
      } else if p == '%' {
        star_j = j
        star_i = i
        j = j + 1
        advanced = true
      } else if p == '_' {
        i = i + 1
        j = j + 1
        advanced = true
      } else if pattern_char_equal(text[i], p, case_insensitive) {
        i = i + 1
        j = j + 1
        advanced = true
      }
    }
    if !advanced {
      if star_j >= 0 {
        star_i = star_i + 1
        i = star_i
        j = star_j + 1
      } else {
        return false
      }
    }
  }
  // The text is consumed: only `%` and the escape error can remain.
  while j < m {
    let p = pattern[j]
    let is_escape = match escape {
      Some(e) => pattern_char_equal(p, e, case_insensitive)
      None => false
    }
    if is_escape {
      if j + 1 >= m {
        raise EngineError::InvalidInput(
          message="Like pattern must not end with escape character",
        )
      }
      return false
    } else if p == '%' {
      j = j + 1
    } else {
      return false
    }
  }
  true
}

///|
/// Next pattern index after matching one GLOB class `[...]` against `c`, or `None` when the
/// class does not match. An unterminated class matches nothing, which is what the oracle
/// answers for `'4' GLOB '['` and `'abc' GLOB '*['`.
fn glob_class(pattern : Array[Char], open : Int32, c : Char) -> Int32? {
  let m = pattern.length()
  let mut i = open + 1
  let mut negated = false
  if i < m && pattern[i] == '!' {
    negated = true
    i = i + 1
  }
  let mut matched = false
  let mut first = true
  while i < m {
    // A closing bracket is a delimiter unless it is the first character of the class.
    if pattern[i] == ']' && !first {
      let hit = if negated { !matched } else { matched }
      return if hit { Some(i + 1) } else { None }
    }
    first = false
    // A range needs a character on both sides of '-'; a trailing '-' is a literal.
    if i + 2 < m && pattern[i + 1] == '-' && pattern[i + 2] != ']' {
      let low = pattern[i].to_int()
      let high = pattern[i + 2].to_int()
      let value = c.to_int()
      if value >= low && value <= high {
        matched = true
      }
      i = i + 3
    } else {
      if pattern[i] == c {
        matched = true
      }
      i = i + 1
    }
  }
  None
}

///|
/// Next pattern index after matching one GLOB unit at `j` against `c`. A trailing escape and
/// an unterminated class both mean "does not match", not an error.
fn glob_unit(pattern : Array[Char], j : Int32, c : Char) -> Int32? {
  let m = pattern.length()
  let p = pattern[j]
  if p == '?' {
    Some(j + 1)
  } else if p == '\\' {
    if j + 1 < m && pattern[j + 1] == c {
      Some(j + 2)
    } else {
      None
    }
  } else if p == '[' {
    glob_class(pattern, j, c)
  } else if p == c {
    Some(j + 1)
  } else {
    None
  }
}

///|
/// Whether `text` matches a GLOB pattern: `*` any sequence, `?` one character, `[...]` a
/// character class with ranges and `!` negation, `\` escapes the next character.
fn glob_match(text : Array[Char], pattern : Array[Char]) -> Bool {
  let n = text.length()
  let m = pattern.length()
  let mut i = 0
  let mut j = 0
  let mut star_j = -1
  let mut star_i = 0
  while i < n {
    let mut advanced = false
    if j < m {
      if pattern[j] == '*' {
        star_j = j
        star_i = i
        j = j + 1
        advanced = true
      } else {
        match glob_unit(pattern, j, text[i]) {
          Some(next) => {
            i = i + 1
            j = next
            advanced = true
          }
          None => ()
        }
      }
    }
    if !advanced {
      if star_j >= 0 {
        star_i = star_i + 1
        i = star_i
        j = star_j + 1
      } else {
        return false
      }
    }
  }
  while j < m && pattern[j] == '*' {
    j = j + 1
  }
  j == m
}

///|
/// `text LIKE pattern [ESCAPE escape]` / `ILIKE`. Any NULL argument answers NULL.
///
/// ILIKE is LIKE with the simple lowercase fold applied to both operands and to the escape
/// character; DuckDB implements it that way (it lowercases the pattern before matching, which
/// is observable through the trailing-escape error), so there is nothing else to it.
fn like_value(
  args : Array[Scalar],
  case_insensitive : Bool,
) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match (args[0], args[1]) {
    (String(text), String(pattern)) => {
      let escape = if args.length() == 3 {
        match args[2] {
          String(escape_text) => like_escape_char(escape_text)
          _ => None
        }
      } else {
        None
      }
      Bool(
        like_match(
          text.to_array(),
          pattern.to_array(),
          escape,
          case_insensitive,
        ),
      )
    }
    _ =>
      raise EngineError::Internal(
        message="LIKE reached evaluation with non-VARCHAR arguments",
      )
  }
}

///|
/// `text GLOB pattern`. Any NULL argument answers NULL.
fn glob_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match (args[0], args[1]) {
    (String(text), String(pattern)) =>
      Bool(glob_match(text.to_array(), pattern.to_array()))
    _ =>
      raise EngineError::Internal(
        message="GLOB reached evaluation with non-VARCHAR arguments",
      )
  }
}
