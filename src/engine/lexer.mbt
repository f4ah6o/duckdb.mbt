///|
/// The character an E'' numeric escape denotes. An out-of-range value is a parse error rather
/// than a dropped byte: this is a value the lexer was asked to produce and could not.
fn escape_string_char(value : Int32) -> Char? {
  value.to_char()
}

///|
/// Token kinds produced by the SQL lexer.
///
/// Keywords are lexed as `Ident` and matched case-insensitively by the parser. That
/// keeps the lexer free of a keyword table that would otherwise have to be kept in
/// sync with the parser, and it keeps column names that happen to be unquoted words
/// lexable without special cases.
#derive(Eq)
pub(all) enum TokenKind {
  /// An identifier or keyword.
  Ident(String)
  /// An integer or decimal numeric literal, kept as text until typed.
  Number(String)
  /// A quoted string literal with escapes already resolved.
  String(String)
  /// `,`
  Comma
  /// `(`
  LParen
  /// `)`
  RParen
  /// `[`
  LBracket
  /// `]`
  RBracket
  /// `{`, which opens a STRUCT literal: {'a': 1}.
  LBrace
  /// `}`
  RBrace
  /// `.`
  Dot
  /// `*`
  Star
  /// `^` or `**`, DuckDB's exponentiation operator. The two spellings are one token because
  /// they have the same meaning and precedence (measured on 2.0.1: `2 ^ 3` and `2 ** 3` are
  /// both DOUBLE 8, and they mix left-associatively: `2 ^ 2 ** 3` is `(2 ^ 2) ** 3`).
  Caret
  /// `^@`, DuckDB's starts-with operator (`'hello' ^@ 'h'`). It is one token so the parser
  /// does not have to decide between exponentiation and starts-with from a bare `^`.
  CaretAt
  /// `+`
  Plus
  /// `-`
  Minus
  /// `//`, DuckDB's integer division.
  DoubleSlash
  /// `/`
  Slash
  /// `%`
  Percent
  /// `=`
  Eq
  /// `<>` or `!=`
  NotEq
  /// `||`, DuckDB's string and list concatenation.
  Concat
  /// `&`, bitwise AND.
  Amp
  /// `&&`, the LIST "overlaps" operator. It shares no meaning with `&`.
  AmpAmp
  /// `|`, bitwise OR.
  Pipe
  /// `<<`, bitwise shift left.
  ShiftLeft
  /// `>>`, bitwise shift right.
  ShiftRight
  /// `~`, prefix bitwise NOT or infix regular-expression match. Which one it is is the
  /// parser's decision, because the token itself carries no position of its own.
  Tilde
  /// `~*`, case-insensitive regular-expression match.
  TildeStar
  /// `!~`, negated regular-expression match.
  NotTilde
  /// `!~*`, negated case-insensitive regular-expression match.
  NotTildeStar
  /// `~~`, DuckDB's symbolic spelling of LIKE.
  DoubleTilde
  /// `~~*`, DuckDB's symbolic spelling of ILIKE.
  DoubleTildeStar
  /// `!~~`, DuckDB's symbolic spelling of NOT LIKE.
  NotDoubleTilde
  /// `!~~*`, DuckDB's symbolic spelling of NOT ILIKE.
  NotDoubleTildeStar
  /// `<->`, DuckDB's list-distance (L2) operator.
  LtMinusGt
  /// `<=>`, DuckDB's list cosine-distance operator.
  LtEqGt
  /// `<@`, LIST "is contained in".
  LtAt
  /// `@>`, LIST "contains".
  AtGt
  /// `->`, JSON extraction (DuckDB's `json_extract`).
  Arrow
  /// `->>`, JSON text extraction (DuckDB's `json_extract_string`).
  ArrowText
  /// `<`
  Lt
  /// `<=`
  LtEq
  /// `>`
  Gt
  /// `>=`
  GtEq
  /// `::`
  Cast
  /// `:` inside a STRUCT literal: {'a': 1}.
  Colon
  /// `:=`, the named-argument separator: struct_pack(a := 1).
  ColonEq
  /// `;`
  Semicolon
  /// A statement parameter: `?`, `?N` or `$N`.
  ///
  /// The index is the parameter's 1-based NUMBER, which is what `EXECUTE name(...)` binds to and
  /// what DuckDB's own error messages name. A bare `?` takes the next number after the highest
  /// one seen so far (`SELECT $1, ?` makes `?` number 2), which is why the lexer carries the
  /// counter rather than the parser.
  Parameter(Int32)
  /// End of input.
  Eof
}

///|
/// A token plus the offset it started at, so parse errors can point at the source.
pub(all) struct Token {
  kind : TokenKind
  offset : Int32
}

///|
/// Lex `input` into tokens. Returns a positioned error message on malformed input.
pub fn tokenize(input : String) -> Result[Array[Token], EngineError] {
  tokenize_inner(input, false)
}

///|
/// Lex `input` into tokens, accepting statement parameters as tokens.
///
/// Only `PREPARE` uses this entry point: the prepared body is kept as TEXT and the EXECUTE
/// arguments are substituted into it, so the body's parameters never reach the parser or the
/// binder. Every other statement goes through `tokenize`, which reports DuckDB's own
/// "Values were not provided" error instead of a token stream, because a parameter in a
/// statement that has no value for it is exactly that error.
pub fn tokenize_with_parameters(
  input : String,
) -> Result[Array[Token], EngineError] {
  tokenize_inner(input, true)
}

///|
/// Whether `c` is a non-ASCII character that can appear in an unquoted identifier.
///
/// DuckDB's lexer treats every non-ASCII character as an identifier character, not just the
/// Unicode letters: measured on 2.0.1, `SELECT 1 AS 🦆`, `SELECT 1 AS €` and `SELECT 1 AS →`
/// all accept the character as a column name. The engine used an ASCII-only rule, which
/// rejected the corpus's `STRUCT(🦆 VARCHAR, 🦤 VARCHAR)`. Non-ASCII whitespace is excluded so
/// a stray non-breaking space still separates tokens.
fn is_non_ascii_identifier_char(c : Char) -> Bool {
  c.to_int() >= 0x80 && !c.is_whitespace()
}

///|
/// Consume a run of decimal digits, where a SINGLE `_` between two digits is a separator.
///
/// DuckDB's SQL numeric literals accept digit separators (`SELECT 1_000_000` is 1000000); the
/// string-to-number casts already share that grammar in `numeric_text.mbt`. The rule is the
/// same one measured there: the underscore is ignored only when a digit precedes it and a
/// digit follows it, so a leading, trailing or doubled underscore stops the run and leaves the
/// rest to the next token (`1__0` is the literal 1 followed by the identifier `__0`, which the
/// parser reads as an alias, exactly as DuckDB does).
fn scan_number_digits(chars : Array[Char], start : Int32, end : Int32) -> Int32 {
  let mut i = start
  while i < end &&
        (
          chars[i].is_ascii_digit() ||
          (chars[i] == '_' && i + 1 < end && chars[i + 1].is_ascii_digit())
        ) {
    i = i + 1
  }
  i
}

///|
fn tokenize_inner(
  input : String,
  allow_parameters : Bool,
) -> Result[Array[Token], EngineError] {
  let chars : Array[Char] = []
  for c in input {
    chars.push(c)
  }
  let tokens : Array[Token] = []
  let n = chars.length()
  let mut i = 0
  // The highest parameter number seen so far. A bare `?` takes the next one, so `SELECT $1, ?`
  // numbers the `?` 2 (measured on 2.0.1).
  let mut parameter_count = 0
  while i < n {
    let c = chars[i]
    if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
      i = i + 1
    } else if c == '-' && i + 1 < n && chars[i + 1] == '-' {
      // Line comment.
      while i < n && chars[i] != '\n' {
        i = i + 1
      }
    } else if c == '/' && i + 1 < n && chars[i + 1] == '*' {
      // Block comment. DuckDB nests them, so a `*/` closes only the innermost one and an inner
      // `;` stays text (measured on 2.0.0: `SELECT 1 /* a /* b */ ; */` answers 1). The
      // statement splitter in `batch.mbt` uses the same rule, so a boundary and the tokenizer
      // can never disagree about where a comment ends.
      let start = i
      i = i + 2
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
        return Err(EngineError::parse_at("unterminated block comment", start))
      }
    } else if (c == 'E' || c == 'e') && i + 1 < n && chars[i + 1] == '\'' {
      // DuckDB's escape string literal, E'...'. Measured on 2.0.1: \n \t \r \b \f are the
      // control characters, \\ \' \" unescape to themselves, an octal escape of up to three
      // digits (\1 is 0x01, \101 is 'A') and \xHH a byte, a backslash before ANY other
      // character yields that character (\q is 'q', \/ is '/'), and \u is NOT a unicode
      // escape (E'\u00e9' is the five characters u00e9).
      let start = i
      i = i + 2
      let sb = StringBuilder()
      let mut closed = false
      while i < n && !closed {
        let ch = chars[i]
        if ch == '\'' {
          if i + 1 < n && chars[i + 1] == '\'' {
            sb.write_char('\'')
            i = i + 2
          } else {
            i = i + 1
            closed = true
          }
        } else if ch == '\\' && i + 1 < n {
          let next = chars[i + 1]
          i = i + 2
          if next == 'n' {
            sb.write_char('\n')
          } else if next == 't' {
            sb.write_char('\t')
          } else if next == 'r' {
            sb.write_char('\r')
          } else if next == 'b' {
            sb.write_char('\u{08}')
          } else if next == 'f' {
            sb.write_char('\u{0C}')
          } else if next == 'x' || next == 'X' {
            let mut value = 0
            let mut digits = 0
            while digits < 2 &&
                  i < n &&
                  (
                    chars[i].is_ascii_digit() ||
                    (
                      chars[i].to_ascii_lowercase() >= 'a' &&
                      chars[i].to_ascii_lowercase() <= 'f'
                    )
                  ) {
              let digit = if chars[i].is_ascii_digit() {
                chars[i].to_int() - '0'.to_int()
              } else {
                chars[i].to_ascii_lowercase().to_int() - 'a'.to_int() + 10
              }
              value = value * 16 + digit
              digits = digits + 1
              i = i + 1
            }
            if digits == 0 {
              sb.write_char('x')
            } else {
              match escape_string_char(value) {
                Some(decoded) => sb.write_char(decoded)
                None =>
                  return Err(
                    EngineError::parse_at(
                      "invalid character escape in an E'' string literal", start,
                    ),
                  )
              }
            }
          } else if next >= '0' && next <= '7' {
            let mut value = next.to_int() - '0'.to_int()
            let mut digits = 1
            while digits < 3 && i < n && chars[i] >= '0' && chars[i] <= '7' {
              value = value * 8 + (chars[i].to_int() - '0'.to_int())
              digits = digits + 1
              i = i + 1
            }
            match escape_string_char(value) {
              Some(decoded) => sb.write_char(decoded)
              None =>
                return Err(
                  EngineError::parse_at(
                    "invalid character escape in an E'' string literal", start,
                  ),
                )
            }
          } else {
            // Every other escaped character is the character itself, which is what the oracle
            // answers for \q, \/ and \%.
            sb.write_char(next)
          }
        } else {
          sb.write_char(ch)
          i = i + 1
        }
      }
      if !closed {
        return Err(EngineError::parse_at("unterminated string literal", start))
      }
      tokens.push({ kind: String(sb.to_string()), offset: start, })
    } else if c.is_ascii_alphabetic() ||
      c == '_' ||
      is_non_ascii_identifier_char(c) {
      let start = i
      while i < n &&
            (
              chars[i].is_ascii_alphabetic() ||
              chars[i].is_ascii_digit() ||
              chars[i] == '_' ||
              is_non_ascii_identifier_char(chars[i])
            ) {
        i = i + 1
      }
      tokens.push({ kind: Ident(slice_chars(chars, start, i)), offset: start, })
    } else if c == '.' && i + 1 < n && chars[i + 1].is_ascii_digit() {
      // `.5` is a numeric literal in DuckDB as well as `0.5`, and it types as DECIMAL(1,1):
      // measured on 2.0.0, `typeof(.5)` is DECIMAL(1,1) while `typeof(0.5)` is DECIMAL(2,1),
      // so the leading zero is NOT written and cannot be counted in the width. A qualified
      // name can never start a component with a digit, which is what makes this unambiguous
      // next to a `.` field access.
      let start = i
      i = scan_number_digits(chars, i + 1, n)
      if i < n && (chars[i] == 'e' || chars[i] == 'E') {
        let probe = if i + 1 < n && (chars[i + 1] == '+' || chars[i + 1] == '-') {
          i + 2
        } else {
          i + 1
        }
        if probe < n && chars[probe].is_ascii_digit() {
          i = scan_number_digits(chars, probe, n)
        }
      }
      tokens.push({
        kind: Number(slice_chars(chars, start, i).replace_all(old="_", new="")),
        offset: start,
      })
    } else if c.is_ascii_digit() {
      let start = i
      i = scan_number_digits(chars, i, n)
      // A decimal point followed by a digit belongs to the literal; a bare trailing
      // dot is punctuation (qualified names never start with a digit, so this is
      // unambiguous).
      if i + 1 < n && chars[i] == '.' && chars[i + 1].is_ascii_digit() {
        i = scan_number_digits(chars, i + 1, n)
      }
      // Exponent form: 1e10, 1.5E-3.
      if i < n && (chars[i] == 'e' || chars[i] == 'E') {
        let probe = if i + 1 < n && (chars[i + 1] == '+' || chars[i + 1] == '-') {
          i + 2
        } else {
          i + 1
        }
        if probe < n && chars[probe].is_ascii_digit() {
          i = scan_number_digits(chars, probe, n)
        }
      }
      // The separators are spelling, not value: the token carries the canonical digits so
      // every reader of a Number (literals, type modifiers, frame offsets, INTERVAL units)
      // keeps parsing plain digits.
      tokens.push({
        kind: Number(slice_chars(chars, start, i).replace_all(old="_", new="")),
        offset: start,
      })
    } else if c == '"' {
      // A double-quoted identifier. DuckDB preserves the spelling and matches it
      // case-insensitively; `""` is an embedded double quote. The corpus uses one
      // (`CREATE TABLE t(abc INTEGER, "Bcd" INTEGER)`), and refusing the spelling would turn a
      // legal setup statement into a parse error.
      let start = i
      i = i + 1
      let sb = StringBuilder()
      let mut closed = false
      while i < n && !closed {
        let ch = chars[i]
        if ch == '"' {
          if i + 1 < n && chars[i + 1] == '"' {
            sb.write_char('"')
            i = i + 2
          } else {
            i = i + 1
            closed = true
          }
        } else {
          sb.write_char(ch)
          i = i + 1
        }
      }
      if !closed {
        return Err(
          EngineError::parse_at("unterminated quoted identifier", start),
        )
      }
      let name = sb.to_string()
      if name.length() == 0 {
        return Err(
          EngineError::parse_at("zero-length delimited identifier", start),
        )
      }
      tokens.push({ kind: Ident(name), offset: start, })
    } else if c == '\'' {
      let start = i
      i = i + 1
      let sb = StringBuilder()
      let mut closed = false
      while i < n && !closed {
        let ch = chars[i]
        if ch == '\'' {
          if i + 1 < n && chars[i + 1] == '\'' {
            sb.write_char('\'')
            i = i + 2
          } else {
            i = i + 1
            closed = true
          }
        } else {
          sb.write_char(ch)
          i = i + 1
        }
      }
      if !closed {
        return Err(EngineError::parse_at("unterminated string literal", start))
      }
      tokens.push({ kind: String(sb.to_string()), offset: start, })
    } else if c == '$' {
      // Dollar-quoted string literal: $tag$ ... $tag$, with an empty tag allowed ($$ ... $$).
      // DuckDB takes the body verbatim -- no escape processing at all -- which is why the corpus
      // uses it to write list/struct/map text that is full of backslashes.
      let start = i
      let mut tag_end = i + 1
      if tag_end < n && chars[tag_end] == '$' {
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
          // `$name` with no closing `$` is a NAMED statement parameter, not a string. Inside a
          // PREPARE body it names a parameter that EXECUTE supplies BY NAME (`EXECUTE p(x := 1)`,
          // measured on 2.0.1, and a positional `EXECUTE p(1)` refuses it); this engine binds the
          // numbered forms only, so the spelling is refused by name here rather than bound to a
          // position that DuckDB would not use. Outside a PREPARE body the name is a parameter
          // with no value, which is DuckDB's Invalid Input error.
          if allow_parameters {
            return Err(
              EngineError::NotSupported(
                feature="named prepared statement parameters",
                detail="a $name parameter is supplied by name (`EXECUTE p(x := 1)`); this engine binds the numbered ?N/$N parameters, and binding a name to a position would answer a different question than DuckDB does",
              ),
            )
          }
          return Err(
            EngineError::InvalidInput(
              message="Values were not provided for the following parameters: " +
                slice_chars(chars, tag_end, j),
            ),
          )
        }
      } else if tag_end < n && chars[tag_end].is_ascii_digit() {
        // `$N` is an explicitly numbered statement parameter. The number is kept, not a
        // position: `SELECT $2, $1` binds EXECUTE's first value to the SECOND output.
        let mut j = tag_end
        while j < n && chars[j].is_ascii_digit() {
          j = j + 1
        }
        let number = match
          parameter_number_of(slice_chars(chars, tag_end, j), start) {
          Ok(value) => value
          Err(error) => return Err(error)
        }
        if number > parameter_count {
          parameter_count = number
        }
        tokens.push({ kind: Parameter(number), offset: start, })
        i = j
        continue
      } else {
        return Err(EngineError::parse_at("unexpected character '$'", start))
      }
      let tag_body = slice_chars(chars, start + 1, tag_end)
      let body_length = tag_body.length()
      let mut close_start = -1
      let mut k = tag_end + 1
      while k < n && close_start < 0 {
        if chars[k] == '$' &&
          k + 1 + body_length < n &&
          chars[k + 1 + body_length] == '$' &&
          slice_chars(chars, k + 1, k + 1 + body_length) == tag_body {
          close_start = k
        } else {
          k = k + 1
        }
      }
      if close_start < 0 {
        return Err(
          EngineError::parse_at("unterminated dollar-quoted string", start),
        )
      }
      let body = slice_chars(chars, tag_end + 1, close_start)
      i = close_start + body_length + 2
      tokens.push({ kind: String(body), offset: start, })
    } else {
      let start = i
      let kind = match c {
        ',' => {
          i = i + 1
          Comma
        }
        '(' => {
          i = i + 1
          LParen
        }
        ')' => {
          i = i + 1
          RParen
        }
        '[' => {
          i = i + 1
          LBracket
        }
        ']' => {
          i = i + 1
          RBracket
        }
        '{' => {
          i = i + 1
          LBrace
        }
        '}' => {
          i = i + 1
          RBrace
        }
        '.' => {
          i = i + 1
          Dot
        }
        '*' =>
          // `**` is DuckDB's other spelling of exponentiation, not two multiplication signs:
          // `2 ** 3` is 8. A lone `*` keeps its meaning in SELECT lists and COUNT(*).
          if i + 1 < n && chars[i + 1] == '*' {
            i = i + 2
            Caret
          } else {
            i = i + 1
            Star
          }
        '+' => {
          i = i + 1
          Plus
        }
        '-' =>
          // `->` and `->>` are DuckDB's JSON extraction operators. They are lexed as one token
          // so the parser can refuse them by name instead of reporting a bare `>` character.
          if i + 1 < n && chars[i + 1] == '>' {
            if i + 2 < n && chars[i + 2] == '>' {
              i = i + 3
              ArrowText
            } else {
              i = i + 2
              Arrow
            }
          } else {
            i = i + 1
            Minus
          }
        '/' =>
          if i + 1 < n && chars[i + 1] == '/' {
            // `//` is integer division, not a comment: DuckDB's line comment is `--`, and its
            // block comment is handled above. Two slashes are one operator here.
            i = i + 2
            DoubleSlash
          } else {
            i = i + 1
            Slash
          }
        '%' => {
          i = i + 1
          Percent
        }
        '^' =>
          // `^@` is starts-with and `^` is exponentiation; neither shares a meaning with the
          // other, so the longer token is read first.
          if i + 1 < n && chars[i + 1] == '@' {
            i = i + 2
            CaretAt
          } else {
            i = i + 1
            Caret
          }
        ';' => {
          i = i + 1
          Semicolon
        }
        '=' =>
          // DuckDB's grammar has `a_expr EQUALS a_expr` alongside the plain `'='`, so `==` is
          // an exact synonym for `=` and not two tokens. Reading it as two made the second
          // one start an operand, which surfaced as the whole `parse: expected an expression`
          // bucket's headline (`1 == 0`), when the operator itself is trivial.
          if i + 1 < n && chars[i + 1] == '=' {
            i = i + 2
            Eq
          } else if i + 1 < n && chars[i + 1] == '>' {
            // `=>` is DuckDB's other spelling of a named argument, accepted everywhere `:=` is
            // (`struct_pack(a => 1)`, `histogram_values(t, i, bin_count => 10)`). It is the
            // same token as `:=` because the parser must treat the two spellings identically.
            i = i + 2
            ColonEq
          } else {
            i = i + 1
            Eq
          }
        '<' =>
          if i + 1 < n && chars[i + 1] == '=' {
            // `<=>` is the list cosine distance, a single operator rather than `<=` followed
            // by `>`. It has to be read before the two-character `<=`.
            if i + 2 < n && chars[i + 2] == '>' {
              i = i + 3
              LtEqGt
            } else {
              i = i + 2
              LtEq
            }
          } else if i + 1 < n && chars[i + 1] == '>' {
            i = i + 2
            NotEq
          } else if i + 1 < n && chars[i + 1] == '<' {
            i = i + 2
            ShiftLeft
          } else if i + 1 < n && chars[i + 1] == '-' {
            // `<->` is the list distance operator. `<-` cannot begin anything else: `a < -1`
            // has a digit or a space at this position, and `x<-y` has an identifier.
            if i + 2 < n && chars[i + 2] == '>' {
              i = i + 3
              LtMinusGt
            } else {
              i = i + 1
              Lt
            }
          } else if i + 1 < n && chars[i + 1] == '@' {
            i = i + 2
            LtAt
          } else {
            i = i + 1
            Lt
          }
        '>' =>
          if i + 1 < n && chars[i + 1] == '=' {
            i = i + 2
            GtEq
          } else if i + 1 < n && chars[i + 1] == '>' {
            i = i + 2
            ShiftRight
          } else {
            i = i + 1
            Gt
          }
        '!' =>
          if i + 1 < n && chars[i + 1] == '=' {
            i = i + 2
            NotEq
          } else if i + 1 < n && chars[i + 1] == '~' {
            // `!~~` and `!~~*` are NOT LIKE and NOT ILIKE, which are LONGER tokens than the
            // regex `!~`/`!~*` they share a first character with. Read longest first, or
            // `!~~*` splits into `!~` and a stray `~*`.
            if i + 2 < n && chars[i + 2] == '~' {
              if i + 3 < n && chars[i + 3] == '*' {
                i = i + 4
                NotDoubleTildeStar
              } else {
                i = i + 3
                NotDoubleTilde
              }
            } else if i + 2 < n && chars[i + 2] == '*' {
              i = i + 3
              NotTildeStar
            } else {
              i = i + 2
              NotTilde
            }
          } else {
            return Err(EngineError::parse_at("unexpected character '!'", start))
          }
        '|' =>
          if i + 1 < n && chars[i + 1] == '|' {
            i = i + 2
            Concat
          } else {
            i = i + 1
            Pipe
          }
        '&' =>
          if i + 1 < n && chars[i + 1] == '&' {
            i = i + 2
            AmpAmp
          } else {
            i = i + 1
            Amp
          }
        '~' =>
          if i + 1 < n && chars[i + 1] == '~' {
            if i + 2 < n && chars[i + 2] == '*' {
              i = i + 3
              DoubleTildeStar
            } else {
              i = i + 2
              DoubleTilde
            }
          } else if i + 1 < n && chars[i + 1] == '*' {
            i = i + 2
            TildeStar
          } else {
            i = i + 1
            Tilde
          }
        '@' =>
          if i + 1 < n && chars[i + 1] == '>' {
            i = i + 2
            AtGt
          } else {
            return Err(EngineError::parse_at("unexpected character '@'", start))
          }
        ':' =>
          if i + 1 < n && chars[i + 1] == ':' {
            i = i + 2
            Cast
          } else if i + 1 < n && chars[i + 1] == '=' {
            // The named-argument separator. It is its own token, not ':' followed by '=', so a
            // struct literal's ':' and struct_pack's ':=' cannot be confused by the parser.
            i = i + 2
            ColonEq
          } else {
            i = i + 1
            Colon
          }
        // DuckDB's positional statement parameter. A bare `?` takes the next number (`?` after
        // `$1` is number 2); `?N` writes the number out, which measured on 2.0.1 is the same
        // parameter `$N` names (`PREPARE c AS SELECT ?1, ?2; EXECUTE c(7, 8)` is 7, 8).
        '?' => {
          let mut j = i + 1
          while j < n && chars[j].is_ascii_digit() {
            j = j + 1
          }
          let number = if j > i + 1 {
            match parameter_number_of(slice_chars(chars, i + 1, j), start) {
              Ok(value) => value
              Err(error) => return Err(error)
            }
          } else {
            parameter_count + 1
          }
          if number > parameter_count {
            parameter_count = number
          }
          tokens.push({ kind: Parameter(number), offset: start, })
          i = j
          continue
        }
        _ =>
          return Err(
            EngineError::parse_at(
              "unexpected character '" + c.to_string() + "'",
              start,
            ),
          )
      }
      tokens.push({ kind, offset: start, })
    }
  }
  // A statement that is not a PREPARE body has no values for its parameters, and DuckDB reports
  // exactly that at execution: "Invalid Input Error: Values were not provided for the following
  // parameters: 1, 2". Reporting it here (the only place the parameter numbers are known) keeps
  // the category DuckDB uses, so a `statement error` step that expects it stays a real rejection
  // instead of becoming a named refusal -- and no statement is ever run with a parameter left
  // unbound.
  if !allow_parameters {
    let missing : Array[String] = []
    for token in tokens {
      match token.kind {
        Parameter(number) =>
          if !missing.contains(number.to_string()) {
            missing.push(number.to_string())
          }
        _ => ()
      }
    }
    if missing.length() > 0 {
      return Err(
        EngineError::InvalidInput(
          message="Values were not provided for the following parameters: " +
            missing.join(", "),
        ),
      )
    }
  }
  tokens.push({ kind: Eof, offset: n, })
  Ok(tokens)
}

///|
/// Read the number written after `?` or `$`, which must be positive.
///
/// Measured on 2.0.1: `SELECT $0` and `SELECT ?0` are Parser Error "Parameter numbers must be
/// greater than 0". The bound above it is this engine's own: a number past `Int32` cannot index a
/// parameter list, so a statement that names one is refused rather than wrapped around.
fn parameter_number_of(
  text : String,
  offset : Int32,
) -> Result[Int32, EngineError] {
  let parsed : Int64? = Some(@str.parse_int64(text)) catch { _ => None }
  match parsed {
    Some(value) =>
      if value <= 0L {
        Err(
          EngineError::parse_at(
            "Parameter numbers must be greater than 0", offset,
          ),
        )
      } else if value > 2147483647L {
        Err(EngineError::parse_at("parameter number is too large", offset))
      } else {
        Ok(value.to_int())
      }
    None => Err(EngineError::parse_at("parameter number is too large", offset))
  }
}

///|
/// Copy `chars[start ..< end]` into a string.
fn slice_chars(chars : Array[Char], start : Int32, end : Int32) -> String {
  let sb = StringBuilder()
  for i = start; i < end; i = i + 1 {
    sb.write_char(chars[i])
  }
  sb.to_string()
}
