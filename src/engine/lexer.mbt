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
  let chars : Array[Char] = []
  for c in input {
    chars.push(c)
  }
  let tokens : Array[Token] = []
  let n = chars.length()
  let mut i = 0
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
      let start = i
      i = i + 2
      let mut closed = false
      while i < n && !closed {
        if chars[i] == '*' && i + 1 < n && chars[i + 1] == '/' {
          i = i + 2
          closed = true
        } else {
          i = i + 1
        }
      }
      if !closed {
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
    } else if c.is_ascii_alphabetic() || c == '_' {
      let start = i
      while i < n &&
            (
              chars[i].is_ascii_alphabetic() ||
              chars[i].is_ascii_digit() ||
              chars[i] == '_'
            ) {
        i = i + 1
      }
      tokens.push({ kind: Ident(slice_chars(chars, start, i)), offset: start, })
    } else if c.is_ascii_digit() {
      let start = i
      while i < n && chars[i].is_ascii_digit() {
        i = i + 1
      }
      // A decimal point followed by a digit belongs to the literal; a bare trailing
      // dot is punctuation (qualified names never start with a digit, so this is
      // unambiguous).
      if i + 1 < n && chars[i] == '.' && chars[i + 1].is_ascii_digit() {
        i = i + 1
        while i < n && chars[i].is_ascii_digit() {
          i = i + 1
        }
      }
      // Exponent form: 1e10, 1.5E-3.
      if i < n && (chars[i] == 'e' || chars[i] == 'E') {
        let probe = if i + 1 < n && (chars[i + 1] == '+' || chars[i + 1] == '-') {
          i + 2
        } else {
          i + 1
        }
        if probe < n && chars[probe].is_ascii_digit() {
          i = probe
          while i < n && chars[i].is_ascii_digit() {
            i = i + 1
          }
        }
      }
      tokens.push({ kind: Number(slice_chars(chars, start, i)), offset: start, })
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
          // $name with no closing $ is a named statement parameter, not a string. Naming it
          // keeps a PREPARE body from being reported as a lexer failure on a construct DuckDB
          // supports, which would let a later statement-error step pass for the wrong reason.
          return Err(
            EngineError::NotSupported(
              feature="prepared statement parameters",
              detail="$name and $N parameters need a binding layer this engine does not have",
            ),
          )
        }
      } else if tag_end < n && chars[tag_end].is_ascii_digit() {
        return Err(
          EngineError::NotSupported(
            feature="prepared statement parameters",
            detail="$name and $N parameters need a binding layer this engine does not have",
          ),
        )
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
        '?' =>
          // A bare question mark is DuckDB's positional statement parameter. The engine has no
          // binding layer, so it is refused BY NAME here rather than as an unexpected character:
          // a lexer failure would read as "DuckDB rejects this too" and let a later
          // statement-error step pass for the wrong reason.
          return Err(
            EngineError::NotSupported(
              feature="prepared statement parameters",
              detail="? parameters need a binding layer this engine does not have",
            ),
          )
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
  tokens.push({ kind: Eof, offset: n, })
  Ok(tokens)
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
