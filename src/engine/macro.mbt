///|
/// A user-defined macro: `CREATE MACRO <name>(<params>) AS [TABLE] <body>`.
///
/// The body is kept as its own SOURCE TEXT rather than as a parsed expression, for the same
/// reason a prepared statement's body is (see `prepared.mbt`): this engine expands a macro by
/// substituting the argument expressions into the parameter positions and re-reading the
/// result, and a token-level substitution is exact for every body -- including one that hides
/// its parameters inside a subquery, which an expression tree carries as opaque text.
pub(all) struct Macro {
  name : String
  params : Array[String]
  /// The body exactly as written after `AS` (or `AS TABLE`), in the statement's own text.
  body : String
  /// `AS TABLE <query>`: the body is a whole query and the macro stands in FROM position.
  is_table : Bool
}

///|
/// How many macro calls one statement may expand into before it is refused.
///
/// The bound exists because a macro can name itself (`CREATE MACRO f(x) AS f(x)`), which is a
/// recursion with no base case. Refusing by name beats looping or answering a truncated
/// expansion.
let macro_expansion_bound : Int32 = 64

///|
/// The stored macro with this name, case-insensitively.
fn find_macro(db : Database, name : String) -> Macro? {
  let target = name.to_lower()
  for entry in db.macros {
    if entry.name.to_lower() == target {
      return Some(entry)
    }
  }
  None
}

///|
/// Remove the stored macro with this name, reporting whether one was found.
fn forget_macro(db : Database, name : String) -> Bool {
  let target = name.to_lower()
  let kept : Array[Macro] = []
  let mut found = false
  for entry in db.macros {
    if entry.name.to_lower() == target {
      found = true
    } else {
      kept.push(entry)
    }
  }
  db.macros.clear()
  for entry in kept {
    db.macros.push(entry)
  }
  found
}

///|
/// The characters of a string, so a token offset can be sliced exactly.
fn macro_chars(text : String) -> Array[Char] {
  let chars : Array[Char] = []
  for c in text {
    chars.push(c)
  }
  chars
}

///|
/// The token index of the bracket that closes the one opened at `open`.
fn macro_matching_close(tokens : Array[Token], open : Int32) -> Int32? {
  let mut depth = 0
  let mut index = open
  while index < tokens.length() {
    match tokens[index].kind {
      LParen => depth = depth + 1
      RParen => {
        depth = depth - 1
        if depth == 0 {
          return Some(index)
        }
      }
      _ => ()
    }
    index = index + 1
  }
  None
}

///|
/// The parameter position `word` names, or None when the body uses it as something else.
fn macro_param_index(entry : Macro, word : String) -> Int32? {
  let lower = word.to_lower()
  for i = 0; i < entry.params.length(); i = i + 1 {
    if entry.params[i].to_lower() == lower {
      return Some(i)
    }
  }
  None
}

///|
/// Rewrite the body's parameter occurrences into the argument texts.
///
/// The substitution is by TOKEN, never by substring: only an identifier token whose whole text
/// names a parameter is replaced, so a string literal that happens to contain `x` and an
/// identifier that merely starts with `x` are both left alone. Each argument is wrapped in
/// parentheses, which is what keeps `CREATE MACRO double(x) AS x * 2` answering `(a + 1) * 2`
/// rather than `a + 1 * 2` when it is called as `double(a + 1)`.
fn substitute_macro_params(
  body : String,
  entry : Macro,
  args : Array[String],
) -> String {
  let tokens = match tokenize_with_parameters(body) {
    Ok(tokens) => tokens
    Err(_) => return body
  }
  let chars = macro_chars(body)
  let pieces : Array[String] = []
  let mut cursor = 0
  for index = 0; index < tokens.length(); index = index + 1 {
    match tokens[index].kind {
      Ident(word) =>
        match macro_param_index(entry, word) {
          Some(position) => {
            let start = tokens[index].offset
            let end = if index + 1 < tokens.length() {
              tokens[index + 1].offset
            } else {
              chars.length()
            }
            if start > cursor {
              pieces.push(slice_chars(chars, cursor, start))
            }
            pieces.push("(" + args[position] + ")")
            cursor = end
          }
          None => ()
        }
      _ => ()
    }
  }
  if cursor < chars.length() {
    pieces.push(slice_chars(chars, cursor, chars.length()))
  }
  pieces.join("")
}

///|
/// Whether the macro named at `index` may be expanded here.
///
/// A macro is expanded only where its name can be an expression: the name must not be the
/// OBJECT a statement defines or writes into. `CREATE TABLE m (a INT)`, `INSERT INTO m (a)`,
/// `WITH m (a) AS ...` and `FROM t AS m (a)` all write a name followed by a parenthesised list,
/// and rewriting those would corrupt a definition rather than expand a call. DuckDB decides the
/// same question by binding first; this engine expands textually, so the rule is written down
/// here and kept deliberately narrow: everything else is expanded.
fn macro_expandable_here(tokens : Array[Token], index : Int32) -> Bool {
  if index == 0 {
    return true
  }
  match tokens[index - 1].kind {
    Ident(previous) =>
      match previous.to_lower() {
        "table" | "view" | "sequence" | "macro" | "into" | "with" | "as" =>
          false
        _ => true
      }
    _ => true
  }
}

///|
/// The top-level argument spans of the call whose `(` is at `open` and whose `)` is at `close`.
fn macro_argument_spans(
  tokens : Array[Token],
  open : Int32,
  close : Int32,
) -> Array[(Int32, Int32)] {
  let spans : Array[(Int32, Int32)] = []
  if close == open + 1 {
    return spans
  }
  let mut depth = 0
  let mut arg_start = open + 1
  for k = open + 1; k <= close; k = k + 1 {
    if k == close {
      spans.push((tokens[arg_start].offset, tokens[close].offset))
    } else {
      match tokens[k].kind {
        LParen | LBracket | LBrace => depth = depth + 1
        RParen | RBracket | RBrace => depth = depth - 1
        Comma =>
          if depth == 0 {
            spans.push((tokens[arg_start].offset, tokens[k].offset))
            arg_start = k + 1
          }
        _ => ()
      }
    }
  }
  spans
}

///|
/// The first macro call in `text`, as the span to replace and what to put there.
///
/// A call whose ARGUMENT COUNT does not match the macro is not left for the scalar registry:
/// DuckDB has the macro, so the statement is the Binder error "Macro m() does not support the
/// supplied arguments" (measured on 2.0.1), not a missing function. Letting the call fall
/// through would make the binder report the name as unknown, which is false.
fn macro_call_span(
  db : Database,
  text : String,
) -> (Int32, Int32, String)? raise EngineError {
  let tokens = match tokenize_with_parameters(text) {
    Ok(tokens) => tokens
    Err(_) => return None
  }
  let chars = macro_chars(text)
  for index = 0; index < tokens.length(); index = index + 1 {
    let matched : Macro? = match tokens[index].kind {
      Ident(word) =>
        if macro_expandable_here(tokens, index) &&
          index + 1 < tokens.length() &&
          tokens[index + 1].kind is LParen {
          find_macro(db, word)
        } else {
          None
        }
      _ => None
    }
    match matched {
      Some(entry) =>
        match macro_matching_close(tokens, index + 1) {
          Some(close) => {
            let spans = macro_argument_spans(tokens, index + 1, close)
            if spans.length() == entry.params.length() {
              let args : Array[String] = []
              for span in spans {
                let (start, end) = span
                args.push(slice_chars(chars, start, end).trim().to_owned())
              }
              let replacement = "(" +
                substitute_macro_params(entry.body, entry, args) +
                ")"
              let call_start = tokens[index].offset
              let call_end = if close + 1 < tokens.length() {
                tokens[close + 1].offset
              } else {
                chars.length()
              }
              return Some((call_start, call_end, replacement))
            }
            raise EngineError::Binder(
              message="Macro " +
                entry.name +
                "() does not support the supplied arguments. You might need to add explicit type casts.",
            )
          }
          None => ()
        }
      None => ()
    }
  }
  None
}

///|
/// Expand every macro call in one statement's text.
///
/// The rewrite runs before the statement is parsed, which is what lets a macro stand in an
/// expression (scalar form) or in FROM (table form) without the grammar knowing about macros.
/// It is repeated until no call remains, so a macro whose body calls another macro expands
/// too, and a statement that defines a macro is left untouched: its body names the parameters,
/// which are not calls.
fn expand_macro_calls(db : Database, sql : String) -> String raise EngineError {
  if db.macros.length() == 0 {
    return sql
  }
  if statement_defines_macro(sql) {
    return sql
  }
  let mut text = sql
  let mut rounds = 0
  while rounds < macro_expansion_bound {
    rounds = rounds + 1
    match macro_call_span(db, text) {
      None => return text
      Some(span) => {
        let (start, end, replacement) = span
        let chars = macro_chars(text)
        text = slice_chars(chars, 0, start) +
          replacement +
          slice_chars(chars, end, chars.length())
      }
    }
  }
  raise EngineError::NotSupported(
    feature="macro expansion deeper than " +
      macro_expansion_bound.to_string() +
      " calls",
    detail="a macro whose body calls itself has no base case; this engine refuses the statement rather than looping or answering a truncated expansion",
  )
}

///|
/// The word at token `index` in lower case, or the empty string past the end.
fn macro_word_at(tokens : Array[Token], index : Int32) -> String {
  if index < 0 || index >= tokens.length() {
    return ""
  }
  match tokens[index].kind {
    Ident(word) => word.to_lower()
    _ => ""
  }
}

///|
/// Whether this statement is a `CREATE ... MACRO`, whose body must not be expanded.
fn statement_defines_macro(sql : String) -> Bool {
  let tokens = match tokenize_with_parameters(sql) {
    Ok(tokens) => tokens
    Err(_) => return false
  }
  if macro_word_at(tokens, 0) != "create" {
    return false
  }
  let mut index = 1
  if macro_word_at(tokens, index) == "or" &&
    macro_word_at(tokens, index + 1) == "replace" {
    index = index + 2
  }
  let modifier = macro_word_at(tokens, index)
  if modifier == "temp" || modifier == "temporary" {
    index = index + 1
  }
  macro_word_at(tokens, index) == "macro"
}
