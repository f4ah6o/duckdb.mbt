///|
/// The prepared-statement layer: `PREPARE name AS <select>`, `EXECUTE name(args)` and
/// `DEALLOCATE [PREPARE] name`.
///
/// Why the body is kept as TEXT rather than as a bound plan: DuckDB BINDS the body at PREPARE
/// time (measured on 2.0.1: `PREPARE p AS SELECT nosuchcol` is a Binder Error, and
/// `PREPARE p AS SELECT * FROM nosuchtable` a Catalog Error) but DEFERS an unresolved
/// parameter's type to EXECUTE (`PREPARE p AS SELECT typeof(?)` answers INTEGER for
/// `EXECUTE p(1)` and VARCHAR for `EXECUTE p('a')`). The engine binds an AST into a plan, never
/// the other way round, so a plan cannot be stored and re-bound; storing the body text and
/// re-parsing it with the EXECUTE arguments substituted into the parameter positions reproduces
/// the deferred-binding rule exactly, because the substituted statement is bound by the same
/// binder that decided those types in the oracle.
///
/// Measured semantics this layer reproduces (all on the pinned 2.0.1 oracle):
///   * parameter NUMBERS: `?` takes the next number after the highest seen so far
///     (`SELECT $1, ?` numbers the `?` 2), `?N` and `$N` write the number out, and `$0`/`?0`
///     are Parser Errors ("Parameter numbers must be greater than 0"). A number is bound to its
///     POSITION in the EXECUTE list, so `SELECT $2, $1` swaps the first two arguments.
///   * `EXECUTE name` with no parentheses executes a statement with no parameters.
///   * a missing value is `Invalid Input Error: Values were not provided for the following
///     parameters: N`; a value supplied for a number the body never uses is `Invalid Input
///     Error: Parameter argument/count mismatch, identifiers of the excess parameters: N`.
///   * an unknown name is `Binder Error: Prepared statement "x" does not exist`.
///   * names are matched case-insensitively, and a second PREPARE with the same name REPLACES
///     the first.
///   * `DEALLOCATE` of a name that does not exist is a no-op; `DEALLOCATE ALL` is a Parser
///     Error; `DEALLOCATE PREPARE x` is the long spelling of `DEALLOCATE x`.
///   * a parameter may sit where a plain column could not: `LIMIT ?` and `OFFSET ?` read their
///     value at EXECUTE, and a NULL there means "no limit" / zero rows skipped.
///   * a parameter may NOT sit in `ORDER BY` or `GROUP BY`: those are the clauses the oracle
///     rejects at PREPARE with "Parameter Not Allowed Error", so they are a Binder rejection
///     here too -- reported at PREPARE, because at EXECUTE the value would already be
///     substituted and the statement would answer a question DuckDB never asked.
///
/// Refused BY NAME rather than approximated:
///   * `$name` named parameters (they are supplied by NAME at EXECUTE, and binding a name to a
///     position would answer a different question than DuckDB does),
///   * a body that is not a SELECT (DuckDB prepares INSERT/UPDATE/DELETE too, which this
///     text-splice model cannot store),
///   * a parameterized body whose NULL-substituted form this engine's grammar cannot read
///     (refused rather than reported as a syntax error the oracle does not have),
///   * an EXECUTE argument that is not a constant the binder can fold to a literal (DuckDB
///     evaluates an arbitrary constant expression ONCE; a spliced volatile expression would be
///     evaluated once per row),
///   * an EXECUTE argument whose own type the statement does not accept where the parameter
///     sits (DuckDB casts it to the parameter type inferred at PREPARE; for a function argument
///     that is the function's DECLARED parameter type, e.g. `list_resize`'s size is UINT64).
///     The declarations this engine models are applied by the binder and listed in
///     `function_parameters.mbt`; a function whose declaration is not modelled is still refused
///     by name rather than cast to a guessed type.
///
/// A refused PREPARE also records the NAME as refused, so a later EXECUTE answers the same
/// refusal instead of running an earlier definition of that name (which DuckDB would have
/// replaced). A rejected PREPARE -- a syntax or binder error -- leaves the earlier definition
/// alone, as DuckDB does.
///
/// Known limit, stated rather than papered over: the body is not BOUND at PREPARE, so a body
/// DuckDB rejects at bind time (an unknown column, a table parameter such as `summary($1)`) is
/// accepted here and fails at EXECUTE. Only parser-level errors -- including the expression-depth
/// limit, which the oracle also reports while parsing -- are reported at PREPARE. A body is also
/// re-bound at every EXECUTE, so a catalog change between PREPARE and EXECUTE is visible here
/// where a parameter-free statement would keep the plan DuckDB made at PREPARE.

///|
/// The three statement forms this layer implements.
priv enum PreparedCommand {
  Prepare
  Execute
  Deallocate
}

///|
/// One parameter occurrence inside a prepared body: the character span it occupies and the
/// NUMBER it binds to.
pub(all) struct ParameterSpan {
  start : Int32
  end : Int32
  number : Int32
}

///|
/// One `PREPARE` this database holds.
pub(all) enum PreparedStatement {
  /// A body that parsed. `params` is in source order; `arity` is the highest number used.
  Stored(
    name~ : String,
    body~ : String,
    params~ : Array[ParameterSpan],
    arity~ : Int32,
    used~ : Array[Int32],
  )
  /// A body this engine refused. The name is recorded so a later EXECUTE answers the same
  /// refusal instead of falling back to an EARLIER definition of the same name: DuckDB would
  /// have replaced that definition, so running the old one would answer for a statement the
  /// file no longer means.
  Refused(name~ : String, feature~ : String, detail~ : String)
}

///|
/// The first word of `sql`, with whitespace and comments skipped, in lower case.
///
/// A cheaper and more forgiving test than tokenizing: a `PREPARE` body may contain a spelling
/// the lexer refuses (a `$name` parameter, for instance), and the statement must still be
/// RECOGNISED as a PREPARE so the refusal can name what it is. Tokenizing here would turn that
/// refusal into whatever the ordinary path reports for a statement it cannot lex.
fn leading_statement_word(sql : String) -> String? {
  let chars = prepared_chars(sql)
  let n = chars.length()
  let mut i = 0
  let mut skipping = true
  while skipping && i < n {
    let c = chars[i]
    if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
      i = i + 1
    } else if c == '-' && i + 1 < n && chars[i + 1] == '-' {
      while i < n && chars[i] != '\n' {
        i = i + 1
      }
    } else if c == '/' && i + 1 < n && chars[i + 1] == '*' {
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
    } else {
      skipping = false
    }
  }
  if i >= n {
    return None
  }
  let first = chars[i]
  if !(first.is_ascii_alphabetic() || first == '_') {
    return None
  }
  let start = i
  while i < n &&
        (
          chars[i].is_ascii_alphabetic() ||
          chars[i].is_ascii_digit() ||
          chars[i] == '_'
        ) {
    i = i + 1
  }
  Some(slice_chars(chars, start, i).to_lower())
}

///|
/// The statement form `sql` starts with, or None for an ordinary statement.
///
/// A leading `PREPARE`, `EXECUTE` or `DEALLOCATE` cannot begin any other statement this engine
/// accepts, so the word alone decides the form; the command's own parser then reports whatever
/// is wrong with it.
fn prepared_command(sql : String) -> PreparedCommand? {
  match leading_statement_word(sql) {
    Some(word) =>
      match word {
        "prepare" => Some(PreparedCommand::Prepare)
        "execute" => Some(PreparedCommand::Execute)
        "deallocate" => Some(PreparedCommand::Deallocate)
        _ => None
      }
    None => None
  }
}

///|
/// Execute one `PREPARE` / `EXECUTE` / `DEALLOCATE` statement.
fn execute_prepared_command(
  db : Database,
  sql : String,
  command : PreparedCommand,
) -> QueryOutput raise EngineError {
  let tokens = match tokenize_with_parameters(sql) {
    Ok(tokens) => tokens
    Err(error) => raise error
  }
  match command {
    Prepare => execute_prepare(db, sql, tokens)
    Execute => execute_execute(db, sql, tokens)
    Deallocate => execute_deallocate(db, sql, tokens)
  }
}

///|
/// The characters of `text`, which is what a span offset indexes.
fn prepared_chars(text : String) -> Array[Char] {
  let chars : Array[Char] = []
  for c in text {
    chars.push(c)
  }
  chars
}

///|
/// The width in characters of the parameter written at `offset`: `?` or `$3` is one character of
/// sigil plus the digits that follow it.
fn parameter_width(chars : Array[Char], offset : Int32) -> Int32 {
  let mut end = offset + 1
  while end < chars.length() && chars[end].is_ascii_digit() {
    end = end + 1
  }
  end - offset
}

///|
/// Copy `chars[start ..< end]` with every parameter span replaced by `replacement(number)`.
///
/// A splice, not an AST rewrite: a parameter is a POSITION IN THE TEXT, and what replaces it must
/// be an expression, so the caller supplies one (an EXECUTE argument, or `NULL` for the
/// validation pass).
fn with_parameters_replaced(
  chars : Array[Char],
  start : Int32,
  end : Int32,
  params : Array[ParameterSpan],
  replacement : (Int32) -> String,
) -> String {
  let sb = StringBuilder()
  let mut i = start
  let mut next = 0
  while i < end {
    if next < params.length() && i == start + params[next].start {
      sb.write_string(replacement(params[next].number))
      i = start + params[next].end
      next = next + 1
    } else {
      sb.write_char(chars[i])
      i = i + 1
    }
  }
  sb.to_string()
}

///|
/// Parse `chars[start ..< end]` with every parameter replaced by `NULL`.
fn parse_with_null_parameters(
  db : Database,
  chars : Array[Char],
  start : Int32,
  end : Int32,
  params : Array[ParameterSpan],
) -> Result[Statement, EngineError] {
  let text = with_parameters_replaced(chars, start, end, params, fn(_) {
    "NULL"
  })
  parse_sql_with(
    text,
    db.regex_match_operator_full,
    default_order_descending=db.default_order_descending,
    max_expression_depth=db.max_expression_depth,
    enum_types=db.enums,
    alias_types=db.alias_types,
  )
}

///|
/// Whether the body BINDS with its parameters replaced by NULL.
///
/// Used to tell two EXECUTE failures apart: one the body itself causes (the NULL form fails too)
/// and one the ARGUMENT's type causes (the body binds, the argument does not). Only a plan is
/// built -- nothing executes -- though the planner does fold a scalar subquery in the body, which
/// is why this runs only on the failure path.
fn body_binds_with_null_parameters(
  db : Database,
  chars : Array[Char],
  start : Int32,
  end : Int32,
  params : Array[ParameterSpan],
) -> Bool {
  plan_null_parameter_body(db, chars, start, end, params) catch {
    _ => false
  }
}

///|
fn plan_null_parameter_body(
  db : Database,
  chars : Array[Char],
  start : Int32,
  end : Int32,
  params : Array[ParameterSpan],
) -> Bool raise EngineError {
  match parse_with_null_parameters(db, chars, start, end, params) {
    Ok(Select(stmt)) => {
      ignore(plan_select(db, stmt))
      true
    }
    _ => false
  }
}

///|
/// The clause name (`ORDER BY` or `GROUP BY`) whose body contains a parameter, if any.
///
/// Measured on 2.0.1: a parameter is NOT allowed where the binder needs a constant before
/// execution -- `PREPARE p AS SELECT 1 ORDER BY ?` is `Parameter Not Allowed Error: Parameter not
/// supported in ORDER BY clause`, and `GROUP BY ?` is the same for GROUP BY. `LIMIT ?` and
/// `OFFSET ?` ARE allowed (the value is read at EXECUTE), which is why this checks only the two
/// clauses the oracle refuses.
///
/// The scan is token-level and bounded: it starts at the `ORDER`/`GROUP` keyword and stops at
/// the next clause keyword at the clause's own parenthesis depth, so a parameter in the SELECT
/// list before it, or in the LIMIT after it, is not mistaken for one inside the clause.
fn parameter_in_ordering_clause(
  tokens : Array[Token],
  first : Int32,
  last : Int32,
) -> String? {
  let mut i = first
  while i <= last {
    let mut clause : String? = None
    match tokens[i].kind {
      Ident(word) =>
        if (word.to_lower() == "order" || word.to_lower() == "group") &&
          i + 1 <= last {
          match tokens[i + 1].kind {
            Ident(next) =>
              if next.to_lower() == "by" {
                clause = Some(word.to_upper() + " BY")
              }
            _ => ()
          }
        }
      _ => ()
    }
    match clause {
      Some(name) => {
        let mut depth = 0
        let mut j = i + 2
        let mut found = false
        let mut stop = false
        while j <= last && !stop {
          match tokens[j].kind {
            Parameter(_) => found = true
            LParen | LBracket | LBrace => depth = depth + 1
            RParen | RBracket | RBrace =>
              if depth == 0 {
                stop = true
              } else {
                depth = depth - 1
              }
            Semicolon | Eof => stop = true
            Ident(word) => {
              let lower = word.to_lower()
              let next_clause = lower == "limit" ||
                lower == "offset" ||
                lower == "fetch" ||
                lower == "union" ||
                lower == "except" ||
                lower == "intersect" ||
                lower == "qualify" ||
                lower == "window" ||
                lower == "having" ||
                lower == "where" ||
                lower == "group" ||
                lower == "order"
              if depth == 0 && next_clause {
                stop = true
              }
            }
            _ => ()
          }
          j = j + 1
        }
        if found {
          return Some(name)
        }
      }
      None => ()
    }
    i = i + 1
  }
  None
}

///|
/// Index of the statement stored under `name` (case-insensitive), if any.
fn find_prepared(db : Database, name : String) -> Int32? {
  let key = name.to_lower()
  for i = 0; i < db.prepared.length(); i = i + 1 {
    let stored_name = match db.prepared[i] {
      Stored(name~, ..) => name
      Refused(name~, ..) => name
    }
    if stored_name.to_lower() == key {
      return Some(i)
    }
  }
  None
}

///|
/// Store `entry`, replacing any statement already stored under the same name.
fn record_prepared(
  db : Database,
  name : String,
  entry : PreparedStatement,
) -> Unit {
  match find_prepared(db, name) {
    Some(index) => db.prepared[index] = entry
    None => db.prepared.push(entry)
  }
}

///|
/// Record that the `PREPARE` for `name` was refused, so a later EXECUTE refuses the same way.
fn refuse_prepare(
  db : Database,
  name : String,
  feature : String,
  detail : String,
) -> Unit {
  record_prepared(db, name, Refused(name~, feature~, detail~))
}

///|
/// `PREPARE name AS <statement>`.
///
/// The name is read here, then `execute_prepare_body` does the work inside a `catch` that turns a
/// REFUSAL into a stored one for that name. A rejection (a syntax or binder error) leaves any
/// earlier definition of the name alone, because a failed PREPARE does not touch it in DuckDB
/// either.
fn execute_prepare(
  db : Database,
  sql : String,
  tokens : Array[Token],
) -> QueryOutput raise EngineError {
  let name = match tokens[1].kind {
    Ident(word) => word
    _ =>
      raise EngineError::parse_at(
        "expected a prepared statement name",
        tokens[1].offset,
      )
  }
  // Every refusal below marks the NAME, so a later EXECUTE answers the same refusal instead of
  // running an EARLIER definition of the same name: DuckDB would have replaced that definition,
  // so the old body is not the statement the file means. A REJECTION (a syntax or binder error)
  // leaves the old definition alone, because a failed PREPARE does not touch it in DuckDB either.
  execute_prepare_body(db, sql, tokens, name) catch {
    error =>
      match error {
        NotSupported(feature~, detail~) => {
          refuse_prepare(db, name, feature, detail)
          raise error
        }
        _ => raise error
      }
  }
}

///|
/// The body of `execute_prepare`, once the statement's name has been read.
fn execute_prepare_body(
  db : Database,
  sql : String,
  tokens : Array[Token],
  name : String,
) -> QueryOutput raise EngineError {
  let chars = prepared_chars(sql)
  let as_written = tokens.length() >= 4 &&
    (match tokens[2].kind {
      Ident(word) => word.to_lower() == "as"
      _ => false
    })
  if !as_written {
    raise EngineError::parse_at("expected AS", tokens[2].offset)
  }
  let body_first = 3
  if tokens[body_first].kind == Eof {
    raise EngineError::parse_at(
      "expected a statement",
      tokens[body_first].offset,
    )
  }
  let body_start = tokens[body_first].offset
  // The body runs to the end of the command; a trailing semicolon is the terminator, not part of
  // the body.
  let mut last = body_first
  let mut index = body_first
  let mut scanning = true
  while scanning && index < tokens.length() {
    match tokens[index].kind {
      Eof => scanning = false
      _ => {
        last = index
        index = index + 1
      }
    }
  }
  let body_end = match tokens[last].kind {
    Semicolon => tokens[last].offset
    _ => chars.length()
  }
  let params : Array[ParameterSpan] = []
  let used : Array[Int32] = []
  let mut arity = 0
  for i = body_first; i <= last; i = i + 1 {
    match tokens[i].kind {
      Parameter(number) => {
        let offset = tokens[i].offset
        if offset < body_end {
          let width = parameter_width(chars, offset)
          params.push({
            start: offset - body_start,
            end: offset - body_start + width,
            number,
          })
          if number > arity {
            arity = number
          }
          if !used.contains(number) {
            used.push(number)
          }
        }
      }
      _ => ()
    }
  }
  // A parameter where the binder needs a constant is a PREPARE-time rejection in the oracle, and
  // it is caught here rather than at EXECUTE because at EXECUTE the value would already have been
  // substituted and the statement would answer a question DuckDB never asked.
  if params.length() > 0 {
    match parameter_in_ordering_clause(tokens, body_first, last) {
      Some(clause) =>
        raise EngineError::Binder(
          message="Parameter not supported in " + clause + " clause",
        )
      None => ()
    }
  }
  let statement = match
    parse_with_null_parameters(db, chars, body_start, body_end, params) {
    Ok(statement) => statement
    Err(error) =>
      if params.length() == 0 {
        // A body with no parameters is validated exactly as written, which is how the
        // expression-depth error the oracle reports while parsing is reported here too.
        raise error
      } else {
        match error {
          NotSupported(..) => raise error
          _ =>
            raise EngineError::NotSupported(
              feature="prepared statement body outside this engine's grammar",
              detail="the body parses in the oracle but this engine's grammar rejects its parameterized form, so the PREPARE is refused rather than stored as a statement it cannot run",
            )
        }
      }
  }
  match statement {
    Select(_) => ()
    _ =>
      raise EngineError::NotSupported(
        feature="prepared statement over a non-SELECT statement",
        detail="DuckDB prepares INSERT/UPDATE/DELETE as well; this engine stores a body as text and re-parses it at EXECUTE, which it implements only for a SELECT",
      )
  }
  let body = slice_chars(chars, body_start, body_end)
  record_prepared(db, name, Stored(name~, body~, params~, arity~, used~))
  QueryOutput::empty()
}

///|
/// `EXECUTE name[(args)]`.
fn execute_execute(
  db : Database,
  sql : String,
  tokens : Array[Token],
) -> QueryOutput raise EngineError {
  let chars = prepared_chars(sql)
  let name = match tokens[1].kind {
    Ident(word) => word
    _ =>
      raise EngineError::parse_at(
        "expected a prepared statement name",
        tokens[1].offset,
      )
  }
  let arg_texts : Array[String] = []
  let arg_offsets : Array[Int32] = []
  let mut pos = 2
  if tokens[pos].kind == LParen {
    pos = pos + 1
    if tokens[pos].kind == RParen {
      pos = pos + 1
    } else {
      let mut arg_first = pos
      let mut depth = 0
      let mut closed = false
      while !closed && pos < tokens.length() {
        match tokens[pos].kind {
          LParen | LBracket | LBrace => {
            depth = depth + 1
            pos = pos + 1
          }
          RParen | RBracket | RBrace =>
            if depth == 0 {
              if tokens[pos].kind == RParen {
                arg_texts.push(
                  slice_chars(
                    chars,
                    tokens[arg_first].offset,
                    tokens[pos].offset,
                  )
                  .trim()
                  .to_owned(),
                )
                arg_offsets.push(tokens[arg_first].offset)
                pos = pos + 1
                closed = true
              } else {
                raise EngineError::parse_at("expected )", tokens[pos].offset)
              }
            } else {
              depth = depth - 1
              pos = pos + 1
            }
          Comma =>
            if depth == 0 {
              arg_texts.push(
                slice_chars(chars, tokens[arg_first].offset, tokens[pos].offset)
                .trim()
                .to_owned(),
              )
              arg_offsets.push(tokens[arg_first].offset)
              pos = pos + 1
              arg_first = pos
            } else {
              pos = pos + 1
            }
          Eof => raise EngineError::parse_at("expected )", tokens[pos].offset)
          _ => pos = pos + 1
        }
      }
      if !closed {
        raise EngineError::parse_at(
          "expected )",
          tokens[tokens.length() - 1].offset,
        )
      }
    }
  }
  // A trailing semicolon is the statement terminator; anything else is trailing input.
  let mut after = pos
  if tokens[after].kind == Semicolon {
    after = after + 1
  }
  if tokens[after].kind != Eof {
    raise EngineError::parse_at(
      "unexpected trailing input",
      tokens[after].offset,
    )
  }
  // The NAME is resolved first: a name that does not exist is the primary error, and DuckDB
  // reports it before anything about the arguments.
  let index = match find_prepared(db, name) {
    Some(index) => index
    None =>
      raise EngineError::Binder(
        message="Prepared statement \"" + name + "\" does not exist",
      )
  }
  // Each argument is bound against an EMPTY schema, which is what makes it a constant: a column
  // reference cannot resolve and a subquery is refused by the binder. DuckDB evaluates an EXECUTE
  // argument once and requires a scalar value, which is the same rule stated the same way.
  for i = 0; i < arg_texts.length(); i = i + 1 {
    ignore(validate_execute_argument(db, arg_texts[i], arg_offsets[i]))
  }
  match db.prepared[index] {
    Refused(feature~, detail~, ..) =>
      raise EngineError::NotSupported(feature~, detail~)
    Stored(body~, params~, arity~, used~, ..) =>
      execute_stored(db, body, params, arity, used, arg_texts)
  }
}

///|
/// Validate one EXECUTE argument and answer its text, which is what gets spliced into the body.
///
/// The argument must bind against an EMPTY schema (so it names no column of the body's FROM
/// clause) and fold to a literal constant (so splicing it into the body cannot evaluate it once
/// per row where DuckDB evaluates it once). Its own type is kept, not cast: DuckDB casts it to
/// the parameter type inferred at PREPARE, which this engine has no per-parameter type for, and
/// the case where that changes the answer is refused at EXECUTE time (see
/// `explain_execute_failure`).
fn validate_execute_argument(
  db : Database,
  text : String,
  offset : Int32,
) -> String raise EngineError {
  if text.length() == 0 {
    raise EngineError::parse_at("expected an expression", offset)
  }
  let wrapped = "SELECT (" + text + ")"
  let statement = match
    parse_sql_with(
      wrapped,
      db.regex_match_operator_full,
      default_order_descending=db.default_order_descending,
      max_expression_depth=db.max_expression_depth,
      enum_types=db.enums,
      alias_types=db.alias_types,
    ) {
    Ok(statement) => statement
    Err(error) => raise error
  }
  let expr = match statement {
    Select(stmt) =>
      match stmt.items {
        [Item(expr~, ..)] => expr
        _ =>
          raise EngineError::parse_at(
            "Only scalar parameters, named parameters or NULL supported for EXECUTE",
            offset,
          )
      }
    _ =>
      raise EngineError::parse_at(
        "Only scalar parameters, named parameters or NULL supported for EXECUTE",
        offset,
      )
  }
  let bound = bind_expr(
    { names: [], types: [], origins: None, collations: None, },
    expr,
  )
  match bound_constant_value(bound) {
    Some(_) => text
    None =>
      raise EngineError::NotSupported(
        feature="EXECUTE argument that is not a literal constant",
        detail="DuckDB evaluates an EXECUTE argument once and substitutes the value; this engine substitutes the argument EXPRESSION into the body, so an expression it cannot fold to a literal (a function call, an aggregate) would be evaluated once per row and could answer a different value",
      )
  }
}

///|
/// Execute a stored body with the supplied argument texts.
fn execute_stored(
  db : Database,
  body : String,
  params : Array[ParameterSpan],
  arity : Int32,
  used : Array[Int32],
  args : Array[String],
) -> QueryOutput raise EngineError {
  let supplied = args.length()
  let missing : Array[String] = []
  for number = 1; number <= arity; number = number + 1 {
    if used.contains(number) && number > supplied {
      missing.push(number.to_string())
    }
  }
  if missing.length() > 0 {
    raise EngineError::InvalidInput(
      message="Values were not provided for the following parameters: " +
        missing.join(", "),
    )
  }
  let excess : Array[String] = []
  for number = 1; number <= supplied; number = number + 1 {
    if !used.contains(number) {
      excess.push(number.to_string())
    }
  }
  if excess.length() > 0 {
    raise EngineError::InvalidInput(
      message="Parameter argument/count mismatch, identifiers of the excess parameters: " +
        excess.join(", "),
    )
  }
  let chars = prepared_chars(body)
  let assembled = with_parameters_replaced(chars, 0, chars.length(), params, fn(
    number,
  ) {
    "(" + args[number - 1] + ")"
  })
  // A macro call in a prepared body is expanded here, after the EXECUTE arguments are in place:
  // `PREPARE p AS SELECT m(?)` has no argument to substitute at PREPARE time, and DuckDB binds the
  // macro when the statement runs.
  let assembled = expand_macro_calls(db, assembled)
  let statement = match
    parse_sql_with(
      assembled,
      db.regex_match_operator_full,
      default_order_descending=db.default_order_descending,
      max_expression_depth=db.max_expression_depth,
      enum_types=db.enums,
      alias_types=db.alias_types,
    ) {
    Ok(statement) => statement
    Err(error) => raise error
  }
  match statement {
    Select(_) => ()
    _ =>
      raise EngineError::NotSupported(
        feature="prepared statement over a non-SELECT statement",
        detail="this engine stores a prepared body as text and re-parses it at EXECUTE, which it implements only for a SELECT",
      )
  }
  execute_statement(db, statement) catch {
    error => raise explain_execute_failure(db, chars, params, error)
  }
}

///|
/// Explain an EXECUTE failure, refusing BY NAME the case whose answer comes from a parameter type
/// this engine does not model.
///
/// DuckDB casts every EXECUTE argument to the type it inferred for the parameter at PREPARE time.
/// In a function-argument position that type is the function's DECLARED parameter type (measured:
/// `list_resize`'s size is UINT64, so `EXECUTE q([1,2,3], 1.4)` casts the DECIMAL 1.4 to 1 and
/// pads to one element). The declarations this engine models are in `function_parameters.mbt` and
/// are applied by the binder, so those bodies run; a function whose declaration is not modelled
/// still reaches this refusal. What separates it from a body that is genuinely invalid is the
/// body's own bindability: if the body binds with its parameters as NULLs then the statement is
/// fine and the ARGUMENT's type is what failed, so the cast is refused rather than guessed; if the
/// NULL form does not bind either, the body is the problem and its own error is returned.
fn explain_execute_failure(
  db : Database,
  chars : Array[Char],
  params : Array[ParameterSpan],
  error : EngineError,
) -> EngineError {
  match error {
    Binder(..) =>
      if body_binds_with_null_parameters(db, chars, 0, chars.length(), params) {
        EngineError::NotSupported(
          feature="prepared statement parameter type inference for a function argument",
          detail="DuckDB casts an EXECUTE argument to the parameter type inferred at PREPARE; in a function-argument position that is the function's declared parameter type. This engine models only the declarations listed in function_parameters.mbt (list_resize/array_resize's UINT64 size), so for any other function it refuses instead of guessing one",
        )
      } else {
        error
      }
    _ => error
  }
}

///|
/// `DEALLOCATE [PREPARE] name`.
///
/// Measured on 2.0.1: a name that does not exist is a NO-OP (not an error), `DEALLOCATE PREPARE x`
/// is the long spelling, and `DEALLOCATE ALL` is a Parser Error ("syntax error at or near
/// \"ALL\""). Reproduced exactly, because a no-op and an error are the two answers that differ
/// silently.
fn execute_deallocate(
  db : Database,
  sql : String,
  tokens : Array[Token],
) -> QueryOutput raise EngineError {
  let _ = sql
  let mut pos = 1
  match tokens[pos].kind {
    Ident(word) => if word.to_lower() == "prepare" { pos = pos + 1 }
    _ => ()
  }
  let name = match tokens[pos].kind {
    Ident(word) => word
    _ =>
      raise EngineError::parse_at(
        "expected a prepared statement name",
        tokens[pos].offset,
      )
  }
  if name.to_lower() == "all" {
    raise EngineError::parse_at(
      "syntax error at or near \"ALL\"",
      tokens[pos].offset,
    )
  }
  pos = pos + 1
  let mut after = pos
  if tokens[after].kind == Semicolon {
    after = after + 1
  }
  if tokens[after].kind != Eof {
    raise EngineError::parse_at(
      "unexpected trailing input",
      tokens[after].offset,
    )
  }
  match find_prepared(db, name) {
    Some(index) => {
      let kept : Array[PreparedStatement] = []
      for i = 0; i < db.prepared.length(); i = i + 1 {
        if i != index {
          kept.push(db.prepared[i])
        }
      }
      db.prepared.clear()
      for entry in kept {
        db.prepared.push(entry)
      }
    }
    None => ()
  }
  QueryOutput::empty()
}
