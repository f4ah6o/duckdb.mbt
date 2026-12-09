///|
/// A recursive-descent parser over the token stream.
///
/// The first error is sticky: helpers record it and return a placeholder, and every
/// loop checks `failed()` so parsing always makes progress and never loops forever on
/// malformed input. The public entry point turns the recorded error into a `Result`.
///
/// This shape was chosen over effect-based propagation so that parser state stays
/// explicit and every failure carries a source offset.
pub(all) struct Parser {
  tokens : Array[Token]
  pos : Ref[Int32]
  err : Ref[EngineError?]
  /// The session's `regex_match_operator_semantics = 'full'` setting. It is read while parsing
  /// because `~` and `* ~` desugar to a regexp_matches / regexp_full_match call at that point;
  /// a statement is parsed at execution, so the value is never stale.
  regex_full : Bool
  /// The CTEs in scope, innermost last. Each entry is (name, body, column names).
  ///
  /// A CTE is resolved while parsing the FROM clause by substituting the body, which is why the
  /// scope lives in the parser rather than in the binder. Substitution is sound for the queries
  /// this engine accepts: a CTE body here is a pure query over the sources it names, so
  /// evaluating it once per reference returns the same rows as evaluating it once, and MATERIALIZED
  /// only names that evaluation strategy. A CTE that could observe its own evaluation count (a
  /// sequence, a volatile function) is not accepted anywhere in the language this engine
  /// implements, so there is nothing for the substitution to change.
  /// The visible CTE list, innermost last. Each entry also carries the CTE body's SOURCE TEXT
  /// when that body can be re-parsed on its own; `None` marks a `WITH RECURSIVE` body, whose
  /// self-reference is only recognised inside the recursive scope.
  ctes : Array[(String, SelectStmt, Array[String], String?)]
  /// How many FROM items were resolved as a CTE so far.
  ///
  /// A scalar subquery is recorded as its own source TEXT and re-parsed by the resolver, where
  /// the enclosing statement's WITH names are no longer in scope. A body that consumed a CTE
  /// here would therefore re-parse as a missing table, so the count is the exact test for that
  /// shape and `parse_primary` refuses it by name instead of letting a different error surface.
  mut cte_refs : Int32
  /// Whether a `*COLUMNS(...)` unpack marker may be written at this point.
  ///
  /// Only a select item's own expression is expanded (`expand_star_items` runs on the select
  /// list), so the marker is accepted only there; everywhere else the existing named refusal is
  /// kept instead of parsing a construct that cannot be expanded. DuckDB accepts the marker in
  /// WHERE and ORDER BY too, but this engine would have to walk those clauses against the source
  /// schema to answer them, so it refuses by name rather than dropping the expansion.
  unpack_star_ok : Ref[Bool]
  /// The statement's characters, kept so a scalar subquery's body can be recorded as its own
  /// source text. Token offsets index this array, which is why it is the characters and not the
  /// string: the lexer works in characters, so a slice by token offset is exact even when the
  /// statement contains multi-byte text.
  chars : Array[Char]
  /// The session's `default_order` setting: the direction an ORDER BY key takes when it writes
  /// none. An explicit ASC or DESC still wins, which is why the direction cannot be defaulted
  /// later: after parsing, a key that wrote nothing and a key that wrote ASC are the same value.
  default_order_descending : Bool
  /// The session's `max_expression_depth`: the deepest expression tree whose parse is accepted.
  ///
  /// DuckDB enforces it in the parser, BEFORE any later pass walks the tree recursively, which
  /// is why it lives here: the corpus's 2000-deep `abs(abs(...))` statements must be rejected
  /// instead of overflowing the binder's stack.
  max_expression_depth : Int32
  /// How many `parse_expr` frames are open. A scalar subquery's body is parsed inside the
  /// enclosing expression, so this counts SUBQUERY nesting too -- which the finished expression
  /// tree cannot, because a subquery is carried as its own source text.
  expr_nesting : Ref[Int32]
  /// The names whose own CTE body may reference them, innermost last.
  ///
  /// A `WITH RECURSIVE` body is the one place a CTE name is visible inside its own definition.
  /// The reference is parsed as `RecursiveStepRef` rather than substituted, because substituting
  /// the body into itself is an infinite expansion; the executor binds it to the working table.
  recursive_scope : Array[String]
  /// How many FROM items were resolved to such a reference so far.
  ///
  /// The count is how the CTE parser decides whether the body it just parsed is recursive at
  /// all: `WITH RECURSIVE x AS (SELECT 1)` is legal and simply not recursive.
  mut recursive_refs : Int32
  /// How many `OVER <name>` references have been written so far.
  ///
  /// The select body's named-window substitution is a second walk of the select list, and a body
  /// that names no window does not need it. Keeping the count is what lets that walk be SKIPPED
  /// instead of run over every tree, which also keeps its recursion away from a tree that is deep
  /// but has nothing to substitute.
  mut window_refs : Int32
  /// ENUM types visible to this parse, from the session's catalogue.
  ///
  /// A type name is resolved while the type is PARSED, before the executor runs, so the catalogue
  /// has to be visible here. The list is the session's, in creation order.
  enum_types : Array[EnumType]
  /// ALIAS types (`CREATE TYPE <name> AS <non-ENUM type>`) visible to this parse. Resolved the
  /// same way and at the same time as `enum_types`: a cast to an alias is its base type's cast,
  /// so the parser substitutes the base type and no alias type reaches the binder or executor.
  alias_types : Array[AliasType]
  /// The grouping sets the GROUP BY clause just parsed, for `parse_select` to expand.
  ///
  /// `GROUP BY CUBE/ROLLUP/GROUPING SETS` is not a new query shape: DuckDB answers it as the
  /// UNION ALL of one aggregate per grouping set, and so does this engine, so the parser rewrites
  /// it into that union before the statement leaves. The clause is parsed by a nested call for a
  /// subquery, so `parse_select` saves and restores this slot.
  mut grouping_sets : Array[Array[Int32]]?
}

///|
fn Parser::new(
  tokens : Array[Token],
  chars : Array[Char],
  regex_full~ : Bool = false,
  default_order_descending~ : Bool = false,
  max_expression_depth~ : Int32 = 1000,
  enum_types~ : Array[EnumType] = [],
  alias_types~ : Array[AliasType] = [],
) -> Parser {
  {
    tokens,
    pos: Ref(0),
    err: Ref(None),
    regex_full,
    default_order_descending,
    max_expression_depth,
    expr_nesting: Ref(0),
    ctes: [],
    cte_refs: 0,
    unpack_star_ok: Ref(false),
    chars,
    recursive_scope: [],
    recursive_refs: 0,
    window_refs: 0,
    enum_types,
    alias_types,
    grouping_sets: None,
  }
}

///|
fn Parser::failed(self : Parser) -> Bool {
  match self.err.val {
    Some(_) => true
    None => false
  }
}

///|
fn Parser::fail(self : Parser, error : EngineError) -> Unit {
  match self.err.val {
    Some(_) => ()
    None => self.err.val = Some(error)
  }
}

///|
fn Parser::peek(self : Parser) -> Token {
  self.tokens[self.pos.val]
}

///|
/// Peek `n` tokens ahead without consuming, so `DATE 'x'` can be recognised as a literal
/// without first eating an identifier that might be a column named `date`.
fn Parser::peek_at(self : Parser, n : Int32) -> Token {
  let index = self.pos.val + n
  if index < self.tokens.length() {
    self.tokens[index]
  } else {
    self.tokens[self.tokens.length() - 1]
  }
}

///|
fn Parser::bump(self : Parser) -> Token {
  let token = self.peek()
  if self.pos.val + 1 < self.tokens.length() {
    self.pos.val = self.pos.val + 1
  }
  token
}

///|
fn Parser::at_eof(self : Parser) -> Bool {
  match self.peek().kind {
    Eof => true
    _ => false
  }
}

///|
fn Parser::upper_keyword(self : Parser) -> String? {
  match self.peek().kind {
    Ident(name) => Some(name.to_lower())
    _ => None
  }
}

///|
fn Parser::at_keyword(self : Parser, word : String) -> Bool {
  match self.upper_keyword() {
    Some(w) => w == word
    None => false
  }
}

///|
/// Whether the token `n` ahead is this keyword, without consuming anything.
fn Parser::at_keyword_at(self : Parser, n : Int32, word : String) -> Bool {
  match self.peek_at(n).kind {
    Ident(name) => name.to_lower() == word
    _ => false
  }
}

///|
fn Parser::eat_keyword(self : Parser, word : String) -> Bool {
  if self.at_keyword(word) {
    ignore(self.bump())
    true
  } else {
    false
  }
}

///|
fn Parser::expect_keyword(self : Parser, word : String) -> Unit {
  if self.failed() {
    return
  }
  if !self.eat_keyword(word) {
    self.fail(
      EngineError::parse_at("expected " + word.to_upper(), self.peek().offset),
    )
  }
}

///|
fn Parser::at_kind(self : Parser, kind : TokenKind) -> Bool {
  self.peek().kind == kind
}

///|
fn Parser::eat_kind(self : Parser, kind : TokenKind) -> Bool {
  if self.at_kind(kind) {
    ignore(self.bump())
    true
  } else {
    false
  }
}

///|
fn Parser::expect_kind(self : Parser, kind : TokenKind, label : String) -> Unit {
  if self.failed() {
    return
  }
  if !self.eat_kind(kind) {
    self.fail(EngineError::parse_at("expected " + label, self.peek().offset))
  }
}

///|
/// Words that end an expression, an alias position, or a clause.
fn is_reserved_word(word : String) -> Bool {
  match word {
    "select"
    | "from"
    | "where"
    | "limit"
    | "offset"
    | "as"
    | "and"
    | "or"
    | "not"
    | "is"
    | "null"
    | "distinct"
    | "group"
    | "having"
    | "order"
    | "by"
    | "union"
    | "intersect"
    | "except"
    | "join"
    | "on"
    // USING is a join/clause keyword in DuckDB: without it, `FROM a JOIN b USING (h)` parsed
    // USING as b's table alias and reported the column list as trailing input.
    | "using"
    // VALUES is a statement keyword, but DuckDB still uses it as a plain identifier: measured
    // on 2.0.1, `SELECT 1 AS values`, `SELECT 1 values`, `SELECT values` (a Binder error about
    // the missing column, not a syntax error) and `SELECT list_mode(values)` all accept it, and
    // `{'values': 1}` names a struct field. Reserving it rejected the corpus's
    // `FROM (VALUES (...)) t(values)` when the column was then read.
    | "into"
    | "create"
    | "drop"
    | "insert"
    | "table"
    // WINDOW is a clause keyword in DuckDB: it opens the trailing `WINDOW w AS (...)` clause
    // (measured on 2.0.1, `SELECT 1 window` is a syntax error there, while `SELECT 1 AS window`
    // is accepted). Without the reservation the table-alias parser would eat `WINDOW` as an
    // alias and the clause could never be reached.
    | "window"
    // QUALIFY is a clause keyword in DuckDB, but the alias position must still take it after
    // AS (`SELECT 1 AS qualify` is valid there), exactly like WINDOW above. Reserving it is
    // what lets the SELECT-body parser SEE the clause: without the reservation the alias parser
    // ate it (`SELECT 1 QUALIFY true` parsed QUALIFY as the item's alias and then reported
    // `true` as trailing input).
    | "qualify"
    | "cast" => true
    _ => false
  }
}

///|
/// Parse one statement and require the input to be exhausted.
pub fn parse_sql(sql : String) -> Result[Statement, EngineError] {
  parse_sql_with(sql, false)
}

///|
/// Parse one statement with the session's `regex_match_operator_semantics` setting, which
/// decides whether `~` means a partial or a full match. The default entry point above parses
/// with the setting's default (`partial`).
pub fn parse_sql_with(
  sql : String,
  regex_full : Bool,
  default_order_descending~ : Bool = false,
  max_expression_depth~ : Int32 = 1000,
  enum_types~ : Array[EnumType] = [],
  alias_types~ : Array[AliasType] = [],
  /// A scalar subquery body is recorded as source TEXT and re-parsed by the resolver, which
  /// runs where the enclosing statement's `WITH` names are out of scope. The resolver passes
  /// the scope it carried on the subquery node here: each definition is parsed in order (so a
  /// body that names an earlier definition still resolves) and registered before the body
  /// itself is parsed.
  ctes~ : Array[(String, Array[String], String)] = [],
) -> Result[Statement, EngineError] {
  let tokens = match tokenize(sql) {
    Ok(t) => t
    Err(e) => return Err(e)
  }
  let chars : Array[Char] = []
  for c in sql {
    chars.push(c)
  }
  let parser = Parser::new(
    tokens,
    chars,
    regex_full~,
    default_order_descending~,
    max_expression_depth~,
    enum_types~,
    alias_types~,
  )
  // A carried definition is a separate text, so it is parsed by a NESTED `parse_sql_with` call
  // (its own token stream and offsets), with the definitions before it already in scope. Its
  // parsed body is then registered on THIS parser, where the subquery body itself is parsed.
  let preceding : Array[(String, Array[String], String)] = []
  for entry in ctes {
    let (name, columns, body_text) = entry
    let body = match
      parse_sql_with(
        body_text,
        regex_full,
        default_order_descending~,
        max_expression_depth~,
        enum_types~,
        alias_types~,
        ctes=preceding,
      ) {
      Ok(Select(query)) => query
      Ok(_) =>
        return Err(
          EngineError::Internal(
            message="a carried CTE definition parsed as something other than a SELECT",
          ),
        )
      Err(error) => return Err(error)
    }
    parser.ctes.push((name, body, columns, Some(body_text)))
    preceding.push(entry)
  }
  let statement = parse_statement(parser)
  // Tolerate one trailing semicolon, then demand end of input.
  let semicolon = parser.eat_kind(Semicolon)
  match parser.err.val {
    Some(error) => Err(error)
    None =>
      if !parser.at_eof() {
        if semicolon {
          // A second statement after the terminator. `Database::execute` splits a
          // semicolon-separated list and runs each statement (see `batch.mbt`), so the parser is
          // only ever handed ONE statement. A caller that hands this single-statement entry a
          // list is refused by name: leaving it as a parse error would let a `statement error`
          // step pass on a command DuckDB accepts.
          Err(
            EngineError::NotSupported(
              feature="multiple statements in one command",
              detail="this entry point parses exactly one statement; Database::execute splits a semicolon-separated list and runs each statement in order",
            ),
          )
        } else {
          Err(
            EngineError::parse_at(
              "unexpected trailing input",
              parser.peek().offset,
            ),
          )
        }
      } else {
        Ok(statement)
      }
  }
}

///|
/// Parse `SET <name> = <value>` / `SET <name> TO <value>`.
///
/// Only the shape is parsed here. Which settings this engine accepts is a semantic decision
/// and lives in the executor, next to the note explaining why `threads` cannot change a
/// result; the statement keeps the name so a refused setting can be refused BY NAME.
fn parse_set(p : Parser) -> Statement {
  ignore(p.bump())
  let name = match p.peek().kind {
    Ident(word) => {
      ignore(p.bump())
      word
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "expected a setting name after SET",
          p.peek().offset,
        ),
      )
      ""
    }
  }
  if !p.eat_kind(Eq) && !p.eat_keyword("to") {
    p.fail(
      EngineError::parse_at(
        "expected '=' or TO after the setting name",
        p.peek().offset,
      ),
    )
  }
  let value = parse_expr(p)
  Set(name~, value~)
}

///|
/// `PRAGMA <name>` / `PRAGMA <name> = <value>` / `PRAGMA <name> TO <value>`.
///
/// DuckDB's older spelling of a session toggle. A bare name means TRUE (`PRAGMA
/// disable_optimizer`), so the value is kept optional. The `PRAGMA name(value)` call form is not
/// in the corpus and is left as trailing input -- a parse error, which is what DuckDB reports for
/// the malformed `PRAGMA default_order())` step too.
///
/// Only the shape is parsed here; which names this engine accepts is judged in the executor next
/// to the reason, exactly like `SET`.
fn parse_pragma(p : Parser) -> Statement {
  ignore(p.bump())
  let name = match p.peek().kind {
    Ident(word) => {
      ignore(p.bump())
      word
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "expected a pragma name after PRAGMA",
          p.peek().offset,
        ),
      )
      ""
    }
  }
  if p.eat_kind(Eq) || p.eat_keyword("to") {
    Pragma(name~, value=Some(parse_expr(p)))
  } else {
    Pragma(name~, value=None)
  }
}

///|
fn parse_begin_transaction(p : Parser) -> Statement {
  let is_start = p.at_keyword("start")
  ignore(p.bump())
  if is_start {
    ignore(p.eat_keyword("transaction"))
  } else if !p.eat_keyword("transaction") {
    ignore(p.eat_keyword("work"))
  }
  if p.at_keyword("read") {
    p.fail(
      EngineError::NotSupported(
        feature="BEGIN READ ONLY/READ WRITE",
        detail="transaction access modes are not implemented; use BEGIN [TRANSACTION] or START TRANSACTION",
      ),
    )
    return BeginTransaction
  }
  BeginTransaction
}

///|
fn parse_commit_transaction(p : Parser) -> Statement {
  ignore(p.bump())
  if !p.eat_keyword("transaction") {
    ignore(p.eat_keyword("work"))
  }
  CommitTransaction
}

///|
fn parse_rollback_transaction(p : Parser) -> Statement {
  ignore(p.bump())
  if !p.eat_keyword("transaction") {
    ignore(p.eat_keyword("work"))
  }
  RollbackTransaction
}

///|
/// Parse `.schema.table` or `.table` after an initial identifier, returning the structured list of
/// qualifier segments (so `"a.b"` remains a single 1-part identifier even when containing `.`).
fn parse_qualified_table_parts(p : Parser, first : String) -> Array[String] {
  let parts : Array[String] = [first]
  while !p.failed() && p.eat_kind(Dot) {
    match p.peek().kind {
      Ident(part) => {
        ignore(p.bump())
        parts.push(part)
      }
      _ => {
        p.fail(
          EngineError::parse_at(
            "expected a table name after '.'",
            p.peek().offset,
          ),
        )
        return [first]
      }
    }
  }
  if parts.length() > 3 {
    p.fail(
      EngineError::parse_at(
        "qualified table name supports at most 3 parts (catalog.schema.table)",
        p.peek().offset,
      ),
    )
    return [first]
  }
  parts
}

///|
/// `RESET <name>`: restore one session setting's default. The name is kept so an unknown
/// setting can be refused BY NAME instead of silently ignored.
fn parse_reset(p : Parser) -> Statement {
  ignore(p.bump())
  let name = match p.peek().kind {
    Ident(word) => {
      ignore(p.bump())
      word
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "expected a setting name after RESET",
          p.peek().offset,
        ),
      )
      ""
    }
  }
  Reset(name~)
}

///|
/// Statement forms DuckDB has and this engine does not implement.
///
/// Every one of them is valid SQL that the oracle accepts, so failing here as `parse: expected a
/// statement` would be a defect the harness cannot see: a `statement error` step counts any
/// parser failure as the rejection it asked for, and an unimplemented `UPDATE` would score a pass
/// for the wrong reason. Each form is refused BY NAME instead, at its first token, so the refusal
/// names the missing feature and `docs/UNSUPPORTED.md` can rank it.
///
/// What is deliberately NOT here: `WITH` (implemented), and anything whose semantics this engine
/// does implement (`CREATE`, `DROP`, `INSERT`, `SET`, `RESET`). `SET`/`RESET` parse and are
/// judged in the executor; a `PRAGMA` is not a `SET` -- several of them (`default_order`,
/// `enable_profiling`) change what a query returns or emits, so accepting them as no-ops would
/// answer a different question.
fn unimplemented_statement_form(word : String) -> String? {
  match word {
    "copy" => Some("statement: COPY")
    "attach" | "detach" => Some("statement: ATTACH/DETACH")
    "explain" => Some("statement: EXPLAIN")
    "describe" => Some("statement: DESCRIBE")
    "show" => Some("statement: SHOW")
    "vacuum" => Some("statement: VACUUM")
    "use" => Some("statement: USE")
    _ => None
  }
}

///|
/// `SUMMARIZE <table>` / `SUMMARIZE (<query>)` as a SELECT over the statistics relation.
fn summarize_as_select(p : Parser) -> SelectStmt {
  let query = parse_summarize_query(p)
  {
    distinct: false,
    items: [Star],
    from: Some(SummarizeRef(query~, as_name=None, column_names=[])),
    where_: None,
    having: None,
    qualify: None,
    order_by: [],
    order_by_all: None,
    group_by: [],
    group_by_all: false,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
/// The body of a SUMMARIZE: a parenthesised query, or a table name, which is `SELECT * FROM
/// <table>` (measured on 2.0.1: `SUMMARIZE t` and `SUMMARIZE (SELECT * FROM t)` answer the same
/// rows).
fn parse_summarize_query(p : Parser) -> SelectStmt {
  ignore(p.bump())
  if p.at_kind(LParen) {
    ignore(p.bump())
    let query = parse_select(p)
    p.expect_kind(RParen, ")")
    return query
  }
  let name = match p.peek().kind {
    Ident(word) => {
      ignore(p.bump())
      word
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "expected a table name or a parenthesised query after SUMMARIZE",
          p.peek().offset,
        ),
      )
      ""
    }
  }
  {
    distinct: false,
    items: [Star],
    from: Some(TableRef(name~, path=[], as_name=None)),
    where_: None,
    having: None,
    qualify: None,
    order_by: [],
    order_by_all: None,
    group_by: [],
    group_by_all: false,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
/// `VALUES (...), (...)` as a SELECT over an inline relation.
fn values_as_select(p : Parser) -> SelectStmt {
  let rows = parse_values_statement(p)
  {
    distinct: false,
    items: [Star],
    from: Some(ValuesRef(rows~, as_name=None, column_names=[])),
    where_: None,
    having: None,
    qualify: None,
    order_by: [],
    order_by_all: None,
    group_by: [],
    group_by_all: false,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
/// A query in a position that accepts any query expression: a CTE body, a derived table, or the
/// query a WITH clause introduces. Three spellings reach here -- `WITH ...`, `VALUES ...`, and
/// `SELECT ...` -- and all three are one SELECT after parsing.
fn parse_query(p : Parser) -> SelectStmt {
  if p.at_keyword("with") {
    parse_with_query(p)
  } else if p.at_keyword("values") {
    values_as_select(p)
  } else {
    parse_select(p)
  }
}

///|
/// `WITH name [(columns)] AS [MATERIALIZED | NOT MATERIALIZED] (query), ... <query>`.
///
/// The definitions are pushed onto the parser's CTE scope as they are parsed, so a later CTE and
/// the main query can name an earlier one (DuckDB's visibility rule) while a CTE body cannot name
/// itself -- that is what RECURSIVE is for, and it is refused by name below rather than parsed
/// into an infinite expansion.
///
/// MATERIALIZED / NOT MATERIALIZED are accepted and carry no flag: they choose whether the body
/// is evaluated once or per reference, and every CTE body this engine can express is deterministic
/// over the sources it names, so both spellings return the same rows.
fn parse_with_query(p : Parser) -> SelectStmt {
  p.expect_keyword("with")
  // `RECURSIVE` only LICENSES a self-reference; a body that does not use one is an ordinary CTE,
  // which is DuckDB's rule too. The reference itself is parsed as `RecursiveStepRef` while the
  // body is in scope, and the executor evaluates the fixpoint.
  let recursive = p.eat_keyword("recursive")
  let base = p.ctes.length()
  let query = parse_with_body(p, recursive)
  while p.ctes.length() > base {
    ignore(p.ctes.pop())
  }
  query
}

///|
/// The CTE list plus the query it introduces.
fn parse_with_body(p : Parser, recursive : Bool) -> SelectStmt {
  while !p.failed() {
    let name = match p.peek().kind {
      Ident(word) => {
        ignore(p.bump())
        word
      }
      _ => {
        p.fail(
          EngineError::parse_at(
            "expected a CTE name after WITH",
            p.peek().offset,
          ),
        )
        ""
      }
    }
    let columns = if p.at_kind(LParen) {
      parse_optional_column_list(p)
    } else {
      []
    }
    p.expect_keyword("as")
    if p.eat_keyword("not") {
      p.expect_keyword("materialized")
    } else {
      ignore(p.eat_keyword("materialized"))
    }
    p.expect_kind(LParen, "(")
    // The body's source text is recorded now so a scalar subquery written inside this CTE (or
    // in a later one) can re-register the SAME definition when its own body text is re-parsed
    // by the resolver. Slicing works here because token offsets index `p.chars`.
    let body_start = p.peek().offset
    let refs_before = p.recursive_refs
    if recursive {
      p.recursive_scope.push(name)
    }
    let body = parse_query(p)
    if recursive {
      ignore(p.recursive_scope.pop())
    }
    // The RParen token's offset is the end of the body text; it must be read before the
    // parenthesis is consumed.
    let body_end = p.peek().offset
    p.expect_kind(RParen, ")")
    // A body that referenced ITS OWN name is the recursive form and is stored as a fixpoint
    // definition. The reference site still substitutes the CTE into the FROM clause, so the
    // main query reads the recursion as an ordinary derived table.
    if recursive && p.recursive_refs > refs_before {
      match recursive_cte_terms(body) {
        Some((seed, step, all)) =>
          p.ctes.push(
            (
              name,
              recursive_cte_body(name, columns, seed, step, all),
              columns,
              None,
            ),
          )
        None =>
          p.fail(
            EngineError::NotSupported(
              feature="WITH RECURSIVE body that is not <seed> UNION [ALL] <step>",
              detail="a recursive CTE here must be exactly one UNION or UNION ALL of an anchor term and a recursive term; the executor has no fixpoint rule for any other shape",
            ),
          )
      }
    } else {
      let body_text = slice_chars(p.chars, body_start, body_end)
      p.ctes.push((name, body, columns, Some(body_text)))
    }
    if !p.eat_kind(Comma) {
      break
    }
  }
  if p.failed() {
    return empty_select()
  }
  // DuckDB also allows INSERT / UPDATE / DELETE here. Those are statement forms this engine does
  // not have at all, so the WITH prefix is refused by name rather than the query misparsed.
  if !p.at_keyword("select") && !p.at_keyword("values") && !p.at_keyword("with") {
    p.fail(
      EngineError::NotSupported(
        feature="WITH introducing a non-SELECT statement",
        detail="a CTE list here must introduce SELECT or VALUES; data-modifying WITH statements are not implemented",
      ),
    )
    return empty_select()
  }
  parse_query(p)
}

///|
/// The two terms of a recursive CTE, with its duplicate rule, when the body has the only shape
/// the fixpoint implements: `<one SELECT body> UNION [ALL] <one SELECT body>`.
///
/// Every other shape -- no union at all, EXCEPT/INTERSECT, more than one term, or an ORDER BY /
/// LIMIT / DISTINCT on the combined body -- is answered with None so the caller can refuse it by
/// name. Accepting a shape the executor does not implement would mean answering a different
/// question than the SQL asks, and refusing it as a parse error would hide a real gap.
fn recursive_cte_terms(body : SelectStmt) -> (SelectStmt, SelectStmt, Bool)? {
  if body.set_ops.length() != 1 {
    return None
  }
  let term = body.set_ops[0]
  let all = match term.kind {
    UnionAll => true
    Union => false
    _ => return None
  }
  if body.distinct ||
    body.order_by.length() > 0 ||
    body.order_by_all is Some(_) ||
    body.limit is Some(_) ||
    body.offset is Some(_) ||
    term.query.set_ops.length() > 0 {
    return None
  }
  let seed : SelectStmt = {
    distinct: body.distinct,
    items: body.items,
    from: body.from,
    where_: body.where_,
    having: body.having,
    qualify: body.qualify,
    order_by: [],
    order_by_all: None,
    group_by: body.group_by,
    group_by_all: body.group_by_all,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
  Some((seed, term.query, all))
}

///|
/// The query a recursive CTE's name substitutes to: `SELECT * FROM <the fixpoint>`.
///
/// Substitution is how every CTE reaches its reference sites, so the recursion is expressed as
/// an ordinary FROM source. Evaluating it once per reference is what the existing substitution
/// already promises (a CTE body here is a pure query), and the fixpoint is deterministic, so a
/// second reference computes the same rows.
fn recursive_cte_body(
  name : String,
  columns : Array[String],
  seed : SelectStmt,
  step : SelectStmt,
  all : Bool,
) -> SelectStmt {
  {
    distinct: false,
    items: [Star],
    from: Some(
      RecursiveCteRef(name~, columns~, seed~, step~, all~, as_name=None, column_names=[]),
    ),
    where_: None,
    having: None,
    qualify: None,
    order_by: [],
    order_by_all: None,
    group_by: [],
    group_by_all: false,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
/// An empty SELECT, used as the placeholder wherever a parse has already failed.
fn empty_select() -> SelectStmt {
  {
    distinct: false,
    items: [],
    from: None,
    where_: None,
    having: None,
    qualify: None,
    order_by: [],
    order_by_all: None,
    group_by: [],
    group_by_all: false,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
fn parse_statement(p : Parser) -> Statement {
  if p.at_keyword("select") {
    Select(parse_select(p))
  } else if p.at_keyword("values") {
    // `VALUES (...), (...)` is a SELECT over an inline relation.
    Select(values_as_select(p))
  } else if p.at_keyword("summarize") {
    // `SUMMARIZE <table>` and `SUMMARIZE (<query>)` are both the statistics relation as a query:
    // the statement form has no rows of its own beyond that relation, so it parses as a SELECT
    // over it rather than as a separate statement kind.
    Select(summarize_as_select(p))
  } else if p.at_keyword("with") {
    // A CTE list parsed here substitutes each named CTE into the FROM clauses that name it, so the
    // statement that reaches the executor is an ordinary SELECT.
    Select(parse_with_query(p))
  } else if p.at_keyword("create") {
    // `CREATE [OR REPLACE] [TEMP] MACRO` writes up to three words before the object kind, so the
    // kind is found by skipping those modifiers rather than by looking at one fixed position.
    let kind_index = match p.skip_create_modifiers() {
      Some(index) => index
      None => 1
    }
    let kind_word = match p.peek_at(kind_index).kind {
      Ident(word) => word.to_lower()
      _ => ""
    }
    let is_sequence = kind_word == "sequence"
    let is_macro = kind_word == "macro"
    let is_view = kind_word == "view"
    let is_user_type = kind_word == "type" || kind_word == "domain"
    if kind_word == "index" || kind_word == "unique" {
      parse_create_index(p)
    } else if is_user_type {
      parse_create_type(p, kind_word == "domain")
    } else if is_sequence {
      parse_create_sequence(p)
    } else if is_macro {
      parse_create_macro(p)
    } else if is_view {
      parse_create_view(p)
    } else {
      parse_create_table(p)
    }
  } else if p.at_keyword("drop") {
    parse_drop_object(p)
  } else if p.at_keyword("insert") {
    parse_insert(p)
  } else if p.at_keyword("update") {
    parse_update(p)
  } else if p.at_keyword("delete") {
    parse_delete(p)
  } else if p.at_keyword("alter") {
    parse_alter_table(p)
  } else if p.at_keyword("from") {
    // A FROM-first query. The form is a SELECT with its source written first, so it produces the
    // same AST; refusing it used to hide four corpus steps behind a statement-form refusal.
    Select(parse_select(p))
  } else if p.at_keyword("set") {
    parse_set(p)
  } else if p.at_keyword("pragma") {
    parse_pragma(p)
  } else if p.at_keyword("reset") {
    parse_reset(p)
  } else if p.at_keyword("checkpoint") {
    // Flushing is a no-op in an in-memory engine; see `Statement::Checkpoint`.
    ignore(p.bump())
    Checkpoint
  } else if p.at_keyword("begin") || p.at_keyword("start") {
    parse_begin_transaction(p)
  } else if p.at_keyword("commit") || p.at_keyword("end") {
    parse_commit_transaction(p)
  } else if p.at_keyword("rollback") || p.at_keyword("abort") {
    parse_rollback_transaction(p)
  } else {
    let refused = match p.peek().kind {
      Ident(word) => unimplemented_statement_form(word.to_lower())
      _ => None
    }
    match refused {
      Some(feature) =>
        p.fail(
          EngineError::NotSupported(
            feature~,
            detail="a statement form DuckDB accepts and this engine does not implement; see docs/UNSUPPORTED.md for the ranking",
          ),
        )
      None =>
        p.fail(
          EngineError::parse_at(
            "expected a statement (SELECT, VALUES, CREATE, DROP, INSERT)",
            p.peek().offset,
          ),
        )
    }
    Select(empty_select())
  }
}

///|
/// One query term: the ordinary `SELECT ...` form or DuckDB's FROM-first form.
///
/// A FROM-first query is the SAME select with its FROM written before the projection:
/// `FROM t WHERE p SELECT x ORDER BY x` is `SELECT x FROM t WHERE p ORDER BY x`. The WHERE,
/// GROUP BY and HAVING clauses still belong after the select list, which is why the projection
/// is parsed here and the ordinary clause order is kept below (measured on 2.0.1: `FROM t WHERE p
/// SELECT x` is a syntax error while `FROM t SELECT x WHERE p` is accepted).
fn parse_select_term(p : Parser) -> SelectStmt {
  if p.at_keyword("from") {
    parse_from_first_select(p)
  } else if p.at_kind(LParen) {
    parse_parenthesised_query(p)
  } else {
    parse_select_core(p)
  }
}

///|
/// A parenthesised query operand: `( SELECT ... )`, `( VALUES ... )` or a nested
/// parenthesisation of either, optionally followed by that operand's own set operations.
///
/// The inner expression is parsed as a whole query, so `(a Union b) INTERSECT c` keeps the
/// grouping the parentheses write: the outer expression continues from the returned body and
/// folds its own set operations AFTER the body's, which is the left-to-right order the plan
/// uses. A tail on the operand itself -- its own ORDER BY / LIMIT / OFFSET -- cannot be kept in
/// the flat `SelectStmt` representation, where those clauses belong to the whole expression, so
/// that shape is refused by name rather than silently re-associated.
fn parse_parenthesised_query(p : Parser) -> SelectStmt {
  ignore(p.bump())
  let query = parse_query(p)
  p.expect_kind(RParen, ")")
  if !p.failed() &&
    (
      query.order_by.length() > 0 ||
      query.order_by_all is Some(_) ||
      query.limit is Some(_) ||
      query.offset is Some(_)
    ) {
    p.fail(
      EngineError::NotSupported(
        feature="parenthesised query operand with its own ORDER BY/LIMIT",
        detail="ORDER BY/LIMIT/OFFSET written inside a set-operation operand apply to that operand alone; this engine's SelectStmt keeps them for the whole expression, so the grouping cannot be represented",
      ),
    )
  }
  query
}

///|
/// The optional `QUALIFY` clause, whose predicate filters the WINDOW stage's rows.
///
/// Parsed as data here; WHERE it filters is the planner's business (above the window operator,
/// below DISTINCT/ORDER BY/LIMIT), because that is where the window output exists. Two
/// decisions belong at parse time:
///
/// - an UNNEST inside QUALIFY is DuckDB's Binder error "UNNEST not supported here" (measured on
///   2.0.1), which does not depend on the filter's implementation, so it keeps its own answer;
/// - the predicate is parsed even though the planner may later refuse the SHAPE (a grouped or
///   UNNEST select list), so a parse failure inside it -- a max-expression-depth violation, for
///   example -- surfaces as the parse failure rather than being hidden by a later refusal.
///
/// `SELECT 1 AS qualify` stays valid because the alias position after AS does not consult the
/// reserved-word list.
fn parse_qualify_clause(p : Parser) -> Expr? {
  if p.failed() || !p.at_keyword("qualify") {
    return None
  }
  ignore(p.bump())
  let predicate = parse_expr(p)
  if p.failed() {
    return None
  }
  if contains_unnest(predicate) {
    p.fail(EngineError::Binder(message="UNNEST not supported here"))
    return None
  }
  Some(predicate)
}

///|
/// `FROM <source> [SELECT <list>] [WHERE ...] [GROUP BY ...] [HAVING ...]`, without the trailing
/// ORDER BY / LIMIT / set operations, which `parse_select` applies to the whole expression.
///
/// The select list is optional: `FROM t` is `SELECT * FROM t`. A FROM-first term is also a
/// set-operation operand, which is why this is reached through `parse_select_term`.
fn parse_from_first_select(p : Parser) -> SelectStmt {
  p.expect_keyword("from")
  let from = parse_from(p)
  let mut distinct = false
  let items : Array[SelectItem] = []
  if p.eat_keyword("select") {
    distinct = p.eat_keyword("distinct")
    if !distinct {
      ignore(p.eat_keyword("all"))
    }
    items.push(parse_select_item(p))
    while !p.failed() && p.eat_kind(Comma) {
      items.push(parse_select_item(p))
    }
  } else {
    // No projection: the query is `SELECT *`.
    items.push(Star)
  }
  let where_ = if p.eat_keyword("where") { Some(parse_expr(p)) } else { None }
  let (group_by, group_by_all) = parse_group_by(p)
  let having = if p.eat_keyword("having") { Some(parse_expr(p)) } else { None }
  // `WINDOW w AS (...)` closes the body: it is read here, after every clause that can hold the
  // `OVER w` references it defines, and its definitions are substituted into the select list
  // before the body is returned.
  let windows = parse_window_clause(p)
  let items = if p.window_refs > 0 {
    resolve_named_windows_in_select(p, items, windows)
  } else {
    items
  }
  // QUALIFY closes the body after WINDOW, the position DuckDB's grammar gives it.
  let qualify = parse_qualify_clause(p)
  {
    distinct,
    items,
    from: Some(from),
    where_,
    having,
    qualify,
    order_by: [],
    order_by_all: None,
    group_by,
    group_by_all,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
fn parse_select(p : Parser) -> SelectStmt {
  // A GROUP BY grouping-set spelling is expanded once the whole statement is parsed, because the
  // expansion needs the select list and the ORDER BY. A subquery parses through this same
  // function, so the slot is saved and restored around the body.
  let saved_grouping_sets = p.grouping_sets
  p.grouping_sets = None
  let body = parse_select_term(p)
  let body_grouping_sets = p.grouping_sets
  p.grouping_sets = None
  // Set operations bind left to right and the combined result takes the ORDER BY and LIMIT that
  // follow the last term, so the body parsed above carries neither.
  //
  // Precedence is DuckDB's, checked against 2.0.1 rather than assumed: INTERSECT binds tighter
  // than UNION and EXCEPT, which share one level and associate to the left. The representation
  // carries that without a second set-operation path: the flat list below is the UNION/EXCEPT
  // level, and an operand that is itself an INTERSECT chain arrives as a SelectStmt whose own
  // `set_ops` hold it, which the planner folds recursively.
  //
  // A PARENTHESISED first operand arrives with its own operations already, and because the
  // parentheses group it, those operations run FIRST: the flat list is folded left to right, so
  // they start the list and the operations written after the closing parenthesis are appended.
  let set_ops : Array[SetOp] = body.set_ops
  // The INTERSECT chain attached to the FIRST operand: `a INTERSECT b UNION c` is
  // `(a INTERSECT b) UNION c`, so those terms go into the same flat list first.
  while !p.failed() && p.at_keyword("intersect") {
    let kind = parse_intersect_kind(p)
    let right = parse_select_term(p)
    if p.grouping_sets is Some(_) {
      p.fail(
        EngineError::NotSupported(
          feature="GROUP BY CUBE/ROLLUP/GROUPING SETS inside a set operation",
          detail="the grouping sets are expanded into a union of their own, which cannot nest inside another set operation here",
        ),
      )
      p.grouping_sets = None
    }
    set_ops.push({ kind, query: right, })
  }
  // The UNION / EXCEPT level. Each right operand is an INTERSECT chain of its own, which is how
  // `a UNION b INTERSECT c` reads as `a UNION (b INTERSECT c)`.
  while !p.failed() {
    let kind = if p.eat_keyword("union") {
      if p.eat_keyword("all") {
        SetOpKind::UnionAll
      } else {
        // UNION DISTINCT is the explicit spelling of bare UNION.
        ignore(p.eat_keyword("distinct"))
        SetOpKind::Union
      }
    } else if p.eat_keyword("except") {
      if p.eat_keyword("all") {
        SetOpKind::ExceptAll
      } else {
        // EXCEPT DISTINCT is the explicit spelling of bare EXCEPT.
        ignore(p.eat_keyword("distinct"))
        SetOpKind::Except
      }
    } else {
      break
    }
    let right = parse_intersect_chain(p)
    if p.grouping_sets is Some(_) {
      p.fail(
        EngineError::NotSupported(
          feature="GROUP BY CUBE/ROLLUP/GROUPING SETS inside a set operation",
          detail="the grouping sets are expanded into a union of their own, which cannot nest inside another set operation here",
        ),
      )
      p.grouping_sets = None
    }
    set_ops.push({ kind, query: right, })
  }
  p.grouping_sets = None
  let (order_by, order_by_all) = if p.eat_keyword("order") {
    p.expect_keyword("by")
    parse_select_order_by(p)
  } else {
    ([], None)
  }
  let mut limit_percent = false
  let limit = if p.eat_keyword("limit") {
    // A trailing `%` makes this a PERCENTAGE limit: `floor(input rows * percent / 100)`, refused
    // above 100%. The marker is recognised BEFORE the expression is parsed, because the expression
    // grammar reads `%` as the modulo operator and would then fail on the missing right operand.
    // The token is REMOVED from the stream rather than special-cased in the expression grammar:
    // it is the last token of the clause by construction (see `trailing_percent_index`), so
    // dropping it leaves a well-formed `<expr>` followed by `OFFSET`/`)`/`;` and an ordinary
    // modulo (`LIMIT 10 % 3`) is untouched because its last token is the `3`.
    match trailing_percent_index(p) {
      Some(index) => {
        limit_percent = true
        ignore(p.tokens.remove(index))
      }
      None => ()
    }
    Some(parse_expr(p))
  } else {
    None
  }
  let offset = if p.eat_keyword("offset") { Some(parse_expr(p)) } else { None }
  let stmt : SelectStmt = {
    distinct: body.distinct,
    items: body.items,
    from: body.from,
    where_: body.where_,
    having: body.having,
    qualify: body.qualify,
    order_by,
    order_by_all,
    group_by: body.group_by,
    group_by_all: body.group_by_all,
    limit,
    limit_percent,
    offset,
    set_ops,
  }
  p.grouping_sets = saved_grouping_sets
  match body_grouping_sets {
    None => stmt
    Some(sets) =>
      if stmt.set_ops.length() > 0 {
        p.fail(
          EngineError::NotSupported(
            feature="GROUP BY CUBE/ROLLUP/GROUPING SETS combined with a set operation",
            detail="the grouping sets are expanded into a union of their own, which cannot be the operand of another set operation here",
          ),
        )
        stmt
      } else {
        expand_grouping_sets(p, stmt, sets)
      }
  }
}

///|
/// The token index of the trailing `%` of `LIMIT <expr> %`, or None.
///
/// The marker is the LAST token of the LIMIT clause; a `%` anywhere else in the clause is the
/// modulo operator (`LIMIT 10 % 3` is 1), so this is a bounded scan of the clause rather than a
/// change to the expression grammar. Measured on 2.0.1: `SELECT * FROM range(10) LIMIT 20 %`
/// keeps `floor(10 * 20 / 100)` = 2 rows, `LIMIT 0 %` keeps none, and a percentage outside
/// 0..100 is "Out of Range Error: Limit percent out of range, should be between 0% and 100%".
///
/// The scan stops at the end of the clause: a comma or an unbalanced closing bracket at depth 0,
/// the end of the statement, or a keyword that introduces the next clause.
fn trailing_percent_index(p : Parser) -> Int32? {
  if p.failed() {
    return None
  }
  let mut index = p.pos.val
  let mut depth = 0
  let mut last_is_percent = false
  let mut percent_at : Int32? = None
  while index < p.tokens.length() {
    let token = p.tokens[index]
    let mut stop = false
    match token.kind {
      Eof | Semicolon => stop = true
      LParen | LBracket | LBrace => {
        depth = depth + 1
        last_is_percent = false
      }
      RParen | RBracket | RBrace =>
        if depth == 0 {
          stop = true
        } else {
          depth = depth - 1
          last_is_percent = false
        }
      Comma => if depth == 0 { stop = true } else { last_is_percent = false }
      Percent => last_is_percent = depth == 0
      Ident(word) => {
        let lower = word.to_lower()
        let clause_end = lower == "offset" ||
          lower == "fetch" ||
          lower == "union" ||
          lower == "except" ||
          lower == "intersect"
        if depth == 0 && clause_end {
          stop = true
        } else {
          last_is_percent = false
        }
      }
      _ => last_is_percent = false
    }
    if stop {
      break
    }
    percent_at = if last_is_percent { Some(index) } else { None }
    index = index + 1
  }
  percent_at
}

///|
/// Consume an `INTERSECT [ALL | DISTINCT]` operator and report its kind.
fn parse_intersect_kind(p : Parser) -> SetOpKind {
  ignore(p.bump())
  if p.eat_keyword("all") {
    SetOpKind::IntersectAll
  } else {
    // INTERSECT DISTINCT is the explicit spelling of bare INTERSECT.
    ignore(p.eat_keyword("distinct"))
    SetOpKind::Intersect
  }
}

///|
/// Parse one INTERSECT-level operand: a SELECT body plus every INTERSECT term chained onto it.
///
/// A chain of zero terms is the body unchanged, which is the common case; a chain of one or more
/// becomes a nested SelectStmt so the flat outer list does not lose the grouping.
fn parse_intersect_chain(p : Parser) -> SelectStmt {
  let first = parse_select_term(p)
  // A parenthesised first operand may already carry its own operations; those run before the
  // INTERSECT written after the parenthesis, so they stay at the front of the flat list.
  let ops : Array[SetOp] = first.set_ops
  let base = ops.length()
  while !p.failed() && p.at_keyword("intersect") {
    let kind = parse_intersect_kind(p)
    let right = parse_select_term(p)
    ops.push({ kind, query: right, })
  }
  if ops.length() == base {
    first
  } else {
    {
      distinct: first.distinct,
      items: first.items,
      from: first.from,
      where_: first.where_,
      having: first.having,
      qualify: first.qualify,
      order_by: [],
      order_by_all: None,
      group_by: first.group_by,
      group_by_all: first.group_by_all,
      limit: None,
      limit_percent: false,
      offset: None,
      set_ops: ops,
    }
  }
}

///|
/// Parse one SELECT body: the projection through GROUP BY, without ORDER BY, LIMIT or set
/// operations. Those belong to the whole set-operation expression, so they are parsed once by
/// parse_select after the last term.
fn parse_select_core(p : Parser) -> SelectStmt {
  p.expect_keyword("select")
  let distinct = p.eat_keyword("distinct")
  // `SELECT ALL` is `SELECT`: the quantifier is the default spelled out. DuckDB accepts it and
  // reserves the word, so it can never be a bare column reference.
  if !distinct {
    ignore(p.eat_keyword("all"))
  }
  let items : Array[SelectItem] = []
  items.push(parse_select_item(p))
  while !p.failed() && p.eat_kind(Comma) {
    items.push(parse_select_item(p))
  }
  let from = if p.eat_keyword("from") { Some(parse_from(p)) } else { None }
  let where_ = if p.eat_keyword("where") { Some(parse_expr(p)) } else { None }
  let (group_by, group_by_all) = parse_group_by(p)
  // HAVING filters the grouped rows. It is parsed here, after GROUP BY and before ORDER BY,
  // and its scope is the grouped relation; the planner applies it above the aggregate and
  // `GROUP BY ALL` adds the columns it names to the inferred grouping set.
  let having = if p.eat_keyword("having") { Some(parse_expr(p)) } else { None }
  // `WINDOW w AS (...)` closes the body: it is read here, after every clause that can hold the
  // `OVER w` references it defines, and its definitions are substituted into the select list
  // before the body is returned.
  let windows = parse_window_clause(p)
  let items = if p.window_refs > 0 {
    resolve_named_windows_in_select(p, items, windows)
  } else {
    items
  }
  // QUALIFY closes the body after WINDOW, the position DuckDB's grammar gives it.
  let qualify = parse_qualify_clause(p)
  {
    distinct,
    items,
    from,
    where_,
    having,
    qualify,
    order_by: [],
    order_by_all: None,
    group_by,
    group_by_all,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
/// Parse the optional `GROUP BY` clause, reporting whether it was `GROUP BY ALL`.
///
/// `ALL` is a keyword there, so it is consumed as the clause itself rather than as an
/// expression: the keys are inferred from the select list by the planner, which is the only
/// place that knows which items bound input columns. A written list stays exactly as written.
fn parse_group_by(p : Parser) -> (Array[Expr], Bool) {
  if !p.eat_keyword("group") {
    return ([], false)
  }
  p.expect_keyword("by")
  if p.at_keyword("all") {
    ignore(p.bump())
    return ([], true)
  }
  // DuckDB's grouping-set spellings. `parse_select` rewrites each into the UNION ALL of one
  // aggregate per grouping set -- which is how DuckDB answers them -- so this records the sets
  // as indices into the key list and leaves the normal GROUP BY path to carry the union.
  if p.at_keyword("cube") || p.at_keyword("rollup") {
    let cube = p.at_keyword("cube")
    ignore(p.bump())
    p.expect_kind(LParen, "(")
    let keys = parse_expr_list(p)
    p.expect_kind(RParen, ")")
    p.grouping_sets = Some(grouping_sets_of_cube(keys.length(), cube))
    return (keys, false)
  }
  if p.at_keyword("grouping") &&
    (match p.peek_at(1).kind {
      Ident(word) => word.to_lower() == "sets"
      _ => false
    }) {
    ignore(p.bump())
    ignore(p.bump())
    let (keys, sets) = parse_grouping_sets_list(p)
    p.grouping_sets = Some(sets)
    return (keys, false)
  }
  (parse_expr_list(p), false)
}

///|
/// The grouping sets of `CUBE`/`ROLLUP` over `count` keys, as index lists.
///
/// `CUBE(a, b)` is every subset of the keys and `ROLLUP(a, b)` the prefixes `(a, b), (a), ()`,
/// measured on 2.0.1. The subsets are emitted from the full key list downwards; no row order is
/// promised, so a query that needs one still writes ORDER BY.
fn grouping_sets_of_cube(count : Int32, cube : Bool) -> Array[Array[Int32]] {
  let sets : Array[Array[Int32]] = []
  if cube {
    let total = 1 << count
    for mask = total - 1; mask >= 0; mask = mask - 1 {
      let set : Array[Int32] = []
      for index = 0; index < count; index = index + 1 {
        if (mask & (1 << index)) != 0 {
          set.push(index)
        }
      }
      sets.push(set)
    }
  } else {
    for size = count; size >= 0; size = size - 1 {
      let set : Array[Int32] = []
      for index = 0; index < size; index = index + 1 {
        set.push(index)
      }
      sets.push(set)
    }
  }
  sets
}

///|
/// `GROUPING SETS ((<expr>, ...), ...)`: the deduplicated key list and each set as indices.
///
/// A set may be written as `(a, b)` or as a bare expression (DuckDB accepts both), and `()` is
/// the empty set. The keys are deduplicated by expression identity, so a query that names `a` in
/// two sets groups by it once.
fn parse_grouping_sets_list(p : Parser) -> (Array[Expr], Array[Array[Int32]]) {
  let keys : Array[Expr] = []
  let sets : Array[Array[Int32]] = []
  p.expect_kind(LParen, "(")
  while !p.failed() && !p.at_kind(RParen) {
    let elements : Array[Expr] = []
    if p.at_kind(LParen) {
      ignore(p.bump())
      if !p.at_kind(RParen) {
        elements.push(grouping_set_element(p))
        while p.eat_kind(Comma) {
          elements.push(grouping_set_element(p))
        }
      }
      p.expect_kind(RParen, ")")
    } else {
      elements.push(grouping_set_element(p))
    }
    let indices : Array[Int32] = []
    for element in elements {
      let element_name = match element {
        Column(name~, qualifier=None) => name
        _ => ""
      }
      match grouping_key_index(keys, element_name) {
        Some(index) => indices.push(index)
        None => {
          keys.push(element)
          indices.push(keys.length() - 1)
        }
      }
    }
    sets.push(indices)
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  (keys, sets)
}

///|
/// One element of a `GROUPING SETS` list: a plain column.
///
/// The keys of this spelling are deduplicated by column NAME, which is what makes `(a)` and
/// `(a, b)` one key. An expression key cannot be deduplicated that way without an expression
/// compare this engine does not have, so it is refused by name instead of being grouped under a
/// guess.
fn grouping_set_element(p : Parser) -> Expr {
  let expr = parse_expr(p)
  match expr {
    Column(qualifier=None, ..) => ()
    _ =>
      p.fail(
        EngineError::NotSupported(
          feature="GROUPING SETS over an expression",
          detail="the keys of GROUPING SETS are matched by column name so a column written in two sets is grouped once; an expression key has no such identity here",
        ),
      )
  }
  expr
}

///|
/// The index of `expr` in `keys`, by expression identity.
fn grouping_key_index(keys : Array[Expr], name : String) -> Int32? {
  let target = name.to_lower()
  for index = 0; index < keys.length(); index = index + 1 {
    match keys[index] {
      Column(name=key_name, qualifier=None) =>
        if key_name.to_lower() == target {
          return Some(index)
        }
      _ => ()
    }
  }
  None
}

///|
/// Expand `GROUP BY CUBE/ROLLUP/GROUPING SETS` into the UNION ALL of one aggregate per grouping
/// set, which is how DuckDB answers the spelling (measured on 2.0.1: `GROUP BY CUBE(g)` over
/// `g IN (1, 3)` answers the per-group rows and then the grand total, with `GROUPING(g)` 0 and 1).
///
/// The expansion is narrow on purpose and refuses what it cannot answer:
/// - every select item must be an expression (`*` is expanded after parsing, so it cannot be
///   rewritten per set);
/// - `GROUPING(<key>)` is replaced only where it is the WHOLE item, HAVING or ORDER BY key -- a
///   nested one reaches the binder as the unimplemented `grouping` call, which is a named
///   refusal rather than a guessed value;
/// - an ORDER BY key must be `GROUPING(<key>)` or an output column name.
///
/// Each branch projects the visible items plus one hidden `__grouping_<i>` bit per key, and the
/// outer query projects the visible items back, so the union's extra columns never reach the
/// caller while the ORDER BY can still sort by them.
fn expand_grouping_sets(
  p : Parser,
  stmt : SelectStmt,
  sets : Array[Array[Int32]],
) -> SelectStmt {
  let key_names : Array[String] = []
  for key in stmt.group_by {
    match key {
      Column(name~, qualifier=None) => key_names.push(name)
      _ =>
        p.fail(
          EngineError::NotSupported(
            feature="GROUP BY CUBE/ROLLUP/GROUPING SETS over an expression",
            detail="the grouping keys are matched to GROUPING() by column name, so an expression key is refused rather than matched under a guess",
          ),
        )
    }
  }
  // `p.fail` records the error without raising, so the expansion stops here rather than
  // indexing a key list the refusal just left short.
  if p.failed() {
    return stmt
  }
  // The visible output names the outer projection must reproduce.
  let item_exprs : Array[Expr] = []
  let item_names : Array[String] = []
  for index = 0; index < stmt.items.length(); index = index + 1 {
    match stmt.items[index] {
      Item(expr~, as_name~) => {
        item_exprs.push(expr)
        item_names.push(
          match as_name {
            Some(written_alias) => written_alias
            None =>
              match expr {
                Column(name~, qualifier=None) => name
                // The engine names an unnamed expression by its position, and the outer
                // projection has to keep that name.
                _ => "column" + (index + 1).to_string()
              }
          },
        )
      }
      _ =>
        p.fail(
          EngineError::NotSupported(
            feature="GROUP BY CUBE/ROLLUP/GROUPING SETS with a star item",
            detail="a star item is expanded after parsing, so it cannot be rewritten per grouping set here",
          ),
        )
    }
  }
  if p.failed() {
    return stmt
  }
  let branches : Array[SelectStmt] = []
  for set in sets {
    let present : Array[Bool] = Array::make(key_names.length(), false)
    for index in set {
      if index.to_int() < present.length() {
        present[index.to_int()] = true
      }
    }
    let items : Array[SelectItem] = []
    for item in stmt.items {
      match item {
        Item(expr~, as_name~) =>
          items.push(
            Item(
              expr=grouping_branch_item_expr(p, expr, key_names, present),
              as_name~,
            ),
          )
        _ => ()
      }
    }
    for index = 0; index < key_names.length(); index = index + 1 {
      items.push(
        Item(
          expr=Literal(
            value=Scalar::Int(if present[index] { 0L } else { 1L }),
            logical_type=Integer,
          ),
          as_name=Some("__grouping_" + index.to_string()),
        ),
      )
    }
    let group_by : Array[Expr] = []
    for index in set {
      group_by.push(stmt.group_by[index.to_int()])
    }
    branches.push({
      distinct: stmt.distinct,
      items,
      from: stmt.from,
      where_: stmt.where_,
      having: match stmt.having {
        Some(predicate) =>
          Some(grouping_replaced_expr(p, predicate, key_names, present))
        None => None
      },
      qualify: stmt.qualify,
      order_by: [],
      order_by_all: None,
      group_by,
      group_by_all: false,
      limit: None,
      limit_percent: false,
      offset: None,
      set_ops: [],
    })
  }
  let first = branches[0]
  let inner_set_ops : Array[SetOp] = []
  for index = 1; index < branches.length(); index = index + 1 {
    inner_set_ops.push({ kind: SetOpKind::UnionAll, query: branches[index], })
  }
  let inner : SelectStmt = {
    distinct: first.distinct,
    items: first.items,
    from: first.from,
    where_: first.where_,
    having: first.having,
    qualify: first.qualify,
    order_by: [],
    order_by_all: None,
    group_by: first.group_by,
    group_by_all: false,
    limit: None,
    limit_percent: false,
    offset: None,
    set_ops: inner_set_ops,
  }
  let derived_columns : Array[String] = []
  for index = 0; index < item_names.length(); index = index + 1 {
    derived_columns.push("__c" + index.to_string())
  }
  for index = 0; index < key_names.length(); index = index + 1 {
    derived_columns.push("__grouping_" + index.to_string())
  }
  let outer_items : Array[SelectItem] = []
  for index = 0; index < item_names.length(); index = index + 1 {
    outer_items.push(
      Item(
        expr=Column(name="__c" + index.to_string(), qualifier=None),
        as_name=Some(item_names[index]),
      ),
    )
  }
  if stmt.order_by_all is Some(_) {
    p.fail(
      EngineError::NotSupported(
        feature="GROUP BY CUBE/ROLLUP/GROUPING SETS with ORDER BY ALL",
        detail="ORDER BY ALL is expanded after parsing, so it cannot be rewritten per grouping set here",
      ),
    )
  }
  let order_by : Array[OrderKey] = []
  for key in stmt.order_by {
    order_by.push({
      expr: grouping_order_key(p, key.expr, item_names, key_names),
      descending: key.descending,
      nulls_first: key.nulls_first,
    })
  }
  let result : SelectStmt = {
    distinct: false,
    items: outer_items,
    from: Some(
      SubqueryRef(query=inner, as_name=None, column_names=derived_columns),
    ),
    where_: None,
    having: None,
    qualify: None,
    order_by,
    order_by_all: None,
    group_by: [],
    group_by_all: false,
    limit: stmt.limit,
    limit_percent: stmt.limit_percent,
    offset: stmt.offset,
    set_ops: [],
  }
  result
}

///|
/// One branch's version of a select item: a key column the branch does not group by reads NULL,
/// which is what DuckDB answers for `GROUP BY CUBE(g)`'s grand-total row, and `GROUPING(<key>)`
/// becomes that branch's constant.
fn grouping_branch_item_expr(
  p : Parser,
  expr : Expr,
  key_names : Array[String],
  present : Array[Bool],
) -> Expr {
  match expr {
    Column(name~, qualifier=None) =>
      match grouping_key_name_index(key_names, name) {
        Some(index) =>
          if present[index] {
            expr
          } else {
            Literal(value=Scalar::Null, logical_type=Null)
          }
        None => expr
      }
    _ => grouping_replaced_expr(p, expr, key_names, present)
  }
}

///|
/// Replace a top-level `GROUPING(<key>)` with the constant that grouping set answers.
fn grouping_replaced_expr(
  p : Parser,
  expr : Expr,
  key_names : Array[String],
  present : Array[Bool],
) -> Expr {
  match expr {
    Call(name~, args~, named~) =>
      if named.length() == 0 &&
        args.length() == 1 &&
        name.to_lower() == "grouping" {
        match args[0] {
          Column(name=key_name, qualifier=None) =>
            match grouping_key_name_index(key_names, key_name) {
              Some(index) =>
                Literal(
                  value=Scalar::Int(if present[index] { 0L } else { 1L }),
                  logical_type=Integer,
                )
              None => {
                p.fail(
                  EngineError::Binder(
                    message="GROUPING argument must be a column of the GROUP BY clause",
                  ),
                )
                expr
              }
            }
          _ => {
            p.fail(
              EngineError::NotSupported(
                feature="GROUPING over an expression",
                detail="GROUPING is matched to a grouping key by column name",
              ),
            )
            expr
          }
        }
      } else {
        expr
      }
    _ => expr
  }
}

///|
/// An ORDER BY key of a grouping-set query: `GROUPING(<key>)` becomes the hidden bit column, and
/// a column name stays a reference to that output column.
fn grouping_order_key(
  p : Parser,
  expr : Expr,
  item_names : Array[String],
  key_names : Array[String],
) -> Expr {
  match expr {
    Call(name~, args~, named~) =>
      if named.length() == 0 &&
        args.length() == 1 &&
        name.to_lower() == "grouping" {
        match args[0] {
          Column(name=key_name, qualifier=None) =>
            match grouping_key_name_index(key_names, key_name) {
              Some(index) =>
                Column(name="__grouping_" + index.to_string(), qualifier=None)
              None => {
                p.fail(
                  EngineError::Binder(
                    message="GROUPING argument must be a column of the GROUP BY clause",
                  ),
                )
                expr
              }
            }
          _ => {
            p.fail(
              EngineError::NotSupported(
                feature="GROUPING over an expression",
                detail="GROUPING is matched to a grouping key by column name",
              ),
            )
            expr
          }
        }
      } else {
        grouping_output_key(p, expr, item_names)
      }
    _ => grouping_output_key(p, expr, item_names)
  }
}

///|
/// An ORDER BY key that must name an output column of the grouping-set query.
fn grouping_output_key(
  p : Parser,
  expr : Expr,
  item_names : Array[String],
) -> Expr {
  match expr {
    Column(name~, qualifier=None) => {
      for index = 0; index < item_names.length(); index = index + 1 {
        if item_names[index] == name {
          // The sort runs BELOW the outer projection when a key needs a column the query does
          // not project (the hidden bit), and below the projection the scope is the derived
          // table's own column names.
          return Column(name="__c" + index.to_string(), qualifier=None)
        }
      }
      p.fail(
        EngineError::NotSupported(
          feature="GROUP BY CUBE/ROLLUP/GROUPING SETS with an ORDER BY key that is not an output column",
          detail="the grouping sets are answered as a union of per-set aggregates, whose ORDER BY runs over the union's output, so a key the query does not project cannot be ordered by here",
        ),
      )
      expr
    }
    _ => {
      p.fail(
        EngineError::NotSupported(
          feature="GROUP BY CUBE/ROLLUP/GROUPING SETS with an ORDER BY expression",
          detail="the grouping sets are answered as a union of per-set aggregates, whose ORDER BY runs over the union's output, so only a column name or GROUPING() can order it here",
        ),
      )
      expr
    }
  }
}

///|
/// The index of a grouping key column in `key_names`, matched case-insensitively.
fn grouping_key_name_index(key_names : Array[String], name : String) -> Int32? {
  let target = name.to_lower()
  for index = 0; index < key_names.length(); index = index + 1 {
    if key_names[index].to_lower() == target {
      return Some(index)
    }
  }
  None
}

///|
/// One `WINDOW <name> AS (<spec>)` definition, resolved against the definitions written before
/// it: its clauses are the definition's own, with the copied base's filled in.
///
/// It is not part of the AST because it has no meaning of its own. A named window is a NAMING
/// device -- every `OVER <name>` is exactly the clauses it abbreviates -- so the parser
/// substitutes the clauses into each call and the statement that comes out of the parser is the
/// one the writer would have got by writing them out. Nothing downstream can then disagree
/// about what a name meant.
priv struct ResolvedWindow {
  name : String
  partition_by : Array[Expr]
  order_by : Array[OrderKey]
  frame : WindowFrame?
}

///|
/// The definition `name` refers to, matched case-insensitively as DuckDB matches window names
/// (`OVER W` names `w`, measured on 2.0.1).
fn find_resolved_window(
  defs : Array[ResolvedWindow],
  name : String,
) -> ResolvedWindow? {
  let lower = name.to_lower()
  for def in defs {
    if def.name.to_lower() == lower {
      return Some(def)
    }
  }
  None
}

///|
/// Resolve a COPY of a named window: the written clauses on top of the base's.
///
/// DuckDB's copying rules, measured on 2.0.1 and enforced as Parser errors here:
/// - a base that carries a frame clause cannot be copied at all, even by `(w)` with nothing
///   written after the name;
/// - a base's PARTITION BY and ORDER BY cannot be overridden;
/// - a clause the base does not have may be added, which is why `WINDOW w AS (PARTITION BY k),
///   w2 AS (w ORDER BY i)` works.
fn copy_window_clauses(
  p : Parser,
  base : ResolvedWindow,
  partition_by : Array[Expr],
  order_by : Array[OrderKey],
  frame : WindowFrame?,
  offset : Int32,
) -> (Array[Expr], Array[OrderKey], WindowFrame?) {
  if p.failed() {
    return (partition_by, order_by, frame)
  }
  match base.frame {
    Some(_) => {
      p.fail(
        EngineError::parse_at(
          "cannot copy window \"" +
          base.name +
          "\" because it has a frame clause",
          offset,
        ),
      )
      return (partition_by, order_by, frame)
    }
    None => ()
  }
  if partition_by.length() > 0 && base.partition_by.length() > 0 {
    p.fail(
      EngineError::parse_at(
        "Cannot override PARTITION BY clause of window \"" + base.name + "\"",
        offset,
      ),
    )
    return (partition_by, order_by, frame)
  }
  if order_by.length() > 0 && base.order_by.length() > 0 {
    p.fail(
      EngineError::parse_at(
        "Cannot override ORDER BY clause of window \"" + base.name + "\"",
        offset,
      ),
    )
    return (partition_by, order_by, frame)
  }
  (
    if partition_by.length() > 0 {
      partition_by
    } else {
      base.partition_by
    },
    if order_by.length() > 0 {
      order_by
    } else {
      base.order_by
    },
    match frame {
      Some(_) => frame
      None => base.frame
    },
  )
}

///|
/// Parse the trailing `WINDOW <name> AS (<spec>) [, <name> AS (<spec>)]...` of a select body,
/// resolving each definition against the ones written before it.
///
/// The clause may appear on its own (a query may define a window it never uses: measured on
/// 2.0.1, `SELECT 1 ... WINDOW w AS (ORDER BY v)` is accepted), and it may only name a base that
/// is already defined -- a forward reference is `window "w" does not exist` there, and a
/// repeated name is `window "w" is already defined`.
fn parse_window_clause(p : Parser) -> Array[ResolvedWindow] {
  let defs : Array[ResolvedWindow] = []
  if p.failed() || !p.eat_keyword("window") {
    return defs
  }
  while !p.failed() {
    let token = p.peek()
    let name = match token.kind {
      Ident(text) => {
        ignore(p.bump())
        text
      }
      _ => {
        p.fail(EngineError::parse_at("expected a window name", token.offset))
        return defs
      }
    }
    match find_resolved_window(defs, name) {
      Some(_) => {
        p.fail(
          EngineError::parse_at(
            "window \"" + name + "\" is already defined",
            token.offset,
          ),
        )
        return defs
      }
      None => ()
    }
    p.expect_keyword("as")
    p.expect_kind(LParen, "(")
    let base = parse_window_base(p)
    let (partition_by, order_by, frame) = parse_window_spec_body(p)
    p.expect_kind(RParen, ")")
    if p.failed() {
      return defs
    }
    let (final_partition, final_order, final_frame) = match base {
      None => (partition_by, order_by, frame)
      Some(base_ref) =>
        match find_resolved_window(defs, base_ref.name) {
          None => {
            p.fail(
              EngineError::parse_at(
                "window \"" + base_ref.name + "\" does not exist",
                base_ref.offset,
              ),
            )
            return defs
          }
          Some(base_def) =>
            copy_window_clauses(
              p,
              base_def,
              partition_by,
              order_by,
              frame,
              base_ref.offset,
            )
        }
    }
    if p.failed() {
      return defs
    }
    defs.push({
      name,
      partition_by: final_partition,
      order_by: final_order,
      frame: final_frame,
    })
    if !p.eat_kind(Comma) {
      break
    }
  }
  defs
}

///|
/// Substitute every `OVER <name>` in the select list with the clauses of the `WINDOW` clause
/// entry it names.
///
/// The WINDOW clause is parsed AFTER the select list, which is why the references were carried
/// as data; this pass is the one place that turns them into ordinary window clauses. Its scope
/// is the select list ALONE, which is DuckDB's scope too (measured on 2.0.1: a named window
/// written in ORDER BY is `window "w" does not exist`, and a window inside a nested SELECT
/// cannot see the outer clause). A reference that reaches WHERE, GROUP BY, ORDER BY or a
/// nested query therefore stays unresolved, and the binder refuses it by name rather than
/// computing it as an empty window.
fn resolve_named_windows_in_select(
  p : Parser,
  items : Array[SelectItem],
  defs : Array[ResolvedWindow],
) -> Array[SelectItem] {
  if p.failed() {
    return items
  }
  items.map(fn(item) {
    match item {
      Star | StarExpr(..) => item
      Item(expr~, as_name~) =>
        Item(expr=resolve_named_windows_expr(p, expr, defs), as_name~)
    }
  })
}

///|
/// Substitute named windows inside one select-list expression.
///
/// The walk covers every expression that can HOLD a window call inside a select item, so a
/// reference cannot survive because it was written inside a CASE, a call argument or an ORDER BY
/// key of an aggregate. The scopes a window call cannot cross are leaves, exactly as in
/// `lift_window_expr`: a scalar or `IN` subquery is a separate query (which resolved its own
/// WINDOW clause when it was parsed), and a lambda body is refused wholesale elsewhere.
fn resolve_named_windows_expr(
  p : Parser,
  expr : Expr,
  defs : Array[ResolvedWindow],
) -> Expr {
  match expr {
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    UnpackStar(..) => expr
    Lambda(..) => expr
    Unary(op~, operand~) =>
      Unary(op~, operand=resolve_named_windows_expr(p, operand, defs))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=resolve_named_windows_expr(p, left, defs),
        right=resolve_named_windows_expr(p, right, defs),
      )
    Cast(expr~, target~) =>
      Cast(expr=resolve_named_windows_expr(p, expr, defs), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=resolve_named_windows_expr(p, expr, defs), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=resolve_named_windows_expr(p, expr, defs), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=resolve_named_windows_expr(p, expr, defs),
        other=resolve_named_windows_expr(p, other, defs),
        negated~,
      )
    Call(name~, args~, named~) =>
      Call(
        name~,
        args=args.map(fn(a) { resolve_named_windows_expr(p, a, defs) }),
        named=named.map(fn(entry) {
          let (field_name, value) = entry
          (field_name, resolve_named_windows_expr(p, value, defs))
        }),
      )
    Case(conditions~, results~, else_~) => {
      let resolved_else = match else_ {
        Some(value) => Some(resolve_named_windows_expr(p, value, defs))
        None => None
      }
      Case(
        conditions=conditions.map(fn(c) {
          resolve_named_windows_expr(p, c, defs)
        }),
        results=results.map(fn(r) { resolve_named_windows_expr(p, r, defs) }),
        else_=resolved_else,
      )
    }
    ListLiteral(elements~) =>
      ListLiteral(
        elements=elements.map(fn(e) { resolve_named_windows_expr(p, e, defs) }),
      )
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(fn(field) {
          let (name, value) = field
          (name, resolve_named_windows_expr(p, value, defs))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=resolve_named_windows_expr(p, expr, defs), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(
        operand=resolve_named_windows_expr(p, operand, defs),
        recursive~,
        max_depth~,
      )
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
      let resolved_arg = match arg {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_extra = match extra {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_filter = match filter {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_order : Array[OrderKey] = []
      for key in order_by {
        resolved_order.push({
          expr: resolve_named_windows_expr(p, key.expr, defs),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      Aggregate(
        func~,
        arg=resolved_arg,
        extra=resolved_extra,
        distinct~,
        filter=resolved_filter,
        order_by=resolved_order,
      )
    }
    ExportState(expr~) =>
      ExportState(expr=resolve_named_windows_expr(p, expr, defs))
    Window(
      func~,
      arg~,
      extra~,
      filter~,
      distinct~,
      aggregate_order_by~,
      partition_by~,
      order_by~,
      frame~,
      offset~,
      default_value~,
      window_ref~,
    ) => {
      let resolved_arg = match arg {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_extra = match extra {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_filter = match filter {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_offset = match offset {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_default = match default_value {
        Some(inner) => Some(resolve_named_windows_expr(p, inner, defs))
        None => None
      }
      let resolved_partition : Array[Expr] = []
      for inner in partition_by {
        resolved_partition.push(resolve_named_windows_expr(p, inner, defs))
      }
      let resolved_order : Array[OrderKey] = []
      for key in order_by {
        resolved_order.push({
          expr: resolve_named_windows_expr(p, key.expr, defs),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      let resolved_aggregate_order : Array[OrderKey] = []
      for key in aggregate_order_by {
        resolved_aggregate_order.push({
          expr: resolve_named_windows_expr(p, key.expr, defs),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      // The reference itself, if any, becomes the clauses it names. A bare `OVER w` takes the
      // definition as written; `OVER (w ...)` is a COPY and goes through the copying rules,
      // which is why the same resolution answers `cannot copy window "w" because it has a
      // frame clause` for one spelling and a value for the other.
      let (final_partition, final_order, final_frame) = match window_ref {
        None => (resolved_partition, resolved_order, frame)
        Some(named) =>
          match find_resolved_window(defs, named.name) {
            None => {
              p.fail(
                EngineError::parse_at(
                  "window \"" + named.name + "\" does not exist",
                  named.offset,
                ),
              )
              (resolved_partition, resolved_order, frame)
            }
            Some(def) =>
              if named.copy {
                copy_window_clauses(
                  p,
                  def,
                  resolved_partition,
                  resolved_order,
                  frame,
                  named.offset,
                )
              } else {
                (def.partition_by, def.order_by, def.frame)
              }
          }
      }
      Window(
        func~,
        arg=resolved_arg,
        extra=resolved_extra,
        filter=resolved_filter,
        distinct~,
        aggregate_order_by=resolved_aggregate_order,
        partition_by=final_partition,
        order_by=final_order,
        frame=final_frame,
        offset=resolved_offset,
        default_value=resolved_default,
        window_ref=None,
      )
    }
    Literal(..) | Column(..) | SequenceCall(..) => expr
  }
}

///|
fn parse_select_item(p : Parser) -> SelectItem {
  // `SELECT *COLUMNS(*)`: the unpack marker is only legal INSIDE a call's argument list. DuckDB
  // answers `Binder Error: *COLUMNS not allowed at the root level, use COLUMNS instead`, which is
  // what this raises rather than letting the `*` become a star with `COLUMNS` as its alias.
  if p.at_kind(Star) {
    match (p.peek_at(1).kind, p.peek_at(2).kind) {
      (Ident(word), LParen) =>
        if word.to_lower() == "columns" {
          p.fail(
            EngineError::Binder(
              message="*COLUMNS not allowed at the root level, use COLUMNS instead",
            ),
          )
          return Star
        }
      _ => ()
    }
  }
  if p.at_kind(Star) {
    ignore(p.bump())
    return parse_star_modifiers(p, None)
  }
  // `COLUMNS(lambda x: ...)` selects columns by a predicate over their names. It is a star
  // expression in DuckDB, so it expands through the same StarSpec path.
  if p.at_keyword("columns") && p.peek_at(1).kind == LParen {
    return parse_columns_star(p)
  }
  // A qualified star (`t.*`) is the same star expression limited to one FROM item's columns.
  // The qualifier can only be checked once the FROM clause is built, so it is carried as data and
  // expanded by the binder like every other star. The three-token lookahead is what tells
  // `t.*` apart from `t.col` and from `t` alone.
  match (p.peek().kind, p.peek_at(1).kind, p.peek_at(2).kind) {
    (Ident(qualifier), Dot, Star) => {
      ignore(p.bump())
      ignore(p.bump())
      ignore(p.bump())
      return parse_star_modifiers(p, Some(qualifier))
    }
    _ => ()
  }
  // `regexp_matches(*, 'pattern')` / `regexp_full_match(*, 'pattern')`: DuckDB's
  // star-expression-as-first-function-argument form. It selects the columns whose NAME the
  // function matches, exactly like `* ~ pattern` / `* SIMILAR TO pattern`, and yields the
  // selected columns' values. Only these two functions accept a star there in DuckDB (every
  // other `f(*)` is a binder error), so the shape is recognised by name rather than expanded
  // generically.
  match parse_regexp_star_item(p) {
    Some(item) => return item
    None => ()
  }
  // `label: expr` names the output column, which DuckDB accepts in a select list. Measured on
  // 2.0.1: `SELECT A:'a' || 'b'` is ONE column named A with the value 'ab', so the label
  // covers the whole expression to its right; `SELECT A:'a' AS x` is a syntax error there, so
  // no alias is parsed after the expression.
  match (p.peek().kind, p.peek_at(1).kind) {
    (Ident(name), Colon) => {
      ignore(p.bump())
      ignore(p.bump())
      let expr = parse_select_item_expr(p)
      return Item(expr~, as_name=Some(name))
    }
    _ => ()
  }
  let expr = parse_select_item_expr(p)
  let as_name = parse_optional_alias(p)
  Item(expr~, as_name~)
}

///|
/// A select item's expression, where `*COLUMNS(...)` unpack markers are accepted.
///
/// The flag is saved and restored so a marker inside a nested construct that is parsed with the
/// same Parser (a FROM-clause subquery body, a CTE body) does not inherit permission it cannot
/// use: only THIS select list is expanded.
fn parse_select_item_expr(p : Parser) -> Expr {
  let saved = p.unpack_star_ok.val
  p.unpack_star_ok.val = true
  let expr = parse_expr(p)
  p.unpack_star_ok.val = saved
  expr
}

///|
/// Whether the next tokens start a COLUMNS star expression at the front of a call argument:
/// `COLUMNS(...)` or `*COLUMNS(...)`.
///
/// The two-token lookahead is what keeps a column literally named `columns` working as an
/// argument; only the `(` makes it the star form.
fn at_columns_star_argument(p : Parser) -> Bool {
  if p.at_keyword("columns") && p.peek_at(1).kind == LParen {
    return true
  }
  if p.at_kind(Star) {
    return match p.peek_at(1).kind {
      Ident(word) => word.to_lower() == "columns" && p.peek_at(2).kind == LParen
      _ => false
    }
  }
  false
}

///|
fn parse_optional_alias(p : Parser) -> String? {
  if p.eat_keyword("as") {
    match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        Some(name)
      }
      _ => {
        p.fail(EngineError::parse_at("expected an alias name", p.peek().offset))
        None
      }
    }
  } else {
    match p.upper_keyword() {
      Some(word) =>
        if is_reserved_word(word) {
          None
        } else {
          match p.peek().kind {
            Ident(name) => {
              ignore(p.bump())
              Some(name)
            }
            _ => None
          }
        }
      None => None
    }
  }
}

///|
/// A star expression's alias, which may be a STRING literal: `* SIMILAR TO 'number(\d+)' AS
/// 'c\1'` names each expanded column through the pattern's capture groups.
///
/// Measured on 2.0.1: the string form is accepted for ANY star (`SELECT * AS 'x'` names the
/// selected column x), while only SIMILAR TO substitutes `\N`. The bare-identifier form keeps
/// the ordinary alias rules, including refusing a reserved word.
fn parse_star_alias(p : Parser) -> String? {
  if p.eat_keyword("as") {
    match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        Some(name)
      }
      String(text) => {
        ignore(p.bump())
        Some(text)
      }
      _ => {
        p.fail(EngineError::parse_at("expected an alias name", p.peek().offset))
        None
      }
    }
  } else {
    match p.upper_keyword() {
      Some(word) =>
        if is_reserved_word(word) {
          None
        } else {
          match p.peek().kind {
            Ident(name) => {
              ignore(p.bump())
              Some(name)
            }
            _ => None
          }
        }
      None => None
    }
  }
}

///|
/// Parse the FROM clause: a join chain per source, comma-separated.
///
/// `FROM a, b` is a CROSS JOIN: every combination of one row from each item, in this order. It
/// is recorded as one `CrossRef` node so both execution routes join the SAME list, and a parser
/// bug cannot make the plan and the reference path disagree about which sources are in scope.
///
/// JOIN binds TIGHTER than the comma, which is SQL's precedence: `FROM a, b JOIN c ON ...` is
/// `a` cross `(b JOIN c)`, not `(a, b)` joined to `c`. A JOIN is therefore its own node
/// inside the list, never folded into it.
fn parse_from(p : Parser) -> FromSource {
  let first = parse_join_chain(p)
  if p.at_kind(Comma) {
    let items : Array[FromSource] = [first]
    while !p.failed() && p.eat_kind(Comma) {
      items.push(parse_join_chain(p))
    }
    CrossRef(items~)
  } else {
    first
  }
}

///|
/// One FROM source with every JOIN clause that follows it, applied left to right.
///
/// SQL joins associate to the left, so the chain is kept flat: `a JOIN b JOIN c` is
/// `(a JOIN b) JOIN c`, and the flat list IS that order rather than something the planner has
/// to reconstruct from nesting.
fn parse_join_chain(p : Parser) -> FromSource {
  let base = parse_from_item(p)
  // `USING SAMPLE ...` is DuckDB's table-sampling clause. It is refused by name here, before
  // the join loop, because the generic FROM-item path would otherwise reach the enclosing
  // `)` with the clause still unread and report `expected )` -- a parse bucket that hid a
  // real, measured gap. The sampling result is a function of DuckDB's PRNG and reservoir
  // layout (the corpus file pins values after `setseed(0.42)` and says itself that they
  // depend on the vector size), so answering with a different generator would answer a
  // different question rather than an approximate one.
  if !p.failed() &&
    p.at_keyword("using") &&
    (match p.peek_at(1).kind {
      Ident(word) => word.to_lower() == "sample"
      _ => false
    }) {
    p.fail(
      EngineError::NotSupported(
        feature="USING SAMPLE",
        detail="a sample is a function of DuckDB's random generator and of its reservoir layout (the upstream file pins values after `setseed(0.42)` and states that they depend on the vector size); this engine has no compatible PRNG, so returning any sample would answer a different question",
      ),
    )
  }
  let clauses : Array[JoinClause] = []
  while !p.failed() && p.at_join_start() {
    clauses.push(parse_join_clause(p))
  }
  if clauses.length() == 0 {
    base
  } else {
    JoinRef(base~, clauses~)
  }
}

///|
/// Whether the next token begins a JOIN clause.
///
/// `OUTER` on its own cannot start one — it always follows LEFT / RIGHT / FULL — but treating
/// it as a start only turns an already-invalid query into a parse error at the missing `JOIN`,
/// which is the same rejection a query that spells `FROM a OUTER b` deserves.
fn Parser::at_join_start(self : Parser) -> Bool {
  match self.upper_keyword() {
    Some(word) => is_join_word(word)
    None => false
  }
}

///|
/// Parse one JOIN clause: the operator, the right-hand source, and at most one of `ON` / `USING`.
fn parse_join_clause(p : Parser) -> JoinClause {
  let mut natural = false
  if p.eat_keyword("natural") {
    natural = true
  }
  let mut kind = JoinInner
  match p.upper_keyword() {
    Some(word) =>
      if word == "inner" {
        ignore(p.bump())
      } else if word == "left" {
        ignore(p.bump())
        ignore(p.eat_keyword("outer"))
        kind = JoinLeft
      } else if word == "right" {
        ignore(p.bump())
        ignore(p.eat_keyword("outer"))
        kind = JoinRight
      } else if word == "full" {
        ignore(p.bump())
        ignore(p.eat_keyword("outer"))
        kind = JoinFull
      } else if word == "cross" {
        ignore(p.bump())
        kind = JoinCross
      } else if word == "positional" {
        ignore(p.bump())
        kind = JoinPositional
      } else if word == "semi" || word == "anti" || word == "asof" {
        // Real DuckDB operators with row rules none of the implemented kinds produces: SEMI
        // projects only the left side, ANTI its complement, and ASOF takes the nearest match on
        // an inequality. Refusing by name keeps them a task instead of a silently wrong inner
        // join, which is what mapping them onto JoinInner would be.
        p.fail(
          EngineError::NotSupported(
            feature="JOIN: " + word.to_upper(),
            detail="SEMI, ANTI and ASOF joins have their own row rules (a projected side, or a nearest match on an inequality); this engine implements INNER, LEFT, RIGHT, FULL, CROSS and POSITIONAL joins",
          ),
        )
      }
    None => ()
  }
  p.expect_keyword("join")
  let right = parse_from_item(p)
  let using_columns : Array[String] = []
  let mut condition : Expr? = None
  if p.eat_keyword("using") {
    p.expect_kind(LParen, "(")
    let mut first_column = true
    while !p.failed() && !p.at_kind(RParen) {
      if !first_column {
        if !p.eat_kind(Comma) {
          break
        }
      }
      first_column = false
      match p.peek().kind {
        Ident(name) => {
          ignore(p.bump())
          using_columns.push(name)
        }
        _ =>
          p.fail(
            EngineError::parse_at("expected a column name", p.peek().offset),
          )
      }
    }
    p.expect_kind(RParen, ")")
  } else if p.eat_keyword("on") {
    condition = Some(parse_expr(p))
  }
  // NATURAL, CROSS and POSITIONAL joins have no written condition: their rows are decided
  // without one. Accepting an ON there would mean silently ignoring it, which is a wrong answer.
  if natural && (condition is Some(_) || using_columns.length() > 0) {
    p.fail(
      EngineError::Binder(
        message="NATURAL JOIN cannot have an ON or USING clause",
      ),
    )
  }
  if (kind == JoinCross || kind == JoinPositional) &&
    (condition is Some(_) || using_columns.length() > 0) {
    p.fail(
      EngineError::Binder(
        message="CROSS and POSITIONAL joins cannot have an ON or USING clause",
      ),
    )
  }
  { kind, natural, using_columns, condition, right, }
}

///|

///|
/// Skip `OR REPLACE`, `TEMP` and `TEMPORARY` after `CREATE` and report the index of the object
/// kind that follows.
///
/// `CREATE MACRO` is the reason: it is the one CREATE that writes modifiers, and looking at a
/// fixed offset would report `CREATE OR REPLACE MACRO` as `expected TABLE`.
fn Parser::skip_create_modifiers(self : Parser) -> Int32? {
  let mut index = 1
  if self.at_keyword_at(index, "or") {
    if self.at_keyword_at(index + 1, "replace") {
      index = index + 2
    }
  }
  if self.at_keyword_at(index, "temp") || self.at_keyword_at(index, "temporary") {
    index = index + 1
  }
  Some(index)
}

///|
/// `CREATE [OR REPLACE] TYPE <name> AS ENUM (...)` and `CREATE [OR REPLACE] TYPE <name> AS
/// <non-ENUM type>` (DuckDB's ALIAS type), plus the by-name refusal of `CREATE DOMAIN`.
///
/// An alias is its base type: the oracle reports the base type from `typeof` and casts to the
/// alias with the base type's rules, so the base is resolved here and the executor records the
/// name for name resolution. `CREATE DOMAIN` adds constraints and its own cast rules, which are
/// not modelled, so it stays refused rather than created as an alias that would answer
/// differently.
fn parse_create_type(p : Parser, is_domain : Bool) -> Statement {
  p.expect_keyword("create")
  let mut or_replace = false
  if p.at_keyword("or") {
    ignore(p.bump())
    p.expect_keyword("replace")
    or_replace = true
  }
  if p.at_keyword("temp") || p.at_keyword("temporary") {
    ignore(p.bump())
  }
  ignore(p.bump()) // TYPE or DOMAIN
  let name = match p.peek().kind {
    Ident(text) => {
      ignore(p.bump())
      text
    }
    _ => {
      p.fail(EngineError::parse_at("expected a type name", p.peek().offset))
      ""
    }
  }
  if is_domain {
    p.fail(
      EngineError::NotSupported(
        feature="CREATE DOMAIN",
        detail="a domain adds constraints and its own cast rules; only CREATE TYPE ... AS ENUM is implemented",
      ),
    )
    return CreateEnum(name~, labels=[], or_replace~)
  }
  if !p.eat_keyword("as") {
    p.fail(EngineError::parse_at("expected AS", p.peek().offset))
    return CreateEnum(name~, labels=[], or_replace~)
  }
  if !p.at_keyword("enum") {
    // The base type is parsed with the ordinary type grammar, so an alias of a list, a struct or
    // another alias resolves exactly as a column declaration would. Whether the NAME is free is a
    // catalog question and is judged by the executor.
    let base = parse_type(p)
    return CreateTypeAlias(name~, base~, or_replace~)
  }
  p.expect_keyword("enum")
  let labels = parse_enum_labels(p)
  CreateEnum(name~, labels~, or_replace~)
}

///|
/// `CREATE [OR REPLACE] [TEMP] MACRO <name>[(<params>)] AS [TABLE] <body>.
///
/// The body is recorded as its own source TEXT rather than as a parsed node, which is what makes
/// macro expansion exact: the body is re-read with the argument expressions substituted into
/// the parameter positions, so a parameter written inside a subquery -- `AS (SELECT f(x))` --
/// is substituted by the same rule as one written in the top-level expression. The parse here
/// is still performed, so a body this grammar cannot read is reported at the CREATE (with the
/// statement's own offsets) instead of at the first reference.
fn parse_create_macro(p : Parser) -> Statement {
  p.expect_keyword("create")
  let mut or_replace = false
  if p.at_keyword("or") {
    ignore(p.bump())
    p.expect_keyword("replace")
    or_replace = true
  }
  if p.at_keyword("temp") || p.at_keyword("temporary") {
    ignore(p.bump())
  }
  p.expect_keyword("macro")
  let name = match p.peek().kind {
    Ident(word) => {
      ignore(p.bump())
      word
    }
    _ => {
      p.fail(EngineError::parse_at("expected a macro name", p.peek().offset))
      ""
    }
  }
  let params : Array[String] = []
  if p.at_kind(LParen) {
    ignore(p.bump())
    while !p.failed() && !p.at_kind(RParen) {
      match p.peek().kind {
        Ident(parameter) => {
          ignore(p.bump())
          params.push(parameter)
        }
        _ =>
          p.fail(
            EngineError::parse_at(
              "expected a macro parameter name",
              p.peek().offset,
            ),
          )
      }
      if !p.eat_kind(Comma) {
        break
      }
    }
    p.expect_kind(RParen, ")")
  }
  p.expect_keyword("as")
  let is_table = p.eat_keyword("table")
  let start = p.peek().offset
  if is_table {
    ignore(parse_query(p))
  } else {
    ignore(parse_expr(p))
  }
  let end = p.peek().offset
  let body = slice_chars(p.chars, start, end)
  CreateMacro(name~, params~, body~, is_table~, or_replace~)
}

///|
/// The enclosing WITH list as re-parsable TEXT, in scope order, for a scalar subquery's body to
/// be re-parsed with. `None` when one entry is a recursive CTE, whose body text is not a
/// standalone definition.
fn Parser::scalar_subquery_ctes(
  self : Parser,
) -> Array[(String, Array[String], String)]? {
  let out : Array[(String, Array[String], String)] = []
  for entry in self.ctes {
    let (name, _body, columns, text) = entry
    match text {
      Some(body_text) => out.push((name, columns, body_text))
      None => return None
    }
  }
  Some(out)
}

///|
/// The CTE in scope with this name, innermost first, with the column names it declares.
fn Parser::cte_body(
  self : Parser,
  name : String,
) -> (SelectStmt, Array[String])? {
  let mut index = self.ctes.length() - 1
  while index >= 0 {
    let (candidate, body, columns, _text) = self.ctes[index]
    if candidate.to_lower() == name.to_lower() {
      return Some((body, columns))
    }
    index = index - 1
  }
  None
}

///|
/// Whether a word can spell a join: the operator itself, a join type, or `OUTER`.
/// Whether `name` is the CTE whose own body is being parsed (a `WITH RECURSIVE` body).
fn Parser::in_recursive_scope(self : Parser, name : String) -> Bool {
  let lower = name.to_lower()
  for candidate in self.recursive_scope {
    if candidate.to_lower() == lower {
      return true
    }
  }
  false
}

///|
/// Whether a word can spell a join: the operator itself, a join type, or `OUTER`.
fn is_join_word(word : String) -> Bool {
  match word {
    "join"
    | "inner"
    | "left"
    | "right"
    | "full"
    | "outer"
    | "cross"
    | "natural"
    | "semi"
    | "anti"
    | "asof"
    | "positional" => true
    _ => false
  }
}

///|
/// An alias in FROM position, which must not swallow a join keyword.
///
/// `FROM t FULL OUTER JOIN u` is the reason: without this guard the alias parser takes `FULL`
/// as the table alias and `OUTER` is then reported as trailing input, which is exactly the kind
/// of misattribution the by-name refusals exist to remove. Rejecting a join word as an alias can
/// only lose an alias literally spelled `left` / `full`, which no query in the corpus writes.
fn parse_from_alias(p : Parser) -> String? {
  if p.at_keyword("as") {
    return parse_optional_alias(p)
  }
  match p.upper_keyword() {
    Some(word) =>
      if is_join_word(word) {
        None
      } else {
        parse_optional_alias(p)
      }
    None => None
  }
}

///|
/// The query a `DESCRIBE` names: `DESCRIBE SELECT ...`, `DESCRIBE VALUES ...` or
/// `DESCRIBE (SELECT ...)`.
///
/// Only a query is implemented. DuckDB also accepts `DESCRIBE <table>` / `DESCRIBE <view>`,
/// whose rows report catalogue details (the key/default/extra columns and per-column
/// nullability) that this engine does not model; that form is refused by name here instead of
/// parsing the table as if it were a query.
fn parse_describe_query(p : Parser) -> SelectStmt {
  p.expect_keyword("describe")
  if p.at_keyword("select") ||
    p.at_keyword("with") ||
    p.at_keyword("values") ||
    p.at_kind(LParen) {
    parse_query(p)
  } else {
    p.fail(
      EngineError::NotSupported(
        feature="DESCRIBE of a table or view",
        detail="only DESCRIBE of a query is implemented; describing a table reports catalogue key/default/extra details this engine does not model",
      ),
    )
    empty_select()
  }
}

///|
/// Whether a FROM source's parentheses enclose a QUERY, judging by the first token after any
/// run of opening parentheses.
///
/// A parenthesised query operand (`(SELECT ...) UNION ...`) begins with a query keyword, while
/// a parenthesised table reference (`(t)`, `((t))`) begins with an identifier. The distinction
/// matters because only the first is a derived table; the second keeps its named refusal.
fn parenthesised_query_ahead(p : Parser) -> Bool {
  let mut ahead = 0
  while p.peek_at(ahead).kind == LParen {
    ahead = ahead + 1
  }
  match p.peek_at(ahead).kind {
    Ident(word) =>
      match word.to_lower() {
        "select" | "with" | "values" => true
        _ => false
      }
    _ => false
  }
}

///|
/// Whether the parenthesised query at the cursor begins with `VALUES`, after however many
/// redundant parentheses.
///
/// `INSERT ... BY NAME` accepts a SELECT body but not a VALUES body (both DuckDB's grammar and
/// its Binder distinguish the two: `INSERT INTO t BY NAME (VALUES (1, 2))` is "INSERT BY NAME can
/// only be used when inserting from a SELECT statement"), and this engine parses a VALUES body
/// into the same `SelectStmt` shape, so the distinction has to be read off the tokens here.
fn parenthesised_values_ahead(p : Parser) -> Bool {
  let mut ahead = 0
  while p.peek_at(ahead).kind == LParen {
    ahead = ahead + 1
  }
  match p.peek_at(ahead).kind {
    Ident(word) => word.to_lower() == "values"
    _ => false
  }
}

///|
/// Parse ONE FROM source. `parse_from` owns the comma list around it.
fn parse_from_item(p : Parser) -> FromSource {
  if p.at_keyword("lateral") {
    // A LATERAL source is correlated by definition: each of its rows may read the sources to its
    // left. This engine materialises every FROM item and has no per-outer-row execution, so there
    // is no honest implementation. Refuse by name instead of parsing it as an ordinary join.
    p.fail(
      EngineError::NotSupported(
        feature="LATERAL",
        detail="correlated FROM sources are not supported; a derived table cannot reference another source",
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  if p.eat_keyword("values") {
    let rows = parse_values_body(p)
    let as_name = parse_from_alias(p)
    let column_names = parse_optional_column_list(p)
    ValuesRef(rows~, as_name~, column_names~)
  } else if p.at_kind(LParen) {
    // Parenthesised source: `( VALUES ... )` or a derived table `( SELECT ... )`.
    ignore(p.bump())
    if p.at_keyword("values") {
      ignore(p.bump())
      let rows = parse_values_body(p)
      p.expect_kind(RParen, ")")
      let as_name = parse_from_alias(p)
      let column_names = parse_optional_column_list(p)
      ValuesRef(rows~, as_name~, column_names~)
    } else if p.at_keyword("select") {
      let query = parse_select(p)
      p.expect_kind(RParen, ")")
      let as_name = parse_from_alias(p)
      let column_names = parse_optional_column_list(p)
      SubqueryRef(query~, as_name~, column_names~)
    } else if p.at_keyword("with") {
      // A derived table may open with its own CTE list. The scope is restored by parse_with_query.
      let query = parse_with_query(p)
      p.expect_kind(RParen, ")")
      let as_name = parse_from_alias(p)
      let column_names = parse_optional_column_list(p)
      SubqueryRef(query~, as_name~, column_names~)
    } else if p.at_keyword("describe") {
      // `FROM (DESCRIBE SELECT ...)`: the DESCRIBE relation is a query's own schema, so the
      // SELECT body is carried and the schema is read where the source is built. Only a query
      // is implemented; `DESCRIBE <table>` reports catalogue details this engine has no
      // definition of, so it is refused by name inside parse_describe_query.
      let query = parse_describe_query(p)
      p.expect_kind(RParen, ")")
      let as_name = parse_from_alias(p)
      let column_names = parse_optional_column_list(p)
      DescribeRef(query~, as_name~, column_names~)
    } else if p.at_keyword("summarize") {
      // `FROM (SUMMARIZE ...)`: DuckDB's per-column statistics relation as a source. The body is
      // parsed where the keyword is still current, exactly like DESCRIBE above, and the branch
      // consumes the closing parenthesis the same way.
      let query = parse_summarize_query(p)
      p.expect_kind(RParen, ")")
      let as_name = parse_from_alias(p)
      let column_names = parse_optional_column_list(p)
      SummarizeRef(query~, as_name~, column_names~)
    } else if p.at_kind(LParen) && parenthesised_query_ahead(p) {
      // A parenthesised QUERY EXPRESSION: `((SELECT ...) INTERSECT ALL SELECT ...)`. The body
      // starts with another parenthesis, so the first non-parenthesis token decides whether it
      // is a query; a parenthesised table reference (`FROM ((t))`) is not one and keeps the
      // named refusal below.
      let query = parse_select(p)
      p.expect_kind(RParen, ")")
      let as_name = parse_from_alias(p)
      let column_names = parse_optional_column_list(p)
      SubqueryRef(query~, as_name~, column_names~)
    } else {
      // Redundant parentheses around a source, a table in parentheses, or a malformed query.
      // None of those is a derived table, so each is refused by name rather than guessed at.
      p.fail(
        EngineError::NotSupported(
          feature="parenthesised FROM source",
          detail="FROM accepts (VALUES ...), (SELECT ...) and a parenthesised query expression; a parenthesised table reference is not a derived table",
        ),
      )
      ValuesRef(rows=[], as_name=None, column_names=[])
    }
  } else {
    match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        if p.at_kind(Dot) {
          let path = parse_qualified_table_parts(p, name)
          let qualified = path.join(".")
          if p.at_kind(LParen) {
            p.fail(
              EngineError::NotSupported(
                feature="qualified table function",
                detail="table functions must be unqualified",
              ),
            )
            TableRef(name=qualified, path~, as_name=None)
          } else {
            let as_name = parse_from_alias(p)
            TableRef(name=qualified, path~, as_name~)
          }
          // A recursive CTE's own body is the one place its name is visible inside its own
          // definition. The reference stays a marker: substituting the body into itself would
          // expand forever, and the executor is what binds it to the working table.
        } else if p.in_recursive_scope(name) {
          p.recursive_refs = p.recursive_refs + 1
          let as_name = parse_from_alias(p)
          let column_names = parse_optional_column_list(p)
          RecursiveStepRef(name~, as_name~, column_names~)
        } else {
          match p.cte_body(name) {
            // A CTE shadows a table of the same name, which is DuckDB's resolution order. Its own
            // column list renames the body's output; a column list on the reference renames it too.
            Some((body, cte_columns)) => {
              p.cte_refs = p.cte_refs + 1
              let as_name = parse_from_alias(p)
              let own = parse_optional_column_list(p)
              let column_names = if own.length() > 0 {
                own
              } else {
                cte_columns
              }
              SubqueryRef(query=body, as_name~, column_names~)
            }
            None =>
              // `range(n)` / `range(start, stop[, step])` is desugared into a VALUES source with one
              // column. Upstream's files use it inside CREATE TABLE AS SELECT and INSERT ... SELECT,
              // where a setup step failing makes the harness skip every remaining step in the file.
              if p.at_kind(LParen) {
                if name.to_lower() == "range" {
                  parse_range_ref(p)
                } else if name.to_lower() == "generate_series" {
                  parse_generate_series_ref(p)
                } else {
                  // Every other table function in FROM position. `UNNEST`, `generate_series`,
                  // `test_all_types()` and the rest are real FROM sources with their own row shapes,
                  // not tables, so leaving the parenthesis as trailing input would report one missing
                  // feature as a dozen unrelated syntax errors. The CALL is parsed here and the
                  // row producer is decided in the planner, where a function this engine cannot
                  // reproduce exactly is refused by name.
                  parse_table_fn_ref(p, name)
                }
              } else {
                let as_name = parse_from_alias(p)
                TableRef(name~, path=[name], as_name~)
              }
          }
        }
      }
      _ => {
        p.fail(
          EngineError::parse_at(
            "expected a table name or VALUES",
            p.peek().offset,
          ),
        )
        TableRef(name="", path=[], as_name=None)
      }
    }
  }
}

///|
fn parse_optional_column_list(p : Parser) -> Array[String] {
  let names : Array[String] = []
  if !p.at_kind(LParen) {
    return names
  }
  ignore(p.bump())
  while !p.failed() {
    match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        names.push(name)
      }
      _ =>
        p.fail(EngineError::parse_at("expected a column name", p.peek().offset))
    }
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  names
}

///|
fn parse_values_statement(p : Parser) -> Array[Array[Expr]] {
  p.expect_keyword("values")
  parse_values_body(p)
}

///|
fn parse_values_body(p : Parser) -> Array[Array[Expr]] {
  let rows : Array[Array[Expr]] = []
  rows.push(parse_value_row(p))
  while !p.failed() && p.eat_kind(Comma) {
    // DuckDB accepts a trailing comma after the last row of a VALUES list. Without this the
    // comma asked for another row and the report was `expected (`, which is not what the
    // statement says.
    match p.peek().kind {
      RParen | Semicolon | Eof => break
      _ => ()
    }
    rows.push(parse_value_row(p))
  }
  rows
}

///|
fn parse_value_row(p : Parser) -> Array[Expr] {
  let row : Array[Expr] = []
  p.expect_kind(LParen, "(")
  while !p.failed() && !p.at_kind(RParen) {
    row.push(parse_expr(p))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  row
}

///|
fn at_table_level_constraint_start(p : Parser) -> Bool {
  if (p.at_keyword("unique") || p.at_keyword("check")) &&
    p.peek_at(1).kind == LParen {
    return true
  }
  if p.at_keyword("primary") || p.at_keyword("foreign") {
    match p.peek_at(1).kind {
      Ident(w) => if w.to_lower() == "key" { return true }
      _ => ()
    }
  }
  if p.at_keyword("constraint") {
    match (p.peek_at(1).kind, p.peek_at(2).kind) {
      (Ident(_), Ident(w)) =>
        match w.to_lower() {
          "unique" | "primary" | "check" | "foreign" => return true
          _ => ()
        }
      _ => ()
    }
  }
  false
}

///|
/// `CREATE [UNIQUE] INDEX [IF NOT EXISTS] <name> ON <table> [(<expr>, ...)]`.
///
/// An index is a physical access path: it changes no query's rows, only how they are found, and
/// this engine has no access paths to build. The statement is therefore parsed and validated
/// (`hash(s)` and other expressions are parsed, the table is resolved by the executor) and
/// records nothing, the same rule the in-memory CHECKPOINT follows. A UNIQUE index WOULD change
/// which rows are accepted, so that form is refused by name instead of being accepted as a no-op.
fn parse_create_index(p : Parser) -> Statement {
  p.expect_keyword("create")
  let is_unique = p.eat_keyword("unique")
  p.expect_keyword("index")
  let if_not_exists = if p.eat_keyword("if") {
    p.expect_keyword("not")
    p.expect_keyword("exists")
    true
  } else {
    false
  }
  let name = match p.peek().kind {
    Ident(word) => {
      ignore(p.bump())
      word
    }
    _ => {
      p.fail(EngineError::parse_at("expected an index name", p.peek().offset))
      ""
    }
  }
  if is_unique {
    p.fail(
      EngineError::NotSupported(
        feature="CREATE UNIQUE INDEX",
        detail="a unique index changes which rows are accepted, so it cannot be a no-op here; only a plain index is implemented",
      ),
    )
    return CreateIndex(name~, table="", path=[], columns=[], if_not_exists~)
  }
  p.expect_keyword("on")
  let (table, path) = parse_statement_table_parts(p)
  let columns : Array[Expr] = []
  if p.eat_kind(LParen) {
    if !p.at_kind(RParen) {
      columns.push(parse_expr(p))
      while p.eat_kind(Comma) {
        columns.push(parse_expr(p))
      }
    }
    p.expect_kind(RParen, ")")
  }
  CreateIndex(name~, table~, path~, columns~, if_not_exists~)
}

///|
fn parse_create_table(p : Parser) -> Statement {
  p.expect_keyword("create")
  // CREATE OR REPLACE TABLE replaces an existing table. The flag is carried to execution
  // rather than acted on here: parsing must not mutate the catalog.
  let or_replace = if p.eat_keyword("or") {
    p.expect_keyword("replace")
    true
  } else {
    false
  }
  // `CREATE TEMP TABLE` is the session-schema sibling of the persistent table. Which schema the
  // name lives in is a catalog fact, so the flag travels with the statement.
  let temp = if p.eat_keyword("temp") {
    true
  } else {
    p.eat_keyword("temporary")
  }
  p.expect_keyword("table")
  let if_not_exists = p.eat_keyword("if")
  if if_not_exists {
    p.expect_keyword("not")
    p.expect_keyword("exists")
  }
  if or_replace && if_not_exists {
    p.fail(
      EngineError::NotSupported(
        feature="CREATE OR REPLACE TABLE IF NOT EXISTS",
        detail="OR REPLACE and IF NOT EXISTS contradict each other; use one",
      ),
    )
  }
  let name = match p.peek().kind {
    Ident(n) => {
      ignore(p.bump())
      n
    }
    _ => {
      p.fail(EngineError::parse_at("expected a table name", p.peek().offset))
      ""
    }
  }
  // `CREATE TABLE name AS SELECT ...` derives its schema from the query. Upstream's files open
  // with exactly this statement, and without it the harness skips the rest of the file.
  let is_as = match p.peek().kind {
    Ident(word) => word.to_lower() == "as"
    _ => false
  }
  if is_as {
    ignore(p.bump())
    let query = parse_select(p)
    // A collation belongs to the VALUE's type in DuckDB, so `CREATE TABLE ... AS SELECT s
    // COLLATE NOCASE ...` stores a VARCHAR column whose comparisons, DISTINCT and HASH all use
    // that collation while a plain projection still answers the original text. This catalog
    // records the name beside the column (see `Table::collations`); the column's LogicalType
    // stays VARCHAR. A query over such a table refuses BY NAME until the collation is applied to
    // every operator that depends on it, rather than answering with the binary rule.
    let collations : Array[String?] = []
    for item in query.items {
      match item {
        Item(expr~, ..) =>
          collations.push(
            match collation_top(expr) {
              Some((_, collation)) => Some(collation)
              None => (None : String?)
            },
          )
        _ => collations.push((None : String?))
      }
    }
    return CreateTableAs(name~, query~, or_replace~, temp~, collations~)
  }
  let columns : Array[(String, LogicalType)] = []
  let column_collations : Array[String?] = []
  let generated : Array[(Int32, Expr)] = []
  let defaults : Array[(Int32, Expr)] = []
  let constraints : Array[ColumnConstraint] = []
  p.expect_kind(LParen, "(")
  while !p.failed() && !p.at_kind(RParen) {
    // A table-level constraint starts with a keyword where the next column's NAME would be.
    // Catching it before the name is read keeps it from being parsed as a column named
    // `UNIQUE` whose type is missing, which is not what the statement wrote.
    if at_table_level_constraint_start(p) {
      p.fail(
        EngineError::NotSupported(
          feature="table-level constraint in CREATE TABLE",
          detail="a table-level UNIQUE/PRIMARY KEY/CHECK/FOREIGN KEY constraint applies to a column set or an expression; this engine records only the column-level NOT NULL and UNIQUE forms",
        ),
      )
      break
    }
    let column_name = match p.peek().kind {
      Ident(n) => {
        ignore(p.bump())
        n
      }
      _ => {
        p.fail(EngineError::parse_at("expected a column name", p.peek().offset))
        ""
      }
    }
    // `col AS (expr)` is a generated column: its value is computed from the row on every read
    // and cannot be inserted. The expression is kept as PARSED (the catalog has no rows yet,
    // and DuckDB binds it against the table's own schema), so the column's type is UNKNOWN here
    // and is replaced with the bound expression's type when the statement executes.
    let mut generated_type_unknown = false
    let mut column_collation : String? = None
    let t = if p.at_keyword("as") {
      ignore(p.bump())
      p.expect_kind(LParen, "(")
      let expression = parse_expr(p)
      p.expect_kind(RParen, ")")
      generated.push((columns.length(), expression))
      generated_type_unknown = true
      LogicalType::Unknown
    } else {
      parse_type(p)
    }
    // `VARCHAR COLLATE NOCASE` in a column definition makes the collation a property of the
    // stored type: it changes every later comparison, grouping, ordering and hash of that
    // column. The name is recorded beside the column (`Table::collations`); the type stays
    // VARCHAR, and a query that does not consult the collation refuses by name instead of
    // answering with the binary rule.
    if !generated_type_unknown && p.at_keyword("collate") {
      ignore(p.bump())
      match p.peek().kind {
        Ident(collation) => {
          ignore(p.bump())
          column_collation = Some(collation)
        }
        _ =>
          p.fail(
            EngineError::parse_at("expected a collation name", p.peek().offset),
          )
      }
    }
    // Column constraints. NOT NULL and UNIQUE are recorded on the column and enforced by the
    // executor; `NULL` is DuckDB's explicit spelling of the default (nullable), so it is eaten
    // and records nothing. Anything else is refused by name here instead of being read as the
    // start of the next column, which would produce a confusing "expected )".
    while !p.failed() {
      if p.at_keyword("not") &&
        (match p.peek_at(1).kind {
          Ident(word) => word.to_lower() == "null"
          _ => false
        }) {
        ignore(p.bump())
        ignore(p.bump())
        constraints.push({ column: column_name, kind: NotNull, })
      } else if p.at_keyword("unique") {
        ignore(p.bump())
        constraints.push({ column: column_name, kind: Unique, })
      } else if p.at_keyword("primary") {
        // `PRIMARY KEY` at COLUMN level: one column, NOT NULL plus UNIQUE. The KEY word is NOT
        // optional (measured on 2.0.1: `CREATE TABLE x (a INTEGER PRIMARY)` is a syntax error),
        // so it is required here. A table-level `PRIMARY KEY (a, b)` names a column SET; it is
        // caught before the column name is read and stays refused by name.
        ignore(p.bump())
        p.expect_keyword("key")
        constraints.push({ column: column_name, kind: PrimaryKey, })
      } else if p.at_keyword("null") {
        ignore(p.bump())
      } else if p.at_keyword("default") ||
        p.at_keyword("check") ||
        p.at_keyword("references") ||
        p.at_keyword("constraint") {
        if p.at_keyword("default") {
          // A column DEFAULT: kept as PARSED here (like a generated column) because the catalog has
          // no rows yet; the executor binds it against the table's schema and requires a constant.
          ignore(p.bump())
          let expression = parse_expr(p)
          defaults.push((columns.length(), expression))
        } else {
          let word = p.upper_keyword().unwrap_or("")
          p.fail(
            EngineError::NotSupported(
              feature="column constraint: " + word.to_upper(),
              detail="only the column-level NOT NULL and UNIQUE constraints are implemented; this constraint is not recorded, and accepting it without honouring it would answer a different question",
            ),
          )
          break
        }
      } else {
        break
      }
    }
    columns.push((column_name, t))
    column_collations.push(column_collation)
    if !p.eat_kind(Comma) {
      break
    }
  }
  // A table-level constraint names a column SET or an expression, not one column. The corpus
  // writes only column-level NOT NULL/UNIQUE, so the other forms are named rather than misread
  // as a malformed column list.
  if at_table_level_constraint_start(p) {
    p.fail(
      EngineError::NotSupported(
        feature="table-level constraint in CREATE TABLE",
        detail="a table-level UNIQUE/PRIMARY KEY/CHECK/FOREIGN KEY constraint applies to a column set or an expression; this engine records only the column-level NOT NULL and UNIQUE forms",
      ),
    )
  }
  p.expect_kind(RParen, ")")
  CreateTable(
    name~,
    columns~,
    collations=column_collations,
    generated~,
    defaults~,
    constraints~,
    if_not_exists~,
    or_replace~,
    temp~,
  )
}

///|
/// `CREATE [OR REPLACE] [TEMP] VIEW <name>[(<columns>)] AS <query>`.
///
/// The body is any query expression (`SELECT`, `VALUES` or `WITH ... SELECT`) and is kept as
/// parsed. `IF NOT EXISTS` is part of duckdb's grammar for views: measured on 2.0.1 it succeeds
/// and leaves the existing view alone, while `OR REPLACE ... IF NOT EXISTS` is rejected by the
/// parser rather than resolved.
fn parse_create_view(p : Parser) -> Statement {
  p.expect_keyword("create")
  let or_replace = if p.eat_keyword("or") {
    p.expect_keyword("replace")
    true
  } else {
    false
  }
  let temp = if p.eat_keyword("temp") {
    true
  } else {
    p.eat_keyword("temporary")
  }
  p.expect_keyword("view")
  let if_not_exists = p.eat_keyword("if")
  if if_not_exists {
    p.expect_keyword("not")
    p.expect_keyword("exists")
  }
  if or_replace && if_not_exists {
    p.fail(
      EngineError::parse_at(
        "cannot specify both OR REPLACE and IF NOT EXISTS within one create statement",
        p.peek().offset,
      ),
    )
  }
  let name = match p.peek().kind {
    Ident(n) => {
      ignore(p.bump())
      n
    }
    _ => {
      p.fail(EngineError::parse_at("expected a view name", p.peek().offset))
      ""
    }
  }
  // `CREATE VIEW v()` is a syntax error in DuckDB (measured on 2.0.1), so the column list
  // parser reports the empty list instead of treating it as "no aliases".
  let columns = parse_optional_column_list(p)
  p.expect_keyword("as")
  let query_start = p.peek().offset
  let query = parse_query(p)
  let query_end = p.peek().offset
  let query_sql = slice_chars(p.chars, query_start, query_end).trim().to_owned()
  CreateView(
    name~,
    columns~,
    query~,
    query_sql~,
    or_replace~,
    if_not_exists~,
    temp~,
  )
}

///|
/// Parse `CREATE [TEMP|TEMPORARY] SEQUENCE name [START [WITH] n]`.
///
/// START is the one option measured and implemented: on 2.0.1 `CREATE SEQUENCE s START 5` makes
/// the first `nextval('s')` answer 5 (and `START WITH 5` is the same statement), the default is 1,
/// and a value below the default MINVALUE of 1 is DuckDB's Parser Error "START value (n) cannot be
/// less than MINVALUE (1)". Every other option is refused explicitly rather than parsed and
/// dropped: a sequence that silently starts at 1 when the statement asked for 10 would be a
/// plausible number with no basis, and INCREMENT BY, MINVALUE/MAXVALUE, CYCLE and CACHE each
/// change the values `nextval` answers.
fn parse_create_sequence(p : Parser) -> Statement {
  p.expect_keyword("create")
  let temp = if p.eat_keyword("temp") {
    true
  } else {
    p.eat_keyword("temporary")
  }
  p.expect_keyword("sequence")
  let name = match p.peek().kind {
    Ident(n) => {
      ignore(p.bump())
      n
    }
    _ => {
      p.fail(EngineError::parse_at("expected a sequence name", p.peek().offset))
      ""
    }
  }
  let mut start = 1L
  let mut seen_start = false
  while !p.failed() && !p.at_eof() && !p.at_kind(Semicolon) {
    if p.eat_keyword("start") {
      if seen_start {
        // Measured on 2.0.1: a second START is the Parser Error "Start should be passed at most
        // once", not "last one wins".
        p.fail(
          EngineError::parse_at(
            "Start should be passed at most once",
            p.peek().offset,
          ),
        )
      } else {
        seen_start = true
        // `START WITH n` and `START n` are both accepted by DuckDB; WITH is optional.
        ignore(p.eat_keyword("with"))
        match folded_int_literal(parse_expr(p)) {
          Some(value) => start = value
          None =>
            // DuckDB's own message for a non-integer value is "Expected an integer argument for
            // START, got <text>"; the value's text is not reproduced here, only the rejection.
            p.fail(
              EngineError::parse_at(
                "Expected an integer argument for START",
                p.peek().offset,
              ),
            )
        }
      }
    } else {
      p.fail(
        EngineError::NotSupported(
          feature="CREATE SEQUENCE options",
          detail="only START [WITH] <integer> is implemented; INCREMENT [BY], MINVALUE, MAXVALUE, " +
            "CYCLE and CACHE are refused rather than ignored",
        ),
      )
    }
  }
  if seen_start && start < 1L {
    // The default MINVALUE is 1 for an ascending sequence, so a smaller START can never be
    // reached. Measured on 2.0.1: "START value (-5) cannot be less than MINVALUE (1)".
    p.fail(
      EngineError::parse_at(
        "START value (" +
        start.to_string() +
        ") cannot be less than MINVALUE (1)",
        p.peek().offset,
      ),
    )
  }
  CreateSequence(name~, start~, temp~)
}

///|
/// `DROP TABLE ...`, `DROP VIEW ...`, and a by-name refusal for the other DROP forms.
///
/// The object KIND stays in the AST: dropping a view with `DROP TABLE` (or the reverse) is a
/// Catalog error in DuckDB, measured on 2.0.1, so the spelling cannot mean "remove whatever has
/// this name". The remaining DROP forms are valid statements this engine does not implement, so
/// they are refused BY NAME rather than reported as a missing TABLE.
fn parse_drop_object(p : Parser) -> Statement {
  p.expect_keyword("drop")
  let is_view = p.eat_keyword("view")
  if !is_view && !p.at_keyword("table") {
    let word = match p.peek().kind {
      Ident(text) => text.to_lower()
      _ => ""
    }
    match word {
      "sequence"
      | "index"
      | "schema"
      | "macro"
      | "secret"
      | "database"
      | "function"
      | "type"
      | "domain" => {
        p.fail(
          EngineError::NotSupported(
            feature="statement: DROP " + word.to_upper(),
            detail="this engine removes tables and views only; the other DROP forms change catalog objects it does not model",
          ),
        )
        return DropTable(name="", path=[], if_exists=false)
      }
      _ => ()
    }
  }
  if !is_view {
    p.expect_keyword("table")
  }
  let if_exists = p.eat_keyword("if")
  if if_exists {
    p.expect_keyword("exists")
  }
  let (name, path) = parse_statement_table_parts(p)
  if is_view {
    DropView(name~, path~, if_exists~)
  } else {
    DropTable(name~, path~, if_exists~)
  }
}

///|
/// `ALTER TABLE <table> ALTER [COLUMN] <column> [SET DATA] TYPE <type> USING (<expr>)`.
///
/// Only the USING spelling is implemented. The plain `ALTER COLUMN ... TYPE` rewrite converts
/// every stored value with the cast the engine would choose, and that choice has not been
/// measured against the oracle's ALTER path, so it is refused BY NAME instead of guessed: a wrong
/// rewrite silently changes stored data, which is worse than a refusal. The other ALTER TABLE
/// forms (ADD/DROP/RENAME column, constraints, `IF EXISTS`) are refused the same way.
///
/// The USING expression is kept as written: the executor evaluates it against each row's OLD
/// values, including the column's old type, and casts the result to the declared new type, which
/// is what DuckDB does (measured on 2.0.1 for `lambda` over the old column).
fn parse_alter_table(p : Parser) -> Statement {
  p.expect_keyword("alter")
  p.expect_keyword("table")
  if p.at_keyword("if") {
    p.fail(
      EngineError::NotSupported(
        feature="statement: ALTER TABLE IF EXISTS",
        detail="ALTER TABLE is implemented only as ALTER COLUMN <column> TYPE <type> USING (<expr>); the IF EXISTS modifier is not measured",
      ),
    )
    return refused_alter_placeholder()
  }
  let (table, path) = parse_statement_table_parts(p)
  // Everything the implemented form does not start with is a different ALTER: ADD, DROP, RENAME,
  // SET, or another object kind. Each is refused by its own name so the backlog keeps its shape.
  if !p.at_keyword("alter") {
    let word = match p.peek().kind {
      Ident(text) => text.to_upper()
      _ => ""
    }
    let feature = if word == "" {
      "statement: ALTER TABLE"
    } else {
      "statement: ALTER TABLE " + word
    }
    p.fail(
      EngineError::NotSupported(
        feature~,
        detail="ALTER TABLE is implemented only as ALTER COLUMN <column> TYPE <type> USING (<expr>); this form changes the catalog or the stored rows by rules this engine has not measured",
      ),
    )
    return refused_alter_placeholder()
  }
  p.expect_keyword("alter")
  // COLUMN is optional in DuckDB (`ALTER TABLE t ALTER a TYPE ...`), and SET DATA TYPE is the
  // standard spelling of TYPE.
  ignore(p.eat_keyword("column"))
  let column = match p.peek().kind {
    Ident(n) => {
      ignore(p.bump())
      n
    }
    _ => {
      p.fail(EngineError::parse_at("expected a column name", p.peek().offset))
      ""
    }
  }
  ignore(p.eat_keyword("set"))
  ignore(p.eat_keyword("data"))
  if !p.at_keyword("type") {
    let word = match p.peek().kind {
      Ident(text) => text.to_upper()
      _ => ""
    }
    let feature = if word == "" {
      "statement: ALTER TABLE ALTER COLUMN"
    } else {
      "statement: ALTER TABLE ALTER COLUMN " + word
    }
    p.fail(
      EngineError::NotSupported(
        feature~,
        detail="the ALTER COLUMN action implemented here is TYPE <type> USING (<expr>); every other action is refused rather than approximated",
      ),
    )
    return refused_alter_placeholder()
  }
  p.expect_keyword("type")
  let type_ = parse_type(p)
  if !p.eat_keyword("using") {
    // The plain TYPE rewrite is a different statement from the USING form: it converts each
    // stored value by the engine's own cast choice, and which casts the oracle's ALTER admits has
    // not been measured here.
    p.fail(
      EngineError::NotSupported(
        feature="ALTER TABLE ALTER COLUMN TYPE without USING",
        detail="the plain TYPE rewrite converts every stored value with a cast whose rule set was not measured against the oracle; only the USING form, which names the conversion, is implemented",
      ),
    )
    return refused_alter_placeholder()
  }
  let using_start = p.peek().offset
  let using_ = parse_expr(p)
  let using_end = p.peek().offset
  let using_sql = slice_chars(p.chars, using_start, using_end).trim().to_owned()
  AlterColumnTypeUsing(table~, path~, column~, type_~, using_~, using_sql~)
}

///|
/// A statement value returned beside a parser failure, so a caller that ignores the error still
/// gets a well-formed AST. Nothing reads it: `parse_statement` returns a Result that carries the
/// recorded failure.
fn refused_alter_placeholder() -> Statement {
  AlterColumnTypeUsing(
    table="",
    path=[],
    column="",
    type_=Unknown,
    using_=Literal(value=Scalar::Null, logical_type=LogicalType::Null),
    using_sql="",
  )
}

///|
/// `INSERT [OR REPLACE] INTO <table> [BY NAME | BY POSITION] [(<columns>)]
/// [OVERRIDING {SYSTEM|USER} VALUE] <body>`.
///
/// The body is `VALUES ...`, `SELECT ...`, `FROM <source>`, or a parenthesised query. Each
/// form here was measured on the oracle, and the ones that change the inserted rows get a
/// rule, while the ones that cannot change anything this engine can express are accepted as
/// the no-ops DuckDB treats them as:
///
/// * `FROM <source>` is the same statement as `SELECT * FROM <source>` (measured: `INSERT INTO
///   t FROM (VALUES (1, 2)) v(a, b)` stores the row, and a column list applies as it does to
///   the SELECT spelling). It is desugared HERE into that query so the executor keeps one
///   insert rule instead of a second body shape.
/// * `BY NAME` matches the query's output columns to the table's columns by name; `BY
///   POSITION` is the default and carries no flag. A column list cannot be combined with `BY
///   NAME`, and `BY NAME` cannot stand over a VALUES body -- both are DuckDB's Binder errors,
///   so they are raised as Binder here rather than silently read as something else.
/// * `OVERRIDING {SYSTEM|USER} VALUE` is accepted and IGNORED. The clause only changes what an
///   IDENTITY column does, and this engine refuses an IDENTITY column at CREATE by name, so
///   for every table it can create the clause is a no-op -- which is DuckDB's own rule for a
///   non-identity column. Combining it with `DEFAULT VALUES` is the error DuckDB reports, and
///   `DEFAULT VALUES` alone is refused by name.
/// * `INSERT OR REPLACE` replaces the stored rows whose UNIQUE/PRIMARY KEY values collide with
///   an inserted row, which is DuckDB's conflict action for this statement. Any other OR form
///   (`OR IGNORE`, `OR ABORT`, ...) is refused by name, because each is a different rule.
fn parse_insert(p : Parser) -> Statement {
  p.expect_keyword("insert")
  let mut or_replace = false
  if p.eat_keyword("or") {
    if p.eat_keyword("replace") {
      or_replace = true
    } else {
      p.fail(
        EngineError::NotSupported(
          feature="INSERT OR <conflict action>",
          detail="only OR REPLACE is implemented; OR IGNORE, OR ABORT and OR FAIL are different conflict actions with their own rules",
        ),
      )
      return Insert(table="", path=[], columns=[], rows=[], or_replace=false)
    }
  }
  p.expect_keyword("into")
  let (table, path) = parse_statement_table_parts(p)
  // The BY clause comes directly after the table name (measured: `INSERT INTO t (a, b) BY NAME
  // ...` is a syntax error in DuckDB, so it may not move after the column list).
  let mut by_name = false
  if p.eat_keyword("by") {
    if p.eat_keyword("name") {
      by_name = true
    } else if !p.eat_keyword("position") {
      p.fail(
        EngineError::parse_at(
          "expected NAME or POSITION after BY",
          p.peek().offset,
        ),
      )
      return Insert(table~, path~, columns=[], rows=[], or_replace~)
    }
  }
  // `(i, j)` is a column list; `(SELECT ...)`/`(VALUES ...)` is the body. Both start with a
  // parenthesis, so the token after the parens decides which one this is.
  let parenthesised_body = p.at_kind(LParen) && parenthesised_query_ahead(p)
  let columns = if p.at_kind(LParen) && !parenthesised_body {
    parse_optional_column_list(p)
  } else {
    []
  }
  if by_name && columns.length() > 0 {
    p.fail(
      EngineError::Binder(
        message="INSERT BY NAME cannot be combined with an explicit column list",
      ),
    )
    return Insert(table~, path~, columns=[], rows=[], or_replace~)
  }
  // The clause only picks whether an identity column's value is used. This engine has no
  // identity columns, so both spellings are the same no-op here; what is NOT a no-op is the
  // combination with DEFAULT VALUES, which DuckDB rejects.
  let mut overriding = false
  if p.eat_keyword("overriding") {
    if p.eat_keyword("system") || p.eat_keyword("user") {
      p.expect_keyword("value")
      overriding = true
    } else {
      p.fail(
        EngineError::parse_at(
          "expected SYSTEM or USER after OVERRIDING",
          p.peek().offset,
        ),
      )
      return Insert(table~, path~, columns=[], rows=[], or_replace~)
    }
  }
  if p.at_keyword("default") {
    if overriding {
      p.fail(
        EngineError::Binder(
          message="OVERRIDING SYSTEM|USER VALUE can not be combined with DEFAULT VALUES",
        ),
      )
    } else {
      p.fail(
        EngineError::NotSupported(
          feature="INSERT ... DEFAULT VALUES",
          detail="a row built entirely from column defaults needs the DEFAULT clause and its evaluation rule, which this engine does not implement",
        ),
      )
    }
    return Insert(table~, path~, columns=[], rows=[], or_replace~)
  }
  if p.at_keyword("values") {
    if by_name {
      p.fail(
        EngineError::Binder(
          message="INSERT BY NAME can only be used when inserting from a SELECT statement",
        ),
      )
      return Insert(table~, path~, columns=[], rows=[], or_replace~)
    }
    p.expect_keyword("values")
    let rows = parse_values_body(p)
    return Insert(table~, path~, columns~, rows~, or_replace~)
  }
  let query = if p.at_keyword("from") {
    // `INSERT INTO t FROM <source>` is `INSERT INTO t SELECT * FROM <source>`. The projection
    // is the plain Star the FROM-first query would use, so the plan expands it exactly as it
    // does for `FROM <source>` written as a query.
    p.expect_keyword("from")
    let from = parse_from(p)
    {
      distinct: false,
      items: [Star],
      from: Some(from),
      where_: None,
      having: None,
      qualify: None,
      order_by: [],
      order_by_all: None,
      group_by: [],
      group_by_all: false,
      limit: None,
      limit_percent: false,
      offset: None,
      set_ops: [],
    }
  } else if p.at_keyword("select") {
    parse_select(p)
  } else if parenthesised_body {
    // A parenthesised VALUES is a query expression but not a SELECT statement, and DuckDB
    // refuses BY NAME over one (measured), so that combination is the Binder error above.
    if by_name && parenthesised_values_ahead(p) {
      p.fail(
        EngineError::Binder(
          message="INSERT BY NAME can only be used when inserting from a SELECT statement",
        ),
      )
      return Insert(table~, path~, columns=[], rows=[], or_replace~)
    }
    parse_parenthesised_query(p)
  } else {
    p.fail(EngineError::parse_at("expected VALUES", p.peek().offset))
    return Insert(table~, path~, columns=[], rows=[], or_replace~)
  }
  InsertSelect(table~, path~, columns~, by_name~, query~, or_replace~)
}

///|
/// The target table of an INSERT, UPDATE, DELETE, DROP, or ALTER statement, returning both
/// display label and structured qualifier parts (`catalog.schema.table` or `catalog.table`).
fn parse_statement_table_parts(p : Parser) -> (String, Array[String]) {
  match p.peek().kind {
    Ident(name) => {
      ignore(p.bump())
      if p.at_kind(Dot) {
        let parts = parse_qualified_table_parts(p, name)
        (parts.join("."), parts)
      } else {
        (name, [name])
      }
    }
    _ => {
      p.fail(EngineError::parse_at("expected a table name", p.peek().offset))
      ("", [])
    }
  }
}

///|
/// `UPDATE <table> [[AS] <alias>] SET <column> = <expr> [, ...] [FROM <source>] [WHERE <expr>]`.
///
/// The shape only: which columns exist, whether an assignment reads the row being replaced, and
/// whether the value casts to the column's type are all decided by the executor, against the
/// catalog the statement will actually run on.
fn parse_update(p : Parser) -> Statement {
  p.expect_keyword("update")
  let (table, path) = parse_statement_table_parts(p)
  let mut table_alias : String? = None
  if p.eat_keyword("as") {
    table_alias = Some(parse_required_alias(p))
  } else if !p.at_keyword("set") {
    match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        table_alias = Some(name)
      }
      _ => ()
    }
  }
  p.expect_keyword("set")
  let assignments : Array[(String, Expr)] = []
  let mut more = true
  while more && !p.failed() {
    let first = match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        name
      }
      _ => {
        p.fail(EngineError::parse_at("expected a column name", p.peek().offset))
        ""
      }
    }
    let mut column = first
    let mut qualifier : String? = None
    if p.eat_kind(Dot) {
      qualifier = Some(first)
      column = match p.peek().kind {
        Ident(name) => {
          ignore(p.bump())
          name
        }
        _ => {
          p.fail(
            EngineError::parse_at("expected a column name", p.peek().offset),
          )
          ""
        }
      }
    }
    // A qualified assignment names the table being updated. A different table's column is not
    // assignable, and answering as if it were would be a wrong STATE, so it is the Binder error
    // DuckDB reports for the same statement.
    match qualifier {
      Some(name) => {
        let base_name = if path.length() > 0 {
          path[path.length() - 1]
        } else {
          table
        }
        let wanted = match table_alias {
          Some(value) => value
          None => base_name
        }
        if name.to_lower() != wanted.to_lower() {
          p.fail(
            EngineError::Binder(
              message="Referenced update column " +
                name +
                "." +
                column +
                " not found in table!",
            ),
          )
        }
      }
      None => ()
    }
    p.expect_kind(Eq, "=")
    let value = parse_expr(p)
    assignments.push((column, value))
    more = p.eat_kind(Comma)
  }
  let from = if p.eat_keyword("from") { Some(parse_from(p)) } else { None }
  let where_ = if p.eat_keyword("where") { Some(parse_expr(p)) } else { None }
  Update(table~, path~, table_alias~, assignments~, from~, where_~)
}

///|
/// `DELETE FROM <table> [WHERE <expr>]`.
fn parse_delete(p : Parser) -> Statement {
  p.expect_keyword("delete")
  p.expect_keyword("from")
  let (table, path) = parse_statement_table_parts(p)
  // DELETE ... USING pairs the target with another source. DuckDB accepts it; this engine has
  // no rule for it yet, so it is refused by name rather than parsed as a DELETE with no WHERE
  // (which would remove every row, a wrong STATE).
  if p.at_keyword("using") {
    p.fail(
      EngineError::NotSupported(
        feature="statement: DELETE ... USING",
        detail="DELETE ... USING pairs each target row with another source, like UPDATE ... FROM; only the plain DELETE FROM <table> [WHERE ...] form is implemented",
      ),
    )
  }
  let where_ = if p.eat_keyword("where") { Some(parse_expr(p)) } else { None }
  Delete(table~, path~, where_~)
}

///|
/// Parse a required alias after `AS`.
fn parse_required_alias(p : Parser) -> String {
  match p.peek().kind {
    Ident(name) => {
      ignore(p.bump())
      name
    }
    _ => {
      p.fail(EngineError::parse_at("expected an alias name", p.peek().offset))
      ""
    }
  }
}

///|

///|
/// Parse one type name from TEXT, for the signature list to_aggregate_state takes.
///
/// The same parse_type the CAST target uses, so a spelling this engine accepts in a cast is a
/// spelling it accepts here; anything left over after the type is a parse error rather than a
/// silently ignored suffix.
fn parse_type_text(text : String) -> LogicalType raise EngineError {
  let tokens = match tokenize(text) {
    Ok(tokens) => tokens
    Err(error) => raise error
  }
  let chars : Array[Char] = []
  for c in text {
    chars.push(c)
  }
  let parser = Parser::new(tokens, chars)
  let type_ = parse_type(parser)
  match parser.err.val {
    Some(error) => raise error
    None => ()
  }
  if !parser.at_eof() {
    raise EngineError::parse_at(
      "unexpected text after a type name",
      parser.peek().offset,
    )
  }
  type_
}

///|
fn parse_type(p : Parser) -> LogicalType {
  let mut logical_type = parse_base_type(p)
  // DuckDB spells a list type with a suffix: `INTEGER[]`, `DECIMAL(2,1)[]`, `INTEGER[][]`, and
  // the keyword form `INTEGER ARRAY`. The keyword and a bracket size form ONE modifier: measured
  // on 2.0.1, `INTEGER ARRAY[3]` is INTEGER[3] rather than INTEGER[][3], while
  // `INTEGER[2] ARRAY[3]` is INTEGER[2][3]. Each modifier therefore wraps the type built so far.
  // The `LIST(...)` alias is a separate spelling no query in the corpus uses, and guessing it
  // would add a second grammar for one type.
  let mut more = true
  while more && !p.failed() {
    let size : Int32? = if p.at_kind(LBracket) {
      parse_array_size(p)
    } else if p.at_keyword("array") {
      ignore(p.bump())
      // A bare `ARRAY` is the LIST form; `ARRAY[n]` is the fixed-size form of the same modifier.
      if p.at_kind(LBracket) {
        parse_array_size(p)
      } else {
        None
      }
    } else {
      more = false
      None
    }
    if more {
      logical_type = match size {
        Some(count) => LogicalType::Array(logical_type, count)
        None => LogicalType::List(logical_type)
      }
    }
  }
  logical_type
}

///|
/// Parse one `[...]` array modifier, returning its size (`None` for the LIST spelling `[]`).
///
/// The size is a positive integer literal: the oracle rejects 0 with a Binder error ("ARRAY type
/// size must be at least 1") and a negative size with a parse error, so 0 keeps the Binder
/// category here and a non-literal stays a parse error.
fn parse_array_size(p : Parser) -> Int32? {
  ignore(p.bump())
  let size = match p.peek().kind {
    Number(text) => {
      ignore(p.bump())
      let parsed : Int64? = Some(@str.parse_int64(text)) catch { _ => None }
      match parsed {
        Some(value) =>
          if value < 1L {
            p.fail(
              EngineError::Binder(message="ARRAY type size must be at least 1"),
            )
            None
          } else if value > 2147483647L {
            p.fail(
              EngineError::parse_at("Array size is too large", p.peek().offset),
            )
            None
          } else {
            Some(value.to_int())
          }
        None => {
          p.fail(
            EngineError::parse_at(
              "expected a numeric array size",
              p.peek().offset,
            ),
          )
          None
        }
      }
    }
    RBracket => None
    _ => {
      p.fail(
        EngineError::parse_at("expected an array size or ]", p.peek().offset),
      )
      None
    }
  }
  p.expect_kind(RBracket, "]")
  size
}

///|
fn parse_base_type(p : Parser) -> LogicalType {
  match p.peek().kind {
    Ident(word) => {
      ignore(p.bump())
      // A schema-qualified type name: `main.text`, `main.char`, `main.decimal(4, 1)`. The
      // qualification is resolved here, before the type keyword, because the last component is
      // the type and the leading ones name the catalog/schema that holds it.
      if p.at_kind(Dot) {
        return parse_qualified_base_type(p, word)
      }
      parse_unqualified_base_type(p, word)
    }
    _ => {
      p.fail(EngineError::parse_at("expected a type name", p.peek().offset))
      Unknown
    }
  }
}

///|
/// Parse a dotted type name whose first component `first` has been consumed.
///
/// DuckDB resolves the LAST component as the built-in type and lets the leading ones name the
/// catalog/schema. Measured on 2.0.1: `main.text` and `memory.text` are VARCHAR, `temp.text` is
/// VARCHAR, `memory.main.text` is VARCHAR, while `pg_catalog.text` is a Catalog Error ("Type
/// with name text does not exist!") and `memory.main.bla.text` is a Catalog Error saying the
/// schema does not exist. A qualified name that does not resolve is therefore a CATALOG error,
/// not a syntax error: the SQL is valid DuckDB, the object is missing.
fn parse_qualified_base_type(p : Parser, first : String) -> LogicalType {
  let components : Array[String] = [first]
  while p.at_kind(Dot) {
    ignore(p.bump())
    match p.peek().kind {
      Ident(word) => {
        ignore(p.bump())
        components.push(word)
      }
      _ => {
        p.fail(EngineError::parse_at("expected a type name", p.peek().offset))
        return Unknown
      }
    }
  }
  let n = components.length()
  let last = components[n - 1]
  // The catalogs/schemas a built-in type can be found under, mirroring DuckDB's lookup: a
  // two-part name is schema.type (main, memory and temp hold the built-ins), and a three-part
  // one is catalog.schema.type where only the memory/temp catalogs have a main schema.
  let resolves = if n == 2 {
    let qualifier = components[0].to_lower()
    qualifier == "main" || qualifier == "memory" || qualifier == "temp"
  } else if n == 3 {
    let catalog = components[0].to_lower()
    (catalog == "memory" || catalog == "temp") &&
    components[1].to_lower() == "main"
  } else {
    false
  }
  if !resolves {
    let message = if n == 2 {
      "Type with name " + last + " does not exist!"
    } else {
      // DuckDB names the path minus a KNOWN catalog as the type, and everything before the
      // last component as the schema that is missing.
      let catalog = components[0].to_lower()
      let type_start = if catalog == "memory" || catalog == "temp" {
        1
      } else {
        0
      }
      "Type with name \"" +
      join_dotted_path(components, type_start, n) +
      "\" does not exist because schema \"" +
      join_dotted_path(components, type_start, n - 1) +
      "\" does not exist."
    }
    p.fail(EngineError::Catalog(message~))
    return Unknown
  }
  parse_unqualified_base_type(p, last)
}

///|
/// Join `components[start..end)` with dots, for a catalog error that names a path.
fn join_dotted_path(
  components : Array[String],
  start : Int32,
  end : Int32,
) -> String {
  let builder = StringBuilder()
  for i = start; i < end; i = i + 1 {
    if i > start {
      builder.write_char('.')
    }
    builder.write_string(components[i])
  }
  builder.to_string()
}

///|
fn parse_unqualified_base_type(p : Parser, word : String) -> LogicalType {
  let lower = word.to_lower()
  // VARCHAR(n) and CHAR(n): the length is advisory and the TYPE is plain VARCHAR (measured
  // on 2.0.1: typeof(VARCHAR(5) '12345') is VARCHAR and typeof(CHAR(5) 'ab') is VARCHAR).
  if lower == "varchar" || lower == "char" {
    if p.at_kind(LParen) {
      ignore(p.bump())
      ignore(parse_type_modifier(p, "VARCHAR length"))
      p.expect_kind(RParen, ")")
    }
    return Varchar
  }
  // CHARACTER VARYING and NATIONAL CHARACTER are the standard spellings of VARCHAR; the
  // oracle reports VARCHAR for both (measured: typeof(CHARACTER VARYING 'text') and
  // typeof(NATIONAL CHARACTER 'x') are VARCHAR).
  if lower == "character" {
    ignore(p.eat_keyword("varying"))
    if p.at_kind(LParen) {
      ignore(p.bump())
      ignore(parse_type_modifier(p, "CHARACTER length"))
      p.expect_kind(RParen, ")")
    }
    return Varchar
  }
  if lower == "national" {
    if p.at_keyword("character") || p.at_keyword("char") {
      ignore(p.bump())
    } else {
      p.fail(
        EngineError::parse_at(
          "expected CHARACTER after NATIONAL",
          p.peek().offset,
        ),
      )
      return Unknown
    }
    ignore(p.eat_keyword("varying"))
    if p.at_kind(LParen) {
      ignore(p.bump())
      ignore(parse_type_modifier(p, "NATIONAL CHARACTER length"))
      p.expect_kind(RParen, ")")
    }
    return Varchar
  }
  // TIMESTAMP(p) names a timestamp at p fractional digits, which DuckDB maps onto the
  // unit-specific types (measured: TIMESTAMP(0) is TIMESTAMP_S, (3) TIMESTAMP_MS, (6)
  // TIMESTAMP, (9) TIMESTAMP_NS and an in-between precision rounds up to the next unit).
  if lower == "timestamp" && p.at_kind(LParen) {
    ignore(p.bump())
    let precision = parse_type_modifier(p, "TIMESTAMP precision")
    p.expect_kind(RParen, ")")
    let unit = if precision <= 0 {
      TimestampS
    } else if precision <= 3 {
      TimestampMs
    } else if precision <= 6 {
      Timestamp
    } else {
      TimestampNs
    }
    return parse_time_zone_modifier(p, unit)
  }
  // DECIMAL and NUMERIC take an optional (width, scale); DuckDB's default is DECIMAL(18,3).
  if lower == "decimal" || lower == "numeric" {
    return parse_decimal_type(p)
  }
  // STRUCT(a INTEGER, b VARCHAR) names the fields and their types in order. DuckDB's ROW
  // type is the same type under another name -- DESCRIBE reports STRUCT for a column
  // declared ROW(a INTEGER) -- so both spellings build the same LogicalType.
  if lower == "struct" || lower == "row" {
    return parse_struct_type(p)
  }
  // MAP(K, V) is DuckDB's map TYPE. A bare MAP is not a type, so the parentheses are required
  // and a missing one is a parse error, exactly as in the oracle.
  if lower == "map" {
    return parse_map_type(p)
  }
  // An inline ENUM type: ENUM('sad', 'ok'). DuckDB accepts it wherever a type name is
  // allowed, and it is the same type CREATE TYPE builds.
  if lower == "enum" {
    return parse_inline_enum(p)
  }
  // UNION(tag TYPE, ...): the tagged member list. The tag is an identifier and each member has
  // its own type; typeof spells the tags in declaration order (measured on 2.0.1:
  // typeof(NULL::UNION(u INT)) is UNION(u INTEGER)).
  if lower == "union" {
    return parse_union_type(p)
  }
  match logical_type_from_keyword(word) {
    Some(t) => parse_time_zone_modifier(p, t)
    None =>
      match p.enum_labels(word) {
        // A user-defined ENUM. Its name is resolved HERE, while the type is parsed, because
        // the executor that will run the statement has not seen it yet.
        Some(labels) => parse_time_zone_modifier(p, Enum(labels~))
        None =>
          match p.alias_base(word) {
            // An ALIAS type is its base type: `typeof(1::no_modifiers)` is INTEGER, and every
            // cast to or from the alias is the base type's cast. The base carries no parameters,
            // so an argument list after the name is DuckDB's Binder error.
            Some(base) => {
              if p.at_kind(LParen) {
                p.fail(
                  EngineError::Binder(
                    message="Type \"" +
                      word +
                      "\" does not take any type parameters",
                  ),
                )
              }
              base
            }
            None =>
              match unimplemented_duckdb_type_name(word) {
                // A type DuckDB has and this engine does not. Refused by name, not as a syntax
                // error: the SQL is valid DuckDB, so a `statement error` step that used it must not
                // be scored as a correct rejection. A word that is NOT a DuckDB type -- including
                // POINTER, HASH and ANY, which the oracle rejects itself -- still fails below.
                Some(name) => {
                  p.fail(
                    EngineError::NotSupported(
                      feature="type: " + name,
                      detail="'" +
                        word +
                        "' names DuckDB's " +
                        name +
                        " type, which this engine does not implement",
                    ),
                  )
                  Unknown
                }
                None => {
                  p.fail(
                    EngineError::parse_at(
                      "unknown type name '" + word + "'",
                      p.peek().offset,
                    ),
                  )
                  Unknown
                }
              }
          }
      }
  }
}

///|
/// `UNION(tag TYPE, ...)`: the member tags and their types, with the parentheses consumed.
///
/// The tag is read as an identifier (a quoted keyword tag is one, as the oracle's own
/// `test_all_types` union shows) and the member types go through the ordinary type parser.
fn parse_union_type(p : Parser) -> LogicalType {
  p.expect_kind(LParen, "(")
  let tags : Array[(String, LogicalType)] = []
  while !p.failed() && !p.at_kind(RParen) {
    let tag = match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        name
      }
      _ => {
        p.fail(
          EngineError::parse_at("expected a UNION member tag", p.peek().offset),
        )
        ""
      }
    }
    let member_type = parse_type(p)
    tags.push((tag, member_type))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  UnionType(tags)
}

///|
/// The label list of a session ENUM type named `name`, or None when no such type exists.
fn Parser::enum_labels(self : Parser, name : String) -> Array[String]? {
  let target = name.to_lower()
  for i = 0; i < self.enum_types.length(); i = i + 1 {
    let enum_type = self.enum_types[i]
    if enum_type.name.to_lower() == target {
      return Some(enum_type.labels)
    }
  }
  None
}

///|
/// The base type of a session ALIAS type named `name`, or None when no such type exists.
///
/// The alias has no separate logical type: it IS its base type, which is the representation the
/// oracle's own `typeof` reports, so resolving the name here keeps the alias out of every later
/// rule instead of duplicating cast, compare and render decisions per alias.
fn Parser::alias_base(self : Parser, name : String) -> LogicalType? {
  let target = name.to_lower()
  for i = 0; i < self.alias_types.length(); i = i + 1 {
    let alias_type = self.alias_types[i]
    if alias_type.name.to_lower() == target {
      return Some(alias_type.base)
    }
  }
  None
}

///|
/// `ENUM('label', ...)`: the label list, with the parentheses consumed.
///
/// The caller has consumed the ENUM keyword. An empty list is legal: the oracle accepts
/// `CREATE TYPE empty_enum AS ENUM ()`.
fn parse_enum_labels(p : Parser) -> Array[String] {
  // The ENUM keyword has already been consumed by the caller.
  p.expect_kind(LParen, "(")
  let labels : Array[String] = []
  let mut first = true
  while !p.failed() && !p.at_kind(RParen) {
    if !first {
      if !p.eat_kind(Comma) {
        break
      }
    }
    first = false
    match p.peek().kind {
      String(text) => {
        ignore(p.bump())
        labels.push(text)
      }
      _ =>
        p.fail(EngineError::parse_at("expected an enum label", p.peek().offset))
    }
  }
  p.expect_kind(RParen, ")")
  labels
}

///|
/// The inline type spelling `ENUM('a', 'b')`.
fn parse_inline_enum(p : Parser) -> LogicalType {
  let labels = parse_enum_labels(p)
  Enum(labels~)
}

///|
/// Fold DuckDB's multi-word zone spellings onto the same logical types as TIMESTAMPTZ and
/// TIMETZ.
///
/// `TIMESTAMP WITH TIME ZONE` is TIMESTAMPTZ and `TIMESTAMP WITHOUT TIME ZONE` is plain
/// TIMESTAMP; likewise for TIME. Both spellings are real DuckDB types, so leaving one as a
/// Parser error would be phantom-pass material for any `statement error` step that touches it.
fn parse_time_zone_modifier(p : Parser, base : LogicalType) -> LogicalType {
  if base != Timestamp && base != Time {
    return base
  }
  if p.at_keyword("with") {
    ignore(p.bump())
    if p.eat_keyword("time") && p.eat_keyword("zone") {
      return if base == Timestamp { TimestampTz } else { TimeTz }
    }
    p.fail(
      EngineError::parse_at(
        "expected TIME ZONE after WITH in a temporal type",
        p.peek().offset,
      ),
    )
    return base
  }
  if p.at_keyword("without") {
    ignore(p.bump())
    if p.eat_keyword("time") && p.eat_keyword("zone") {
      return base
    }
    p.fail(
      EngineError::parse_at(
        "expected TIME ZONE after WITHOUT in a temporal type",
        p.peek().offset,
      ),
    )
    return base
  }
  base
}

///|
/// Whether a type name may begin DuckDB's typed-literal spelling `<type> '<text>'`.
///
/// The list is deliberately explicit: a speculative parse runs for these names only, so a
/// column called `double` or `varchar` is still read as a column.
fn typed_literal_type_name(lower : String, p : Parser) -> Bool {
  match lower {
    "decimal"
    | "numeric"
    | "varchar"
    | "char"
    | "character"
    | "national"
    | "integer"
    | "int"
    | "int4"
    | "bigint"
    | "int8"
    | "smallint"
    | "int2"
    | "tinyint"
    | "hugeint"
    | "uhugeint"
    | "utinyint"
    | "usmallint"
    | "uinteger"
    | "ubigint"
    | "boolean"
    | "bool"
    | "double"
    | "float"
    | "real"
    | "uuid"
    | "blob"
    | "bit"
    | "bignum"
    | "varint"
    | "struct"
    | "row"
    | "map"
    | "timestamp_s"
    | "timestamp_ms"
    | "timestamp_ns" => true
    // TIMESTAMP is only a typed literal here when a precision follows: the plain
    // `TIMESTAMP '<text>'` spelling is handled by the temporal-literal path above, which
    // validates the text through the same parser the CAST path uses.
    "timestamp" => p.peek_at(1).kind == LParen
    _ => false
  }
}

///|
/// Whether a typed literal starts here, WITHOUT moving the parser.
///
/// A speculative `parse_type` runs and is rolled back either way, so a type name that is not
/// followed by a string literal costs nothing and leaves no error behind.
fn typed_literal_here(p : Parser, lower : String) -> Bool {
  if !typed_literal_type_name(lower, p) {
    return false
  }
  let saved_pos = p.pos.val
  let saved_err = p.err.val
  ignore(parse_type(p))
  let followed_by_string = !p.failed() &&
    (match p.peek().kind {
      String(_) => true
      _ => false
    })
  p.pos.val = saved_pos
  p.err.val = saved_err
  followed_by_string
}

///|
/// The `Max expression depth limit` error DuckDB raises, with the limit that was exceeded.
fn expression_depth_error(p : Parser) -> EngineError {
  EngineError::parse_at(
    "Max expression depth limit of " +
    p.max_expression_depth.to_string() +
    " exceeded.",
    p.peek().offset,
  )
}

///|
/// Parse one expression, enforcing the session's `max_expression_depth`.
///
/// Two measurements are needed, because one cannot see everything the other can:
/// * the open `parse_expr` frame count, which is the DEPTH of the nesting being parsed. A
///   scalar subquery is parsed inside the enclosing expression and carried as source TEXT, so it
///   contributes to this count but leaves nothing in the finished tree;
/// * the finished tree's own depth, which is the only thing that sees a LEFT-DEEP chain
///   (`x + x + ... + x` is parsed by a loop, so the frame count stays at one while the tree
///   grows by one level per term).
///
/// Both are checked only at the outermost frame for the tree walk, so an expression of depth d
/// costs one walk, not d.
fn parse_expr(p : Parser) -> Expr {
  p.expr_nesting.val = p.expr_nesting.val + 1
  if p.expr_nesting.val > p.max_expression_depth {
    p.fail(expression_depth_error(p))
    p.expr_nesting.val = p.expr_nesting.val - 1
    return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
  }
  let expr = parse_or(p)
  p.expr_nesting.val = p.expr_nesting.val - 1
  if p.expr_nesting.val == 0 &&
    !p.failed() &&
    expression_tree_depth(expr) > p.max_expression_depth {
    p.fail(expression_depth_error(p))
  }
  expr
}

///|
/// The depth of an expression tree, where a leaf is 1 and every parent is one deeper than its
/// deepest child.
///
/// Iterative on purpose: the guard has to MEASURE a tree that is already deeper than the limit,
/// and a recursive walk would exhaust the stack on exactly the input it is meant to reject (
/// `x + x + ...` is parsed by a loop, so a 100 000-term chain builds a 100 000-level tree
/// without the parser ever recursing). The worklist below is heap-allocated, so measuring it is
/// bounded by memory rather than by the call stack.
fn expression_tree_depth(root : Expr) -> Int32 {
  let mut deepest = 0
  let pending : Array[(Expr, Int32)] = [(root, 1)]
  while pending.length() > 0 {
    let entry = pending.pop().unwrap()
    let (expr, depth) = entry
    if depth > deepest {
      deepest = depth
    }
    for child in expression_children(expr) {
      pending.push((child, depth + 1))
    }
  }
  deepest
}

///|
/// The direct sub-expressions of one expression node.
fn expression_children(expr : Expr) -> Array[Expr] {
  match expr {
    Literal(..)
    | Column(..)
    | SequenceCall(..)
    | ScalarSubquery(..)
    | ArraySubquery(..)
    | UnpackStar(..) => []
    Unary(operand~, ..) => [operand]
    Binary(left~, right~, ..) => [left, right]
    Cast(expr~, ..) | TryCast(expr~, ..) => [expr]
    IsNull(expr~, ..) => [expr]
    IsDistinct(expr~, other~, ..) => [expr, other]
    Call(args~, named~, ..) => {
      let all = args.copy()
      for entry in named {
        let (_, value) = entry
        all.push(value)
      }
      all
    }
    Unnest(operand~, ..) => [operand]
    Case(conditions~, results~, else_~) => {
      let all = conditions.copy()
      all.append(results)
      match else_ {
        Some(value) => all.push(value)
        None => ()
      }
      all
    }
    ListLiteral(elements~) => elements
    StructLiteral(fields~) => {
      let all : Array[Expr] = []
      for entry in fields {
        let (_, value) = entry
        all.push(value)
      }
      all
    }
    FieldAccess(expr~, ..) => [expr]
    Aggregate(arg~, extra~, order_by~, filter~, ..) => {
      let all : Array[Expr] = []
      match arg {
        Some(value) => all.push(value)
        None => ()
      }
      match extra {
        Some(value) => all.push(value)
        None => ()
      }
      match filter {
        Some(value) => all.push(value)
        None => ()
      }
      for key in order_by {
        all.push(key.expr)
      }
      all
    }
    ExportState(expr~) => [expr]
    Window(arg~, filter~, partition_by~, order_by~, offset~, default_value~, ..) => {
      let all : Array[Expr] = []
      match arg {
        Some(value) => all.push(value)
        None => ()
      }
      match filter {
        Some(value) => all.push(value)
        None => ()
      }
      match offset {
        Some(value) => all.push(value)
        None => ()
      }
      match default_value {
        Some(value) => all.push(value)
        None => ()
      }
      all.append(partition_by)
      for key in order_by {
        all.push(key.expr)
      }
      all
    }
    Lambda(body~, ..) => [body]
    InSubquery(expr~, ..) => [expr]
  }
}

///|
fn parse_or(p : Parser) -> Expr {
  let mut left = parse_and(p)
  while !p.failed() && p.eat_keyword("or") {
    let right = parse_and(p)
    left = Binary(op=Or, left~, right~)
  }
  left
}

///|
fn parse_and(p : Parser) -> Expr {
  let mut left = parse_not(p)
  while !p.failed() && p.eat_keyword("and") {
    let right = parse_not(p)
    left = Binary(op=And, left~, right~)
  }
  left
}

///|
fn parse_not(p : Parser) -> Expr {
  if p.eat_keyword("not") {
    let operand = parse_not(p)
    Unary(op=Not, operand~)
  } else {
    parse_comparison(p)
  }
}

///|
fn parse_comparison(p : Parser) -> Expr {
  // The right operand of every comparison binds at the starts-with level, which DuckDB places
  // above `||` and below every comparison: `'a' || 'b' ^@ 'ab'` is `('a' || 'b') ^@ 'ab'` and
  // `'ab' ^@ 'a' = true` is `('ab' ^@ 'a') = true` (both measured on 2.0.1).
  let left = parse_list_distance(p)
  let op = match p.peek().kind {
    Eq => Some(BinaryOp::Eq)
    NotEq => Some(BinaryOp::NotEq)
    Lt => Some(BinaryOp::Lt)
    LtEq => Some(BinaryOp::LtEq)
    Gt => Some(BinaryOp::Gt)
    GtEq => Some(BinaryOp::GtEq)
    // The LIST containment operators return BOOLEAN and bind like a comparison, which is
    // what makes `[1,2] || [3] @> [3]` group as `([1,2] || [3]) @> [3]`.
    AtGt => Some(BinaryOp::ListContains)
    LtAt => Some(BinaryOp::ListContainedBy)
    AmpAmp => Some(BinaryOp::ListOverlaps)
    _ => None
  }
  match op {
    Some(op) => {
      ignore(p.bump())
      let right = parse_list_distance(p)
      Binary(op~, left~, right~)
    }
    None =>
      // Each of these binds like a comparison operator, so they are all handled here rather
      // than at a lower precedence level.
      if p.at_kind(Tilde) ||
        p.at_kind(TildeStar) ||
        p.at_kind(NotTilde) ||
        p.at_kind(NotTildeStar) {
        // DuckDB's `~`, `~*`, `!~` and `!~*` are regular-expression matches. They desugar to
        // the regexp scalar functions, which own every semantic decision; the parser only
        // decides partial vs full (the session setting) and case sensitivity.
        parse_regex_match(p, left)
      } else if p.at_kind(DoubleTilde) ||
        p.at_kind(DoubleTildeStar) ||
        p.at_kind(NotDoubleTilde) ||
        p.at_kind(NotDoubleTildeStar) {
        // DuckDB's symbolic LIKE family: `~~` is LIKE, `~~*` is ILIKE, and the `!` forms are
        // their negations. They are the same operators as the keywords, not a separate feature.
        let negated = p.at_kind(NotDoubleTilde) || p.at_kind(NotDoubleTildeStar)
        let keyword = if p.at_kind(DoubleTildeStar) ||
          p.at_kind(NotDoubleTildeStar) {
          "ilike"
        } else {
          "like"
        }
        ignore(p.bump())
        // The POSITIVE symbolic forms take ESCAPE (`'a%' ~~ 'a!%' ESCAPE '!'` is true on
        // 2.0.1); the NEGATED ones have no three-argument overload there, so an ESCAPE after
        // one must stay DuckDB's binder error instead of becoming a different call.
        parse_like_operator(p, left, keyword, negated, !negated)
      } else if p.at_kind(Arrow) || p.at_kind(ArrowText) {
        // `->` and `->>` extract from a JSON value. The engine has no JSON type, so the
        // operator is refused by name rather than as an unexpected character.
        p.fail(
          EngineError::NotSupported(
            feature="operator: JSON extraction",
            detail="-> and ->> extract from a JSON value, and this engine has no JSON type",
          ),
        )
        left
      } else if p.at_keyword("like") ||
        p.at_keyword("ilike") ||
        p.at_keyword("glob") {
        parse_like_tail(p, left, false)
      } else if p.at_keyword("similar") {
        parse_similar_to(p, left, false)
      } else if p.eat_keyword("is") {
        let negated = p.eat_keyword("not")
        // The IS family binds like a comparison and every form is a total predicate: none of
        // them is ever NULL, which is why DISTINCT FROM is a node rather than `=` and why
        // the boolean forms desugar onto a COALESCE rather than onto `=`.
        parse_is_predicate(p, left, negated)
      } else if p.eat_keyword("between") {
        let low = parse_starts_with(p)
        p.expect_keyword("and")
        let high = parse_starts_with(p)
        desugar_between(left, low, high, false)
      } else if p.at_keyword("not") {
        // After a complete operand, NOT must introduce NOT BETWEEN or NOT IN.
        ignore(p.bump())
        if p.eat_keyword("between") {
          let low = parse_starts_with(p)
          p.expect_keyword("and")
          let high = parse_starts_with(p)
          desugar_between(left, low, high, true)
        } else if p.at_keyword("like") ||
          p.at_keyword("ilike") ||
          p.at_keyword("glob") {
          parse_like_tail(p, left, true)
        } else if p.at_keyword("similar") {
          parse_similar_to(p, left, true)
        } else if p.eat_keyword("in") {
          desugar_in(p, left, true)
        } else {
          p.fail(
            EngineError::parse_at(
              "expected BETWEEN or IN after NOT",
              p.peek().offset,
            ),
          )
          left
        }
      } else if p.eat_keyword("in") {
        desugar_in(p, left, false)
      } else {
        left
      }
  }
}

///|
/// `left [NOT] LIKE|ILIKE pattern [ESCAPE escape]` and `left [NOT] GLOB pattern`.
///
/// The keyword forms become calls to internal operator names ("like operator", "ilike
/// operator", "glob operator") that cannot be written as identifiers. That keeps the
/// semantics in the scalar registry without inventing a name a user could call as a function:
/// DuckDB has no `like(...)` function either.
fn parse_like_tail(p : Parser, left : Expr, negated : Bool) -> Expr {
  let keyword = match p.upper_keyword() {
    Some(word) => word
    None => ""
  }
  ignore(p.bump())
  parse_like_operator(p, left, keyword, negated, true)
}

///|
/// The body shared by the keyword spellings (LIKE, ILIKE, GLOB) and the symbolic ones
/// (`~~`, `~~*`, `!~~`, `!~~*`) with the operator token already consumed.
///
/// Only the POSITIVE symbolic forms take the ESCAPE clause (measured on 2.0.1: `'a%' ~~
/// 'a!%' ESCAPE '!'` is true); the negated ones have no three-argument overload there, which is
/// what `allow_escape` carries. None of them take ANY/ALL — DuckDB answers "Unsupported
/// comparison ... for ANY/ALL subquery" — so nothing here tries to parse a quantifier.
fn parse_like_operator(
  p : Parser,
  left : Expr,
  keyword : String,
  negated : Bool,
  allow_escape : Bool,
) -> Expr {
  let pattern = parse_starts_with(p)
  let name = if keyword == "glob" {
    "glob operator"
  } else if keyword == "ilike" {
    "ilike operator"
  } else {
    "like operator"
  }
  let args : Array[Expr] = [left, pattern]
  // GLOB has no ESCAPE clause in DuckDB; LIKE and ILIKE do. The NEGATED symbolic forms
  // (`!~~`, `!~~*`) have only the two-argument overload, so a trailing ESCAPE there is a
  // BINDER error and must not be swallowed: the three-argument spelling would answer a
  // question the oracle rejects.
  if allow_escape && keyword != "glob" && p.eat_keyword("escape") {
    args.push(parse_starts_with(p))
  }
  let call = Call(name~, args~, named=[])
  if negated {
    Unary(op=Not, operand=call)
  } else {
    call
  }
}

///|
/// `left [NOT] SIMILAR TO pattern`.
///
/// DuckDB 2.0.1 desugars SIMILAR TO to `regexp_full_match(left, pattern)` — measured on the
/// oracle: `'aaa' SIMILAR TO '.*'` is true and `'aaa' SIMILAR TO 'a%'` is false, so `%` and `_`
/// are NOT wildcards here and `^` is a regex anchor rather than a literal.
fn parse_similar_to(p : Parser, left : Expr, negated : Bool) -> Expr {
  ignore(p.bump())
  p.expect_keyword("to")
  let pattern = parse_starts_with(p)
  let call = Call(name="regexp_full_match", args=[left, pattern], named=[])
  let expr = if negated { Unary(op=Not, operand=call) } else { call }
  parse_is_tail(p, expr)
}

///|
/// `left [NOT] ~|~*|!~|!~* (pattern | ANY(list) | ALL(list))`.
///
/// The partial-vs-full choice is the session setting, read by the parser because the operator
/// is desugared into a scalar call here. ANY/ALL keep their three-valued rules in the scalar
/// implementation instead of being expanded into CASE/list combinators.
fn parse_regex_match(p : Parser, left : Expr) -> Expr {
  let negated = p.at_kind(NotTilde) || p.at_kind(NotTildeStar)
  let case_insensitive = p.at_kind(TildeStar) || p.at_kind(NotTildeStar)
  ignore(p.bump())
  let expr = if at_quantifier(p) {
    let quantifier = match p.peek().kind {
      Ident(word) => word.to_lower()
      _ => ""
    }
    ignore(p.bump())
    ignore(p.bump())
    let patterns = parse_expr(p)
    p.expect_kind(RParen, ")")
    Call(
      name="regex quantifier operator",
      args=[
        left,
        patterns,
        Literal(
          value=Scalar::Bool(case_insensitive),
          logical_type=LogicalType::Boolean,
        ),
        Literal(
          value=Scalar::Bool(p.regex_full),
          logical_type=LogicalType::Boolean,
        ),
        Literal(
          value=Scalar::Bool(quantifier == "all"),
          logical_type=LogicalType::Boolean,
        ),
        Literal(value=Scalar::Bool(negated), logical_type=LogicalType::Boolean),
      ],
      named=[],
    )
  } else {
    let pattern = parse_starts_with(p)
    let name = if p.regex_full { "regexp_full_match" } else { "regexp_matches" }
    let args : Array[Expr] = [left, pattern]
    if case_insensitive {
      args.push(
        Literal(value=Scalar::String("i"), logical_type=LogicalType::Varchar),
      )
    }
    let call = Call(name~, args~, named=[])
    if negated {
      Unary(op=Not, operand=call)
    } else {
      call
    }
  }
  parse_is_tail(p, expr)
}

///|
/// Whether the next tokens start a quantified comparison: `ANY (`, `ALL (` or `SOME (`.
fn at_quantifier(p : Parser) -> Bool {
  match p.peek().kind {
    Ident(word) =>
      (
        word.to_lower() == "any" ||
        word.to_lower() == "all" ||
        word.to_lower() == "some"
      ) &&
      p.peek_at(1).kind == LParen
    _ => false
  }
}

///|
/// `IS [NOT] NULL` / `IS [NOT] DISTINCT FROM` after a regex comparison, which binds looser
/// than the comparison but is handled in the same place for the operator branches that return
/// early.
fn parse_is_tail(p : Parser, expr : Expr) -> Expr {
  if p.eat_keyword("is") {
    let negated = p.eat_keyword("not")
    parse_is_predicate(p, expr, negated)
  } else {
    expr
  }
}

///|
/// The predicate after `IS [NOT]`: NULL, UNKNOWN, TRUE, FALSE, or DISTINCT FROM.
///
/// The two boolean tests are TOTAL predicates, not `=` against a boolean: `NULL IS TRUE` is
/// false while `NULL = TRUE` is NULL, and `42 IS TRUE` is true because the operand is first
/// CAST to BOOLEAN (measured on 2.0.1: `0 IS TRUE` is false, `1.5 IS TRUE` is true, and a
/// value that cannot be cast, such as a DATE, raises the conversion error). Writing the test as
/// `coalesce(CAST(x AS BOOLEAN), false)` is exactly that rule: the cast owns what "truthy"
/// means, and the coalesce turns the remaining NULL into false so the result is never NULL.
/// `IS NOT TRUE` is that predicate negated, which is why it is true for NULL rather than NULL.
///
/// `IS [NOT] UNKNOWN` is `IS [NOT] NULL`: measured on 2.0.1, it accepts a DATE with no cast
/// (`DATE '2020-01-01' IS UNKNOWN` is false) where `IS TRUE` raises the DATE-to-BOOLEAN
/// conversion error, so UNKNOWN must not be routed through the boolean cast.
fn parse_is_predicate(p : Parser, expr : Expr, negated : Bool) -> Expr {
  if p.eat_keyword("distinct") {
    p.expect_keyword("from")
    let other = parse_starts_with(p)
    IsDistinct(expr~, other~, negated~)
  } else if p.eat_keyword("null") || p.eat_keyword("unknown") {
    IsNull(expr~, negated~)
  } else if p.eat_keyword("true") {
    is_boolean_test(expr, negated, true)
  } else if p.eat_keyword("false") {
    is_boolean_test(expr, negated, false)
  } else {
    p.fail(
      EngineError::parse_at(
        "expected NULL, UNKNOWN, TRUE, FALSE or DISTINCT FROM after IS",
        p.peek().offset,
      ),
    )
    expr
  }
}

///|
/// `x IS [NOT] TRUE` / `x IS [NOT] FALSE` as the total test described on
/// `parse_is_predicate`: `coalesce(CAST(x AS BOOLEAN), false)` for TRUE and
/// `coalesce(NOT CAST(x AS BOOLEAN), false)` for FALSE, negated when the spelling says NOT.
fn is_boolean_test(expr : Expr, negated : Bool, truth : Bool) -> Expr {
  let cast = Expr::Cast(expr~, target=LogicalType::Boolean)
  let truthy = if truth { cast } else { Unary(op=Not, operand=cast) }
  let total = Call(
    name="coalesce",
    args=[
      truthy,
      Literal(value=Scalar::Bool(false), logical_type=LogicalType::Boolean),
    ],
    named=[],
  )
  if negated {
    Unary(op=Not, operand=total)
  } else {
    total
  }
}

///|
/// DuckDB's LIST distance operators: `<->` is `list_distance` and `<=>` is
/// `list_cosine_distance`.
///
/// Precedence was measured on 2.0.1: the operator binds TIGHTER than a comparison
/// (`[0.0, 0.0] <-> [3.0, 4.0] = 5.0` is true, so the distance is computed first) and LOOSER
/// than `+` (`[1.0, 2.0] <-> [2.0, 4.0] + 1` groups as `[1.0, 2.0] <-> ([2.0, 4.0] + 1)`, whose
/// Binder error names `+` over a list and an integer). This level sits between the comparison
/// level and the starts-with level, which is exactly that pair of facts.
///
/// The operators DESUGAR to the scalar functions, so the function registry owns the list type
/// rules, the NULL-element errors and the dimension check; the parser only decides grouping.
fn parse_list_distance(p : Parser) -> Expr {
  let mut left = parse_starts_with(p)
  while !p.failed() {
    if p.at_kind(LtMinusGt) {
      ignore(p.bump())
      let right = parse_starts_with(p)
      left = Call(name="list_distance", args=[left, right], named=[])
    } else if p.at_kind(LtEqGt) {
      ignore(p.bump())
      let right = parse_starts_with(p)
      left = Call(name="list_cosine_distance", args=[left, right], named=[])
    } else {
      break
    }
  }
  left
}

///|
/// `^@`, DuckDB's starts-with operator. It binds looser than `||` and tighter than every
/// comparison, and is left-associative: `'ab' ^@ 'a' ^@ 'a'` is `('ab' ^@ 'a') ^@ 'a'`, which
/// is a Binder error because the left side is BOOLEAN (measured on 2.0.1). It desugars to
/// STARTS_WITH, the scalar function that owns the NULL and UTF-8 rules.
fn parse_starts_with(p : Parser) -> Expr {
  let mut left = parse_concat(p)
  while !p.failed() && p.eat_kind(CaretAt) {
    let right = parse_concat(p)
    left = Call(name="starts_with", args=[left, right], named=[])
  }
  left
}

///|
/// `||`, string concatenation and LIST concatenation. It binds looser than the bitwise
/// operators and tighter than a comparison, which oracle-checked grouping confirms:
/// `1 & 2 || 'x'` is `'0x'`, and `'a' || 'b' = 'ab'` is true.
fn parse_concat(p : Parser) -> Expr {
  let mut left = parse_bitwise(p)
  while !p.failed() && p.at_kind(Concat) {
    ignore(p.bump())
    let right = parse_bitwise(p)
    left = Binary(op=Concat, left~, right~)
  }
  left
}

///|
/// `&` and `|`. DuckDB gives both the SAME precedence and left associativity:
/// `4 | 1 & 3` is `(4 | 1) & 3` = 1, not `4 | (1 & 3)` = 5. They bind tighter than `||`
/// and looser than a shift.
fn parse_bitwise(p : Parser) -> Expr {
  let mut left = parse_shift(p)
  while !p.failed() && (p.at_kind(Amp) || p.at_kind(Pipe)) {
    let op = if p.eat_kind(Amp) {
      BitAnd
    } else {
      ignore(p.bump())
      BitOr
    }
    let right = parse_shift(p)
    left = Binary(op~, left~, right~)
  }
  left
}

///|
/// `<<` and `>>`. A shift binds looser than arithmetic — `8 >> 1 + 1` is `8 >> 2` — and
/// tighter than the bitwise operators.
fn parse_shift(p : Parser) -> Expr {
  let mut left = parse_additive(p)
  while !p.failed() && (p.at_kind(ShiftLeft) || p.at_kind(ShiftRight)) {
    let op = if p.eat_kind(ShiftLeft) {
      BinaryOp::ShiftLeft
    } else {
      ignore(p.bump())
      BinaryOp::ShiftRight
    }
    let right = parse_additive(p)
    left = Binary(op~, left~, right~)
  }
  left
}

///|
fn parse_additive(p : Parser) -> Expr {
  let mut left = parse_multiplicative(p)
  while !p.failed() && (p.at_kind(Plus) || p.at_kind(Minus)) {
    let op = if p.eat_kind(Plus) {
      Add
    } else {
      ignore(p.bump())
      Subtract
    }
    let right = parse_multiplicative(p)
    left = Binary(op~, left~, right~)
  }
  left
}

///|
fn parse_multiplicative(p : Parser) -> Expr {
  let mut left = parse_power(p)
  while !p.failed() &&
        (
          p.at_kind(Star) ||
          p.at_kind(DoubleSlash) ||
          p.at_kind(Slash) ||
          p.at_kind(Percent)
        ) {
    let op = if p.eat_kind(Star) {
      Multiply
    } else if p.eat_kind(DoubleSlash) {
      IntDivide
    } else if p.eat_kind(Slash) {
      Divide
    } else {
      ignore(p.bump())
      Modulo
    }
    let right = parse_power(p)
    left = Binary(op~, left~, right~)
  }
  left
}

///|
/// `^` and `**`: DuckDB's exponentiation. It binds looser than unary minus (`-2 ^ 2` is
/// `(-2) ^ 2` = 4, not `-(2 ^ 2)`) and tighter than `*`, and is left-associative
/// (`2 ^ 3 ^ 2` is 64). It desugars to POW, which is the same DOUBLE template: the operator's
/// only candidate in 2.0.1 is `"^"(x DOUBLE, y DOUBLE) -> DOUBLE`, and every integer, FLOAT,
/// DECIMAL, BIGNUM and untyped NULL operand reaches it through DuckDB's implicit cast.
fn parse_power(p : Parser) -> Expr {
  let mut left = parse_unary(p)
  while !p.failed() && p.eat_kind(Caret) {
    let right = parse_unary(p)
    left = Call(name="pow", args=[left, right], named=[])
  }
  left
}

///|
fn parse_unary(p : Parser) -> Expr {
  if p.eat_kind(Minus) {
    // `-9223372036854775808` is BIGINT's minimum and DuckDB types it BIGINT. The lexer keeps the
    // sign separate, so the positive literal 9223372036854775808 is what gets parsed, and it does
    // not fit in Int64. Folding the sign back is done only for that out-of-range case: folding it
    // for every number would re-type `-2147483648` as INTEGER, while DuckDB calls it BIGINT.
    match p.peek().kind {
      Number(text) =>
        match (Some(@str.parse_int64(text)) catch { _ => None }) {
          Some(_) => ()
          None =>
            match (Some(@str.parse_int64("-" + text)) catch { _ => None }) {
              Some(value) => {
                ignore(p.bump())
                // The folded literal is a complete operand, so any `::` casts that follow it
                // still belong to it. Returning the bare literal here used to leave
                // `-9223372036854775808::DOUBLE` with a trailing `::DOUBLE`, which surfaced as
                // `expected AS` in `CAST(... AS BIGINT)` and as `expected )` inside a call.
                return parse_cast_tail(
                  p,
                  Literal(value=Scalar::Int(value), logical_type=BigInt),
                )
              }
              None =>
                // Neither sign fits in 64 bits, but the negated value may still be exactly
                // HUGEINT's minimum. Folding it here is what lets
                // `-170141183460469231731687303715884105728` be a literal at all: the positive
                // magnitude is 2^127, one past HUGEINT's maximum, so parsing the magnitude
                // first and negating afterwards can only fail.
                match parse_hugeint_literal(text, true) {
                  Some(value) => {
                    ignore(p.bump())
                    return parse_cast_tail(
                      p,
                      Literal(value~, logical_type=HugeInt),
                    )
                  }
                  None => ()
                }
            }
        }
      _ => ()
    }
    let operand = parse_unary(p)
    Unary(op=Negate, operand~)
  } else if p.eat_kind(Plus) {
    let operand = parse_unary(p)
    Unary(op=Plus, operand~)
  } else if p.eat_kind(Tilde) {
    // Prefix `~` is bitwise NOT; the infix form is a regex match and is refused in
    // parse_comparison, where an infix operator is the only thing it can be.
    let operand = parse_unary(p)
    Unary(op=BitNot, operand~)
  } else {
    parse_postfix(p)
  }
}

///|
fn parse_postfix(p : Parser) -> Expr {
  parse_cast_tail(p, parse_primary(p))
}

///|
/// Parse the elements of a `[...]` / `ARRAY[...]` literal, with the opening bracket consumed.
///
/// Shared by both spellings so the two cannot disagree about grouping, nesting or the empty
/// list. The closing bracket is expected here rather than by the caller.
fn parse_list_literal_elements(p : Parser) -> Expr {
  let elements : Array[Expr] = []
  while !p.failed() && !p.at_kind(RBracket) {
    elements.push(parse_expr(p))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RBracket, "]")
  ListLiteral(elements~)
}

///|
/// `MAP {key: value, ...}`, after `MAP` and `{` have been consumed.
///
/// The keys and values are interleaved into one argument list of the internal call
/// `"map literal"`. That keeps the AST's expression grammar unchanged -- every walker already
/// handles `Call` -- while the binder and the scalar registry own the pairing rule and the type
/// deduction. A trailing comma is not accepted, matching the oracle (`MAP {1: 2,}` is a parse
/// error there).
fn parse_map_literal(p : Parser) -> Expr {
  let args : Array[Expr] = []
  while !p.failed() && !p.at_kind(RBrace) {
    args.push(parse_expr(p))
    p.expect_kind(Colon, ":")
    args.push(parse_expr(p))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RBrace, "}")
  Call(name="map literal", args~, named=[])
}

///|
/// Consume any `::type` casts and `.field` reads that follow an already-parsed operand.
///
/// Split out of `parse_postfix` because a sign-folded numeric literal is produced by
/// `parse_unary` and still needs its casts parsed (parse-grammar), and because a struct
/// literal or a qualified field chain is an operand with postfix operators attached too
/// (feat/struct-type). Both features share this one tail loop instead of two paths.
fn parse_cast_tail(p : Parser, initial : Expr) -> Expr {
  let mut expr = initial
  while !p.failed() {
    if p.at_keyword("collate") {
      // `expr COLLATE <collation>`. The clause is parsed as an internal call node so every
      // existing walker keeps seeing an ordinary expression: the binder validates the name and
      // the operand type, and the planner turns it into the comparison/normalisation key the
      // collation means. The collation name is DATA on the right, not an expression evaluated
      // per row.
      ignore(p.bump())
      let collation = parse_collation_name(p)
      if !p.failed() {
        expr = Call(
          name=collate_node_name,
          args=[
            expr,
            Literal(
              value=Scalar::String(collation),
              logical_type=LogicalType::Varchar,
            ),
          ],
          named=[],
        )
      } else {
        break
      }
    } else if p.eat_kind(Cast) {
      let target = parse_type(p)
      expr = Cast(expr~, target~)
    } else if p.eat_kind(LBracket) {
      // `x[i]` and `x[begin:end]`. They are POSTFIX here, so a cast written before them cannot
      // swallow the bracket: `NULL::VARCHAR[1:2]` dies in parse_type on the type suffix, which is
      // exactly DuckDB's rule (`x::TYPE[1:3]` is a parser error; wrap the cast in parentheses).
      expr = parse_subscript(p, expr)
    } else if p.eat_kind(Dot) {
      // A field read written after a value: {'a': 1}.a, or the second step of s.child_stats.min.
      // The first step, a bare name followed by one dot, is parsed in the primary path as a
      // qualified column reference, because table.column must keep meaning what it did.
      let field = match p.peek().kind {
        Ident(name) => {
          ignore(p.bump())
          name
        }
        _ => {
          p.fail(
            EngineError::parse_at(
              "expected a field name after '.'",
              p.peek().offset,
            ),
          )
          ""
        }
      }
      if p.at_kind(LParen) {
        // `expr.method(args)` is DuckDB's method-call spelling for a function whose first
        // argument is the left-hand value. It is the same node an ordinary call builds, with the
        // receiver prepended positionally (measured on 2.0.1:
        // `list_distinct([1,1,2]).list_sort()` is [1, 2]).
        expr = parse_method_call(p, expr, field)
      } else {
        expr = FieldAccess(expr~, field~)
      }
    } else {
      break
    }
  }
  expr
}

///|
/// The dotted collation name after `COLLATE`: one identifier, then any number of `.name`
/// segments (`NOCASE.NFC`). The segments are kept in written order; the binder decides which
/// names exist and the planner applies them in that order.
fn parse_collation_name(p : Parser) -> String {
  let mut text = match p.peek().kind {
    Ident(name) => {
      ignore(p.bump())
      name
    }
    _ => {
      p.fail(
        EngineError::parse_at("expected a collation name", p.peek().offset),
      )
      ""
    }
  }
  while !p.failed() && p.eat_kind(Dot) {
    match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        text = text + "." + name
      }
      _ =>
        p.fail(
          EngineError::parse_at(
            "expected a collation name after '.'",
            p.peek().offset,
          ),
        )
    }
  }
  text
}

///|
/// One `[...]` subscript or slice after an operand, with the opening bracket already consumed.
///
/// A single index becomes `array_extract`, whose rules this engine already has and which DuckDB
/// itself names in the binder error for `x[i]` (1-based, 0 selects nothing, a negative index
/// counts from the end). A slice is a DIFFERENT operation: DuckDB's `x[begin:end]` is
/// array_slice, where begin below 1 clamps to 1, end past the length clamps to the length, and
/// begin > end is empty. `'hello'[0:2]` is 'he' while `'hello'[0]` is '', so the two are never
/// routed through the same node. The open end is carried by the CALL'S ARITY, not by a NULL:
/// `s[2:]` is "to the end" while `s[2:NULL]` is NULL.
fn parse_subscript(p : Parser, base : Expr) -> Expr {
  if p.at_kind(RBracket) {
    p.fail(
      EngineError::parse_at(
        "empty subscript '[]' is not allowed",
        p.peek().offset,
      ),
    )
    ignore(p.bump())
    return base
  }
  let mut begin : Expr? = None
  if !p.eat_kind(Colon) {
    begin = Some(parse_expr(p))
    if p.eat_kind(RBracket) {
      // A single subscript. `base[index]` is `array_extract(base, index)`, including its
      // out-of-range answer (the empty string for VARCHAR, NULL for a LIST).
      return match begin {
        Some(index) => Call(name="array_extract", args=[base, index], named=[])
        None => base
      }
    }
    p.expect_kind(Colon, ":")
  }
  let end : Expr? = if p.at_kind(RBracket) { None } else { Some(parse_expr(p)) }
  if p.at_kind(Colon) {
    // DuckDB has strided slices for LISTs and refuses them for strings; this engine implements
    // neither, so the stride is refused by name rather than silently dropped.
    p.fail(
      EngineError::NotSupported(
        feature="slice with step",
        detail="x[begin:end:step] needs strided slicing, which this engine does not implement",
      ),
    )
    ignore(p.bump())
    if !p.at_kind(RBracket) {
      ignore(parse_expr(p))
    }
    ignore(p.eat_kind(RBracket))
    return base
  }
  p.expect_kind(RBracket, "]")
  // An omitted begin is 1 for both strings and lists, so it is written as such. An omitted end
  // is the source's own length, which only execution knows, so it is the two-argument form.
  let start = match begin {
    Some(value) => value
    None => Literal(value=Scalar::Int(1L), logical_type=LogicalType::Integer)
  }
  match end {
    Some(stop) =>
      Call(name="slice operator", args=[base, start, stop], named=[])
    None => Call(name="slice operator", args=[base, start], named=[])
  }
}

///|
/// The logical type a typed-literal keyword names, or `None` when the word is not one.
fn temporal_literal_type(lower : String) -> LogicalType? {
  match lower {
    "date" => Some(Date)
    "timestamp" => Some(Timestamp)
    "timestamp_s" => Some(TimestampS)
    "timestamp_ms" => Some(TimestampMs)
    "timestamp_ns" => Some(TimestampNs)
    "timestamptz" => Some(TimestampTz)
    "timestamptz_ns" => Some(TimestampTzNs)
    "time" => Some(Time)
    "time_ns" => Some(TimeNs)
    "timetz" => Some(TimeTz)
    _ => None
  }
}

///|
/// Whether a token is the identifier `word`, case-insensitively.
fn token_is_keyword(token : Token, word : String) -> Bool {
  match token.kind {
    Ident(text) => text.to_lower() == word
    _ => false
  }
}

///|
/// A typed temporal literal at the current position, consuming it, or `None` to leave the
/// token stream untouched.
///
/// Beyond the one-word spellings, DuckDB accepts the multi-word `TIMESTAMP WITH TIME ZONE` and
/// `TIME WITH TIME ZONE` before a literal. A multi-word type that fell through to the ordinary
/// identifier path would surface as a Parser error, which is phantom-pass material for any
/// `statement error` step, so it is recognised here.
fn temporal_literal_here(p : Parser, lower : String) -> (LogicalType, String)? {
  match p.peek_at(1).kind {
    String(text) =>
      match temporal_literal_type(lower) {
        Some(target) => {
          ignore(p.bump())
          ignore(p.bump())
          Some((target, text))
        }
        None => None
      }
    _ =>
      if (lower == "timestamp" || lower == "time") &&
        token_is_keyword(p.peek_at(1), "with") &&
        token_is_keyword(p.peek_at(2), "time") &&
        token_is_keyword(p.peek_at(3), "zone") {
        match p.peek_at(4).kind {
          String(text) => {
            ignore(p.bump())
            ignore(p.bump())
            ignore(p.bump())
            ignore(p.bump())
            ignore(p.bump())
            Some(
              (if lower == "timestamp" { TimestampTz } else { TimeTz }, text),
            )
          }
          _ => None
        }
      } else {
        None
      }
  }
}

///|
/// The scalar a typed temporal literal produces, or `None` for a malformed text.
fn literal_temporal_scalar(target : LogicalType, text : String) -> Scalar? {
  match target {
    Date =>
      match parse_date_literal(text) {
        Some(days) => Some(Scalar::Date(days))
        None => None
      }
    Timestamp =>
      match parse_timestamp_literal(text) {
        Some(micros) => Some(Scalar::Timestamp(micros))
        None => None
      }
    _ =>
      match temporal_kind_of_type(target) {
        Some(kind) =>
          match parse_temporal_text(text, kind) {
            Some(parts) =>
              Some(Scalar::Temporal(kind~, value=parts.0, offset=parts.1))
            None => None
          }
        None => None
      }
  }
}

///|

///|
/// Whether the tokens at the cursor start a `lambda` expression: `lambda x: ...` or
/// `lambda x, i: ...`.
///
/// The lookahead is what keeps a column literally named `lambda` readable: without a following
/// parameter name and `:` the name stays an ordinary column reference.
fn lambda_here(p : Parser) -> Bool {
  if !p.at_keyword("lambda") {
    return false
  }
  // Parameter names, comma separated, then `:`. Any NUMBER of names is accepted here so an
  // over-arity lambda reaches the binder and gets the pin's own arity error instead of a
  // confusing parse error at the second parameter.
  let mut index = 1
  match p.peek_at(index).kind {
    Ident(_) => index = index + 1
    _ => return false
  }
  while true {
    match p.peek_at(index).kind {
      Colon => return true
      Comma =>
        match p.peek_at(index + 1).kind {
          Ident(_) => index = index + 2
          _ => return false
        }
      _ => return false
    }
  }
  false
}

///|
/// `lambda x[, i]: body`. The body is a full expression, so `lambda x: x + 1` extends to the
/// end of the enclosing expression or argument, which is where DuckDB's grammar stops too.
///
/// The parameters are kept in written order: the first is the list ELEMENT and the second, when
/// written, its 1-based INDEX. DuckDB rejects a third parameter ("This lambda function only
/// supports up to two lambda parameters!"), which the binder enforces per function.
fn parse_lambda_expression(p : Parser) -> Expr {
  ignore(p.bump())
  let params : Array[String] = []
  match p.peek().kind {
    Ident(name) => {
      ignore(p.bump())
      params.push(name)
    }
    _ =>
      p.fail(
        EngineError::parse_at(
          "expected a lambda parameter name",
          p.peek().offset,
        ),
      )
  }
  while !p.failed() && p.eat_kind(Comma) {
    match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        params.push(name)
      }
      _ =>
        p.fail(
          EngineError::parse_at(
            "expected a lambda parameter name",
            p.peek().offset,
          ),
        )
    }
  }
  p.expect_kind(Colon, ":")
  let body = parse_expr(p)
  Lambda(params~, body~)
}

///|
/// Whether `name` is a higher-order list function whose SECOND argument is a lambda.
///
/// DuckDB registers three spellings each: `list_transform`/`array_transform`/`apply`
/// (`list_apply` is an alias too), `list_filter`/`array_filter`/`filter`, and
/// `list_reduce`/`array_reduce`/`reduce`. Only these take a lambda, so only these get the
/// arrow-spelling check below.
fn at_lambda_argument(name : String) -> Bool {
  match name {
    "list_transform"
    | "array_transform"
    | "list_apply"
    | "apply"
    | "list_filter"
    | "array_filter"
    | "filter"
    | "list_reduce"
    | "array_reduce"
    | "reduce" => true
    _ => false
  }
}

///|
/// Whether the tokens at the cursor are a lambda written in the DEPRECATED arrow spelling:
/// `x -> ...`, `(x) -> ...`, or `(x, y) -> ...`.
///
/// The pin (2.0.1) does not execute this spelling; it raises a Binder error telling the writer
/// to move to `lambda x: ...`. Recognising the shape lets the parser raise the same rejection
/// instead of letting the `->` fall through to JSON extraction, which is a different question.
fn arrow_lambda_here(p : Parser) -> Bool {
  match p.peek().kind {
    Ident(_) => p.peek_at(1).kind == Arrow
    LParen =>
      match (p.peek_at(1).kind, p.peek_at(2).kind) {
        (Ident(_), RParen) => p.peek_at(3).kind == Arrow
        (Ident(_), Comma) =>
          match (p.peek_at(3).kind, p.peek_at(4).kind) {
            (Ident(_), RParen) => p.peek_at(5).kind == Arrow
            _ => false
          }
        _ => false
      }
    _ => false
  }
}

///|
fn parse_primary(p : Parser) -> Expr {
  match p.peek().kind {
    Number(text) => {
      ignore(p.bump())
      match parse_numeric_literal(text) {
        Ok((value, logical_type)) => Literal(value~, logical_type~)
        Err(error) => {
          p.fail(error)
          Literal(value=Scalar::Null, logical_type=LogicalType::Null)
        }
      }
    }
    String(text) => {
      ignore(p.bump())
      Literal(value=Scalar::String(text), logical_type=LogicalType::Varchar)
    }
    LParen => {
      ignore(p.bump())
      // `(SELECT ...)` is a scalar subquery: its value is the single row the inner query
      // returns. Which value that is needs the catalog, so the parser keeps the body as its own
      // source text and the resolver that runs before binding executes it.
      //
      // The body is parsed HERE as well, for two reasons: an error inside it must be reported
      // where it was written (with the statement's own offsets), and a body the parser accepts
      // is then guaranteed to re-parse, which is what the resolver relies on.
      if p.at_keyword("select") {
        let start = p.peek().offset
        let cte_refs_before = p.cte_refs
        ignore(parse_select(p))
        // The body is stored as TEXT and re-parsed by the resolver, which runs outside the
        // statement's parse, so a body that named a CTE would re-parse as a missing table. The
        // counter is the exact test for that shape: it counts the CTE substitutions this body
        // performed. When it fired, the visible WITH list is carried on the node as TEXT and
        // re-registered by the resolver before the body is parsed, so every name the body used
        // resolves to the same definition again.
        let mut ctes : Array[(String, Array[String], String)] = []
        if p.cte_refs > cte_refs_before {
          match p.scalar_subquery_ctes() {
            Some(list) => ctes = list
            None =>
              // One visible CTE is a WITH RECURSIVE body, whose self-reference is only
              // recognised inside the parser's recursive scope and therefore cannot be
              // re-parsed as a standalone definition. Refused by name rather than reported as
              // `table '<name>' does not exist` later.
              p.fail(
                EngineError::NotSupported(
                  feature="scalar subquery over a WITH clause",
                  detail="a scalar subquery is recorded as its own source text and re-parsed by the resolver; this statement's WITH list contains a recursive CTE, whose body cannot be re-registered as a standalone definition, so the CTE scope cannot be carried into that re-parse",
                ),
              )
          }
        }
        let end = p.peek().offset
        let text = slice_chars(p.chars, start, end)
        p.expect_kind(RParen, ")")
        return ScalarSubquery(text~, ctes~)
      }
      let inner = parse_expr(p)
      // `(a, b)` is DuckDB's TUPLE literal, the same value ROW(a, b) builds: the fields are
      // positional and unnamed, its type is TUPLE(T1, T2), and it casts positionally to a
      // STRUCT. It is desugared onto the same call so one rule covers both spellings (measured
      // on 2.0.1: typeof(('a', 1)) is TUPLE(VARCHAR, INTEGER) and INSERT INTO a struct column
      // accepts ('a', ['sunny'])).
      if p.at_kind(Comma) {
        let elements : Array[Expr] = [inner]
        while p.eat_kind(Comma) {
          elements.push(parse_expr(p))
        }
        p.expect_kind(RParen, ")")
        return Call(name="row", args=elements, named=[])
      }
      p.expect_kind(RParen, ")")
      inner
    }
    Ident(name) =>
      // `ARRAY[1, 2]` is DuckDB's second spelling of a list literal, and a bare `array` is a
      // reserved word there, so the bracket always belongs to the literal: `CREATE TABLE
      // t(array INTEGER[])` is a syntax error on 2.0.1 while `ARRAY[1] + ARRAY[2]` is
      // `[1, 2]`. Without this arm `ARRAY` was read as a column name and the statement failed
      // to parse at the following `[`.
      if name.to_lower() == "array" && p.peek_at(1).kind == LBracket {
        ignore(p.bump())
        ignore(p.bump())
        parse_list_literal_elements(p)
      } else if name.to_lower() == "array" && p.peek_at(1).kind == LParen {
        // `ARRAY(SELECT ...)` is DuckDB's LIST-from-subquery constructor, and a SUBQUERY is the
        // only argument shape it accepts: measured on 2.0.1, `array(1, 2)` and `array()` are
        // syntax errors and `list(SELECT 1)` does not exist. The body is kept as its own source
        // text and re-parsed by the resolver, exactly like a scalar subquery's, for the same
        // `Expr`-derives-`Eq` reason. It may read the outer row, which the resolver honours per
        // binding.
        ignore(p.bump())
        ignore(p.bump())
        let body = if p.at_keyword("select") {
          let start = p.peek().offset
          let cte_refs_before = p.cte_refs
          ignore(parse_select(p))
          if p.cte_refs > cte_refs_before {
            p.fail(
              EngineError::NotSupported(
                feature="ARRAY(SELECT ...) over a WITH clause",
                detail="the body is recorded as its own source text and re-parsed by the resolver, which runs where the enclosing statement's WITH names are no longer in scope; carrying the CTE scope into that re-parse is not implemented",
              ),
            )
          }
          let end = p.peek().offset
          ArraySubquery(text=slice_chars(p.chars, start, end))
        } else {
          // `array((SELECT ...))` is the same constructor written around a parenthesised
          // subquery, which 2.0.1 accepts; anything else is the syntax error it reports.
          match parse_expr(p) {
            // The ARRAY node carries no WITH scope, so a body that relied on one keeps the
            // named refusal instead of re-parsing as a missing table later.
            ScalarSubquery(text~, ctes~) =>
              if ctes.length() > 0 {
                p.fail(
                  EngineError::NotSupported(
                    feature="ARRAY(SELECT ...) over a WITH clause",
                    detail="the body is recorded as its own source text and re-parsed by the resolver, which runs where the enclosing statement's WITH names are no longer in scope; carrying the CTE scope into that re-parse is not implemented",
                  ),
                )
                ArraySubquery(text~)
              } else {
                ArraySubquery(text~)
              }
            other => {
              p.fail(
                EngineError::parse_at(
                  "expected a subquery after array(",
                  p.peek().offset,
                ),
              )
              other
            }
          }
        }
        p.expect_kind(RParen, ")")
        body
        // `MAP {key: value, ...}` is DuckDB's map literal. Like ARRAY[...], the identifier only
        // becomes a constructor when the brace follows; a column named `map` still binds as one.
        // The node is the internal call `"map literal"` (a name no identifier can spell, as with
        // `"slice operator"`), so every expression walker sees an ordinary call over its keys and
        // values instead of a second literal grammar.
      } else if name.to_lower() == "map" && p.peek_at(1).kind == LBrace {
        ignore(p.bump())
        ignore(p.bump())
        parse_map_literal(p)
      } else {
        parse_ident_or_keyword_primary(p)
      }
    LBracket => {
      ignore(p.bump())
      parse_list_literal_elements(p)
    }
    LBrace => {
      ignore(p.bump())
      let fields : Array[(String, Expr)] = []
      while !p.failed() && !p.at_kind(RBrace) {
        // A field name is a STRING literal ({'a': 1}) or an unquoted identifier ({a: 1}).
        // Oracle-checked on 2.0.1: both spellings produce the same struct_pack fields, and a
        // RESERVED word as the unquoted form is a syntax error there (`SELECT {select: 1}`),
        // so it stays a parse error here rather than becoming a silently accepted third form.
        let name = match p.peek().kind {
          String(text) => {
            ignore(p.bump())
            text
          }
          Ident(text) =>
            if is_reserved_word(text.to_lower()) {
              p.fail(
                EngineError::parse_at(
                  "expected a struct field name",
                  p.peek().offset,
                ),
              )
              ""
            } else {
              ignore(p.bump())
              text
            }
          _ => {
            p.fail(
              EngineError::parse_at(
                "expected a struct field name string",
                p.peek().offset,
              ),
            )
            ""
          }
        }
        p.expect_kind(Colon, ":")
        fields.push((name, parse_expr(p)))
        if !p.eat_kind(Comma) {
          break
        }
      }
      p.expect_kind(RBrace, "}")
      StructLiteral(fields~)
    }
    _ => {
      p.fail(EngineError::parse_at("expected an expression", p.peek().offset))
      Literal(value=Scalar::Null, logical_type=LogicalType::Null)
    }
  }
}

///|
fn parse_ident_or_keyword_primary(p : Parser) -> Expr {
  let word = match p.peek().kind {
    Ident(name) => name
    _ => ""
  }
  let lower = word.to_lower()
  // `lambda x: body` -- DuckDB's lambda expression. Parsed here so it is available anywhere an
  // expression is, and bound only as a higher-order function's argument (see bind_expr).
  if lambda_here(p) {
    return parse_lambda_expression(p)
  }
  // `DATE 'YYYY-MM-DD'` and `TIMESTAMP '...'` literals. The lookahead is what keeps a column
  // named `date` working: the keyword is only consumed when a string literal follows it.
  let follows_string = match p.peek_at(1).kind {
    String(_) => true
    _ => false
  }
  let follows_number = match p.peek_at(1).kind {
    Number(_) => true
    _ => false
  }
  if lower == "case" {
    ignore(p.bump())
    return parse_case(p)
  }
  // `INTERVAL (expr) unit` -- an interval amount computed at run time. It is desugared into the
  // engine's internal amount constructor, whose first argument is evaluated per row and whose
  // unit is a literal beside it. The unit word is validated HERE, where DuckDB's parser also
  // accepts only the full unit names; a word outside that set is a parse error, not a refusal,
  // because the oracle has no such interval either.
  if lower == "interval" && p.peek_at(1).kind == LParen {
    let offset = p.peek().offset
    ignore(p.bump())
    ignore(p.bump())
    let amount = parse_expr(p)
    if p.failed() {
      return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
    }
    p.expect_kind(RParen, ")")
    let unit_word = match p.peek().kind {
      Ident(word) => word
      _ => {
        p.fail(
          EngineError::parse_at(
            "expected a unit after the interval amount",
            p.peek().offset,
          ),
        )
        ""
      }
    }
    if p.failed() {
      return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
    }
    ignore(p.bump())
    let unit = unit_word.to_lower()
    match interval_amount_unit_of(unit) {
      Some(_) => ()
      None => {
        p.fail(
          EngineError::parse_at(
            "unexpected interval unit '" + unit_word + "'",
            offset,
          ),
        )
        return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
      }
    }
    return Call(
      name=interval_amount_call(),
      args=[amount, Literal(value=Scalar::String(unit), logical_type=Varchar)],
      named=[],
    )
  }
  // `INTERVAL '1 day'` and DuckDB's shorthand `INTERVAL 1 DAY`. As with DATE, the lookahead
  // keeps a column named `interval` working when no literal follows.
  if lower == "interval" && (follows_string || follows_number) {
    let offset = p.peek().offset
    let mut appended_unit = false
    let text = if follows_string {
      let amount = match p.peek_at(1).kind {
        String(t) => t
        _ => ""
      }
      match p.peek_at(2).kind {
        Ident(unit) =>
          // Only a word that IS an interval unit is consumed: `INTERVAL '1 day' AS x` must not
          // swallow `AS`. An unknown unit is left to the interval parser's own refusal.
          match interval_unit_of(unit.to_lower()) {
            Some(_) => {
              appended_unit = true
              amount + " " + unit
            }
            None => amount
          }
        _ => amount
      }
    } else {
      let number = match p.peek_at(1).kind {
        Number(t) => t
        _ => ""
      }
      let unit = match p.peek_at(2).kind {
        Ident(u) => u
        _ => ""
      }
      number + " " + unit
    }
    ignore(p.bump())
    ignore(p.bump())
    if follows_string {
      if appended_unit {
        ignore(p.bump())
      }
    } else {
      // The shorthand is exactly one `<number> <unit>` pair; anything else becomes part of
      // the text handed to the parser, which then refuses it explicitly.
      let has_unit = match p.peek().kind {
        Ident(_) => true
        _ => false
      }
      if has_unit {
        ignore(p.bump())
      }
    }
    match parse_interval_literal(text) {
      Some(value) =>
        return Literal(
          value=Scalar::Interval(value),
          logical_type=LogicalType::Interval,
        )
      None => ()
    }
    p.fail(
      EngineError::parse_at("malformed interval literal '" + text + "'", offset),
    )
    return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
  }
  // `BLOB '\x00'` is a typed literal. The lookahead keeps a column named `blob` readable;
  // when a string DOES follow, its escapes are decoded with the SAME decoder the
  // VARCHAR-to-BLOB cast uses, so `BLOB 'x'` and `'x'::BLOB` cannot disagree. An invalid
  // escape is a CONVERSION error, which is the category the oracle reports for both spellings.
  if lower == "blob" && follows_string {
    let text = match p.peek_at(1).kind {
      String(t) => t
      _ => ""
    }
    ignore(p.bump())
    ignore(p.bump())
    // The decoder raises a CONVERSION error (the category the oracle reports). The parser
    // records failures instead of raising, so the error is parked on the parser and the
    // statement fails with the decoder's own message.
    let decoded = blob_from_varchar(text) catch {
      error => {
        p.fail(error)
        Bytes::make(0, b'\x00')
      }
    }
    return Literal(value=Scalar::Blob(decoded), logical_type=LogicalType::Blob)
  }
  // Typed temporal literals: `DATE '...'`, `TIMESTAMP '...'`, `TIMESTAMP_S/MS/NS '...'`,
  // `TIMESTAMPTZ[_NS] '...'`, `TIME[_NS] '...'` and `TIMETZ '...'`, plus DuckDB's multi-word
  // `TIMESTAMP WITH TIME ZONE '...'` / `TIME WITH TIME ZONE '...'`. Every spelling goes through
  // the SAME parser the CAST path uses, so `DATE 'x'`, `'x'::DATE` and `TRY_CAST('x' AS DATE)`
  // cannot disagree. A malformed text stays a parse error, which is what the corpus's
  // `parse: malformed date or timestamp literal 'infinity'` bucket measured before the
  // infinity sentinels were parsed.
  let literal_type_and_text = temporal_literal_here(p, lower)
  if literal_type_and_text is Some(literal) {
    let (target, text) = literal
    match literal_temporal_scalar(target, text) {
      Some(value) => return Literal(value~, logical_type=target)
      None => ()
    }
    p.fail(
      EngineError::parse_at(
        "malformed temporal literal '" + text + "'",
        p.peek().offset,
      ),
    )
    return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
  }
  // `<type> '<text>'` is DuckDB's typed literal, and its rule is CAST(<text> AS <type>): the
  // cast machinery owns the value rule for every type this engine has, and typeof sees the
  // cast's declared type. Handling it generically is what makes DECIMAL(4,2) '1.23',
  // NUMERIC(10,2) '5.5', VARCHAR(5) '12345', CHARACTER VARYING 'text', NATIONAL CHARACTER 'x',
  // INTEGER[] '[1,2,3]' and STRUCT(a INTEGER) '{"a": 42}' all work with one rule.
  if typed_literal_here(p, lower) {
    let target = parse_type(p)
    let text = match p.peek().kind {
      String(t) => t
      _ => ""
    }
    ignore(p.bump())
    return Cast(
      expr=Literal(
        value=Scalar::String(text),
        logical_type=LogicalType::Varchar,
      ),
      target~,
    )
  }
  // `OVERLAY(string PLACING replacement FROM start [FOR count])` and
  // `SUBSTRING(string FROM start [FOR count])` are spelled with keywords, not commas. The
  // standard forms desugar onto the ordinary calls `overlay(s, r, start[, count])` and
  // `substring(s, start[, count])`, so the scalar registry owns the semantics and the
  // parser only owns the spelling.
  if (lower == "overlay" || lower == "substring") && p.peek_at(1).kind == LParen {
    ignore(p.bump())
    ignore(p.bump())
    return parse_standard_string_call(p, lower)
  }
  // `POSITION(substring IN string)` is spelled with the IN keyword, and its comma form
  // `position(substring, string)` is the two-argument call. Both are DuckDB's aliases of
  // strpos(string, substring), measured on 2.0.1 including the UTF-8 and empty-needle cases:
  // position('á' IN 'xáy'), instr('xáy','á') and strpos('xáy','á') are all 2, and
  // position('' IN 'abc') is 1. Desugaring onto strpos keeps one implementation of the search.
  if lower == "position" && p.peek_at(1).kind == LParen {
    ignore(p.bump())
    ignore(p.bump())
    // The needle binds at the starts-with level so the `IN` keyword is not read as the IN
    // membership operator, which is what made this spelling a parse error.
    let needle = parse_starts_with(p)
    if !p.eat_keyword("in") && !p.eat_kind(Comma) {
      p.fail(
        EngineError::parse_at(
          "expected IN or ',' in position(...)",
          p.peek().offset,
        ),
      )
      return needle
    }
    let haystack = parse_expr(p)
    p.expect_kind(RParen, ")")
    return Call(name="strpos", args=[haystack, needle], named=[])
  }
  // A BARE `try_cast` (no parenthesis) is an ordinary identifier, not cast syntax: measured on
  // 2.0.1, `SELECT try_cast(try_cast AS BIGINT) FROM t` casts a column named try_cast, and a
  // bare `cast` in the same position is a parser error there, so only try_cast takes this path.
  if lower == "try_cast" && p.peek_at(1).kind != LParen {
    ignore(p.bump())
    if p.eat_kind(Dot) {
      match p.peek().kind {
        Ident(column) => {
          ignore(p.bump())
          return Column(name=column, qualifier=Some(word))
        }
        _ => {
          p.fail(
            EngineError::parse_at(
              "expected a column name after '.'",
              p.peek().offset,
            ),
          )
          return Column(name="", qualifier=None)
        }
      }
    }
    return Column(name=word, qualifier=None)
  }
  match lower {
    "true" => {
      ignore(p.bump())
      Literal(value=Scalar::Bool(true), logical_type=LogicalType::Boolean)
    }
    "false" => {
      ignore(p.bump())
      Literal(value=Scalar::Bool(false), logical_type=LogicalType::Boolean)
    }
    "null" => {
      ignore(p.bump())
      Literal(value=Scalar::Null, logical_type=LogicalType::Null)
    }
    "cast" | "try_cast" => {
      ignore(p.bump())
      p.expect_kind(LParen, "(")
      let expr = parse_expr(p)
      p.expect_keyword("as")
      let target = parse_type(p)
      p.expect_kind(RParen, ")")
      if lower == "try_cast" {
        TryCast(expr~, target~)
      } else {
        Cast(expr~, target~)
      }
    }
    // A bare DATE or TIMESTAMP keyword that is not followed by a quoted literal is an
    // IDENTIFIER, not a literal: measured on 2.0.1, a table with a "date" column answers both
    // `SELECT "date" FROM t` and `SELECT date FROM t`. The typed-literal spelling above
    // already took `DATE '...'`, and a type position is parsed by parse_type, so this arm is
    // the column reference -- including the `t.date` qualifier form.
    "date" | "timestamp" => {
      ignore(p.bump())
      if p.eat_kind(Dot) {
        match p.peek().kind {
          Ident(column) => {
            ignore(p.bump())
            Column(name=column, qualifier=Some(word))
          }
          _ => {
            p.fail(
              EngineError::parse_at(
                "expected a column name after '.'",
                p.peek().offset,
              ),
            )
            Column(name="", qualifier=None)
          }
        }
      } else {
        Column(name=word, qualifier=None)
      }
    }
    _ => {
      // `current_setting('regex_match_operator_semantics')` is a session setting that is known
      // at parse time. Folding it into a literal here cannot go stale inside a statement and
      // avoids threading a session handle through the evaluator. Any other setting falls
      // through to the ordinary call path, where the scalar registry refuses it by name.
      if lower == "current_setting" && p.peek_at(1).kind == LParen {
        match p.peek_at(2).kind {
          String(setting) =>
            if p.peek_at(3).kind == RParen &&
              setting.to_lower() == "regex_match_operator_semantics" {
              ignore(p.bump())
              ignore(p.bump())
              ignore(p.bump())
              ignore(p.bump())
              return Literal(
                value=Scalar::String(
                  if p.regex_full {
                    "full"
                  } else {
                    "partial"
                  },
                ),
                logical_type=LogicalType::Varchar,
              )
            }
          _ => ()
        }
      }
      // `lttb(x, y, n [ORDER BY ...])` is a three-argument aggregate whose third argument is a
      // constant folded into the function, so it parses on a dedicated path: the generic call
      // path has no slot for the count and would read the aggregate's own ORDER BY as trailing
      // input.
      if lower == "lttb" && p.peek_at(1).kind == LParen {
        ignore(p.bump())
        return parse_window_tail(p, parse_lttb(p))
      }
      // `arg_max`/`arg_min` take a second argument that is an expression, so they parse on a
      // dedicated path: the generic call path would turn the pair into a scalar call and lose
      // the key. A bare name that is not followed by `(` stays a column reference.
      if p.peek_at(1).kind == LParen {
        match two_argument_aggregate_from_keyword(lower) {
          Some(func) => {
            ignore(p.bump())
            return parse_window_tail(p, parse_two_argument_aggregate(p, func))
          }
          None => ()
        }
      }
      // `approx_top_k(value, k)` carries a second argument the generic aggregate path has no
      // slot for, so it parses on its own path like arg_max and the quantiles.
      if lower == "approx_top_k" && p.peek_at(1).kind == LParen {
        ignore(p.bump())
        return parse_window_tail(p, parse_approx_top_k(p))
      }
      // struct_pack(a := 1, b := 'x') is the same constructor as {'a': 1, 'b': 'x'}, and DuckDB
      // treats the two as one function: both are named-argument calls to struct_pack. Parsing
      // it into the literal node keeps one binder rule for both spellings.
      if lower == "struct_pack" && p.peek_at(1).kind == LParen {
        ignore(p.bump())
        return parse_struct_pack(p)
      }
      // `quantile_cont(expr, p)` and `approx_quantile(expr, p)` take a second argument, so they
      // parse on their own path: the percentile is carried in the aggregate itself, which keeps
      // one argument slot.
      if (
          lower == "quantile_cont" ||
          lower == "quantile_disc" ||
          lower == "quantile" ||
          lower == "approx_quantile"
        ) &&
        p.peek_at(1).kind == LParen {
        ignore(p.bump())
        return parse_window_tail(p, parse_quantile_fn(p, lower))
      }
      // combine_aggr(state [, multiplicities]) takes a SECOND argument that the generic
      // aggregate path has no slot for, so it parses on its own path like arg_max.
      if lower == "combine_aggr" && p.peek_at(1).kind == LParen {
        ignore(p.bump())
        return parse_window_tail(p, parse_combine_aggr(p))
      }
      // An aggregate name is a CALL only when a `(` follows. Without this guard, adding a name
      // to the aggregate table would make a column of that name unreadable: DuckDB accepts
      // `select sum from t(sum)` and `select first from t(first)`, and a bare `sum` is a column
      // reference, so the name is left to the column path when no parenthesis follows.
      if p.peek_at(1).kind == LParen {
        // `approx_count_distinct(x)` is DuckDB's HLL estimate of the number of distinct values.
        // This engine has no sketch and does not invent one: it answers the EXACT distinct count,
        // the quantity being estimated. Measured on 2.0.1, the estimate is 982 272 where the
        // exact count is 1 000 000 for `range(1000000)`, and the two AGREE below the sketch's
        // threshold (2 for (1),(2),(2)) and on the declared type (BIGINT). The corpus's own step
        // asks only for `> 800_000`, i.e. it tolerates the approximation. This is the same rule
        // `approx_top_k` follows: the exact answer is the well-defined one, the sketch's internal
        // table is not. DuckDB rejects a multiple-argument call, and so does the count below.
        if lower == "approx_count_distinct" {
          ignore(p.bump())
          let aggregate = parse_aggregate(p, AggFunc::Count, lower)
          return match aggregate {
            Aggregate(arg~, extra~, order_by~, filter~, ..) =>
              Aggregate(
                func=AggFunc::Count,
                arg~,
                extra~,
                distinct=true,
                order_by~,
                filter~,
              )
            other => other
          }
        }
        match aggregate_from_keyword(lower) {
          Some(func) => {
            ignore(p.bump())
            return parse_aggregate(p, func, lower)
          }
          None => ()
        }
      }
      // A bare clause keyword is not a column reference. Reporting it here keeps
      // `select from` a parser error like DuckDB's, instead of a later catalog error
      // about a column literally named "from".
      if is_reserved_word(lower) {
        p.fail(
          EngineError::parse_at(
            "unexpected keyword '" + word + "' where an expression was expected",
            p.peek().offset,
          ),
        )
        return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
      }
      ignore(p.bump())
      let name = word
      // Qualified reference: `table.column`.
      if p.eat_kind(Dot) {
        // `t.*` is meaningful as the root of a select item, which the select-item parser takes
        // before this expression parser sees it. It is ALSO legal in exactly one expression
        // position -- `count(t.*)`, which DuckDB answers as `count(*)` -- so the shape is
        // carried to the binder as a star-marked column reference rather than rejected here.
        // Every other nested use is DuckDB's binder error "STAR expression is only allowed as the
        // root element of an expression", and the binder raises it for this marker, so the
        // statement is still rejected -- for the right reason and at the right stage.
        if p.at_kind(Star) {
          ignore(p.bump())
          return Column(name="*", qualifier=Some(name))
        }
        match p.peek().kind {
          Ident(column) => {
            ignore(p.bump())
            // A parenthesis makes this DuckDB's method-call spelling with a bare column as the
            // receiver (`s.upper()`), not a qualified reference: a column reference is never
            // followed by an argument list.
            if p.at_kind(LParen) {
              parse_method_call(p, Column(name~, qualifier=None), column)
            } else {
              Column(name=column, qualifier=Some(name))
            }
          }
          _ => {
            p.fail(
              EngineError::parse_at(
                "expected a column name after '.'",
                p.peek().offset,
              ),
            )
            Column(name="", qualifier=None)
          }
        }
      } else if p.at_kind(LParen) {
        // A name followed by '(' is a call. Without this the name became a column and the
        // parenthesis was trailing input, which refused every function query.
        ignore(p.bump())
        let args : Array[Expr] = []
        let named : Array[(String, Expr)] = []
        while !p.failed() && !p.at_kind(RParen) {
          // `COALESCE(*COLUMNS(lambda c: ...))`: a COLUMNS star expression as a function
          // ARGUMENT. DuckDB expands the selected columns into the CALL's argument list, which is
          // what `UnpackStar` records; the select list is expanded against the FROM schema in
          // `expand_star_items`. Outside a select item's own expression it cannot be expanded
          // here, so the existing refusal by NAME is kept rather than parsing a construct that
          // would reach the binder.
          //
          // A BARE `*` argument (`corr(*)`) is deliberately NOT covered: DuckDB rejects that
          // call at bind time, so the parse error here is the same rejection and the harness
          // must keep scoring it as one. Only the COLUMNS form is legal SQL there.
          if at_columns_star_argument(p) {
            if p.at_kind(Star) && p.unpack_star_ok.val {
              ignore(p.bump())
              let marker = parse_columns_star(p)
              match marker {
                StarExpr(spec~) => args.push(UnpackStar(spec~))
                _ =>
                  p.fail(
                    EngineError::Internal(
                      message="a COLUMNS expression did not parse to a star spec",
                    ),
                  )
              }
              // DuckDB desugars an operator over a COLUMNS expansion into a CALL, so
              // `f(*COLUMNS(*) + 1)` becomes `f(+(cols..., 1))`. This engine's operators are
              // their own nodes, not calls, so an expansion followed by an operator is refused
              // by NAME instead of silently dropping the operator.
              if !p.failed() && !p.at_kind(Comma) && !p.at_kind(RParen) {
                p.fail(
                  EngineError::NotSupported(
                    feature="star expression as a function argument",
                    detail="a COLUMNS expansion followed by an operator is not implemented; a star argument must fill the call's whole argument list",
                  ),
                )
              }
            } else {
              p.fail(
                EngineError::NotSupported(
                  feature="star expression as a function argument",
                  detail="a star expression must be the root of a select item; expanding one inside a call needs the binder's star expansion",
                ),
              )
              break
            }
          } else {
            // `f(name := value)` is DuckDB's named-argument syntax. The name is an identifier and
            // the value is a full expression; both are kept, because whether the name is a
            // parameter or data (struct_insert) is decided by the binder.
            // A higher-order list function's lambda argument written in the DEPRECATED arrow
            // spelling: 2.0.1 refuses it with a Binder error naming the replacement syntax, so the
            // parser raises that rejection here rather than letting `->` become JSON extraction,
            // which would answer a different question than the one written.
            if args.length() == 1 &&
              at_lambda_argument(name.to_lower()) &&
              arrow_lambda_here(p) {
              p.fail(
                EngineError::Binder(
                  message="Deprecated lambda arrow (->) detected. Please transition to the new lambda syntax, i.e.., lambda x, i: x + i, before DuckDB's next release.",
                ),
              )
              break
            }
            let named_name = match (p.peek().kind, p.peek_at(1).kind) {
              (Ident(text), ColonEq) => Some(text)
              _ => None
            }
            match named_name {
              Some(field_name) => {
                ignore(p.bump())
                ignore(p.bump())
                named.push((field_name, parse_expr(p)))
              }
              None => {
                // DuckDB's binder rejects a positional argument written after a named one, and it
                // is a BINDER error even though the parser is what sees it first.
                if named.length() > 0 {
                  p.fail(
                    EngineError::Binder(
                      message="Positional argument cannot follow named arguments in function call.",
                    ),
                  )
                  break
                }
                args.push(parse_expr(p))
              }
            }
          }
          if !p.eat_kind(Comma) {
            break
          }
        }
        p.expect_kind(RParen, ")")
        if p.failed() {
          return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
        }
        // `unnest` changes the shape of the result, not just the value in it, so it becomes its
        // own node. Left as a scalar call it would be a call the registry cannot type, and one
        // that the evaluator would have to answer one value per input row for.
        if name.to_lower() == "unnest" {
          if args.length() != 1 {
            p.fail(
              EngineError::parse_at(
                "UNNEST takes exactly one argument",
                p.peek().offset,
              ),
            )
            return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
          }
          let mut recursive = false
          let mut max_depth = 0
          for entry in named {
            if p.failed() {
              break
            }
            let (field_name, value) = entry
            match field_name.to_lower() {
              "recursive" =>
                // DuckDB's rule, measured on 2.0.1: a later `recursive := false` does NOT turn
                // recursion back off, while `recursive := true` re-applies full depth. Only a
                // true value changes the mode.
                if parser_static_bool(p, value) {
                  recursive = true
                  max_depth = 0
                }
              "max_depth" => {
                let depth = parser_static_integer(p, value)
                if p.failed() {
                  break
                }
                if depth == 0 {
                  p.fail(
                    EngineError::Binder(
                      message="UNNEST cannot have a max depth of 0",
                    ),
                  )
                  break
                }
                if depth < 0 {
                  p.fail(
                    EngineError::Conversion(
                      message="Type INT32 with value " +
                        depth.to_string() +
                        " can't be cast because the value is out of range for the destination type UINT32",
                    ),
                  )
                  break
                }
                max_depth = depth
                recursive = false
              }
              "keep_parent_names" =>
                if parser_static_bool(p, value) {
                  p.fail(
                    EngineError::NotSupported(
                      feature="unnest keep_parent_names",
                      detail="keep_parent_names changes the names of a STRUCT unnest's output columns; only the default naming is implemented",
                    ),
                  )
                  break
                }
              _ => {
                p.fail(
                  EngineError::Binder(
                    message="Unsupported parameter \"" +
                      field_name +
                      "\" for unnest",
                  ),
                )
                break
              }
            }
          }
          if p.failed() {
            return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
          }
          return Unnest(operand=args[0], recursive~, max_depth~)
        }
        // `regexp_split_to_table` is the row-wise form of `regexp_split_to_array`: one row per
        // split element. The engine's UNNEST already owns exactly that expansion, so the parser
        // rewrites the call onto the pair instead of growing a second row-producing operator.
        // Measured on 2.0.1, the rewrite agrees on every edge this engine can reach: the empty
        // string with the empty pattern is no rows (the split is []), a NULL input is no rows
        // (UNNEST(NULL) is no rows), a non-empty delimiter keeps the empty string as one row
        // ('' with ',' is ['']), and 'abc' with '' is three rows.
        if name.to_lower() == "regexp_split_to_table" {
          return Unnest(
            operand=Call(name="regexp_split_to_array", args~, named~),
            recursive=false,
            max_depth=0,
          )
        }
        // A call may be a window function: `row_number() OVER (ORDER BY ...)`. The tail is
        // parsed here, after the argument list, because SQL places FILTER and OVER outside it.
        // `percentile_cont(0.5) WITHIN GROUP (...)` is an ordered-set aggregate, not a scalar
        // call: DuckDB accepts the spelling, so a parse error would turn a `statement error`
        // step into a phantom pass and hide the real gap.
        if p.at_keyword("within") {
          let ordered_set_name = name.to_lower()
          // `percentile_cont(p) WITHIN GROUP (ORDER BY x)` is DuckDB's ordered-set spelling of
          // the exact quantile, and it is IMPLEMENTED: the ORDER BY expression is the aggregated
          // VALUE, and the clause's direction is the direction the percentile is measured in
          // (measured on 2.0.1: `percentile_cont(0.25) WITHIN GROUP (ORDER BY i DESC)` over
          // 0..100 is 75.0, while the ASC spelling is 25.0). The fraction is read here, the
          // value is aggregated by the ordinary QuantileCont arm, which already declares the
          // oracle's result type: DOUBLE for the integer and DOUBLE arguments, the argument's
          // own DECIMAL/FLOAT type for those, and NULL for an empty or all-NULL group.
          //
          //
          // `percentile_disc(...)` shares the clause and the scalar/list fraction shape; it
          // answers the value at the discrete rank `ceil(p * n) - 1` instead of interpolating.
          // The LIST form of either name is DuckDB's `[p1, p2, ...]` fraction and returns a
          // LIST with one percentile per fraction. A CONSTANT fraction expression of any shape
          // is folded to its value (`0.25 + 0.25`, `CAST('NaN' AS REAL)`, `NULL::DOUBLE[]`),
          // which is what the oracle's binder does; a non-constant one, a nested aggregate and
          // a window call keep the oracle's own rejections (see `ordered_set_fraction`).
          // The remaining ordered-set aggregates are refused by name; a name DuckDB does not
          // have as an ordered-set aggregate keeps its own rejection ("Unknown ordered
          // aggregate").
          if ordered_set_name == "percentile_cont" ||
            ordered_set_name == "percentile_disc" {
            let fraction = parse_ordered_set_percentile(p, name, args, named)
            let order_by = parse_within_group_order_by(p)
            let value = if order_by.length() > 0 {
              order_by[0].expr
            } else {
              Literal(value=Scalar::Null, logical_type=LogicalType::Null)
            }
            let func = match fraction {
              Single(percentile) =>
                if ordered_set_name == "percentile_cont" {
                  AggFunc::QuantileCont(percentile)
                } else {
                  AggFunc::QuantileDisc(percentile)
                }
              Many(percentiles) =>
                if ordered_set_name == "percentile_cont" {
                  AggFunc::QuantileContList(percentiles)
                } else {
                  AggFunc::QuantileDiscList(percentiles)
                }
            }
            return parse_window_tail(
              p,
              Aggregate(
                func~,
                arg=Some(value),
                extra=None,
                distinct=false,
                order_by~,
                filter=None,
              ),
            )
          }
          if is_unimplemented_ordered_set_aggregate(ordered_set_name) {
            p.fail(
              EngineError::NotSupported(
                feature="ordered-set aggregate: " + ordered_set_name,
                detail="this function reads its input through the WITHIN GROUP (ORDER BY ...) clause; only mode(), percentile_cont(fraction) and percentile_disc(fraction) are ordered-set aggregates in this engine",
              ),
            )
          } else {
            p.fail(
              EngineError::parse_at(
                "Unknown ordered aggregate \"" + name + "\".",
                p.peek().offset,
              ),
            )
          }
          return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
        }
        parse_window_tail(p, Call(name~, args~, named~))
      } else {
        Column(name~, qualifier=None)
      }
    }
  }
}

///|
/// `receiver.method(args...)`: DuckDB's method-call spelling, rewritten onto the ordinary call
/// with the receiver as the first POSITIONAL argument.
///
/// Only the argument list is shared with the ordinary call path; the receiver is already parsed,
/// and named arguments keep their names after it (measured on 2.0.1: `'abc'.prefix('a')` is true
/// and `[1, 1, 2].list_distinct()` is [1, 2]).
fn parse_method_call(p : Parser, receiver : Expr, method_name : String) -> Expr {
  p.expect_kind(LParen, "(")
  let args : Array[Expr] = [receiver]
  let named : Array[(String, Expr)] = []
  while !p.failed() && !p.at_kind(RParen) {
    let named_name = match (p.peek().kind, p.peek_at(1).kind) {
      (Ident(text), ColonEq) => Some(text)
      _ => None
    }
    match named_name {
      Some(field_name) => {
        ignore(p.bump())
        ignore(p.bump())
        named.push((field_name, parse_expr(p)))
      }
      None => {
        if named.length() > 0 {
          p.fail(
            EngineError::Binder(
              message="Positional argument cannot follow named arguments in function call.",
            ),
          )
          break
        }
        args.push(parse_expr(p))
      }
    }
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  if p.failed() {
    return Literal(value=Scalar::Null, logical_type=LogicalType::Null)
  }
  Call(name=method_name, args~, named~)
}

///|
/// `OVERLAY(...)` and `SUBSTRING(...)` after their opening parenthesis has been consumed.
///
/// Both have a keyword form in SQL and a comma form as an ordinary call. The keyword form is
/// rewritten into the comma form so there is exactly one implementation of each function.
fn parse_standard_string_call(p : Parser, name : String) -> Expr {
  let args : Array[Expr] = [parse_expr(p)]
  if name == "overlay" && p.eat_keyword("placing") {
    args.push(parse_expr(p))
    p.expect_keyword("from")
    args.push(parse_expr(p))
    if p.eat_keyword("for") {
      args.push(parse_expr(p))
    }
  } else if name == "substring" && p.eat_keyword("from") {
    args.push(parse_expr(p))
    if p.eat_keyword("for") {
      args.push(parse_expr(p))
    }
  } else {
    while !p.failed() && p.eat_kind(Comma) {
      args.push(parse_expr(p))
    }
  }
  p.expect_kind(RParen, ")")
  Call(name~, args~, named=[])
}

///|
/// Parse `ORDER BY expr [ASC|DESC] [NULLS FIRST|LAST] [, ...]`.
fn parse_order_by(p : Parser) -> Array[OrderKey] {
  let keys : Array[OrderKey] = []
  keys.push(parse_order_key(p))
  while !p.failed() && p.eat_kind(Comma) {
    keys.push(parse_order_key(p))
  }
  keys
}

///|
/// Parse the ORDER BY of a whole SELECT: either `ALL` or the ordinary key list.
///
/// `ALL` is expanded by the planner, where the output width exists; the parser only records the
/// direction and NULL placement written after it. ALL cannot be mixed with other keys, and
/// leaving the comma in the token stream is what makes `ORDER BY ALL, x` a parse error, as it
/// is in DuckDB.
fn parse_select_order_by(p : Parser) -> (Array[OrderKey], OrderAll?) {
  if !p.at_keyword("all") {
    return (parse_order_by(p), None)
  }
  ignore(p.bump())
  let descending = if p.eat_keyword("desc") {
    true
  } else if p.eat_keyword("asc") {
    false
  } else {
    p.default_order_descending
  }
  let nulls_first = parse_nulls_placement(p)
  ([], Some({ descending, nulls_first, }))
}

///|
/// Parse one ORDER BY key.
fn parse_order_key(p : Parser) -> OrderKey {
  let expr = parse_expr(p)
  // No written direction means the session's default_order. An explicit ASC stays ascending even
  // when the default is DESCENDING, so this is the only place that can tell them apart.
  let descending = if p.eat_keyword("desc") {
    true
  } else if p.eat_keyword("asc") {
    false
  } else {
    p.default_order_descending
  }
  let nulls_first = parse_nulls_placement(p)
  { expr, descending, nulls_first, }
}

///|
/// Parse the optional `NULLS FIRST|LAST` of an ORDER BY key, shared by the ordinary key and by
/// `ORDER BY ALL` so the two cannot read the clause differently.
fn parse_nulls_placement(p : Parser) -> Bool? {
  if !p.eat_keyword("nulls") {
    return None
  }
  if p.eat_keyword("first") {
    Some(true)
  } else if p.eat_keyword("last") {
    Some(false)
  } else {
    p.fail(
      EngineError::parse_at(
        "expected FIRST or LAST after NULLS",
        p.peek().offset,
      ),
    )
    None
  }
}

///|
/// Desugar `a BETWEEN low AND high` into `a >= low AND a <= high`.
///
/// Desugaring keeps one implementation of comparison in the evaluator, so three-valued
/// logic and NULL propagation come for free instead of being reimplemented here.
fn desugar_between(
  left : Expr,
  low : Expr,
  high : Expr,
  negated : Bool,
) -> Expr {
  let lower = Binary(op=GtEq, left~, right=low)
  let upper = Binary(op=LtEq, left~, right=high)
  let both = Binary(op=And, left=lower, right=upper)
  if negated {
    Unary(op=Not, operand=both)
  } else {
    both
  }
}

///|
/// Desugar `a IN (x, y, ...)` into `a = x OR a = y OR ...`.
///
/// The OR chain reproduces SQL's NULL rule without special casing: `1 IN (NULL)` becomes
/// `1 = NULL`, which is NULL, and OR then follows the three-valued table.
fn desugar_in(p : Parser, left : Expr, negated : Bool) -> Expr {
  p.expect_kind(LParen, "(")
  if p.at_keyword("select") {
    // The body stays source text for the same reason a scalar subquery's does (Expr derives Eq
    // and Debug, so a SelectStmt payload would ask for mutually recursive derives). The resolver
    // runs it once and folds the result into an OR chain of equalities.
    let start = p.peek().offset
    let cte_refs_before = p.cte_refs
    ignore(parse_select(p))
    if p.cte_refs > cte_refs_before {
      p.fail(
        EngineError::NotSupported(
          feature="IN (subquery) over a WITH clause",
          detail="a subquery is recorded as its own source text and re-parsed by the resolver, which runs where the enclosing statement's WITH names are no longer in scope; carrying the CTE scope into that re-parse is not implemented",
        ),
      )
      return left
    }
    let end = p.peek().offset
    let text = slice_chars(p.chars, start, end)
    p.expect_kind(RParen, ")")
    return InSubquery(expr=left, text~, negated~)
  }
  let items : Array[Expr] = []
  while !p.failed() && !p.at_kind(RParen) {
    items.push(parse_expr(p))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  if items.length() == 0 {
    p.fail(
      EngineError::parse_at("IN requires at least one value", p.peek().offset),
    )
    return left
  }
  let mut combined = Binary(op=Eq, left~, right=items[0])
  for i = 1; i < items.length(); i = i + 1 {
    let matched = Binary(op=Eq, left~, right=items[i])
    combined = Binary(op=Or, left=combined, right=matched)
  }
  if negated {
    Unary(op=Not, operand=combined)
  } else {
    combined
  }
}

///|
/// Parse a comma-separated expression list.
fn parse_expr_list(p : Parser) -> Array[Expr] {
  let items : Array[Expr] = []
  items.push(parse_expr(p))
  while !p.failed() && p.eat_kind(Comma) {
    items.push(parse_expr(p))
  }
  items
}

///|
/// Aggregate function names recognised by the parser.
fn aggregate_from_keyword(word : String) -> AggFunc? {
  match word {
    "count" => Some(AggFunc::Count)
    "sum" => Some(AggFunc::Sum)
    "min" => Some(AggFunc::Min)
    "max" => Some(AggFunc::Max)
    "avg" => Some(AggFunc::Avg)
    // GEOMEAN and HISTOGRAM are ordinary one-argument aggregates; their measurements are in
    // aggregate.mbt next to the implementation.
    "geomean" => Some(AggFunc::Geomean)
    "histogram" => Some(AggFunc::Histogram)
    "list" => Some(AggFunc::List)
    // ARRAY_AGG is DuckDB's PostgreSQL-compatible name for the same aggregate: measured on
    // 2.0.0, `array_agg(x)` and `list(x)` agree on value, element order, NULL elements, the
    // empty group's NULL and the declared type (`INTEGER[]`), and both honour an aggregate
    // ORDER BY. One AggFunc, so the two names cannot drift apart.
    "array_agg" => Some(AggFunc::List)
    // STDDEV is DuckDB's alias of STDDEV_SAMP (measured: `stddev(a)` and `stddev_samp(a)`
    // agree, including inf/nan).
    "stddev_samp" | "stddev" => Some(AggFunc::StddevSamp)
    // BIT_AND/BIT_OR/BIT_XOR are ordinary one-argument bitwise aggregates over integers.
    "bit_and" => Some(AggFunc::BitwiseAnd)
    "bit_or" => Some(AggFunc::BitwiseOr)
    "bit_xor" => Some(AggFunc::BitwiseXor)
    // BOOL_AND/BOOL_OR are the three-valued AND/OR reductions over a group of BOOLEANs.
    "bool_and" => Some(AggFunc::BoolAnd)
    "bool_or" => Some(AggFunc::BoolOr)
    // `bitstring_agg(arg [, min, max])`: a BIT built from a group of integers.
    "bitstring_agg" => Some(AggFunc::BitstringAgg)
    "stddev_pop" => Some(AggFunc::StddevPop)
    // The variance family is the same Welford recurrence as stddev, divided by n (or n-1)
    // instead of square-rooted; `variance` is DuckDB's alias of VAR_SAMP (measured:
    // `variance(x)` and `var_samp(x)` agree, including inf/nan). `sem` is the standard error of
    // the mean, `sqrt(dsquared/n)/sqrt(n)`.
    "var_pop" => Some(AggFunc::VarPop)
    "var_samp" | "variance" => Some(AggFunc::VarSamp)
    "sem" => Some(AggFunc::Sem)
    // The sample/population central-moment aggregates. Their Terriberry accumulator is in
    // aggregate_statistics.mbt and keeps a constant input's M2 exactly 0, which is what the
    // corpus's constant-input steps measure as NULL.
    "kurtosis" => Some(AggFunc::Kurtosis)
    "kurtosis_pop" => Some(AggFunc::KurtosisPop)
    "skewness" => Some(AggFunc::Skewness)
    "decimal_average" => Some(AggFunc::DecimalAverage)
    "any_value" => Some(AggFunc::AnyValue)
    "mode" => Some(AggFunc::Mode)
    // `entropy(expr)` is the base-2 Shannon entropy of the group's value frequencies; it shares
    // MODE's frequency buckets and declares DOUBLE for every argument type (`entropy(x ANY)`).
    "entropy" => Some(AggFunc::Entropy)
    "fsum" | "kahan_sum" | "sumkahan" => Some(AggFunc::Fsum)
    "favg" => Some(AggFunc::Favg)
    "product" => Some(AggFunc::Product)
    // FIRST/LAST are DuckDB's order-sensitive aggregates. They parse here; the binder binds
    // and the executor honours the aggregate's own ORDER BY, falling back to input order when
    // it is absent. See AggFunc::First.
    "first" => Some(AggFunc::First)
    "last" => Some(AggFunc::Last)
    _ => None
  }
}

///|
/// Whether `word` names one of DuckDB's ordered-set aggregates that this engine does not
/// implement.
///
/// The members are the quantile family and MEDIAN, which take their input through
/// `WITHIN GROUP (ORDER BY ...)`. MODE and the PERCENTILE spellings are implemented and are
/// handled before this check; these are refused by name rather than as a syntax error because
/// the spelling is valid DuckDB.
fn is_unimplemented_ordered_set_aggregate(word : String) -> Bool {
  match word {
    "quantile_cont" | "quantile_disc" | "median" => true
    _ => false
  }
}

///|
/// Two-argument aggregate names recognised by the parser.
fn two_argument_aggregate_from_keyword(word : String) -> AggFunc? {
  match word {
    // MIN_BY/MAX_BY are DuckDB's aliases of ARG_MIN/ARG_MAX, with the same two- and
    // three-argument forms. Oracle-checked: min_by(arg, val) and max_by(arg, val) agree with
    // arg_min/arg_max, and min_by(arg, val, NULL) / -1 / 1000000 are rejected by the same
    // count rule.
    "arg_max" | "max_by" => Some(AggFunc::ArgMax)
    "arg_min" | "min_by" => Some(AggFunc::ArgMin)
    // The NULLS LAST variants of the keyed aggregates. They are separate functions in DuckDB
    // (there is no `NULLS LAST` modifier on an aggregate argument), and the count form is the
    // same third argument as arg_max/arg_min's.
    "arg_max_nulls_last" => Some(AggFunc::ArgMaxNullsLast)
    "arg_min_nulls_last" => Some(AggFunc::ArgMinNullsLast)
    "covar_pop" => Some(AggFunc::CovarPop)
    "covar_samp" => Some(AggFunc::CovarSamp)
    "regr_count" => Some(AggFunc::RegrCount)
    // The regression aggregates take `(y, x)`: the FIRST argument is the dependent variable and
    // the second the independent one, which is DuckDB's own signature and the SQL standard. The
    // corpus's extreme-value steps are written in that order (`regr_sxx(0, 2e230*i)` is inf).
    "regr_avgx" => Some(AggFunc::RegrAvgX)
    "regr_avgy" => Some(AggFunc::RegrAvgY)
    "regr_sxx" => Some(AggFunc::RegrSxx)
    "regr_syy" => Some(AggFunc::RegrSyy)
    "regr_sxy" => Some(AggFunc::RegrSxy)
    "regr_slope" => Some(AggFunc::RegrSlope)
    "regr_intercept" => Some(AggFunc::RegrIntercept)
    "regr_r2" => Some(AggFunc::RegrR2)
    "corr" => Some(AggFunc::Corr)
    _ => None
  }
}

///|
/// Parse the tail of an aggregate call: an optional `ORDER BY ...`, no closing paren yet.
///
/// DuckDB's ordered-aggregate syntax attaches the sort to the aggregate, so
/// `approx_top_k(v, 5 ORDER BY v)` orders the aggregate's INPUT and leaves any outer `ORDER BY`
/// to the SELECT. Consuming the keys here, while the parser is still inside the parentheses, is
/// what keeps the two apart: an outer ORDER BY is parsed by `parse_order_by` at the statement
/// level after this function has already stopped at `)`.
fn parse_aggregate_order_by(p : Parser) -> Array[OrderKey] {
  if p.failed() || !p.at_keyword("order") {
    return []
  }
  ignore(p.bump())
  p.expect_keyword("by")
  parse_order_by(p)
}

///|
/// Parse the `WITHIN GROUP (ORDER BY ...)` clause of an ordered-set aggregate, from the
/// `WITHIN` keyword through the clause's closing `)`.
///
/// Both spellings this engine implements -- `mode()` and `percentile_cont(fraction)` -- share the
/// clause, so it is parsed once here. The two rejections are DuckDB's own Parser errors, measured
/// on 2.0.1: a missing ORDER BY is "WITHIN GROUP requires an ORDER BY clause", and two sort keys
/// are "Cannot use multiple ORDER BY clauses with WITHIN GROUP". Only the first key would be
/// usable as the aggregated value, so a second one is rejected rather than silently dropped.
fn parse_within_group_order_by(p : Parser) -> Array[OrderKey] {
  if p.failed() {
    return []
  }
  p.expect_keyword("within")
  p.expect_keyword("group")
  p.expect_kind(LParen, "(")
  let order_by = parse_aggregate_order_by(p)
  if !p.failed() && order_by.length() == 0 {
    p.fail(
      EngineError::parse_at(
        "WITHIN GROUP requires an ORDER BY clause",
        p.peek().offset,
      ),
    )
  }
  if !p.failed() && order_by.length() > 1 {
    p.fail(
      EngineError::parse_at(
        "Cannot use multiple ORDER BY clauses with WITHIN GROUP",
        p.peek().offset,
      ),
    )
  }
  p.expect_kind(RParen, ")")
  order_by
}

///|
/// Parse the optional `FILTER (WHERE ...)` and `OVER (...)` after a function call.
///
/// Returns the call unchanged when neither is present, which is the ordinary scalar and aggregate
/// path.
///
/// A `FILTER` without `OVER` belongs to the AGGREGATE call itself and is stored on its node:
/// `count(*) FILTER (WHERE p)` removes the rows `p` does not keep before the aggregate reads
/// any of them. DuckDB's grammar also accepts the standard's spelling without the `WHERE`
/// keyword (`FILTER (p)`), so the keyword is optional here.
///
/// A `FILTER` on a SCALAR call is DuckDB's invalid-input error, raised here with the same
/// wording: dropping the predicate would answer a different question than the one written.
fn parse_window_tail(p : Parser, base : Expr) -> Expr {
  if p.failed() {
    return base
  }
  let filter = if p.at_keyword("filter") && p.peek_at(1).kind == LParen {
    ignore(p.bump())
    p.expect_kind(LParen, "(")
    // The WHERE keyword is optional in DuckDB: `FILTER (WHERE p)` and `FILTER (p)` are the
    // same clause (measured on 2.0.1, both answer count(*) FILTER (i > 0) = 4 over range(5)).
    ignore(p.eat_keyword("where"))
    let predicate = parse_expr(p)
    p.expect_kind(RParen, ")")
    Some(predicate)
  } else {
    None
  }
  if p.failed() {
    return base
  }
  // OVER is peeked BEFORE the FILTER is attached: with an OVER the window node carries the
  // filter (the frame decides which rows are read, then the filter removes some of them), while
  // without one the aggregate node carries it. The two are different operators, so the same
  // clause lives in different slots.
  let has_over = p.at_keyword("over") && p.peek_at(1).kind == LParen
  // `OVER <name>` names a WINDOW clause entry instead of writing the clause out. It is a
  // NAMING device exactly like the parenthesised spelling, so it counts as an OVER here: the
  // FILTER belongs to the window node, not to the aggregate, and the call keeps its
  // ordinary function-shape checks below. What the name MEANS is decided later, by
  // `resolve_named_windows_in_select`, because the WINDOW clause comes after the select list.
  let named_over = if p.at_keyword("over") && !has_over {
    Some(p.peek_at(1))
  } else {
    None
  }
  let base = if has_over || named_over is Some(_) {
    base
  } else {
    match filter {
      None => base
      Some(predicate) =>
        match base {
          Aggregate(func~, arg~, extra~, distinct~, order_by~, ..) =>
            Aggregate(
              func~,
              arg~,
              extra~,
              distinct~,
              order_by~,
              filter=Some(predicate),
            )
          // DuckDB's message, measured on 2.0.1: `upper('a') FILTER (WHERE true)` is
          // "Function "upper" is a Scalar Function. "DISTINCT", "FILTER", and "ORDER BY" are
          // only applicable to window and aggregate functions."
          Call(name~, ..) => {
            p.fail(
              EngineError::InvalidInput(
                message="Function \"" +
                  name +
                  "\" is a Scalar Function. \"DISTINCT\", \"FILTER\", and \"ORDER BY\" are only applicable to window and aggregate functions.",
              ),
            )
            base
          }
          _ => {
            // FILTER is only part of a CALL's syntax, so DuckDB's parser rejects it anywhere
            // else ("syntax error at or near "FILTER"").
            p.fail(
              EngineError::parse_at(
                "syntax error at or near \"FILTER\"",
                p.peek().offset,
              ),
            )
            base
          }
        }
    }
  }
  // EXPORT_STATE is POSTFIX, after the closing parenthesis and after FILTER (measured:
  // sum(x) FILTER (WHERE x > 1) EXPORT_STATE is the accepted order). It marks the call whose
  // value is the aggregate's intermediate state; the binder checks that the call really is an
  // aggregate. DuckDB accepts the marker after any call and ignores it for a scalar, but
  // dropping it silently is a different expression from the one written, so a non-aggregate
  // call is refused by name in the binder.
  let marked = if p.at_keyword("export_state") {
    ignore(p.bump())
    if p.at_keyword("over") && p.peek_at(1).kind == LParen {
      p.fail(
        EngineError::NotSupported(
          feature="EXPORT_STATE with OVER",
          detail="a window aggregate produces the aggregate's final value per frame; exporting its state would need one state per row and a combine across frames, which this engine does not implement",
        ),
      )
      base
    } else {
      ExportState(expr=base)
    }
  } else {
    base
  }
  let base = marked
  // A named reference carries its name and its own token offset through to resolution, so an
  // unknown name is reported at the reference rather than at the clause.
  let window_ref = match named_over {
    Some(token) =>
      match token.kind {
        Ident(name) => {
          ignore(p.bump())
          ignore(p.bump())
          p.window_refs = p.window_refs + 1
          Some({ name, offset: token.offset, copy: false, })
        }
        _ => {
          p.fail(
            EngineError::parse_at("expected ( after OVER", p.peek_at(1).offset),
          )
          return base
        }
      }
    None => None
  }
  if !has_over && window_ref is None {
    return base
  }
  // A parenthesised OVER may carry its own clauses. `OVER (w ...)` is a COPY of the named
  // definition and may only ADD what the definition does not already have; bare `OVER w` is a
  // REFERENCE, so it takes the definition as written. Both rules are checked where the
  // definition is in scope, in `resolve_named_windows_in_select`.
  let (spec_ref, partition_by, order_by, frame) = if has_over {
    ignore(p.bump())
    let spec = parse_over(p)
    if p.failed() {
      return base
    }
    spec
  } else {
    (None, [], [], None)
  }
  let window_ref = match spec_ref {
    Some(written) => Some(written)
    None => window_ref
  }
  window_node_from_base(
    p, base, filter, partition_by, order_by, frame, window_ref,
  )
}

///|
/// Build the window node for a call whose `OVER` clause has been read: the function's own shape
/// rules, then `Expr::Window` with the clause as data.
///
/// Split out of `parse_window_tail` so the parenthesised and the named spelling share ONE set of
/// shape rules. Everything that decides whether the call is a window function at all -- the
/// argument counts of `ntile`/`lag`/`lead`/`fill`, the no-argument ranking family, which
/// aggregates may be windowed, FILTER's legality per function -- is the same whether the window
/// was written out or named, so the two spellings cannot drift apart.
fn window_node_from_base(
  p : Parser,
  base : Expr,
  filter : Expr?,
  partition_by : Array[Expr],
  order_by : Array[OrderKey],
  frame : WindowFrame?,
  window_ref : WindowRef?,
) -> Expr {
  match base {
    Call(name~, args~, ..) => {
      let lower = name.to_lower()
      if lower == "ntile" {
        if args.length() != 1 {
          p.fail(
            EngineError::parse_at(
              "ntile() takes exactly one argument",
              p.peek().offset,
            ),
          )
          return base
        }
        match filter {
          Some(_) => {
            p.fail(
              EngineError::NotSupported(
                feature="FILTER on ntile()",
                detail="ntile reads no rows, so a FILTER has nothing to exclude from it",
              ),
            )
            return base
          }
          None => ()
        }
        // The bucket count stays an AST expression: DuckDB evaluates it per row, so it is bound
        // and computed like any other argument rather than folded to a constant here.
        return Window(
          func=WindowFunc::Ntile,
          arg=Some(args[0]),
          extra=None,
          distinct=false,
          aggregate_order_by=[],
          filter=None,
          partition_by~,
          order_by~,
          frame~,
          offset=None,
          default_value=None,
          window_ref~,
        )
      }
      // The ranking family: no arguments, and the frame clause is accepted and ignored because a
      // rank cannot depend on a frame. DuckDB also refuses FILTER here, as a binder error.
      let ranking = match lower {
        "rank" => Some(WindowFunc::Rank)
        "dense_rank" => Some(WindowFunc::DenseRank)
        "percent_rank" => Some(WindowFunc::PercentRank)
        "cume_dist" => Some(WindowFunc::CumeDist)
        _ => None
      }
      match ranking {
        Some(func) => {
          if args.length() != 0 {
            p.fail(
              EngineError::parse_at(
                lower + "() takes no arguments",
                p.peek().offset,
              ),
            )
            return base
          }
          match filter {
            Some(_) => {
              p.fail(
                EngineError::Binder(
                  message="FILTER is not implemented for the window function \"" +
                    lower +
                    "\"",
                ),
              )
              return base
            }
            None => ()
          }
          return Window(
            func~,
            arg=None,
            extra=None,
            distinct=false,
            aggregate_order_by=[],
            filter=None,
            partition_by~,
            order_by~,
            frame~,
            offset=None,
            default_value=None,
            window_ref~,
          )
        }
        None => ()
      }
      // `lag`/`lead`: the value read is the first argument; the offset and the out-of-partition
      // default are separate fields because DuckDB evaluates them per row and casts the default
      // to the argument's type. A FILTER is a binder error, as DuckDB answers.
      if lower == "lag" || lower == "lead" {
        if args.length() < 1 || args.length() > 3 {
          p.fail(
            EngineError::parse_at(
              lower + "() takes one to three arguments",
              p.peek().offset,
            ),
          )
          return base
        }
        match filter {
          Some(_) => {
            p.fail(
              EngineError::Binder(
                message="FILTER is not implemented for the window function \"" +
                  lower +
                  "\"",
              ),
            )
            return base
          }
          None => ()
        }
        let offset = if args.length() >= 2 { Some(args[1]) } else { None }
        let default_value = if args.length() == 3 {
          Some(args[2])
        } else {
          None
        }
        return Window(
          func=if lower == "lag" { WindowFunc::Lag } else { WindowFunc::Lead },
          arg=Some(args[0]),
          extra=None,
          distinct=false,
          aggregate_order_by=[],
          filter=None,
          partition_by~,
          order_by~,
          frame~,
          offset~,
          default_value~,
          window_ref~,
        )
      }
      if lower == "fill" {
        if args.length() != 1 {
          p.fail(
            EngineError::parse_at(
              "fill() takes exactly one argument",
              p.peek().offset,
            ),
          )
          return base
        }
        match filter {
          Some(_) => {
            p.fail(
              EngineError::Binder(
                message="FILTER is not implemented for the window function \"fill\"",
              ),
            )
            return base
          }
          None => ()
        }
        return Window(
          func=WindowFunc::Fill,
          arg=Some(args[0]),
          extra=None,
          distinct=false,
          aggregate_order_by=[],
          filter=None,
          partition_by~,
          order_by~,
          frame~,
          offset=None,
          default_value=None,
          window_ref~,
        )
      }
      if lower != "row_number" {
        p.fail(
          EngineError::NotSupported(
            feature="window function " + lower,
            detail="the implemented window functions are row_number, rank, dense_rank, percent_rank, cume_dist, ntile, lag, lead, fill and the aggregates count/sum/min/max/avg/any_value/stddev_pop/product/fsum/favg/list",
          ),
        )
        return base
      }
      if args.length() != 0 {
        p.fail(
          EngineError::parse_at(
            "row_number() takes no arguments",
            p.peek().offset,
          ),
        )
        return base
      }
      match filter {
        Some(_) => {
          p.fail(
            EngineError::NotSupported(
              feature="FILTER on row_number()",
              detail="row_number() reads no rows, so a FILTER has nothing to exclude from it",
            ),
          )
          return base
        }
        None => ()
      }
      Window(
        func=WindowFunc::RowNumber,
        arg=None,
        extra=None,
        distinct=false,
        aggregate_order_by=[],
        filter=None,
        partition_by~,
        order_by~,
        frame~,
        offset=None,
        default_value=None,
        window_ref~,
      )
    }
    // An aggregate's own ORDER BY and DISTINCT are carried onto the window node: DuckDB
    // applies them to the FRAME the window selects, not to the whole partition. The window's
    // ORDER BY still decides which rows are in the frame; the aggregate's ORDER BY orders
    // those rows for the aggregate, and DISTINCT deduplicates them before it reads them.
    Aggregate(func~, arg~, extra~, distinct~, order_by=aggregate_order, ..) => {
      match (func, extra) {
        // `regr_count(x, y)` is the one two-argument aggregate whose window form this engine
        // implements. The pair's second value stays on the Window node (`extra`) and is
        // evaluated per row as the aggregate's key column; the binder accepts only the
        // whole-partition frame for it and refuses an ordered or explicitly framed form by
        // name.
        (AggFunc::RegrCount, Some(_)) => ()
        // The statistics pair aggregates have the same shape: the second value is the pair's x,
        // carried on the Window node and evaluated per row. The binder accepts only the
        // whole-partition default frame for them (the corpus's window steps), and refuses an
        // ordered or explicitly framed form by name.
        (_, Some(_)) if is_statistics_aggregate(func) &&
          statistics_two_argument(func) => ()
        // DuckDB validates `approx_top_k`'s `k` while it binds the aggregate's arguments,
        // which happens before the window is planned. A non-constant k is therefore the
        // Binder error it reports for the plain aggregate form, not a window-shape
        // refusal; the shape below is the one `approx_top_k_literal` accepts as a constant,
        // so the two sites cannot disagree about what a constant k is. A CONSTANT k still
        // reaches the refusal below, because the two-argument window aggregate itself is not
        // implemented and answering the sketch's values is not this engine's contract.
        (AggFunc::ApproxTopK, Some(k)) => {
          if !approx_top_k_window_constant(k) {
            p.fail(
              EngineError::Binder(
                message="approx_top_k requires a constant k, not a column or an expression",
              ),
            )
            return base
          }
          p.fail(
            EngineError::NotSupported(
              feature="a two-argument aggregate as a window function",
              detail="only the one-argument aggregates count/sum/min/max/avg/any_value/stddev_pop/product/fsum/list are implemented over a window",
            ),
          )
          return base
        }
        (_, Some(_)) => {
          p.fail(
            EngineError::NotSupported(
              feature="a two-argument aggregate as a window function",
              detail="only the one-argument aggregates count/sum/min/max/avg/any_value/stddev_pop/product/fsum/favg/list/mode/entropy are implemented over a window",
            ),
          )
          return base
        }
        (_, None) => ()
      }
      let window_func = match func {
        AggFunc::Count
        | AggFunc::Sum
        | AggFunc::Min
        | AggFunc::Max
        | AggFunc::Avg
        | AggFunc::AnyValue
        | AggFunc::StddevPop
        | AggFunc::Product
        | AggFunc::Fsum
        | AggFunc::List
        | AggFunc::Favg
        // MODE and ENTROPY read only the frame's value frequencies, exactly as their grouped
        // forms read the group's, so the same per-frame evaluator answers them. MODE still
        // refuses a frame whose top count is tied (its grouped rule), never guessing a value.
        | AggFunc::Mode
        | AggFunc::Entropy
        | AggFunc::RegrCount
        // The statistics family: one- and two-argument forms are both recomputed over the
        // frame with the same per-frame evaluator the grouped path uses.
        | AggFunc::VarPop
        | AggFunc::VarSamp
        | AggFunc::Sem
        | AggFunc::Kurtosis
        | AggFunc::KurtosisPop
        | AggFunc::Skewness
        | AggFunc::RegrAvgX
        | AggFunc::RegrAvgY
        | AggFunc::RegrSxx
        | AggFunc::RegrSyy
        | AggFunc::RegrSxy
        | AggFunc::RegrSlope
        | AggFunc::RegrIntercept
        | AggFunc::RegrR2
        | AggFunc::Corr => WindowFunc::FrameAggregate(func)
        other => {
          p.fail(
            EngineError::NotSupported(
              feature="window function " + aggregate_sql_name(other),
              detail="only row_number() and the aggregates count/sum/min/max/avg/any_value/stddev_pop/product/fsum/favg/list/mode/entropy are implemented as window functions",
            ),
          )
          return base
        }
      }
      Window(
        func=window_func,
        arg~,
        extra~,
        distinct~,
        aggregate_order_by=aggregate_order,
        filter~,
        partition_by~,
        order_by~,
        frame~,
        offset=None,
        default_value=None,
        window_ref~,
      )
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "only a function call can be followed by OVER",
          p.peek().offset,
        ),
      )
      base
    }
  }
}

///|
/// Whether a written `approx_top_k` `k` has the shape the binder treats as a constant.
///
/// The same two shapes `approx_top_k_literal` folds: a literal, or a negation of an integer
/// literal (`-1` is a negation of `1` in the AST, and folding it is what lets the binder say
/// "k value must be > 0" instead of "k must be constant"). Anything else -- a column, a
/// computed expression, a function call -- is not a constant `k` here either.
fn approx_top_k_window_constant(k : Expr) -> Bool {
  match k {
    Literal(..) => true
    Unary(op=Negate, operand=Literal(value=Int(_), ..)) => true
    _ => false
  }
}

///|
/// Parse `OVER ( [<base>] [PARTITION BY ...] [ORDER BY ...] [frame] )`.
///
/// Each clause is parsed into its own field of the window node: partitioning (which rows share
/// a window), ordering (the order frames are measured in) and the frame (mode, bounds and
/// exclusion). A leading identifier names a `WINDOW` clause entry to COPY, and it is returned
/// as a reference rather than resolved here: the clause comes after the select list, so the
/// lookup happens in `resolve_named_windows_in_select`, which also enforces the copying rules.
fn parse_over(
  p : Parser,
) -> (WindowRef?, Array[Expr], Array[OrderKey], WindowFrame?) {
  p.expect_kind(LParen, "(")
  let base = parse_window_base(p)
  let (partition_by, order_by, frame) = parse_window_spec_body(p)
  p.expect_kind(RParen, ")")
  (base, partition_by, order_by, frame)
}

///|
/// Whether a word opens one of a window definition's own clauses rather than naming the
/// definition it copies.
fn is_window_clause_keyword(word : String) -> Bool {
  match word {
    "partition" | "order" | "rows" | "range" | "groups" | "exclude" => true
    _ => false
  }
}

///|
/// Parse the optional leading `<base>` of a window specification: the name of a `WINDOW` clause
/// entry whose clauses this one starts from.
///
/// The name is only a BASE when it is not itself a clause keyword, which is how
/// `WINDOW w AS (PARTITION BY k), w2 AS (w ORDER BY i)` tells `w` from `ORDER`.
fn parse_window_base(p : Parser) -> WindowRef? {
  match p.upper_keyword() {
    Some(word) =>
      if is_window_clause_keyword(word) {
        None
      } else {
        let token = p.peek()
        match token.kind {
          Ident(name) => {
            ignore(p.bump())
            // A base is always COPIED, never merely referenced, so the copying rules apply:
            // DuckDB answers `cannot copy window "w" because it has a frame clause` for a
            // framed base even when nothing is written after the name.
            p.window_refs = p.window_refs + 1
            Some({ name, offset: token.offset, copy: true, })
          }
          _ => None
        }
      }
    None => None
  }
}

///|
/// Parse the clauses a window specification may carry, without the surrounding parentheses:
/// `[PARTITION BY ...] [ORDER BY ...] [frame]`.
///
/// Shared by the `OVER (...)` clause, the `WINDOW w AS (...)` definition and the base-copying
/// path, so the three spellings cannot accept different syntax.
fn parse_window_spec_body(
  p : Parser,
) -> (Array[Expr], Array[OrderKey], WindowFrame?) {
  let partition_by = if p.at_keyword("partition") {
    ignore(p.bump())
    p.expect_keyword("by")
    parse_expr_list(p)
  } else {
    []
  }
  let order_by = if p.at_keyword("order") {
    ignore(p.bump())
    p.expect_keyword("by")
    parse_order_by(p)
  } else {
    []
  }
  let frame = parse_window_frame(p)
  (partition_by, order_by, frame)
}

///|
/// Parse an optional window frame clause into `WindowFrame` data.
///
/// The MODE is recorded rather than rejected here: RANGE and GROUPS are carried as data and
/// refused at bind time, so the parser's job (read the clause) and the executor's precondition
/// (turn it into a position range) stay separate, and the refusal can name exactly what is
/// missing.
fn parse_window_frame(p : Parser) -> WindowFrame? {
  let mode = if p.at_keyword("rows") {
    ignore(p.bump())
    WindowFrameMode::Rows
  } else if p.at_keyword("range") {
    ignore(p.bump())
    WindowFrameMode::Range
  } else if p.at_keyword("groups") {
    ignore(p.bump())
    WindowFrameMode::Groups
  } else {
    return None
  }
  let (start, end) = if p.eat_keyword("between") {
    let low = parse_frame_bound(p)
    p.expect_keyword("and")
    let high = parse_frame_bound(p)
    (low, high)
  } else {
    (parse_frame_bound(p), FrameBound::CurrentRow)
  }
  validate_frame_bounds(p, start, end)
  let exclusion = parse_frame_exclusion(p)
  Some({ mode, start, end, exclusion, })
}

///|
/// Reject the frame bounds DuckDB rejects, with the same reading and the same Parser category.
///
/// The rules are asymmetric on purpose: a frame may END before it starts (it is then empty, and
/// DuckDB answers it), but it may not START after it starts -- a start of FOLLOWING cannot end
/// at CURRENT ROW or at a PRECEDING row, because no row would ever satisfy it in the direction
/// the clause is written.
fn validate_frame_bounds(
  p : Parser,
  start : FrameBound,
  end : FrameBound,
) -> Unit {
  if p.failed() {
    return
  }
  match start {
    FrameBound::UnboundedFollowing => {
      p.fail(
        EngineError::parse_at(
          "Frame start cannot be UNBOUNDED FOLLOWING",
          p.peek().offset,
        ),
      )
      return
    }
    _ => ()
  }
  match end {
    FrameBound::UnboundedPreceding => {
      p.fail(
        EngineError::parse_at(
          "Frame end cannot be UNBOUNDED PRECEDING",
          p.peek().offset,
        ),
      )
      return
    }
    _ => ()
  }
  let following_start = match start {
    FrameBound::Following(_) => true
    _ => false
  }
  match end {
    FrameBound::Preceding(_) =>
      match start {
        FrameBound::CurrentRow =>
          p.fail(
            EngineError::parse_at(
              "Frame starting from current row cannot have preceding rows",
              p.peek().offset,
            ),
          )
        FrameBound::Following(_) =>
          p.fail(
            EngineError::parse_at(
              "Frame starting from following row cannot have preceding rows",
              p.peek().offset,
            ),
          )
        _ => ()
      }
    FrameBound::CurrentRow =>
      if following_start {
        p.fail(
          EngineError::parse_at(
            "Frame starting from following row cannot have preceding rows",
            p.peek().offset,
          ),
        )
      }
    _ => ()
  }
}

///|
/// Parse `EXCLUDE CURRENT ROW`, `EXCLUDE NO OTHERS`, `EXCLUDE GROUP`, `EXCLUDE TIES`, or nothing.
///
/// All four are parsed into data. The two that need peer groups are refused at bind time by
/// name, so what this engine implements is stated in one place rather than at every call site.
fn parse_frame_exclusion(p : Parser) -> WindowExclusion {
  if !p.eat_keyword("exclude") {
    return WindowExclusion::NoOthers
  }
  if p.eat_keyword("current") {
    p.expect_keyword("row")
    return WindowExclusion::CurrentRow
  }
  if p.eat_keyword("no") {
    p.expect_keyword("others")
    return WindowExclusion::NoOthers
  }
  if p.eat_keyword("group") {
    return WindowExclusion::Group
  }
  if p.eat_keyword("ties") {
    return WindowExclusion::Ties
  }
  p.fail(
    EngineError::parse_at(
      "expected CURRENT ROW, NO OTHERS, GROUP or TIES after EXCLUDE",
      p.peek().offset,
    ),
  )
  WindowExclusion::NoOthers
}

///|
/// Parse one frame bound: UNBOUNDED PRECEDING, <n> PRECEDING, CURRENT ROW, <n> FOLLOWING or
/// UNBOUNDED FOLLOWING.
///
/// The two invalid combinations DuckDB rejects at parse time are rejected here with the same
/// reading: a frame cannot start at UNBOUNDED FOLLOWING. The bound that comes back is refused
/// later only when it truly cannot be computed, never silently replaced.
fn parse_frame_bound(p : Parser) -> FrameBound {
  if p.eat_keyword("unbounded") {
    if p.eat_keyword("preceding") {
      return FrameBound::UnboundedPreceding
    }
    if p.eat_keyword("following") {
      return FrameBound::UnboundedFollowing
    }
    p.fail(
      EngineError::parse_at(
        "expected PRECEDING or FOLLOWING after UNBOUNDED",
        p.peek().offset,
      ),
    )
    return FrameBound::CurrentRow
  }
  if p.eat_keyword("current") {
    p.expect_keyword("row")
    return FrameBound::CurrentRow
  }
  let count = match p.peek().kind {
    Number(text) => {
      ignore(p.bump())
      // DuckDB requires a constant non-negative integer here, so the text is read as one: a
      // decimal or an out-of-range value is a parse error rather than a silently rounded bound.
      let parsed = @str.parse_int64(text) catch { _ => -1L }
      if parsed < 0L {
        p.fail(
          EngineError::parse_at(
            "a frame offset must be a non-negative integer",
            p.peek().offset,
          ),
        )
        0
      } else if parsed > 2147483647L {
        p.fail(
          EngineError::parse_at("a frame offset is too large", p.peek().offset),
        )
        0
      } else {
        parsed.to_int()
      }
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "expected a frame bound (UNBOUNDED, CURRENT ROW, or an integer PRECEDING/FOLLOWING)",
          p.peek().offset,
        ),
      )
      0
    }
  }
  if p.eat_keyword("preceding") {
    FrameBound::Preceding(count)
  } else if p.eat_keyword("following") {
    FrameBound::Following(count)
  } else {
    p.fail(
      EngineError::parse_at(
        "expected PRECEDING or FOLLOWING after a frame offset",
        p.peek().offset,
      ),
    )
    FrameBound::CurrentRow
  }
}

///|
/// Parse `func([DISTINCT] expr|*)`.

///|
/// The parameter name DuckDB gives an aggregate's single argument, or `None` when the function
/// does not accept a named argument. Measured on 2.0.1: `avg(x := 1)` and `sum(arg := 1)` bind,
/// while `sum(x := 1)` and `avg(arg := 1)` are binder errors.
fn aggregate_parameter_name(func : AggFunc) -> String? {
  match func {
    // Measured on 2.0.0, DuckDB's candidates are `avg(x)` and `entropy(x ANY)`, so `x := v`
    // names the parameter for both.
    AggFunc::Avg | AggFunc::Entropy => Some("x")
    AggFunc::Sum
    | AggFunc::Count
    | AggFunc::Min
    | AggFunc::Max
    | AggFunc::List
    | AggFunc::AnyValue => Some("arg")
    _ => None
  }
}

///|
/// Read a constant BOOLEAN written as a named-argument value. A string is a CONVERSION error
/// (DuckDB: `UNNEST(x, recursive := 'hello')` fails converting the text), and an expression is
/// refused by name rather than evaluated here.
fn parser_static_bool(p : Parser, expr : Expr) -> Bool {
  match expr {
    Literal(value=Bool(b), ..) => b
    Literal(value=Int(i), ..) => i != 0L
    Literal(value=String(text), ..) => {
      p.fail(
        EngineError::Conversion(
          message="Could not convert string '" + text + "' to BOOLEAN",
        ),
      )
      false
    }
    _ => {
      p.fail(
        EngineError::NotSupported(
          feature="unnest named argument that is not a constant",
          detail="recursive and keep_parent_names are read once, so their value must be a literal; a computed value would need a per-row decision the unnest operator cannot make",
        ),
      )
      false
    }
  }
}

///|
/// Read a constant integer written as a named-argument value (`max_depth := 2`).
fn parser_static_integer(p : Parser, expr : Expr) -> Int32 {
  match expr {
    Literal(value=Int(i), ..) =>
      if i > 2147483647L || i < -2147483648L {
        p.fail(
          EngineError::Conversion(
            message="Type BIGINT with value " +
              i.to_string() +
              " can't be cast because the value is out of range for the destination type INT32",
          ),
        )
        0
      } else {
        i.to_int()
      }
    Literal(value=String(text), ..) => {
      p.fail(
        EngineError::Conversion(
          message="Could not convert string '" + text + "' to INT32",
        ),
      )
      0
    }
    _ => {
      p.fail(
        EngineError::NotSupported(
          feature="unnest max_depth that is not a constant",
          detail="max_depth decides the result TYPE, so it must be a literal; a computed depth would need a per-row type",
        ),
      )
      0
    }
  }
}

///|
fn parse_aggregate(p : Parser, func : AggFunc, name : String) -> Expr {
  p.expect_kind(LParen, "(")
  let distinct = p.eat_keyword("distinct")
  // `mode() WITHIN GROUP (ORDER BY x)` is the ordered-set spelling of MODE. The ORDER BY
  // expression is the aggregated VALUE -- measured on 2.0.1, `mode() WITHIN GROUP (ORDER BY x)`
  // answers `mode(x)` -- so it becomes the argument and keeps the sort key. MODE and
  // `percentile_cont(fraction)` are the ordered-set aggregates this engine implements
  // (`percentile_cont` writes its fraction inside the argument list, so it parses on the call
  // path); for any other aggregate name DuckDB itself rejects the spelling ("Unknown ordered
  // aggregate"), and that rejection is kept here rather than turned into a named refusal, which
  // would score a `statement error` step as a pass.
  if p.at_kind(RParen) && p.at_keyword_at(1, "within") {
    if distinct {
      p.fail(
        EngineError::parse_at(
          "DISTINCT is not allowed in combination with WITHIN GROUP",
          p.peek().offset,
        ),
      )
      return Aggregate(
        func~,
        arg=None,
        extra=None,
        distinct~,
        order_by=[],
        filter=None,
      )
    }
    if func != AggFunc::Mode {
      p.fail(
        EngineError::parse_at(
          "Unknown ordered aggregate \"" + name + "\".",
          p.peek().offset,
        ),
      )
      return Aggregate(
        func~,
        arg=None,
        extra=None,
        distinct~,
        order_by=[],
        filter=None,
      )
    }
    ignore(p.bump())
    let order_by = parse_within_group_order_by(p)
    let value = if order_by.length() > 0 {
      order_by[0].expr
    } else {
      Literal(value=Scalar::Null, logical_type=LogicalType::Null)
    }
    return parse_window_tail(
      p,
      Aggregate(
        func~,
        arg=Some(value),
        extra=None,
        distinct=false,
        order_by~,
        filter=None,
      ),
    )
  }
  // `ALL` is DuckDB's explicit "not DISTINCT" marker: `AVG(ALL 97)` is `AVG(97)`. It is eaten
  // only where DISTINCT could stand, which is where DuckDB's grammar puts it. With DISTINCT
  // already written DuckDB answers a parse error; leaving the word to `parse_expr` produces the
  // same rejection here instead of a silently different aggregate.
  let all_written = if distinct { false } else { p.eat_keyword("all") }
  // `COUNT()` with no argument counts the rows, exactly like `COUNT(*)`. Measured on 2.0.1:
  // `SELECT COUNT()` answers 1 for one row and `COUNT(DISTINCT)` stays a parse error there
  // ("DISTINCT requires at least one argument"), so the empty form is accepted only without
  // DISTINCT.
  // DuckDB also rejects `COUNT(ALL)` ("ALL requires at least one argument"), so the empty form
  // stays tied to the spelling that has no argument marker at all.
  if func == AggFunc::Count && !distinct && !all_written && p.at_kind(RParen) {
    ignore(p.bump())
    return parse_window_tail(
      p,
      Aggregate(
        func~,
        arg=None,
        extra=None,
        distinct~,
        order_by=[],
        filter=None,
      ),
    )
  }
  if p.at_kind(Star) {
    ignore(p.bump())
    p.expect_kind(RParen, ")")
    if func != AggFunc::Count {
      p.fail(
        EngineError::parse_at("'*' is only valid for COUNT", p.peek().offset),
      )
    }
    return parse_window_tail(
      p,
      Aggregate(
        func~,
        arg=None,
        extra=None,
        distinct~,
        order_by=[],
        filter=None,
      ),
    )
  }
  // A named argument on an aggregate: DuckDB's parameter names, measured on 2.0.1, are `x` for
  // avg and `arg` for sum/count/min/max/list/any_value. A name that is not the function's own
  // parameter is the same binder error DuckDB reports, not a silent positional binding.
  let named_parameter : String? = match (p.peek().kind, p.peek_at(1).kind) {
    (Ident(text), ColonEq) => {
      ignore(p.bump())
      ignore(p.bump())
      Some(text)
    }
    _ => None
  }
  match named_parameter {
    Some(parameter) =>
      match aggregate_parameter_name(func) {
        Some(expected) =>
          if parameter.to_lower() != expected {
            p.fail(
              EngineError::Binder(
                message="No function matches the given name and argument types '" +
                  name +
                  "(...)'.",
              ),
            )
          }
        None =>
          // This aggregate's DuckDB parameters have no names in this engine's table (histogram's
          // bin_count is one: the bucketed form is not implemented), so a named argument is
          // refused BY NAME rather than bound to a guessed position.
          p.fail(
            EngineError::NotSupported(
              feature="named arguments for " + name,
              detail="f(name := value) names a function parameter; this engine's functions have no parameter names to bind it to",
            ),
          )
      }
    None => ()
  }
  let arg = parse_expr(p)
  if p.failed() {
    return Aggregate(
      func~,
      arg=None,
      extra=None,
      distinct~,
      order_by=[],
      filter=None,
    )
  }
  // `bitstring_agg(arg, min, max)` carries a RANGE, which is not the min/max-n count. Both
  // bounds stay expressions (the corpus writes them as casts), so they are bundled into one
  // two-element LIST in the aggregate's `extra` slot and evaluated once at bind time.
  if func == AggFunc::BitstringAgg && p.at_kind(Comma) {
    ignore(p.bump())
    let low = parse_expr(p)
    p.expect_kind(Comma, ",")
    let high = parse_expr(p)
    let order_by = parse_aggregate_order_by(p)
    p.expect_kind(RParen, ")")
    return parse_window_tail(
      p,
      Aggregate(
        func~,
        arg=Some(arg),
        extra=Some(ListLiteral(elements=[low, high])),
        distinct~,
        order_by~,
        filter=None,
      ),
    )
  }
  // `min(v, 2)` / `max(v, 2)` are DuckDB's n-argument forms: they return a LIST of the n
  // smallest (or largest) values. The count is parsed into the function itself, like
  // `quantile_cont`'s percentile, because DuckDB requires it to be a constant; that keeps one
  // expression slot per SQL argument. The name in the error is the function actually called, so
  // `sum(x, 2)` is not reported as a min/max gap.
  let mut func = func
  if p.at_kind(Comma) {
    match func {
      AggFunc::Min => func = AggFunc::MinN(parse_aggregate_count(p, "min"))
      AggFunc::Max => func = AggFunc::MaxN(parse_aggregate_count(p, "max"))
      _ => {
        // A NAMED second argument, as in histogram(1, bin_count := 2), names a DuckDB parameter
        // this engine's aggregate table does not bind -- histogram's bucketed form is not
        // implemented -- so it is refused by name rather than reported as an arity error for a
        // call DuckDB accepts.
        if p.peek_at(2).kind is ColonEq {
          p.fail(
            EngineError::NotSupported(
              feature="named arguments for " + name,
              detail="f(name := value) names a function parameter; this engine's functions have no parameter names to bind it to",
            ),
          )
          return Aggregate(
            func~,
            arg=Some(arg),
            extra=None,
            distinct~,
            order_by=[],
            filter=None,
          )
        }
        // The aggregate itself exists but the extra argument does not: DuckDB has no overload
        // for this call and answers a BINDER error ("No function matches the given name and
        // argument types 'avg(INTEGER_LITERAL, ...)'", measured on 2.0.1). The argument types
        // are not known at parse time, so the message names the function instead.
        p.fail(
          EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(...)': this aggregate takes exactly one argument",
          ),
        )
        return Aggregate(
          func~,
          arg=Some(arg),
          extra=None,
          distinct~,
          order_by=[],
          filter=None,
        )
      }
    }
  }
  let order_by = parse_aggregate_order_by(p)
  p.expect_kind(RParen, ")")
  parse_window_tail(
    p,
    Aggregate(
      func~,
      arg=Some(arg),
      extra=None,
      distinct~,
      order_by~,
      filter=None,
    ),
  )
}

///|
/// Parse `approx_top_k(value, k)` and `approx_top_k(value, k ORDER BY expr [DESC])`.
///
/// `k` stays an expression here and is validated by the binder, which is where DuckDB reports a
/// non-constant `k` too, and where the error can name the value rather than the token after it.
/// `DISTINCT` is refused: counting distinct values would answer a different question than
/// counting occurrences, and `approx_top_k(DISTINCT x, k)` reads like the latter.

///|
/// Parse combine_aggr(state) and combine_aggr(state, multiplicities).
///
/// The state stays arg and the multiplicity extra, which is the slot a two-argument aggregate
/// already has (arg_max's key). DISTINCT is refused: it would ask which states are distinct,
/// and a state is not a value this engine orders or hashes.
fn parse_combine_aggr(p : Parser) -> Expr {
  p.expect_kind(LParen, "(")
  let distinct = p.eat_keyword("distinct")
  if distinct {
    p.fail(
      EngineError::NotSupported(
        feature="DISTINCT with combine_aggr",
        detail="combine_aggr merges every state it is given; DISTINCT would need an equality on states that this engine does not define",
      ),
    )
  }
  let arg = parse_expr(p)
  let extra : Expr? = if p.eat_kind(Comma) { Some(parse_expr(p)) } else { None }
  let order_by = parse_aggregate_order_by(p)
  p.expect_kind(RParen, ")")
  Aggregate(
    func=AggFunc::CombineAggr,
    arg=Some(arg),
    extra~,
    distinct=false,
    order_by~,
    filter=None,
  )
}

///|
fn parse_approx_top_k(p : Parser) -> Expr {
  p.expect_kind(LParen, "(")
  let distinct = p.eat_keyword("distinct")
  if distinct {
    p.fail(
      EngineError::NotSupported(
        feature="DISTINCT with approx_top_k",
        detail="approx_top_k counts occurrences; DISTINCT would make every count 1",
      ),
    )
  }
  let value = parse_expr(p)
  p.expect_kind(Comma, ",")
  let k = parse_expr(p)
  let order_by = parse_aggregate_order_by(p)
  p.expect_kind(RParen, ")")
  Aggregate(
    func=AggFunc::ApproxTopK,
    arg=Some(value),
    extra=Some(k),
    distinct=false,
    order_by~,
    filter=None,
  )
}

///|
/// Parse `lttb(x, y, n)`, `lttb(x, y, n ORDER BY x)` and the other aggregate spellings.
///
/// The third argument is DuckDB's target point count. It is folded into the function (like
/// `arg_max`'s count) because DuckDB requires it to be a CONSTANT: `lttb(x, y, x::BIGINT)`
/// is the binder error "the number of points (third argument) must be a constant", and
/// `lttb(x, y, 1)` is "the number of points must be at least 2". Both are raised here, at
/// parse time, as Binder errors -- the same rejection category DuckDB reports, so a
/// `statement error` step sees a rejection rather than a refusal.
///
/// `DISTINCT` is refused by name: DuckDB's DISTINCT on a multi-argument aggregate
/// deduplicates the whole argument tuple, while this engine's DISTINCT keeps one row per
/// distinct first-argument value. Answering the latter for the former would be a different
/// query.
fn parse_lttb(p : Parser) -> Expr {
  p.expect_kind(LParen, "(")
  if p.eat_keyword("distinct") {
    p.fail(
      EngineError::NotSupported(
        feature="DISTINCT with lttb",
        detail="DISTINCT on a multi-argument aggregate deduplicates the whole (x, y) tuple; this engine's DISTINCT keeps one row per distinct first argument, which is a different population of points",
      ),
    )
  }
  let x = parse_expr(p)
  p.expect_kind(Comma, ",")
  let y = parse_expr(p)
  p.expect_kind(Comma, ",")
  let count_expr = parse_expr(p)
  let n : Int64 = match count_expr {
    Literal(value=Scalar::Null, ..) => {
      p.fail(
        EngineError::Binder(
          message="lttb: the number of points must not be NULL",
        ),
      )
      2L
    }
    _ =>
      match folded_int_literal(count_expr) {
        Some(value) => value
        None => {
          p.fail(
            EngineError::Binder(
              message="lttb: the number of points (third argument) must be a constant",
            ),
          )
          2L
        }
      }
  }
  if n < 2L {
    p.fail(
      EngineError::Binder(
        message="lttb: the number of points must be at least 2",
      ),
    )
  }
  let order_by = parse_aggregate_order_by(p)
  p.expect_kind(RParen, ")")
  Aggregate(
    func=AggFunc::Lttb(n),
    arg=Some(x),
    extra=Some(y),
    distinct=false,
    order_by~,
    filter=None,
  )
}

///|
/// Parse `arg_max(value, key)` / `arg_min(value, key)`.
///
/// Both expressions are kept: `value` is what the aggregate returns, and `key` is compared to
/// choose the row. `DISTINCT` is refused rather than guessed at, because the one-argument
/// deduplication this engine implements has no defined meaning for a keyed pair.
fn parse_two_argument_aggregate(p : Parser, func : AggFunc) -> Expr {
  p.expect_kind(LParen, "(")
  let distinct = p.eat_keyword("distinct")
  if distinct {
    p.fail(
      EngineError::NotSupported(
        feature="DISTINCT with a two-argument aggregate",
        detail="the two-argument form has no defined DISTINCT semantics here",
      ),
    )
  }
  let value = parse_expr(p)
  p.expect_kind(Comma, ",")
  let key = parse_expr(p)
  // `arg_max(value, key, n)` returns a LIST of n values ranked by key. The count joins the
  // function (DuckDB requires a constant), leaving `extra` as the key.
  let mut func = func
  if p.at_kind(Comma) {
    func = match func {
      AggFunc::ArgMax => AggFunc::ArgMaxN(parse_aggregate_count(p, "arg_max"))
      AggFunc::ArgMin => AggFunc::ArgMinN(parse_aggregate_count(p, "arg_min"))
      AggFunc::ArgMaxNullsLast =>
        AggFunc::ArgMaxNullsLastN(
          parse_aggregate_count(p, "arg_max_nulls_last"),
        )
      AggFunc::ArgMinNullsLast =>
        AggFunc::ArgMinNullsLastN(
          parse_aggregate_count(p, "arg_min_nulls_last"),
        )
      // Every other two-argument aggregate takes exactly two arguments. Three is DuckDB's
      // binder error for the call, and reading the third as a count would invent an
      // aggregate that does not exist.
      other => {
        p.fail(
          EngineError::Binder(
            message="No function matches the given name and argument types '" +
              aggregate_sql_name(other) +
              "'. You might need to add explicit type casts.",
          ),
        )
        other
      }
    }
  }
  let order_by = parse_aggregate_order_by(p)
  p.expect_kind(RParen, ")")
  Aggregate(
    func~,
    arg=Some(value),
    extra=Some(key),
    distinct~,
    order_by~,
    filter=None,
  )
}

///|
/// Parse the optional `(width[, scale])` of DECIMAL, defaulting to DECIMAL(18,3).
///
/// The default matches DuckDB, so `CAST(1 AS DECIMAL)` and `CAST(1 AS DECIMAL(18,3))` mean the
/// same thing rather than the first being an error. A one-argument spelling is DuckDB's
/// `DECIMAL(n, 0)`: the oracle reports DECIMAL(18,0) for `typeof(1::DECIMAL(18))`, so reading it
/// as a missing scale would refuse a type DuckDB has.
///
/// The width and scale are validated here because DuckDB rejects an impossible pair before any
/// row is read: width must be between 1 and 38 and scale must not exceed it. Accepting the pair
/// made `1::DECIMAL(2,5)` answer a value for a type the oracle refuses -- a plausible wrong
/// answer. The category is Binder, which is how the oracle classifies the same mistakes.
fn parse_decimal_type(p : Parser) -> LogicalType {
  if p.peek().kind != LParen {
    return Decimal(18, 3)
  }
  ignore(p.bump())
  let width = parse_type_modifier(p, "DECIMAL width")
  let scale = if p.eat_kind(RParen) {
    0
  } else {
    match p.peek().kind {
      Comma => ignore(p.bump())
      _ =>
        p.fail(
          EngineError::parse_at(
            "expected a comma after the DECIMAL width",
            p.peek().offset,
          ),
        )
    }
    let value = parse_type_modifier(p, "DECIMAL scale")
    match p.peek().kind {
      RParen => ignore(p.bump())
      _ =>
        p.fail(
          EngineError::parse_at(
            "expected a closing paren after the DECIMAL scale",
            p.peek().offset,
          ),
        )
    }
    value
  }
  if !p.failed() {
    if width < 1 || width > 38 {
      p.fail(
        EngineError::Binder(
          message="DECIMAL type width must be between 1 and 38",
        ),
      )
    } else if scale > width {
      p.fail(
        EngineError::Binder(
          message="DECIMAL type scale cannot be greater than width",
        ),
      )
    }
  }
  Decimal(width, scale)
}

///|
/// A non-negative whole number used as a type modifier.
fn parse_type_modifier(p : Parser, what : String) -> Int32 {
  match p.peek().kind {
    Number(text) => {
      ignore(p.bump())
      match try_parse_int64(text) {
        Some(value) =>
          if value < 0L || value > 2147483647L {
            p.fail(
              EngineError::parse_at(what + " is out of range", p.peek().offset),
            )
            0
          } else {
            value.to_int()
          }
        None => {
          p.fail(
            EngineError::parse_at(
              what + " must be a whole number",
              p.peek().offset,
            ),
          )
          0
        }
      }
    }
    _ => {
      p.fail(EngineError::parse_at("expected " + what, p.peek().offset))
      0
    }
  }
}

///|
/// Fold an integer literal that may carry a unary sign.
///
/// The lexer keeps the sign separate from the number, so `-1000` parses as
/// `Negate(Literal(1000))` rather than as a negative literal. `range()` and the counted
/// aggregates (`min(v, n)`, `arg_max(v, k, n)`) need the value, so the folding lives here
/// instead of widening the AST.
fn folded_int_literal(expr : Expr) -> Int64? {
  match expr {
    Literal(value=Int(value), ..) => Some(value)
    Unary(op=Negate, operand=Literal(value=Int(value), ..)) =>
      // Negating BIGINT's minimum would overflow; refusing is exact, guessing would not be.
      if value == -9223372036854775808L {
        None
      } else {
        Some(-value)
      }
    Unary(op=Plus, operand~) => folded_int_literal(operand)
    _ => None
  }
}

///|
/// Parse the count of `min(v, n)` / `max(v, n)` / `arg_max(v, k, n)` / `arg_min(v, k, n)`.
///
/// DuckDB requires a constant integer count, and refuses both `n` below 1 and `n` of
/// 1,000,000 or more -- checked against DuckDB 2.0.1, where `min(v, 999999)` answered and
/// `min(v, 0)`, `min(v, 1000000)` and `min(v, 1.5)` were rejected. The same rules apply here,
/// at parse time, so this engine never accepts a count DuckDB would reject and never silently
/// treats a computed count as a constant.
fn parse_aggregate_count(p : Parser, name : String) -> Int32 {
  p.expect_kind(Comma, ",")
  let expr = parse_expr(p)
  let count = match folded_int_literal(expr) {
    Some(value) => value
    None => {
      p.fail(
        EngineError::parse_at(
          name + " requires a constant integer count",
          p.peek().offset,
        ),
      )
      1L
    }
  }
  if count < 1L || count >= 1000000L {
    p.fail(
      EngineError::parse_at(
        name + " count must be between 1 and 999999",
        p.peek().offset,
      ),
    )
    return 1
  }
  count.to_int()
}

///|
/// Parse `range(start, stop[, step])` into a GENERATED source.
///
/// The node carries the parameters and the row count, so the rows are created when the scan
/// asks for them rather than at parse time. That is what removes the old 100000-row parse-time
/// cap without raising it: a consumer that needs only a prefix (a LIMIT, or `count(*)`) never
/// materialises the rest. A consumer that needs every row still materialises them, and
/// `range_relation` keeps a named guard for that case.
///
/// A negative step is a first-class case: `range(0, -1000, -1)` is the descending range DuckDB
/// documents, and one of its own test files uses it to grow a table downwards.
///
/// Two overloads are implemented: the integer one, whose bounds and step must be integer
/// literals, and `range(DATE, DATE, INTERVAL step)`, whose rows are TIMESTAMP. The temporal
/// shape is the one `test_avg.test` asks for and it is measured on 2.0.1: the interval addition
/// is a fixed number of microseconds (day and sub-day fields), the bound is START-inclusive and
/// STOP-exclusive, and the row count is `ceil(|stop - start| / |step|)`. Everything else -- a
/// TIMESTAMP bound, an interval with a MONTH field, a non-constant argument -- is refused BY
/// NAME instead of being approximated with a different type or a guessed count.
fn parse_range_ref(p : Parser) -> FromSource {
  ignore(p.bump())
  let args : Array[Expr] = []
  while !p.failed() && !p.at_kind(RParen) {
    args.push(parse_expr(p))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  let as_name = parse_optional_alias(p)
  let mut column_names : Array[String] = []
  if p.at_kind(LParen) {
    column_names = parse_optional_column_list(p)
  }
  let ints : Array[Int64] = []
  let mut all_integer = true
  for arg in args {
    match folded_int_literal(arg) {
      Some(value) => ints.push(value)
      None => all_integer = false
    }
  }
  if !all_integer {
    return parse_temporal_range_ref(p, args, as_name, column_names)
  }
  if ints.length() == 0 || ints.length() > 3 {
    p.fail(
      EngineError::parse_at(
        "range() takes one to three arguments: range(stop), range(start, stop) or range(start, stop, step)",
        p.peek().offset,
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  let start = if ints.length() >= 2 { ints[0] } else { 0L }
  let stop = if ints.length() == 1 { ints[0] } else { ints[1] }
  let step = if ints.length() >= 3 { ints[2] } else { 1L }
  if step == 0L {
    p.fail(
      EngineError::NotSupported(
        feature="range()",
        detail="range step must not be zero",
      ),
    )
  }
  let count = range_count(start, stop, step)
  if count.compare(@big.BigInt::from_int64(2147483647L)) > 0 {
    p.fail(
      EngineError::NotSupported(
        feature="range()",
        detail="a range of more than 2147483647 rows exceeds the engine 32-bit row counter",
      ),
    )
  }
  RangeRef(
    start~,
    step~,
    count=count.to_int(),
    value_type=BigInt,
    as_name~,
    column_names~,
  )
}

///|
/// The DATE a constant bound names, or `None` when the argument is not a constant DATE.
///
/// Both spellings DuckDB accepts are folded: the typed literal `DATE '2024-11-01'` and the cast
/// `'2024-11-01'::DATE` (a string literal cast to DATE), which is how the corpus writes it.
fn folded_date_days(expr : Expr) -> Int32? {
  match expr {
    Literal(value=Scalar::Date(days), ..) => Some(days)
    Cast(expr=Literal(value=Scalar::String(text), ..), target=Date) =>
      parse_date_literal(text)
    Unary(op=Plus, operand~) => folded_date_days(operand)
    _ => None
  }
}

///|
/// The INTERVAL a constant step names, or `None` when the argument is not a constant interval.
///
/// The typed literal, its cast spelling and a unary minus are folded. A negation that would
/// overflow a field answers `None` and is refused by name with the other unsupported shapes.
fn folded_interval_constant(expr : Expr) -> Interval? {
  match expr {
    Literal(value=Scalar::Interval(value), ..) => Some(value)
    Cast(expr=Literal(value=Scalar::String(text), ..), target=Interval) =>
      parse_interval_literal(text)
    Unary(op=Plus, operand~) => folded_interval_constant(operand)
    Unary(op=Negate, operand~) =>
      match folded_interval_constant(operand) {
        Some(value) => negate_interval_constant(value)
        None => None
      }
    _ => None
  }
}

///|
/// Negate a constant INTERVAL exactly, or `None` when a field would overflow.
fn negate_interval_constant(value : Interval) -> Interval? {
  if value.months == -2147483647 - 1 || value.days == -2147483647 - 1 {
    return None
  }
  if value.micros == -9223372036854775807L - 1L {
    return None
  }
  Some({ months: -value.months, days: -value.days, micros: -value.micros, })
}

///|
/// Parse the measured temporal overload `range(DATE start, DATE stop, INTERVAL step)`.
///
/// Called only when some argument is not an integer literal. It either builds the TIMESTAMP
/// range or refuses the shape by name; it never falls back to an integer range, because a
/// guessed bound would be a plausible wrong row set.
fn parse_temporal_range_ref(
  p : Parser,
  args : Array[Expr],
  as_name : String?,
  column_names : Array[String],
) -> FromSource {
  if args.length() == 3 {
    let start_days = folded_date_days(args[0])
    let stop_days = folded_date_days(args[1])
    let step = folded_interval_constant(args[2])
    match (start_days, stop_days, step) {
      (Some(start), Some(stop), Some(interval)) =>
        return temporal_range_ref(
          p, start, stop, interval, as_name, column_names,
        )
      _ => ()
    }
  }
  // Name the temporal shapes DuckDB has but this engine does not implement, so the report keeps
  // naming the missing construct instead of calling it a non-integer range.
  let mut temporal = false
  for arg in args {
    if folded_date_days(arg) is Some(_) ||
      folded_interval_constant(arg) is Some(_) ||
      folded_timestamp_constant(arg) {
      temporal = true
    }
  }
  if temporal {
    p.fail(
      EngineError::NotSupported(
        feature="range() over a TIMESTAMP bound or a calendar interval step",
        detail="the implemented temporal overload is range(DATE, DATE, INTERVAL step) with a " +
          "constant DATE start/stop and an interval whose months are zero; DuckDB also accepts " +
          "TIMESTAMP bounds and month steps, which this engine does not implement",
      ),
    )
  } else {
    p.fail(
      EngineError::NotSupported(
        feature="range()",
        detail="range arguments must be integer literals, or a constant DATE start/stop with a " +
          "constant INTERVAL step",
      ),
    )
  }
  ValuesRef(rows=[], as_name=None, column_names=[])
}

///|
/// Whether an argument is a constant TIMESTAMP, used only to NAME the refusal above.
fn folded_timestamp_constant(expr : Expr) -> Bool {
  match expr {
    Literal(value=Scalar::Timestamp(_), ..) => true
    Cast(expr=Literal(value=Scalar::String(_), ..), target=Timestamp) => true
    Unary(op=Plus | Negate, operand~) => folded_timestamp_constant(operand)
    _ => false
  }
}

///|
/// Build the TIMESTAMP range for constant DATE bounds and a fixed-length INTERVAL step.
fn temporal_range_ref(
  p : Parser,
  start_days : Int32,
  stop_days : Int32,
  step : Interval,
  as_name : String?,
  column_names : Array[String],
) -> FromSource {
  // DuckDB rejects infinite bounds (measured on 2.0.1: the series functions answer the Invalid
  // Input "Interval infinite bounds not supported").
  if start_days == date_infinity_days ||
    start_days == date_neg_infinity_days ||
    stop_days == date_infinity_days ||
    stop_days == date_neg_infinity_days {
    p.fail(
      EngineError::InvalidInput(
        message="Interval infinite bounds not supported",
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  // A MONTH step is calendar arithmetic, not a fixed number of microseconds: the count depends
  // on which months the series crosses. Refused by name rather than guessed.
  if step.months != 0 {
    p.fail(
      EngineError::NotSupported(
        feature="range() over a calendar interval step",
        detail="a step with a MONTH field advances by calendar months; this engine generates " +
          "date ranges only for fixed-length (day and sub-day) intervals",
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  // Measured on 2.0.1: a composite interval whose fields point in OPPOSITE directions is the
  // Binder Error "RANGE with composite interval that has mixed signs is not supported". Summing
  // the fields would answer a range DuckDB has no query for.
  if (step.days > 0 && step.micros < 0) || (step.days < 0 && step.micros > 0) {
    p.fail(
      EngineError::Binder(
        message="RANGE with composite interval that has mixed signs is not supported",
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  let day_micros = @big.BigInt::from_int64(86400000000L)
  let zero = @big.BigInt::from_int64(0L)
  let start = @big.BigInt::from_int64(start_days.to_int64()).mul(day_micros)
  let stop = @big.BigInt::from_int64(stop_days.to_int64()).mul(day_micros)
  let fixed_step = @big.BigInt::from_int64(step.days.to_int64())
    .mul(day_micros)
    .add(@big.BigInt::from_int64(step.micros))
  if !bigint_fits_int64(start) ||
    !bigint_fits_int64(stop) ||
    !bigint_fits_int64(fixed_step) {
    p.fail(
      EngineError::NotSupported(
        feature="range() over a DATE outside the TIMESTAMP range",
        detail="the DATE bounds and the interval step must convert to a TIMESTAMP, whose range " +
          "is the signed 64-bit microsecond range",
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  let start_micros = start.to_int64()
  let step_micros = fixed_step.to_int64()
  if step_micros == 0L {
    // Measured on 2.0.1: a zero interval step is the Binder Error "interval cannot be 0!".
    p.fail(EngineError::Binder(message="interval cannot be 0!"))
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  let distance = if step_micros > 0L {
    stop.sub(start)
  } else {
    start.sub(stop)
  }
  let stride = if step_micros > 0L { fixed_step } else { fixed_step.abs() }
  // `ceil(distance / stride)`: measured on 2.0.1, range(DATE '2024-11-01', DATE '2024-11-02',
  // INTERVAL 5 HOUR) has 5 rows and range(DATE '2024-11-01', DATE '2024-11-02', INTERVAL 25
  // HOUR) has 1, so a partial final step still counts and START is included.
  let count = if distance.compare(zero) <= 0 {
    zero
  } else {
    distance.add(stride.sub(@big.BigInt::from_int64(1L))).div(stride)
  }
  if count.compare(@big.BigInt::from_int64(2147483647L)) > 0 {
    p.fail(
      EngineError::NotSupported(
        feature="range()",
        detail="a range of more than 2147483647 rows exceeds the engine 32-bit row counter",
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  RangeRef(
    start=start_micros,
    step=step_micros,
    count=count.to_int(),
    value_type=Timestamp,
    as_name~,
    column_names~,
  )
}

///|
/// Whether an exact integer fits the signed 64-bit range.
fn bigint_fits_int64(value : @big.BigInt) -> Bool {
  let max = @big.BigInt::from_int64(9223372036854775807L)
  let min = max.neg().sub(@big.BigInt::from_int64(1L))
  value.compare(max) <= 0 && value.compare(min) >= 0
}

///|
/// How many rows `range(start, stop, step)` yields, computed exactly with 128-bit integers.
///
/// The distance between two Int64 endpoints can overflow Int64 (`range(-2^63, 2^63-1)` is the
/// obvious case), so the count is computed in BIGINT and converted only after the parser has
/// checked it against the 32-bit row counter.
fn range_count(start : Int64, stop : Int64, step : Int64) -> @big.BigInt {
  let from = @big.BigInt::from_int64(start)
  let to = @big.BigInt::from_int64(stop)
  let stride = @big.BigInt::from_int64(step).abs()
  let distance = if step > 0L { to.sub(from) } else { from.sub(to) }
  let zero = @big.BigInt::from_int64(0L)
  if distance.compare(zero) <= 0 {
    return zero
  }
  let one = @big.BigInt::from_int64(1L)
  distance.add(stride.sub(one)).div(stride)
}

///|
/// Parse a table function call in FROM position: `name(args...) [AS alias] [(column, ...)]`.
///
/// Only the CALL is parsed here. Whether this engine has a row producer for the function, and
/// what exactly it produces, is decided in `table_fn_relation`, so an unimplemented function is
/// refused BY NAME in the planner instead of being reported as a syntax error at the
/// parenthesis.
fn parse_table_fn_ref(p : Parser, name : String) -> FromSource {
  let (args, named) = parse_table_fn_args(p)
  let as_name = parse_from_alias(p)
  let column_names = parse_optional_column_list(p)
  TableFnRef(name=name.to_lower(), args~, named~, as_name~, column_names~)
}

///|
/// Parse the parenthesised argument list of a table function, splitting positional from named
/// (`bin_count := 2`) arguments.
///
/// Named arguments are kept in the AST rather than dropped: a function that does not accept one
/// must refuse it (DuckDB answers a Binder error), and silently ignoring it would answer a
/// different question than the one asked.
fn parse_table_fn_args(p : Parser) -> (Array[Expr], Array[(String, Expr)]) {
  ignore(p.bump())
  let args : Array[Expr] = []
  let named : Array[(String, Expr)] = []
  while !p.failed() && !p.at_kind(RParen) {
    // DuckDB keeps `:=` as one token. The other spelling `=>` is not tokenized here, so it
    // stays a parse error rather than being silently read as a comparison.
    let mut parsed_named = false
    match p.peek().kind {
      Ident(label) =>
        if p.peek_at(1).kind is ColonEq {
          ignore(p.bump())
          ignore(p.bump())
          let value = parse_expr(p)
          named.push((label.to_lower(), value))
          parsed_named = true
        }
      _ => ()
    }
    if !parsed_named {
      args.push(parse_expr(p))
    }
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  (args, named)
}

///|
/// Parse `generate_series(stop)`, `(start, stop)` or `(start, stop, step)` with integer
/// arguments, folded into the same streaming row-count source `range` uses.
///
/// The oracle (2.0.1) resolves the integer overloads as `generate_series(stop BIGINT)`,
/// `(start BIGINT, stop BIGINT)` and `(start BIGINT, stop BIGINT, step BIGINT)`, answers
/// BIGINT and INCLUDES `stop`. The TIMESTAMP overloads need a calendar increment this engine
/// does not implement, so they are refused by name rather than guessed at.
fn parse_generate_series_ref(p : Parser) -> FromSource {
  let (args, named) = parse_table_fn_args(p)
  let as_name = parse_from_alias(p)
  let column_names = parse_optional_column_list(p)
  if named.length() > 0 {
    p.fail(
      EngineError::Binder(message="generate_series() takes no named arguments"),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  let ints : Array[Int64] = []
  for arg in args {
    match folded_int_literal(arg) {
      Some(value) => ints.push(value)
      None =>
        p.fail(
          EngineError::NotSupported(
            feature="table function in FROM: generate_series()",
            detail="only the integer overloads are implemented; the TIMESTAMP overloads of " +
              "generate_series in FROM position are not, even though range(DATE, DATE, " +
              "INTERVAL step) is",
          ),
        )
    }
  }
  if p.failed() {
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  if ints.length() == 0 || ints.length() > 3 {
    p.fail(
      EngineError::parse_at(
        "generate_series() takes one to three arguments: generate_series(stop), (start, stop) or (start, stop, step)",
        p.peek().offset,
      ),
    )
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  let start = if ints.length() >= 2 { ints[0] } else { 0L }
  let stop = if ints.length() == 1 { ints[0] } else { ints[1] }
  let step = if ints.length() >= 3 { ints[2] } else { 1L }
  if step == 0L {
    // Measured on 2.0.1: every integer step of zero is a BINDER error, not a missing feature,
    // so a `statement error` step gets the rejection it asks for.
    p.fail(EngineError::Binder(message="interval cannot be 0!"))
    return ValuesRef(rows=[], as_name=None, column_names=[])
  }
  let count = generate_series_count(start, stop, step)
  if count.compare(@big.BigInt::from_int64(2147483647L)) > 0 {
    p.fail(
      EngineError::NotSupported(
        feature="table function in FROM: generate_series()",
        detail="a series of more than 2147483647 rows exceeds the engine 32-bit row counter",
      ),
    )
  }
  GenerateSeriesRef(
    start~,
    step~,
    count=count.to_int(),
    as_name~,
    column_names~,
  )
}

///|
/// How many rows `generate_series(start, stop, step)` yields, computed exactly.
///
/// Unlike `range`, `stop` is INCLUDED (measured on 2.0.1): the count is
/// `floor(|stop - start| / |step|) + 1` when the direction matches, and zero when it does not.
fn generate_series_count(
  start : Int64,
  stop : Int64,
  step : Int64,
) -> @big.BigInt {
  let from = @big.BigInt::from_int64(start)
  let to = @big.BigInt::from_int64(stop)
  let stride = @big.BigInt::from_int64(step).abs()
  let distance = if step > 0L { to.sub(from) } else { from.sub(to) }
  let zero = @big.BigInt::from_int64(0L)
  if distance.compare(zero) < 0 {
    return zero
  }
  let one = @big.BigInt::from_int64(1L)
  distance.div(stride).add(one)
}

///|
/// Parse `quantile_cont(expr, p)` and `approx_quantile(expr, p)`.
///
/// The percentile must be a literal between 0 and 1; a computed percentile would need a second
/// argument slot the aggregate AST does not have, so it is refused explicitly instead of being
/// silently treated as a different query.
///
/// `approx_quantile(x, [p1, p2])` is DuckDB's list form and returns a LIST with one element per
/// percentile. Every percentile must be a numeric literal in [0, 1], for the same reason the
/// scalar form's must: a computed percentile would need a second argument slot the aggregate AST
/// does not have.
///
/// The list form is implemented for `approx_quantile` only. `quantile_cont` list form is still
/// refused by name: its element type is the scalar form's result type, which this engine types
/// differently from DuckDB for DECIMAL arguments, so the list would advertise a type it does not
/// produce.
fn parse_quantile_fn(p : Parser, name : String) -> Expr {
  p.expect_kind(LParen, "(")
  let arg = parse_expr(p)
  p.expect_kind(Comma, ",")
  if p.at_kind(LBracket) {
    let list_expr = parse_expr(p)
    let percentiles : Array[Double] = []
    match list_expr {
      ListLiteral(elements~) =>
        for element in elements {
          let value = match element {
            Literal(value~, ..) =>
              match literal_as_double(value) {
                Some(v) => v
                None => {
                  p.fail(
                    EngineError::parse_at(
                      name + " requires numeric literal percentiles",
                      p.peek().offset,
                    ),
                  )
                  0.0
                }
              }
            _ => {
              p.fail(
                EngineError::parse_at(
                  name + " requires literal percentiles, not expressions",
                  p.peek().offset,
                ),
              )
              0.0
            }
          }
          if value < 0.0 || value > 1.0 {
            p.fail(
              EngineError::parse_at(
                name + " percentile must be between 0 and 1",
                p.peek().offset,
              ),
            )
          }
          percentiles.push(value)
        }
      _ =>
        p.fail(
          EngineError::parse_at(
            name + " requires a list of literal percentiles",
            p.peek().offset,
          ),
        )
    }
    let order_by = parse_aggregate_order_by(p)
    p.expect_kind(RParen, ")")
    if name != "approx_quantile" {
      p.fail(
        EngineError::NotSupported(
          feature=name + " with a list of percentiles",
          detail="only approx_quantile's list form is implemented; call " +
            name +
            " once per percentile",
        ),
      )
    }
    return Aggregate(
      func=AggFunc::ApproxQuantileList(percentiles),
      arg=Some(arg),
      extra=None,
      distinct=false,
      order_by~,
      filter=None,
    )
  }
  let percentile_expr = parse_expr(p)
  let order_by = parse_aggregate_order_by(p)
  p.expect_kind(RParen, ")")
  // The percentile is a CONSTANT expression, not necessarily a literal: DuckDB folds it at bind
  // time and reports a NULL one as the Binder error `The "quantile" argument in function
  // "quantile_cont" must not be NULL` (measured; lambda_constant_null.test is the corpus step).
  // The ordered-set path already folds fractions and pins those messages, so its helpers answer
  // this form too rather than a second, weaker literal-only rule.
  let percentile = match ordered_set_fraction_scalar(p, name, percentile_expr) {
    Some(value) => ordered_set_fraction_value(p, name, value, in_list=false)
    None => 0.0
  }
  let func = if name == "approx_quantile" {
    AggFunc::ApproxQuantile(percentile)
  } else if name == "quantile_disc" || name == "quantile" {
    AggFunc::QuantileDisc(percentile)
  } else {
    AggFunc::QuantileCont(percentile)
  }
  Aggregate(
    func~,
    arg=Some(arg),
    extra=None,
    distinct=false,
    order_by~,
    filter=None,
  )
}

///|
/// A numeric scalar as a Double, or None when the variant is not numeric.
fn literal_as_double(value : Scalar) -> Double? {
  match value {
    Double(v) => Some(v)
    Int(v) => Some(v.to_double())
    Float(v) => Some(v.to_double())
    Decimal(unscaled, scale) => {
      let mut divisor = 1.0
      let mut i = 0
      while i < scale.to_int() {
        divisor = divisor * 10.0
        i = i + 1
      }
      Some(unscaled.to_double() / divisor)
    }
    _ => None
  }
}

///|
/// The fraction(s) of an ordered-set aggregate: one scalar, or DuckDB's list form.
priv enum OrderedSetFraction {
  Single(Double)
  Many(Array[Double])
}

///|
/// What keeps a percentile-fraction expression from folding to a constant.
///
/// An ordered-set aggregate accepts a CONSTANT fraction of any shape: DuckDB evaluates the
/// expression while binding and only the VALUE decides the answer or the rejection. Three shapes
/// stop that fold, and each has its own measured wording on 2.0.1, so they are distinguished here
/// instead of being refused under one feature name.
priv enum FractionFold {
  Foldable
  NestsAggregate
  ContainsWindow
  NotConstant
}

///|
/// How strongly one fold obstruction outranks another when both appear in one expression.
///
/// Measured on 2.0.1, the oracle reports the STRONGEST obstruction in the expression:
/// `percentile_cont(i + sum(1)) ...` is "aggregate function calls cannot be nested", even though
/// the expression also holds a column; `percentile_cont(sum(1) + row_number() over ()) ...` names
/// the nested aggregate; `percentile_cont(i + row_number() over ()) ...` names the window call;
/// and a column alone is the constant-expression rejection. The rank reproduces that order.
fn fraction_fold_rank(kind : FractionFold) -> Int32 {
  match kind {
    Foldable => 0
    NotConstant => 1
    ContainsWindow => 2
    NestsAggregate => 3
  }
}

///|
fn fraction_fold_stronger(
  left : FractionFold,
  right : FractionFold,
) -> FractionFold {
  if fraction_fold_rank(left) >= fraction_fold_rank(right) {
    left
  } else {
    right
  }
}

///|
/// Classify a percentile-fraction expression by the reason it cannot be folded, if any.
///
/// The walk is over the whole expression: `CAST('NaN' AS REAL)`, `NULL::DOUBLE[]`,
/// `CASE 1 WHEN 2 THEN 3 END`, `0.25 + 0.25` and `abs(-0.5)` are all Foldable, which is exactly
/// what DuckDB's binder does with them. A column reference, a star, a subquery, a lambda, an
/// UNNEST or a sequence call is NOT constant (the oracle's wording for a column and for
/// `(SELECT 0.5)` is "must be a constant expression"); an aggregate call is the nesting rejection;
/// a window call is the window-in-aggregate rejection. A subquery is a leaf on purpose: its body
/// belongs to another scope, so folding must not reach into it.
fn fraction_fold_kind(expr : Expr) -> FractionFold {
  match expr {
    Literal(..) => Foldable
    Column(..) => NotConstant
    Unary(operand~, ..) => fraction_fold_kind(operand)
    Binary(left~, right~, ..) =>
      fraction_fold_stronger(
        fraction_fold_kind(left),
        fraction_fold_kind(right),
      )
    Cast(expr~, ..)
    | TryCast(expr~, ..)
    | IsNull(expr~, ..)
    | FieldAccess(expr~, ..)
    | ExportState(expr~) => fraction_fold_kind(expr)
    IsDistinct(expr~, other~, ..) =>
      fraction_fold_stronger(
        fraction_fold_kind(expr),
        fraction_fold_kind(other),
      )
    Call(args~, named~, ..) => {
      let mut kind = Foldable
      for arg in args {
        kind = fraction_fold_stronger(kind, fraction_argument_fold_kind(arg))
      }
      for entry in named {
        let (_, value) = entry
        kind = fraction_fold_stronger(kind, fraction_fold_kind(value))
      }
      kind
    }
    Unnest(..) => NotConstant
    Case(conditions~, results~, else_~) => {
      let mut kind = Foldable
      for condition in conditions {
        kind = fraction_fold_stronger(kind, fraction_fold_kind(condition))
      }
      for result in results {
        kind = fraction_fold_stronger(kind, fraction_fold_kind(result))
      }
      match else_ {
        Some(value) =>
          kind = fraction_fold_stronger(kind, fraction_fold_kind(value))
        None => ()
      }
      kind
    }
    ListLiteral(elements~) => {
      let mut kind = Foldable
      for element in elements {
        kind = fraction_fold_stronger(kind, fraction_fold_kind(element))
      }
      kind
    }
    StructLiteral(fields~) => {
      let mut kind = Foldable
      for entry in fields {
        let (_, value) = entry
        kind = fraction_fold_stronger(kind, fraction_fold_kind(value))
      }
      kind
    }
    Aggregate(..) => NestsAggregate
    Window(..) => ContainsWindow
    SequenceCall(..) => NotConstant
    Lambda(..) => NotConstant
    UnpackStar(..) => NotConstant
    ScalarSubquery(..) => NotConstant
    InSubquery(..) => NotConstant
    ArraySubquery(..) => NotConstant
  }
}

///|
/// The classification of one ARGUMENT of a call in a percentile position.
///
/// A lambda is not a value, but a call whose arguments are all constants -- a lambda among them --
/// is still a constant expression: DuckDB folds 'filter(NULL, (lambda x: x))' to NULL and then
/// reports the NULL percentile (measured on 2.0.1; lambda_constant_null.test is the corpus step).
/// Everywhere else a lambda stays NotConstant, so a bare lambda is never evaluated here.
fn fraction_argument_fold_kind(expr : Expr) -> FractionFold {
  match expr {
    Lambda(..) => Foldable
    _ => fraction_fold_kind(expr)
  }
}

///|
/// DuckDB's INTERNAL name for an ordered-set aggregate, which its errors spell out: percentile_cont
/// is "quantile_cont" and percentile_disc is "quantile_disc" (measured on 2.0.1).
fn ordered_set_internal_name(name : String) -> String {
  match name.to_lower() {
    "percentile_disc" | "quantile_disc" | "quantile" => "quantile_disc"
    _ => "quantile_cont"
  }
}

///|
/// Fold a constant fraction expression with the engine's own evaluator.
///
/// The caller has already classified `expr` as Foldable, so it contains no column, aggregate,
/// window, subquery, lambda, UNNEST or sequence call: evaluating it over the one-row unit relation
/// cannot read a row or change state. Reusing `eval_expr` rather than writing a second constant
/// folder here means a folded fraction and the same expression in a select list cannot disagree
/// about its value or about the error it raises.
fn eval_fraction_constant(expr : Expr) -> Scalar? raise EngineError {
  Some(eval_expr(Relation::unit(1), expr).value_at(0))
}

///|
/// Read and validate one percentile fraction VALUE, scalar or list element.
///
/// Every failure is DuckDB's own category and wording, measured on 2.0.1: a scalar NULL is the
/// Binder error `The "quantile" argument in function "quantile_cont" must not be NULL` (the internal
/// name is what DuckDB prints), a NULL list element is the shorter `QUANTILE parameter cannot be
/// NULL`, a NaN is `QUANTILE parameter cannot be NaN`, a VARCHAR is Invalid Input `Could not
/// convert string ... to DOUBLE`, a value outside [0, 1] is the Binder error `PERCENTILEs can only
/// take parameters in the range [0, 1]`, and a value with no numeric reading (BOOLEAN, for
/// instance) is the no-function Binder error.
fn ordered_set_fraction_value(
  p : Parser,
  name : String,
  value : Scalar,
  in_list~ : Bool,
) -> Double {
  match value {
    Scalar::Null =>
      if in_list {
        p.fail(EngineError::Binder(message="QUANTILE parameter cannot be NULL"))
        0.0
      } else {
        p.fail(
          EngineError::Binder(
            message="The \"quantile\" argument in function \"" +
              ordered_set_internal_name(name) +
              "\" must not be NULL",
          ),
        )
        0.0
      }
    Scalar::String(text) => {
      p.fail(
        EngineError::InvalidInput(
          message="Could not convert string '" + text + "' to DOUBLE",
        ),
      )
      0.0
    }
    _ =>
      // NaN is neither inside nor outside [0, 1]: both comparisons are FALSE, so it has to be
      // checked before the range and reported with its own message (measured on 2.0.1 for a
      // scalar NaN, a list element NaN and a negated NaN alike).
      if scalar_is_nan(value) {
        p.fail(EngineError::Binder(message="QUANTILE parameter cannot be NaN"))
        0.0
      } else {
        match literal_as_double(value) {
          Some(percentile) =>
            if percentile < 0.0 || percentile > 1.0 {
              p.fail(
                EngineError::Binder(
                  message="PERCENTILEs can only take parameters in the range [0, 1]",
                ),
              )
              0.0
            } else {
              percentile
            }
          // A value with no numeric reading (BOOLEAN, for instance): DuckDB has no overload that
          // takes it, so this is its Binder rejection rather than a missing feature.
          None => {
            p.fail(
              EngineError::Binder(
                message="No function matches the given name and argument types '" +
                  name +
                  "(...)'.",
              ),
            )
            0.0
          }
        }
      }
  }
}

///|
/// The value of ONE fraction expression, literal or folded constant; `None` when it could not be
/// read (the parser already holds the error).
///
/// The classification refusals are recorded here so both the scalar form and the LIST form report
/// them with the same wording.
fn ordered_set_fraction_scalar(
  p : Parser,
  name : String,
  expr : Expr,
) -> Scalar? {
  match signed_literal_scalar(expr) {
    Some(value) => Some(value)
    None =>
      match fraction_fold_kind(expr) {
        NestsAggregate => {
          p.fail(
            EngineError::Binder(
              message="aggregate function calls cannot be nested",
            ),
          )
          None
        }
        ContainsWindow => {
          p.fail(
            EngineError::Binder(
              message="aggregate function calls cannot contain window function calls",
            ),
          )
          None
        }
        NotConstant => {
          p.fail(
            EngineError::Binder(
              message="The \"quantile\" argument in function \"" +
                ordered_set_internal_name(name) +
                "\" must be a constant expression",
            ),
          )
          None
        }
        Foldable =>
          eval_fraction_constant(expr) catch {
            error => {
              p.fail(error)
              None
            }
          }
      }
  }
}

///|
/// Read and validate the percentile fraction of `percentile_cont` / `percentile_disc`.
///
/// `-0.5` is a Negate over the literal, and DuckDB folds the sign before it validates the range,
/// so the sign is folded here first. Any other CONSTANT expression is folded with the engine's own
/// evaluator, which is what the oracle does while binding: `0.25 + 0.25` is 0.5, `CAST('NaN' AS
/// REAL)` is a NaN, `NULL::DOUBLE[]` is NULL, `CASE 1 WHEN 2 THEN 3 END` is NULL and
/// `0.5::DECIMAL` is 0.5. The folded value then decides scalar vs LIST form, exactly as DuckDB's
/// overload resolution does. A non-constant expression, a nested aggregate and a window call are
/// rejected with the oracle's own wording instead of being folded or refused by name.
fn ordered_set_fraction(
  p : Parser,
  name : String,
  expr : Expr,
) -> OrderedSetFraction {
  match expr {
    ListLiteral(elements~) => {
      if elements.is_empty() {
        p.fail(
          EngineError::Binder(message="Empty list in percentile not allowed"),
        )
        return Many([])
      }
      let percentiles : Array[Double] = []
      for element in elements {
        match ordered_set_fraction_scalar(p, name, element) {
          Some(value) =>
            percentiles.push(
              ordered_set_fraction_value(p, name, value, in_list=true),
            )
          None => ()
        }
      }
      Many(percentiles)
    }
    _ =>
      match ordered_set_fraction_scalar(p, name, expr) {
        Some(Scalar::List(elements)) =>
          if elements.is_empty() {
            p.fail(
              EngineError::Binder(
                message="Empty list in percentile not allowed",
              ),
            )
            Many([])
          } else {
            let percentiles : Array[Double] = []
            for element in elements {
              percentiles.push(
                ordered_set_fraction_value(p, name, element, in_list=true),
              )
            }
            Many(percentiles)
          }
        Some(value) =>
          Single(ordered_set_fraction_value(p, name, value, in_list=false))
        None => Single(0.0)
      }
  }
}

///|
/// The fraction(s) of `percentile_cont(...)` / `percentile_disc(...) WITHIN GROUP (ORDER BY ...)`.
///
/// DuckDB's shape, measured on 2.0.1: exactly one argument, either positional or the named
/// `quantile :=` parameter; a wrong count is the Parser error "Wrong number of arguments for
/// PERCENTILE_CONT" (PERCENTILE_DISC for the other name), any other parameter name is the Binder
/// error "No function matches ...". A LIST fraction is DuckDB's list form: each element is
/// validated by the same rule as the scalar fraction, an empty list is the Binder error "Empty
/// list in percentile not allowed", and the answer is a LIST with one percentile per fraction. A
/// constant expression is folded to its value (see `ordered_set_fraction`); only a non-constant
/// one is rejected.
fn parse_ordered_set_percentile(
  p : Parser,
  name : String,
  args : Array[Expr],
  named : Array[(String, Expr)],
) -> OrderedSetFraction {
  let mut fraction_expr : Expr? = None
  if args.length() == 1 && named.length() == 0 {
    fraction_expr = Some(args[0])
  } else if args.length() == 0 && named.length() == 1 {
    let (parameter, value) = named[0]
    if parameter.to_lower() == "quantile" {
      fraction_expr = Some(value)
    } else {
      // DuckDB binds the fraction as the named parameter "quantile"; any other name has no
      // matching overload, and guessing a position would answer a different question.
      p.fail(
        EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)'.",
        ),
      )
    }
  } else {
    p.fail(
      EngineError::parse_at(
        "Wrong number of arguments for " + name.to_upper(),
        p.peek().offset,
      ),
    )
  }
  match fraction_expr {
    None => Single(0.0)
    Some(expr) => ordered_set_fraction(p, name, expr)
  }
}

///|
/// The value of a numeric literal, folding a unary sign the way the lexer leaves it separate from
/// the number (`-0.5` parses as `Negate(Literal(0.5))`).
///
/// Returns `None` for anything that is not a literal with an optional `+`/`-` in front, which is
/// what lets the fraction reader tell `-0.25` (a signed literal, which DuckDB validates and rejects
/// as out of range) from `0.25 + 0.25` (a constant EXPRESSION, which the fraction reader folds to
/// the value 0.5).
fn signed_literal_scalar(expr : Expr) -> Scalar? {
  match expr {
    Literal(value~, ..) => Some(value)
    Unary(op=Negate, operand~) =>
      match signed_literal_scalar(operand) {
        Some(Int(value)) =>
          // Negating BIGINT's minimum would overflow; there is no literal whose negation is a
          // value this engine can represent, so it is left unfolded rather than wrapped.
          if value == -9223372036854775808L {
            None
          } else {
            Some(Int(-value))
          }
        Some(Float(value)) => Some(Float(-value))
        Some(Double(value)) => Some(Double(-value))
        Some(Decimal(unscaled, scale)) => Some(Decimal(unscaled.neg(), scale))
        // `-NULL` is NULL (its negation is unspecified but never a fraction), and the NULL rule
        // above reports it.
        Some(Null) => Some(Null)
        _ => None
      }
    Unary(op=Plus, operand~) => signed_literal_scalar(operand)
    _ => None
  }
}

///|
/// Parse `CASE [base] WHEN ... THEN ... [ELSE expr] END`.
///
/// Both forms produce one node, because the simple form is exactly the rewrite DuckDB's own
/// transformer performs: `CASE x WHEN v THEN r` becomes `CASE WHEN x = v THEN r`. The arm
/// comparison is therefore the ordinary `=` -- normal comparison coercion and three-valued
/// logic, so a NULL base matches no arm. The rewrite is the oracle's, not an approximation:
/// DuckDB 2.0.1's own logical plan prints `CASE WHEN ((2 = 1.5)) THEN ...` for `CASE 2 WHEN 1.5`.
fn parse_case(p : Parser) -> Expr {
  let base : Expr? = if p.at_keyword("when") {
    None
  } else {
    Some(parse_expr(p))
  }
  let conditions : Array[Expr] = []
  let results : Array[Expr] = []
  while p.eat_keyword("when") {
    let value = parse_expr(p)
    conditions.push(
      match base {
        Some(operand) => Binary(op=Eq, left=operand, right=value)
        None => value
      },
    )
    p.expect_keyword("then")
    results.push(parse_expr(p))
  }
  // `CASE 1 END` has no arm. DuckDB rejects it ("syntax error at or near END"); an empty
  // CASE node would instead answer NULL for every row.
  if conditions.length() == 0 {
    p.fail(
      EngineError::parse_at(
        "CASE requires at least one WHEN clause",
        p.peek().offset,
      ),
    )
  }
  let else_ : Expr? = if p.eat_keyword("else") {
    Some(parse_expr(p))
  } else {
    None
  }
  p.expect_keyword("end")
  Case(conditions~, results~, else_~)
}

///|
/// Parse struct_pack's argument list: `name := expr` pairs separated by commas.
///
/// Only the named form is accepted. DuckDB's positional form is a different constructor with
/// generated field names, and inventing those names here would be a plausible wrong type.
fn parse_struct_pack(p : Parser) -> Expr {
  p.expect_kind(LParen, "(")
  let fields : Array[(String, Expr)] = []
  while !p.failed() && !p.at_kind(RParen) {
    let name = match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        name
      }
      _ => {
        p.fail(
          EngineError::parse_at(
            "struct_pack requires named arguments (name := value)",
            p.peek().offset,
          ),
        )
        ""
      }
    }
    p.expect_kind(ColonEq, ":=")
    fields.push((name, parse_expr(p)))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  StructLiteral(fields~)
}

///|
/// Parse `STRUCT(name type, ...)`, the type spelling of a struct.
///
/// DuckDB's `ROW(a INTEGER, b INTEGER)` type is the same type: a column declared ROW(...) is
/// reported by DESCRIBE as STRUCT(a INTEGER, b INTEGER), so the two spellings share this parse
/// and produce one LogicalType.
fn parse_struct_type(p : Parser) -> LogicalType {
  p.expect_kind(LParen, "(")
  let fields : Array[StructField] = []
  // DuckDB rejects a repeated field name in the type constructor itself, before any value is
  // involved (Binder Error: Duplicate type parameter a for type "STRUCT"), and it compares the
  // names case-insensitively: STRUCT(a INT, A INT) reports the second spelling, A. Accepting the
  // duplicate left two same-named fields in one type, so a field access could only resolve to
  // the first -- a plausible wrong value instead of an error.
  let seen : Array[String] = []
  while !p.failed() && !p.at_kind(RParen) {
    let name = match p.peek().kind {
      Ident(name) => {
        ignore(p.bump())
        name
      }
      _ => {
        p.fail(
          EngineError::parse_at("expected a struct field name", p.peek().offset),
        )
        ""
      }
    }
    let type_ = parse_type(p)
    let folded = name.to_lower()
    if seen.contains(folded) {
      p.fail(
        EngineError::Binder(
          message="Duplicate type parameter " + name + " for type \"STRUCT\"",
        ),
      )
    } else {
      seen.push(folded)
    }
    fields.push({ name, type_, })
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  LogicalType::Struct(fields)
}

///|
/// `MAP(K, V)`: DuckDB's map type. Both type arguments are required, in that order.
fn parse_map_type(p : Parser) -> LogicalType {
  p.expect_kind(LParen, "(")
  let key = parse_type(p)
  p.expect_kind(Comma, ",")
  let value = parse_type(p)
  p.expect_kind(RParen, ")")
  LogicalType::Map(key, value)
}
