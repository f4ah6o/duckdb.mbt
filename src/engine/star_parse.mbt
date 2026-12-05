///|
/// Parser for star-expression modifiers: `* LIKE ...`, `* EXCLUDE (...)`, `* REPLACE (...)`,
/// `* RENAME (...)`, `COLUMNS(lambda x: ...)` and their aliases.
///
/// The grammar order is DuckDB's: EXCLUDE, then REPLACE, then RENAME, then the filtering
/// operation, then the alias. Writing the filter first is a syntax error there too, so parsing
/// in this order reproduces that rather than accepting a query DuckDB rejects. The conflicts
/// DuckDB reports as PARSER errors (REPLACE/RENAME combined with a filter, a name in both
/// EXCLUDE and REPLACE/RENAME, duplicate entries in one list) are raised here for the same
/// reason: they are syntax-level rules, not binder lookups.

///|
/// One star modifier's column name: an identifier or a quoted string.
fn parse_star_name(p : Parser) -> String {
  match p.peek().kind {
    Ident(name) => {
      ignore(p.bump())
      name
    }
    String(name) => {
      ignore(p.bump())
      name
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "expected a column name in a star modifier",
          p.peek().offset,
        ),
      )
      ""
    }
  }
}

///|
/// A qualified name (`q.name`) is implemented for EXCLUDE only. In REPLACE/RENAME DuckDB 2.0.1
/// accepts it, but the answer depends on the same USING-join duplication that EXCLUDE exposes:
/// `* REPLACE (i1.j + 1 AS i1.j)` over `integers i1 JOIN integers i2 USING (i)` reports the
/// replaced column AND drops the other copy of `j`, which this engine's merged-column model
/// cannot reproduce without also answering the one-sided EXCLUDE case it refuses. Both are
/// refused by NAME rather than approximated.
fn refuse_qualified_modifier_target(p : Parser, keyword : String) -> Unit {
  if p.at_kind(Dot) {
    p.fail(
      EngineError::NotSupported(
        feature="qualified column name in a star REPLACE/RENAME list",
        detail="a qualified " +
          keyword +
          " target is implemented for EXCLUDE only; resolve it against a single source column instead",
      ),
    )
  }
}

///|
/// One name in an EXCLUDE list: a column name with an optional FROM-item qualifier.
///
/// The qualifier is written as `qualifier.name` and is only meaningful in EXCLUDE. DuckDB also
/// accepts a qualified name in REPLACE/RENAME there, but those two are not implemented (see
/// `parse_star_replace_list` / `parse_star_rename_list`), so they refuse by name instead.
fn parse_star_exclude_name(p : Parser) -> (String, String?) {
  let name = parse_star_name(p)
  if p.at_kind(Dot) {
    // `q.name`: the dot must be followed by a plain column name.
    ignore(p.bump())
    let column = parse_star_name(p)
    return (column, Some(name))
  }
  (name, None)
}

///|
/// A RENAME's OUTPUT name is a plain name: DuckDB 2.0.1 rejects `RENAME (j AS i1.jj)` with a
/// PARSER error (`syntax error at or near "."`), so a qualified output stays a parser rejection
/// rather than the named refusal a qualified SOURCE gets.
fn refuse_qualified_rename_output(p : Parser) -> Unit {
  if p.at_kind(Dot) {
    p.fail(
      EngineError::parse_at("syntax error at or near \".\"", p.peek().offset),
    )
  }
}

///|
/// The spelling DuckDB uses for a name in an EXCLUDE list: `name`, or `"q"."name"` when the
/// entry is qualified. This is the NOT-FOUND binder error's spelling; the duplicate-entry parser
/// error quotes the written form instead (`star_exclude_written`).
fn star_exclude_spelling(entry : (String, String?)) -> String {
  let (name, qualifier) = entry
  match qualifier {
    Some(value) => "\"" + value + "\".\"" + name + "\""
    None => name
  }
}

///|
/// The spelling written in the query, which is what the duplicate-entry PARSER error quotes.
/// Measured on 2.0.1: `EXCLUDE (i1.j, i1.j)` reports `Duplicate entry \"i1.j\"` (a dot), while a
/// not-found BINDER error reports `Column \"i1\".\"j\"` (two quoted parts).
fn star_exclude_written(entry : (String, String?)) -> String {
  let (name, qualifier) = entry
  match qualifier {
    Some(value) => value + "." + name
    None => name
  }
}

///|
/// `EXCLUDE (name, ...)`, with DuckDB's duplicate check: one name may occur only once.
///
/// A duplicate is detected on the (qualifier, name) PAIR, so `EXCLUDE (i1.j, i2.j)` is legal
/// while `EXCLUDE (i1.j, i1.j)` is not; DuckDB reports the latter with the qualified spelling.
fn parse_star_name_list(
  p : Parser,
  keyword : String,
) -> Array[(String, String?)] {
  ignore(p.bump())
  p.expect_kind(LParen, "(")
  let names : Array[(String, String?)] = []
  while !p.failed() && !p.at_kind(RParen) {
    let entry = parse_star_exclude_name(p)
    let (name, qualifier) = entry
    let lower = name.to_lower()
    let qualifier_lower = match qualifier {
      Some(value) => Some(value.to_lower())
      None => None
    }
    if names
      .iter()
      .any(fn(existing) {
        let (existing_name, existing_qualifier) = existing
        let same_qualifier = match (qualifier_lower, existing_qualifier) {
          (None, None) => true
          (Some(left), Some(right)) => left == right.to_lower()
          _ => false
        }
        existing_name.to_lower() == lower && same_qualifier
      }) {
      p.fail(
        EngineError::parse_at(
          "Duplicate entry \"" +
          star_exclude_written(entry) +
          "\" in " +
          keyword +
          " list",
          p.peek().offset,
        ),
      )
    }
    names.push(entry)
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  names
}

///|
/// One EXCLUDE entry written WITHOUT parentheses: `EXCLUDE a` or `EXCLUDE t.a`.
///
/// DuckDB accepts either spelling, and the unparenthesised one takes exactly ONE entry: measured
/// on 2.0.1, `SELECT * EXCLUDE a, b FROM t(a, b, c)` is the star with `EXCLUDE a` followed by a
/// second select item `b`, which reports the three columns b, c, b.
fn parse_star_single_exclude(p : Parser) -> Array[(String, String?)] {
  ignore(p.bump())
  [parse_star_exclude_name(p)]
}

///|
/// The EXCLUDE modifier in either spelling.
fn parse_star_exclude_modifier(p : Parser) -> Array[(String, String?)] {
  if p.peek_at(1).kind == LParen {
    parse_star_name_list(p, "EXCLUDE")
  } else {
    parse_star_single_exclude(p)
  }
}

///|
/// Whether the parenthesised group `offset` tokens ahead holds a TOP-LEVEL `as`.
///
/// A star modifier's parenthesised form is a LIST whose entries each write `AS`, while an
/// unparenthesised entry may have a parenthesised EXPRESSION before its `AS`
/// (`REPLACE (a + 1) AS a`). Both are legal in DuckDB -- measured on 2.0.1, `* REPLACE (a + 1) AS
/// a` and `* REPLACE (a + 1 AS a)` both replace a -- and the two differ only by where the closing
/// parenthesis sits, so one token scan picks the grammar without speculating with the parser.
fn star_paren_list_form_at(p : Parser, offset : Int32) -> Bool {
  let mut depth = 0
  let mut index = offset
  while p.pos.val + index < p.tokens.length() {
    match p.peek_at(index).kind {
      LParen => depth = depth + 1
      RParen => {
        depth = depth - 1
        if depth == 0 {
          return false
        }
      }
      Ident(word) => if depth == 1 && word.to_lower() == "as" { return true }
      _ => ()
    }
    index = index + 1
  }
  false
}

///|
/// `REPLACE (expr AS name, ...)`. The name is the OUTPUT column name DuckDB reports.
fn parse_star_replace_list(p : Parser) -> Array[(String, Expr)] {
  ignore(p.bump())
  p.expect_kind(LParen, "(")
  let items : Array[(String, Expr)] = []
  while !p.failed() && !p.at_kind(RParen) {
    let replacement = parse_expr(p)
    p.expect_keyword("as")
    let name = parse_star_name(p)
    refuse_qualified_modifier_target(p, "REPLACE")
    let lower = name.to_lower()
    if items
      .iter()
      .any(fn(entry) {
        let (existing, _) = entry
        existing.to_lower() == lower
      }) {
      p.fail(
        EngineError::parse_at(
          "Duplicate entry \"" + name + "\" in REPLACE list",
          p.peek().offset,
        ),
      )
    }
    items.push((name, replacement))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  items
}

///|
/// The REPLACE modifier in either spelling: the parenthesised LIST, or one unparenthesised
/// `expr AS name` whose expression may itself be parenthesised (`REPLACE (a + 1) AS a`).
fn parse_star_replace_modifier(p : Parser) -> Array[(String, Expr)] {
  if p.peek_at(1).kind == LParen && star_paren_list_form_at(p, 1) {
    parse_star_replace_list(p)
  } else {
    ignore(p.bump())
    let replacement = parse_expr(p)
    p.expect_keyword("as")
    let name = parse_star_name(p)
    refuse_qualified_modifier_target(p, "REPLACE")
    [(name, replacement)]
  }
}

///|
/// `RENAME (name AS new_name, ...)`.
fn parse_star_rename_list(p : Parser) -> Array[(String, String)] {
  ignore(p.bump())
  p.expect_kind(LParen, "(")
  let items : Array[(String, String)] = []
  while !p.failed() && !p.at_kind(RParen) {
    let name = parse_star_name(p)
    refuse_qualified_modifier_target(p, "RENAME")
    p.expect_keyword("as")
    let renamed = parse_star_name(p)
    refuse_qualified_rename_output(p)
    let lower = name.to_lower()
    if items
      .iter()
      .any(fn(entry) {
        let (existing, _) = entry
        existing.to_lower() == lower
      }) {
      p.fail(
        EngineError::parse_at(
          "Duplicate entry \"" + name + "\" in RENAME list",
          p.peek().offset,
        ),
      )
    }
    items.push((name, renamed))
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  items
}

///|
/// The RENAME modifier in either spelling. Its entries are NAMES, never expressions, so a `(`
/// after the keyword always starts the parenthesised list.
fn parse_star_rename_modifier(p : Parser) -> Array[(String, String)] {
  if p.peek_at(1).kind == LParen {
    parse_star_rename_list(p)
  } else {
    ignore(p.bump())
    let name = parse_star_name(p)
    refuse_qualified_modifier_target(p, "RENAME")
    p.expect_keyword("as")
    let renamed = parse_star_name(p)
    refuse_qualified_rename_output(p)
    [(name, renamed)]
  }
}

///|
/// A star filter's pattern, which must be a constant string: DuckDB's binder refuses a column
/// there ("must be a constant"), and a star cannot be expanded from a per-row value.
fn parse_star_constant_string(p : Parser, what : String) -> String {
  let offset = p.peek().offset
  let value = parse_expr(p)
  match value {
    Literal(value=String(text), ..) => text
    _ => {
      p.fail(
        EngineError::parse_at(
          what + " pattern in a star expression must be a constant string",
          offset,
        ),
      )
      ""
    }
  }
}

///|
/// The optional filtering operation at the END of a star modifier list: `[NOT] LIKE|ILIKE` with
/// an optional `ESCAPE`, or `[NOT] SIMILAR TO`.
fn parse_star_filter(p : Parser) -> StarFilter? {
  let negated = if p.at_keyword("not") {
    match p.peek_at(1).kind {
      Ident(word) =>
        match word.to_lower() {
          "like" | "ilike" | "similar" => true
          _ => false
        }
      _ => false
    }
  } else {
    false
  }
  if negated {
    ignore(p.bump())
  }
  if p.at_keyword("like") || p.at_keyword("ilike") {
    let case_insensitive = p.at_keyword("ilike")
    ignore(p.bump())
    let pattern = parse_star_constant_string(p, "LIKE")
    let escape = if p.eat_keyword("escape") {
      Some(parse_star_constant_string(p, "LIKE ESCAPE"))
    } else {
      None
    }
    Some(StarLike(pattern~, escape~, case_insensitive~, negated~))
  } else if p.at_keyword("similar") {
    ignore(p.bump())
    p.expect_keyword("to")
    let pattern = parse_star_constant_string(p, "SIMILAR TO")
    Some(StarSimilarTo(pattern~, negated~))
  } else {
    None
  }
}

///|
/// The modifier lists written after a star: EXCLUDE, REPLACE, RENAME and the filtering operation.
///
/// Split from the alias because `COLUMNS(<star>)` closes its own parenthesis BEFORE the
/// select-item alias: `COLUMNS(*) AS z` aliases the expansion, it does not write an alias inside
/// the COLUMNS call.
fn parse_star_modifier_lists(
  p : Parser,
) -> (
  Array[(String, String?)],
  Array[(String, Expr)],
  Array[(String, String)],
  StarFilter?,
) {
  let exclude : Array[(String, String?)] = if p.at_keyword("exclude") {
    parse_star_exclude_modifier(p)
  } else {
    []
  }
  let replace : Array[(String, Expr)] = if p.at_keyword("replace") {
    parse_star_replace_modifier(p)
  } else {
    []
  }
  let rename : Array[(String, String)] = if p.at_keyword("rename") {
    parse_star_rename_modifier(p)
  } else {
    []
  }
  let mut filter = parse_star_filter(p)
  // `* ~ 'regex'`, `* ~*`, `* !~` and `* !~*` select columns by regular expression. The
  // partial-vs-full choice is the session setting, read here because the filter is data that
  // expansion later evaluates.
  if filter is None &&
    (
      p.at_kind(Tilde) ||
      p.at_kind(TildeStar) ||
      p.at_kind(NotTilde) ||
      p.at_kind(NotTildeStar)
    ) {
    let negated = p.at_kind(NotTilde) || p.at_kind(NotTildeStar)
    let case_insensitive = p.at_kind(TildeStar) || p.at_kind(NotTildeStar)
    ignore(p.bump())
    let pattern = parse_star_constant_string(p, "regex")
    filter = Some(
      StarRegex(pattern~, case_insensitive~, negated~, full=p.regex_full),
    )
  }
  if filter is Some(_) && replace.length() > 0 {
    p.fail(
      EngineError::parse_at(
        "Replace list cannot be combined with a filtering operation",
        p.peek().offset,
      ),
    )
  }
  if filter is Some(_) && rename.length() > 0 {
    p.fail(
      EngineError::parse_at(
        "Rename list cannot be combined with a filtering operation",
        p.peek().offset,
      ),
    )
  }
  for name_entry in exclude {
    let (name, _) = name_entry
    for entry in replace {
      let (target, _) = entry
      if target.to_lower() == name.to_lower() {
        p.fail(
          EngineError::parse_at(
            "Column \"" +
            name +
            "\" cannot occur in both EXCLUDE and REPLACE list",
            p.peek().offset,
          ),
        )
      }
    }
    for entry in rename {
      let (target, _) = entry
      if target.to_lower() == name.to_lower() {
        p.fail(
          EngineError::parse_at(
            "Column \"" +
            name +
            "\" cannot occur in both EXCLUDE and RENAME list",
            p.peek().offset,
          ),
        )
      }
    }
  }
  (exclude, replace, rename, filter)
}

///|
/// Everything after the `*` of a star expression. A bare `*` still returns the `Star` node, so
/// its existing rules -- including the GROUP BY refusal -- are untouched.
///
/// `qualifier` is the name written before the dot of `t.*`, or None for a bare star. A QUALIFIED
/// star never collapses to `Star`: `Star` means every source, while `t.*` means one source's
/// columns, so the qualifier has to survive even when no modifier is written.
fn parse_star_modifiers(p : Parser, qualifier : String?) -> SelectItem {
  let (exclude, replace, rename, filter) = parse_star_modifier_lists(p)
  let as_name = parse_star_alias(p)
  if exclude.length() == 0 &&
    replace.length() == 0 &&
    rename.length() == 0 &&
    filter is None &&
    as_name is None &&
    qualifier is None {
    return Star
  }
  let spec : StarSpec = {
    qualifier,
    filter,
    exclude,
    replace,
    rename,
    as_name,
  }
  StarExpr(spec~)
}

///|
/// `regexp_matches(*, 'pattern')` / `regexp_full_match(*, 'pattern')`: a star expression whose
/// FIRST ARGUMENT is the star.
///
/// DuckDB treats the star there as a column-NAME filter: the columns whose name the function
/// matches are selected, and the selected columns keep their values (they are not booleans).
/// Only these two functions accept a star argument -- every other `f(*)` is a binder error --
/// so the shape is recognised by name rather than expanded generically. `regexp_matches` is the
/// partial match and `regexp_full_match` the full match, which is exactly the `* ~` /
/// `* SIMILAR TO` pair, so the parsed filter reuses `StarRegex`.
///
/// Returns None when the tokens are not this shape, leaving them to the ordinary expression
/// parser (which reports the same rejection DuckDB's binder reports for other `f(*)` calls).
fn parse_regexp_star_item(p : Parser) -> SelectItem? {
  let (function_name, full) = match p.peek().kind {
    Ident(word) =>
      match word.to_lower() {
        "regexp_matches" => ("regexp_matches", false)
        "regexp_full_match" => ("regexp_full_match", true)
        _ => return None
      }
    _ => return None
  }
  if p.peek_at(1).kind != LParen ||
    p.peek_at(2).kind != Star ||
    p.peek_at(3).kind != Comma {
    return None
  }
  ignore(p.bump())
  ignore(p.bump())
  ignore(p.bump())
  ignore(p.bump())
  let pattern = parse_star_constant_string(p, function_name)
  let mut case_insensitive = false
  if p.eat_kind(Comma) {
    // The optional third argument is a regular-expression option string. This engine's star
    // filter carries only the case-insensitivity bit, so an option this engine cannot honour is
    // refused by name instead of being dropped.
    match p.peek().kind {
      String(flags) => {
        ignore(p.bump())
        for flag in flags {
          match flag {
            'i' => case_insensitive = true
            'c' => ()
            _ =>
              p.fail(
                EngineError::NotSupported(
                  feature="regular-expression option " +
                    flag.to_string() +
                    " in a star expression",
                  detail="a star filter selects columns by NAME and carries only case-insensitivity; the other regexp options are not implemented there",
                ),
              )
          }
        }
      }
      _ =>
        p.fail(
          EngineError::parse_at(
            "regexp option in a star expression must be a constant string",
            p.peek().offset,
          ),
        )
    }
  }
  p.expect_kind(RParen, ")")
  let as_name = parse_star_alias(p)
  Some(
    StarExpr(spec={
      qualifier: None,
      filter: Some(StarRegex(pattern~, case_insensitive~, negated=false, full~)),
      exclude: [],
      replace: [],
      rename: [],
      as_name,
    }),
  )
}

///|
/// The COLUMNS expression. Two spellings are implemented, both measured on DuckDB 2.0.1:
///
/// * `COLUMNS(<star expression>)` -- `COLUMNS(*)`, `COLUMNS(t.*)` and either with the same
///   modifiers a star accepts inside the parentheses (`COLUMNS(* EXCLUDE (b))`,
///   `COLUMNS(* REPLACE (a + 1 AS a))`). At the root of a select list this is exactly a star
///   expression: the modifiers are parsed here and expanded by the same `expand_star_spec`, so
///   the two spellings cannot disagree about which columns a table has or in what order.
/// * `COLUMNS(lambda x: predicate)` -- the lambda form, which selects by a predicate over the
///   column NAMES.
///
/// Every other COLUMNS form (`COLUMNS('regex')`, `COLUMNS(a, b)`) is refused by name rather than
/// parsed as a different query. The modifiers go INSIDE the parentheses: DuckDB makes
/// `COLUMNS(*) EXCLUDE (b)` and `COLUMNS(*) RENAME a AS z` parser errors, so the lists here are
/// read before the closing parenthesis and the alias only after it.
fn parse_columns_star(p : Parser) -> SelectItem {
  ignore(p.bump())
  p.expect_kind(LParen, "(")
  if !p.at_keyword("lambda") {
    // The inner `*`, with the optional `t.` qualifier written before it.
    let qualifier : String? = if p.at_kind(Star) {
      ignore(p.bump())
      None
    } else {
      match (p.peek().kind, p.peek_at(1).kind, p.peek_at(2).kind) {
        (Ident(name), Dot, Star) => {
          ignore(p.bump())
          ignore(p.bump())
          ignore(p.bump())
          Some(name)
        }
        _ => {
          p.fail(
            EngineError::NotSupported(
              feature="COLUMNS star expression",
              detail="only COLUMNS(<star expression>) and COLUMNS(lambda x: predicate) are implemented; COLUMNS('regex') and other COLUMNS forms are not",
            ),
          )
          None
        }
      }
    }
    let (exclude, replace, rename, filter) = parse_star_modifier_lists(p)
    p.expect_kind(RParen, ")")
    let as_name = parse_star_alias(p)
    let spec : StarSpec = {
      qualifier,
      filter,
      exclude,
      replace,
      rename,
      as_name,
    }
    return StarExpr(spec~)
  }
  ignore(p.eat_keyword("lambda"))
  let parameter = match p.peek().kind {
    Ident(name) => {
      ignore(p.bump())
      name
    }
    _ => {
      p.fail(
        EngineError::parse_at(
          "expected a lambda parameter name",
          p.peek().offset,
        ),
      )
      ""
    }
  }
  p.expect_kind(Colon, ":")
  let predicate = parse_expr(p)
  p.expect_kind(RParen, ")")
  let as_name = parse_star_alias(p)
  let spec : StarSpec = {
    qualifier: None,
    filter: Some(StarColumns(parameter~, predicate~)),
    exclude: [],
    replace: [],
    rename: [],
    as_name,
  }
  StarExpr(spec~)
}
