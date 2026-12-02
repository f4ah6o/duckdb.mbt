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
/// `EXCLUDE (name, ...)`, with DuckDB's duplicate check: one name may occur only once.
fn parse_star_name_list(p : Parser, keyword : String) -> Array[String] {
  ignore(p.bump())
  p.expect_kind(LParen, "(")
  let names : Array[String] = []
  while !p.failed() && !p.at_kind(RParen) {
    let name = parse_star_name(p)
    let lower = name.to_lower()
    if names.iter().any(fn(existing) { existing.to_lower() == lower }) {
      p.fail(
        EngineError::parse_at(
          "Duplicate entry \"" + name + "\" in " + keyword + " list",
          p.peek().offset,
        ),
      )
    }
    names.push(name)
    if !p.eat_kind(Comma) {
      break
    }
  }
  p.expect_kind(RParen, ")")
  names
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
/// `RENAME (name AS new_name, ...)`.
fn parse_star_rename_list(p : Parser) -> Array[(String, String)] {
  ignore(p.bump())
  p.expect_kind(LParen, "(")
  let items : Array[(String, String)] = []
  while !p.failed() && !p.at_kind(RParen) {
    let name = parse_star_name(p)
    p.expect_keyword("as")
    let renamed = parse_star_name(p)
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
/// Everything after the `*` of a star expression. A bare `*` still returns the `Star` node, so
/// its existing rules -- including the GROUP BY refusal -- are untouched.
///
/// `qualifier` is the name written before the dot of `t.*`, or None for a bare star. A QUALIFIED
/// star never collapses to `Star`: `Star` means every source, while `t.*` means one source's
/// columns, so the qualifier has to survive even when no modifier is written.
fn parse_star_modifiers(p : Parser, qualifier : String?) -> SelectItem {
  let exclude : Array[String] = if p.at_keyword("exclude") {
    parse_star_name_list(p, "EXCLUDE")
  } else {
    []
  }
  let replace : Array[(String, Expr)] = if p.at_keyword("replace") {
    parse_star_replace_list(p)
  } else {
    []
  }
  let rename : Array[(String, String)] = if p.at_keyword("rename") {
    parse_star_rename_list(p)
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
  for name in exclude {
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
  let as_name = parse_optional_alias(p)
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
/// `COLUMNS(lambda x: predicate)`. Only the lambda spelling is implemented; the other COLUMNS
/// forms are refused by name instead of being parsed as a different query.
fn parse_columns_star(p : Parser) -> SelectItem {
  ignore(p.bump())
  p.expect_kind(LParen, "(")
  if !p.at_keyword("lambda") {
    p.fail(
      EngineError::NotSupported(
        feature="COLUMNS star expression",
        detail="only COLUMNS(lambda x: predicate) is implemented; this engine has no other COLUMNS form",
      ),
    )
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
  let as_name = parse_optional_alias(p)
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
