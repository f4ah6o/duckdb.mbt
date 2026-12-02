///|
/// Star-expression expansion: `* LIKE ...`, `* EXCLUDE (...)`, `* REPLACE (...)`, `* RENAME (...)`
/// and `COLUMNS(lambda x: ...)`.
///
/// The parser keeps these as DATA (`StarExpr(spec)`) because which columns a pattern selects
/// cannot be known until the FROM clause has been built. Expansion happens once, right after the
/// source schema exists, in BOTH execution routes; every later stage sees ordinary `Item`s and
/// the bare `Star` rules stay untouched.

///|
/// The source column a star modifier names, case-insensitively (DuckDB's column names are
/// case-insensitive, and its EXCLUDE/REPLACE/RENAME lists match that way).
fn star_find_column(names : Array[String], target : String) -> Int32? {
  let lower = target.to_lower()
  let mut i = 0
  while i < names.length() {
    if names[i].to_lower() == lower {
      return Some(i)
    }
    i = i + 1
  }
  None
}

///|
/// The source columns a filter keeps, in source order.
///
/// LIKE/ILIKE reuse the engine's pattern matcher (the same `like_match` the infix operator
/// uses), so `%`/`_`/ESCAPE behave identically. SIMILAR TO is refused by name: it is a
/// regular-expression match and this engine has no regular-expression engine. COLUMNS binds the
/// lambda parameter to each column NAME as a VARCHAR, which is what DuckDB passes (oracle:
/// `COLUMNS(lambda x: x = 'col1')` selects the column named col1, not the column whose value is
/// 1).
fn star_filter_indices(
  names : Array[String],
  filter : StarFilter?,
) -> Array[Int32] raise EngineError {
  let selected : Array[Int32] = []
  match filter {
    None =>
      for i = 0; i < names.length(); i = i + 1 {
        selected.push(i)
      }
    Some(StarLike(pattern~, escape~, case_insensitive~, negated~)) => {
      let escape_char = match escape {
        Some(text) => like_escape_char(text)
        None => None
      }
      let pattern_chars = pattern.to_array()
      for i = 0; i < names.length(); i = i + 1 {
        let matched = like_match(
          names[i].to_array(),
          pattern_chars,
          escape_char,
          case_insensitive,
        )
        if matched != negated {
          selected.push(i)
        }
      }
    }
    // `* SIMILAR TO` is DuckDB's full regex match over the column NAME. `* ~` is the partial
    // match by default and the full match under `regex_match_operator_semantics = 'full'`, with
    // the `~*` variants case-insensitive.
    Some(StarSimilarTo(pattern~, negated~)) =>
      for i = 0; i < names.length(); i = i + 1 {
        let matched = re_star_match(names[i], pattern, false, true)
        if matched != negated {
          selected.push(i)
        }
      }
    Some(StarRegex(pattern~, case_insensitive~, negated~, full~)) =>
      for i = 0; i < names.length(); i = i + 1 {
        let matched = re_star_match(names[i], pattern, case_insensitive, full)
        if matched != negated {
          selected.push(i)
        }
      }
    Some(StarColumns(parameter~, predicate~)) =>
      for i = 0; i < names.length(); i = i + 1 {
        // A one-row relation whose only column is the lambda parameter: the predicate is bound
        // and evaluated against the column NAME, exactly as DuckDB's star lambda is.
        let probe : Relation = {
          names: [parameter],
          types: [Varchar],
          columns: [column_from_scalars(Varchar, [String(names[i])])],
          row_count: 1,
        }
        let result = eval_expr(probe, predicate)
        match result.value_at(0) {
          Bool(true) => selected.push(i)
          Bool(false) | Null => ()
          _ =>
            raise EngineError::Binder(
              message="COLUMNS predicate must be BOOLEAN",
            )
        }
      }
  }
  selected
}

///|
/// Expand one modified star into ordinary select items.
///
/// Order of application, oracle-checked against DuckDB 2.0.1: the filter selects, EXCLUDE
/// removes a source column, REPLACE changes a selected column's expression (and its output name
/// is the name written in the REPLACE list, e.g. `AS COL1` reports COL1), RENAME changes a
/// selected column's output name, and the star alias overrides every expanded name. A RENAME
/// target that does not exist is IGNORED by DuckDB; an EXCLUDE or REPLACE target that does not
/// exist is a binder error. EXCLUDE and REPLACE/RENAME naming the same column is a parse error,
/// caught by the parser before expansion.
fn expand_star_spec(
  names : Array[String],
  spec : StarSpec,
) -> Array[SelectItem] raise EngineError {
  let mut selected = star_filter_indices(names, spec.filter)
  for excluded in spec.exclude {
    match star_find_column(names, excluded) {
      None =>
        raise EngineError::Binder(
          message="Column \"" +
            excluded +
            "\" in EXCLUDE list not found in FROM clause",
        )
      Some(index) => {
        let kept : Array[Int32] = []
        for candidate in selected {
          if candidate != index {
            kept.push(candidate)
          }
        }
        selected = kept
      }
    }
  }
  let items : Array[SelectItem] = []
  for index in selected {
    let source_name = names[index.to_int()]
    let mut out_name = source_name
    let mut expr : Expr = Column(name=source_name, qualifier=None)
    for entry in spec.replace {
      let (target, replacement) = entry
      if target.to_lower() == source_name.to_lower() {
        out_name = target
        expr = replacement
      }
    }
    for entry in spec.rename {
      let (target, renamed) = entry
      if target.to_lower() == source_name.to_lower() {
        out_name = renamed
      }
    }
    // A star alias is a TEMPLATE when the filter is SIMILAR TO: `\N` is replaced by the N-th
    // capture group of matching this column's NAME, and 0 is the whole match. Every other
    // filter uses the alias literally.
    let final_name = match spec.as_name {
      Some(template) => star_alias_name(template, spec.filter, source_name)
      None => out_name
    }
    items.push(Item(expr~, as_name=Some(final_name)))
  }
  for entry in spec.replace {
    let (target, _) = entry
    if star_find_column(names, target) is None {
      raise EngineError::Binder(
        message="Column \"" +
          target +
          "\" in REPLACE list not found in FROM clause",
      )
    }
  }
  items
}

///|
/// Expand every modified star in a select list. A list that becomes empty is an error, as it is
/// in DuckDB ("SELECT list is empty after resolving * expressions!").
fn expand_star_items(
  names : Array[String],
  items : Array[SelectItem],
) -> Array[SelectItem] raise EngineError {
  // `*` reports the table's columns, never the hidden row identity the scan carries. Filtering
  // here means every modifier (LIKE, EXCLUDE, REPLACE, RENAME, COLUMNS) sees the same list the
  // bare star reports, so the two spellings cannot disagree about what a table has.
  let visible : Array[String] = []
  for name in names {
    if !is_hidden_column(name) {
      visible.push(name)
    }
  }
  let expanded : Array[SelectItem] = []
  for item in items {
    match item {
      StarExpr(spec~) =>
        for produced in expand_star_spec(visible, spec) {
          expanded.push(produced)
        }
      other => expanded.push(other)
    }
  }
  if expanded.length() == 0 {
    raise EngineError::Binder(
      message="SELECT list is empty after resolving * expressions!",
    )
  }
  expanded
}

///|
/// Whether a select list still contains a modified star. The pull-based stream uses this to
/// treat the query as blocking: expansion needs the source schema, and the stream's projection
/// runs over a scanned batch, so the plan path (which expands) is the honest route.
fn items_have_modified_star(items : Array[SelectItem]) -> Bool {
  items
  .iter()
  .any(fn(item) {
    match item {
      StarExpr(..) => true
      _ => false
    }
  })
}

///|
/// The output name a star alias gives ONE expanded column.
///
/// Measured on 2.0.1: `* SIMILAR TO 'number(\d+)' AS 'c\1'` names number1/number2 as c1/c2,
/// `* SIMILAR TO '(c)(ol\d)' AS '\1-\2'` names col1 as c-ol1, and `* SIMILAR TO 'col\d' AS
/// 'c\1'` names the column `c` because the pattern has no group 1 (an absent group renders
/// empty rather than failing). A plain alias (`* AS 'x'`) names every selected column x.
///
/// Only a POSITIVE SIMILAR TO supplies regex captures. Every other filter has no regex: `\0`
/// is the whole match, which is the column name itself, and `\N` for N >= 1 is the binder
/// error the oracle reports ("Only the backslash escape code \0 can be used when no regex is
/// supplied to COLUMNS(*)"). A NEGATED SIMILAR TO behaves that way too -- the selected columns
/// are the ones that did NOT match, so the oracle supplies no captures there either. A BARE
/// `*` alias is literal: `* AS 'c\0'` keeps the backslash, as measured.
fn star_alias_name(
  template : String,
  filter : StarFilter?,
  source_name : String,
) -> String raise EngineError {
  match filter {
    // A bare `*` alias is taken literally, even with a `\0` in it: measured on 2.0.1,
    // `SELECT * AS 'c\0'` names the column `c\0`.
    None => template
    // Only a POSITIVE SIMILAR TO supplies regex captures. Measured: `NOT SIMILAR TO ... AS
    // 'c\1'` is a binder error in the oracle, not a capture over the non-matching columns.
    Some(StarSimilarTo(pattern~, negated~)) =>
      if negated || !star_alias_has_escape(template) {
        star_alias_name_escapes(template, source_name)
      } else {
        match re_star_alias_captures(source_name, pattern) {
          Some(captures) => star_alias_substitute(template, captures)
          // The filter selected this column, so a full match exists; keeping the template
          // verbatim would answer a name the pattern never produced.
          None =>
            raise EngineError::Internal(
              message="a SIMILAR TO star alias column did not match its own pattern",
            )
        }
      }
    // Every other filter has no regex to capture from: `\0` is the whole match, which is the
    // column name itself, and a `\N` for N >= 1 is the binder error the oracle reports.
    Some(_) => star_alias_name_escapes(template, source_name)
  }
}

///|
/// Apply the escapes an alias may use when the filter supplies NO regex.
///
/// Measured on 2.0.1: `* LIKE 'number%' AS 'c\0'` names the selected column `cnumber1`
/// (group 0 is the whole match, i.e. the name), while `* LIKE 'number%' AS 'c\1'` is
/// "Binder Error: Only the backslash escape code \0 can be used when no regex is supplied to
/// COLUMNS(*)". A backslash that does not start a digit is left as written.
fn star_alias_name_escapes(
  template : String,
  source_name : String,
) -> String raise EngineError {
  let chars = template.to_array()
  let sb = StringBuilder()
  let mut i = 0
  while i < chars.length() {
    if chars[i] == '\\' &&
      i + 1 < chars.length() &&
      chars[i + 1] >= '0' &&
      chars[i + 1] <= '9' {
      if chars[i + 1] == '0' {
        sb.write_view(source_name)
      } else {
        raise EngineError::Binder(
          message="Only the backslash escape code \\0 can be used when no regex is supplied to COLUMNS(*)",
        )
      }
      i = i + 2
    } else {
      sb.write_char(chars[i])
      i = i + 1
    }
  }
  sb.to_string()
}

///|
/// Whether the alias template uses a `\N` capture escape.
fn star_alias_has_escape(template : String) -> Bool {
  let chars = template.to_array()
  let mut i = 0
  while i + 1 < chars.length() {
    if chars[i] == '\\' && chars[i + 1] >= '0' && chars[i + 1] <= '9' {
      return true
    }
    i = i + 1
  }
  false
}

///|
/// Replace every `\N` in the template with capture N. A group past the pattern's captures
/// becomes the empty string, which is what DuckDB names the column when the group is absent.
fn star_alias_substitute(template : String, captures : Array[String]) -> String {
  let chars = template.to_array()
  let sb = StringBuilder()
  let mut i = 0
  while i < chars.length() {
    let ch = chars[i]
    if ch == '\\' &&
      i + 1 < chars.length() &&
      chars[i + 1] >= '0' &&
      chars[i + 1] <= '9' {
      let group = chars[i + 1].to_int() - '0'.to_int()
      if group >= 0 && group < captures.length() {
        sb.write_view(captures[group])
      }
      i = i + 2
    } else {
      sb.write_char(ch)
      i = i + 1
    }
  }
  sb.to_string()
}
