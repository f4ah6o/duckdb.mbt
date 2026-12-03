///|
/// Star-expression expansion: `* LIKE ...`, `* EXCLUDE (...)`, `* REPLACE (...)`, `* RENAME (...)`
/// and `COLUMNS(lambda x: ...)`.
///
/// The parser keeps these as DATA (`StarExpr(spec)`) because which columns a pattern selects
/// cannot be known until the FROM clause has been built. A qualified star (`t.*`) carries the
/// FROM item's name in the spec, so expansion reports that ONE item's columns and emits
/// references that name it; without the qualifier, `t1.col2` and `t2.col2` would both be
/// unqualified `col2` and neither could be resolved. Expansion happens once, right after the
/// source schema exists, in BOTH execution routes; every later stage sees ordinary `Item`s and
/// the bare `Star` rules stay untouched.

///|
/// The source columns a filter keeps, in source order.
///
/// LIKE/ILIKE reuse the engine's pattern matcher (the same `like_match` the infix operator
/// uses), so `%`/`_`/ESCAPE behave identically. SIMILAR TO is refused by name: it is a
/// regular-expression match and this engine has no regular-expression engine. COLUMNS binds the
/// lambda parameter to each column NAME as a VARCHAR, which is what DuckDB passes (oracle:
/// `COLUMNS(lambda x: x = 'col1')` selects the column named col1, not the column whose value is
/// 1).
///
/// `candidates` are the indices the star is allowed to report: every visible source column for a
/// bare star, or one FROM item's columns for `t.*`.
fn star_filter_indices(
  names : Array[String],
  candidates : Array[Int32],
  filter : StarFilter?,
) -> Array[Int32] raise EngineError {
  let selected : Array[Int32] = []
  match filter {
    None =>
      for index in candidates {
        selected.push(index)
      }
    Some(StarLike(pattern~, escape~, case_insensitive~, negated~)) => {
      let escape_char = match escape {
        Some(text) => like_escape_char(text)
        None => None
      }
      let pattern_chars = pattern.to_array()
      for index in candidates {
        let matched = like_match(
          names[index.to_int()].to_array(),
          pattern_chars,
          escape_char,
          case_insensitive,
        )
        if matched != negated {
          selected.push(index)
        }
      }
    }
    // `* SIMILAR TO` is DuckDB's full regex match over the column NAME. `* ~` is the partial
    // match by default and the full match under `regex_match_operator_semantics = 'full'`, with
    // the `~*` variants case-insensitive.
    Some(StarSimilarTo(pattern~, negated~)) =>
      for index in candidates {
        let matched = re_star_match(names[index.to_int()], pattern, false, true)
        if matched != negated {
          selected.push(index)
        }
      }
    Some(StarRegex(pattern~, case_insensitive~, negated~, full~)) =>
      for index in candidates {
        let matched = re_star_match(
          names[index.to_int()],
          pattern,
          case_insensitive,
          full,
        )
        if matched != negated {
          selected.push(index)
        }
      }
    Some(StarColumns(parameter~, predicate~)) =>
      for index in candidates {
        // A one-row relation whose only column is the lambda parameter: the predicate is bound
        // and evaluated against the column NAME, exactly as DuckDB's star lambda is.
        let probe : Relation = {
          names: [parameter],
          types: [Varchar],
          columns: [
            column_from_scalars(Varchar, [String(names[index.to_int()])]),
          ],
          row_count: 1,
        }
        let result = eval_expr(probe, predicate)
        match result.value_at(0) {
          Bool(true) => selected.push(index)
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
  types : Array[LogicalType],
  origins : Array[String]?,
  spec : StarSpec,
) -> Array[SelectItem] raise EngineError {
  // A qualified star names either a FROM item (`t.*`) or a STRUCT-typed column (`a.*`); DuckDB
  // expands the latter into the struct's fields (measured on 2.0.1: `SELECT a.* FROM (VALUES
  // ({'i': 1, 'j': 2})) t(a)` reports the columns i and j). A source wins when both exist, and a
  // qualifier that is neither is DuckDB's "Referenced table ... not found!".
  let candidate_result = match spec.qualifier {
    Some(_) =>
      Some(star_candidates(names, origins, spec.qualifier)) catch {
        _ => None
      }
    None => Some(star_candidates(names, origins, spec.qualifier))
  }
  let candidates = match candidate_result {
    Some(found) => found
    None =>
      match struct_star_fields(names, types, spec.qualifier) {
        Some(fields) => return expand_struct_star(spec, fields)
        None =>
          // Not a source and not a struct column: rebuild DuckDB's own rejection, naming the
          // qualifier, by asking the candidate rule once more for its error.
          star_candidates(names, origins, spec.qualifier)
      }
  }
  let mut selected = star_filter_indices(names, candidates, spec.filter)
  // A star whose FILTER selects nothing is its own binder error in DuckDB ("Star expression ...
  // resulted in an empty set of columns"), even when another select item follows. An EXCLUDE
  // that empties the list is a different error, the whole-list one in expand_star_items.
  if spec.filter is Some(_) && selected.length() == 0 {
    raise EngineError::Binder(
      message="Star expression resulted in an empty set of columns",
    )
  }
  for excluded in spec.exclude {
    // EXCLUDE removes EVERY column with that name, not the first one found. Measured on 2.0.1:
    // `SELECT * EXCLUDE (i, j) FROM a(i,j,k), b(i,j,k)` reports two columns, k from a and k from
    // b; dropping only the first source's `i` and `j` left four columns and four cells.
    if star_find_candidate(candidates, names, excluded) is None {
      raise EngineError::Binder(
        message="Column \"" +
          excluded +
          "\" in EXCLUDE list not found in " +
          star_scope_name(spec.qualifier),
      )
    }
    let lower = excluded.to_lower()
    let kept : Array[Int32] = []
    for candidate in selected {
      if names[candidate.to_int()].to_lower() != lower {
        kept.push(candidate)
      }
    }
    selected = kept
  }
  let items : Array[SelectItem] = []
  for index in selected {
    let source_name = names[index.to_int()]
    let mut out_name = source_name
    let mut expr : Expr = Column(
      name=source_name,
      qualifier=star_column_origin(origins, index),
    )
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
    if star_find_candidate(candidates, names, target) is None {
      raise EngineError::Binder(
        message="Column \"" +
          target +
          "\" in REPLACE list not found in " +
          star_scope_name(spec.qualifier),
      )
    }
  }
  items
}

///|
/// The qualifier a star expansion attaches to one column: the FROM item the column came from,
/// or None when the scope has no name for that source.
///
/// DuckDB binds an expanded `*` to the SOURCE column, not to its name, so a source list with two
/// columns of the same name expands to two DISTINCT references (`SELECT * LIKE 'col%' FROM t1, t2`
/// reports t1.col1, t1.col2 and t2.col2). Carrying each column's own origin is what keeps them
/// distinct instead of ambiguous; a source with no qualifier falls back to the plain name.
fn star_column_origin(origins : Array[String]?, index : Int32) -> String? {
  match origins {
    Some(qualifiers) =>
      if index.to_int() < qualifiers.length() &&
        qualifiers[index.to_int()] != "" {
        // A merged USING column records every qualifier it belongs to; the expansion attaches
        // the first one, which resolves back to this same column.
        origin_first_qualifier(qualifiers[index.to_int()])
      } else {
        None
      }
    None => None
  }
}

///|
/// The source columns a star expression can report.
///
/// A bare star reports every visible column. `t.*` reports only the columns whose FROM item
/// carries the name `t` (its table name, or its alias when it has one), which is what makes
/// `t1.* LIKE 'col%'` mean t1's columns rather than every source's. A qualifier that matches no
/// FROM item is DuckDB's binder error: 'Referenced table "t" not found!'.
fn star_candidates(
  names : Array[String],
  origins : Array[String]?,
  qualifier : String?,
) -> Array[Int32] raise EngineError {
  let indices : Array[Int32] = []
  match qualifier {
    None =>
      for i = 0; i < names.length(); i = i + 1 {
        // `*` reports the table's columns, never the hidden row identity the scan carries.
        if !is_hidden_column(names[i]) {
          indices.push(i)
        }
      }
    Some(wanted) => {
      let quals = match origins {
        Some(value) => value
        None =>
          raise EngineError::Internal(
            message="a qualified star reached expansion without source qualifiers",
          )
      }
      if quals.length() != names.length() {
        raise EngineError::Internal(
          message="a source schema carries " +
            quals.length().to_string() +
            " qualifiers for " +
            names.length().to_string() +
            " columns",
        )
      }
      let lower = wanted.to_lower()
      let mut found_source = false
      for i = 0; i < names.length(); i = i + 1 {
        // Membership, not equality: a USING / NATURAL merged column belongs to BOTH sources,
        // and DuckDB reports it from `t1.*` and from `t2.*` alike.
        if origin_names_qualifier(quals[i], lower) {
          found_source = true
          if !is_hidden_column(names[i]) {
            indices.push(i)
          }
        }
      }
      if !found_source {
        raise EngineError::Binder(
          message="Referenced table \"" + wanted + "\" not found!",
        )
      }
    }
  }
  indices
}

///|
/// The index of `target` among a star's candidate columns, matched case-insensitively.
fn star_find_candidate(
  candidates : Array[Int32],
  names : Array[String],
  target : String,
) -> Int32? {
  let lower = target.to_lower()
  for index in candidates {
    if names[index.to_int()].to_lower() == lower {
      return Some(index)
    }
  }
  None
}

///|
/// How DuckDB names the scope a star modifier searches: the qualifier for `t.*`, and
/// "FROM clause" for a bare star.
fn star_scope_name(qualifier : String?) -> String {
  match qualifier {
    Some(value) => value
    None => "FROM clause"
  }
}

///|
/// The STRUCT fields a qualified star expands when its qualifier names a COLUMN, or `None`.
///
/// DuckDB accepts `a.*` over a STRUCT-typed column and expands the struct's fields; over a
/// column of any other type it answers "Cannot extract field from expression \"a.*\" because it
/// is not a struct". Only a struct column resolves here, so that message is not invented.
fn struct_star_fields(
  names : Array[String],
  types : Array[LogicalType],
  qualifier : String?,
) -> Array[StructField]? {
  match qualifier {
    None => None
    Some(wanted) => {
      let lower = wanted.to_lower()
      let mut found : Array[StructField]? = None
      for i = 0; i < names.length(); i = i + 1 {
        if names[i].to_lower() == lower {
          match types[i] {
            Struct(fields) => found = Some(fields)
            _ => ()
          }
        }
      }
      found
    }
  }
}

///|
/// Expand `a.*` where `a` is a STRUCT column into one field read per field.
///
/// The modifiers see the FIELD names, which is what DuckDB does: over
/// `STRUCT(i INTEGER, j INTEGER)`, `a.* EXCLUDE (i)` reports one column, j, and
/// `a.* LIKE 'i'` reports i. The field reads are ordinary `a.field` expressions, so a field that
/// is itself a struct contributes its nested value.
fn expand_struct_star(
  spec : StarSpec,
  fields : Array[StructField],
) -> Array[SelectItem] raise EngineError {
  let names = fields.map(fn(field) { field.name })
  let candidates : Array[Int32] = Array::makei(fields.length(), fn(i) { i })
  let mut selected = star_filter_indices(names, candidates, spec.filter)
  if spec.filter is Some(_) && selected.length() == 0 {
    raise EngineError::Binder(
      message="Star expression resulted in an empty set of columns",
    )
  }
  for excluded in spec.exclude {
    if star_find_candidate(candidates, names, excluded) is None {
      raise EngineError::Binder(
        message="Column \"" +
          excluded +
          "\" in EXCLUDE list not found in " +
          star_scope_name(spec.qualifier),
      )
    }
    let lower = excluded.to_lower()
    let kept : Array[Int32] = []
    for candidate in selected {
      if names[candidate.to_int()].to_lower() != lower {
        kept.push(candidate)
      }
    }
    selected = kept
  }
  let source = match spec.qualifier {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="a struct star reached expansion without a qualifier",
      )
  }
  let items : Array[SelectItem] = []
  for index in selected {
    let field_name = names[index.to_int()]
    let mut out_name = field_name
    let mut expr : Expr = FieldAccess(
      expr=Column(name=source, qualifier=None),
      field=field_name,
    )
    for entry in spec.replace {
      let (target, replacement) = entry
      if target.to_lower() == field_name.to_lower() {
        out_name = target
        expr = replacement
      }
    }
    for entry in spec.rename {
      let (target, renamed) = entry
      if target.to_lower() == field_name.to_lower() {
        out_name = renamed
      }
    }
    let final_name = match spec.as_name {
      Some(template) => star_alias_name(template, spec.filter, field_name)
      None => out_name
    }
    items.push(Item(expr~, as_name=Some(final_name)))
  }
  for entry in spec.replace {
    let (target, _) = entry
    if star_find_candidate(candidates, names, target) is None {
      raise EngineError::Binder(
        message="Column \"" +
          target +
          "\" in REPLACE list not found in " +
          star_scope_name(spec.qualifier),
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
  types : Array[LogicalType],
  origins : Array[String]?,
  items : Array[SelectItem],
) -> Array[SelectItem] raise EngineError {
  // `*` reports the table's columns, never the hidden row identity the scan carries: expansion
  // starts from `names`, and every modifier (LIKE, EXCLUDE, REPLACE, RENAME, COLUMNS) sees the
  // same list the bare star reports, so the two spellings cannot disagree about what a table has.
  let expanded : Array[SelectItem] = []
  for item in items {
    match item {
      StarExpr(spec~) =>
        for produced in expand_star_spec(names, types, origins, spec) {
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
