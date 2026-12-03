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
    let matched = star_exclude_candidates(candidates, names, origins, excluded)
    if matched.length() == 0 {
      raise EngineError::Binder(
        message="Column " +
          star_exclude_spelling(excluded) +
          " in EXCLUDE list not found in " +
          star_scope_name(spec.qualifier),
      )
    }
    for index in matched {
      star_refuse_one_sided_using_exclude(names, origins, spec, index)
    }
    let (excluded_name, excluded_qualifier) = excluded
    let lower = excluded_name.to_lower()
    let kept : Array[Int32] = []
    for candidate in selected {
      let name_matches = names[candidate.to_int()].to_lower() == lower
      let qualifier_matches = match excluded_qualifier {
        None => true
        Some(wanted) => star_origin_names_qualifier(origins, candidate, wanted)
      }
      if !(name_matches && qualifier_matches) {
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
/// The FROM-item qualifiers one column's origin records, in written order. A source with no
/// name records nothing, which is why the list may be empty.
fn star_origin_qualifiers(
  origins : Array[String]?,
  index : Int32,
) -> Array[String] {
  match origins {
    Some(quals) =>
      if index.to_int() < quals.length() {
        origin_parts(quals[index.to_int()])
      } else {
        []
      }
    None => []
  }
}

///|
/// Whether the column at `index` belongs to the FROM item named `qualifier`.
fn star_origin_names_qualifier(
  origins : Array[String]?,
  index : Int32,
  qualifier : String,
) -> Bool {
  let target = qualifier.to_lower()
  for part in star_origin_qualifiers(origins, index) {
    if part.to_lower() == target {
      return true
    }
  }
  false
}

///|
/// The candidate columns one EXCLUDE entry names.
///
/// An unqualified entry names every column with that name (measured: `EXCLUDE (i, j)` over two
/// sources that both have `i` and `j` removes all four). A qualified entry names only the
/// columns with that name whose origin records that qualifier, which is how one side of a
/// USING-merged key is addressed.
fn star_exclude_candidates(
  candidates : Array[Int32],
  names : Array[String],
  origins : Array[String]?,
  entry : (String, String?),
) -> Array[Int32] {
  let (name, qualifier) = entry
  let lower = name.to_lower()
  let found : Array[Int32] = []
  for index in candidates {
    if names[index.to_int()].to_lower() == lower {
      let matches = match qualifier {
        None => true
        Some(wanted) => star_origin_names_qualifier(origins, index, wanted)
      }
      if matches {
        found.push(index)
      }
    }
  }
  found
}

///|
/// Refuse an EXCLUDE entry that removes only ONE side of a USING-merged column.
///
/// DuckDB's USING join carries its key column TWICE (one physical column per side) and `*`
/// reports it once. A qualified EXCLUDE removes a physical side, so on 2.0.1
/// `SELECT * EXCLUDE (i1.i) FROM integers i1 JOIN integers i2 USING (i)` reports
/// `j, k, i, j, k` -- five columns, with the surviving `i` sitting where i2's copy was. This
/// engine stores the key as ONE merged column carrying both qualifiers, so it cannot leave the
/// other side behind; naming only some of the qualifiers would answer four columns instead of
/// five. That is refused by name rather than answered wrong. Naming EVERY qualifier
/// (`EXCLUDE (i1.i, i2.i)`) or the bare column name removes the key in both engines and is
/// implemented.
fn star_refuse_one_sided_using_exclude(
  names : Array[String],
  origins : Array[String]?,
  spec : StarSpec,
  index : Int32,
) -> Unit raise EngineError {
  let parts = star_origin_qualifiers(origins, index)
  if parts.length() <= 1 {
    return
  }
  let lower = names[index.to_int()].to_lower()
  let mut unqualified = false
  let named : Array[String] = []
  for entry in spec.exclude {
    let (entry_name, entry_qualifier) = entry
    if entry_name.to_lower() == lower {
      match entry_qualifier {
        None => unqualified = true
        Some(qualifier) => named.push(qualifier.to_lower())
      }
    }
  }
  if unqualified {
    return
  }
  for part in parts {
    let target = part.to_lower()
    if !named.iter().any(fn(existing) { existing == target }) {
      raise EngineError::NotSupported(
        feature="EXCLUDE of one side of a USING column",
        detail="DuckDB keeps the other side of a USING key visible when only some of its qualifiers are excluded; this engine stores the key as one merged column, so name every qualifier or the bare column",
      )
    }
  }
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
    let (excluded_name, excluded_qualifier) = excluded
    // Over a STRUCT column, a qualified field name must name THIS column: measured on 2.0.1,
    // `a.* EXCLUDE (a.i)` removes the field `i`, exactly as `a.* EXCLUDE (i)` does.
    let qualifier_matches = match excluded_qualifier {
      None => true
      Some(wanted) =>
        match spec.qualifier {
          Some(source) => source.to_lower() == wanted.to_lower()
          None => false
        }
    }
    if !qualifier_matches ||
      star_find_candidate(candidates, names, excluded_name) is None {
      raise EngineError::Binder(
        message="Column " +
          star_exclude_spelling(excluded) +
          " in EXCLUDE list not found in " +
          star_scope_name(spec.qualifier),
      )
    }
    let lower = excluded_name.to_lower()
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
      Item(expr~, as_name~) =>
        expanded.push(
          Item(expr=expand_unpack_star(names, types, origins, expr), as_name~),
        )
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
/// The columns a `*COLUMNS(<star>)` marker expands into, as ordinary expressions.
///
/// It reuses `expand_star_spec`, so a marker and a select-list star expression cannot disagree
/// about which columns a pattern selects, in what order, or what REPLACE/EXCLUDE/RENAME do. Only
/// the expressions are kept: a marker fills a CALL's argument list, and the call's output name
/// comes from the call itself.
fn star_unpack_columns(
  names : Array[String],
  types : Array[LogicalType],
  origins : Array[String]?,
  spec : StarSpec,
) -> Array[Expr] raise EngineError {
  let columns : Array[Expr] = []
  for item in expand_star_spec(names, types, origins, spec) {
    match item {
      Item(expr~, ..) => columns.push(expr)
      _ => ()
    }
  }
  columns
}

///|
/// Expand every `*COLUMNS(<star>)` marker inside one select item's expression.
///
/// DuckDB expands the marker into the argument list of the CALL it is written in, wherever that
/// call sits: `abs(COALESCE(*COLUMNS(*)))` becomes `abs(COALESCE(a, b))`. The marker is only ever
/// produced as a whole function argument (the parser refuses `*COLUMNS(...) + 1`, which DuckDB
/// would desugar into an operator CALL), so the recursion only has to rebuild the tree and splice
/// markers where a call's positional arguments are.
fn expand_unpack_star(
  names : Array[String],
  types : Array[LogicalType],
  origins : Array[String]?,
  expr : Expr,
) -> Expr raise EngineError {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    UnpackStar(..) =>
      raise EngineError::Binder(
        message="*COLUMNS not allowed at the root level, use COLUMNS instead",
      )
    ExportState(expr~) =>
      ExportState(expr=expand_unpack_star(names, types, origins, expr))
    Call(name~, args~, named~) => {
      let expanded : Array[Expr] = []
      for arg in args {
        match arg {
          UnpackStar(spec~) =>
            for column in star_unpack_columns(names, types, origins, spec) {
              expanded.push(column)
            }
          other =>
            expanded.push(expand_unpack_star(names, types, origins, other))
        }
      }
      let expanded_named : Array[(String, Expr)] = []
      for entry in named {
        let (field_name, value) = entry
        match value {
          UnpackStar(..) =>
            raise EngineError::NotSupported(
              feature="star expression as a function argument",
              detail="a COLUMNS expansion written as a NAMED argument is not implemented",
            )
          other =>
            expanded_named.push(
              (field_name, expand_unpack_star(names, types, origins, other)),
            )
        }
      }
      Call(name~, args=expanded, named=expanded_named)
    }
    Unary(op~, operand~) =>
      Unary(op~, operand=expand_unpack_star(names, types, origins, operand))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=expand_unpack_star(names, types, origins, left),
        right=expand_unpack_star(names, types, origins, right),
      )
    Cast(expr~, target~) =>
      Cast(expr=expand_unpack_star(names, types, origins, expr), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=expand_unpack_star(names, types, origins, expr), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=expand_unpack_star(names, types, origins, expr), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=expand_unpack_star(names, types, origins, expr),
        other=expand_unpack_star(names, types, origins, other),
        negated~,
      )
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(
        operand=expand_unpack_star(names, types, origins, operand),
        recursive~,
        max_depth~,
      )
    Case(conditions~, results~, else_~) =>
      Case(
        conditions=conditions.map(value => {
          expand_unpack_star(names, types, origins, value)
        }),
        results=results.map(value => {
          expand_unpack_star(names, types, origins, value)
        }),
        else_=match else_ {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
      )
    ListLiteral(elements~) =>
      ListLiteral(
        elements=elements.map(value => {
          expand_unpack_star(names, types, origins, value)
        }),
      )
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(field => {
          let (field_name, value) = field
          (field_name, expand_unpack_star(names, types, origins, value))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=expand_unpack_star(names, types, origins, expr), field~)
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) =>
      Aggregate(
        func~,
        arg=match arg {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        extra=match extra {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        distinct~,
        filter=match filter {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        order_by=order_by.map(key => {
          expr: expand_unpack_star(names, types, origins, key.expr),
          descending: key.descending,
          nulls_first: key.nulls_first,
        }),
      )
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
    ) =>
      Window(
        func~,
        arg=match arg {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        extra=match extra {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        filter=match filter {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        partition_by=partition_by.map(value => {
          expand_unpack_star(names, types, origins, value)
        }),
        order_by=order_by.map(key => {
          expr: expand_unpack_star(names, types, origins, key.expr),
          descending: key.descending,
          nulls_first: key.nulls_first,
        }),
        aggregate_order_by=aggregate_order_by.map(key => {
          expr: expand_unpack_star(names, types, origins, key.expr),
          descending: key.descending,
          nulls_first: key.nulls_first,
        }),
        distinct~,
        frame~,
        offset=match offset {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        default_value=match default_value {
          Some(value) => Some(expand_unpack_star(names, types, origins, value))
          None => None
        },
        window_ref~,
      )
    Lambda(params~, body~) =>
      Lambda(params~, body=expand_unpack_star(names, types, origins, body))
    Literal(..) | Column(..) | SequenceCall(..) => expr
  }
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
      // A `*COLUMNS(...)` marker inside the expression is expanded against the source schema
      // too, so the pull-based stream must take the plan route for it as well -- otherwise the
      // same query would answer on the plan path and be refused on the stream path.
      Item(expr~, ..) => expr_has_unpack_star(expr)
      _ => false
    }
  })
}

///|
/// The optional-expression form of `expr_has_unpack_star`.
fn option_has_unpack_star(value : Expr?) -> Bool {
  match value {
    Some(inner) => expr_has_unpack_star(inner)
    None => false
  }
}

///|
/// Whether an expression still contains a `*COLUMNS(<star>)` marker that expansion must splice
/// into a call's argument list.
fn expr_has_unpack_star(expr : Expr) -> Bool {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => false
    InSubquery(..) => false
    ArraySubquery(..) => false
    UnpackStar(..) => true
    Call(args~, named~, ..) =>
      args.iter().any(fn(arg) { expr_has_unpack_star(arg) }) ||
      named
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        expr_has_unpack_star(value)
      })
    ExportState(expr~) => expr_has_unpack_star(expr)
    Unary(operand~, ..) => expr_has_unpack_star(operand)
    Binary(left~, right~, ..) =>
      expr_has_unpack_star(left) || expr_has_unpack_star(right)
    Cast(expr~, ..) | TryCast(expr~, ..) => expr_has_unpack_star(expr)
    IsNull(expr~, ..) => expr_has_unpack_star(expr)
    IsDistinct(expr~, other~, ..) =>
      expr_has_unpack_star(expr) || expr_has_unpack_star(other)
    Unnest(operand~, ..) => expr_has_unpack_star(operand)
    Case(conditions~, results~, else_~) =>
      conditions.iter().any(fn(value) { expr_has_unpack_star(value) }) ||
      results.iter().any(fn(value) { expr_has_unpack_star(value) }) ||
      option_has_unpack_star(else_)
    ListLiteral(elements~) =>
      elements.iter().any(fn(value) { expr_has_unpack_star(value) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        expr_has_unpack_star(value)
      })
    FieldAccess(expr~, ..) => expr_has_unpack_star(expr)
    Aggregate(arg~, extra~, order_by~, filter~, ..) =>
      option_has_unpack_star(arg) ||
      option_has_unpack_star(extra) ||
      option_has_unpack_star(filter) ||
      order_by.iter().any(fn(key) { expr_has_unpack_star(key.expr) })
    Window(arg~, filter~, partition_by~, order_by~, offset~, default_value~, ..) =>
      option_has_unpack_star(arg) ||
      option_has_unpack_star(filter) ||
      partition_by.iter().any(fn(value) { expr_has_unpack_star(value) }) ||
      order_by.iter().any(fn(key) { expr_has_unpack_star(key.expr) }) ||
      option_has_unpack_star(offset) ||
      option_has_unpack_star(default_value)
    Lambda(body~, ..) => expr_has_unpack_star(body)
    Literal(..) | Column(..) | SequenceCall(..) => false
  }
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

///|
/// Expand a BARE `*` into one column item per source column when the query is grouped.
///
/// A plain projection keeps `*` as a star so the planner can share the source columns; a
/// grouped query cannot, because the aggregate stage needs one expression per output column to
/// match against the GROUP BY keys (and to reject an ungrouped column the way DuckDB does).
/// Measured on 2.0.1: `SELECT * FROM (SELECT 1) t(c0) GROUP BY c0` answers 1, while
/// `SELECT * FROM t(a, b) GROUP BY a` is the ordinary "must appear in the GROUP BY" binder
/// error -- which is exactly what the expanded items produce here.
fn expand_grouped_star(
  names : Array[String],
  types : Array[LogicalType],
  origins : Array[String]?,
  items : Array[SelectItem],
) -> Array[SelectItem] raise EngineError {
  let expanded = expand_star_items(names, types, origins, items)
  let out : Array[SelectItem] = []
  for item in expanded {
    match item {
      Star =>
        for c = 0; c < names.length(); c = c + 1 {
          if !is_hidden_column(names[c]) {
            out.push(
              Item(expr=Column(name=names[c], qualifier=None), as_name=None),
            )
          }
        }
      other => out.push(other)
    }
  }
  out
}
