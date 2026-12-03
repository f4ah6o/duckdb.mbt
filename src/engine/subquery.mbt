///|
/// Resolve every `(SELECT ...)` scalar subquery in a SELECT into the value it denotes.
///
/// Why a resolution pass rather than an evaluator case: the evaluator has no database handle
/// (that is what keeps a plan free of catalog state), and a scalar subquery's value is not a
/// per-row computation -- it is one inner query executed once. Resolving it before binding
/// therefore makes it a literal, which every downstream layer already handles: the LIMIT/OFFSET
/// rule, the projection, the comparison. DuckDB reaches the same shape for an uncorrelated
/// subquery (it evaluates it once and folds it into a constant).
///
/// Both execution routes call this with their OWN `run`, so the plan path executes the inner
/// query through the plan and the reference path through the AST walker. Neither route can
/// borrow the other's answer, which is what keeps the reference path a witness.
///
/// The inner query is NOT resolved here: `run` re-enters that route's SELECT entry point, which
/// resolves the inner query's own subqueries (and nested ones) the same way.
///
/// Refused by name rather than guessed: a subquery that references the outer query. DuckDB
/// evaluates such a subquery once per outer row; this engine resolves it once with no outer
/// scope, so it cannot produce that value, and the binder error an outer reference causes is
/// reported as a named refusal that carries the binder message instead of pretending the
/// column simply does not exist.
fn resolve_subqueries_in_select(
  db : Database,
  stmt : SelectStmt,
  run : (SelectStmt) -> Relation raise EngineError,
) -> SelectStmt raise EngineError {
  // An outer FROM is what makes an outer reference possible at all, so it is the condition
  // under which an unknown-column error inside the subquery is read as correlation.
  let outer_has_source = stmt.from is Some(_)
  let items : Array[SelectItem] = []
  for item in stmt.items {
    items.push(
      match item {
        Star => Star
        StarExpr(spec~) =>
          StarExpr(
            spec=resolve_subqueries_in_star_spec(
              db, spec, run, outer_has_source,
            ),
          )
        Item(expr~, as_name~) =>
          Item(
            expr=resolve_subquery_expr(db, expr, run, outer_has_source),
            as_name~,
          )
      },
    )
  }
  let from = match stmt.from {
    Some(source) =>
      Some(resolve_subqueries_in_source(db, source, run, outer_has_source))
    None => None
  }
  let where_ = match stmt.where_ {
    Some(predicate) =>
      Some(resolve_subquery_expr(db, predicate, run, outer_has_source))
    None => None
  }
  let having = match stmt.having {
    Some(predicate) =>
      Some(resolve_subquery_expr(db, predicate, run, outer_has_source))
    None => None
  }
  let group_by : Array[Expr] = []
  for group in stmt.group_by {
    group_by.push(resolve_subquery_expr(db, group, run, outer_has_source))
  }
  let order_by : Array[OrderKey] = []
  for key in stmt.order_by {
    order_by.push({
      expr: resolve_subquery_expr(db, key.expr, run, outer_has_source),
      descending: key.descending,
      nulls_first: key.nulls_first,
    })
  }
  let limit = match stmt.limit {
    Some(expr) => Some(resolve_subquery_expr(db, expr, run, outer_has_source))
    None => None
  }
  let offset = match stmt.offset {
    Some(expr) => Some(resolve_subquery_expr(db, expr, run, outer_has_source))
    None => None
  }
  // A set-operation operand is a separate body. The plan path plans it through the same
  // resolved entry point, so it resolves there; resolving it here as well would execute its
  // subqueries twice, which is harmless for a pure query but would run a `nextval` twice.
  {
    distinct: stmt.distinct,
    items,
    from,
    where_,
    having,
    order_by,
    order_by_all: stmt.order_by_all,
    group_by,
    group_by_all: stmt.group_by_all,
    limit,
    limit_percent: stmt.limit_percent,
    offset,
    set_ops: stmt.set_ops,
  }
}

///|
/// Resolve subqueries inside a FROM source's own expressions.
///
/// A derived table is left alone on purpose: whoever executes it re-enters that route's SELECT
/// entry point, which is where its own subqueries are resolved. Doing it here as well would make
/// the outer statement execute the inner query that the inner statement then executes again.
fn resolve_subqueries_in_source(
  db : Database,
  source : FromSource,
  run : (SelectStmt) -> Relation raise EngineError,
  outer_has_source : Bool,
) -> FromSource raise EngineError {
  match source {
    TableRef(..) => source
    ValuesRef(rows~, as_name~, column_names~) => {
      let resolved_rows : Array[Array[Expr]] = []
      for row in rows {
        let resolved_row : Array[Expr] = []
        for cell in row {
          resolved_row.push(
            resolve_subquery_expr(db, cell, run, outer_has_source),
          )
        }
        resolved_rows.push(resolved_row)
      }
      ValuesRef(rows=resolved_rows, as_name~, column_names~)
    }
    RangeRef(..) | GenerateSeriesRef(..) => source
    TableFnRef(name~, args~, named~, as_name~, column_names~) => {
      // `FROM UNNEST((SELECT ...))` is a table function whose argument is an expression, so the
      // subquery is resolved here and the function then receives an ordinary literal.
      let resolved_args : Array[Expr] = []
      for arg in args {
        resolved_args.push(
          resolve_subquery_expr(db, arg, run, outer_has_source),
        )
      }
      let resolved_named : Array[(String, Expr)] = []
      for entry in named {
        let (parameter, value) = entry
        resolved_named.push(
          (parameter, resolve_subquery_expr(db, value, run, outer_has_source)),
        )
      }
      TableFnRef(
        name~,
        args=resolved_args,
        named=resolved_named,
        as_name~,
        column_names~,
      )
    }
    SubqueryRef(..) => source
    // A DESCRIBE source's body is a SELECT that its schema computation plans itself, so nothing
    // here needs folding; the plan path resolves the body's own subqueries when it plans it.
    DescribeRef(..) => source
    // The two recursive terms are separate SELECT bodies, and whoever executes them re-enters
    // that route's SELECT entry point -- which is where their own subqueries are resolved.
    RecursiveCteRef(..) => source
    // A working-table reference carries no expressions.
    RecursiveStepRef(..) => source
    CrossRef(items~) => {
      let resolved_items : Array[FromSource] = []
      for item in items {
        resolved_items.push(
          resolve_subqueries_in_source(db, item, run, outer_has_source),
        )
      }
      CrossRef(items=resolved_items)
    }
    JoinRef(base~, clauses~) => {
      let resolved_clauses : Array[JoinClause] = []
      for clause in clauses {
        let condition = match clause.condition {
          Some(expr) =>
            Some(resolve_subquery_expr(db, expr, run, outer_has_source))
          None => None
        }
        resolved_clauses.push({
          kind: clause.kind,
          natural: clause.natural,
          using_columns: clause.using_columns,
          condition,
          right: resolve_subqueries_in_source(
            db,
            clause.right,
            run,
            outer_has_source,
          ),
        })
      }
      JoinRef(
        base=resolve_subqueries_in_source(db, base, run, outer_has_source),
        clauses=resolved_clauses,
      )
    }
  }
}

///|
/// Resolve subqueries in a star expression's REPLACE expressions and COLUMNS predicate.
fn resolve_subqueries_in_star_spec(
  db : Database,
  spec : StarSpec,
  run : (SelectStmt) -> Relation raise EngineError,
  outer_has_source : Bool,
) -> StarSpec raise EngineError {
  let filter = match spec.filter {
    Some(StarColumns(parameter~, predicate~)) =>
      Some(
        StarColumns(
          parameter~,
          predicate=resolve_subquery_expr(db, predicate, run, outer_has_source),
        ),
      )
    other => other
  }
  let replace : Array[(String, Expr)] = []
  for entry in spec.replace {
    let (name, expr) = entry
    replace.push((name, resolve_subquery_expr(db, expr, run, outer_has_source)))
  }
  {
    qualifier: spec.qualifier,
    filter,
    exclude: spec.exclude,
    replace,
    rename: spec.rename,
    as_name: spec.as_name,
  }
}

///|
/// Resolve every scalar subquery inside one expression, bottom up.
///
/// The match is exhaustive on purpose: a new `Expr` variant has to decide what it does with a
/// subquery instead of quietly inheriting a wildcard that drops it.
fn resolve_subquery_expr(
  db : Database,
  expr : Expr,
  run : (SelectStmt) -> Relation raise EngineError,
  outer_has_source : Bool,
) -> Expr raise EngineError {
  let resolve = fn(inner : Expr) raise EngineError {
    resolve_subquery_expr(db, inner, run, outer_has_source)
  }
  match expr {
    Literal(..) => expr
    Column(..) => expr
    ScalarSubquery(text~) => {
      let query = parse_subquery_body(db, text)
      scalar_subquery_literal(db, run_subquery(query, run, outer_has_source))
    }
    // `x IN (SELECT ...)`: run the inner query ONCE and fold the column it returned into
    // membership tests. A correlated body cannot be folded, and `run_subquery` is what names
    // that refusal, so the two subquery forms share one correlation rule.
    InSubquery(expr~, text~, negated~) => {
      let left = resolve(expr)
      let query = parse_subquery_body(db, text)
      let relation = run_subquery(
        query,
        run,
        outer_has_source,
        kind="IN (subquery)",
      )
      in_subquery_expr(left, relation, negated~)
    }
    ExportState(expr~) => ExportState(expr=resolve(expr))
    Unary(op~, operand~) => Unary(op~, operand=resolve(operand))
    Binary(op~, left~, right~) =>
      Binary(op~, left=resolve(left), right=resolve(right))
    Cast(expr~, target~) => Cast(expr=resolve(expr), target~)
    TryCast(expr~, target~) => TryCast(expr=resolve(expr), target~)
    IsNull(expr~, negated~) => IsNull(expr=resolve(expr), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(expr=resolve(expr), other=resolve(other), negated~)
    Call(name~, args~, named~) => {
      let resolved : Array[Expr] = []
      for arg in args {
        resolved.push(resolve(arg))
      }
      let resolved_named : Array[(String, Expr)] = []
      for entry in named {
        let (parameter, value) = entry
        resolved_named.push((parameter, resolve(value)))
      }
      Call(name~, args=resolved, named=resolved_named)
    }
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(operand=resolve(operand), recursive~, max_depth~)
    Case(conditions~, results~, else_~) => {
      let resolved_conditions : Array[Expr] = []
      for condition in conditions {
        resolved_conditions.push(resolve(condition))
      }
      let resolved_results : Array[Expr] = []
      for result in results {
        resolved_results.push(resolve(result))
      }
      let resolved_else = match else_ {
        Some(value) => Some(resolve(value))
        None => None
      }
      Case(
        conditions=resolved_conditions,
        results=resolved_results,
        else_=resolved_else,
      )
    }
    ListLiteral(elements~) => {
      let resolved : Array[Expr] = []
      for element in elements {
        resolved.push(resolve(element))
      }
      ListLiteral(elements=resolved)
    }
    StructLiteral(fields~) => {
      let resolved : Array[(String, Expr)] = []
      for field in fields {
        let (name, value) = field
        resolved.push((name, resolve(value)))
      }
      StructLiteral(fields=resolved)
    }
    FieldAccess(expr~, field~) => FieldAccess(expr=resolve(expr), field~)
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
      let resolved_arg = match arg {
        Some(inner) => Some(resolve(inner))
        None => None
      }
      let resolved_extra = match extra {
        Some(inner) => Some(resolve(inner))
        None => None
      }
      let resolved_filter = match filter {
        Some(inner) => Some(resolve(inner))
        None => None
      }
      let resolved_order : Array[OrderKey] = []
      for key in order_by {
        resolved_order.push({
          expr: resolve(key.expr),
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
    Window(
      func~,
      arg~,
      filter~,
      partition_by~,
      order_by~,
      frame~,
      offset~,
      default_value~,
      window_ref~,
    ) => {
      let resolved_arg = match arg {
        Some(inner) => Some(resolve(inner))
        None => None
      }
      let resolved_filter = match filter {
        Some(inner) => Some(resolve(inner))
        None => None
      }
      let resolved_partition : Array[Expr] = []
      for key in partition_by {
        resolved_partition.push(resolve(key))
      }
      let resolved_order : Array[OrderKey] = []
      for key in order_by {
        resolved_order.push({
          expr: resolve(key.expr),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      let resolved_offset = match offset {
        Some(inner) => Some(resolve(inner))
        None => None
      }
      let resolved_default = match default_value {
        Some(inner) => Some(resolve(inner))
        None => None
      }
      Window(
        func~,
        arg=resolved_arg,
        filter=resolved_filter,
        partition_by=resolved_partition,
        order_by=resolved_order,
        frame~,
        offset=resolved_offset,
        default_value=resolved_default,
        window_ref~,
      )
    }
    SequenceCall(..) => expr
    Lambda(params~, body~) => Lambda(params~, body=resolve(body))
    UnpackStar(spec~) =>
      UnpackStar(
        spec=resolve_subqueries_in_star_spec(db, spec, run, outer_has_source),
      )
  }
}

///|
/// Parse a scalar subquery's recorded body back into a SELECT.
///
/// The parser accepted this text once, so a failure here is an invariant violation rather than
/// a user error: it is reported as internal so it cannot be mistaken for a malformed statement.
/// The session's regex setting is applied again because the body may contain the regex operator,
/// whose meaning the setting decides at parse time.
fn parse_subquery_body(
  db : Database,
  text : String,
) -> SelectStmt raise EngineError {
  match
    parse_sql_with(
      text,
      db.regex_match_operator_full,
      default_order_descending=db.default_order_descending,
      max_expression_depth=db.max_expression_depth,
      enum_types=db.enums,
    ) {
    Ok(Select(query)) => query
    Ok(_) =>
      raise EngineError::Internal(
        message="a scalar subquery body parsed as something other than a SELECT",
      )
    Err(error) => raise error
  }
}

///|
/// Execute a scalar subquery's body on the calling route.
///
/// An inner query that cannot be bound on its own may be referencing the outer query. DuckDB
/// evaluates that form once per outer row; this engine resolves one value before binding, so it
/// refuses the form BY NAME and carries the inner binder message, rather than reporting an
/// unknown column for a name that does exist outside. The condition is narrow on purpose: the
/// outer statement must have a FROM source (there is nothing to correlate with otherwise) and
/// the inner binder must report exactly the unknown-column shape, so a genuine typo inside an
/// independent subquery keeps its own binder error.
fn run_subquery(
  query : SelectStmt,
  run : (SelectStmt) -> Relation raise EngineError,
  outer_has_source : Bool,
  kind~ : String = "scalar subquery",
) -> Relation raise EngineError {
  run(query) catch {
    EngineError::Binder(message~) =>
      if outer_has_source &&
        message.contains("does not exist in the current scope") {
        raise EngineError::NotSupported(
          feature="correlated " + kind,
          detail="DuckDB evaluates a subquery that reads the outer row once per row; " +
            "this engine resolves one " +
            kind +
            " result before the outer statement is bound, " +
            "so it cannot produce that value (the inner binder reported: " +
            message +
            ")",
        )
      } else {
        raise EngineError::Binder(message~)
      }
    error => raise error
  }
}

///|
/// Fold `x IN (SELECT ...)` into a membership test over the rows the inner query returned.
///
/// The subquery is executed ONCE here, before the outer statement is bound, so the fold is
/// exact only for a body that does not read the outer row; `run_subquery` has already refused
/// the correlated form by name before this runs.
///
/// The rules, all of them SQL's rather than this engine's inventions:
///
/// * the inner query must return exactly ONE column, which is DuckDB's "Subquery returns %d
///   columns - expected 1" binder error;
/// * zero rows make the test FALSE (`x IN (empty)`), and `NOT IN` of it TRUE -- note that this
///   is FALSE even when `x` is NULL, because an empty ANY is false;
/// * otherwise the test is `x = v1 OR x = v2 OR ...`, which reproduces NULL's three-valued
///   behaviour without a special case: a NULL right-hand side makes that comparison NULL, a
///   match makes the whole OR true, and no match with any NULL makes it NULL.
fn in_subquery_expr(
  left : Expr,
  relation : Relation,
  negated~ : Bool,
) -> Expr raise EngineError {
  if relation.types.length() != 1 {
    raise EngineError::Binder(
      message="Subquery returns " +
        relation.types.length().to_string() +
        " columns - expected 1",
    )
  }
  let value_type = relation.types[0]
  let mut combined : Expr? = None
  for row = 0; row < relation.row_count; row = row + 1 {
    let comparison = Binary(
      op=Eq,
      left~,
      right=Literal(
        value=relation.columns[0].value_at(row),
        logical_type=value_type,
      ),
    )
    combined = match combined {
      None => Some(comparison)
      Some(previous) => Some(Binary(op=Or, left=previous, right=comparison))
    }
  }
  let membership = match combined {
    Some(value) => value
    // An empty set: `x IN (SELECT ... WHERE false)` is FALSE, whatever x is.
    None =>
      Literal(value=Scalar::Bool(false), logical_type=LogicalType::Boolean)
  }
  if negated {
    Unary(op=Not, operand=membership)
  } else {
    membership
  }
}

///|
/// Turn the relation a scalar subquery produced into the literal it denotes.
///
/// The rules are DuckDB 2.0.1's, measured rather than assumed:
///
/// * more than one COLUMN is a binder error before any row is read ("Subquery returns 2
///   columns - expected 1"), which is why the width is checked first;
/// * zero rows answer NULL at the inner query's own type, so `typeof((SELECT 1 WHERE false))`
///   is INTEGER and not NULL;
/// * more than one row is an invalid-input error, unless
///   `scalar_subquery_error_on_multiple_rows` is off, in which case DuckDB returns one of the
///   rows and does not define which. This engine returns the FIRST, the row DuckDB's own corpus
///   records, and the setting is what tells the caller the value is not well defined -- it is
///   never silently picked when the setting still asks for an error.
fn scalar_subquery_literal(
  db : Database,
  relation : Relation,
) -> Expr raise EngineError {
  if relation.types.length() != 1 {
    raise EngineError::Binder(
      message="Subquery returns " +
        relation.types.length().to_string() +
        " columns - expected 1",
    )
  }
  let logical_type = relation.types[0]
  if relation.row_count == 0 {
    return Literal(value=Scalar::Null, logical_type~)
  }
  if relation.row_count > 1 && db.scalar_subquery_error_on_multiple_rows {
    raise EngineError::InvalidInput(
      message="More than one row returned by a subquery used as an expression - scalar " +
        "subqueries can only return a single row",
    )
  }
  Literal(value=relation.columns[0].value_at(0), logical_type~)
}
