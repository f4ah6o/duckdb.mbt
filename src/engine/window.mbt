///|
/// One window call lifted out of a select list, with its clauses still AST.
///
/// Why a separate type rather than the `Expr::Window` node: the node is the user's syntax, this
/// is what the planner carries to the operator once names are resolved. Lifting happens before
/// anything is bound, so the select list that remains refers to a placeholder column and binds
/// like any other projection.
pub(all) struct WindowCall {
  func : WindowFunc
  arg : Expr?
  filter : Expr?
  order_by : Array[OrderKey]
  frame : WindowFrame?
}

///|
/// One window call bound against its input schema.
///
/// The expressions are bound here, once, so execution never resolves a name or infers a type:
/// the window operator evaluates `arg`, `filter` and the ordering keys over the input relation
/// exactly as a projection would.
pub(all) struct WindowSpec {
  func : WindowFunc
  arg : BoundExpr?
  filter : BoundExpr?
  order_by : Array[PlanSortKey]
  frame : WindowFrame?
  out_type : LogicalType
}

///|
/// The placeholder column name the k-th window call is lifted into.
///
/// The leading underscores keep it out of reach of a user-written identifier, the same way
/// `aggregate_placeholder` does for a lifted aggregate.
fn window_placeholder(index : Int32) -> String {
  "__window_" + index.to_string()
}

///|
/// Whether an expression contains a window call.
pub fn contains_window(expr : Expr) -> Bool {
  match expr {
    Window(..) => true
    Unary(operand~, ..) => contains_window(operand)
    Binary(left~, right~, ..) => contains_window(left) || contains_window(right)
    Cast(expr~, ..) => contains_window(expr)
    IsNull(expr~, ..) => contains_window(expr)
    IsDistinct(expr~, other~, ..) =>
      contains_window(expr) || contains_window(other)
    Call(args~, ..) => args.iter().any(fn(a) { contains_window(a) })
    Case(conditions~, results~, else_~) => {
      let in_else = match else_ {
        Some(value) => contains_window(value)
        None => false
      }
      conditions.iter().any(fn(c) { contains_window(c) }) ||
      results.iter().any(fn(r) { contains_window(r) }) ||
      in_else
    }
    ListLiteral(elements~) => elements.iter().any(fn(e) { contains_window(e) })
    Unnest(operand~) => contains_window(operand)
    Aggregate(arg~, extra~, order_by~, ..) => {
      let in_arg = match arg {
        Some(inner) => contains_window(inner)
        None => false
      }
      let in_extra = match extra {
        Some(inner) => contains_window(inner)
        None => false
      }
      in_arg ||
      in_extra ||
      order_by.iter().any(fn(key) { contains_window(key.expr) })
    }
    Literal(..) | Column(..) | SequenceCall(..) => false
  }
}

///|
/// Whether any select-list item contains a window call.
pub fn items_have_window(items : Array[SelectItem]) -> Bool {
  for item in items {
    match item {
      Star => ()
      Item(expr~, ..) => if contains_window(expr) { return true }
    }
  }
  false
}

///|
/// Rewrite a select list so that every window call becomes a placeholder column reference.
///
/// `found` collects the calls in first-appearance order, which is also the order of the
/// columns the window operator appends. This is the same interface as `lift_aggregates`: the
/// operator computes the values, and the enclosing expression keeps running through the
/// ordinary evaluator over a relation that now has those columns.
fn lift_windows(
  items : Array[SelectItem],
  found : Array[WindowCall],
) -> Array[SelectItem] {
  items.map(fn(item) {
    match item {
      Star => Star
      Item(expr~, as_name~) =>
        Item(expr=lift_window_expr(expr, found), as_name~)
    }
  })
}

///|
/// Rewrite one expression: every window call in it becomes a placeholder column.
fn lift_window_expr(expr : Expr, found : Array[WindowCall]) -> Expr {
  match expr {
    Window(func~, arg~, filter~, order_by~, frame~) => {
      found.push({ func, arg, filter, order_by, frame, })
      Column(name=window_placeholder(found.length() - 1), qualifier=None)
    }
    Unary(op~, operand~) => Unary(op~, operand=lift_window_expr(operand, found))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=lift_window_expr(left, found),
        right=lift_window_expr(right, found),
      )
    Cast(expr~, target~) => Cast(expr=lift_window_expr(expr, found), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=lift_window_expr(expr, found), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=lift_window_expr(expr, found),
        other=lift_window_expr(other, found),
        negated~,
      )
    Call(name~, args~) =>
      Call(name~, args=args.map(fn(a) { lift_window_expr(a, found) }))
    Case(conditions~, results~, else_~) => {
      let lifted_else = match else_ {
        Some(value) => Some(lift_window_expr(value, found))
        None => None
      }
      Case(
        conditions=conditions.map(fn(c) { lift_window_expr(c, found) }),
        results=results.map(fn(r) { lift_window_expr(r, found) }),
        else_=lifted_else,
      )
    }
    ListLiteral(elements~) =>
      ListLiteral(elements=elements.map(fn(e) { lift_window_expr(e, found) }))
    Unnest(operand~) => Unnest(operand=lift_window_expr(operand, found))
    Aggregate(func~, arg~, extra~, distinct~, order_by~) => {
      let lifted_arg = match arg {
        Some(inner) => Some(lift_window_expr(inner, found))
        None => None
      }
      let lifted_extra = match extra {
        Some(inner) => Some(lift_window_expr(inner, found))
        None => None
      }
      let lifted_order : Array[OrderKey] = []
      for key in order_by {
        lifted_order.push({
          expr: lift_window_expr(key.expr, found),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      Aggregate(
        func~,
        arg=lifted_arg,
        extra=lifted_extra,
        distinct~,
        order_by=lifted_order,
      )
    }
    Literal(..) | Column(..) | SequenceCall(..) => expr
  }
}

///|
/// The column names the window operator appends.
fn window_names(specs : Array[WindowSpec]) -> Array[String] {
  Array::makei(specs.length(), fn(i) { window_placeholder(i) })
}

///|
/// The column types the window operator appends.
fn window_types(specs : Array[WindowSpec]) -> Array[LogicalType] {
  specs.map(fn(spec) { spec.out_type })
}

///|
/// Bind every lifted window call against the input schema.
///
/// Raises before execution, so an unknown column in a window's ORDER BY is reported with the
/// other binder errors rather than halfway through the operator.
fn bind_windows(
  schema : Schema,
  calls : Array[WindowCall],
) -> Array[WindowSpec] raise EngineError {
  let specs : Array[WindowSpec] = []
  for call in calls {
    specs.push(bind_window(schema, call))
  }
  specs
}

///|
/// Bind one window call.
fn bind_window(
  schema : Schema,
  call : WindowCall,
) -> WindowSpec raise EngineError {
  // The ordering keys bind against the INPUT schema: they order the rows a frame is taken
  // from, so they see the FROM clause's columns and never the select list's aliases. DuckDB
  // resolves them the same way (an alias is not visible inside OVER).
  let order_by : Array[PlanSortKey] = []
  for key in call.order_by {
    order_by.push({
      bound: bind_expr(schema, key.expr),
      descending: key.descending,
      // DuckDB's default, oracle-checked: NULLS LAST in both directions.
      nulls_first: match key.nulls_first {
        Some(value) => value
        None => false
      },
    })
  }
  // A window over unordered rows would define its frames by an arbitrary row order. DuckDB
  // accepts it and numbers in scan order; this engine refuses instead, because "arbitrary"
  // here means "whatever the storage happened to return", which is not a rule to answer with.
  if order_by.length() == 0 {
    raise EngineError::NotSupported(
      feature="a window function without ORDER BY",
      detail="every window function here needs an explicit ORDER BY: without one the frame, and row_number's numbering, would be defined by an arbitrary row order rather than by a rule",
    )
  }
  match call.func {
    WindowFunc::RowNumber => {
      if call.arg is Some(_) {
        raise EngineError::Binder(message="row_number() takes no arguments")
      }
      {
        func: WindowFunc::RowNumber,
        arg: None,
        filter: None,
        order_by,
        // DuckDB ignores the frame for row_number, and so does this: a rank cannot depend on
        // which neighbours a frame would have included. The clause is kept rather than
        // dropped so an EXPLAIN-style description can show what was written.
        frame: call.frame,
        // DuckDB's row_number is BIGINT, and the corpus compares it as one.
        out_type: BigInt,
      }
    }
    WindowFunc::FrameAggregate(func) => {
      ignore(func)
      raise EngineError::NotSupported(
        feature="window aggregate functions",
        detail="only row_number() is implemented over a window so far",
      )
    }
  }
}

///|
/// Compute one column per window call, in call order.
///
/// The input columns are not touched: the caller appends these, in order, under
/// `window_names`. Both execution routes call this one operator -- the plan path through
/// `PhysicalWindow`, the AST-walking reference path through `execute_reference_relation` -- so
/// the two cannot disagree about a frame.
fn compute_window_columns(
  rel : Relation,
  specs : Array[WindowSpec],
) -> Array[Column] raise EngineError {
  let columns : Array[Column] = []
  for spec in specs {
    columns.push(compute_window_column(rel, spec))
  }
  columns
}

///|
/// Compute one window column.
///
/// The window is the whole input, so its rows are ordered once by the call's ORDER BY and each
/// row then reads the frame around its POSITION in that order. Output is written back at the
/// row's own index: a window function adds a column, it does not reorder the relation.
fn compute_window_column(
  rel : Relation,
  spec : WindowSpec,
) -> Column raise EngineError {
  let n = rel.row_count
  let key_columns : Array[Column] = []
  let descending : Array[Bool] = []
  let nulls_first : Array[Bool] = []
  for key in spec.order_by {
    key_columns.push(eval_bound(rel, key.bound))
    descending.push(key.descending)
    nulls_first.push(key.nulls_first)
  }
  // Stable, so equal keys keep input order. SQL does not require that, but it makes the answer
  // a function of the rows rather than of the sort's internals.
  let order = sort_row_indices(n, key_columns, descending, nulls_first)
  let values : Array[Scalar] = Array::make(n, Scalar::Null)
  match spec.func {
    WindowFunc::RowNumber =>
      for pos = 0; pos < n; pos = pos + 1 {
        values[order[pos.to_int()].to_int()] = Scalar::Int(pos.to_int64() + 1L)
      }
    WindowFunc::FrameAggregate(func) => {
      ignore(func)
      raise EngineError::NotSupported(
        feature="window aggregate functions",
        detail="only row_number() is implemented over a window so far",
      )
    }
  }
  column_from_scalars(spec.out_type, values)
}

///|
/// Append one window column per call to a relation, named by their placeholders.
///
/// The input's columns keep their positions, which is what lets an ORDER BY key bound against
/// the input schema read the same column above this operator, and lets both execution routes
/// share the one implementation of the window rules.
fn with_window_columns(
  rel : Relation,
  specs : Array[WindowSpec],
) -> Relation raise EngineError {
  let computed = compute_window_columns(rel, specs)
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let columns : Array[Column] = []
  for c = 0; c < rel.names.length(); c = c + 1 {
    names.push(rel.names[c])
    types.push(rel.types[c])
    columns.push(rel.columns[c])
  }
  for i = 0; i < specs.length(); i = i + 1 {
    names.push(window_placeholder(i))
    types.push(specs[i].out_type)
    columns.push(computed[i])
  }
  { names, types, columns, row_count: rel.row_count, }
}
