///|
/// A logical plan: what to compute, with every expression already bound.
///
/// Why this exists: `execute_select` walked the AST directly, so the shape of the computation
/// and the act of computing it were the same code. There was nothing to inspect before running,
/// nothing to compare against an alternative, and nowhere to put an optimizer. P0 item 8 asks
/// for the separation; this is it.
///
/// The plan carries `BoundExpr`, not `Expr`: names are resolved and types are decided when the
/// plan is built, so execution cannot discover a binder error halfway through a scan.
pub(all) enum LogicalPlan {
  /// A materialised source relation (table scan or VALUES).
  PScan(Relation)
  /// Keep rows whose predicate is exactly TRUE.
  PFilter(LogicalPlan, BoundExpr)
  /// Evaluate the select list.
  PProject(LogicalPlan, Array[PlanItem])
  /// Aggregate. The group keys remain AST because the aggregate path still binds them itself;
  /// that is the next piece of binder work, not a hidden shortcut.
  PAggregate(LogicalPlan, Array[SelectItem], Array[Expr])
  /// Sort by bound keys.
  PSort(LogicalPlan, Array[PlanSortKey])
  /// OFFSET then LIMIT.
  PLimit(LogicalPlan, Int32, Int32)
}

///|
/// One projected column: the bound expression and its output name.
pub(all) struct PlanItem {
  bound : BoundExpr
  name : String
}

///|
/// One sort key, bound.
pub(all) struct PlanSortKey {
  bound : BoundExpr
  descending : Bool
  nulls_first : Bool
}

///|
/// A compact rendering of the plan, outermost first.
///
/// Exists so tests can assert the *shape* of a query rather than only its rows: a plan that
/// silently lost a filter would still return plausible rows for many inputs.
pub fn LogicalPlan::describe(self : LogicalPlan) -> String {
  match self {
    PScan(relation) =>
      "Scan(" +
      relation.row_count.to_string() +
      " rows, " +
      relation.names.length().to_string() +
      " cols)"
    PFilter(input, _) => "Filter(" + input.describe() + ")"
    PProject(input, items) =>
      "Project(" + items.length().to_string() + ", " + input.describe() + ")"
    PAggregate(input, items, groups) =>
      "Aggregate(" +
      items.length().to_string() +
      " items, " +
      groups.length().to_string() +
      " groups, " +
      input.describe() +
      ")"
    PSort(input, keys) =>
      "Sort(" + keys.length().to_string() + ", " + input.describe() + ")"
    PLimit(input, limit, offset) =>
      "Limit(" +
      limit.to_string() +
      ", " +
      offset.to_string() +
      ", " +
      input.describe() +
      ")"
  }
}

///|
/// Bind a SELECT into a logical plan. Nothing executes here.
pub fn plan_select(
  db : Database,
  stmt : SelectStmt,
) -> LogicalPlan raise EngineError {
  if stmt.distinct {
    raise EngineError::NotSupported(
      feature="SELECT DISTINCT",
      detail="set-semantics operators are scheduled for P2",
    )
  }
  let source = build_source(db, stmt.from)
  let source_schema : Schema = { names: source.names, types: source.types, }
  let filtered = match stmt.where_ {
    Some(predicate) => {
      let bound = bind_expr(source_schema, predicate)
      if bound.bound_type() != Boolean {
        raise EngineError::Binder(message="WHERE condition must be BOOLEAN")
      }
      PFilter(PScan(source), bound)
    }
    None => PScan(source)
  }
  let aggregated = stmt.group_by.length() > 0 ||
    items_have_aggregate(stmt.items)
  let shaped = if aggregated {
    // Bind the aggregate items and the group keys while planning, so an unknown column is
    // reported before the hash table is built rather than during it. The "column must appear
    // in GROUP BY" rule still belongs to the aggregate path, which knows the group list.
    for item in stmt.items {
      match item {
        Star =>
          raise EngineError::NotSupported(
            feature="SELECT * with GROUP BY",
            detail="list the grouped columns explicitly in P2",
          )
        Item(expr~, ..) => ignore(bind_expr(source_schema, expr))
      }
    }
    for group in stmt.group_by {
      ignore(bind_expr(source_schema, group))
    }
    PAggregate(filtered, stmt.items, stmt.group_by)
  } else {
    let items : Array[PlanItem] = []
    let mut position = 0
    for item in stmt.items {
      match item {
        Star =>
          for c = 0; c < source.names.length(); c = c + 1 {
            items.push({
              bound: BColumn(c, source.types[c]),
              name: source.names[c],
            })
          }
        Item(expr~, as_name~) => {
          let name = match as_name {
            Some(value) => value
            None => default_output_name(expr, position)
          }
          items.push({ bound: bind_expr(source_schema, expr), name, })
        }
      }
      position = position + 1
    }
    PProject(filtered, items)
  }
  // ORDER BY resolves against the projected scope so output aliases work, and falls back to the
  // input scope so `SELECT b FROM t ORDER BY a` works too -- DuckDB's own tests exercise both.
  // When a key needs the input scope the sort has to run *below* the projection, because the
  // column it orders by is not in the output.
  let projected_schema : Schema = {
    names: plan_output_names(shaped),
    types: plan_output_types(shaped),
  }
  let sorted = if stmt.order_by.length() == 0 {
    shaped
  } else {
    match bind_sort_keys(projected_schema, stmt.order_by) {
      Some(keys) => PSort(shaped, keys)
      None => {
        let input_keys = match bind_sort_keys(source_schema, stmt.order_by) {
          Some(keys) => keys
          None =>
            raise EngineError::Binder(
              message="ORDER BY references a column that is not in scope",
            )
        }
        // Reuse the projection that was already bound rather than binding it twice.
        match shaped {
          PProject(_, plan_items) =>
            PProject(PSort(filtered, input_keys), plan_items)
          _ =>
            raise EngineError::Binder(
              message="ORDER BY references a column that is not in scope",
            )
        }
      }
    }
  }
  let limit = match stmt.limit {
    Some(expr) => const_int(expr, "LIMIT")
    None => 2147483647
  }
  let offset = match stmt.offset {
    Some(expr) => const_int(expr, "OFFSET")
    None => 0
  }
  PLimit(sorted, limit, offset)
}

///|
/// The column names a plan node produces, known without executing it.
pub fn plan_output_names(plan : LogicalPlan) -> Array[String] raise EngineError {
  match plan {
    PScan(source) => source.names
    PFilter(input, _) => plan_output_names(input)
    PProject(_, items) => items.map(fn(item) { item.name })
    PAggregate(_, items, _) => {
      let names : Array[String] = []
      let mut position = 0
      for item in items {
        match item {
          Star =>
            raise EngineError::NotSupported(
              feature="SELECT * with GROUP BY",
              detail="list the grouped columns explicitly in P2",
            )
          Item(expr~, as_name~) =>
            names.push(
              match as_name {
                Some(value) => value
                None => default_output_name(expr, position)
              },
            )
        }
        position = position + 1
      }
      names
    }
    PSort(input, _) => plan_output_names(input)
    PLimit(input, _, _) => plan_output_names(input)
  }
}

///|
/// The column types a plan node produces, decided at planning time.
pub fn plan_output_types(
  plan : LogicalPlan,
) -> Array[LogicalType] raise EngineError {
  match plan {
    PScan(source) => source.types
    PFilter(input, _) => plan_output_types(input)
    PProject(_, items) => items.map(fn(item) { item.bound.bound_type() })
    PAggregate(input, items, _) => {
      let schema : Schema = {
        names: plan_output_names(input),
        types: plan_output_types(input),
      }
      let types : Array[LogicalType] = []
      for item in items {
        match item {
          Star =>
            raise EngineError::NotSupported(
              feature="SELECT * with GROUP BY",
              detail="list the grouped columns explicitly in P2",
            )
          Item(expr~, ..) => types.push(bind_expr(schema, expr).bound_type())
        }
      }
      types
    }
    PSort(input, _) => plan_output_types(input)
    PLimit(input, _, _) => plan_output_types(input)
  }
}

///|
/// Execute a logical plan.
///
/// The plan is the only thing this walks; it never touches the AST. Every expression arrives
/// already bound, so nothing here resolves a name or infers a type.
pub fn execute_plan(plan : LogicalPlan) -> Relation raise EngineError {
  match plan {
    PScan(source) => source
    PFilter(input, predicate) => {
      let rel = execute_plan(input)
      let mask = eval_bound(rel, predicate)
      let keep : Array[Int32] = []
      for i = 0; i < rel.row_count; i = i + 1 {
        match mask.value_at(i) {
          Bool(true) => keep.push(i)
          _ => ()
        }
      }
      {
        names: rel.names,
        types: rel.types,
        columns: rel.columns.map(fn(column) { column.gather(keep) }),
        row_count: keep.length(),
      }
    }
    PProject(input, items) => {
      let rel = execute_plan(input)
      let columns : Array[Column] = []
      let names : Array[String] = []
      let types : Array[LogicalType] = []
      for item in items {
        let column = eval_bound(rel, item.bound)
        names.push(item.name)
        types.push(column.logical_type)
        columns.push(column)
      }
      { names, types, columns, row_count: rel.row_count, }
    }
    PAggregate(input, items, groups) =>
      execute_aggregate(execute_plan(input), items, groups)
    PSort(input, keys) => {
      let rel = execute_plan(input)
      let key_columns : Array[Column] = []
      let descending : Array[Bool] = []
      let nulls_first : Array[Bool] = []
      for key in keys {
        key_columns.push(eval_bound(rel, key.bound))
        descending.push(key.descending)
        nulls_first.push(key.nulls_first)
      }
      let order = sort_row_indices(
        rel.row_count,
        key_columns,
        descending,
        nulls_first,
      )
      {
        names: rel.names,
        types: rel.types,
        columns: rel.columns.map(fn(column) { column.gather(order) }),
        row_count: rel.row_count,
      }
    }
    PLimit(input, limit, offset) => {
      let rel = execute_plan(input)
      let start = if offset > rel.row_count { rel.row_count } else { offset }
      let available = rel.row_count - start
      let count = if limit > available { available } else { limit }
      {
        names: rel.names,
        types: rel.types,
        columns: rel.columns.map(fn(column) { column.slice(start, count) }),
        row_count: count,
      }
    }
  }
}

///|
/// Bind ORDER BY keys against one scope, or report that they do not all belong to it.
///
/// Returns `None` rather than raising so the caller can try the other scope. A key that is a
/// bare integer is a *positional* reference (`ORDER BY 2`), which SQL defines as the second
/// output column -- not a constant, which is what treating it as a literal silently did.
fn bind_sort_keys(
  schema : Schema,
  order_by : Array[OrderKey],
) -> Array[PlanSortKey]? {
  let keys : Array[PlanSortKey] = []
  for key in order_by {
    let bound = match key.expr {
      Literal(value=Scalar::Int(position), ..) => {
        let index = position.to_int() - 1
        if index < 0 || index >= schema.types.length() {
          return None
        }
        BColumn(index, schema.types[index])
      }
      // Oracle-checked: DuckDB reads a bare string literal in ORDER BY as a *column name*, not
      // as a constant, so `ORDER BY 'x'` is an unknown-column error rather than a no-op sort.
      Literal(value=Scalar::String(name), ..) =>
        match
          (Some(bind_expr(schema, Column(name~, qualifier=None))) catch {
            _ => None
          }) {
          Some(value) => value
          None => return None
        }
      other =>
        match (Some(bind_expr(schema, other)) catch { _ => None }) {
          Some(value) => value
          None => return None
        }
    }
    keys.push({
      bound,
      descending: key.descending,
      nulls_first: match key.nulls_first {
        Some(value) => value
        // DuckDB's default is NULLS LAST in both directions (oracle-checked).
        None => false
      },
    })
  }
  Some(keys)
}
