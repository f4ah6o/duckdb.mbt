///|
/// Where a plan reads its rows from.
priv enum PlanSource {
  /// A table, read lazily in whatever quantity the plan needs.
  SourceTable(Table)
  /// An already-materialised relation: `VALUES`, or `SELECT` without `FROM`.
  SourceRelation(Relation)
  /// A generated `range()`: rows are created when the scan asks for them, up to the bound the
  /// consumer passes as a row limit. The parameters are carried, not their values.
  SourceRange(RangeSource)
  /// A table from an attached `ExternalCatalog`, carrying pushed-down projection/filters/limit.
  SourceExternal(ExternalTable, ScanPushdown)
}

///|
/// Column names of a source, without reading any rows.
///
/// A table scan also carries the hidden row identity column, at the END, because that is where
/// execution reads it from. It is not a column of the table and no star expansion reports it;
/// `is_hidden_column` is what every consumer uses to tell the difference.
fn PlanSource::names(self : PlanSource) -> Array[String] {
  match self {
    SourceTable(table) => table.columns + [hidden_rowid_column]
    SourceRelation(relation) => relation.names
    SourceRange(source) => [source.name]
    SourceExternal(ext, pushdown) => projected_external_names(ext, pushdown)
  }
}

///|
/// Column types of a source, without reading any rows.
fn PlanSource::types(self : PlanSource) -> Array[LogicalType] {
  match self {
    SourceTable(table) => table.types + [BigInt]
    SourceRelation(relation) => relation.types
    SourceRange(source) => [source.value_type]
    SourceExternal(ext, pushdown) => projected_external_types(ext, pushdown)
  }
}

///|
/// Row count of a source, without materialising it.
fn PlanSource::row_count(self : PlanSource) -> Int32 {
  match self {
    SourceTable(table) => table.row_count()
    SourceRelation(relation) => relation.row_count
    SourceRange(source) => source.count
    SourceExternal(_, _) => 0
  }
}

///|
/// A logical plan: what to compute, with every expression already bound.

///|
/// Why this exists: `execute_select` walked the AST directly, so the shape of the computation
/// and the act of computing it were the same code. There was nothing to inspect before running,
/// nothing to compare against an alternative, and nowhere to put an optimizer. P0 item 8 asks
/// for the separation; this is it.
///
/// The plan carries `BoundExpr`, not `Expr`: names are resolved and types are decided when the
/// plan is built, so execution cannot discover a binder error halfway through a scan.
priv enum LogicalPlan {
  /// The input: either a table to read or an already-materialised relation (`VALUES`).
  ///
  /// A table is carried, not materialised. Transposing every row into columns before the plan
  /// exists was the reason three separate LIMIT optimisations could not help: by the time the
  /// executor saw the scan, the work was already done.
  PScan(PlanSource)
  /// Keep rows whose predicate is exactly TRUE.
  PFilter(LogicalPlan, BoundExpr)
  /// Evaluate the select list.
  PProject(LogicalPlan, Array[PlanItem])
  /// Evaluate the select list and EXPAND every input row into as many output rows as its
  /// unnested lists have elements.
  ///
  /// Its own node rather than a flag on `PProject` because it changes the plan's cardinality:
  /// an operator above it must not assume one output row per input row, and the executor's
  /// unnest expansion is a different body of code from the projection's.
  PUnnest(LogicalPlan, Array[PlanItem])
  /// Remove duplicate output rows, keeping the first occurrence of each.
  ///
  /// `SELECT DISTINCT` semantics: two rows are duplicates when every output column is equal,
  /// and NULLs are equal to each other for this purpose (DuckDB groups them the same way). A
  /// separate node rather than a flag on `PProject` because it changes the cardinality and
  /// because a blocking operator above it (ORDER BY, LIMIT) must see the deduplicated rows.
  PDistinct(LogicalPlan)
  /// Aggregate. The group keys remain AST because the aggregate path still binds them itself;
  /// that is the next piece of binder work, not a hidden shortcut.
  PAggregate(LogicalPlan, Array[SelectItem], Array[Expr])
  /// Compute one window column per call, appending them to the input's columns.
  ///
  /// Its own node because a window function is not a per-row projection: it reads the whole
  /// relation (the ordering, the frames) before it can answer any single row. The select list
  /// that follows refers to the appended columns by placeholder name.
  PWindow(LogicalPlan, Array[WindowSpec])
  /// Sort by bound keys.
  PSort(LogicalPlan, Array[PlanSortKey])
  /// OFFSET then LIMIT.
  PLimit(LogicalPlan, Int32, Int32)
  /// OFFSET then a PERCENTAGE limit: keep `min(floor(input rows * percent / 100), rows - offset)`
  /// rows starting at `offset`.
  ///
  /// Its own node because the count is a function of the INPUT's row count, which no plan-time
  /// integer can name: `LIMIT 20 %` is one row over five and two thousand over ten thousand.
  /// The percentage itself IS fixed at plan time (it must be a constant expression, which is
  /// what the oracle requires too), so only the multiplication waits for execution.
  PLimitPercent(LogicalPlan, Double, Int32)
  /// `UNION` / `UNION ALL`: concatenate the two inputs, removing duplicate rows for UNION.
  ///
  /// The node is a set operation, not a join: it has no ON clause and both sides must have the
  /// same width. Types are unified by `unify_setop_type`, which refuses a pair it cannot bring
  /// to one type instead of inventing a coercion.
  PSetOp(LogicalPlan, LogicalPlan, SetOpKind)
  /// Join two input plans (`ON`, `USING`, `NATURAL`, `CROSS`, or `POSITIONAL`).
  PJoin(LogicalPlan, LogicalPlan, PlanJoinSpec)
}

///|
/// One projected column: the bound expression and its output name.
priv struct PlanItem {
  bound : BoundExpr
  name : String
}

///|
/// One sort key, bound.
priv struct PlanSortKey {
  bound : BoundExpr
  descending : Bool
  nulls_first : Bool
}

///|
/// Whether an expression contains an `unnest` call.
///
/// The planner needs this before it binds: whether a projection expands rows is a property of
/// its SHAPE, and deciding it after binding would mean choosing between two plan nodes whose
/// items are already built.
fn contains_unnest(expr : Expr) -> Bool {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => false
    InSubquery(..) => false
    ArraySubquery(..) => false
    UnpackStar(..) => false
    Lambda(body~, ..) => contains_unnest(body)
    Unnest(_) => true
    ExportState(expr~) => contains_unnest(expr)
    Call(args~, named~, ..) =>
      args.iter().any(fn(a) { contains_unnest(a) }) ||
      named
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        contains_unnest(value)
      })
    Case(conditions~, results~, else_~) => {
      let in_else = match else_ {
        Some(value) => contains_unnest(value)
        None => false
      }
      conditions.iter().any(fn(c) { contains_unnest(c) }) ||
      results.iter().any(fn(r) { contains_unnest(r) }) ||
      in_else
    }
    Unary(operand~, ..) => contains_unnest(operand)
    Binary(left~, right~, ..) => contains_unnest(left) || contains_unnest(right)
    Cast(expr~, ..) | TryCast(expr~, ..) => contains_unnest(expr)
    IsNull(expr~, ..) => contains_unnest(expr)
    IsDistinct(expr~, other~, ..) =>
      contains_unnest(expr) || contains_unnest(other)
    ListLiteral(elements~) => elements.iter().any(fn(e) { contains_unnest(e) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        contains_unnest(value)
      })
    FieldAccess(expr~, ..) => contains_unnest(expr)
    Aggregate(arg~, extra~, order_by~, filter~, ..) => {
      let in_arg = match arg {
        Some(inner) => contains_unnest(inner)
        None => false
      }
      let in_extra = match extra {
        Some(inner) => contains_unnest(inner)
        None => false
      }
      let in_filter = match filter {
        Some(inner) => contains_unnest(inner)
        None => false
      }
      in_arg ||
      in_extra ||
      in_filter ||
      order_by.iter().any(fn(k) { contains_unnest(k.expr) })
    }
    // A window call is lifted out of the select list before the plan is built, so an `unnest`
    // inside one is not an expanding projection here: it binds to `BUnnest`, whose evaluation
    // refuses it by name rather than expanding rows inside a window argument.
    Window(..) => false
    Literal(..) | Column(..) | SequenceCall(..) => false
  }
}

///|
/// Whether any select-list item contains an `unnest` call.
fn items_have_unnest(items : Array[SelectItem]) -> Bool {
  for item in items {
    match item {
      Star | StarExpr(..) => ()
      Item(expr~, ..) => if contains_unnest(expr) { return true }
    }
  }
  false
}

///|
/// Collect every `unnest` call in an expression, in first-appearance order and without
/// duplicates.
///
/// Deduplication is what makes `SELECT unnest(l) ... GROUP BY unnest(l)` expand ONCE. Two
/// separately named columns for the same call would zip against each other, which is a
/// different (and wrong) row count.
fn collect_unnest_exprs(expr : Expr, found : Array[Expr]) -> Unit {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => ()
    InSubquery(..) => ()
    ArraySubquery(..) => ()
    UnpackStar(..) => ()
    // An unnest inside a lambda body belongs to that lambda's own higher-order call, never to
    // the enclosing query's expansion.
    Lambda(..) => ()
    Unnest(..) =>
      if !found
        .iter()
        .any(fn(existing) { select_exprs_equivalent(existing, expr) }) {
        found.push(expr)
      }
    ExportState(expr~) => collect_unnest_exprs(expr, found)
    Unary(operand~, ..) => collect_unnest_exprs(operand, found)
    Binary(left~, right~, ..) => {
      collect_unnest_exprs(left, found)
      collect_unnest_exprs(right, found)
    }
    Cast(expr~, ..) | TryCast(expr~, ..) => collect_unnest_exprs(expr, found)
    IsNull(expr~, ..) => collect_unnest_exprs(expr, found)
    IsDistinct(expr~, other~, ..) => {
      collect_unnest_exprs(expr, found)
      collect_unnest_exprs(other, found)
    }
    Call(args~, named~, ..) => {
      for arg in args {
        collect_unnest_exprs(arg, found)
      }
      for entry in named {
        let (_, value) = entry
        collect_unnest_exprs(value, found)
      }
    }
    Case(conditions~, results~, else_~) => {
      for condition in conditions {
        collect_unnest_exprs(condition, found)
      }
      for result in results {
        collect_unnest_exprs(result, found)
      }
      match else_ {
        Some(value) => collect_unnest_exprs(value, found)
        None => ()
      }
    }
    ListLiteral(elements~) =>
      for element in elements {
        collect_unnest_exprs(element, found)
      }
    StructLiteral(fields~) =>
      for field in fields {
        let (_, value) = field
        collect_unnest_exprs(value, found)
      }
    FieldAccess(expr~, ..) => collect_unnest_exprs(expr, found)
    Aggregate(arg~, extra~, order_by~, filter~, ..) => {
      match arg {
        Some(value) => collect_unnest_exprs(value, found)
        None => ()
      }
      match extra {
        Some(value) => collect_unnest_exprs(value, found)
        None => ()
      }
      match filter {
        Some(value) => collect_unnest_exprs(value, found)
        None => ()
      }
      for key in order_by {
        collect_unnest_exprs(key.expr, found)
      }
    }
    Window(..) => ()
    Literal(..) | Column(..) | SequenceCall(..) => ()
  }
}

///|
/// Replace each collected `unnest` call with the column the pre-aggregate expansion put it in.
///
/// The rewrite happens before binding because a group key's `unnest` must expand BEFORE the
/// aggregate: `trim(unnest(l))` is a valid DuckDB group key, and resolving the call to a column
/// first is what lets the key be computed from the expanded rows rather than from the input.
fn substitute_unnest_columns(
  expr : Expr,
  bindings : Array[(Expr, String)],
) -> Expr {
  for binding in bindings {
    let (target, name) = binding
    if select_exprs_equivalent(target, expr) {
      return Column(name~, qualifier=None)
    }
  }
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    UnpackStar(..) => expr
    Lambda(params~, body~) =>
      Lambda(params~, body=substitute_unnest_columns(body, bindings))
    ExportState(expr~) =>
      ExportState(expr=substitute_unnest_columns(expr, bindings))
    Unary(op~, operand~) =>
      Unary(op~, operand=substitute_unnest_columns(operand, bindings))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=substitute_unnest_columns(left, bindings),
        right=substitute_unnest_columns(right, bindings),
      )
    Cast(expr~, target~) =>
      Cast(expr=substitute_unnest_columns(expr, bindings), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=substitute_unnest_columns(expr, bindings), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=substitute_unnest_columns(expr, bindings), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=substitute_unnest_columns(expr, bindings),
        other=substitute_unnest_columns(other, bindings),
        negated~,
      )
    Call(name~, args~, named~) =>
      Call(
        name~,
        args=args.map(fn(arg) { substitute_unnest_columns(arg, bindings) }),
        named=named.map(fn(entry) {
          let (field_name, value) = entry
          (field_name, substitute_unnest_columns(value, bindings))
        }),
      )
    Case(conditions~, results~, else_~) =>
      Case(
        conditions=conditions.map(fn(condition) {
          substitute_unnest_columns(condition, bindings)
        }),
        results=results.map(fn(result) {
          substitute_unnest_columns(result, bindings)
        }),
        else_=match else_ {
          Some(value) => Some(substitute_unnest_columns(value, bindings))
          None => None
        },
      )
    ListLiteral(elements~) =>
      ListLiteral(
        elements=elements.map(fn(element) {
          substitute_unnest_columns(element, bindings)
        }),
      )
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(fn(field) {
          let (field_name, value) = field
          (field_name, substitute_unnest_columns(value, bindings))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=substitute_unnest_columns(expr, bindings), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(
        operand=substitute_unnest_columns(operand, bindings),
        recursive~,
        max_depth~,
      )
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) =>
      Aggregate(
        func~,
        arg=match arg {
          Some(value) => Some(substitute_unnest_columns(value, bindings))
          None => None
        },
        extra=match extra {
          Some(value) => Some(substitute_unnest_columns(value, bindings))
          None => None
        },
        distinct~,
        filter=match filter {
          Some(value) => Some(substitute_unnest_columns(value, bindings))
          None => None
        },
        order_by=order_by.map(fn(key) {
          {
            expr: substitute_unnest_columns(key.expr, bindings),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
        }),
      )
    // A window call is lifted out of a grouped select list before this runs, so there is
    // nothing below it to rewrite; keeping the node as-is is what lets the grouped+window path
    // share this helper.
    Window(..) | Literal(..) | Column(..) | SequenceCall(..) => expr
  }
}

///|
/// A hidden output name for a GROUP BY key that only ORDER BY needs.
fn hidden_group_order_name(names : Array[String], index : Int32) -> String {
  let mut name = "__order_key_" + index.to_string()
  while names.iter().any(fn(existing) { existing == name }) {
    name = name + "_"
  }
  name
}

///|
/// Sort a grouped query by an expression that is not in its select list.
///
/// DuckDB resolves ORDER BY against the GROUP BY expressions as well as the output, so
/// "SELECT sum(j) FROM t GROUP BY j * 2 ORDER BY j * 2" is valid although the key is not
/// projected. The key is appended to the aggregate as a HIDDEN item: the aggregate path
/// already evaluates any expression that is constant within a group and refuses one that is
/// not, so this needs no second evaluation rule. The hidden columns are projected away above
/// the sort, so the query's own schema is unchanged.
fn sort_grouped_output(
  input : LogicalPlan,
  items : Array[SelectItem],
  groups : Array[Expr],
  order_by : Array[OrderKey],
) -> LogicalPlan raise EngineError {
  let base = PAggregate(input, items, groups)
  let visible_names = plan_output_names(base)
  let visible_types = plan_output_types(base)
  let names = visible_names.copy()
  let types = visible_types.copy()
  let extended_items = items.copy()
  let input_schema : Schema = {
    names: plan_output_names(input),
    types: plan_output_types(input),
    origins: None,
    collations: None,
  }
  let keys : Array[PlanSortKey] = []
  for key in order_by {
    // An aggregate key is always a hidden aggregate item. Binding it against the output
    // schema would "succeed" with a BAggregate node, but the sort's evaluator cannot run an
    // aggregate per row; it is the aggregate operator that has to compute it.
    let bound : PlanSortKey? = if contains_aggregate(key.expr) {
      None
    } else {
      let schema : Schema = { names, types, origins: None, collations: None, }
      let single : Array[OrderKey] = [key]
      match bind_sort_keys(schema, single) {
        Some(value) => Some(value[0])
        None => None
      }
    }
    let bound = match bound {
      Some(value) => value
      None =>
        match key.expr {
          // A positional or quoted-literal key that did not bind names no output column; it
          // must not become a hidden constant sort key.
          Literal(value=Scalar::Int(_), ..) =>
            raise EngineError::Binder(
              message="ORDER BY position is out of range",
            )
          Literal(value=Scalar::String(_), ..) =>
            raise EngineError::Binder(
              message="ORDER BY string literal does not name an output column",
            )
          Literal(..) =>
            raise EngineError::Binder(
              message="ORDER BY literal does not name an output column",
            )
          expr => {
            let hidden = hidden_group_order_name(names, types.length())
            // A hidden sort key is computed by the aggregate operator from the grouped rows.
            // Under a session default collation a VARCHAR key must be the NORMALISED value,
            // or the final sort would compare the raw text; wrapping the expression keeps the
            // projected rows unchanged and matches the non-grouped ORDER BY path.
            let (item_expr, type_) = match session_default_collation() {
              Some(name) => {
                let bound_type = bind_expr(input_schema, expr).bound_type()
                if bound_type == Varchar {
                  let folded = apply_collation(expr, name)
                  (folded, bind_expr(input_schema, folded).bound_type())
                } else if type_contains_varchar(bound_type) {
                  raise nested_varchar_refusal("a grouped ORDER BY key")
                } else {
                  (expr, bound_type)
                }
              }
              None => (expr, bind_expr(input_schema, expr).bound_type())
            }
            extended_items.push(Item(expr=item_expr, as_name=Some(hidden)))
            names.push(hidden)
            types.push(type_)
            {
              bound: BColumn(types.length() - 1, type_),
              descending: key.descending,
              nulls_first: match key.nulls_first {
                Some(value) => value
                None => false
              },
            }
          }
        }
    }
    keys.push(bound)
  }
  // Project the visible columns back out, so the hidden sort keys never reach the caller.
  let visible_items : Array[PlanItem] = []
  for i = 0; i < visible_names.length(); i = i + 1 {
    visible_items.push({
      bound: BColumn(i, visible_types[i]),
      name: visible_names[i],
    })
  }
  PProject(
    PSort(PAggregate(input, extended_items, groups), keys),
    visible_items,
  )
}

///|
/// Whether an ORDER BY key is a non-integer literal, which DuckDB refuses by default.
///
/// Oracle-checked on 2.0.1: `ORDER BY 'hello world'`, `ORDER BY 1.5`, `ORDER BY true` and
/// `ORDER BY NULL` all answer "Binder Error: ORDER BY non-integer literal has no effect.",
/// while a bare integer is a positional reference and a computed expression (`a + 0`,
/// `'x'::VARCHAR`) binds normally. A sign is not a computation for this rule, so a
/// negated or plus-signed literal is still that literal.
fn is_non_integer_literal_order_key(expr : Expr) -> Bool {
  match expr {
    Literal(value=Int(_), ..) => false
    Literal(..) => true
    Unary(op~, operand~) =>
      (op == Negate || op == Plus) && is_non_integer_literal_order_key(operand)
    _ => false
  }
}

///|
/// Apply DuckDB's non-integer-literal ORDER BY rule to every key.
///
/// `allowed` is the session setting `order_by_non_integer_literal`. A disallowed key is a
/// Binder error -- a rejection, because the oracle rejects the statement too -- and an allowed
/// key is a constant with no effect, so it is dropped from the sort. That drop IS the meaning
/// of the setting: the remaining keys decide the order, exactly as in DuckDB.
fn order_by_keys_without_non_integer_literals(
  keys : Array[OrderKey],
  allowed : Bool,
) -> Array[OrderKey] raise EngineError {
  let kept : Array[OrderKey] = []
  for key in keys {
    if is_non_integer_literal_order_key(key.expr) {
      if allowed {
        continue
      }
      raise EngineError::Binder(
        message="ORDER BY non-integer literal has no effect.",
      )
    }
    kept.push(key)
  }
  kept
}

///|
/// Bind a SELECT into a logical plan. Nothing executes here.
fn plan_select(
  db : Database,
  stmt : SelectStmt,
) -> LogicalPlan raise EngineError {
  check_active_cancel()
  // Sequence calls are resolved before anything is bound: the evaluator has no database handle,
  // and a sequence call must carry the state it advances.
  plan_resolved_select(db, resolve_sequences_in_select(db, stmt))
}

///|
/// Bind a SELECT whose sequence calls already carry their catalog entries.
fn plan_resolved_select(
  db : Database,
  stmt : SelectStmt,
) -> LogicalPlan raise EngineError {
  // Scalar subqueries are executed and folded to literals before anything else is bound. The
  // evaluator has no database handle by design, and a scalar subquery's value is ONE inner
  // query, not a per-row computation, so resolving it here makes the rest of the pipeline see
  // an ordinary literal. The inner query runs through this same entry point, so a subquery
  // nested inside a subquery resolves the same way.
  let stmt = resolve_subqueries_in_select(db, stmt, fn(
    query,
  ) raise EngineError {
    execute_plan(plan_select(db, query))
  })
  let body = plan_select_body(db, stmt)
  // A set operation wraps the first body; the outer ORDER BY and LIMIT still belong to the
  // combined result, which is why they are handled below rather than inside the branch body.
  let built = if stmt.set_ops.length() == 0 {
    { plan: body.plan, branch_names: [], }
  } else {
    plan_set_ops(db, stmt, body.plan)
  }
  let shaped = built.plan
  // ORDER BY resolves against the projected scope so output aliases work, and falls back to the
  // input scope so `SELECT b FROM t ORDER BY a` works too -- DuckDB's own tests exercise both.
  // When a key needs the input scope the sort has to run *below* the projection, because the
  // column it orders by is not in the output.
  let projected_schema : Schema = {
    names: plan_output_names(shaped),
    types: plan_output_types(shaped),
    origins: None,
    collations: None,
  }
  // ORDER BY ALL is expanded here, where the output width exists: it means one key per output
  // column, in projection order, with the direction and NULL placement written after ALL.
  let order_by = match stmt.order_by_all {
    Some(all) => expand_order_all(projected_schema.types, all)
    None => stmt.order_by
  }
  let order_by = order_by_keys_without_non_integer_literals(
    order_by,
    db.order_by_non_integer_literal,
  )
  // An ORDER BY key that names a collation sorts by its normalised value; the projected row
  // keeps the original string.
  let order_by = {
    if order_by.length() > 0 {
      reject_collated_order_by_items(stmt.items)
    }
    let normalised : Array[OrderKey] = []
    for key in order_by {
      // An explicit COLLATE on a key is rewritten to its normalised expression here, which
      // loses the marker that the session default collation checks for. The composition is
      // refused by name rather than folded twice or folded with the wrong chain.
      match session_default_collation() {
        Some(_) =>
          match collation_name_of(key.expr) {
            Some(_) =>
              raise EngineError::NotSupported(
                feature="explicit COLLATE in an ORDER BY key under SET default_collation",
                detail="the explicit collation is rewritten to its normalised expression before the sort binds the key, so this engine cannot tell an explicit collation from an ordinary expression when it also applies the session default; it will not silently apply one or combine both",
              )
            None => ()
          }
        None => ()
      }
      normalised.push({
        expr: collation_key_expr(key.expr),
        descending: key.descending,
        nulls_first: key.nulls_first,
      })
    }
    normalised
  }
  let sorted = if order_by.length() == 0 {
    shaped
  } else if stmt.set_ops.length() > 0 {
    // A set operation's ORDER BY is resolved against the combined output only. DuckDB does
    // not let it read a branch's input columns, and it resolves an expression that a branch
    // projects to that output column; both rules are enforced here rather than guessed.
    PSort(
      shaped,
      bind_set_op_sort_keys(
        stmt,
        order_by,
        built.branch_names,
        projected_schema,
      ),
    )
  } else {
    // An ORDER BY expression that is exactly the expression behind an output alias resolves
    // to that alias, which is how DuckDB names unnamed outputs.
    let order_by = resolve_order_aliases(stmt.items, order_by)
    match shaped {
      // A grouped query cannot sort below its aggregate: the group key it orders by is a
      // property of the RESULT, not of the input rows. DuckDB allows any GROUP BY expression
      // there even when the select list does not project it.
      PAggregate(input, agg_items, groups) => {
        // An aggregate key is always computed by the aggregate operator. Binding one against
        // the output schema can "succeed" -- BAggregate is a bindable node -- but the sort's
        // evaluator cannot run an aggregate per row, so it is routed to a hidden aggregate
        // item instead of being handed to the sort.
        let direct = if order_by
          .iter()
          .any(fn(key) { contains_aggregate(key.expr) }) {
          None
        } else {
          bind_sort_keys(projected_schema, order_by)
        }
        match direct {
          Some(keys) => PSort(shaped, keys)
          None => sort_grouped_output(input, agg_items, groups, order_by)
        }
      }
      _ =>
        match bind_sort_keys(projected_schema, order_by) {
          Some(keys) => PSort(shaped, keys)
          None => {
            // DISTINCT changes what ORDER BY may read. DuckDB accepts a key over a source
            // column the projection drops -- it groups by the output and sorts by the FIRST
            // input row of each group -- and this engine keeps no per-group representative, so
            // sorting the input before deduplicating would order by a DIFFERENT row's value.
            // That shape is refused by name. A key that binds to neither scope is still a
            // binder error: DuckDB rejects it too, so it must not become an UNSUPPORTED.
            for key in order_by {
              match key.expr {
                // A positional key is an output position; out of range is a rejection, not
                // an unimplemented feature, and must never fall back to source_schema.
                Literal(value=Scalar::Int(position), ..) => {
                  let index = position.to_int() - 1
                  if index < 0 || index >= projected_schema.types.length() {
                    raise EngineError::Binder(
                      message="ORDER BY position is out of range",
                    )
                  }
                }
                _ => ()
              }
            }
            if body.distinct {
              if bind_sort_keys(body.source_schema, order_by) is Some(_) {
                raise EngineError::NotSupported(
                  feature="SELECT DISTINCT with ORDER BY on a column it does not project",
                  detail="DuckDB groups by the projected values and orders by the first row of each group; this engine deduplicates the projected rows and implements ORDER BY only over them",
                )
              }
            }
            let input_keys = match
              bind_sort_keys(body.source_schema, order_by) {
              Some(keys) => keys
              None => {
                // bind_sort_keys returns None for ANY binding failure so it can try the next
                // schema; that swallowed a named NotSupported refusal and reported
                // "ORDER BY rowid" as a generic scope error, which the SLT harness counts as a
                // wrong answer rather than an honest refusal. Re-bind without the net and let
                // an unimplemented construct keep its name.
                for key in order_by {
                  let outcome = try {
                    ignore(bind_expr(body.source_schema, key.expr))
                    None
                  } catch {
                    error => Some(error)
                  }
                  match outcome {
                    Some(EngineError::NotSupported(feature~, detail~)) =>
                      raise EngineError::NotSupported(feature~, detail~)
                    _ => ()
                  }
                }
                raise EngineError::Binder(
                  message="ORDER BY references a column that is not in scope",
                )
              }
            }
            // Reuse the projection that was already bound rather than binding it twice.
            match shaped {
              // `sortable` is the filter, or the window node above it when the body has one: a
              // window's frames are defined by its own ORDER BY, so sorting its input relation
              // changes no frame and leaves the output rows in the requested order.
              PProject(_, plan_items) =>
                PProject(PSort(body.sortable, input_keys), plan_items)
              // The same rule for an expanding projection: sorting the input rows before they
              // are expanded orders the output the same way as sorting it afterwards would, and
              // keeps the expansion one operator instead of two.
              PUnnest(_, plan_items) =>
                PUnnest(PSort(body.sortable, input_keys), plan_items)
              _ =>
                raise EngineError::Binder(
                  message="ORDER BY references a column that is not in scope",
                )
            }
          }
        }
    }
  }
  // A percentage limit's count is decided at execution, where the input's row count exists; the
  // percentage itself is a constant here, which is also what the oracle requires of it. A NULL
  // percentage means "no restriction" (measured: `LIMIT NULL %` returns every row), so it takes
  // the same path an absent LIMIT does.
  let mut percent_limit : Double? = None
  let limit = match stmt.limit {
    Some(expr) =>
      if stmt.limit_percent {
        percent_limit = const_percent(expr)
        2147483647
      } else {
        const_int(expr, "LIMIT", when_null=2147483647)
      }
    None => 2147483647
  }
  let offset = match stmt.offset {
    Some(expr) => const_int(expr, "OFFSET", when_null=0)
    None => 0
  }
  match percent_limit {
    Some(percent) => PLimitPercent(sorted, percent, offset)
    None => PLimit(sorted, limit, offset)
  }
}

///|
/// One SELECT body before set operations and before the outer ORDER BY / LIMIT.
///
/// `filtered` and `source_schema` are kept because an ORDER BY key that reads an input column
/// has to be bound below the projection; the set-operation path does not use them.
priv struct SelectBody {
  plan : LogicalPlan
  /// The node an input-scope ORDER BY may wrap: the filter, or the window node above it.
  ///
  /// Sorting above the window operator is correct because a window's frames are defined by its
  /// OWN `ORDER BY`, and the sort keys were bound against the input schema, whose columns keep
  /// their positions in the window's output.
  sortable : LogicalPlan
  source_schema : Schema
  /// Whether this body is a `SELECT DISTINCT`.
  ///
  /// Kept so the ORDER BY step can enforce the rule DISTINCT adds: a key may only be ordered by
  /// if it is a function of the deduplicated output. DuckDB answers an ORDER BY over a source
  /// column by grouping on the output and sorting by the FIRST row of each group; this engine
  /// deduplicates the output and implements ORDER BY over it, so the other shape is refused by
  /// name instead of sorted by a value the executor did not keep.
  distinct : Bool
}

///|
/// The COUNT argument's normalised form when this item is one of the shapes the collation can
/// answer, or `None`.
///
/// The aggregate stage binds its arguments against the input column LIST, which carries no
/// collation, so `count(DISTINCT s)` over a NOCASE column would deduplicate 'ABC' and 'abc'
/// separately (2 where DuckDB answers 1). Two shapes have a measured rule and are rewritten to
/// the collation's normalisation: a bare collated column, and `hash(<collated column>)` (whose
/// value is the hash of the normalised text).
fn collated_count_argument(
  argument : Expr,
  collations : Array[String?],
  names : Array[String],
) -> Expr? raise EngineError {
  match argument {
    Column(name~, qualifier=None) =>
      match collation_of_column(collations, names, name) {
        Some(collation) => Some(apply_collation(argument, collation))
        None => None
      }
    Call(name~, args~, named~) =>
      if name.to_lower() == "hash" && named.length() == 0 && args.length() == 1 {
        match collated_count_argument(args[0], collations, names) {
          Some(inner) => Some(Call(name="hash", args=[inner], named=[]))
          None => None
        }
      } else {
        None
      }
    _ => None
  }
}

///|
/// Whether this item is a `count(...)` whose argument the collation can answer.
fn is_supported_collated_count(
  item : SelectItem,
  collations : Array[String?],
  names : Array[String],
) -> Bool raise EngineError {
  match item {
    Item(expr=Aggregate(func~, arg~, ..), ..) =>
      if func != AggFunc::Count {
        false
      } else {
        match arg {
          Some(argument) =>
            collated_count_argument(argument, collations, names) is Some(_)
          None => false
        }
      }
    _ => false
  }
}

///|
/// The select items with the supported collated COUNT shapes normalised.
fn rewrite_collated_count_items(
  items : Array[SelectItem],
  collations : Array[String?],
  names : Array[String],
) -> Array[SelectItem] raise EngineError {
  let rewritten : Array[SelectItem] = []
  for item in items {
    match item {
      Item(
        expr=Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~),
        as_name~,
      ) =>
        match arg {
          Some(argument) =>
            match collated_count_argument(argument, collations, names) {
              Some(normalised) =>
                rewritten.push(
                  Item(
                    expr=Aggregate(
                      func~,
                      arg=Some(normalised),
                      extra~,
                      distinct~,
                      order_by~,
                      filter~,
                    ),
                    as_name~,
                  ),
                )
              None => rewritten.push(item)
            }
          None => rewritten.push(item)
        }
      _ => rewritten.push(item)
    }
  }
  rewritten
}

///|
/// The collation a column name carries in `collations`, matched case-insensitively.
fn collation_of_column(
  collations : Array[String?],
  names : Array[String],
  name : String,
) -> String? {
  let target = name.to_lower()
  for index = 0
      index < names.length() && index < collations.length()
      index = index + 1 {
    if names[index].to_lower() == target {
      return collations[index]
    }
  }
  None
}

///|
/// `expr` normalised when it IS a collated column, or `None`.
fn collated_column_expr(
  expr : Expr,
  collations : Array[String?],
  names : Array[String],
) -> Expr? raise EngineError {
  match expr {
    Column(name~, qualifier=None) =>
      match collation_of_column(collations, names, name) {
        Some(collation) => Some(apply_collation(expr, collation))
        None => None
      }
    _ => None
  }
}

///|
/// Whether `expr` mentions any column that carries a collation.
fn collated_column_mention(
  expr : Expr,
  collations : Array[String?],
  names : Array[String],
) -> Bool {
  for index = 0
      index < names.length() && index < collations.length()
      index = index + 1 {
    match collations[index] {
      Some(_) => if expr_mentions_column(expr, names[index]) { return true }
      None => ()
    }
  }
  false
}

///|
/// The plan for one SELECT body: FROM, WHERE, then projection or aggregation.
fn build_from_plan(
  db : Database,
  from : FromSource?,
) -> (LogicalPlan, Schema) raise EngineError {
  match from {
    Some(JoinRef(base~, clauses~)) => {
      let (init_plan, init_schema) = build_from_plan(db, Some(base))
      let mut plan = init_plan
      let mut schema = init_schema
      for clause in clauses {
        let (right_plan, right_schema) = build_from_plan(db, Some(clause.right))
        let (spec, joined_schema) = plan_join_step(
          clause.kind,
          clause.natural,
          clause.using_columns,
          clause.condition,
          schema,
          right_schema,
        )
        plan = PJoin(plan, right_plan, spec)
        schema = joined_schema
      }
      (plan, schema)
    }
    _ => {
      let (source, origins) = build_plan_source(db, from)
      // Only a base table has declared collations; a VALUES/range/view/function source has
      // none, and a join drops the per-table markers (the joined schema carries no collation
      // channel), which is the pre-join behaviour this engine already had.
      let collations : Array[String?]? = match source {
        SourceTable(table) => {
          let declared = table.collations.copy()
          while declared.length() < source.names().length() {
            declared.push((None : String?))
          }
          Some(declared)
        }
        _ => None
      }
      (
        PScan(source),
        schema_with_origins(
          source.names(),
          source.types(),
          origins,
          collations=collations,
        ),
      )
    }
  }
}

///|
/// The plan for one SELECT body: FROM, WHERE, then projection or aggregation.
fn plan_select_body(
  db : Database,
  stmt : SelectStmt,
) -> SelectBody raise EngineError {
  let (base_plan, source_schema) = build_from_plan(db, stmt.from)
  // A table's column collations travel with the source schema, so a reference to a collated
  // column binds to the marker its consumers apply or refuse. The scan's hidden identity column
  // has no collation of its own.
  let source_collations : Array[String?]? = source_schema.collations
  // A collated column inside an AGGREGATE stage binds against the input column LIST, which
  // carries no collation (only the base-table scope does), so `count(DISTINCT s)` would
  // deduplicate the raw text (2 where DuckDB answers 1) and MIN/MAX would order it the same way.
  // Refused by name until the aggregate stage carries the collation. A projection and a
  // comparison over such a column ARE handled, through the bound marker.
  match source_collations {
    Some(collations) =>
      for item in stmt.items {
        match item {
          Item(expr~, ..) =>
            if contains_aggregate(expr) &&
              !is_supported_collated_count(
                item,
                collations,
                source_schema.names,
              ) {
              for index = 0; index < collations.length(); index = index + 1 {
                match collations[index] {
                  Some(collation) =>
                    if index < source_schema.names.length() &&
                      expr_mentions_column(expr, source_schema.names[index]) {
                      raise EngineError::NotSupported(
                        feature="an aggregate over a collated column",
                        detail="column " +
                          source_schema.names[index] +
                          " carries COLLATE " +
                          collation +
                          "; the aggregate stage binds its arguments against the input column list, which carries no collation, so COUNT(DISTINCT ...)/MIN/MAX would use the binary rule (measured: count(DISTINCT s) over a NOCASE column would be 2 where DuckDB answers 1)",
                      )
                    }
                  None => ()
                }
              }
            }
          _ => ()
        }
      }
    None => ()
  }
  // The aggregate stage binds its items against the input column LIST, which carries no
  // collation, so the COUNT shapes with a measured collation rule are rewritten to their
  // normalised form here, where the table's collations are still known. GROUP BY and ORDER BY
  // over a collated column group and sort by the normalised text (the projected value stays the
  // row's own), and a DISTINCT or an expression that only MENTIONS one is refused by name.
  let stmt = match source_collations {
    Some(collations) => {
      if stmt.distinct {
        for item in stmt.items {
          match item {
            Item(expr~, ..) =>
              if collated_column_mention(expr, collations, source_schema.names) {
                raise EngineError::NotSupported(
                  feature="DISTINCT over a collated column",
                  detail="the DISTINCT stage deduplicates the PROJECTED value, which is the row's own spelling; DuckDB deduplicates the collated one and keeps a representative, so answering would need a rule this engine has not measured",
                )
              }
            _ => ()
          }
        }
      }
      let groups : Array[Expr] = []
      for group in stmt.group_by {
        // A collated key would have to group by its normalised text, but the projected value of
        // that key is the row's own spelling and this engine's grouped projection requires the
        // item to BE the key expression. Refused by name rather than answered with the binary
        // grouping or a normalised projection (duckdb keeps the representative row's text).
        if collated_column_mention(group, collations, source_schema.names) {
          raise EngineError::NotSupported(
            feature="GROUP BY a collated column",
            detail="a collated column groups by its normalised text while the projected value stays the row's own spelling; this engine's grouped projection requires the item to be the key expression, so the grouping is refused rather than answered with the binary rule or a normalised value",
          )
        }
        groups.push(group)
      }
      let order_by : Array[OrderKey] = []
      for key in stmt.order_by {
        match collated_column_expr(key.expr, collations, source_schema.names) {
          Some(normalised) =>
            order_by.push({
              expr: normalised,
              descending: key.descending,
              nulls_first: key.nulls_first,
            })
          None =>
            if collated_column_mention(
                key.expr,
                collations,
                source_schema.names,
              ) {
              raise EngineError::NotSupported(
                feature="ORDER BY an expression over a collated column",
                detail="a collated column sorts by its normalised text; an expression that only mentions one would sort by the binary value, so it is refused rather than answered with a different order",
              )
            } else {
              order_by.push(key)
            }
        }
      }
      {
        ..stmt,
        items: rewrite_collated_count_items(
          stmt.items,
          collations,
          source_schema.names,
        ),
        group_by: groups,
        order_by,
      }
    }
    None => stmt
  }
  // Window calls are lifted out of the select list BEFORE anything else looks at it: the
  // projection that remains refers to a placeholder column, and the window operator below
  // computes it. This is why the rest of this function works on `items` rather than
  // `stmt.items` -- every later step (grouping, unnest, binding) must see the rewritten list.
  let window_calls : Array[WindowCall] = []
  // A modified star (`* LIKE ...`, `* EXCLUDE (...)`, `COLUMNS(lambda ...)`) is expanded
  // against the source schema before any other stage looks at the list, so every consumer
  // below sees ordinary expressions and only the bare `*` keeps its own rules.
  let expanded_items = expand_star_items(
    source_schema.names,
    source_schema.types,
    source_schema.origins,
    stmt.items,
  )
  // A grouped query expands a bare `*` here, where the source columns are known: the aggregate
  // stage needs one expression per output column to match against the group keys.
  let expanded_items = if stmt.group_by.length() > 0 ||
    stmt.group_by_all ||
    stmt.having is Some(_) {
    expand_grouped_star(
      source_schema.names,
      source_schema.types,
      source_schema.origins,
      stmt.items,
    )
  } else {
    expanded_items
  }
  // Select-list aliases are expanded BEFORE the windows are lifted: a later item, and a
  // window's own ORDER BY, may name an earlier alias, and that name is only meaningful while
  // the expression is still an expression rather than a placeholder column.
  let aliased_items = resolve_select_aliases(
    expanded_items,
    source_schema.names,
  )
  let filtered = match stmt.where_ {
    Some(predicate) => {
      let resolved_pred = resolve_where_aliases(
        predicate,
        aliased_items,
        source_schema.names,
      )
      let bound = coerce_to_boolean(
        bind_expr(source_schema, resolved_pred),
        "WHERE condition",
      )
      PFilter(base_plan, bound)
    }
    None => base_plan
  }
  let items = lift_windows(aliased_items, window_calls)
  // `UNNEST(<struct>)` expands COLUMNS, not rows, so it becomes one ordinary field-read item
  // per leaf before any later stage looks at the list. Every consumer below then sees only the
  // row-expanding `unnest` operator, and the expanded columns repeat on the rows another unnest
  // produces -- which is what DuckDB answers (`SELECT unnest([1,2]), unnest({'a':10,'b':20})`
  // is two rows with the struct's fields repeated).
  let items = expand_struct_unnest_items(items, fn(operand) raise EngineError {
    bind_expr(source_schema, operand).bound_type()
  })
  // QUALIFY filters the WINDOW output, so it is resolved against the POST-LIFT items: a window
  // call written in the predicate joins the window stage, and an alias stands for the expression
  // (or placeholder) the projection already has.
  let qualify = match stmt.qualify {
    Some(predicate) =>
      Some(
        resolve_qualify_predicate(
          predicate,
          items,
          source_schema.names,
          window_calls,
        ),
      )
    None => None
  }
  if stmt.distinct {
    reject_collated_distinct(items)
  }
  // An aggregate ANYWHERE forces grouping, including one inside a window argument:
  // `sum(sum(v)) OVER ()` is computed over the implicit single group, which is what DuckDB
  // answers (45 for range(10)), so it must not be treated as a window over input rows.
  let aggregated = stmt.group_by.length() > 0 ||
    stmt.group_by_all ||
    items_have_aggregate_everywhere(aliased_items)
  // HAVING is grouped by definition: with no GROUP BY it sees the implicit single group, and
  // with one it filters the groups. It therefore forces the aggregate stage as well.
  let aggregated = aggregated || stmt.having is Some(_)
  // `unnest` changes the number of result rows, so it becomes its own node. In a grouped query
  // the expansion has TWO possible positions, and the GROUP BY decides which one an `unnest`
  // takes: a key's unnest expands BEFORE the aggregate, every other one expands AFTER it.
  let expanding = items_have_unnest(items)
  // QUALIFY's two shape rules, in DuckDB's order (both measured on 2.0.1):
  //   * the clause needs a window function in the SAME select list or in the clause itself:
  //     `SELECT 1 QUALIFY true` is the Binder error "at least one window function must appear in
  //     the SELECT column or QUALIFY clause";
  //   * this engine implements the filter only over an ungrouped, non-expanding body. A grouped
  //     QUALIFY would need the grouped expressions substituted into the predicate, and an
  //     UNNEST changes the row set the filter sees; both are refused BY NAME rather than
  //     answered by a filter placed on the wrong side of those stages.
  if qualify is Some(_) {
    if window_calls.length() == 0 {
      raise EngineError::Binder(
        message="at least one window function must appear in the SELECT column or QUALIFY clause",
      )
    }
    if aggregated || expanding {
      raise EngineError::NotSupported(
        feature="statement: QUALIFY",
        detail="QUALIFY filters the rows after the window stage, which this engine implements only for an ungrouped select list; a grouped or unnest-expanding query needs the QUALIFY predicate rewritten against that stage's own scope",
      )
    }
  }
  match stmt.having {
    Some(_) =>
      if expanding {
        raise EngineError::NotSupported(
          feature="HAVING with unnest in the select list",
          detail="HAVING filters groups after the aggregate, while this select list expands rows above it; the ordering between the two stages is not implemented",
        )
      } else if window_calls.length() > 0 {
        raise EngineError::NotSupported(
          feature="HAVING with a window function",
          detail="HAVING filters groups before the window stage while this engine computes windows over the grouped rows; the two stages are not combined here",
        )
      }
    None => ()
  }
  if expanding && window_calls.length() > 0 {
    raise EngineError::NotSupported(
      feature="unnest with a window function",
      detail="unnest changes the number of rows a window would be computed over; this engine implements the two separately",
    )
  }
  // An ORDER BY key that needs the input scope sorts BELOW the projection; for a grouped query
  // with windows that scope is the GROUPED rows, never the raw input. Keeping that honest here
  // is what stops a key the output lost from silently reading a pre-grouping column index.
  let mut sortable : LogicalPlan = filtered
  let mut order_source_schema : Schema = source_schema
  let plan = if aggregated && expanding {
    let groups = if stmt.group_by_all {
      // `GROUP BY ALL` infers its keys from the select list, and DuckDB refuses an inferred
      // UNNEST key by name instead of expanding it.
      group_by_all_keys(aliased_items, stmt.having)
    } else {
      // The keys stay as WRITTEN; the aggregate operator normalises each one for the hash
      // (explicit COLLATE or the session default_collation) and keeps the written expression
      // for the projection.
      resolve_group_aliases(items, stmt.group_by, source_schema.names)
    }
    plan_grouped_unnest(filtered, source_schema, items, groups)
  } else if aggregated {
    let groups = if stmt.group_by_all {
      group_by_all_keys(aliased_items, stmt.having)
    } else {
      // The keys stay as WRITTEN; the aggregate operator normalises each one for the hash
      // (explicit COLLATE or the session default_collation) and keeps the written expression
      // for the projection.
      resolve_group_aliases(items, stmt.group_by, source_schema.names)
    }
    // The group keys are validated BEFORE a starred select list is refused: `SELECT * FROM t
    // GROUP BY DEFAULT` and `... GROUP BY SUM(41)` are the GROUP BY rejection the corpus
    // records, not an unimplemented star.
    validate_group_keys(source_schema, groups)
    // HAVING's scope is the grouped relation, so a raw input column it names must be a group
    // key (the executor's per-group constant check enforces the rest). Two shapes are judged
    // here rather than at execution: an UNNEST is DuckDB's Binder Error ("UNNEST not supported
    // here"), and a predicate that is not boolean is a Binder Error like WHERE's.
    match stmt.having {
      Some(predicate) => {
        if contains_unnest(predicate) {
          raise EngineError::Binder(message="UNNEST not supported here")
        }
        let bound = bind_expr(source_schema, predicate)
        match bound.bound_type() {
          Boolean | Null => ()
          _ =>
            raise EngineError::Binder(
              message="HAVING clause must be a boolean expression",
            )
        }
      }
      None => ()
    }
    for item in items {
      match item {
        Star | StarExpr(..) =>
          raise EngineError::NotSupported(
            feature="SELECT * with GROUP BY",
            detail="list the grouped columns explicitly in P2",
          )
        Item(expr~, ..) =>
          // The pre-binding below catches an unknown column before the hash table is built.
          // It cannot run when a placeholder column is in the list: that column exists only
          // above the aggregate, so the projection below binds it instead.
          if window_calls.length() == 0 {
            ignore(bind_expr(source_schema, expr))
          }
      }
    }
    if window_calls.length() > 0 {
      // DuckDB evaluates windows AFTER grouping, over the grouped rows. The aggregate stage
      // computes one value per group key and per aggregate expression, and the window operator
      // then runs over that relation -- the existing two operators in the order SQL defines,
      // not a second window path.
      let stage = build_grouped_stage(
        source_schema, groups, items, window_calls,
      )
      let specs = bind_grouped_windows(stage, window_calls)
      let grouped_plan = PAggregate(filtered, stage.items, groups)
      let windowed_groups = PWindow(grouped_plan, specs)
      sortable = windowed_groups
      order_source_schema = grouped_stage_schema(stage)
      // The projection reads the window operator output: the grouped columns followed by one
      // placeholder per window call.
      let projected_schema : Schema = {
        names: stage.names + window_names(specs),
        types: stage.types + window_types(specs),
        origins: None,
        collations: None,
      }
      let plan_items : Array[PlanItem] = []
      let mut position = 0
      for item in items {
        match item {
          Star | StarExpr(..) => ()
          Item(expr~, as_name~) => {
            let name = match as_name {
              Some(value) => value
              None => default_output_name(expr, position)
            }
            plan_items.push({
              bound: bind_expr(
                projected_schema,
                substitute_grouped_expr(expr, stage),
              ),
              name,
            })
          }
        }
        position = position + 1
      }
      PProject(windowed_groups, plan_items)
    } else {
      match stmt.having {
        None => PAggregate(filtered, items, groups)
        Some(predicate) => {
          // HAVING runs between the aggregate and the projection. The predicate rides as a
          // hidden aggregate item (internal NUL-prefixed name), the filter keeps the groups
          // it answers TRUE for, and a projection above it drops the hidden column so the
          // output schema is exactly the select list.
          let aggregate_items : Array[SelectItem] = []
          for item in items {
            aggregate_items.push(item)
          }
          aggregate_items.push(
            Item(
              expr=predicate,
              as_name=Some(grouped_internal_name("having", 0)),
            ),
          )
          let aggregated_plan = PAggregate(filtered, aggregate_items, groups)
          let names = plan_output_names(aggregated_plan)
          let types = plan_output_types(aggregated_plan)
          let projected : Array[PlanItem] = []
          for i = 0; i < items.length(); i = i + 1 {
            projected.push({ bound: BColumn(i, types[i]), name: names[i], })
          }
          PProject(
            PFilter(aggregated_plan, BColumn(items.length(), Boolean)),
            projected,
          )
        }
      }
    }
  } else {
    let window_specs = bind_windows(source_schema, window_calls)
    let windowed : LogicalPlan = if window_specs.length() > 0 {
      PWindow(filtered, window_specs)
    } else {
      filtered
    }
    // The projection binds against the window operator output, which is the input columns
    // followed by one placeholder per window call. The QUALIFY predicate binds against the SAME
    // relation: it is the filter ABOVE the window operator and BELOW the projection, which is
    // the position DuckDB gives the clause (measured on 2.0.1: WHERE runs before the windows,
    // QUALIFY after them and before DISTINCT/ORDER BY/LIMIT, and its predicate sees both the
    // input columns and the window results).
    let item_schema : Schema = if window_specs.length() > 0 {
      {
        names: source_schema.names + window_names(window_specs),
        types: source_schema.types + window_types(window_specs),
        origins: None,
        collations: None,
      }
    } else {
      source_schema
    }
    let windowed : LogicalPlan = match qualify {
      Some(predicate) =>
        PFilter(
          windowed,
          coerce_to_boolean(
            bind_expr(item_schema, predicate),
            "QUALIFY condition",
          ),
        )
      None => windowed
    }
    sortable = windowed
    let plan_items : Array[PlanItem] = []
    let mut position = 0
    for item in items {
      match item {
        Star | StarExpr(..) =>
          for c = 0; c < source_schema.names.length(); c = c + 1 {
            // The row identity is carried by the scan and is not a column of the table, so `*`
            // must not report it. Every other column is reported in source order.
            if !is_hidden_column(source_schema.names[c]) {
              plan_items.push({
                bound: BColumn(c, source_schema.types[c]),
                name: source_schema.names[c],
              })
            }
          }
        Item(expr~, as_name~) => {
          let name = match as_name {
            Some(value) => value
            None => default_output_name(expr, position)
          }
          plan_items.push({
            bound: strip_collated_column(bind_expr(item_schema, expr)),
            name,
          })
        }
      }
      position = position + 1
    }
    if expanding {
      PUnnest(windowed, plan_items)
    } else {
      PProject(windowed, plan_items)
    }
  }
  // DISTINCT applies to the projected rows, before ORDER BY and before a set operation folds
  // this body into a larger query. Every body is wrapped, including the right-hand bodies of a
  // set operation: a DISTINCT on a UNION ALL branch changes that branch rows.
  let plan = if stmt.distinct { PDistinct(plan) } else { plan }
  {
    plan,
    sortable,
    source_schema: order_source_schema,
    distinct: stmt.distinct,
  }
}

///|
/// Plan a grouped query where `unnest` appears in the select list, the GROUP BY, or both.
///
/// DuckDB's two positions, measured on 2.0.1 rather than inferred:
///
/// - an `unnest` that a GROUP BY key needs expands BEFORE the aggregate, so the group key IS
///   the unnested value, and several of them zip exactly as in a plain select list;
/// - an `unnest` the GROUP BY does not need expands AFTER the aggregate, once per group row.
///
/// That difference is the whole reason `SELECT unnest([1,2]) a, unnest([10,20]) b ... GROUP BY
/// a, b` is two rows while the same query grouped by `a` alone is four: `b` then expands
/// each of the two group rows.
fn plan_grouped_unnest(
  input : LogicalPlan,
  source_schema : Schema,
  items : Array[SelectItem],
  groups : Array[Expr],
) -> LogicalPlan raise EngineError {
  // The same rejections the non-unnest grouped path makes, in the same order. BINDING the keys
  // is deliberately not done here: a key such as `trim(unnest(l))` must have its unnest
  // expanded before the aggregate, and the rewrite below is what makes the key refer to that
  // expansion's column.
  for group in groups {
    if contains_aggregate(group) {
      raise EngineError::Binder(
        message="GROUP BY clause cannot contain aggregates",
      )
    }
    // A window in a group key is DuckDB's rejection. It is raised here rather than left to the
    // binder because the binder's answer for a window outside the select list is a NOT_SUPPORTED
    // refusal, and this position is a query error, not an unimplemented one.
    if contains_window(group) {
      raise EngineError::Binder(
        message="GROUP BY clause cannot contain window functions",
      )
    }
  }
  // A struct unnest in a key is DuckDB's query error, and must be rejected before the
  // pre-aggregate expansion below: that expansion treats every collected unnest as a ROW
  // expansion, which is not what a struct operand means.
  reject_struct_unnest_group_keys(source_schema, groups)
  for item in items {
    match item {
      Star | StarExpr(..) =>
        raise EngineError::NotSupported(
          feature="SELECT * with GROUP BY",
          detail="list the grouped columns explicitly in P2",
        )
      Item(..) => ()
    }
  }
  // Every unnest a group key needs, in first-appearance order and deduplicated.
  let pre : Array[Expr] = []
  for group in groups {
    collect_unnest_exprs(group, pre)
  }
  // The pre-aggregate expansion. Internal names start with NUL, which no SQL identifier can
  // spell, so a user column can never be mistaken for one of these.
  let bindings : Array[(Expr, String)] = []
  let mut expanded = input
  if pre.length() > 0 {
    let pre_items : Array[PlanItem] = []
    for i = 0; i < pre.length(); i = i + 1 {
      let name = grouped_internal_name("unnest", i)
      bindings.push((pre[i], name))
      pre_items.push({ bound: bind_expr(source_schema, pre[i]), name, })
    }
    // The input's own columns ride along, so an aggregate argument such as `sum(v)` still
    // refers to the same column above the expansion.
    for c = 0; c < source_schema.names.length(); c = c + 1 {
      pre_items.push({
        bound: BColumn(c, source_schema.types[c]),
        name: source_schema.names[c],
      })
    }
    expanded = PUnnest(input, pre_items)
  }
  let new_groups = groups.map(fn(group) {
    substitute_unnest_columns(group, bindings)
  })
  // An item that still contains an unnest after the rewrite is one the GROUP BY did not need,
  // so it expands after the aggregate and is not part of the aggregate's item list.
  let agg_items : Array[SelectItem] = []
  let agg_slot : Array[Int32] = []
  // `UNNEST(<aggregate>)` needs its aggregate computed by the aggregate node and its list
  // expanded afterwards: the aggregate collapses the input to ONE row, so binding the unnest
  // against the input would read a per-row column that no longer exists there.
  // `unnest_agg` holds, per select item, the placeholder column that carries the aggregate's
  // value into the expansion.
  let unnest_agg : Array[String] = []
  let mut position = 0
  for item in items {
    match item {
      Star | StarExpr(..) => {
        agg_slot.push(-1)
        unnest_agg.push("")
      }
      Item(expr~, as_name~) => {
        let rewritten = substitute_unnest_columns(expr, bindings)
        let mut lifted : Bool = false
        match rewritten {
          Unnest(operand~, ..) =>
            match operand {
              Aggregate(..) => {
                let name = grouped_internal_name("unnest_agg", position)
                agg_items.push(Item(expr=operand, as_name=Some(name)))
                unnest_agg.push(name)
                agg_slot.push(-1)
                lifted = true
              }
              _ =>
                if contains_aggregate(operand) {
                  raise EngineError::NotSupported(
                    feature="unnest of an expression over an aggregate",
                    detail="unnest expands a whole value; the value must be a bare aggregate call, because the aggregate is computed once and any expression above it would see that one row rather than the input rows",
                  )
                }
            }
          _ => ()
        }
        if !lifted {
          unnest_agg.push("")
          if contains_unnest(rewritten) {
            agg_slot.push(-1)
          } else {
            // The output name is pinned as an ALIAS because the item list the aggregate sees is
            // a subsequence: without it the positional placeholder would be numbered by a
            // position that no longer matches the query.
            let name = match as_name {
              Some(value) => value
              None => default_output_name(expr, position)
            }
            agg_slot.push(agg_items.length())
            agg_items.push(Item(expr=rewritten, as_name=Some(name)))
          }
        }
      }
    }
    position = position + 1
  }
  let aggregated_plan : LogicalPlan = PAggregate(
    expanded, agg_items, new_groups,
  )
  if !agg_slot.contains(-1) {
    return aggregated_plan
  }
  let agg_names = plan_output_names(aggregated_plan)
  let agg_types = plan_output_types(aggregated_plan)
  let agg_schema : Schema = {
    names: agg_names,
    types: agg_types,
    origins: None,
    collations: None,
  }
  let final_items : Array[PlanItem] = []
  let mut position = 0
  for item in items {
    match item {
      Star | StarExpr(..) => ()
      Item(expr~, as_name~) => {
        let slot = agg_slot[position]
        if slot >= 0 {
          let index = slot.to_int()
          final_items.push({
            bound: BColumn(slot, agg_types[index]),
            name: agg_names[index],
          })
        } else {
          let name = match as_name {
            Some(value) => value
            None => default_output_name(expr, position)
          }
          // A lifted `UNNEST(<aggregate>)` expands the placeholder column the aggregate node
          // produced; every other unnest is the written expression, rewritten against the
          // group-key bindings.
          let base = if unnest_agg[position].length() > 0 {
            match expr {
              Unnest(recursive~, max_depth~, ..) =>
                Unnest(
                  operand=Column(name=unnest_agg[position], qualifier=None),
                  recursive~,
                  max_depth~,
                )
              _ =>
                raise EngineError::Internal(
                  message="a lifted unnest item did not carry an unnest expression",
                )
            }
          } else {
            substitute_unnest_columns(expr, bindings)
          }
          final_items.push({ bound: bind_expr(agg_schema, base), name, })
        }
      }
    }
    position = position + 1
  }
  PUnnest(aggregated_plan, final_items)
}

///|
/// A planned set operation plus the output names each branch produced.
///
/// The names are kept because DuckDB resolves a bare ORDER BY name against the output of
/// either branch: `SELECT a AS k ... UNION SELECT a AS l ... ORDER BY l` sorts by the first
/// output column even though the combined output is named `k`.
priv struct SetOpPlan {
  plan : LogicalPlan
  branch_names : Array[Array[String]]
}

///|
/// Fold `UNION` / `UNION ALL` terms onto the first body, left to right.
fn plan_set_ops(
  db : Database,
  stmt : SelectStmt,
  left : LogicalPlan,
) -> SetOpPlan raise EngineError {
  let mut plan = left
  let branch_names : Array[Array[String]] = [plan_output_names(plan)]
  let width = branch_names[0].length()
  for op in stmt.set_ops {
    check_active_cancel()
    // The right operand may itself be a compound: INTERSECT binds tighter, so `a UNION b
    // INTERSECT c` arrives with c inside the right operand's own `set_ops`. Planning the
    // operand through the same entry point folds that chain; planning its body alone would
    // silently drop it and answer `a UNION b`.
    let right = plan_resolved_select(db, op.query)
    let right_names = plan_output_names(right)
    if right_names.length() != width {
      raise EngineError::Binder(
        message="set operation branches return different numbers of columns: " +
          width.to_string() +
          " and " +
          right_names.length().to_string(),
      )
    }
    // Unify here, not during execution, so an incompatible pair is reported before any row is
    // read. The same function runs again when the result's types are needed.
    let left_types = plan_output_types(plan)
    let right_types = plan_output_types(right)
    for c = 0; c < width; c = c + 1 {
      ignore(unify_setop_type(left_types[c], right_types[c]))
    }
    branch_names.push(right_names)
    plan = PSetOp(plan, right, op.kind)
  }
  { plan, branch_names, }
}

///|
/// Bind the ORDER BY of a set operation against its combined output.
///
/// Three resolutions are possible, matching DuckDB: a bare name from either branch's output, a
/// positional reference, or an expression over the output columns. An expression that does not
/// bind there but that a branch projects is replaced by that output column -- DuckDB sorts by
/// the output value, not by recomputing the expression per row. Anything else is refused by
/// name rather than sorted by a guessed key.
fn bind_set_op_sort_keys(
  stmt : SelectStmt,
  order_by : Array[OrderKey],
  branch_names : Array[Array[String]],
  schema : Schema,
) -> Array[PlanSortKey] raise EngineError {
  let keys : Array[PlanSortKey] = []
  for key in order_by {
    let bound = match key.expr {
      Literal(value=Scalar::Int(position), ..) => {
        let index = position.to_int() - 1
        if index < 0 || index >= schema.types.length() {
          raise EngineError::Binder(message="ORDER BY position is out of range")
        }
        BColumn(index, schema.types[index])
      }
      // A bare string literal is a column name here, for the same reason as in
      // `bind_sort_keys`: the literal ORDER BY rule is applied before the keys get here.
      Literal(value=Scalar::String(name), ..) =>
        match set_op_column_index(branch_names, name) {
          Some(index) => BColumn(index, schema.types[index])
          None =>
            raise EngineError::Binder(
              message="ORDER BY names column '" +
                name +
                "', which is not in the set operation's output",
            )
        }
      Column(name~, qualifier~) =>
        match qualifier {
          Some(_) =>
            raise EngineError::NotSupported(
              feature="ORDER BY with a table qualifier after a set operation",
              detail="the combined result has no table name",
            )
          None =>
            match set_op_column_index(branch_names, name) {
              Some(index) => BColumn(index, schema.types[index])
              None =>
                raise EngineError::Binder(
                  message="ORDER BY names column '" +
                    name +
                    "', which is not in the set operation's output",
                )
            }
        }
      other =>
        match (Some(bind_expr(schema, other)) catch { _ => None }) {
          Some(value) => value
          None =>
            match set_op_projection_index(stmt, other) {
              Some(index) => BColumn(index, schema.types[index])
              None =>
                raise EngineError::Binder(
                  message="ORDER BY expression is not in the set operation's output and no " +
                    "branch projects it",
                )
            }
        }
    }
    let bound = default_collation_bound(Some(key.expr), bound)
    keys.push({
      bound,
      descending: key.descending,
      nulls_first: match key.nulls_first {
        Some(value) => value
        None => false
      },
    })
  }
  keys
}

///|
/// Expand `ORDER BY ALL` into one positional key per output column.
///
/// Positional keys rather than column references: the expansion happens after binding, and a
/// positional key reaches the existing sort binder exactly like `ORDER BY 1, 2, ...`, so there is
/// one ordering rule instead of a second one for ALL.
fn expand_order_all(
  types : Array[LogicalType],
  all : OrderAll,
) -> Array[OrderKey] {
  let keys : Array[OrderKey] = []
  for i = 0; i < types.length(); i = i + 1 {
    keys.push({
      expr: Literal(
        value=Scalar::Int(i.to_int64() + 1L),
        logical_type=LogicalType::Integer,
      ),
      descending: all.descending,
      nulls_first: all.nulls_first,
    })
  }
  keys
}

///|
/// The output index a bare ORDER BY name refers to, searching the left branch first.
fn set_op_column_index(
  branch_names : Array[Array[String]],
  name : String,
) -> Int32? {
  let target = name.to_lower()
  for names in branch_names {
    for i = 0; i < names.length(); i = i + 1 {
      if names[i].to_lower() == target {
        return Some(i)
      }
    }
  }
  None
}

///|
/// The output index of the branch projection that is the same expression as `expr`.
fn set_op_projection_index(stmt : SelectStmt, expr : Expr) -> Int32? {
  match projection_index_in_items(stmt.items, expr) {
    Some(index) => Some(index)
    None => {
      for op in stmt.set_ops {
        match projection_index_in_items(op.query.items, expr) {
          Some(index) => return Some(index)
          None => ()
        }
      }
      None
    }
  }
}

///|
fn projection_index_in_items(items : Array[SelectItem], expr : Expr) -> Int32? {
  let mut index = 0
  for item in items {
    match item {
      Item(expr=target, ..) =>
        if exprs_equivalent(target, expr) {
          return Some(index)
        }
      Star | StarExpr(..) => ()
    }
    index = index + 1
  }
  None
}

///|
/// The column names a plan node produces, known without executing it.
fn plan_output_names(plan : LogicalPlan) -> Array[String] raise EngineError {
  match plan {
    PScan(source) => source.names()
    PFilter(input, _) => plan_output_names(input)
    PProject(_, items) => items.map(fn(item) { item.name })
    PUnnest(_, items) => items.map(fn(item) { item.name })
    // Deduplication removes rows, never columns.
    PDistinct(input) => plan_output_names(input)
    PAggregate(_, items, _) => {
      let names : Array[String] = []
      let mut position = 0
      for item in items {
        match item {
          Star | StarExpr(..) =>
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
    PWindow(input, specs) => {
      let names = plan_output_names(input)
      for i = 0; i < specs.length(); i = i + 1 {
        names.push(window_placeholder(i))
      }
      names
    }
    PSort(input, _) => plan_output_names(input)
    PLimit(input, _, _) => plan_output_names(input)
    PLimitPercent(input, _, _) => plan_output_names(input)
    // The combined output is named by the LEFT branch, as DuckDB does. The right branch's
    // names still resolve in ORDER BY; `bind_set_op_sort_keys` carries them separately.
    PSetOp(left, _, _) => plan_output_names(left)
    PJoin(_, _, spec) => spec.output_names
  }
}

///|
/// The column types a plan node produces, decided at planning time.
fn plan_output_types(
  plan : LogicalPlan,
) -> Array[LogicalType] raise EngineError {
  match plan {
    PScan(source) => source.types()
    PFilter(input, _) => plan_output_types(input)
    PProject(_, items) => items.map(fn(item) { item.bound.bound_type() })
    // An unnested item's bound type is its ELEMENT type, which is exactly the type of one
    // expanded row, so the plan's schema needs no special case here.
    PUnnest(_, items) => items.map(fn(item) { item.bound.bound_type() })
    PDistinct(input) => plan_output_types(input)
    PAggregate(input, items, _) => {
      let schema : Schema = {
        names: plan_output_names(input),
        types: plan_output_types(input),
        origins: None,
        collations: None,
      }
      let types : Array[LogicalType] = []
      for item in items {
        match item {
          Star | StarExpr(..) =>
            raise EngineError::NotSupported(
              feature="SELECT * with GROUP BY",
              detail="list the grouped columns explicitly in P2",
            )
          Item(expr~, ..) => types.push(bind_expr(schema, expr).bound_type())
        }
      }
      types
    }
    PWindow(input, specs) => {
      let types = plan_output_types(input)
      for spec in specs {
        types.push(spec.out_type)
      }
      types
    }
    PSort(input, _) => plan_output_types(input)
    PLimit(input, _, _) => plan_output_types(input)
    PLimitPercent(input, _, _) => plan_output_types(input)
    PSetOp(left, right, _) => {
      let left_types = plan_output_types(left)
      let right_types = plan_output_types(right)
      let types : Array[LogicalType] = []
      for c = 0; c < left_types.length(); c = c + 1 {
        types.push(unify_setop_type(left_types[c], right_types[c]))
      }
      types
    }
    PJoin(_, _, spec) => spec.output_types
  }
}

///|
/// Execute a logical plan.
///
/// The plan is the only thing this walks; it never touches the AST. Every expression arrives
/// already bound, so nothing here resolves a name or infers a type.

///|
/// Execute a logical plan by lowering it to a physical plan first.
///
/// Kept as the entry point tests and callers use, but it no longer interprets the logical
/// tree directly: lowering is where an optimizer will later rewrite the plan, and keeping one
/// path means there is no second implementation to drift.
fn execute_plan(plan : LogicalPlan) -> Relation raise EngineError {
  check_active_cancel()
  execute_physical(compile_physical(plan))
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
) -> Array[PlanSortKey]? raise EngineError {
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
      // A bare string literal is a column NAME here, not a constant. The non-integer-literal
      // rule (`order_by_keys_without_non_integer_literals`; oracle-checked: DuckDB reports
      // "ORDER BY non-integer literal has no effect", it does not look for a column) removes
      // such keys before they reach this binder, so a literal that arrives here comes from an
      // internal caller; refusing an unknown name is still better than sorting by a constant.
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
    // The session's default collation makes the sort compare the normalised text, exactly as a
    // written `COLLATE` on the key does; the explicit form is already rewritten by the caller.
    let bound = default_collation_bound(Some(key.expr), bound)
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

///|
/// Row indices whose predicate is exactly TRUE.
///
/// The predicate column has just been computed in typed form; reading it back through
/// `value_at` builds a `Scalar` per row for a boolean that is already a bit in a
/// `FixedArray[Bool]`. That is the same boxing this work removed from the evaluator, one step
/// later, and it was most of what remained of the filter's cost.
fn keep_true_rows(mask : Column) -> Array[Int32] raise EngineError {
  let keep : Array[Int32] = []
  match mask.kind {
    Flat(ColumnData::Bool(values)) =>
      for i = 0; i < mask.row_count(); i = i + 1 {
        // NULL is not TRUE: only an exactly-true row survives WHERE.
        if i % cancel_check_interval == 0 {
          check_active_cancel()
        }
        if mask.validity.is_valid(mask.offset + i) && values[mask.offset + i] {
          keep.push(i)
        }
      }
    _ =>
      for i = 0; i < mask.row_count(); i = i + 1 {
        if i % cancel_check_interval == 0 {
          check_active_cancel()
        }
        match mask.value_at(i) {
          Bool(true) => keep.push(i)
          _ => ()
        }
      }
  }
  keep
}

///|
/// Resolve the FROM clause into something a plan can read.
///
/// A table stays a table: only its name and schema are consulted here, so no rows are read until
/// an operator asks for them. `VALUES` is not stored anywhere, so it is materialised as before.
fn build_plan_source(
  db : Database,
  from : FromSource?,
) -> (PlanSource, Array[String]) raise EngineError {
  check_active_cancel()
  // The second value is the per-column source qualifier the star expansion needs: one entry per
  // column of the source, holding the alias (or table name) the column came from. It is returned
  // beside the source because only the FROM clause knows it, and the two must stay the same
  // width: a star filter over one source cannot be answered from the names alone.
  match from {
    // A SELECT without FROM has no column that a qualifier could name.
    None => (SourceRelation(Relation::unit(1)), [])
    Some(TableRef(name~, path~, as_name~)) =>
      match resolve_table_target_parts(db, path, name) {
        LocalTable(table) =>
          (
            SourceTable(table),
            star_origins_for_table(table, as_name, table.name),
          )
        LocalView(view) => {
          let relation = view_relation(db, view)
          let qualifier = match as_name {
            Some(alias_name) => alias_name
            None => view.name
          }
          (
            SourceRelation(relation),
            star_origins_for_width(relation.names.length(), Some(qualifier)),
          )
        }
        External(ext) =>
          (
            SourceExternal(ext, ScanPushdown::empty()),
            star_origins_for_external(ext, as_name),
          )
      }
    Some(ValuesRef(rows~, column_names~, as_name~)) => {
      let relation = eval_values(rows, column_names)
      (
        SourceRelation(relation),
        star_origins_for_width(relation.names.length(), as_name),
      )
    }
    // The range's schema is known without generating a row, which is what lets an empty range
    // bind its column and what makes a generated source cheaper than a VALUES desugaring.
    Some(RangeRef(start~, step~, count~, value_type~, as_name~, column_names~)) =>
      (
        SourceRange({
          start,
          step,
          count,
          value_type,
          name: range_column_name(as_name, column_names),
          base: "range",
        }),
        star_origins_for_width(1, as_name),
      )
    // `generate_series` is the INCLUSIVE sibling of `range`, and DuckDB folds it into the same
    // count-and-stream shape: the parser computed the inclusive row count, and the scan
    // generates only the prefix the consumer asks for. The default column name differs
    // (`generate_series`), which is why the AST keeps the two nodes apart.
    Some(GenerateSeriesRef(start~, step~, count~, as_name~, column_names~)) =>
      (
        SourceRange({
          start,
          step,
          count,
          value_type: BigInt,
          name: table_fn_column_name("generate_series", as_name, column_names),
          base: "generate_series",
        }),
        star_origins_for_width(1, as_name),
      )
    // A table function with a row producer. The relation is built here, from the call and the
    // catalog, so the rest of the plan reads it like any other materialised source; a function
    // without an exact definition is refused by name inside `table_fn_relation`.
    Some(TableFnRef(name~, args~, named~, as_name~, column_names~)) => {
      let relation = table_fn_relation(
        db,
        name,
        args,
        named,
        as_name,
        column_names,
        // `FROM query(...)` executes its text HERE, through this route's own plan entry, so the
        // plan path and the AST-walking reference path each execute the text with their own
        // executor and stay independent witnesses for it.
        run=fn(query) raise EngineError { execute_plan(plan_select(db, query)) },
      )
      (
        SourceRelation(relation),
        star_origins_for_width(relation.names.length(), as_name),
      )
    }
    // A derived table is computed once, here, and the rest of the plan reads it like any other
    // materialised relation. It cannot be correlated: the inner query is planned against its own
    // FROM clause only, so an outer column is an unknown column rather than an error discovered
    // per row.
    Some(SubqueryRef(query~, as_name~, column_names~)) => {
      let relation = derived_relation(
        execute_plan(plan_select(db, query)),
        as_name,
        column_names,
      )
      (
        SourceRelation(relation),
        star_origins_for_width(relation.names.length(), as_name),
      )
    }
    // `FROM (DESCRIBE <query>)`: the source is the query's SCHEMA. Planning the inner query
    // decides its output names and types without evaluating them, which is what DESCRIBE
    // answers; the six VARCHAR rows are built from that schema alone.
    Some(DescribeRef(query~, as_name~, column_names~)) => {
      let inner = plan_select(db, query)
      let relation = derived_relation(
        describe_relation(plan_output_names(inner), plan_output_types(inner)),
        as_name,
        column_names,
      )
      (
        SourceRelation(relation),
        star_origins_for_width(relation.names.length(), as_name),
      )
    }
    // `FROM (SUMMARIZE <query>)`: the statistics relation is computed from the inner query's
    // VALUES, so the query is executed here, exactly as the recursive-CTE source already is.
    Some(SummarizeRef(query~, as_name~, column_names~)) => {
      let relation = summarize_relation(execute_plan(plan_select(db, query)))
      let relation = derived_relation(relation, as_name, column_names)
      (
        SourceRelation(relation),
        star_origins_for_width(relation.names.length(), as_name),
      )
    }
    // `WITH RECURSIVE`: the fixpoint, materialised here, with the recursive term planned and
    // executed once per iteration against the working table.
    Some(
      RecursiveCteRef(
        name~,
        columns~,
        seed~,
        step~,
        all~,
        as_name~,
        column_names~,
      ),
    ) => {
      let relation = run_recursive_cte(db, name, columns, seed, step, all, fn(
        query,
      ) raise EngineError {
        execute_plan(plan_select(db, query))
      })
      let relation = derived_relation(relation, as_name, column_names)
      (
        SourceRelation(relation),
        star_origins_for_width(relation.names.length(), as_name),
      )
    }
    Some(RecursiveStepRef(name~, as_name~, column_names~)) => {
      let relation = derived_relation(
        recursive_working_relation(db, name),
        as_name,
        column_names,
      )
      (
        SourceRelation(relation),
        star_origins_for_width(relation.names.length(), as_name),
      )
    }
    // `FROM a, b` is a CROSS JOIN. Each item is built as its own source and then materialised;
    // the product's row count is checked from the SOURCE SCHEMAS first, so a join that is too
    // large is refused before any item has been read. The cross product is not streamed even
    // when the sources are tables, because every output row depends on two input rows.
    //
    // An `UNNEST` whose argument reads a column of an earlier item is DuckDB's implicit LATERAL:
    // it is read once per row of the items to its left, so the items cannot be built
    // independently. That shape is folded left to right by `cross_with_lateral_unnest`, which
    // shares its row rule with the reference path; every other comma list keeps the product
    // below, whose guard runs against the schemas before anything is read.
    Some(CrossRef(items~)) =>
      if from_items_need_lateral_unnest(items) {
        let (relation, origins) = cross_with_lateral_unnest(items, fn(
          item,
        ) raise EngineError {
          let (source, item_origins) = build_plan_source(db, Some(item))
          (materialise_source(source, 2147483647), item_origins)
        })
        (SourceRelation(relation), origins)
      } else {
        let built = items.map(fn(item) raise EngineError {
          build_plan_source(db, Some(item))
        })
        let sources : Array[PlanSource] = []
        let origins : Array[String] = []
        for pair in built {
          let (source, source_origins) = pair
          sources.push(source)
          for origin in source_origins {
            origins.push(origin)
          }
        }
        ignore(
          cross_join_row_count(sources.map(fn(source) { source.row_count() })),
        )
        (
          SourceRelation(
            cross_relations(
              sources.map(fn(source) raise EngineError {
                materialise_source(source, 2147483647)
              }),
            ),
          ),
          origins,
        )
      }
    // An explicit join chain. Each clause's right-hand source is built and materialised exactly
    // like a comma item, and the chain is folded left to right, so a three-way join is
    // \`(a JOIN b) JOIN c\` by construction. The row rules and the output schema live in
    // \`join_relations\`, which the reference path calls too: one implementation, not two.
    Some(JoinRef(base~, clauses~)) => {
      let (base_source, base_origins) = build_plan_source(db, Some(base))
      let mut relation = materialise_source(base_source, 2147483647)
      let mut origins = base_origins
      for clause in clauses {
        let (right_source, right_origins) = build_plan_source(
          db,
          Some(clause.right),
        )
        let right = materialise_source(right_source, 2147483647)
        let (joined, joined_origins) = join_relations(
          clause.kind,
          clause.natural,
          clause.using_columns,
          clause.condition,
          relation,
          origins,
          right,
          right_origins,
        )
        relation = joined
        origins = joined_origins
      }
      (SourceRelation(relation), origins)
    }
  }
}

///|
/// The per-column qualifier list of a table source: the alias when one was written, otherwise
/// the table name. The hidden row identity counts as a column of the scan, so it gets the same
/// qualifier and the widths stay equal.
fn star_origins_for_table(
  table : Table,
  as_name : String?,
  name : String,
) -> Array[String] {
  let qualifier = match as_name {
    Some(value) => value
    None => name
  }
  star_origins_for_width(table.columns.length() + 1, Some(qualifier))
}

///|
/// The per-column qualifier list of an external table source.
fn star_origins_for_external(
  ext : ExternalTable,
  as_name : String?,
) -> Array[String] {
  let qualifier = match as_name {
    Some(value) => value
    None => ext.name
  }
  star_origins_for_width(ext.columns.length(), Some(qualifier))
}

///|
/// `width` copies of a source's qualifier. An unaliased source has no qualifier to report, so its
/// columns carry the empty string and only a bare star or an unqualified name can reach them.
fn star_origins_for_width(width : Int32, qualifier : String?) -> Array[String] {
  let name = match qualifier {
    Some(value) => value
    None => ""
  }
  Array::makei(width, fn(_) { name })
}

///|
/// Rename a materialised derived relation to the names its alias declares.
///
/// The parser cannot check the column-alias count: the inner query's width is only known once it
/// has been planned. Refusing a mismatch here keeps `t(a, b)` from being accepted against a
/// one-column query and then silently mislabelling it.
fn derived_relation(
  inner : Relation,
  as_name : String?,
  column_names : Array[String],
) -> Relation raise EngineError {
  let width = inner.names.length()
  let names = if column_names.length() == 0 {
    inner.names
  } else if column_names.length() == width {
    column_names
  } else {
    let named = match as_name {
      Some(name) => " '" + name + "'"
      None => ""
    }
    raise EngineError::Binder(
      message="derived table" +
        named +
        " declares " +
        column_names.length().to_string() +
        " column names but its query returns " +
        width.to_string() +
        " columns",
    )
  }
  {
    names,
    types: inner.types,
    columns: inner.columns,
    row_count: inner.row_count,
  }
}

///|
/// The identity of a view expansion, for the self-reference check.
fn view_expansion_key(view : View) -> String {
  // The schema layer is part of the key: a main view and a TEMP view may share a name, and only
  // expanding the SAME object again is a cycle.
  (if view.temp { "temp:" } else { "main:" }) + view.name.to_lower()
}

///|
/// Mark a view as being expanded, refusing a view that (transitively) names itself.
///
/// Measured on 2.0.1: CREATE OR REPLACE VIEW v AS SELECT ... FROM v is ACCEPTED (the body binds
/// against the previous definition) and the next reference raises a Binder error, "infinite
/// recursion detected: attempting to recursively bind view". A view is expanded inline here, so
/// without this check that reference would exhaust the stack with no error at all.
fn begin_view_expansion(db : Database, view : View) -> Unit raise EngineError {
  let key = view_expansion_key(view)
  if db.expanding_views.contains(key) {
    raise EngineError::Binder(
      message="infinite recursion detected: attempting to recursively bind view '" +
        view.name +
        "'",
    )
  }
  db.expanding_views.push(key)
}

///|
/// Drop the innermost expansion. Called on both the success and the failure path, so one refused
/// statement cannot leave the catalog looking like it is still inside that view.
fn end_view_expansion(db : Database) -> Unit {
  ignore(db.expanding_views.pop())
}

///|
/// Execute a view's stored query and apply the column aliases its CREATE wrote.
///
/// Nothing is cached. DuckDB re-binds a view on every reference: measured on 2.0.1, dropping the
/// base table turns the reference into a Catalog error and re-creating it with an extra column
/// makes that column appear in the view's SELECT *. Executing the stored query here is that rule,
/// not a shortcut.
fn view_relation(db : Database, view : View) -> Relation raise EngineError {
  begin_view_expansion(db, view)
  // The expansion must be popped on the failure path too, or one refused statement would leave
  // the catalog looking like it is still inside this view.
  errdefer end_view_expansion(db)
  let relation = execute_plan(plan_select(db, view.query))
  end_view_expansion(db)
  apply_view_column_names(relation, view.columns)
}

///|
/// Apply a view's CREATE column aliases to a materialised reference.
///
/// DuckDB allows FEWER aliases than the query has columns (measured on 2.0.1,
/// CREATE VIEW vc2(x) AS SELECT a, b FROM ct reports columns x and b) and refuses more
/// (Binder error "More VIEW aliases than columns in query result"). The rule is therefore a
/// positional prefix, not the derived table's exact-width rename.
fn apply_view_column_names(
  relation : Relation,
  columns : Array[String],
) -> Relation raise EngineError {
  if columns.length() > relation.names.length() {
    raise EngineError::Binder(
      message="More VIEW aliases than columns in query result",
    )
  }
  if columns.length() == 0 {
    return relation
  }
  let names = relation.names.copy()
  for i = 0; i < columns.length(); i = i + 1 {
    names[i] = columns[i]
  }
  {
    names,
    types: relation.types,
    columns: relation.columns,
    row_count: relation.row_count,
  }
}

///|
/// Materialise the first `limit` rows of a source.
///
/// This is what makes a LIMIT cheap: only the rows the caller asked for are transposed, instead
/// of every row of the table.
fn materialise_source(
  source : PlanSource,
  limit : Int32,
) -> Relation raise EngineError {
  check_active_cancel()
  match source {
    SourceRelation(relation) =>
      if relation.row_count > limit {
        {
          names: relation.names,
          types: relation.types,
          columns: relation.columns.map(fn(column) { column.slice(0, limit) }),
          row_count: limit,
        }
      } else {
        relation
      }
    SourceTable(table) => {
      let total = table.row_count()
      let count = if limit < total { limit } else { total }
      table.scan_slice(0, count)
    }
    // Only the requested prefix is generated: a LIMIT asks for `limit` rows and this stops
    // there. `range_relation` refuses when the whole range is asked for above its bound.
    SourceRange(source) => {
      let count = if limit < source.count { limit } else { source.count }
      range_relation({
        start: source.start,
        step: source.step,
        count,
        value_type: source.value_type,
        name: source.name,
        base: source.base,
      })
    }
    SourceExternal(ext, pushdown) => {
      if limit <= 0 {
        let names = projected_external_names(ext, pushdown)
        let types = projected_external_types(ext, pushdown)
        return {
          names,
          types,
          columns: types.map(fn(t) { Column::nulls(t, 0) }),
          row_count: 0,
        }
      }
      notify_external_catalog_used(ext.catalog)
      let chunks = match (ext.scan)(pushdown) {
        Ok(chunks) => chunks
        Err(err) => raise err
      }
      let rel = external_chunks_to_relation(ext, pushdown, chunks)
      if rel.row_count > limit {
        {
          names: rel.names,
          types: rel.types,
          columns: rel.columns.map(fn(column) { column.slice(0, limit) }),
          row_count: limit,
        }
      } else {
        rel
      }
    }
  }
}

///|
/// The same expression with every table qualifier removed.
///
/// DuckDB resolves "j * 2" and "integer.j * 2" to the same column when the FROM source is
/// unambiguous, so ORDER BY has to compare them as one expression. The set-operation resolver
/// keeps qualifiers because it has a different job (choosing between branch outputs); this
/// helper is only for the single-source SELECT path.
fn expr_without_qualifiers(expr : Expr) -> Expr {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    UnpackStar(..) => expr
    Lambda(params~, body~) =>
      Lambda(params~, body=expr_without_qualifiers(body))
    Column(name~, ..) => Column(name~, qualifier=None)
    ExportState(expr~) => ExportState(expr=expr_without_qualifiers(expr))
    Unary(op~, operand~) => Unary(op~, operand=expr_without_qualifiers(operand))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=expr_without_qualifiers(left),
        right=expr_without_qualifiers(right),
      )
    Cast(expr~, target~) => Cast(expr=expr_without_qualifiers(expr), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=expr_without_qualifiers(expr), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=expr_without_qualifiers(expr), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=expr_without_qualifiers(expr),
        other=expr_without_qualifiers(other),
        negated~,
      )
    Call(name~, args~, named~) =>
      Call(
        name~,
        args=args.map(fn(arg) { expr_without_qualifiers(arg) }),
        named=named.map(fn(entry) {
          let (field_name, value) = entry
          (field_name, expr_without_qualifiers(value))
        }),
      )
    Case(conditions~, results~, else_~) =>
      Case(
        conditions=conditions.map(fn(condition) {
          expr_without_qualifiers(condition)
        }),
        results=results.map(fn(result) { expr_without_qualifiers(result) }),
        else_=match else_ {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
      )
    ListLiteral(elements~) =>
      ListLiteral(
        elements=elements.map(fn(element) { expr_without_qualifiers(element) }),
      )
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(fn(field) {
          let (name, value) = field
          (name, expr_without_qualifiers(value))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=expr_without_qualifiers(expr), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(operand=expr_without_qualifiers(operand), recursive~, max_depth~)
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) =>
      Aggregate(
        func~,
        arg=match arg {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        extra=match extra {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        distinct~,
        filter=match filter {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        order_by=order_by.map(fn(key) {
          {
            expr: expr_without_qualifiers(key.expr),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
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
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        extra=match extra {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        filter=match filter {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        partition_by=partition_by.map(fn(value) {
          expr_without_qualifiers(value)
        }),
        order_by=order_by.map(fn(key) {
          {
            expr: expr_without_qualifiers(key.expr),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
        }),
        aggregate_order_by=aggregate_order_by.map(fn(key) {
          {
            expr: expr_without_qualifiers(key.expr),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
        }),
        distinct~,
        frame~,
        offset=match offset {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        default_value=match default_value {
          Some(value) => Some(expr_without_qualifiers(value))
          None => None
        },
        window_ref~,
      )
    Literal(..) | SequenceCall(..) => expr
  }
}

///|
/// Whether two expressions are the same once qualifiers are ignored.
fn select_exprs_equivalent(left : Expr, right : Expr) -> Bool {
  exprs_equivalent(
    expr_without_qualifiers(left),
    expr_without_qualifiers(right),
  )
}

///|
/// Whether the expression references the unqualified column `name` anywhere.
fn expr_mentions_column(expr : Expr, name : String) -> Bool {
  let target = name.to_lower()
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => false
    InSubquery(..) => false
    ArraySubquery(..) => false
    UnpackStar(..) => false
    // A lambda body can capture an outer column, so a mention there is a mention here.
    Lambda(body~, ..) => expr_mentions_column(body, name)
    Column(name=column_name, qualifier=None) => column_name.to_lower() == target
    ExportState(expr~) => expr_mentions_column(expr, name)
    Unary(operand~, ..) => expr_mentions_column(operand, name)
    Binary(left~, right~, ..) =>
      expr_mentions_column(left, name) || expr_mentions_column(right, name)
    Cast(expr~, ..) | TryCast(expr~, ..) => expr_mentions_column(expr, name)
    IsNull(expr~, ..) => expr_mentions_column(expr, name)
    IsDistinct(expr~, other~, ..) =>
      expr_mentions_column(expr, name) || expr_mentions_column(other, name)
    Call(args~, named~, ..) =>
      args.iter().any(fn(arg) { expr_mentions_column(arg, name) }) ||
      named
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        expr_mentions_column(value, name)
      })
    Case(conditions~, results~, else_~) => {
      let in_else = match else_ {
        Some(value) => expr_mentions_column(value, name)
        None => false
      }
      conditions.iter().any(fn(value) { expr_mentions_column(value, name) }) ||
      results.iter().any(fn(value) { expr_mentions_column(value, name) }) ||
      in_else
    }
    ListLiteral(elements~) =>
      elements.iter().any(fn(element) { expr_mentions_column(element, name) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        expr_mentions_column(value, name)
      })
    FieldAccess(expr~, ..) => expr_mentions_column(expr, name)
    Unnest(operand~, ..) => expr_mentions_column(operand, name)
    Aggregate(arg~, extra~, order_by~, filter~, ..) => {
      let in_arg = match arg {
        Some(value) => expr_mentions_column(value, name)
        None => false
      }
      let in_extra = match extra {
        Some(value) => expr_mentions_column(value, name)
        None => false
      }
      let in_filter = match filter {
        Some(value) => expr_mentions_column(value, name)
        None => false
      }
      in_arg ||
      in_extra ||
      in_filter ||
      order_by.iter().any(fn(key) { expr_mentions_column(key.expr, name) })
    }
    Window(arg~, filter~, partition_by~, order_by~, ..) => {
      let in_arg = match arg {
        Some(value) => expr_mentions_column(value, name)
        None => false
      }
      let in_filter = match filter {
        Some(value) => expr_mentions_column(value, name)
        None => false
      }
      in_arg ||
      in_filter ||
      partition_by.iter().any(fn(value) { expr_mentions_column(value, name) }) ||
      order_by.iter().any(fn(key) { expr_mentions_column(key.expr, name) })
    }
    Literal(..) | Column(..) | SequenceCall(..) => false
  }
}

///|
/// Replace every unqualified reference to an earlier select-list alias with its expression.
///
/// DuckDB expands the alias instead of reading the projection's own output, so
/// "SELECT 1 AS a, a * 2" evaluates the literal again. The most recent definition wins:
/// "SELECT 1 AS a, 2 AS a, a + 1" is 3.
fn substitute_select_aliases(
  expr : Expr,
  aliases : Array[(String, Expr)],
) -> Expr {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    UnpackStar(..) => expr
    ExportState(expr~) =>
      ExportState(expr=substitute_select_aliases(expr, aliases))
    Lambda(params~, body~) =>
      Lambda(params~, body=substitute_select_aliases(body, aliases))
    Column(name~, qualifier=None) => {
      let target = name.to_lower()
      let mut i = aliases.length() - 1
      while i >= 0 {
        let (alias_name, alias_expr) = aliases[i]
        if alias_name.to_lower() == target {
          return alias_expr
        }
        i = i - 1
      }
      expr
    }
    Unary(op~, operand~) =>
      Unary(op~, operand=substitute_select_aliases(operand, aliases))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=substitute_select_aliases(left, aliases),
        right=substitute_select_aliases(right, aliases),
      )
    Cast(expr~, target~) =>
      Cast(expr=substitute_select_aliases(expr, aliases), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=substitute_select_aliases(expr, aliases), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=substitute_select_aliases(expr, aliases), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=substitute_select_aliases(expr, aliases),
        other=substitute_select_aliases(other, aliases),
        negated~,
      )
    Call(name~, args~, named~) =>
      Call(
        name~,
        args=args.map(fn(arg) { substitute_select_aliases(arg, aliases) }),
        named=named.map(fn(entry) {
          let (field_name, value) = entry
          (field_name, substitute_select_aliases(value, aliases))
        }),
      )
    Case(conditions~, results~, else_~) =>
      Case(
        conditions=conditions.map(fn(condition) {
          substitute_select_aliases(condition, aliases)
        }),
        results=results.map(fn(result) {
          substitute_select_aliases(result, aliases)
        }),
        else_=match else_ {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
      )
    ListLiteral(elements~) =>
      ListLiteral(
        elements=elements.map(fn(element) {
          substitute_select_aliases(element, aliases)
        }),
      )
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(fn(field) {
          let (name, value) = field
          (name, substitute_select_aliases(value, aliases))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=substitute_select_aliases(expr, aliases), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(
        operand=substitute_select_aliases(operand, aliases),
        recursive~,
        max_depth~,
      )
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) =>
      Aggregate(
        func~,
        arg=match arg {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        extra=match extra {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        distinct~,
        filter=match filter {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        order_by=order_by.map(fn(key) {
          {
            expr: substitute_select_aliases(key.expr, aliases),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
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
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        extra=match extra {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        filter=match filter {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        partition_by=partition_by.map(fn(value) {
          substitute_select_aliases(value, aliases)
        }),
        order_by=order_by.map(fn(key) {
          {
            expr: substitute_select_aliases(key.expr, aliases),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
        }),
        aggregate_order_by=aggregate_order_by.map(fn(key) {
          {
            expr: substitute_select_aliases(key.expr, aliases),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
        }),
        distinct~,
        frame~,
        offset=match offset {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        default_value=match default_value {
          Some(value) => Some(substitute_select_aliases(value, aliases))
          None => None
        },
        window_ref~,
      )
    Literal(..) | Column(..) | SequenceCall(..) => expr
  }
}

///|
/// Make each select-list alias visible to the expressions AFTER it, as DuckDB does.
///
/// The rewrite happens before binding, so the evaluator never reads a projection's own output.
/// An item may not reference its own alias when that name is already an earlier alias --
/// DuckDB rejects "SELECT 1 AS a, a + 1 AS a" -- but "SELECT a + 1 AS a FROM t" still reads
/// the input column, because no earlier alias shadows it.
fn has_visible_source_name(source_names : Array[String], name : String) -> Bool {
  let target = name.to_lower()
  for col in source_names {
    if !is_hidden_column(col) && col.to_lower() == target {
      return true
    }
  }
  false
}

///|
fn resolve_select_aliases(
  items : Array[SelectItem],
  source_names : Array[String],
) -> Array[SelectItem] raise EngineError {
  let aliases : Array[(String, Expr)] = []
  let resolved : Array[SelectItem] = []
  for item in items {
    match item {
      Star | StarExpr(..) => resolved.push(item)
      Item(expr~, as_name~) => {
        match as_name {
          Some(own_name) =>
            if !has_visible_source_name(source_names, own_name) &&
              aliases
              .iter()
              .any(fn(entry) {
                let (alias_name, _) = entry
                alias_name.to_lower() == own_name.to_lower()
              }) &&
              expr_mentions_column(expr, own_name) {
              raise EngineError::Binder(
                message="column '" +
                  own_name +
                  "' cannot be referenced before it is defined",
              )
            }
          None => ()
        }
        let rewritten = substitute_select_aliases(expr, aliases)
        resolved.push(Item(expr=rewritten, as_name~))
        match as_name {
          Some(own_name) =>
            if !has_visible_source_name(source_names, own_name) {
              aliases.push((own_name, rewritten))
            }
          None => ()
        }
      }
    }
  }
  resolved
}

///|
/// Whether an AST expression contains a volatile sequence call (`nextval` / `currval`).
fn expr_has_sequence(expr : Expr) -> Bool {
  match expr {
    SequenceCall(..) => true
    Call(name~, args~, named~) => {
      let lower = name.to_lower()
      if lower == "nextval" || lower == "currval" {
        return true
      }
      args.iter().any(expr_has_sequence) ||
      named.iter().any(fn(entry) { expr_has_sequence(entry.1) })
    }
    Unary(operand~, ..) => expr_has_sequence(operand)
    Binary(left~, right~, ..) =>
      expr_has_sequence(left) || expr_has_sequence(right)
    Cast(expr~, ..)
    | TryCast(expr~, ..)
    | IsNull(expr~, ..)
    | FieldAccess(expr~, ..)
    | ExportState(expr~) => expr_has_sequence(expr)
    IsDistinct(expr~, other~, ..) =>
      expr_has_sequence(expr) || expr_has_sequence(other)
    Case(conditions~, results~, else_~) =>
      conditions.iter().any(expr_has_sequence) ||
      results.iter().any(expr_has_sequence) ||
      (match else_ {
        Some(e) => expr_has_sequence(e)
        None => false
      })
    ListLiteral(elements~) => elements.iter().any(expr_has_sequence)
    StructLiteral(fields~) =>
      fields.iter().any(fn(field) { expr_has_sequence(field.1) })
    Lambda(body~, ..) => expr_has_sequence(body)
    Unnest(operand~, ..) => expr_has_sequence(operand)
    _ => false
  }
}

///|
/// Resolve select-list aliases referenced in WHERE when no FROM column has the same name.
fn resolve_where_aliases(
  predicate : Expr,
  items : Array[SelectItem],
  source_names : Array[String],
) -> Expr {
  let aliases : Array[(String, Expr)] = []
  for item in items {
    match item {
      Item(expr~, as_name=Some(name)) =>
        if !has_visible_source_name(source_names, name) &&
          !contains_aggregate(expr) &&
          !contains_window(expr) &&
          !contains_unnest(expr) &&
          !expr_has_sequence(expr) {
          aliases.push((name, expr))
        }
      _ => ()
    }
  }
  if aliases.length() == 0 {
    predicate
  } else {
    substitute_select_aliases(predicate, aliases)
  }
}

///|
/// Resolve `GROUP BY` items that name a select alias to the expression they stand for.
///
/// `SELECT b % 2 AS f ... GROUP BY f` is accepted by DuckDB: the group key may reference an
/// output alias, not only an input column. The aliases are resolved here, before binding, so the
/// aggregate still sees ordinary expressions and nothing downstream needs to know.
fn resolve_group_aliases(
  items : Array[SelectItem],
  group_by : Array[Expr],
  source_names : Array[String],
) -> Array[Expr] raise EngineError {
  let resolved : Array[Expr] = []
  for group in group_by {
    let replacement = match group {
      // A bare INTEGER in GROUP BY is a POSITION in the select list, like ORDER BY's. Measured on
      // 2.0.1: GROUP BY 1 groups by the first item, GROUP BY 0/2/-1 (for a one-item list) is
      // "GROUP BY term out of range - should be between 1 and 1", and GROUP BY 1.0 is NOT a
      // position -- it is a constant expression, which then makes an ungrouped column an error.
      // The sign is part of the position, not of a value, so -1 is the out-of-range position -1.
      Literal(value=Scalar::Int(position), ..) =>
        match group_position_item(items, position) {
          Some(item) => item
          None => group
        }
      Unary(op~, operand=Literal(value=Scalar::Int(position), ..)) =>
        if op == Negate || op == Plus {
          let signed = if op == Negate { -position } else { position }
          match group_position_item(items, signed) {
            Some(item) => item
            None => group
          }
        } else {
          group
        }
      Column(name~, qualifier~) => {
        let target = name.to_lower()
        // A name that also exists in the FROM source is that source column: SQL resolves
        // GROUP BY against the input scope first, and only an unmatched name may fall back to
        // a select-list alias. Without this check `SELECT i % 4 i ... GROUP BY i` grouped by
        // the ALIAS (i % 4), while DuckDB groups by the input i; the difference is visible in
        // flatten.test's nested_lists table.
        let mut from_source = false
        for source_name in source_names {
          if source_name.to_lower() == target {
            from_source = true
          }
        }
        let mut found : Expr? = None
        if !from_source {
          for item in items {
            match item {
              Item(expr~, as_name~) =>
                match as_name {
                  Some(output_name) =>
                    if found is None &&
                      output_name.to_lower() == target &&
                      qualifier is None {
                      found = Some(expr)
                    }
                  None => ()
                }
              Star | StarExpr(..) => ()
            }
          }
        }
        match found {
          Some(expr) => expr
          None => group
        }
      }
      _ => group
    }
    resolved.push(replacement)
  }
  resolved
}

///|
/// The select-list expression a positional GROUP BY term refers to, or `None` for an item that
/// has no expression of its own.
///
/// A position outside the list is DuckDB's rejection, not an empty group: the message names the
/// valid range, which is what makes a mistyped position actionable. A STAR item keeps the literal
/// term (returning `None`): the star is refused by name later, and substituting one of its
/// columns here would answer a different query before that refusal ran.
fn group_position_item(
  items : Array[SelectItem],
  position : Int64,
) -> Expr? raise EngineError {
  let count = items.length().to_int64()
  if position < 1L || position > count {
    raise EngineError::Binder(
      message="GROUP BY term out of range - should be between 1 and " +
        items.length().to_string(),
    )
  }
  match items[(position - 1L).to_int()] {
    Item(expr~, ..) => Some(expr)
    Star | StarExpr(..) => None
  }
}

///|
/// Rewrite an ORDER BY expression to the output column that holds the same expression.
///
/// DuckDB resolves an ORDER BY expression against the select list structurally, so
/// "SELECT b % 2 AS f ... ORDER BY b % 2" and "SELECT j * 2 ... GROUP BY j * 2 ORDER BY j * 2"
/// both sort by the projected value. Comparing expressions structurally -- ignoring the table
/// qualifier, because "integer.j" and "j" name the same column -- is what makes the second case
/// work and also stops the earlier name-based comparison from matching two DIFFERENT expressions
/// that both defaulted to the placeholder name "column1".
fn resolve_order_aliases(
  items : Array[SelectItem],
  order_by : Array[OrderKey],
) -> Array[OrderKey] {
  let resolved : Array[OrderKey] = []
  for key in order_by {
    let expr = match key.expr {
      Column(..) => key.expr
      other => {
        let mut found : Expr? = None
        let mut position = 0
        for item in items {
          match item {
            Item(expr~, as_name~) =>
              if found is None && select_exprs_equivalent(expr, other) {
                let output_name = match as_name {
                  Some(value) => value
                  // An unnamed item is named by the planner's positional placeholder, which
                  // is exactly the column name the projection publishes.
                  None => default_output_name(expr, position)
                }
                found = Some(Column(name=output_name, qualifier=None))
              }
            Star | StarExpr(..) => ()
          }
          position = position + 1
        }
        match found {
          Some(column) => column
          None => other
        }
      }
    }
    resolved.push({
      expr,
      descending: key.descending,
      nulls_first: key.nulls_first,
    })
  }
  resolved
}
