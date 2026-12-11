///|
/// A physical plan: how each logical operation is carried out.
///
/// The split exists because a logical plan says *what* and a physical plan says *how*, and only
/// the second can be rewritten without changing the answer. Today every node has exactly one
/// implementation, and the names say which one -- `HashAggregate`, `MergeSort` -- so a later
/// optimizer has something concrete to replace and so an EXPLAIN can tell the truth about what
/// ran rather than restating the query.
priv enum PhysicalPlan {
  /// Read a materialised source.
  PhysicalScan(PlanSource)
  /// Evaluate a predicate and gather the surviving rows.
  PhysicalFilter(PhysicalPlan, BoundExpr)
  /// Evaluate the select list.
  PhysicalProject(PhysicalPlan, Array[PlanItem])
  /// Evaluate the select list and expand every input row into one output row per unnested
  /// element. Its own node because it is the only operator here that changes cardinality
  /// upward, and because the expansion rule below is a body of code the projection does not
  /// share.
  PhysicalUnnest(PhysicalPlan, Array[PlanItem])
  /// Remove duplicate rows, keeping the first occurrence of each.
  ///
  /// A blocking operator: the first occurrence of a value can be confirmed only after every
  /// row has been seen. NULL equals NULL for duplicate elimination, matching DuckDB's grouping
  /// rule, and the rows themselves are compared exactly rather than through their display text.
  PhysicalDistinct(PhysicalPlan)
  /// Group with a hash table over the group keys.
  PhysicalHashAggregate(PhysicalPlan, Array[SelectItem], Array[Expr])
  /// Compute window columns over the whole input and append them.
  ///
  /// A blocking operator: a frame cannot be decided until the window's ordering is known, which
  /// needs every row. It appends columns rather than replacing them, so the projection above
  /// can read both the input's columns and the window results.
  PhysicalWindow(PhysicalPlan, Array[WindowSpec])
  /// Sort with a stable merge sort.
  PhysicalMergeSort(PhysicalPlan, Array[PlanSortKey])
  /// Bounded top-N sort (`ORDER BY ... LIMIT n [OFFSET m]`): keeps at most `limit + offset`
  /// row indices in a max-heap and gathers only the surviving `limit` rows.
  PhysicalTopN(PhysicalPlan, Array[PlanSortKey], Int32, Int32)
  /// OFFSET then LIMIT over sliced columns.
  PhysicalLimit(PhysicalPlan, Int32, Int32)
  /// OFFSET then a PERCENTAGE limit over sliced columns. See `PLimitPercent`.
  ///
  /// Not folded into `PhysicalLimit`: that operator's count is a constant, and the whole
  /// reason this one exists is that its count is `floor(input rows * percent / 100)`, which
  /// needs the input. It also cannot use the bounded-execution shortcut the constant form uses,
  /// because the percentage is of the TOTAL row count: truncating the input to a budget would
  /// take a percentage of the wrong number.
  PhysicalLimitPercent(PhysicalPlan, Double, Int32)
  /// `UNION` / `UNION ALL`: concatenate, removing duplicate rows for UNION.
  ///
  /// This is a blocking operator: it needs both inputs before it can emit the first row for
  /// UNION, because a later duplicate can invalidate an earlier one. UNION ALL could stream,
  /// but there is no streaming consumer here yet, so the two share one honest implementation.
  PhysicalSetOp(PhysicalPlan, PhysicalPlan, SetOpKind)
  /// Equi-join executed with right-build / left-probe hash table.
  PhysicalHashJoin(PhysicalPlan, PhysicalPlan, PlanJoinSpec)
  /// Non-equi, cross, or positional join executed via nested-loop / positional pairing.
  PhysicalNestedLoopJoin(PhysicalPlan, PhysicalPlan, PlanJoinSpec)
}

///|
/// The BOOLEAN column a WHERE predicate produces, evaluating a TOP-LEVEL `AND`/`OR` with
/// DuckDB's per-row short-circuit.
///
/// DuckDB's conjunction executor evaluates the left side, then evaluates the right side only
/// for the rows the left side has not decided. That is observable when the right side contains
/// an expression that can throw: the corpus's guard step
/// `WHERE g LIKE 'ke%' OR CAST(s AS STRUCT(...)) = ...` must answer the rows whose guard is
/// already TRUE without raising the cast's conversion error. The pending rows are gathered into
/// a sub-relation, the right side is evaluated on that sub-relation only, and the results are
/// combined with the ordinary three-valued tables -- so a value can never change; only work (and
/// an error the answer could not have depended on) is skipped.
fn eval_filter_predicate(
  rel : Relation,
  predicate : BoundExpr,
) -> Column raise EngineError {
  match predicate {
    BBinary(And, left, right, _) =>
      eval_filter_short_circuit(rel, left, right, false)
    BBinary(Or, left, right, _) =>
      eval_filter_short_circuit(rel, left, right, true)
    _ => eval_bound(rel, predicate)
  }
}

///|
fn eval_filter_short_circuit(
  rel : Relation,
  left_expr : BoundExpr,
  right_expr : BoundExpr,
  is_or : Bool,
) -> Column raise EngineError {
  check_active_cancel()
  let left = eval_bound(rel, left_expr)
  let decided : Array[Int32] = []
  let pending : Array[Int32] = []
  for i = 0; i < rel.row_count; i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    match left.value_at(i) {
      // TRUE decides an OR and FALSE decides an AND; NULL never decides.
      Bool(true) => if is_or { decided.push(i) } else { pending.push(i) }
      Bool(false) => if is_or { pending.push(i) } else { decided.push(i) }
      _ => pending.push(i)
    }
  }
  let values : Array[Scalar] = Array::make(rel.row_count, Scalar::Bool(is_or))
  if pending.length() > 0 {
    let columns : Array[Column] = rel.columns.map(fn(column) {
      column.gather(pending)
    })
    let sub : Relation = {
      names: rel.names,
      types: rel.types,
      columns,
      row_count: pending.length(),
    }
    let right = eval_bound(sub, right_expr)
    for i = 0; i < pending.length(); i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      let left_value = left.value_at(pending[i].to_int())
      let right_value = right.value_at(i)
      values[pending[i].to_int()] = if is_or {
        or_scalar(left_value, right_value)
      } else {
        and_scalar(left_value, right_value)
      }
    }
  }
  column_from_scalars(LogicalType::Boolean, values)
}

///|
/// Lower a logical plan to a physical one.
///
/// The mapping is one-to-one today and that is deliberate: introducing a split purely so it can
/// be filled in later is honest, whereas inventing alternative implementations before there is an
/// optimizer to choose between them would be decoration.
fn compile_physical(plan : LogicalPlan) -> PhysicalPlan raise EngineError {
  match plan {
    PScan(source) => PhysicalScan(source)
    PFilter(input, predicate) =>
      PhysicalFilter(compile_physical(input), predicate)
    PProject(input, items) => PhysicalProject(compile_physical(input), items)
    PUnnest(input, items) => PhysicalUnnest(compile_physical(input), items)
    PDistinct(input) => PhysicalDistinct(compile_physical(input))
    PAggregate(input, items, groups) =>
      PhysicalHashAggregate(compile_physical(input), items, groups)
    PWindow(input, specs) => PhysicalWindow(compile_physical(input), specs)
    PSort(input, keys) => PhysicalMergeSort(compile_physical(input), keys)
    PLimit(input, limit, offset) =>
      PhysicalLimit(compile_physical(input), limit, offset)
    PLimitPercent(input, percent, offset) =>
      PhysicalLimitPercent(compile_physical(input), percent, offset)
    PSetOp(left, right, kind) =>
      PhysicalSetOp(compile_physical(left), compile_physical(right), kind)
    PJoin(left, right, spec) =>
      if spec.is_hash_join {
        PhysicalHashJoin(compile_physical(left), compile_physical(right), spec)
      } else {
        PhysicalNestedLoopJoin(
          compile_physical(left),
          compile_physical(right),
          spec,
        )
      }
  }
}

///|
/// Executing a physical plan is the only place that touches data.
fn execute_physical_full(plan : PhysicalPlan) -> Relation raise EngineError {
  check_active_cancel()
  match plan {
    PhysicalScan(source) => materialise_source(source, 2147483647)
    PhysicalFilter(input, predicate) => {
      let rel = execute_physical_full(input)
      check_active_cancel()
      let keep = filter_rows(rel, predicate)
      {
        names: rel.names,
        types: rel.types,
        columns: rel.columns.map(fn(column) { column.gather(keep) }),
        row_count: keep.length(),
      }
    }
    PhysicalProject(input, items) => {
      let rel = execute_physical_full(input)
      let columns : Array[Column] = []
      let names : Array[String] = []
      let types : Array[LogicalType] = []
      for item in items {
        check_active_cancel()
        let column = varith_project(rel, item.bound)
        names.push(item.name)
        types.push(column.logical_type)
        columns.push(column)
      }
      { names, types, columns, row_count: rel.row_count, }
    }
    PhysicalUnnest(input, items) => {
      let rel = execute_physical_full(input)
      let expanded = execute_physical_unnest(rel, items)
      expanded
    }
    PhysicalDistinct(input) => dedupe_relation(execute_physical_full(input))
    PhysicalHashAggregate(input, items, groups) =>
      match counts_only_table(input, items, groups) {
        Some(row_count) =>
          // A zero-column relation carrying only the row count: `count(*)` needs nothing else,
          // and reusing the aggregate keeps naming and typing in one place.
          execute_aggregate(
            { names: [], types: [], columns: [], row_count, },
            items,
            groups,
          )
        None => execute_aggregate(execute_physical_full(input), items, groups)
      }
    PhysicalWindow(input, specs) =>
      with_window_columns(execute_physical_full(input), specs)
    PhysicalMergeSort(input, keys) => {
      let rel = execute_physical_full(input)
      let key_columns : Array[Column] = []
      let descending : Array[Bool] = []
      let nulls_first : Array[Bool] = []
      for key in keys {
        check_active_cancel()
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
    PhysicalTopN(input, keys, limit, offset) => {
      let rel = execute_physical_full(input)
      let key_columns : Array[Column] = []
      let descending : Array[Bool] = []
      let nulls_first : Array[Bool] = []
      for key in keys {
        check_active_cancel()
        key_columns.push(eval_bound(rel, key.bound))
        descending.push(key.descending)
        nulls_first.push(key.nulls_first)
      }
      let order = top_n_row_indices(
        rel.row_count,
        key_columns,
        descending,
        nulls_first,
        limit,
        offset,
      )
      {
        names: rel.names,
        types: rel.types,
        columns: rel.columns.map(fn(column) { column.gather(order) }),
        row_count: order.length(),
      }
    }
    PhysicalLimit(input, limit, offset) => {
      let rel = execute_physical_full(input)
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
    PhysicalLimitPercent(input, percent, offset) =>
      percent_limit_slice(execute_physical_full(input), percent, offset)
    PhysicalSetOp(left, right, kind) =>
      execute_set_op(
        kind,
        execute_physical_full(left),
        execute_physical_full(right),
      )
    PhysicalHashJoin(left, right, spec)
    | PhysicalNestedLoopJoin(left, right, spec) => {
      let left_rel = execute_physical_full(left)
      let right_rel = execute_physical_full(right)
      let (joined, _) = join_relations(
        spec.kind,
        spec.natural,
        spec.using_columns,
        spec.condition,
        left_rel,
        spec.left_origins,
        right_rel,
        spec.right_origins,
        prebound_cond=spec.bound_condition,
      )
      joined
    }
  }
}

///|
/// Expand each input row into one output row per unnested element.
///
/// The rules are DuckDB's, checked against 2.0.1 rather than inferred:
///
/// - with several `unnest` items in one select list the lists are ZIPPED within the row: the
///   LONGEST decides how many rows the input row becomes and a shorter list is padded with NULL,
///   so `unnest([1,2]), unnest([10,20,30])` is `1|10, 2|20, NULL|30`;
/// - a NULL or empty list contributes NO row when it is the only unnest item, and pads with NULL
///   when it is not;
/// - a plain item is repeated on every expanded row;
/// - lists are never zipped ACROSS input rows: `unnest(l)` over `([1,2]), ([3])` is three rows,
///   not two, which is why the expansion count is computed per input row.
///
/// `unnest` may sit anywhere inside a select-list expression, not only at an item's root:
/// DuckDB expands the row-producing call first and then applies the enclosing expression to
/// each expanded row, so `trim(unnest([' a ', 'b ']))` is `a, b` and `unnest([1,2]) + 1` is
/// `2, 3`. Every call in the item list is one occurrence in the shared expansion, which is what
/// makes `unnest([1,2]) + unnest([10,20])` zip (`11, 22`).
///
/// The mapping from output row to (input row, offset) is built first, so the expansion is one
/// pass. An item without a call is still evaluated over the INPUT and gathered, so a volatile
/// expression is not evaluated once per expanded row.
fn execute_physical_unnest(
  rel : Relation,
  items : Array[PlanItem],
) -> Relation raise EngineError {
  let input_width = rel.names.length()
  // The rewritten item expressions reference the expanded relation, which is the input columns
  // followed by one element column per occurrence. `split_bound_unnests` collects the
  // occurrences and writes those references in ONE traversal, so the index it writes and the
  // column built below cannot disagree.
  let collected : Array[(BoundExpr, Int32, LogicalType)] = []
  let rewritten : Array[BoundExpr] = []
  let plain : Array[Column?] = []
  // Whether any rewritten item reads an INPUT column. When none does, the input columns are
  // never consulted through the expanded relation and need not be gathered at all (the common
  // `SELECT unnest(x)` shape), so one shared NULL filler stands in for them.
  let reads_input : Array[Bool] = [false]
  for item in items {
    let before = collected.length()
    rewritten.push(
      split_bound_unnests(item.bound, input_width, collected, reads_input),
    )
    if collected.length() == before {
      // No call in this item: evaluate it over the INPUT rows and gather, so a volatile
      // expression keeps its per-input-row meaning instead of being re-evaluated per output row.
      plain.push(Some(eval_bound(rel, item.bound)))
    } else {
      plain.push(None)
    }
  }
  if collected.length() == 0 {
    // Only reachable when the walker skipped the call (an `unnest` in a lambda body belongs to
    // the higher-order call). Evaluating the items unchanged lets the evaluator refuse it by
    // name instead of this operator inventing an empty result.
    let names : Array[String] = []
    let types : Array[LogicalType] = []
    let columns : Array[Column] = []
    for i = 0; i < items.length(); i = i + 1 {
      let column = match plain[i] {
        Some(value) => value
        None => eval_bound(rel, items[i].bound)
      }
      names.push(items[i].name)
      types.push(column.logical_type)
      columns.push(column)
    }
    return { names, types, columns, row_count: rel.row_count, }
  }
  let occurrences : Array[UnnestOccurrence] = []
  for entry in collected {
    let (operand, depth, element_type) = entry
    occurrences.push({ column: eval_bound(rel, operand), depth, element_type, })
  }
  let map = unnest_row_map(occurrences, rel.row_count)
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let columns : Array[Column] = []
  let filler = Column::nulls(LogicalType::Integer, map.row_count)
  for c = 0; c < input_width; c = c + 1 {
    names.push(rel.names[c])
    types.push(rel.types[c])
    columns.push(
      if reads_input[0] {
        rel.columns[c].gather(map.source)
      } else {
        // Never read: every unnest operand was evaluated against the input before the expansion,
        // and no rewritten item names an input column.
        filler
      },
    )
  }
  for k = 0; k < occurrences.length(); k = k + 1 {
    names.push(grouped_internal_name("unnest_expr", k))
    types.push(occurrences[k].element_type)
    columns.push(unnest_occurrence_column(map, k, occurrences[k]))
  }
  let expanded : Relation = { names, types, columns, row_count: map.row_count, }
  let out_names : Array[String] = []
  let out_types : Array[LogicalType] = []
  let out_columns : Array[Column] = []
  for i = 0; i < items.length(); i = i + 1 {
    out_names.push(items[i].name)
    match plain[i] {
      Some(column) => {
        out_types.push(column.logical_type)
        out_columns.push(column.gather(map.source))
      }
      None => {
        let column = eval_bound(expanded, rewritten[i])
        out_types.push(column.logical_type)
        out_columns.push(column)
      }
    }
  }
  {
    names: out_names,
    types: out_types,
    columns: out_columns,
    row_count: map.row_count,
  }
}

///|
/// Replace every `unnest` in a bound expression with a reference to the element column the
/// unnest operator builds, collecting each call's operand in traversal order.
///
/// The replacement column is `base + the occurrence's position in `out``; a projection that
/// spans several items therefore indexes one flat array of occurrences.
fn split_bound_unnests(
  expr : BoundExpr,
  base : Int32,
  out : Array[(BoundExpr, Int32, LogicalType)],
  reads_input : Array[Bool],
) -> BoundExpr {
  match expr {
    BUnnest(operand, depth, element_type) => {
      let index = base + out.length()
      out.push((operand, depth, element_type))
      BColumn(index, element_type)
    }
    // `base` is the input's width, so a lower index names an input column the expanded relation
    // has to answer; a higher one names an element column this pass wrote.
    BColumn(index, _) => {
      if index < base {
        reads_input[0] = true
      }
      expr
    }
    // A lambda body is bound against the higher-order call's own extended schema, so its column
    // indices are not this relation's and an `unnest` there is refused by the binder before
    // execution. The columns it CAPTURES are `outer_indices`, which index this relation and
    // therefore must be real columns.
    BHigherOrderList(kind, list, params, body, outer_indices, initial, type_) => {
      if outer_indices.length() > 0 {
        reads_input[0] = true
      }
      BHigherOrderList(
        kind,
        split_bound_unnests(list, base, out, reads_input),
        params,
        body,
        outer_indices,
        match initial {
          Some(value) =>
            Some(split_bound_unnests(value, base, out, reads_input))
          None => None
        },
        type_,
      )
    }
    BLiteral(_, _) | BSequenceNext(_, _) | BSequenceCurrent(_, _) => expr
    BUnary(op, operand, type_) =>
      BUnary(op, split_bound_unnests(operand, base, out, reads_input), type_)
    BBinary(op, left, right, type_) =>
      BBinary(
        op,
        split_bound_unnests(left, base, out, reads_input),
        split_bound_unnests(right, base, out, reads_input),
        type_,
      )
    BCast(inner, type_) =>
      BCast(split_bound_unnests(inner, base, out, reads_input), type_)
    BTryCast(inner, type_) =>
      BTryCast(split_bound_unnests(inner, base, out, reads_input), type_)
    BTry(inner, type_) =>
      BTry(split_bound_unnests(inner, base, out, reads_input), type_)
    BIsNull(inner, negated) =>
      BIsNull(split_bound_unnests(inner, base, out, reads_input), negated)
    BIsDistinct(left, right, negated) =>
      BIsDistinct(
        split_bound_unnests(left, base, out, reads_input),
        split_bound_unnests(right, base, out, reads_input),
        negated,
      )
    BNullIf(left, right, type_) =>
      BNullIf(
        split_bound_unnests(left, base, out, reads_input),
        split_bound_unnests(right, base, out, reads_input),
        type_,
      )
    BCase(conditions, results, else_, type_) =>
      BCase(
        conditions.map(fn(condition) {
          split_bound_unnests(condition, base, out, reads_input)
        }),
        results.map(fn(result) {
          split_bound_unnests(result, base, out, reads_input)
        }),
        match else_ {
          Some(value) =>
            Some(split_bound_unnests(value, base, out, reads_input))
          None => None
        },
        type_,
      )
    BList(elements, type_) =>
      BList(
        elements.map(fn(element) {
          split_bound_unnests(element, base, out, reads_input)
        }),
        type_,
      )
    BStruct(fields, type_) =>
      BStruct(
        fields.map(fn(field) {
          let (name, value) = field
          (name, split_bound_unnests(value, base, out, reads_input))
        }),
        type_,
      )
    BStructInsert(inner, fields, type_) =>
      BStructInsert(
        split_bound_unnests(inner, base, out, reads_input),
        fields.map(fn(field) {
          let (name, value) = field
          (name, split_bound_unnests(value, base, out, reads_input))
        }),
        type_,
      )
    BStructField(inner, index, type_) =>
      BStructField(
        split_bound_unnests(inner, base, out, reads_input),
        index,
        type_,
      )
    BVariantField(inner, name, type_) =>
      BVariantField(
        split_bound_unnests(inner, base, out, reads_input),
        name,
        type_,
      )
    BCall(name, args, type_) =>
      BCall(
        name,
        args.map(fn(arg) { split_bound_unnests(arg, base, out, reads_input) }),
        type_,
      )
    BExportedAggregate(inner, type_) =>
      BExportedAggregate(
        split_bound_unnests(inner, base, out, reads_input),
        type_,
      )
    BFinalize(inner, type_) =>
      BFinalize(split_bound_unnests(inner, base, out, reads_input), type_)
    BCombine(left, right, type_) =>
      BCombine(
        split_bound_unnests(left, base, out, reads_input),
        split_bound_unnests(right, base, out, reads_input),
        type_,
      )
    BToAggregateState(inner, type_) =>
      BToAggregateState(
        split_bound_unnests(inner, base, out, reads_input),
        type_,
      )
    // An aggregate is executed by the aggregate operator, never per row; a call inside one
    // would be refused by that operator rather than expanded here.
    BAggregate(_, _, _, _, _, _) => expr
  }
}

///|
/// Execute a physical plan knowing that at most `budget` rows will be used.
///
/// Without this the scan materialises the whole table and a LIMIT above it saves nothing --
/// which is what three earlier attempts measured. The bound is threaded through the operators
/// that can honour it; a filter or a blocking operator needs its whole input and runs
/// unrestricted, which is a decision rather than an oversight.
fn execute_physical_bounded(
  plan : PhysicalPlan,
  budget : Int32,
) -> Relation raise EngineError {
  check_active_cancel()
  if budget <= 0 {
    return execute_physical_empty(plan)
  }
  match plan {
    PhysicalLimit(input, limit, offset) => {
      let wanted = if limit > 2147483647 - offset {
        2147483647
      } else {
        limit + offset
      }
      // STATS reports the statistics of its WHOLE input, so a budget-reduced input would answer
      // different numbers; the limit is still applied below, only the read is full.
      let rel = if plan_contains_statistics(input) {
        execute_physical_full(input)
      } else {
        execute_physical_bounded(input, wanted)
      }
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
    // A percentage limit reads the WHOLE input: its count is a percentage of the total, so a
    // budget-reduced input would take a percentage of a different number. The answer is exact,
    // which is what the caller needs; it simply does not get to skip rows.
    PhysicalLimitPercent(input, percent, offset) =>
      percent_limit_slice(execute_physical_full(input), percent, offset)
    PhysicalProject(input, items) => {
      let rel = if items_contain_statistics(items) {
        execute_physical_full(input)
      } else {
        execute_physical_bounded(input, budget)
      }
      let columns : Array[Column] = []
      let names : Array[String] = []
      let types : Array[LogicalType] = []
      for item in items {
        check_active_cancel()
        let column = if budget == 2147483647 {
          varith_project(rel, item.bound)
        } else {
          eval_bound(rel, item.bound)
        }
        names.push(item.name)
        types.push(column.logical_type)
        columns.push(column)
      }
      { names, types, columns, row_count: rel.row_count, }
    }
    PhysicalFilter(input, predicate) => {
      if predicate.contains_sequence() ||
        predicate.contains_statistics() ||
        plan_has_external_scan(input) {
        // The loop below re-reads overlapping prefixes as it grows the row budget. That is free
        // for a pure local predicate and wrong for a volatile one or an external scan callback:
        // `nextval` would advance more than once per row and `ExternalTable.scan` would be
        // invoked repeatedly. Read the whole input once instead.
        return execute_physical_full(plan)
      }
      // A filter cannot honour a row budget directly: it must read until it has found enough
      // matching rows, which is not known in advance. Read in batches and double until either
      // enough rows match or the input runs out. Re-reading overlaps on purpose -- the
      // alternative is a resumable scan, which is the next step, not this one.
      let mut read : Int32 = if budget < 1024 { budget } else { 1024 }
      let mut result : Relation? = None
      let filter = prepare_filter(predicate, arithmetic=budget == 2147483647)
      while result is None {
        check_active_cancel()
        let scanned = execute_physical_bounded(input, read)
        let keep = filter.select(scanned)
        let exhausted = scanned.row_count < read
        if keep.length() >= budget || exhausted {
          result = Some({
            names: scanned.names,
            types: scanned.types,
            columns: scanned.columns.map(fn(column) { column.gather(keep) }),
            row_count: keep.length(),
          })
        } else {
          read = if read > 1073741823 { 2147483647 } else { read * 2 }
        }
      }
      result.unwrap()
    }
    PhysicalScan(source) => materialise_source(source, budget)
    _ => execute_physical_full(plan)
  }
}

///|
/// The plan's schema with no rows, without reading any input.
fn execute_physical_empty(plan : PhysicalPlan) -> Relation raise EngineError {
  match plan {
    PhysicalLimit(input, _, _) => execute_physical_empty(input)
    PhysicalLimitPercent(input, _, _) => execute_physical_empty(input)
    PhysicalProject(input, items) => {
      ignore(execute_physical_empty(input))
      {
        names: items.map(fn(item) { item.name }),
        types: items.map(fn(item) { item.bound.bound_type() }),
        columns: items.map(fn(item) {
          Column::nulls(item.bound.bound_type(), 0)
        }),
        row_count: 0,
      }
    }
    PhysicalFilter(input, _) => execute_physical_empty(input)
    // An expanding projection has no rows to expand from an empty input, but it still knows
    // its schema, so the same shape `PhysicalProject` answers is right here too.
    PhysicalUnnest(input, items) => {
      ignore(execute_physical_empty(input))
      {
        names: items.map(fn(item) { item.name }),
        types: items.map(fn(item) { item.bound.bound_type() }),
        columns: items.map(fn(item) {
          Column::nulls(item.bound.bound_type(), 0)
        }),
        row_count: 0,
      }
    }
    PhysicalScan(source) => materialise_source(source, 0)
    PhysicalHashJoin(_, _, spec) | PhysicalNestedLoopJoin(_, _, spec) =>
      {
        names: spec.output_names,
        types: spec.output_types,
        columns: spec.output_types.map(fn(t) { Column::nulls(t, 0) }),
        row_count: 0,
      }
    _ => execute_physical_full(plan)
  }
}

///|
/// Execute a plan with no restriction on how much input it needs.
fn execute_physical(plan : PhysicalPlan) -> Relation raise EngineError {
  execute_physical_bounded(plan, 2147483647)
}

///|
/// Whether any projection item advances a sequence.
fn items_contain_sequence(items : Array[PlanItem]) -> Bool {
  for item in items {
    if item.bound.contains_sequence() {
      return true
    }
  }
  false
}

///|
/// Whether any plan item's bound expression contains STATS (see `contains_statistics`).
fn items_contain_statistics(items : Array[PlanItem]) -> Bool {
  for item in items {
    if item.bound.contains_statistics() {
      return true
    }
  }
  false
}

///|
/// Whether narrowing this plan would change a STATS value. Only row-wise operators pass a row
/// budget down, so the walk stops at a blocking node: it reads its whole input anyway.
fn plan_contains_statistics(plan : PhysicalPlan) -> Bool {
  match plan {
    PhysicalFilter(input, predicate) =>
      predicate.contains_statistics() || plan_contains_statistics(input)
    PhysicalProject(input, items) =>
      items_contain_statistics(items) || plan_contains_statistics(input)
    PhysicalLimit(input, _, _) => plan_contains_statistics(input)
    PhysicalLimitPercent(input, _, _) => plan_contains_statistics(input)
    _ => false
  }
}

///|
/// Whether any descendant scan node reads from an `ExternalTable`.
fn plan_has_external_scan(plan : PhysicalPlan) -> Bool {
  match plan {
    PhysicalScan(SourceExternal(_, _)) => true
    PhysicalScan(_) => false
    PhysicalFilter(input, _)
    | PhysicalProject(input, _)
    | PhysicalUnnest(input, _)
    | PhysicalDistinct(input)
    | PhysicalHashAggregate(input, _, _)
    | PhysicalWindow(input, _)
    | PhysicalMergeSort(input, _)
    | PhysicalTopN(input, _, _, _)
    | PhysicalLimit(input, _, _)
    | PhysicalLimitPercent(input, _, _) => plan_has_external_scan(input)
    PhysicalSetOp(left, right, _)
    | PhysicalHashJoin(left, right, _)
    | PhysicalNestedLoopJoin(left, right, _) =>
      plan_has_external_scan(left) || plan_has_external_scan(right)
  }
}

///|
/// Whether a bound expression evaluates purely to a constant (no columns, sequences, or row-ops).
fn is_pure_constant_bound(expr : BoundExpr) -> Bool {
  match expr {
    BColumn(_, _)
    | BSequenceNext(_, _)
    | BSequenceCurrent(_, _)
    | BUnnest(_, _, _)
    | BAggregate(_, _, _, _, _, _)
    | BHigherOrderList(_, _, _, _, _, _, _)
    | BExportedAggregate(_, _)
    | BFinalize(_, _)
    | BCombine(_, _, _)
    | BToAggregateState(_, _) => false
    BLiteral(_, _) => true
    BUnary(_, inner, _)
    | BCast(inner, _)
    | BTryCast(inner, _)
    | BTry(inner, _)
    | BIsNull(inner, _)
    | BStructField(inner, _, _)
    | BVariantField(inner, _, _) => is_pure_constant_bound(inner)
    BBinary(_, left, right, _)
    | BIsDistinct(left, right, _)
    | BNullIf(left, right, _) =>
      is_pure_constant_bound(left) && is_pure_constant_bound(right)
    BCase(conds, results, else_, _) =>
      conds.iter().all(is_pure_constant_bound) &&
      results.iter().all(is_pure_constant_bound) &&
      (match else_ {
        Some(e) => is_pure_constant_bound(e)
        None => true
      })
    BList(elements, _) => elements.iter().all(is_pure_constant_bound)
    BStruct(fields, _) =>
      fields
      .iter()
      .all(fn(pair) {
        let (_, v) = pair
        is_pure_constant_bound(v)
      })
    BStructInsert(base, fields, _) =>
      is_pure_constant_bound(base) &&
      fields
      .iter()
      .all(fn(pair) {
        let (_, v) = pair
        is_pure_constant_bound(v)
      })
    BCall(name, args, _) => {
      let lower = name.to_lower()
      lower != "random" &&
      lower != "uuid" &&
      lower != "gen_random_uuid" &&
      args.iter().all(is_pure_constant_bound)
    }
  }
}

///|
/// Whether casting from `from_ty` to `to_ty` preserves every numeric value losslessly (strictly
/// widening without narrowing or losing precision).
fn is_lossless_numeric_widening(
  from_ty : LogicalType,
  to_ty : LogicalType,
) -> Bool {
  match (from_ty, to_ty) {
    (TinyInt, SmallInt | Integer | BigInt | HugeInt | Double) => true
    (SmallInt, Integer | BigInt | HugeInt | Double) => true
    (Integer, BigInt | HugeInt | Double) => true
    (BigInt, HugeInt) => true
    (
      UTinyInt,
      USmallInt
      | UInteger
      | UBigInt
      | UHugeInt
      | SmallInt
      | Integer
      | BigInt
      | HugeInt
      | Double,
    ) => true
    (
      USmallInt,
      UInteger
      | UBigInt
      | UHugeInt
      | Integer
      | BigInt
      | HugeInt
      | Double,
    ) => true
    (UInteger, UBigInt | UHugeInt | BigInt | HugeInt | Double) => true
    (UBigInt, UHugeInt | HugeInt) => true
    (Float, Double) => true
    _ => false
  }
}

///|
fn binary_op_to_pushdown_op(op : BinaryOp) -> PushdownOp? {
  match op {
    Eq => Some(PushdownOp::Eq)
    NotEq => Some(PushdownOp::Neq)
    Lt => Some(PushdownOp::Lt)
    LtEq => Some(PushdownOp::Lte)
    Gt => Some(PushdownOp::Gt)
    GtEq => Some(PushdownOp::Gte)
    _ => None
  }
}

///|
fn flip_pushdown_op(op : PushdownOp) -> PushdownOp {
  match op {
    Eq => Eq
    Neq => Neq
    Lt => Gt
    Lte => Gte
    Gt => Lt
    Gte => Lte
  }
}

///|
/// Try extracting `Compare(col_idx, op, scalar)` when `col_side` is a table column (or lossless
/// widening of one) and `lit_side` is a non-null constant expression.
fn extract_compare_pushdown(
  col_side : BoundExpr,
  op : PushdownOp,
  lit_side : BoundExpr,
  ext : ExternalTable,
) -> PushdownFilter? {
  if !is_pure_constant_bound(lit_side) {
    return None
  }
  let raw_scalar = eval_bound(Relation::unit(1), lit_side).value_at(0) catch {
    _ => return None
  }
  if raw_scalar.is_null() {
    return None
  }
  match col_side {
    BColumn(col_idx, col_ty) =>
      if col_idx >= 0 &&
        col_idx < ext.columns.length() &&
        col_ty == lit_side.bound_type() {
        Some(Compare(col_idx, op, raw_scalar))
      } else {
        None
      }
    BCast(BColumn(col_idx, col_ty), target_ty) =>
      if col_idx >= 0 &&
        col_idx < ext.columns.length() &&
        target_ty == lit_side.bound_type() &&
        is_lossless_numeric_widening(col_ty, target_ty) {
        let narrowed = cast_scalar(raw_scalar, target_ty, col_ty) catch {
          _ => return None
        }
        let roundtrip = cast_scalar(narrowed, col_ty, target_ty) catch {
          _ => return None
        }
        let same = values_identical(roundtrip, raw_scalar) catch {
          _ => return None
        }
        if same {
          Some(Compare(col_idx, op, narrowed))
        } else {
          None
        }
      } else {
        None
      }
    _ => None
  }
}

///|
/// Flatten nested `BBinary(Or, ...)` branches in left-to-right order.
fn flatten_or_branches(expr : BoundExpr, out : Array[BoundExpr]) -> Unit {
  match expr {
    BBinary(Or, left, right, _) => {
      flatten_or_branches(left, out)
      flatten_or_branches(right, out)
    }
    _ => out.push(expr)
  }
}

///|
/// Split a bound WHERE predicate into pushable `PushdownFilter` conjuncts and an optional
/// residual `BoundExpr` that must stay in a `PhysicalFilter` above the external scan.
fn extract_pushdown_filters(
  expr : BoundExpr,
  ext : ExternalTable,
) -> (Array[PushdownFilter], BoundExpr?) {
  match expr {
    BBinary(And, left, right, _) => {
      let (left_filters, left_res) = extract_pushdown_filters(left, ext)
      let (right_filters, right_res) = extract_pushdown_filters(right, ext)
      let combined = left_filters.copy()
      for f in right_filters {
        combined.push(f)
      }
      let residual = match (left_res, right_res) {
        (None, None) => None
        (Some(r), None) => Some(r)
        (None, Some(r)) => Some(r)
        (Some(a), Some(b)) => Some(BBinary(And, a, b, Boolean))
      }
      (combined, residual)
    }
    BBinary(Or, _, _, _) => {
      let branches : Array[BoundExpr] = []
      flatten_or_branches(expr, branches)
      let pushed_branches : Array[PushdownFilter] = []
      for branch in branches {
        let (bf, br) = extract_pushdown_filters(branch, ext)
        if br is Some(_) || bf.length() == 0 {
          return ([], Some(expr))
        }
        if bf.length() == 1 {
          pushed_branches.push(bf[0])
        } else {
          pushed_branches.push(And(bf))
        }
      }
      // Collapse `col = v1 OR col = v2 ...` (produced by `col IN (v1, v2, ...)`) into `InList`.
      if pushed_branches.length() >= 2 {
        match pushed_branches[0] {
          Compare(first_col, Eq, first_val) => {
            let values : Array[Scalar] = [first_val]
            let mut all_same_eq = true
            for i = 1; i < pushed_branches.length(); i = i + 1 {
              match pushed_branches[i] {
                Compare(col, Eq, value) =>
                  if col == first_col {
                    values.push(value)
                  } else {
                    all_same_eq = false
                    break
                  }
                _ => {
                  all_same_eq = false
                  break
                }
              }
            }
            if all_same_eq {
              return ([InList(first_col, values)], None)
            }
          }
          _ => ()
        }
      }
      ([Or(pushed_branches)], None)
    }
    BIsNull(inner, negated) =>
      match inner {
        BColumn(col_idx, _) =>
          if col_idx >= 0 && col_idx < ext.columns.length() {
            if negated {
              ([IsNotNull(col_idx)], None)
            } else {
              ([IsNull(col_idx)], None)
            }
          } else {
            ([], Some(expr))
          }
        _ => ([], Some(expr))
      }
    BBinary(op, left, right, _) =>
      match binary_op_to_pushdown_op(op) {
        Some(push_op) =>
          match extract_compare_pushdown(left, push_op, right, ext) {
            Some(f) => ([f], None)
            None =>
              match
                extract_compare_pushdown(
                  right,
                  flip_pushdown_op(push_op),
                  left,
                  ext,
                ) {
                Some(f) => ([f], None)
                None => ([], Some(expr))
              }
          }
        None => ([], Some(expr))
      }
    _ => ([], Some(expr))
  }
}

///|
/// Mark every column index referenced by a `BoundExpr`.
fn collect_bound_columns(expr : BoundExpr, used : Array[Bool]) -> Unit {
  match expr {
    BColumn(idx, _) => if idx >= 0 && idx < used.length() { used[idx] = true }
    BLiteral(_, _) | BSequenceNext(_, _) | BSequenceCurrent(_, _) => ()
    BUnary(_, inner, _)
    | BCast(inner, _)
    | BTryCast(inner, _)
    | BTry(inner, _)
    | BIsNull(inner, _)
    | BStructField(inner, _, _)
    | BVariantField(inner, _, _)
    | BUnnest(inner, _, _)
    | BExportedAggregate(inner, _)
    | BFinalize(inner, _)
    | BToAggregateState(inner, _) => collect_bound_columns(inner, used)
    BBinary(_, left, right, _)
    | BIsDistinct(left, right, _)
    | BNullIf(left, right, _)
    | BCombine(left, right, _) => {
      collect_bound_columns(left, used)
      collect_bound_columns(right, used)
    }
    BCase(conds, results, else_, _) => {
      for c in conds {
        collect_bound_columns(c, used)
      }
      for r in results {
        collect_bound_columns(r, used)
      }
      match else_ {
        Some(e) => collect_bound_columns(e, used)
        None => ()
      }
    }
    BList(elements, _) =>
      for e in elements {
        collect_bound_columns(e, used)
      }
    BStruct(fields, _) =>
      for pair in fields {
        let (_, v) = pair
        collect_bound_columns(v, used)
      }
    BStructInsert(base, fields, _) => {
      collect_bound_columns(base, used)
      for pair in fields {
        let (_, v) = pair
        collect_bound_columns(v, used)
      }
    }
    BCall(_, args, _) =>
      for a in args {
        collect_bound_columns(a, used)
      }
    BAggregate(_, arg, extra, _, order_by, _) => {
      match arg {
        Some(a) => collect_bound_columns(a, used)
        None => ()
      }
      match extra {
        Some(e) => collect_bound_columns(e, used)
        None => ()
      }
      for key in order_by {
        collect_bound_columns(key.bound, used)
      }
    }
    BHigherOrderList(_, list_expr, _, _, outer_indices, initial, _) => {
      collect_bound_columns(list_expr, used)
      match initial {
        Some(init) => collect_bound_columns(init, used)
        None => ()
      }
      for idx in outer_indices {
        if idx >= 0 && idx < used.length() {
          used[idx] = true
        }
      }
    }
  }
}

///|
/// Remap `BColumn` indices in a `BoundExpr` according to `remap[old_idx] = new_idx`.
fn remap_bound_columns(expr : BoundExpr, remap : Array[Int32]) -> BoundExpr {
  match expr {
    BColumn(idx, ty) =>
      if idx >= 0 && idx < remap.length() && remap[idx] >= 0 {
        BColumn(remap[idx], ty)
      } else {
        expr
      }
    BLiteral(_, _) | BSequenceNext(_, _) | BSequenceCurrent(_, _) => expr
    BUnary(op, inner, ty) => BUnary(op, remap_bound_columns(inner, remap), ty)
    BBinary(op, left, right, ty) =>
      BBinary(
        op,
        remap_bound_columns(left, remap),
        remap_bound_columns(right, remap),
        ty,
      )
    BCast(inner, ty) => BCast(remap_bound_columns(inner, remap), ty)
    BTryCast(inner, ty) => BTryCast(remap_bound_columns(inner, remap), ty)
    BTry(inner, ty) => BTry(remap_bound_columns(inner, remap), ty)
    BIsNull(inner, neg) => BIsNull(remap_bound_columns(inner, remap), neg)
    BIsDistinct(left, right, neg) =>
      BIsDistinct(
        remap_bound_columns(left, remap),
        remap_bound_columns(right, remap),
        neg,
      )
    BNullIf(left, right, ty) =>
      BNullIf(
        remap_bound_columns(left, remap),
        remap_bound_columns(right, remap),
        ty,
      )
    BCase(conds, results, else_, ty) =>
      BCase(
        conds.map(fn(c) { remap_bound_columns(c, remap) }),
        results.map(fn(r) { remap_bound_columns(r, remap) }),
        match else_ {
          Some(e) => Some(remap_bound_columns(e, remap))
          None => None
        },
        ty,
      )
    BList(elements, ty) =>
      BList(elements.map(fn(e) { remap_bound_columns(e, remap) }), ty)
    BStruct(fields, ty) =>
      BStruct(
        fields.map(fn(pair) {
          let (k, v) = pair
          (k, remap_bound_columns(v, remap))
        }),
        ty,
      )
    BStructInsert(base, fields, ty) =>
      BStructInsert(
        remap_bound_columns(base, remap),
        fields.map(fn(pair) {
          let (k, v) = pair
          (k, remap_bound_columns(v, remap))
        }),
        ty,
      )
    BStructField(inner, field_idx, ty) =>
      BStructField(remap_bound_columns(inner, remap), field_idx, ty)
    BVariantField(inner, field_name, ty) =>
      BVariantField(remap_bound_columns(inner, remap), field_name, ty)
    BCall(name, args, ty) =>
      BCall(name, args.map(fn(a) { remap_bound_columns(a, remap) }), ty)
    BUnnest(inner, depth, ty) =>
      BUnnest(remap_bound_columns(inner, remap), depth, ty)
    BAggregate(func, arg, extra, distinct, order_by, ty) =>
      BAggregate(
        func,
        match arg {
          Some(a) => Some(remap_bound_columns(a, remap))
          None => None
        },
        match extra {
          Some(e) => Some(remap_bound_columns(e, remap))
          None => None
        },
        distinct,
        order_by.map(fn(k) {
          {
            bound: remap_bound_columns(k.bound, remap),
            descending: k.descending,
            nulls_first: k.nulls_first,
          }
        }),
        ty,
      )
    BHigherOrderList(
      kind,
      list_expr,
      param_count,
      body,
      outer_indices,
      initial,
      ty,
    ) =>
      BHigherOrderList(
        kind,
        remap_bound_columns(list_expr, remap),
        param_count,
        body,
        outer_indices.map(fn(idx) {
          if idx >= 0 && idx < remap.length() && remap[idx] >= 0 {
            remap[idx]
          } else {
            idx
          }
        }),
        match initial {
          Some(init) => Some(remap_bound_columns(init, remap))
          None => None
        },
        ty,
      )
    BExportedAggregate(inner, ty) =>
      BExportedAggregate(remap_bound_columns(inner, remap), ty)
    BFinalize(inner, ty) => BFinalize(remap_bound_columns(inner, remap), ty)
    BCombine(left, right, ty) =>
      BCombine(
        remap_bound_columns(left, remap),
        remap_bound_columns(right, remap),
        ty,
      )
    BToAggregateState(inner, ty) =>
      BToAggregateState(remap_bound_columns(inner, remap), ty)
  }
}

///|
/// Collect column indices referenced by name in an AST `Expr` (for `PhysicalHashAggregate`).
/// Returns `false` if a star/subquery prevents narrowing columns safely.
fn collect_ast_expr_columns(
  expr : Expr,
  columns : Array[String],
  used : Array[Bool],
) -> Bool {
  match expr {
    Literal(..) | SequenceCall(..) => true
    UnpackStar(..) | ScalarSubquery(..) | InSubquery(..) | ArraySubquery(..) =>
      false
    Column(name~, qualifier~) => {
      if name == "*" {
        return false
      }
      match find_name(columns, name) {
        Some(idx) => used[idx] = true
        None => ()
      }
      match qualifier {
        Some(q) =>
          match find_name(columns, q) {
            Some(idx) => used[idx] = true
            None => ()
          }
        None => ()
      }
      true
    }
    Unary(operand~, ..)
    | Cast(expr=operand, ..)
    | TryCast(expr=operand, ..)
    | IsNull(expr=operand, ..)
    | ExportState(expr=operand)
    | FieldAccess(expr=operand, ..)
    | Unnest(operand~, ..) => collect_ast_expr_columns(operand, columns, used)
    Binary(left~, right~, ..) | IsDistinct(expr=left, other=right, ..) =>
      collect_ast_expr_columns(left, columns, used) &&
      collect_ast_expr_columns(right, columns, used)
    Call(args~, named~, ..) =>
      args.iter().all(fn(a) { collect_ast_expr_columns(a, columns, used) }) &&
      named
      .iter()
      .all(fn(entry) {
        let (_, v) = entry
        collect_ast_expr_columns(v, columns, used)
      })
    Case(conditions~, results~, else_~) =>
      conditions
      .iter()
      .all(fn(c) { collect_ast_expr_columns(c, columns, used) }) &&
      results.iter().all(fn(r) { collect_ast_expr_columns(r, columns, used) }) &&
      (match else_ {
        Some(e) => collect_ast_expr_columns(e, columns, used)
        None => true
      })
    ListLiteral(elements~) =>
      elements.iter().all(fn(e) { collect_ast_expr_columns(e, columns, used) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .all(fn(pair) {
        let (_, v) = pair
        collect_ast_expr_columns(v, columns, used)
      })
    Aggregate(arg~, extra~, order_by~, filter~, ..) => {
      let ok_arg = match arg {
        Some(a) => collect_ast_expr_columns(a, columns, used)
        None => true
      }
      let ok_extra = match extra {
        Some(e) => collect_ast_expr_columns(e, columns, used)
        None => true
      }
      let ok_filter = match filter {
        Some(f) => collect_ast_expr_columns(f, columns, used)
        None => true
      }
      let ok_order = order_by
        .iter()
        .all(fn(k) { collect_ast_expr_columns(k.expr, columns, used) })
      ok_arg && ok_extra && ok_filter && ok_order
    }
    Lambda(body~, ..) => collect_ast_expr_columns(body, columns, used)
    Window(
      arg~,
      extra~,
      filter~,
      aggregate_order_by~,
      partition_by~,
      order_by~,
      offset~,
      default_value~,
      ..
    ) => {
      let ok_arg = match arg {
        Some(a) => collect_ast_expr_columns(a, columns, used)
        None => true
      }
      let ok_extra = match extra {
        Some(e) => collect_ast_expr_columns(e, columns, used)
        None => true
      }
      let ok_filter = match filter {
        Some(f) => collect_ast_expr_columns(f, columns, used)
        None => true
      }
      let ok_off = match offset {
        Some(o) => collect_ast_expr_columns(o, columns, used)
        None => true
      }
      let ok_def = match default_value {
        Some(d) => collect_ast_expr_columns(d, columns, used)
        None => true
      }
      ok_arg &&
      ok_extra &&
      ok_filter &&
      ok_off &&
      ok_def &&
      aggregate_order_by
      .iter()
      .all(fn(k) { collect_ast_expr_columns(k.expr, columns, used) }) &&
      partition_by
      .iter()
      .all(fn(e) { collect_ast_expr_columns(e, columns, used) }) &&
      order_by
      .iter()
      .all(fn(k) { collect_ast_expr_columns(k.expr, columns, used) })
    }
  }
}

///|
/// Build `(projected_columns, remap)` from `used`, preserving at least `[0]` when the table has
/// columns so `Chunk::make` never collapses to `row_count = 0`.
fn build_projection_pushdown(
  used : Array[Bool],
  width : Int32,
) -> (Array[Int32]?, Array[Int32]) {
  let needed : Array[Int32] = []
  for i = 0; i < width; i = i + 1 {
    if used[i] {
      needed.push(i)
    }
  }
  if needed.length() == width {
    return (None, Array::makei(width, fn(i) { i }))
  }
  let cols = if needed.length() == 0 {
    if width > 0 {
      [0]
    } else {
      return (None, [])
    }
  } else {
    needed
  }
  let remap : Array[Int32] = Array::make(width, -1)
  for pos = 0; pos < cols.length(); pos = pos + 1 {
    remap[cols[pos]] = pos
  }
  (Some(cols), remap)
}

///|
/// Push projection down into an external scan beneath `PhysicalProject` / `PhysicalUnnest`
/// (with optional residual `PhysicalFilter` and/or `PhysicalMergeSort` in between).
fn push_projection_to_external_child(
  child : PhysicalPlan,
  extra_used : (Array[Bool]) -> Unit,
  remap_items : (Array[Int32]) -> Unit,
) -> (PhysicalPlan, Bool) {
  match child {
    PhysicalScan(SourceExternal(ext, pushdown)) =>
      if pushdown.projected_columns is None {
        let width = ext.columns.length()
        let used = Array::make(width, false)
        extra_used(used)
        let (projected, remap) = build_projection_pushdown(used, width)
        match projected {
          Some(cols) => {
            remap_items(remap)
            let updated = {
              projected_columns: Some(cols),
              filters: pushdown.filters,
              limit: pushdown.limit,
            }
            (PhysicalScan(SourceExternal(ext, updated)), true)
          }
          None => (child, false)
        }
      } else {
        (child, false)
      }
    PhysicalFilter(PhysicalScan(SourceExternal(ext, pushdown)), residual) =>
      if pushdown.projected_columns is None {
        let width = ext.columns.length()
        let used = Array::make(width, false)
        collect_bound_columns(residual, used)
        extra_used(used)
        let (projected, remap) = build_projection_pushdown(used, width)
        match projected {
          Some(cols) => {
            remap_items(remap)
            let remapped_res = remap_bound_columns(residual, remap)
            let updated = {
              projected_columns: Some(cols),
              filters: pushdown.filters,
              limit: pushdown.limit,
            }
            (
              PhysicalFilter(
                PhysicalScan(SourceExternal(ext, updated)),
                remapped_res,
              ),
              true,
            )
          }
          None => (child, false)
        }
      } else {
        (child, false)
      }
    PhysicalMergeSort(inner, sort_keys) => {
      let mut new_sort_keys = sort_keys
      let (new_inner, changed) = push_projection_to_external_child(
        inner,
        fn(used) {
          extra_used(used)
          for k in sort_keys {
            collect_bound_columns(k.bound, used)
          }
        },
        fn(remap) {
          remap_items(remap)
          new_sort_keys = sort_keys.map(fn(k) {
            {
              bound: remap_bound_columns(k.bound, remap),
              descending: k.descending,
              nulls_first: k.nulls_first,
            }
          })
        },
      )
      if changed {
        (PhysicalMergeSort(new_inner, new_sort_keys), true)
      } else {
        (child, false)
      }
    }
    PhysicalTopN(inner, sort_keys, limit, offset) => {
      let mut new_sort_keys = sort_keys
      let (new_inner, changed) = push_projection_to_external_child(
        inner,
        fn(used) {
          extra_used(used)
          for k in sort_keys {
            collect_bound_columns(k.bound, used)
          }
        },
        fn(remap) {
          remap_items(remap)
          new_sort_keys = sort_keys.map(fn(k) {
            {
              bound: remap_bound_columns(k.bound, remap),
              descending: k.descending,
              nulls_first: k.nulls_first,
            }
          })
        },
      )
      if changed {
        (PhysicalTopN(new_inner, new_sort_keys, limit, offset), true)
      } else {
        (child, false)
      }
    }
    _ => (child, false)
  }
}

///|
/// Fuse `PhysicalLimit(PhysicalMergeSort(...))` into `PhysicalTopN` for bounded positive limits,
/// or push a `PhysicalLimit` down into `SourceExternal`.
fn fuse_limit(
  input : PhysicalPlan,
  limit : Int32,
  offset : Int32,
) -> PhysicalPlan {
  match input {
    PhysicalMergeSort(sort_input, keys) =>
      if limit > 0 &&
        offset >= 0 &&
        limit < 2147483647 &&
        limit <= 2147483647 - offset {
        PhysicalTopN(sort_input, keys, limit, offset)
      } else {
        PhysicalLimit(input, limit, offset)
      }
    _ => push_limit_into_external(input, limit, offset)
  }
}

///|
/// Push a `PhysicalLimit` down into `SourceExternal` when no blocking operator or residual
/// filter sits between the limit and the scan.
fn push_limit_into_external(
  input : PhysicalPlan,
  limit : Int32,
  offset : Int32,
) -> PhysicalPlan {
  match input {
    PhysicalScan(SourceExternal(ext, pushdown)) =>
      if limit < 2147483647 && offset >= 0 && limit <= 2147483647 - offset {
        let wanted = limit + offset
        let merged = match pushdown.limit {
          Some(prev) => if prev < wanted { prev } else { wanted }
          None => wanted
        }
        let updated = {
          projected_columns: pushdown.projected_columns,
          filters: pushdown.filters,
          limit: Some(merged),
        }
        PhysicalLimit(PhysicalScan(SourceExternal(ext, updated)), limit, offset)
      } else {
        PhysicalLimit(input, limit, offset)
      }
    _ => PhysicalLimit(input, limit, offset)
  }
}

///|
/// Whether casting `from` to `to` is guaranteed to succeed for every non-null value of `from`
/// (exact widening casts inserted by the binder for mixed-width comparisons like BIGINT < INTEGER).
fn cast_is_infallible(from : LogicalType, to : LogicalType) -> Bool {
  if type_cast_is_exact(from, to) {
    return true
  }
  match (from, to) {
    (TinyInt, SmallInt | Integer | BigInt | HugeInt | Float | Double) => true
    (SmallInt, Integer | BigInt | HugeInt | Float | Double) => true
    (Integer, BigInt | HugeInt | Float | Double) => true
    (BigInt, HugeInt | Float | Double) => true
    (HugeInt, Double) => true
    (
      UTinyInt,
      USmallInt
      | UInteger
      | UBigInt
      | UHugeInt
      | SmallInt
      | Integer
      | BigInt
      | HugeInt
      | Float
      | Double,
    ) => true
    (
      USmallInt,
      UInteger
      | UBigInt
      | UHugeInt
      | Integer
      | BigInt
      | HugeInt
      | Float
      | Double,
    ) => true
    (UInteger, UBigInt | UHugeInt | BigInt | HugeInt | Float | Double) => true
    (UBigInt, UHugeInt | HugeInt | Float | Double) => true
    (Float, Double) => true
    (Date, Timestamp) => true
    _ => false
  }
}

///|
/// Whether a bound conjunct is guaranteed not to raise a runtime error when pushed below a join
/// (so short-circuiting or unmatched rows cannot turn a non-erroring query into an error).
fn bound_expr_is_pushdown_safe(expr : BoundExpr) -> Bool {
  match expr {
    BColumn(_, _) | BLiteral(_, _) => true
    BIsNull(inner, _) => bound_expr_is_pushdown_safe(inner)
    BIsDistinct(l, r, _) =>
      bound_expr_is_pushdown_safe(l) && bound_expr_is_pushdown_safe(r)
    BTry(inner, _) | BTryCast(inner, _) => !bound_expr_has_sequence(inner)
    BCast(inner, target) =>
      bound_expr_is_pushdown_safe(inner) &&
      cast_is_infallible(inner.bound_type(), target)
    BUnary(Not, inner, _) => bound_expr_is_pushdown_safe(inner)
    BBinary(Eq | NotEq | Lt | LtEq | Gt | GtEq | And | Or, l, r, _) =>
      bound_expr_is_pushdown_safe(l) && bound_expr_is_pushdown_safe(r)
    _ => false
  }
}

///|
/// Recombine a non-empty list of boolean conjuncts into a left-deep `AND` tree.
fn combine_and_bound(preds : Array[BoundExpr]) -> BoundExpr {
  let mut acc = preds[0]
  for i = 1; i < preds.length(); i = i + 1 {
    acc = BBinary(And, acc, preds[i], Boolean)
  }
  acc
}

///|
/// Push side-local, error-safe `WHERE` conjuncts below a join operator when relational semantics
/// preserve the exact result (`INNER`/`CROSS`: both sides; `LEFT`: left only; `RIGHT`: right only).
fn push_filter_below_join(
  left : PhysicalPlan,
  right : PhysicalPlan,
  spec : PlanJoinSpec,
  is_hash : Bool,
  predicate : BoundExpr,
) -> PhysicalPlan {
  let rebuild = fn(l : PhysicalPlan, r : PhysicalPlan) -> PhysicalPlan {
    if is_hash {
      PhysicalHashJoin(l, r, spec)
    } else {
      PhysicalNestedLoopJoin(l, r, spec)
    }
  }
  if spec.natural || spec.using_columns.length() > 0 {
    return PhysicalFilter(rebuild(left, right), predicate)
  }
  let (can_push_left, can_push_right) = match spec.kind {
    JoinInner | JoinCross => (true, true)
    JoinLeft => (true, false)
    JoinRight => (false, true)
    JoinFull | JoinPositional => (false, false)
  }
  if !can_push_left && !can_push_right {
    return PhysicalFilter(rebuild(left, right), predicate)
  }
  let conjuncts : Array[BoundExpr] = []
  flatten_and_conjuncts(predicate, conjuncts)
  let total_width = spec.left_width + spec.right_width
  let left_preds : Array[BoundExpr] = []
  let right_preds : Array[BoundExpr] = []
  let kept_preds : Array[BoundExpr] = []
  for c in conjuncts {
    if bound_expr_is_pushdown_safe(c) {
      let (uses_l, uses_r) = join_expr_sides(c, spec.left_width, total_width)
      if uses_l && !uses_r && can_push_left {
        left_preds.push(c)
      } else if !uses_l && uses_r && can_push_right {
        right_preds.push(
          remap_right_join_expr(c, spec.left_width, spec.right_width),
        )
      } else {
        kept_preds.push(c)
      }
    } else {
      kept_preds.push(c)
    }
  }
  if left_preds.length() == 0 && right_preds.length() == 0 {
    return PhysicalFilter(rebuild(left, right), predicate)
  }
  let new_left = if left_preds.length() > 0 {
    optimize_physical(PhysicalFilter(left, combine_and_bound(left_preds)))
  } else {
    left
  }
  let new_right = if right_preds.length() > 0 {
    optimize_physical(PhysicalFilter(right, combine_and_bound(right_preds)))
  } else {
    right
  }
  let new_join = rebuild(new_left, new_right)
  if kept_preds.length() > 0 {
    PhysicalFilter(new_join, combine_and_bound(kept_preds))
  } else {
    new_join
  }
}

///|
/// Rewrite a physical plan into a cheaper equivalent one.
///
/// Why this exists separately from `compile_physical`: lowering decides *how* each node runs and
/// must not change the answer, while a rewrite must produce something a differential test can
/// prove equivalent. Keeping them apart is what lets `Database::with_optimizer(false)` execute
/// the same plan unrewritten, which is the only way optimized-vs-unoptimized verification can be
/// performed at all.
///
/// The rules are deliberately few and each is guarded by a shape that cannot change the result.
fn optimize_physical(plan : PhysicalPlan) -> PhysicalPlan {
  match plan {
    PhysicalScan(source) => PhysicalScan(source)
    PhysicalFilter(input, predicate) => {
      let opt_input = optimize_physical(input)
      match opt_input {
        PhysicalScan(SourceExternal(ext, pushdown)) =>
          if pushdown.projected_columns is None {
            let (new_filters, residual) = extract_pushdown_filters(
              predicate, ext,
            )
            let merged_filters = pushdown.filters.copy()
            for f in new_filters {
              merged_filters.push(f)
            }
            let scan = PhysicalScan(
              SourceExternal(ext, {
                projected_columns: pushdown.projected_columns,
                filters: merged_filters,
                limit: pushdown.limit,
              }),
            )
            match residual {
              Some(rem) => PhysicalFilter(scan, rem)
              None => scan
            }
          } else {
            PhysicalFilter(opt_input, predicate)
          }
        PhysicalHashJoin(left, right, spec) =>
          push_filter_below_join(left, right, spec, true, predicate)
        PhysicalNestedLoopJoin(left, right, spec) =>
          push_filter_below_join(left, right, spec, false, predicate)
        _ => PhysicalFilter(opt_input, predicate)
      }
    }
    PhysicalProject(input, items) => {
      let opt_input = optimize_physical(input)
      let mut out_items = items
      let (new_input, _) = push_projection_to_external_child(
        opt_input,
        fn(used) {
          for item in items {
            collect_bound_columns(item.bound, used)
          }
        },
        fn(remap) {
          out_items = items.map(fn(item) {
            { bound: remap_bound_columns(item.bound, remap), name: item.name, }
          })
        },
      )
      PhysicalProject(new_input, out_items)
    }
    PhysicalUnnest(input, items) => {
      let opt_input = optimize_physical(input)
      let mut out_items = items
      let (new_input, _) = push_projection_to_external_child(
        opt_input,
        fn(used) {
          for item in items {
            collect_bound_columns(item.bound, used)
          }
        },
        fn(remap) {
          out_items = items.map(fn(item) {
            { bound: remap_bound_columns(item.bound, remap), name: item.name, }
          })
        },
      )
      PhysicalUnnest(new_input, out_items)
    }
    PhysicalDistinct(input) => PhysicalDistinct(optimize_physical(input))
    PhysicalHashAggregate(input, items, groups) => {
      let opt_input = optimize_physical(input)
      let ext_opt : ExternalTable? = match opt_input {
        PhysicalScan(SourceExternal(ext, pushdown)) =>
          if pushdown.projected_columns is None {
            Some(ext)
          } else {
            None
          }
        PhysicalFilter(PhysicalScan(SourceExternal(ext, pushdown)), _) =>
          if pushdown.projected_columns is None {
            Some(ext)
          } else {
            None
          }
        _ => None
      }
      match ext_opt {
        Some(ext) => {
          let width = ext.columns.length()
          let used = Array::make(width, false)
          let mut safe = true
          for item in items {
            match item {
              Star | StarExpr(..) => {
                safe = false
                break
              }
              Item(expr~, ..) =>
                if !collect_ast_expr_columns(expr, ext.columns, used) {
                  safe = false
                  break
                }
            }
          }
          if safe {
            for g in groups {
              if !collect_ast_expr_columns(g, ext.columns, used) {
                safe = false
                break
              }
            }
          }
          if safe {
            let (new_input, _) = push_projection_to_external_child(
              opt_input,
              fn(out_used) {
                for i = 0; i < width; i = i + 1 {
                  if used[i] {
                    out_used[i] = true
                  }
                }
              },
              fn(_) { () },
            )
            PhysicalHashAggregate(new_input, items, groups)
          } else {
            PhysicalHashAggregate(opt_input, items, groups)
          }
        }
        None => PhysicalHashAggregate(opt_input, items, groups)
      }
    }
    PhysicalWindow(input, specs) =>
      PhysicalWindow(optimize_physical(input), specs)
    PhysicalMergeSort(input, keys) =>
      PhysicalMergeSort(optimize_physical(input), keys)
    PhysicalTopN(input, keys, limit, offset) =>
      PhysicalTopN(optimize_physical(input), keys, limit, offset)
    PhysicalLimit(input, limit, offset) => {
      let opt_input = optimize_physical(input)
      match opt_input {
        // LIMIT above a projection: project only the rows that will be returned. Safe because
        // projection is row-wise and order-preserving -- no ORDER BY or aggregate sits between them.
        PhysicalProject(inner, items) =>
          // ...except when an item advances a sequence: evaluating fewer rows would advance it
          // fewer times, and the unrewritten plan must produce the same sequence state because the
          // optimizer off-switch is a verification tool, not a second semantics.
          if items_contain_sequence(items) || items_contain_statistics(items) {
            PhysicalLimit(PhysicalProject(inner, items), limit, offset)
          } else {
            PhysicalProject(fuse_limit(inner, limit, offset), items)
          }
        other => fuse_limit(other, limit, offset)
      }
    }
    PhysicalLimitPercent(input, percent, offset) =>
      PhysicalLimitPercent(optimize_physical(input), percent, offset)
    PhysicalSetOp(left, right, kind) =>
      PhysicalSetOp(optimize_physical(left), optimize_physical(right), kind)
    PhysicalHashJoin(left, right, spec) =>
      PhysicalHashJoin(optimize_physical(left), optimize_physical(right), spec)
    PhysicalNestedLoopJoin(left, right, spec) =>
      PhysicalNestedLoopJoin(
        optimize_physical(left),
        optimize_physical(right),
        spec,
      )
  }
}

///|
/// The row count a percentage limit keeps: `floor(rows * percent / 100)`, clamped to `rows`.
///
/// The multiplication is done in DOUBLE, which is what the oracle does; a percentage that
/// computes at or above the row count keeps every row, and a non-positive one keeps none.
fn percent_row_count(rows : Int32, percent : Double) -> Int32 {
  if percent <= 0.0 || rows <= 0 {
    return 0
  }
  let raw = percent * rows.to_double() / 100.0
  if raw >= rows.to_double() {
    return rows
  }
  raw.to_int()
}

///|
/// OFFSET then a percentage limit over a materialised relation.
///
/// The rule is the oracle's (measured on 2.0.1 over five rows): `LIMIT 20 %` keeps
/// `floor(5 * 20 / 100)` = 1 row, `LIMIT 20 % OFFSET 1` keeps the second row -- the percentage
/// is of the WHOLE input, and OFFSET then skips rows from that count rather than shrinking it --
/// and `LIMIT 100 % OFFSET 1` keeps the last four. The count is clamped to the rows that remain,
/// so an OFFSET past the end answers no rows instead of an error.
fn percent_limit_slice(
  rel : Relation,
  percent : Double,
  offset : Int32,
) -> Relation {
  let start = if offset > rel.row_count { rel.row_count } else { offset }
  let available = rel.row_count - start
  let count = percent_row_count(rel.row_count, percent)
  let count = if count > available { available } else { count }
  {
    names: rel.names,
    types: rel.types,
    columns: rel.columns.map(fn(column) { column.slice(start, count) }),
    row_count: count,
  }
}

///|
/// Execute a plan knowing that at most `budget` rows will be used.
///
/// Why this exists: `PhysicalScan` holds a relation that has already been materialised in full,
/// so a LIMIT above it saves nothing. Three separate measurements pointed at this -- LIMIT
/// pushdown, the optimizer, and the pull-based path all paid for the whole table before the
/// first operator ran.
///
/// The bound is threaded down through the operators that can honour it. Anything that cannot --
/// a filter, which must scan until it has enough matches, or a blocking operator -- falls back
/// to full execution and says so by taking the unrestricted path.

///|
/// Execute a physical plan with no restriction on how much of the input is needed.

///|
/// The row count, when a plan is exactly `count(*)` over a whole table.
///
/// Returns `None` for anything else -- a WHERE clause, a GROUP BY, or an aggregate that reads a
/// column -- because those genuinely need the data.
fn counts_only_table(
  input : PhysicalPlan,
  items : Array[SelectItem],
  groups : Array[Expr],
) -> Int32? raise EngineError {
  if groups.length() > 0 || items.length() == 0 {
    return None
  }
  for item in items {
    match item {
      // A FILTER clause needs the ROWS, not the table's size: the answer is the number of rows
      // the predicate keeps, and the predicate itself is evaluated against the input's columns.
      // Counting without them dropped every column from the relation the aggregate ran over, so
      // `count(*) FILTER (WHERE i > 0)` failed to bind its own predicate.
      Item(expr=Aggregate(func=AggFunc::Count, arg=None, filter=None, ..), ..) =>
        ()
      _ => return None
    }
  }
  match input {
    PhysicalScan(SourceTable(table)) => Some(table.row_count())
    // `count(*)` needs the row count and nothing else, so a generated range answers it without
    // generating a single value. This is the streaming win the source makes possible.
    PhysicalScan(SourceRange(source)) => Some(source.count)
    // `count(*) WHERE ...` needs the predicate's verdict for every row and nothing else. Counting
    // here avoids gathering the surviving rows into new columns only to count them.
    PhysicalFilter(scanned, predicate) =>
      match counts_only_table(scanned, items, groups) {
        Some(_) =>
          match scanned {
            PhysicalScan(SourceTable(table)) => {
              let rel = materialise_source(SourceTable(table), 2147483647)
              // The verified kernel when the predicate lowers, and the conjunction rule (not
              // `eval_bound`) when it does not: this fast path must short-circuit like every
              // other filter, or a `count(*) WHERE guard AND throwing` step fails here while
              // the reference path answers it (the corpus's throwing_filter_pushdown steps).
              Some(prepare_filter(predicate).select(rel).length())
            }
            _ => None
          }
        None => None
      }
    _ => None
  }
}
