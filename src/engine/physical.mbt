///|
/// A physical plan: how each logical operation is carried out.
///
/// The split exists because a logical plan says *what* and a physical plan says *how*, and only
/// the second can be rewritten without changing the answer. Today every node has exactly one
/// implementation, and the names say which one -- `HashAggregate`, `MergeSort` -- so a later
/// optimizer has something concrete to replace and so an EXPLAIN can tell the truth about what
/// ran rather than restating the query.
pub(all) enum PhysicalPlan {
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
pub fn compile_physical(plan : LogicalPlan) -> PhysicalPlan raise EngineError {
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
      let mask = eval_filter_predicate(rel, predicate)
      check_active_cancel()
      let keep = keep_true_rows(mask)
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
        let column = eval_bound(rel, item.bound)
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
/// Render a physical plan, naming the algorithm each node chose.
pub fn PhysicalPlan::describe(self : PhysicalPlan) -> String {
  match self {
    PhysicalScan(source) =>
      "Scan(" +
      source.row_count().to_string() +
      " rows, " +
      source.display_width().to_string() +
      " cols)"
    PhysicalFilter(input, _) => "Filter(" + input.describe() + ")"
    PhysicalProject(input, items) =>
      "Project(" + items.length().to_string() + ", " + input.describe() + ")"
    PhysicalUnnest(input, items) =>
      "Unnest(" + items.length().to_string() + ", " + input.describe() + ")"
    PhysicalDistinct(input) => "Distinct(" + input.describe() + ")"
    PhysicalHashAggregate(input, items, groups) =>
      "HashAggregate(" +
      items.length().to_string() +
      " items, " +
      groups.length().to_string() +
      " groups, " +
      input.describe() +
      ")"
    PhysicalWindow(input, specs) =>
      "Window(" + specs.length().to_string() + ", " + input.describe() + ")"
    PhysicalMergeSort(input, keys) =>
      "MergeSort(" + keys.length().to_string() + ", " + input.describe() + ")"
    PhysicalLimit(input, limit, offset) =>
      "Limit(" +
      limit.to_string() +
      ", " +
      offset.to_string() +
      ", " +
      input.describe() +
      ")"
    PhysicalLimitPercent(input, percent, offset) =>
      "LimitPercent(" +
      percent.to_string() +
      ", " +
      offset.to_string() +
      ", " +
      input.describe() +
      ")"
    PhysicalSetOp(left, right, kind) =>
      (match kind {
        Union => "SetOpUnion("
        UnionAll => "SetOpUnionAll("
        Intersect => "SetOpIntersect("
        Except => "SetOpExcept("
        IntersectAll => "SetOpIntersectAll("
        ExceptAll => "SetOpExceptAll("
      }) +
      left.describe() +
      ", " +
      right.describe() +
      ")"
  }
}

///|
/// Execute a physical plan knowing that at most `budget` rows will be used.
///
/// Without this the scan materialises the whole table and a LIMIT above it saves nothing --
/// which is what three earlier attempts measured. The bound is threaded through the operators
/// that can honour it; a filter or a blocking operator needs its whole input and runs
/// unrestricted, which is a decision rather than an oversight.
pub fn execute_physical_bounded(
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
      let rel = execute_physical_bounded(input, wanted)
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
      let rel = execute_physical_bounded(input, budget)
      let columns : Array[Column] = []
      let names : Array[String] = []
      let types : Array[LogicalType] = []
      for item in items {
        check_active_cancel()
        let column = eval_bound(rel, item.bound)
        names.push(item.name)
        types.push(column.logical_type)
        columns.push(column)
      }
      { names, types, columns, row_count: rel.row_count, }
    }
    PhysicalFilter(input, predicate) => {
      if predicate.contains_sequence() {
        // The loop below re-reads overlapping prefixes as it grows the row budget. That is free
        // for a pure predicate and wrong for a volatile one: `nextval` would advance more than
        // once per input row. Read the whole input instead.
        return execute_physical_full(plan)
      }
      // A filter cannot honour a row budget directly: it must read until it has found enough
      // matching rows, which is not known in advance. Read in batches and double until either
      // enough rows match or the input runs out. Re-reading overlaps on purpose -- the
      // alternative is a resumable scan, which is the next step, not this one.
      let mut read : Int32 = if budget < 1024 { budget } else { 1024 }
      let mut result : Relation? = None
      while result is None {
        check_active_cancel()
        let scanned = execute_physical_bounded(input, read)
        let mask = eval_filter_predicate(scanned, predicate)
        check_active_cancel()
        let keep = rows_where_true(mask)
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
    _ => execute_physical_full(plan)
  }
}

///|
/// Execute a plan with no restriction on how much input it needs.
pub fn execute_physical(plan : PhysicalPlan) -> Relation raise EngineError {
  execute_physical_bounded(plan, 2147483647)
}

///|
/// Row indices whose predicate is exactly TRUE.
///
/// Reads the boolean column directly: going back through `value_at` would build a `Scalar` per
/// row for a value that is already a bit.
fn rows_where_true(mask : Column) -> Array[Int32] {
  let keep : Array[Int32] = []
  match mask.kind {
    Flat(ColumnData::Bool(values)) =>
      for i = 0; i < mask.row_count(); i = i + 1 {
        if mask.validity.is_valid(mask.offset + i) && values[mask.offset + i] {
          keep.push(i)
        }
      }
    _ =>
      for i = 0; i < mask.row_count(); i = i + 1 {
        match mask.value_at(i) {
          Bool(true) => keep.push(i)
          _ => ()
        }
      }
  }
  keep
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
/// Rewrite a physical plan into a cheaper equivalent one.
///
/// Why this exists separately from `compile_physical`: lowering decides *how* each node runs and
/// must not change the answer, while a rewrite must produce something a differential test can
/// prove equivalent. Keeping them apart is what lets `Database::with_optimizer(false)` execute
/// the same plan unrewritten, which is the only way optimized-vs-unoptimized verification can be
/// performed at all.
///
/// The rules are deliberately few and each is guarded by a shape that cannot change the result.
pub fn optimize_physical(plan : PhysicalPlan) -> PhysicalPlan {
  match plan {
    // LIMIT above a projection: project only the rows that will be returned. Safe because
    // projection is row-wise and order-preserving -- no ORDER BY or aggregate sits between them.
    PhysicalLimit(PhysicalProject(input, items), limit, offset) =>
      // ...except when an item advances a sequence: evaluating fewer rows would advance it
      // fewer times, and the unrewritten plan must produce the same sequence state because the
      // optimizer off-switch is a verification tool, not a second semantics.
      if items_contain_sequence(items) {
        PhysicalLimit(PhysicalProject(input, items), limit, offset)
      } else {
        PhysicalProject(PhysicalLimit(input, limit, offset), items)
      }
    PhysicalFilter(input, predicate) =>
      PhysicalFilter(optimize_physical(input), predicate)
    PhysicalProject(input, items) =>
      PhysicalProject(optimize_physical(input), items)
    PhysicalUnnest(input, items) =>
      PhysicalUnnest(optimize_physical(input), items)
    PhysicalDistinct(input) => PhysicalDistinct(optimize_physical(input))
    PhysicalHashAggregate(input, items, groups) =>
      PhysicalHashAggregate(optimize_physical(input), items, groups)
    PhysicalWindow(input, specs) =>
      PhysicalWindow(optimize_physical(input), specs)
    PhysicalMergeSort(input, keys) =>
      PhysicalMergeSort(optimize_physical(input), keys)
    PhysicalLimit(input, limit, offset) =>
      PhysicalLimit(optimize_physical(input), limit, offset)
    PhysicalLimitPercent(input, percent, offset) =>
      PhysicalLimitPercent(optimize_physical(input), percent, offset)
    PhysicalSetOp(left, right, kind) =>
      PhysicalSetOp(optimize_physical(left), optimize_physical(right), kind)
    PhysicalScan(source) => PhysicalScan(source)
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
              let mask = eval_bound(rel, predicate)
              Some(rows_where_true(mask).length())
            }
            _ => None
          }
        None => None
      }
    _ => None
  }
}
