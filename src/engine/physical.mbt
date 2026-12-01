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
  /// Group with a hash table over the group keys.
  PhysicalHashAggregate(PhysicalPlan, Array[SelectItem], Array[Expr])
  /// Sort with a stable merge sort.
  PhysicalMergeSort(PhysicalPlan, Array[PlanSortKey])
  /// OFFSET then LIMIT over sliced columns.
  PhysicalLimit(PhysicalPlan, Int32, Int32)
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
    PAggregate(input, items, groups) =>
      PhysicalHashAggregate(compile_physical(input), items, groups)
    PSort(input, keys) => PhysicalMergeSort(compile_physical(input), keys)
    PLimit(input, limit, offset) =>
      PhysicalLimit(compile_physical(input), limit, offset)
  }
}

///|
/// Executing a physical plan is the only place that touches data.
fn execute_physical_full(plan : PhysicalPlan) -> Relation raise EngineError {
  match plan {
    PhysicalScan(source) => materialise_source(source, 2147483647)
    PhysicalFilter(input, predicate) => {
      let rel = execute_physical_full(input)
      let mask = eval_bound(rel, predicate)
      let keep = keep_true_rows(mask)
      {
        names: rel.names,
        types: rel.types,
        columns: rel.columns.map(fn(column) { column.gather(keep) }),
        row_count: keep.length(),
      }
    }
    PhysicalProject(input, items) => {
      let rel = execute_physical(input)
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
    PhysicalHashAggregate(input, items, groups) =>
      execute_aggregate(execute_physical(input), items, groups)
    PhysicalMergeSort(input, keys) => {
      let rel = execute_physical(input)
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
    PhysicalLimit(input, limit, offset) => {
      let rel = execute_physical(input)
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
/// Render a physical plan, naming the algorithm each node chose.
pub fn PhysicalPlan::describe(self : PhysicalPlan) -> String {
  match self {
    PhysicalScan(source) =>
      "Scan(" +
      source.row_count().to_string() +
      " rows, " +
      source.names().length().to_string() +
      " cols)"
    PhysicalFilter(input, _) => "Filter(" + input.describe() + ")"
    PhysicalProject(input, items) =>
      "Project(" + items.length().to_string() + ", " + input.describe() + ")"
    PhysicalHashAggregate(input, items, groups) =>
      "HashAggregate(" +
      items.length().to_string() +
      " items, " +
      groups.length().to_string() +
      " groups, " +
      input.describe() +
      ")"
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
    PhysicalProject(input, items) => {
      let rel = execute_physical_bounded(input, budget)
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
    PhysicalScan(source) => materialise_source(source, budget)
    _ => execute_physical_full(plan)
  }
}

///|
/// The plan's schema with no rows, without reading any input.
fn execute_physical_empty(plan : PhysicalPlan) -> Relation raise EngineError {
  match plan {
    PhysicalLimit(input, _, _) => execute_physical_empty(input)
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
    PhysicalScan(source) => materialise_source(source, 0)
    _ => execute_physical_full(plan)
  }
}

///|
/// Execute a plan with no restriction on how much input it needs.
pub fn execute_physical(plan : PhysicalPlan) -> Relation raise EngineError {
  execute_physical_bounded(plan, 2147483647)
}
