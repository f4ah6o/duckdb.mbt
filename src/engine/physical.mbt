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
      let rel = execute_physical_full(input)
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
      execute_aggregate(execute_physical_full(input), items, groups)
    PhysicalMergeSort(input, keys) => {
      let rel = execute_physical_full(input)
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
    PhysicalFilter(input, predicate) => {
      // A filter cannot honour a row budget directly: it must read until it has found enough
      // matching rows, which is not known in advance. Read in batches and double until either
      // enough rows match or the input runs out. Re-reading overlaps on purpose -- the
      // alternative is a resumable scan, which is the next step, not this one.
      let mut read : Int32 = if budget < 1024 { budget } else { 1024 }
      let mut result : Relation? = None
      while result is None {
        let scanned = execute_physical_bounded(input, read)
        let mask = eval_bound(scanned, predicate)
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
        if mask.validity.is_valid(i) && values[i.to_int()] {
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
      PhysicalProject(PhysicalLimit(input, limit, offset), items)
    PhysicalFilter(input, predicate) =>
      PhysicalFilter(optimize_physical(input), predicate)
    PhysicalProject(input, items) =>
      PhysicalProject(optimize_physical(input), items)
    PhysicalHashAggregate(input, items, groups) =>
      PhysicalHashAggregate(optimize_physical(input), items, groups)
    PhysicalMergeSort(input, keys) =>
      PhysicalMergeSort(optimize_physical(input), keys)
    PhysicalLimit(input, limit, offset) =>
      PhysicalLimit(optimize_physical(input), limit, offset)
    PhysicalScan(source) => PhysicalScan(source)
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
pub fn execute_physical(plan : PhysicalPlan) -> Relation raise EngineError {
  execute_physical_bounded(plan, 2147483647)
}

///|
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
    PhysicalScan(source) =>
      if source.row_count > budget {
        {
          names: source.names,
          types: source.types,
          columns: source.columns.map(fn(column) { column.slice(0, budget) }),
          row_count: budget,
        }
      } else {
        source
      }
    // Filter, aggregate and sort need their whole input, so the bound cannot help them.
    _ => execute_physical_full(plan)
  }
}

///|
/// A relation with the plan's schema and no rows, without reading any input.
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
    PhysicalScan(source) =>
      {
        names: source.names,
        types: source.types,
        columns: source.columns.map(fn(column) { column.slice(0, 0) }),
        row_count: 0,
      }
    _ => execute_physical_full(plan)
  }
}
