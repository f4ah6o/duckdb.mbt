///|
/// Parse one statement and require the input to be exhausted.
fn parse_sql(sql : String) -> Result[Statement, EngineError] {
  parse_sql_with(sql, false)
}

///|
/// Result type of a scalar call from argument TYPES alone, or an explicit refusal.
///
/// This is the entry point for callers that know only the types. It is exactly
/// `scalar_type_for_call` with no literals, so a function that needs one refuses by name rather
/// than inventing a result type.
fn scalar_type(
  name : String,
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  scalar_type_for_call(
    name,
    arg_types.map(fn(type_) { { type_, literal: None, } }),
  )
}

///|
/// A compact rendering of the plan, outermost first.
///
/// Exists so tests can assert the *shape* of a query rather than only its rows: a plan that
/// silently lost a filter would still return plausible rows for many inputs.
fn LogicalPlan::describe(self : LogicalPlan) -> String {
  match self {
    PScan(SourceExternal(ext, pushdown)) =>
      describe_external_scan(ext, pushdown)
    PScan(source) =>
      "Scan(" +
      source.row_count().to_string() +
      " rows, " +
      source.display_width().to_string() +
      " cols)"
    PFilter(input, _) => "Filter(" + input.describe() + ")"
    PProject(input, items) =>
      "Project(" + items.length().to_string() + ", " + input.describe() + ")"
    PUnnest(input, items) =>
      "Unnest(" + items.length().to_string() + ", " + input.describe() + ")"
    PDistinct(input) => "Distinct(" + input.describe() + ")"
    PAggregate(input, items, groups) =>
      "Aggregate(" +
      items.length().to_string() +
      " items, " +
      groups.length().to_string() +
      " groups, " +
      input.describe() +
      ")"
    PWindow(input, specs) =>
      "Window(" + specs.length().to_string() + ", " + input.describe() + ")"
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
    PLimitPercent(input, percent, offset) =>
      "LimitPercent(" +
      percent.to_string() +
      ", " +
      offset.to_string() +
      ", " +
      input.describe() +
      ")"
    PSetOp(left, right, kind) =>
      (match kind {
        Union => "Union("
        UnionAll => "UnionAll("
        Intersect => "Intersect("
        Except => "Except("
        IntersectAll => "IntersectAll("
        ExceptAll => "ExceptAll("
      }) +
      left.describe() +
      ", " +
      right.describe() +
      ")"
    PJoin(left, right, spec) =>
      "Join(" +
      join_type_name(spec.kind) +
      ", " +
      left.describe() +
      ", " +
      right.describe() +
      ")"
  }
}

///|
/// Render a physical plan, naming the algorithm each node chose.
fn PhysicalPlan::describe(self : PhysicalPlan) -> String {
  match self {
    PhysicalScan(SourceExternal(ext, pushdown)) =>
      describe_external_scan(ext, pushdown)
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
    PhysicalTopN(input, keys, limit, offset) =>
      "TopN(" +
      keys.length().to_string() +
      ", " +
      limit.to_string() +
      ", " +
      offset.to_string() +
      ", " +
      input.describe() +
      ")"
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
    PhysicalHashJoin(left, right, spec) =>
      "HashJoin(" +
      join_type_name(spec.kind) +
      ", " +
      left.describe() +
      ", " +
      right.describe() +
      ")"
    PhysicalNestedLoopJoin(left, right, spec) =>
      "NestedLoopJoin(" +
      join_type_name(spec.kind) +
      ", " +
      left.describe() +
      ", " +
      right.describe() +
      ")"
  }
}

///|
/// Render a compact description of a `PushdownOp`.
fn pushdown_op_symbol(op : PushdownOp) -> String {
  match op {
    Eq => "="
    Neq => "!="
    Lt => "<"
    Lte => "<="
    Gt => ">"
    Gte => ">="
  }
}

///|
/// Render a compact description of a `PushdownFilter` for plan `describe()`.
fn describe_pushdown_filter(filter : PushdownFilter) -> String {
  match filter {
    Compare(col, op, scalar) =>
      "col" +
      col.to_string() +
      " " +
      pushdown_op_symbol(op) +
      " " +
      scalar.to_canonical_string()
    IsNull(col) => "col" + col.to_string() + " IS NULL"
    IsNotNull(col) => "col" + col.to_string() + " IS NOT NULL"
    InList(col, values) =>
      "col" +
      col.to_string() +
      " IN (" +
      values.map(fn(v) { v.to_canonical_string() }).join(", ") +
      ")"
    And(parts) => "(" + parts.map(describe_pushdown_filter).join(" AND ") + ")"
    Or(parts) => "(" + parts.map(describe_pushdown_filter).join(" OR ") + ")"
  }
}

///|
/// Render an external table scan with pushed-down columns, filters, and limit.
fn describe_external_scan(
  ext : ExternalTable,
  pushdown : ScanPushdown,
) -> String {
  let cols_desc = match pushdown.projected_columns {
    None => "all"
    Some(cols) => "[" + cols.map(fn(c) { c.to_string() }).join(",") + "]"
  }
  let filters_desc = if pushdown.filters.length() == 0 {
    "[]"
  } else {
    "[" + pushdown.filters.map(describe_pushdown_filter).join(", ") + "]"
  }
  let limit_desc = match pushdown.limit {
    None => "none"
    Some(n) => n.to_string()
  }
  "ExternalScan(" +
  ext.catalog +
  "." +
  ext.schema +
  "." +
  ext.name +
  ", cols=" +
  cols_desc +
  ", filters=" +
  filters_desc +
  ", limit=" +
  limit_desc +
  ")"
}

///|
fn join_type_name(kind : JoinType) -> String {
  match kind {
    JoinInner => "INNER"
    JoinLeft => "LEFT"
    JoinRight => "RIGHT"
    JoinFull => "FULL"
    JoinCross => "CROSS"
    JoinPositional => "POSITIONAL"
  }
}

///|
/// How many columns a scan displays: the visible ones.
///
/// Used by `describe` only. A plan's shape is about the query's columns, and the hidden row
/// identity is not one of them, so it must not make every table scan look one column wider.
fn PlanSource::display_width(self : PlanSource) -> Int32 {
  match self {
    SourceTable(table) => table.columns.length()
    SourceRelation(relation) => relation.names.length()
    SourceRange(_) => 1
    SourceExternal(ext, pushdown) =>
      projected_external_names(ext, pushdown).length()
  }
}
