///|
/// Where a plan reads its rows from.
pub(all) enum PlanSource {
  /// A table, read lazily in whatever quantity the plan needs.
  SourceTable(Table)
  /// An already-materialised relation: `VALUES`, or `SELECT` without `FROM`.
  SourceRelation(Relation)
}

///|
/// Column names of a source, without reading any rows.
pub fn PlanSource::names(self : PlanSource) -> Array[String] {
  match self {
    SourceTable(table) => table.columns
    SourceRelation(relation) => relation.names
  }
}

///|
/// Column types of a source, without reading any rows.
pub fn PlanSource::types(self : PlanSource) -> Array[LogicalType] {
  match self {
    SourceTable(table) => table.types
    SourceRelation(relation) => relation.types
  }
}

///|
/// Row count of a source, without materialising it.
pub fn PlanSource::row_count(self : PlanSource) -> Int32 {
  match self {
    SourceTable(table) => table.rows.length()
    SourceRelation(relation) => relation.row_count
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
pub(all) enum LogicalPlan {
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
    PScan(source) =>
      "Scan(" +
      source.row_count().to_string() +
      " rows, " +
      source.names().length().to_string() +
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
  let source = build_plan_source(db, stmt.from)
  let source_schema : Schema = { names: source.names(), types: source.types(), }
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
    let groups = resolve_group_aliases(stmt.items, stmt.group_by)
    for group in groups {
      ignore(bind_expr(source_schema, group))
    }
    PAggregate(filtered, stmt.items, groups)
  } else {
    let items : Array[PlanItem] = []
    let mut position = 0
    for item in stmt.items {
      match item {
        Star =>
          for c = 0; c < source_schema.names.length(); c = c + 1 {
            items.push({
              bound: BColumn(c, source_schema.types[c]),
              name: source_schema.names[c],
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
    PScan(source) => source.names()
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
    PScan(source) => source.types()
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

///|
/// Execute a logical plan by lowering it to a physical plan first.
///
/// Kept as the entry point tests and callers use, but it no longer interprets the logical
/// tree directly: lowering is where an optimizer will later rewrite the plan, and keeping one
/// path means there is no second implementation to drift.
pub fn execute_plan(plan : LogicalPlan) -> Relation raise EngineError {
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

///|
/// Row indices whose predicate is exactly TRUE.
///
/// The predicate column has just been computed in typed form; reading it back through
/// `value_at` builds a `Scalar` per row for a boolean that is already a bit in a
/// `FixedArray[Bool]`. That is the same boxing this work removed from the evaluator, one step
/// later, and it was most of what remained of the filter's cost.
fn keep_true_rows(mask : Column) -> Array[Int32] {
  let keep : Array[Int32] = []
  match mask.kind {
    Flat(ColumnData::Bool(values)) =>
      for i = 0; i < mask.row_count(); i = i + 1 {
        // NULL is not TRUE: only an exactly-true row survives WHERE.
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
/// Resolve the FROM clause into something a plan can read.
///
/// A table stays a table: only its name and schema are consulted here, so no rows are read until
/// an operator asks for them. `VALUES` is not stored anywhere, so it is materialised as before.
pub fn build_plan_source(
  db : Database,
  from : FromSource?,
) -> PlanSource raise EngineError {
  match from {
    None => SourceRelation(Relation::unit(1))
    Some(TableRef(name~, ..)) =>
      match db.find_table(name) {
        Some(table) => SourceTable(table)
        None =>
          raise EngineError::Catalog(
            message="table '" + name + "' does not exist",
          )
      }
    Some(ValuesRef(rows~, column_names~, ..)) =>
      SourceRelation(eval_values(rows, column_names))
  }
}

///|
/// Materialise the first `limit` rows of a source.
///
/// This is what makes a LIMIT cheap: only the rows the caller asked for are transposed, instead
/// of every row of the table.
pub fn materialise_source(source : PlanSource, limit : Int32) -> Relation {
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
      let total = table.rows.length()
      let count = if limit < total { limit } else { total }
      let width = table.columns.length()
      // Typed columns are filled straight from the rows. Going through an intermediate
      // `Array[Scalar]` meant every cell was written twice and then scanned again for validity;
      // a null is known at the moment the value is read, so one pass suffices.
      if table.typed is None || table.typed_dirty {
        table.typed = Some(
          Array::makei(width, fn(c) {
            column_from_table_rows(
              table.types[c],
              table.rows,
              c,
              table.rows.length(),
            )
          }),
        )
        table.typed_dirty = false
      }
      let built = table.typed.unwrap()
      let columns : Array[Column] = built.map(fn(column) {
        if count < column.row_count() {
          column.slice(0, count)
        } else {
          column
        }
      })
      { names: table.columns, types: table.types, columns, row_count: count, }
    }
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
) -> Array[Expr] {
  let resolved : Array[Expr] = []
  for group in group_by {
    let replacement = match group {
      Column(name~, qualifier~) => {
        let target = name.to_lower()
        let mut found : Expr? = None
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
            Star => ()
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
/// Build one column straight from the stored rows.
///
/// The integer, floating and boolean cases dominate real tables, and for those the value and its
/// nullness are read together, so a single pass produces both the typed array and the validity
/// bitmap. Anything else falls back to the general path, which keeps the type switch in one place:
/// duplicating it here would let two encodings of `Decimal` and `HugeInt` drift apart, which is
/// precisely what the exact-numeric work exists to prevent.
fn column_from_table_rows(
  ty : LogicalType,
  rows : Array[Array[Scalar]],
  index : Int32,
  count : Int32,
) -> Column {
  let validity = ValidityBitmap::new(count, true)
  match ty {
    Integer | TinyInt | SmallInt | Date => {
      let values = Array::makei(count, fn(_) { 0 })
      for i = 0; i < count; i = i + 1 {
        match rows[i][index] {
          Int(v) => values[i] = v.to_int()
          Date(d) => values[i] = d
          Null => validity.set(i, false)
          _ => validity.set(i, false)
        }
      }
      Column::from_data_with_validity(
        ty,
        ColumnData::Int32(FixedArray::from_array(values)),
        validity,
      )
    }
    BigInt | Timestamp => {
      let values = Array::makei(count, fn(_) { 0L })
      for i = 0; i < count; i = i + 1 {
        match rows[i][index] {
          Int(v) => values[i] = v
          Timestamp(v) => values[i] = v
          Null => validity.set(i, false)
          _ => validity.set(i, false)
        }
      }
      Column::from_data_with_validity(
        ty,
        ColumnData::Int64(FixedArray::from_array(values)),
        validity,
      )
    }
    Double | Float => {
      let values = Array::makei(count, fn(_) { 0.0 })
      for i = 0; i < count; i = i + 1 {
        match rows[i][index] {
          Double(d) => values[i] = d
          Float(x) => values[i] = Float::to_double(x)
          Null => validity.set(i, false)
          _ => validity.set(i, false)
        }
      }
      Column::from_data_with_validity(
        ty,
        ColumnData::Double(FixedArray::from_array(values)),
        validity,
      )
    }
    Boolean => {
      let values = Array::makei(count, fn(_) { false })
      for i = 0; i < count; i = i + 1 {
        match rows[i][index] {
          Bool(b) => values[i] = b
          _ => validity.set(i, false)
        }
      }
      Column::from_data_with_validity(
        ty,
        ColumnData::Bool(FixedArray::from_array(values)),
        validity,
      )
    }
    _ => {
      let collected : Array[Scalar] = []
      for i = 0; i < count; i = i + 1 {
        collected.push(rows[i][index])
      }
      column_from_scalars(ty, collected)
    }
  }
}
