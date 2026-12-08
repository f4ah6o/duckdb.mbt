///|
/// Comparison operators supported by scan predicate pushdown into external catalogs.
#derive(Eq, Debug)
pub(all) enum PushdownOp {
  Eq
  Neq
  Lt
  Lte
  Gt
  Gte
}

///|
/// Structured, SQL-injection-free scan predicate pushed down into an `ExternalTable`.
///
/// Column indices always refer to the `ExternalTable`'s original column order (`0 .. columns.length() - 1`),
/// regardless of `ScanPushdown::projected_columns`.
pub(all) enum PushdownFilter {
  Compare(Int32, PushdownOp, Scalar)
  IsNull(Int32)
  IsNotNull(Int32)
  InList(Int32, Array[Scalar])
  And(Array[PushdownFilter])
  Or(Array[PushdownFilter])
}

///|
/// Pushdown hints passed to `ExternalTable::scan`.
pub(all) struct ScanPushdown {
  /// Column indices to scan, or `None` when all columns are requested.
  /// When the external table has columns, at least one column is always kept so `Chunk::make`
  /// preserves `row_count > 0`.
  projected_columns : Array[Int32]?
  /// Conjunctive filters pushed down from `WHERE`.
  filters : Array[PushdownFilter]
  /// Optional upper bound on returned rows when no unpushed residual filter sits above the scan.
  limit : Int32?
}

///|
/// Empty `ScanPushdown` requesting all columns with no filters or limit.
pub fn ScanPushdown::empty() -> ScanPushdown {
  { projected_columns: None, filters: [], limit: None, }
}

///|
/// A table exposed by an attached `ExternalCatalog`.
pub(all) struct ExternalTable {
  catalog : String
  schema : String
  name : String
  columns : Array[String]
  types : Array[LogicalType]
  scan : (ScanPushdown) -> Result[Array[Chunk], EngineError]
  insert : ((Array[Chunk]) -> Result[Int64, EngineError])?
}

///|
/// Reusable external catalog attached via `Database::attach_catalog`.
pub(all) struct ExternalCatalog {
  name : String
  list_schemas : () -> Result[Array[String], EngineError]
  list_tables : (String) -> Result[Array[ExternalTable], EngineError]
  lookup_table : (String, String) -> Result[ExternalTable?, EngineError]
  on_begin : (() -> Result[Unit, EngineError])?
  on_commit : (() -> Result[Unit, EngineError])?
  on_rollback : (() -> Result[Unit, EngineError])?
  execute_ddl : ((String) -> Result[Unit, EngineError])?
}

///|
/// Whether a catalog name is one of DuckDB's built-in reserved catalog names.
fn is_reserved_catalog_name(name : String) -> Bool {
  match name.to_lower() {
    "memory" | "temp" | "system" => true
    _ => false
  }
}

///|
/// Find an attached external catalog by case-insensitive name.
fn find_external_catalog(db : Database, name : String) -> ExternalCatalog? {
  let target = name.to_lower()
  for catalog in db.external_catalogs {
    if catalog.name.to_lower() == target {
      return Some(catalog)
    }
  }
  None
}

///|
/// Attach an external catalog under `catalog.name`.
///
/// Rejects empty, reserved (`memory`, `temp`, `system`), or duplicate catalog names with
/// `EngineError::Catalog`.
pub fn Database::attach_catalog(
  self : Database,
  catalog : ExternalCatalog,
) -> Result[Unit, EngineError] {
  if catalog.name.length() == 0 {
    return Err(EngineError::Catalog(message="Catalog name cannot be empty"))
  }
  if is_reserved_catalog_name(catalog.name) {
    return Err(
      EngineError::Catalog(
        message="Cannot attach catalog with reserved name \"" +
          catalog.name +
          "\"",
      ),
    )
  }
  if find_external_catalog(self, catalog.name) is Some(_) {
    return Err(
      EngineError::Catalog(
        message="Catalog \"" + catalog.name + "\" already exists!",
      ),
    )
  }
  self.external_catalogs.push(catalog)
  Ok(())
}

///|
/// Detach an external catalog previously registered with `attach_catalog`.
pub fn Database::detach_catalog(
  self : Database,
  name : String,
) -> Result[Unit, EngineError] {
  if is_reserved_catalog_name(name) {
    return Err(
      EngineError::Catalog(
        message="Cannot detach built-in catalog \"" + name + "\"",
      ),
    )
  }
  let target = name.to_lower()
  let kept : Array[ExternalCatalog] = []
  let mut found = false
  for catalog in self.external_catalogs {
    if !found && catalog.name.to_lower() == target {
      found = true
    } else {
      kept.push(catalog)
    }
  }
  if !found {
    return Err(
      EngineError::Catalog(message="Catalog \"" + name + "\" does not exist!"),
    )
  }
  self.external_catalogs.clear()
  for catalog in kept {
    self.external_catalogs.push(catalog)
  }
  Ok(())
}

///|
/// Names of all currently attached external catalogs, in attachment order.
pub fn Database::attached_catalogs(self : Database) -> Array[String] {
  self.external_catalogs.map(fn(catalog) { catalog.name })
}

///|
/// Whether a qualifier prefix refers to one of DuckDB's built-in catalog/schema namespaces.
fn is_builtin_catalog_or_schema_prefix(name : String) -> Bool {
  match name.to_lower() {
    "memory" | "main" | "temp" | "system" => true
    _ => false
  }
}

///|
/// Result of resolving a qualified or unqualified table/view reference.
priv enum ResolvedTableTarget {
  LocalTable(Table)
  LocalView(View)
  External(ExternalTable)
}

///|
/// Validate that an `ExternalTable`'s column names and types vectors have equal lengths.
fn validate_external_table_schema(
  ext : ExternalTable,
) -> Unit raise EngineError {
  if ext.columns.length() != ext.types.length() {
    raise EngineError::Internal(
      message="external table '" +
        ext.catalog +
        "." +
        ext.schema +
        "." +
        ext.name +
        "' has " +
        ext.columns.length().to_string() +
        " columns and " +
        ext.types.length().to_string() +
        " types",
    )
  }
}

///|
/// Look up an external table in `catalog_name.schema_name.table_name`.
fn lookup_external_table(
  db : Database,
  catalog_name : String,
  schema_name : String,
  table_name : String,
) -> ExternalTable raise EngineError {
  let catalog = match find_external_catalog(db, catalog_name) {
    Some(found) => found
    None =>
      raise EngineError::Catalog(
        message="Catalog \"" + catalog_name + "\" does not exist!",
      )
  }
  match (catalog.lookup_table)(schema_name, table_name) {
    Ok(Some(ext)) => {
      validate_external_table_schema(ext)
      ext
    }
    Ok(None) =>
      raise EngineError::Catalog(
        message="Table with name " +
          table_name +
          " does not exist in " +
          catalog_name +
          "." +
          schema_name +
          "!",
      )
    Err(err) => raise err
  }
}

///|
/// Resolve a structured qualifier path (`[table]`, `[catalog, table]`, `[catalog, schema, table]`)
/// against local & external catalogs without splitting quoted identifiers on `.`.
fn resolve_table_target_parts(
  db : Database,
  path : Array[String],
  raw_name : String,
) -> ResolvedTableTarget raise EngineError {
  let parts = if path.is_empty() { [raw_name] } else { path }
  if parts.length() == 1 {
    let name = parts[0]
    match db.find_table(name) {
      Some(table) => LocalTable(table)
      None =>
        match db.find_view(name) {
          Some(view) => LocalView(view)
          None =>
            raise EngineError::Catalog(
              message="table '" + name + "' does not exist",
            )
        }
    }
  } else if parts.length() == 2 {
    let prefix = parts[0]
    let table_name = parts[1]
    match prefix.to_lower() {
      "temp" =>
        match find_table_layer(db, table_name, true) {
          Some(table) => LocalTable(table)
          None =>
            match find_view_layer(db, table_name, true) {
              Some(view) => LocalView(view)
              None =>
                raise EngineError::Catalog(
                  message="table '" + raw_name + "' does not exist",
                )
            }
        }
      "main" | "memory" =>
        match find_table_layer(db, table_name, false) {
          Some(table) => LocalTable(table)
          None =>
            match find_view_layer(db, table_name, false) {
              Some(view) => LocalView(view)
              None =>
                raise EngineError::Catalog(
                  message="table '" + raw_name + "' does not exist",
                )
            }
        }
      "system" =>
        raise EngineError::Catalog(
          message="table '" + raw_name + "' does not exist",
        )
      _ => External(lookup_external_table(db, prefix, "main", table_name))
    }
  } else if parts.length() == 3 {
    let catalog_name = parts[0]
    let schema_name = parts[1]
    let table_name = parts[2]
    match catalog_name.to_lower() {
      "memory" =>
        if schema_name.to_lower() == "main" {
          match find_table_layer(db, table_name, false) {
            Some(table) => LocalTable(table)
            None =>
              match find_view_layer(db, table_name, false) {
                Some(view) => LocalView(view)
                None =>
                  raise EngineError::Catalog(
                    message="table '" + raw_name + "' does not exist",
                  )
              }
          }
        } else {
          raise EngineError::Catalog(
            message="Schema with name " +
              schema_name +
              " does not exist in memory!",
          )
        }
      "temp" =>
        if schema_name.to_lower() == "main" {
          match find_table_layer(db, table_name, true) {
            Some(table) => LocalTable(table)
            None =>
              match find_view_layer(db, table_name, true) {
                Some(view) => LocalView(view)
                None =>
                  raise EngineError::Catalog(
                    message="table '" + raw_name + "' does not exist",
                  )
              }
          }
        } else {
          raise EngineError::Catalog(
            message="Schema with name " +
              schema_name +
              " does not exist in temp!",
          )
        }
      "system" =>
        raise EngineError::Catalog(
          message="table '" + raw_name + "' does not exist",
        )
      _ =>
        External(
          lookup_external_table(db, catalog_name, schema_name, table_name),
        )
    }
  } else {
    raise EngineError::Catalog(
      message="table '" + raw_name + "' does not exist",
    )
  }
}

///|
/// Drop a local (`temp` / `main`) or external table/view with structured qualifier parts.
fn execute_drop_object(
  db : Database,
  is_view : Bool,
  raw_name : String,
  path : Array[String],
  if_exists : Bool,
) -> QueryOutput raise EngineError {
  let parts = if path.is_empty() { [raw_name] } else { path }
  let drop_layer = fn(
    name : String,
    temp_only : Bool?,
  ) -> Unit raise EngineError {
    if is_view {
      let found = match temp_only {
        Some(true) => {
          let f = forget_view_layer(db, name, true)
          if f {
            notify_local_view_write(name, true)
          }
          f
        }
        Some(false) => {
          let f = forget_view_layer(db, name, false)
          if f {
            notify_local_view_write(name, false)
          }
          f
        }
        None => {
          let f_temp = forget_view_layer(db, name, true)
          if f_temp {
            notify_local_view_write(name, true)
            true
          } else {
            let f_perm = forget_view_layer(db, name, false)
            if f_perm {
              notify_local_view_write(name, false)
            }
            f_perm
          }
        }
      }
      if !found {
        let wrong_kind = match temp_only {
          Some(layer) => find_table_layer(db, name, layer) is Some(_)
          None =>
            find_table_layer(db, name, true) is Some(_) ||
            find_table_layer(db, name, false) is Some(_)
        }
        if wrong_kind {
          raise EngineError::Catalog(
            message="Existing object '" +
              name +
              "' is of type Table, trying to drop type View",
          )
        }
        if !if_exists {
          raise EngineError::Catalog(
            message="view '" + raw_name + "' does not exist",
          )
        }
      }
    } else {
      let found = match temp_only {
        Some(true) => {
          let f = forget_table_layer(db, name, true)
          if f {
            notify_local_table_write(name, true)
          }
          f
        }
        Some(false) => {
          let f = forget_table_layer(db, name, false)
          if f {
            notify_local_table_write(name, false)
          }
          f
        }
        None => {
          let f_temp = forget_table_layer(db, name, true)
          if f_temp {
            notify_local_table_write(name, true)
            true
          } else {
            let f_perm = forget_table_layer(db, name, false)
            if f_perm {
              notify_local_table_write(name, false)
            }
            f_perm
          }
        }
      }
      if !found {
        let wrong_kind = match temp_only {
          Some(layer) => find_view_layer(db, name, layer) is Some(_)
          None =>
            find_view_layer(db, name, true) is Some(_) ||
            find_view_layer(db, name, false) is Some(_)
        }
        if wrong_kind {
          raise EngineError::Catalog(
            message="Existing object '" +
              name +
              "' is of type View, trying to drop type Table",
          )
        }
        if !if_exists {
          raise EngineError::Catalog(
            message="table '" + raw_name + "' does not exist",
          )
        }
      }
    }
  }

  let drop_external = fn(catalog_name : String) -> Unit raise EngineError {
    let cat = match find_external_catalog(db, catalog_name) {
      Some(found) => found
      None =>
        raise EngineError::Catalog(
          message="Catalog \"" + catalog_name + "\" does not exist!",
        )
    }
    let kind_kw = if is_view { "VIEW" } else { "TABLE" }
    match cat.execute_ddl {
      Some(cb) => {
        notify_external_catalog_used(cat.name)
        let if_clause = if if_exists { "IF EXISTS " } else { "" }
        let ddl = "DROP " +
          kind_kw +
          " " +
          if_clause +
          parts.map(quote_sql_ident).join(".")
        match cb(ddl) {
          Ok(_) => ()
          Err(err) => raise err
        }
      }
      None =>
        raise EngineError::NotSupported(
          feature="DROP " + kind_kw + " on external catalog '" + cat.name + "'",
          detail="this external catalog does not provide execute_ddl",
        )
    }
  }

  if parts.length() == 1 {
    drop_layer(parts[0], None)
  } else if parts.length() == 2 {
    match parts[0].to_lower() {
      "temp" => drop_layer(parts[1], Some(true))
      "main" | "memory" => drop_layer(parts[1], Some(false))
      "system" =>
        raise EngineError::Catalog(
          message="cannot drop system catalog object '" + raw_name + "'",
        )
      _ => drop_external(parts[0])
    }
  } else if parts.length() == 3 {
    match parts[0].to_lower() {
      "temp" =>
        if parts[1].to_lower() == "main" {
          drop_layer(parts[2], Some(true))
        } else {
          raise EngineError::Catalog(
            message="Schema with name " + parts[1] + " does not exist in temp!",
          )
        }
      "memory" =>
        if parts[1].to_lower() == "main" {
          drop_layer(parts[2], Some(false))
        } else {
          raise EngineError::Catalog(
            message="Schema with name " +
              parts[1] +
              " does not exist in memory!",
          )
        }
      "system" =>
        raise EngineError::Catalog(
          message="cannot drop system catalog object '" + raw_name + "'",
        )
      _ => drop_external(parts[0])
    }
  } else {
    raise EngineError::Catalog(
      message="object '" + raw_name + "' does not exist",
    )
  }
  QueryOutput::empty()
}

///|
/// Column names produced by an `ExternalTable` scan under `pushdown.projected_columns`.
fn projected_external_names(
  ext : ExternalTable,
  pushdown : ScanPushdown,
) -> Array[String] {
  match pushdown.projected_columns {
    None => ext.columns.copy()
    Some(indices) => {
      let out : Array[String] = []
      for index in indices {
        if index >= 0 && index < ext.columns.length() {
          out.push(ext.columns[index])
        }
      }
      out
    }
  }
}

///|
/// Column types produced by an `ExternalTable` scan under `pushdown.projected_columns`.
fn projected_external_types(
  ext : ExternalTable,
  pushdown : ScanPushdown,
) -> Array[LogicalType] {
  match pushdown.projected_columns {
    None => ext.types.copy()
    Some(indices) => {
      let out : Array[LogicalType] = []
      for index in indices {
        if index >= 0 && index < ext.types.length() {
          out.push(ext.types[index])
        }
      }
      out
    }
  }
}

///|
/// Validate that a single chunk returned by `ExternalTable::scan` matches projected types.
fn validate_external_chunk_schema(
  ext : ExternalTable,
  types : Array[LogicalType],
  chunk : Chunk,
) -> Unit raise EngineError {
  validate_external_table_schema(ext)
  if chunk.row_count < 0 {
    raise EngineError::Internal(
      message="external scan '" +
        ext.catalog +
        "." +
        ext.schema +
        "." +
        ext.name +
        "' returned negative row_count " +
        chunk.row_count.to_string(),
    )
  }
  let width = types.length()
  if chunk.columns.length() != width || chunk.types.length() != width {
    raise EngineError::Internal(
      message="external scan '" +
        ext.catalog +
        "." +
        ext.schema +
        "." +
        ext.name +
        "' returned " +
        chunk.columns.length().to_string() +
        " columns, expected " +
        width.to_string(),
    )
  }
  for c = 0; c < width; c = c + 1 {
    let column = chunk.columns[c]
    if chunk.types[c] != types[c] || column.logical_type != types[c] {
      raise EngineError::Internal(
        message="external scan '" +
          ext.catalog +
          "." +
          ext.schema +
          "." +
          ext.name +
          "' column " +
          c.to_string() +
          " type mismatch: expected " +
          types[c].sql_name() +
          ", got " +
          chunk.types[c].sql_name(),
      )
    }
    let payload_length = column.kind.row_count()
    if column.length != chunk.row_count ||
      column.offset < 0 ||
      column.offset > payload_length ||
      chunk.row_count > payload_length - column.offset ||
      column.validity.length != payload_length ||
      column.validity.words.length() != bitmap_word_count(payload_length) {
      raise EngineError::Internal(
        message="external scan '" +
          ext.catalog +
          "." +
          ext.schema +
          "." +
          ext.name +
          "' returned invalid column slice at column " +
          c.to_string(),
      )
    }
  }
}

///|
/// Convert a slice `[start, start + length)` of one validated external chunk into a `Relation`.
fn external_chunk_slice_to_relation(
  ext : ExternalTable,
  pushdown : ScanPushdown,
  chunk : Chunk,
  start : Int32,
  length : Int32,
) -> Relation raise EngineError {
  let names = projected_external_names(ext, pushdown)
  let types = projected_external_types(ext, pushdown)
  validate_external_chunk_schema(ext, types, chunk)
  let columns : Array[Column] = []
  for col in chunk.columns {
    columns.push(col.slice(start, length))
  }
  { names, types, columns, row_count: length, }
}

///|
/// Validate chunks returned by `ExternalTable::scan` and assemble a `Relation`.
fn external_chunks_to_relation(
  ext : ExternalTable,
  pushdown : ScanPushdown,
  chunks : Array[Chunk],
) -> Relation raise EngineError {
  let names = projected_external_names(ext, pushdown)
  let types = projected_external_types(ext, pushdown)
  let non_empty : Array[Chunk] = []
  for chunk in chunks {
    check_active_cancel()
    validate_external_chunk_schema(ext, types, chunk)
    if chunk.row_count > 0 {
      non_empty.push(chunk)
    }
  }
  if non_empty.length() == 0 {
    return {
      names,
      types,
      columns: types.map(fn(t) { Column::nulls(t, 0) }),
      row_count: 0,
    }
  }
  if non_empty.length() == 1 {
    return {
      names,
      types,
      columns: non_empty[0].columns,
      row_count: non_empty[0].row_count,
    }
  }
  let mut total_rows = 0
  for chunk in non_empty {
    total_rows = total_rows + chunk.row_count
  }
  let columns : Array[Column] = []
  let width = types.length()
  for c = 0; c < width; c = c + 1 {
    check_active_cancel()
    let values : Array[Scalar] = Array::make(total_rows, Scalar::Null)
    let mut offset = 0
    for chunk in non_empty {
      let col = chunk.columns[c]
      for r = 0; r < chunk.row_count; r = r + 1 {
        if (r & 2047) == 0 {
          check_active_cancel()
        }
        values[offset + r] = col.value_at(r)
      }
      offset = offset + chunk.row_count
    }
    columns.push(column_from_scalars(types[c], values))
  }
  { names, types, columns, row_count: total_rows, }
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
/// Cast and push staged row values into `ExternalTable.insert`.
fn push_external_insert_rows(
  db : Database,
  ext : ExternalTable,
  staged : Array[Array[Scalar]],
) -> QueryOutput raise EngineError {
  let insert_fn = match ext.insert {
    Some(handler) => handler
    None =>
      raise EngineError::NotSupported(
        feature="INSERT into read-only external table '" +
          ext.catalog +
          "." +
          ext.schema +
          "." +
          ext.name +
          "'",
        detail="this external table does not provide an insert handler",
      )
  }
  let rel = Relation::from_rows(ext.columns, ext.types, staged)
  let chunks = relation_to_chunks(rel, db.vector_size)
  notify_external_catalog_used(ext.catalog)
  match insert_fn(chunks) {
    Ok(_) => QueryOutput::empty()
    Err(err) => raise err
  }
}

///|
/// Execute `INSERT INTO <external_table> ... SELECT ...`.
fn execute_insert_select_external(
  db : Database,
  ext : ExternalTable,
  table_label : String,
  columns : Array[String],
  by_name : Bool,
  output : QueryOutput,
) -> QueryOutput raise EngineError {
  if ext.insert is None {
    raise EngineError::NotSupported(
      feature="INSERT into read-only external table '" +
        ext.catalog +
        "." +
        ext.schema +
        "." +
        ext.name +
        "'",
      detail="this external table does not provide an insert handler",
    )
  }
  let width = ext.columns.length()
  let indices : Array[Int32] = []
  if by_name {
    let seen : Array[String] = []
    for name in output.names {
      for earlier in seen {
        if earlier.to_lower() == name.to_lower() {
          raise EngineError::Binder(
            message="Duplicate column name \"" + name + "\" in INSERT",
          )
        }
      }
      seen.push(name)
      match find_name(ext.columns, name) {
        Some(index) => indices.push(index)
        None =>
          raise EngineError::Binder(
            message="Table \"" +
              table_label +
              "\" does not have a column with name \"" +
              name +
              "\"",
          )
      }
    }
  } else if columns.length() > 0 {
    if output.names.length() != columns.length() {
      raise EngineError::Binder(
        message="Column name/value mismatch for insert on \"" +
          table_label +
          "\": expected " +
          columns.length().to_string() +
          " columns but " +
          output.names.length().to_string() +
          " values were supplied",
      )
    }
    for index in resolve_insert_columns(table_label, ext.columns, columns) {
      indices.push(index)
    }
  } else {
    if output.names.length() != width {
      raise EngineError::Binder(
        message="table '" +
          table_label +
          "' has " +
          width.to_string() +
          " columns but " +
          output.names.length().to_string() +
          " values were supplied",
      )
    }
    for c = 0; c < width; c = c + 1 {
      indices.push(c)
    }
  }
  let staged : Array[Array[Scalar]] = []
  for chunk in output.chunks {
    check_active_cancel()
    for r = 0; r < chunk.row_count; r = r + 1 {
      if (r & 2047) == 0 {
        check_active_cancel()
      }
      let stored : Array[Scalar] = Array::make(width, Scalar::Null)
      for c = 0; c < output.names.length(); c = c + 1 {
        let target_index = indices[c]
        let from = output.types[c]
        let to = ext.types[target_index]
        let value = chunk.value_at(r, c)
        stored[target_index] = if from == to {
          value
        } else {
          cast_scalar(value, from, to)
        }
      }
      staged.push(stored)
    }
  }
  push_external_insert_rows(db, ext, staged)
}

///|
/// Execute `INSERT INTO <external_table> VALUES (...)`.
fn execute_insert_values_external(
  db : Database,
  ext : ExternalTable,
  table_label : String,
  columns : Array[String],
  rows : Array[Array[Expr]],
) -> QueryOutput raise EngineError {
  if ext.insert is None {
    raise EngineError::NotSupported(
      feature="INSERT into read-only external table '" +
        ext.catalog +
        "." +
        ext.schema +
        "." +
        ext.name +
        "'",
      detail="this external table does not provide an insert handler",
    )
  }
  let table_width = ext.columns.length()
  let width = if columns.length() == 0 { table_width } else { columns.length() }
  let target_indices = if columns.length() == 0 {
    Array::makei(table_width, fn(i) { i })
  } else {
    resolve_insert_columns(table_label, ext.columns, columns)
  }
  let staged : Array[Array[Scalar]] = []
  let unit = Relation::unit(1)
  for row_idx = 0; row_idx < rows.length(); row_idx = row_idx + 1 {
    if (row_idx & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[row_idx]
    if row.length() != width {
      raise EngineError::Binder(
        message="INSERT has " +
          row.length().to_string() +
          " values but the table expects " +
          width.to_string(),
      )
    }
    let stored : Array[Scalar] = Array::make(table_width, Scalar::Null)
    for i = 0; i < row.length(); i = i + 1 {
      let target_index = target_indices[i]
      let (scalar, scalar_type) = match row[i] {
        Literal(value~, logical_type~) => (value, logical_type)
        _ => {
          let value_column = eval_expr(unit, resolve_sequence_expr(db, row[i]))
          (value_column.value_at(0), value_column.logical_type)
        }
      }
      stored[target_index] = cast_scalar(
        scalar,
        scalar_type,
        ext.types[target_index],
      )
    }
    staged.push(stored)
  }
  push_external_insert_rows(db, ext, staged)
}
