///|
/// Per-connection session settings snapshot/buffer isolated from sibling connections.
priv struct SessionSettings {
  mut regex_match_operator_full : Bool
  mut order_by_non_integer_literal : Bool
  mut scalar_subquery_error_on_multiple_rows : Bool
  mut integer_division : Bool
  mut ieee_floating_point_ops : Bool
  mut error_on_division_by_zero : Bool
  mut default_order_descending : Bool
  mut default_collation : String
  mut max_expression_depth : Int32
}

///|
fn SessionSettings::from_database(db : Database) -> SessionSettings {
  {
    regex_match_operator_full: db.regex_match_operator_full,
    order_by_non_integer_literal: db.order_by_non_integer_literal,
    scalar_subquery_error_on_multiple_rows: db.scalar_subquery_error_on_multiple_rows,
    integer_division: db.integer_division,
    ieee_floating_point_ops: db.ieee_floating_point_ops,
    error_on_division_by_zero: db.error_on_division_by_zero,
    default_order_descending: db.default_order_descending,
    default_collation: db.default_collation,
    max_expression_depth: db.max_expression_depth,
  }
}

///|
fn SessionSettings::copy(self : SessionSettings) -> SessionSettings {
  {
    regex_match_operator_full: self.regex_match_operator_full,
    order_by_non_integer_literal: self.order_by_non_integer_literal,
    scalar_subquery_error_on_multiple_rows: self.scalar_subquery_error_on_multiple_rows,
    integer_division: self.integer_division,
    ieee_floating_point_ops: self.ieee_floating_point_ops,
    error_on_division_by_zero: self.error_on_division_by_zero,
    default_order_descending: self.default_order_descending,
    default_collation: self.default_collation,
    max_expression_depth: self.max_expression_depth,
  }
}

///|
fn SessionSettings::apply_to_db(self : SessionSettings, db : Database) -> Unit {
  db.regex_match_operator_full = self.regex_match_operator_full
  db.order_by_non_integer_literal = self.order_by_non_integer_literal
  db.scalar_subquery_error_on_multiple_rows = self.scalar_subquery_error_on_multiple_rows
  db.integer_division = self.integer_division
  db.ieee_floating_point_ops = self.ieee_floating_point_ops
  db.error_on_division_by_zero = self.error_on_division_by_zero
  db.default_order_descending = self.default_order_descending
  db.default_collation = self.default_collation
  db.max_expression_depth = self.max_expression_depth
}

///|
fn SessionSettings::capture_from_db(
  self : SessionSettings,
  db : Database,
) -> Unit {
  self.regex_match_operator_full = db.regex_match_operator_full
  self.order_by_non_integer_literal = db.order_by_non_integer_literal
  self.scalar_subquery_error_on_multiple_rows = db.scalar_subquery_error_on_multiple_rows
  self.integer_division = db.integer_division
  self.ieee_floating_point_ops = db.ieee_floating_point_ops
  self.error_on_division_by_zero = db.error_on_division_by_zero
  self.default_order_descending = db.default_order_descending
  self.default_collation = db.default_collation
  self.max_expression_depth = db.max_expression_depth
}

///|
/// Snapshot + staged transaction state owned by a single `Connection`.
priv struct TxState {
  start_version : Int64
  mut aborted : Bool
  base_table_versions : Array[(String, Int64)]
  base_view_versions : Array[(String, Int64)]
  base_sequence_versions : Array[(String, Int64)]
  base_enums : Array[EnumType]
  base_alias_types : Array[AliasType]
  base_macros : Array[Macro]
  mut tables : Array[Table]
  mut views : Array[View]
  mut sequences : Array[Sequence]
  mut enums : Array[EnumType]
  mut alias_types : Array[AliasType]
  mut macros : Array[Macro]
  temp_tables_snapshot : Array[Table]
  temp_views_snapshot : Array[View]
  temp_sequences_snapshot : Array[Sequence]
  touched_tables : Array[String]
  touched_views : Array[String]
  touched_sequences : Array[String]
  touched_types : Array[String]
  touched_macros : Array[String]
  participating_catalogs : Array[(String, ExternalCatalog)]
}

///|
/// An isolated database connection carrying its own session settings, `TEMP` objects,
/// `PREPARE`d statements, and transaction snapshot state.
pub struct Connection {
  priv db : Database
  priv settings : SessionSettings
  priv mut prepared : Array[PreparedStatement]
  priv mut temp_tables : Array[Table]
  priv mut temp_views : Array[View]
  priv mut temp_sequences : Array[Sequence]
  priv mut tx : TxState?
  priv mut closed : Bool
}

///|
/// Execution-local state linking mutations in `database.mbt` / `external_catalog.mbt` back to
/// the currently active `Connection`.
priv struct ActiveConnState {
  mut current : Connection?
  touched_tables : Array[String]
  touched_views : Array[String]
  touched_sequences : Array[String]
  touched_types : Array[String]
  touched_macros : Array[String]
}

///|
let active_conn_state : ActiveConnState = {
  current: None,
  touched_tables: [],
  touched_views: [],
  touched_sequences: [],
  touched_types: [],
  touched_macros: [],
}

///|
fn push_unique_lower(list : Array[String], name : String) -> Unit {
  let key = name.to_lower()
  for item in list {
    if item == key {
      return
    }
  }
  list.push(key)
}

///|
fn contains_lower(list : Array[String], key : String) -> Bool {
  let target = key.to_lower()
  for item in list {
    if item.to_lower() == target {
      return true
    }
  }
  false
}

///|
/// Run `work` while `active_conn_state.current` points to `conn` (used by `QueryStream::next_chunk`
/// and connection execution frames).
fn[T] with_active_connection(
  conn : Connection?,
  work : () -> T raise EngineError,
) -> T raise EngineError {
  let prev = active_conn_state.current
  active_conn_state.current = conn
  errdefer {
    active_conn_state.current = prev
  }
  let result = work()
  active_conn_state.current = prev
  result
}

///|
/// Run `work` under `conn`'s session settings and active-connection binding so streaming pulls
/// evaluate arithmetic/collations and track external catalog transactions consistently.
fn[T] with_connection_runtime(
  conn : Connection?,
  work : () -> T raise EngineError,
) -> T raise EngineError {
  match conn {
    None => work()
    Some(c) => {
      let saved_settings = SessionSettings::from_database(c.db)
      c.settings.apply_to_db(c.db)
      install_session_arithmetic(c.db)
      install_session_collation(c.db)
      errdefer {
        saved_settings.apply_to_db(c.db)
        install_session_arithmetic(c.db)
        install_session_collation(c.db)
        c.mark_tx_aborted()
      }
      let res = with_active_connection(conn, work)
      saved_settings.apply_to_db(c.db)
      install_session_arithmetic(c.db)
      install_session_collation(c.db)
      res
    }
  }
}

///|
/// Record a persistent or temp table mutation performed during the active statement.
fn notify_local_table_write(name : String, temp : Bool) -> Unit {
  if !temp && active_conn_state.current is Some(_) {
    push_unique_lower(active_conn_state.touched_tables, name)
  }
}

///|
/// Record a persistent or temp view mutation performed during the active statement.
fn notify_local_view_write(name : String, temp : Bool) -> Unit {
  if !temp && active_conn_state.current is Some(_) {
    push_unique_lower(active_conn_state.touched_views, name)
  }
}

///|
/// Record a persistent sequence creation performed during the active statement.
fn notify_local_sequence_write(name : String, temp : Bool) -> Unit {
  if !temp && active_conn_state.current is Some(_) {
    push_unique_lower(active_conn_state.touched_sequences, name)
  }
}

///|
/// Record a user-defined ENUM or ALIAS type mutation performed during the active statement.
fn notify_local_type_write(name : String) -> Unit {
  if active_conn_state.current is Some(_) {
    push_unique_lower(active_conn_state.touched_types, name)
  }
}

///|
/// Record a user-defined scalar or table macro mutation performed during the active statement.
fn notify_local_macro_write(name : String) -> Unit {
  if active_conn_state.current is Some(_) {
    push_unique_lower(active_conn_state.touched_macros, name)
  }
}

///|
/// Ensure `catalog_name` has received `on_begin` for the active connection's transaction, if any.
fn notify_external_catalog_used(
  catalog_name : String,
) -> Unit raise EngineError {
  let conn = match active_conn_state.current {
    Some(c) => c
    None => return
  }
  let tx = match conn.tx {
    Some(t) => t
    None => return
  }
  let key = catalog_name.to_lower()
  for entry in tx.participating_catalogs {
    if entry.0 == key {
      return
    }
  }
  let catalog = match find_external_catalog(conn.db, catalog_name) {
    Some(cat) => cat
    None => return
  }
  match catalog.on_begin {
    Some(on_begin) =>
      match on_begin() {
        Ok(_) => ()
        Err(error) => raise error
      }
    None => ()
  }
  tx.participating_catalogs.push((key, catalog))
}

///|
fn clone_sequence(seq : Sequence) -> Sequence {
  {
    name: seq.name,
    temp: seq.temp,
    start: seq.start,
    last_value: seq.last_value,
    started: seq.started,
    version: seq.version,
  }
}

///|
fn clone_enum(enum_type : EnumType) -> EnumType {
  { name: enum_type.name, labels: enum_type.labels.copy(), }
}

///|
fn clone_macro(macro_def : Macro) -> Macro {
  {
    name: macro_def.name,
    params: macro_def.params.copy(),
    body: macro_def.body,
    is_table: macro_def.is_table,
  }
}

///|
/// Clone `default_conn` when `Database::with_optimizer` creates a sibling view over the same
/// catalog so session settings and `TEMP` objects follow consistently.
fn clone_default_connection_for_db(
  src : Connection?,
  target_db : Database,
) -> Connection? {
  match src {
    None => None
    Some(conn) =>
      Some({
        db: target_db,
        settings: conn.settings.copy(),
        prepared: conn.prepared.copy(),
        temp_tables: conn.temp_tables.map(fn(t) { t.clone_snapshot() }),
        temp_views: conn.temp_views.map(fn(v) { v.clone_snapshot() }),
        temp_sequences: conn.temp_sequences.map(clone_sequence),
        tx: None,
        closed: conn.closed,
      })
  }
}

///|
/// Return the `Database`'s lazy default connection used by `Database::execute` and
/// `Database::open_query`.
fn Database::default_connection(self : Database) -> Connection {
  match self.default_conn {
    Some(conn) => conn
    None => {
      let conn = self.connect()
      self.default_conn = Some(conn)
      conn
    }
  }
}

///|
/// Open a new isolated connection to `self`.
pub fn Database::connect(self : Database) -> Connection {
  {
    db: self,
    settings: SessionSettings::from_database(self),
    prepared: [],
    temp_tables: [],
    temp_views: [],
    temp_sequences: [],
    tx: None,
    closed: false,
  }
}

///|
/// Whether `self` currently has an active transaction.
pub fn Connection::in_transaction(self : Connection) -> Bool {
  self.tx is Some(_)
}

///|
fn notify_participating_rollback(tx : TxState) -> Unit {
  for entry in tx.participating_catalogs {
    let catalog = entry.1
    match catalog.on_rollback {
      Some(cb) => ignore(cb())
      None => ()
    }
  }
}

///|
fn restore_temp_snapshot(conn : Connection, tx : TxState) -> Unit {
  conn.temp_tables = tx.temp_tables_snapshot.map(fn(t) { t.clone_snapshot() })
  conn.temp_views = tx.temp_views_snapshot.map(fn(v) { v.clone_snapshot() })
  conn.temp_sequences = tx.temp_sequences_snapshot.map(clone_sequence)
}

///|
/// Close `self`, rolling back any active transaction and clearing connection-local `TEMP` state.
pub fn Connection::close(self : Connection) -> Unit {
  if self.closed {
    return
  }
  match self.tx {
    Some(tx) => {
      notify_participating_rollback(tx)
      self.tx = None
    }
    None => ()
  }
  self.temp_tables.clear()
  self.temp_views.clear()
  self.temp_sequences.clear()
  self.prepared.clear()
  self.closed = true
}

///|
fn Connection::mark_tx_aborted(self : Connection) -> Unit {
  match self.tx {
    Some(tx) => tx.aborted = true
    None => ()
  }
}

///|
fn find_table_version(tables : Array[Table], key : String) -> Int64? {
  let target = key.to_lower()
  for table in tables {
    if !table.temp && table.name.to_lower() == target {
      return Some(table.version)
    }
  }
  None
}

///|
fn find_view_version(views : Array[View], key : String) -> Int64? {
  let target = key.to_lower()
  for view in views {
    if !view.temp && view.name.to_lower() == target {
      return Some(view.version)
    }
  }
  None
}

///|
fn find_sequence_version(sequences : Array[Sequence], key : String) -> Int64? {
  let target = key.to_lower()
  for seq in sequences {
    if !seq.temp && seq.name.to_lower() == target {
      return Some(seq.version)
    }
  }
  None
}

///|
fn lookup_enum_in(enums : Array[EnumType], key : String) -> EnumType? {
  let target = key.to_lower()
  for e in enums {
    if e.name.to_lower() == target {
      return Some(e)
    }
  }
  None
}

///|
fn lookup_alias_in(aliases : Array[AliasType], key : String) -> AliasType? {
  let target = key.to_lower()
  for a in aliases {
    if a.name.to_lower() == target {
      return Some(a)
    }
  }
  None
}

///|
fn lookup_macro_in(macros : Array[Macro], key : String) -> Macro? {
  let target = key.to_lower()
  for m in macros {
    if m.name.to_lower() == target {
      return Some(m)
    }
  }
  None
}

///|
fn enums_equal_opt(a : EnumType?, b : EnumType?) -> Bool {
  match (a, b) {
    (None, None) => true
    (Some(x), Some(y)) => x.name == y.name && x.labels == y.labels
    _ => false
  }
}

///|
fn aliases_equal_opt(a : AliasType?, b : AliasType?) -> Bool {
  match (a, b) {
    (None, None) => true
    (Some(x), Some(y)) => x.name == y.name && x.base == y.base
    _ => false
  }
}

///|
fn macros_equal_opt(a : Macro?, b : Macro?) -> Bool {
  match (a, b) {
    (None, None) => true
    (Some(x), Some(y)) =>
      x.name == y.name &&
      x.params == y.params &&
      x.body == y.body &&
      x.is_table == y.is_table
    _ => false
  }
}

///|
fn lookup_base_version(
  versions : Array[(String, Int64)],
  key : String,
) -> Int64? {
  let target = key.to_lower()
  for entry in versions {
    if entry.0 == target {
      return Some(entry.1)
    }
  }
  None
}

///|
fn[T] replace_array(dst : Array[T], src : Array[T]) -> Unit {
  dst.clear()
  for item in src {
    dst.push(item)
  }
}

///|
/// Run `work` while `self.db` exposes this connection's session settings, `TEMP` objects,
/// `PREPARE`d statements, and (when active) snapshot-isolated transaction state.
fn[T] Connection::run_in_context(
  self : Connection,
  track_writes : Bool,
  work : () -> T raise EngineError,
) -> T raise EngineError {
  let db = self.db
  let saved_settings = SessionSettings::from_database(db)
  let saved_prepared = db.prepared
  let saved_tables = db.tables.copy()
  let saved_views = db.views.copy()
  let saved_sequences = db.sequences.copy()
  let saved_enums = db.enums.copy()
  let saved_alias_types = db.alias_types.copy()
  let saved_macros = db.macros.copy()
  let prev_touched_tables = active_conn_state.touched_tables.copy()
  let prev_touched_views = active_conn_state.touched_views.copy()
  let prev_touched_sequences = active_conn_state.touched_sequences.copy()
  let prev_touched_types = active_conn_state.touched_types.copy()
  let prev_touched_macros = active_conn_state.touched_macros.copy()
  active_conn_state.touched_tables.clear()
  active_conn_state.touched_views.clear()
  active_conn_state.touched_sequences.clear()
  active_conn_state.touched_types.clear()
  active_conn_state.touched_macros.clear()

  self.settings.apply_to_db(db)
  db.prepared = self.prepared
  install_session_arithmetic(db)
  install_session_collation(db)

  match self.tx {
    Some(tx) => {
      let staged_tables : Array[Table] = []
      for t in tx.tables {
        staged_tables.push(t)
      }
      for t in self.temp_tables {
        staged_tables.push(t)
      }
      replace_array(db.tables, staged_tables)

      let staged_views : Array[View] = []
      for v in tx.views {
        staged_views.push(v)
      }
      for v in self.temp_views {
        staged_views.push(v)
      }
      replace_array(db.views, staged_views)

      let staged_sequences : Array[Sequence] = []
      for s in tx.sequences {
        staged_sequences.push(s)
      }
      for s in self.temp_sequences {
        staged_sequences.push(s)
      }
      replace_array(db.sequences, staged_sequences)
      replace_array(db.enums, tx.enums)
      replace_array(db.alias_types, tx.alias_types)
      replace_array(db.macros, tx.macros)
    }
    None => {
      for t in self.temp_tables {
        db.tables.push(t)
      }
      for v in self.temp_views {
        db.views.push(v)
      }
      for s in self.temp_sequences {
        db.sequences.push(s)
      }
    }
  }

  let outcome = with_active_connection(Some(self), fn() {
    Ok(work()) catch {
      err => Err(err)
    }
  })

  match outcome {
    Ok(value) => {
      self.settings.capture_from_db(db)
      saved_settings.apply_to_db(db)
      self.prepared = db.prepared
      db.prepared = saved_prepared

      let out_tables = db.tables.copy()
      let out_views = db.views.copy()
      let out_sequences = db.sequences.copy()
      let out_enums = db.enums.copy()
      let out_alias_types = db.alias_types.copy()
      let out_macros = db.macros.copy()

      let next_temp_tables : Array[Table] = []
      let next_persistent_tables : Array[Table] = []
      for t in out_tables {
        if t.temp {
          next_temp_tables.push(t)
        } else {
          next_persistent_tables.push(t)
        }
      }
      self.temp_tables = next_temp_tables

      let next_temp_views : Array[View] = []
      let next_persistent_views : Array[View] = []
      for v in out_views {
        if v.temp {
          next_temp_views.push(v)
        } else {
          next_persistent_views.push(v)
        }
      }
      self.temp_views = next_temp_views

      let next_temp_sequences : Array[Sequence] = []
      let next_persistent_sequences : Array[Sequence] = []
      for s in out_sequences {
        if s.temp {
          next_temp_sequences.push(s)
        } else {
          next_persistent_sequences.push(s)
        }
      }
      self.temp_sequences = next_temp_sequences

      match self.tx {
        Some(tx) => {
          tx.tables = next_persistent_tables
          tx.views = next_persistent_views
          tx.sequences = next_persistent_sequences
          tx.enums = out_enums
          tx.alias_types = out_alias_types
          tx.macros = out_macros
          // Propagate monotonic `nextval` counter updates on pre-existing committed sequences
          // while preserving snapshot isolation for sequence definitions created by sibling txs.
          for db_seq in saved_sequences {
            if !db_seq.temp &&
              lookup_base_version(tx.base_sequence_versions, db_seq.name)
              is Some(_) {
              for tx_seq in next_persistent_sequences {
                if !tx_seq.temp &&
                  tx_seq.name.to_lower() == db_seq.name.to_lower() &&
                  tx_seq.started &&
                  (!db_seq.started || tx_seq.last_value > db_seq.last_value) {
                  db_seq.started = true
                  db_seq.last_value = tx_seq.last_value
                }
              }
            }
          }
          replace_array(db.tables, saved_tables)
          replace_array(db.views, saved_views)
          replace_array(db.sequences, saved_sequences)
          replace_array(db.enums, saved_enums)
          replace_array(db.alias_types, saved_alias_types)
          replace_array(db.macros, saved_macros)
          if track_writes {
            for name in active_conn_state.touched_tables {
              push_unique_lower(tx.touched_tables, name)
            }
            for name in active_conn_state.touched_views {
              push_unique_lower(tx.touched_views, name)
            }
            for name in active_conn_state.touched_sequences {
              push_unique_lower(tx.touched_sequences, name)
            }
            for name in active_conn_state.touched_types {
              push_unique_lower(tx.touched_types, name)
            }
            for name in active_conn_state.touched_macros {
              push_unique_lower(tx.touched_macros, name)
            }
          }
        }
        None => {
          replace_array(db.tables, next_persistent_tables)
          replace_array(db.views, next_persistent_views)
          replace_array(db.sequences, next_persistent_sequences)
          if track_writes &&
            (
              !active_conn_state.touched_tables.is_empty() ||
              !active_conn_state.touched_views.is_empty() ||
              !active_conn_state.touched_sequences.is_empty()
            ) {
            db.commit_version = db.commit_version + 1L
            let new_ver = db.commit_version
            for table in db.tables {
              if !table.temp &&
                contains_lower(active_conn_state.touched_tables, table.name) {
                table.version = new_ver
              }
            }
            for view in db.views {
              if !view.temp &&
                contains_lower(active_conn_state.touched_views, view.name) {
                view.version = new_ver
              }
            }
            for seq in db.sequences {
              if !seq.temp &&
                contains_lower(active_conn_state.touched_sequences, seq.name) {
                seq.version = new_ver
              }
            }
          }
        }
      }

      replace_array(active_conn_state.touched_tables, prev_touched_tables)
      replace_array(active_conn_state.touched_views, prev_touched_views)
      replace_array(active_conn_state.touched_sequences, prev_touched_sequences)
      replace_array(active_conn_state.touched_types, prev_touched_types)
      replace_array(active_conn_state.touched_macros, prev_touched_macros)
      value
    }
    Err(err) => {
      saved_settings.apply_to_db(db)
      db.prepared = saved_prepared
      replace_array(db.tables, saved_tables)
      replace_array(db.views, saved_views)
      replace_array(db.sequences, saved_sequences)
      replace_array(db.enums, saved_enums)
      replace_array(db.alias_types, saved_alias_types)
      replace_array(db.macros, saved_macros)
      replace_array(active_conn_state.touched_tables, prev_touched_tables)
      replace_array(active_conn_state.touched_views, prev_touched_views)
      replace_array(active_conn_state.touched_sequences, prev_touched_sequences)
      replace_array(active_conn_state.touched_types, prev_touched_types)
      replace_array(active_conn_state.touched_macros, prev_touched_macros)
      if self.tx is Some(tx) {
        tx.aborted = true
      }
      raise err
    }
  }
}

///|
fn Connection::run_reference(
  self : Connection,
  work : () -> Result[QueryOutput, EngineError],
) -> Result[QueryOutput, EngineError] {
  if self.closed {
    return Err(EngineError::Transaction(message="connection is closed"))
  }
  match self.tx {
    Some(tx) =>
      if tx.aborted {
        return Err(
          EngineError::Transaction(
            message="Current transaction is aborted (please ROLLBACK)",
          ),
        )
      }
    None => ()
  }
  Ok(
    self.run_in_context(false, () => {
      match work() {
        Ok(out) => out
        Err(err) => raise err
      }
    }),
  ) catch {
    err => Err(err)
  }
}

///|
fn Connection::begin_transaction(
  self : Connection,
) -> QueryOutput raise EngineError {
  if self.tx is Some(existing) {
    existing.aborted = true
    raise EngineError::Transaction(
      message="cannot start a transaction within a transaction",
    )
  }
  let db = self.db
  let base_table_versions : Array[(String, Int64)] = []
  let tables : Array[Table] = []
  for t in db.tables {
    if !t.temp {
      base_table_versions.push((t.name.to_lower(), t.version))
      tables.push(t.clone_snapshot())
    }
  }
  let base_view_versions : Array[(String, Int64)] = []
  let views : Array[View] = []
  for v in db.views {
    if !v.temp {
      base_view_versions.push((v.name.to_lower(), v.version))
      views.push(v.clone_snapshot())
    }
  }
  let base_sequence_versions : Array[(String, Int64)] = []
  let sequences : Array[Sequence] = []
  for s in db.sequences {
    if !s.temp {
      base_sequence_versions.push((s.name.to_lower(), s.version))
      sequences.push(clone_sequence(s))
    }
  }
  let base_enums = db.enums.map(clone_enum)
  let base_alias_types = db.alias_types.copy()
  let base_macros = db.macros.map(clone_macro)
  self.tx = Some({
    start_version: db.commit_version,
    aborted: false,
    base_table_versions,
    base_view_versions,
    base_sequence_versions,
    base_enums,
    base_alias_types,
    base_macros,
    tables,
    views,
    sequences,
    enums: base_enums.map(clone_enum),
    alias_types: base_alias_types.copy(),
    macros: base_macros.map(clone_macro),
    temp_tables_snapshot: self.temp_tables.map(fn(t) { t.clone_snapshot() }),
    temp_views_snapshot: self.temp_views.map(fn(v) { v.clone_snapshot() }),
    temp_sequences_snapshot: self.temp_sequences.map(clone_sequence),
    touched_tables: [],
    touched_views: [],
    touched_sequences: [],
    touched_types: [],
    touched_macros: [],
    participating_catalogs: [],
  })
  QueryOutput::empty()
}

///|
fn detect_tx_conflict(db : Database, tx : TxState) -> String? {
  for key in tx.touched_tables {
    let in_tx = find_table_version(tx.tables, key) is Some(_)
    match lookup_base_version(tx.base_table_versions, key) {
      Some(_) =>
        match find_table_version(db.tables, key) {
          None => return Some("table '" + key + "' was dropped concurrently")
          Some(curr_ver) =>
            if curr_ver > tx.start_version {
              return Some("write-write conflict on table '" + key + "'")
            }
        }
      None =>
        if in_tx {
          if find_table_version(db.tables, key) is Some(_) ||
            find_view_version(db.views, key) is Some(_) ||
            find_sequence_version(db.sequences, key) is Some(_) {
            return Some("object '" + key + "' was created concurrently")
          }
        }
    }
  }
  for key in tx.touched_views {
    let in_tx = find_view_version(tx.views, key) is Some(_)
    match lookup_base_version(tx.base_view_versions, key) {
      Some(_) =>
        match find_view_version(db.views, key) {
          None => return Some("view '" + key + "' was dropped concurrently")
          Some(curr_ver) =>
            if curr_ver > tx.start_version {
              return Some("write-write conflict on view '" + key + "'")
            }
        }
      None =>
        if in_tx {
          if find_view_version(db.views, key) is Some(_) ||
            find_table_version(db.tables, key) is Some(_) ||
            find_sequence_version(db.sequences, key) is Some(_) {
            return Some("object '" + key + "' was created concurrently")
          }
        }
    }
  }
  for key in tx.touched_sequences {
    let in_tx = find_sequence_version(tx.sequences, key) is Some(_)
    match lookup_base_version(tx.base_sequence_versions, key) {
      Some(_) =>
        match find_sequence_version(db.sequences, key) {
          None => return Some("sequence '" + key + "' was dropped concurrently")
          Some(curr_ver) =>
            if curr_ver > tx.start_version {
              return Some("write-write conflict on sequence '" + key + "'")
            }
        }
      None =>
        if in_tx {
          if find_sequence_version(db.sequences, key) is Some(_) ||
            find_table_version(db.tables, key) is Some(_) ||
            find_view_version(db.views, key) is Some(_) {
            return Some("object '" + key + "' was created concurrently")
          }
        }
    }
  }
  for key in tx.touched_types {
    if !enums_equal_opt(
        lookup_enum_in(tx.base_enums, key),
        lookup_enum_in(db.enums, key),
      ) ||
      !aliases_equal_opt(
        lookup_alias_in(tx.base_alias_types, key),
        lookup_alias_in(db.alias_types, key),
      ) {
      return Some("write-write conflict on type '" + key + "'")
    }
  }
  for key in tx.touched_macros {
    if !macros_equal_opt(
        lookup_macro_in(tx.base_macros, key),
        lookup_macro_in(db.macros, key),
      ) {
      return Some("write-write conflict on macro '" + key + "'")
    }
  }
  None
}

///|
fn upsert_persistent_sequence(
  sequences : Array[Sequence],
  key : String,
  replacement : Sequence?,
) -> Unit {
  let kept : Array[Sequence] = []
  let mut replaced = false
  for s in sequences {
    if !s.temp && s.name.to_lower() == key {
      replaced = true
      match replacement {
        Some(next) => kept.push(next)
        None => ()
      }
    } else {
      kept.push(s)
    }
  }
  if !replaced {
    match replacement {
      Some(next) => kept.push(next)
      None => ()
    }
  }
  replace_array(sequences, kept)
}

///|
fn upsert_enum_by_key(
  enums : Array[EnumType],
  key : String,
  replacement : EnumType?,
) -> Unit {
  let kept : Array[EnumType] = []
  let mut replaced = false
  for e in enums {
    if e.name.to_lower() == key {
      replaced = true
      match replacement {
        Some(next) => kept.push(next)
        None => ()
      }
    } else {
      kept.push(e)
    }
  }
  if !replaced {
    match replacement {
      Some(next) => kept.push(next)
      None => ()
    }
  }
  replace_array(enums, kept)
}

///|
fn upsert_alias_by_key(
  aliases : Array[AliasType],
  key : String,
  replacement : AliasType?,
) -> Unit {
  let kept : Array[AliasType] = []
  let mut replaced = false
  for a in aliases {
    if a.name.to_lower() == key {
      replaced = true
      match replacement {
        Some(next) => kept.push(next)
        None => ()
      }
    } else {
      kept.push(a)
    }
  }
  if !replaced {
    match replacement {
      Some(next) => kept.push(next)
      None => ()
    }
  }
  replace_array(aliases, kept)
}

///|
fn upsert_macro_by_key(
  macros : Array[Macro],
  key : String,
  replacement : Macro?,
) -> Unit {
  let kept : Array[Macro] = []
  let mut replaced = false
  for m in macros {
    if m.name.to_lower() == key {
      replaced = true
      match replacement {
        Some(next) => kept.push(next)
        None => ()
      }
    } else {
      kept.push(m)
    }
  }
  if !replaced {
    match replacement {
      Some(next) => kept.push(next)
      None => ()
    }
  }
  replace_array(macros, kept)
}

///|
fn upsert_persistent_table(
  tables : Array[Table],
  key : String,
  replacement : Table?,
) -> Unit {
  let kept : Array[Table] = []
  let mut replaced = false
  for t in tables {
    if !t.temp && t.name.to_lower() == key {
      replaced = true
      match replacement {
        Some(next) => kept.push(next)
        None => ()
      }
    } else {
      kept.push(t)
    }
  }
  if !replaced {
    match replacement {
      Some(next) => kept.push(next)
      None => ()
    }
  }
  replace_array(tables, kept)
}

///|
fn upsert_persistent_view(
  views : Array[View],
  key : String,
  replacement : View?,
) -> Unit {
  let kept : Array[View] = []
  let mut replaced = false
  for v in views {
    if !v.temp && v.name.to_lower() == key {
      replaced = true
      match replacement {
        Some(next) => kept.push(next)
        None => ()
      }
    } else {
      kept.push(v)
    }
  }
  if !replaced {
    match replacement {
      Some(next) => kept.push(next)
      None => ()
    }
  }
  replace_array(views, kept)
}

///|
fn Connection::commit_transaction(
  self : Connection,
) -> QueryOutput raise EngineError {
  let tx = match self.tx {
    Some(t) => t
    None =>
      raise EngineError::Transaction(
        message="cannot commit - no transaction is active",
      )
  }
  if tx.aborted {
    notify_participating_rollback(tx)
    restore_temp_snapshot(self, tx)
    self.tx = None
    return QueryOutput::empty()
  }
  let db = self.db
  match detect_tx_conflict(db, tx) {
    Some(reason) => {
      notify_participating_rollback(tx)
      restore_temp_snapshot(self, tx)
      self.tx = None
      raise EngineError::Transaction(message=reason)
    }
    None => ()
  }
  // Notify participating external catalogs before bumping/merging local tables so an external
  // failure aborts the whole commit cleanly without partial local state.
  let mut commit_err : EngineError? = None
  for entry in tx.participating_catalogs {
    let catalog = entry.1
    match catalog.on_commit {
      Some(cb) =>
        match cb() {
          Ok(_) => ()
          Err(err) => {
            commit_err = Some(err)
            break
          }
        }
      None => ()
    }
  }
  match commit_err {
    Some(err) => {
      notify_participating_rollback(tx)
      restore_temp_snapshot(self, tx)
      self.tx = None
      raise err
    }
    None => ()
  }
  if !tx.touched_tables.is_empty() ||
    !tx.touched_views.is_empty() ||
    !tx.touched_sequences.is_empty() ||
    !tx.touched_types.is_empty() ||
    !tx.touched_macros.is_empty() {
    db.commit_version = db.commit_version + 1L
    let commit_ver = db.commit_version
    for key in tx.touched_tables {
      let mut replacement : Table? = None
      for t in tx.tables {
        if !t.temp && t.name.to_lower() == key {
          let cloned = t.clone_snapshot()
          cloned.version = commit_ver
          replacement = Some(cloned)
          break
        }
      }
      upsert_persistent_table(db.tables, key, replacement)
    }
    for key in tx.touched_views {
      let mut replacement : View? = None
      for v in tx.views {
        if !v.temp && v.name.to_lower() == key {
          let cloned = v.clone_snapshot()
          cloned.version = commit_ver
          replacement = Some(cloned)
          break
        }
      }
      upsert_persistent_view(db.views, key, replacement)
    }
    for key in tx.touched_sequences {
      let mut replacement : Sequence? = None
      for s in tx.sequences {
        if !s.temp && s.name.to_lower() == key {
          let cloned = clone_sequence(s)
          cloned.version = commit_ver
          replacement = Some(cloned)
          break
        }
      }
      upsert_persistent_sequence(db.sequences, key, replacement)
    }
    for key in tx.touched_types {
      upsert_enum_by_key(
        db.enums,
        key,
        lookup_enum_in(tx.enums, key).map(clone_enum),
      )
      upsert_alias_by_key(
        db.alias_types,
        key,
        lookup_alias_in(tx.alias_types, key),
      )
    }
    for key in tx.touched_macros {
      upsert_macro_by_key(
        db.macros,
        key,
        lookup_macro_in(tx.macros, key).map(clone_macro),
      )
    }
  }
  self.tx = None
  QueryOutput::empty()
}

///|
fn Connection::rollback_transaction(
  self : Connection,
) -> QueryOutput raise EngineError {
  let tx = match self.tx {
    Some(t) => t
    None =>
      raise EngineError::Transaction(
        message="cannot rollback - no transaction is active",
      )
  }
  notify_participating_rollback(tx)
  restore_temp_snapshot(self, tx)
  self.tx = None
  QueryOutput::empty()
}

///|
fn Connection::execute_parsed_statement(
  self : Connection,
  statement : Statement,
) -> QueryOutput raise EngineError {
  if self.tx is Some(tx) && tx.aborted {
    match statement {
      CommitTransaction => return self.commit_transaction()
      RollbackTransaction => return self.rollback_transaction()
      _ =>
        raise EngineError::Transaction(
          message="Current transaction is aborted (please ROLLBACK)",
        )
    }
  }
  match statement {
    BeginTransaction => self.begin_transaction()
    CommitTransaction => self.commit_transaction()
    RollbackTransaction => self.rollback_transaction()
    _ => self.run_in_context(true, () => execute_statement(self.db, statement))
  }
}

///|
fn Connection::parse_ordinary_statement(
  self : Connection,
  sql : String,
) -> Statement raise EngineError {
  self.run_in_context(false, () => {
    let expanded = expand_macro_calls(self.db, sql)
    match
      parse_sql_with(
        expanded,
        self.db.regex_match_operator_full,
        default_order_descending=self.db.default_order_descending,
        max_expression_depth=self.db.max_expression_depth,
        enum_types=self.db.enums,
        alias_types=self.db.alias_types,
      ) {
      Ok(stmt) => stmt
      Err(error) => raise error
    }
  })
}

///|
fn Connection::execute_one_statement(
  self : Connection,
  sql : String,
) -> Result[QueryOutput, EngineError] {
  match prepared_command(sql) {
    Some(command) => {
      if self.tx is Some(tx) && tx.aborted {
        return Err(
          EngineError::Transaction(
            message="Current transaction is aborted (please ROLLBACK)",
          ),
        )
      }
      Ok(
        self.run_in_context(true, () => {
          execute_prepared_command(self.db, sql, command)
        }),
      ) catch {
        error => {
          self.mark_tx_aborted()
          Err(error)
        }
      }
    }
    None => {
      let stmt = self.parse_ordinary_statement(sql) catch {
        error =>
          // If tx is already aborted, allow ROLLBACK / COMMIT parsing errors to report the
          // aborted state only when parsing failed for something else; here parse failed in
          // `run_in_context`, which already set `tx.aborted = true`.
          return Err(error)
      }
      Ok(self.execute_parsed_statement(stmt)) catch {
        error => {
          self.mark_tx_aborted()
          Err(error)
        }
      }
    }
  }
}

///|
fn Connection::execute_sql_with_cancel(
  self : Connection,
  sql : String,
  cancel : CancelToken?,
) -> Result[QueryOutput, EngineError] {
  if self.closed {
    return Err(EngineError::Transaction(message="connection is closed"))
  }
  with_cancel_token_result(cancel, fn() {
    check_active_cancel() catch {
      error => {
        self.mark_tx_aborted()
        return Err(error)
      }
    }
    let statements = match split_sql_statements(sql) {
      Ok(statements) => statements
      Err(error) => {
        self.mark_tx_aborted()
        return Err(error)
      }
    }
    let mut last = QueryOutput::empty()
    for statement in statements {
      check_active_cancel() catch {
        error => {
          self.mark_tx_aborted()
          return Err(error)
        }
      }
      match self.execute_one_statement(statement) {
        Ok(output) => last = output
        Err(error) => return Err(error)
      }
    }
    Ok(last)
  })
}

///|
/// Execute all semicolon-separated statements in `sql` on `self`, returning the last result.
pub fn Connection::execute(
  self : Connection,
  sql : String,
) -> Result[QueryOutput, EngineError] {
  self.execute_sql_with_cancel(sql, None)
}

///|
/// Execute all semicolon-separated statements in `sql` on `self` with cooperative cancellation.
pub fn Connection::execute_cancellable(
  self : Connection,
  sql : String,
  cancel : CancelToken,
) -> Result[QueryOutput, EngineError] {
  self.execute_sql_with_cancel(sql, Some(cancel))
}
