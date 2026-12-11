///|
/// A stored table: declared column names and types plus materialized rows.
priv struct Table {
  name : String
  /// `TEMP`/`TEMPORARY`: the table lives in the session's own schema. A temp table shadows the
  /// persistent table of the same name, which is the resolution order DuckDB uses.
  temp : Bool
  columns : Array[String]
  types : Array[LogicalType]
  /// Generated columns: (column index, bound expression), in written order.
  ///
  /// A generated column's value is not stored; DuckDB computes it from the row on every read
  /// and refuses to take it from an INSERT. The expression was bound against the table's own
  /// schema at CREATE, when the column type was decided, and is evaluated over the stored
  /// columns when the table is scanned. Empty for an ordinary table.
  ///
  /// The evaluation is EAGER: every generated column is computed on every scan, while DuckDB
  /// computes only the ones a query reads (measured on 2.0.1: `SELECT price` over a table whose
  /// generated expression cannot run succeeds). The difference is reachable only for an
  /// expression this engine cannot evaluate at all, where the scan fails instead of the read of
  /// that one column; the values of the columns a query does read are the same.
  generated : Array[(Int32, BoundExpr)]
  /// Per-column COLLATE name, or `None` for a plain column.
  ///
  /// DuckDB stores the collation in the column's type; this catalog records the name beside the
  /// column, so the values stay the original text while a query that depends on the collation can
  /// either apply it or refuse by name. A query over a table that HAS one is refused by name today
  /// (see the source builders), because comparisons, DISTINCT and HASH do not consult it yet.
  collations : Array[String?]
  /// Column DEFAULT expressions: (column index, bound expression), in written order. The
  /// expression is bound against the table's own schema and must be a constant; an INSERT that
  /// does not write a column uses the default (NULL when there is none).
  defaults : Array[(Int32, BoundExpr)]
  /// Column constraints written in `CREATE TABLE`, enforced on every row this table stores.
  constraints : Array[ColumnConstraint]
  /// Identity of each stored row, in the same order as `typed`: the value `rowid` reports.
  ///
  /// Stored WITH the row rather than derived from its position, because the two are not the
  /// same fact. A DELETE removes a row; if rowid were the scan position, every row after it
  /// would quietly change identity, and `coalesce(rowid+i, rowid)` would answer a different
  /// value for the same stored row on the next scan. Here a removed row's number is simply
  /// never handed out again.
  mut rowids : Array[Int64]
  /// Rows inserted since the last read. Bounded by the insert, not by the table: the table
  /// itself lives in `typed`, so a read does not convert the whole table again.
  mut pending : Array[Array[Scalar]]
  /// Identity of each row still in `pending`, in the same order.
  mut pending_rowids : Array[Int64]
  /// Typed columns built when rows are inserted.
  mut typed : Array[Column]?
  /// Set when rows changed since `typed` was built.
  mut typed_dirty : Bool
  /// The next identity this table will hand out.
  ///
  /// Monotone: it only increases, and DELETE never rewinds it. Assigning at INSERT is what
  /// makes the identity survive an UPDATE (the row keeps the number it was given) and what
  /// keeps a deleted row's number from being reused for a different row.
  mut next_rowid : Int64
  /// Monotonic commit version of the database at the last committed modification to this table.
  mut version : Int64
}

///|
/// Deep-clone table metadata and copy-on-write column slices for snapshot isolation.
fn Table::clone_snapshot(self : Table) -> Table {
  {
    name: self.name,
    temp: self.temp,
    columns: self.columns.copy(),
    types: self.types.copy(),
    generated: self.generated.copy(),
    collations: self.collations.copy(),
    defaults: self.defaults.copy(),
    constraints: self.constraints.copy(),
    rowids: self.rowids.copy(),
    pending: self.pending.map(fn(row) { row.copy() }),
    pending_rowids: self.pending_rowids.copy(),
    typed: self.typed.map(fn(cols) { cols.copy() }),
    typed_dirty: self.typed_dirty,
    next_rowid: self.next_rowid,
    version: self.version,
  }
}

///|
/// An ENUM type created by `CREATE TYPE ... AS ENUM (...)`: its name and its label list in
/// DECLARATION order.
///
/// The order is the comparison order, not a display detail (see LogicalType::Enum), so the list
/// is stored exactly as written.
pub(all) struct EnumType {
  name : String
  labels : Array[String]
}

///|
/// A user-defined ALIAS type created by `CREATE TYPE <name> AS <non-ENUM type>`.
///
/// DuckDB calls this an alias type: a value of the alias IS a value of its base type, `typeof`
/// reports the BASE type (`typeof(1::no_modifiers)` is INTEGER, measured on 2.0.1), and a cast to
/// or from the alias is the base type's cast. The engine therefore stores the resolved base type
/// and substitutes it when the name is parsed, which is the whole rule rather than an
/// approximation of a DISTINCT type's semantics.
pub(all) struct AliasType {
  name : String
  base : LogicalType
}

///|
/// A stored view: the parsed query plus the column aliases the CREATE wrote.
///
/// The rows are NOT stored. DuckDB keeps the view and re-binds it on every reference (measured
/// on 2.0.1: dropping the base table turns `SELECT * FROM v` into a Catalog error, and a column
/// added to the base appears in the view's `SELECT *`), so a reference executes `query` where the
/// view is named instead of reading a snapshot taken at CREATE.
priv struct View {
  name : String
  /// Column aliases from `CREATE VIEW <name>(<columns>)`, applied positionally. Empty when the
  /// statement named none.
  columns : Array[String]
  query : SelectStmt
  query_sql : String
  temp : Bool
  mut version : Int64
}

///|
fn View::clone_snapshot(self : View) -> View {
  {
    name: self.name,
    columns: self.columns.copy(),
    query: self.query,
    query_sql: self.query_sql,
    temp: self.temp,
    version: self.version,
  }
}

///|
/// An in-memory catalog plus the statement executor.
///
/// P1 keeps everything in memory and has no transactions; `Unsupported` is returned for
/// anything the engine cannot honour rather than silently ignoring it.
pub struct Database {
  priv tables : Array[Table]
  /// Stored views. They share the name space with tables: one name means one object per schema
  /// layer (measured on 2.0.1: `CREATE VIEW v` when a table `v` exists is a Catalog error).
  priv views : Array[View]
  /// Stored sequences. They share the name space with tables: one name means one object.
  priv sequences : Array[Sequence]
  /// Rows per emitted chunk. Results must not depend on it; the chunk-size independence
  /// test holds that invariant, which is what makes it safe to retune for performance.
  priv vector_size : Int32
  /// Whether plan rewrites are applied before execution.
  ///
  /// Turned off by `Database::with_optimizer(false)` so the same query can be run with and
  /// without the rewrites, and by `SET disable_optimizer` / `PRAGMA disable_optimizer`. The
  /// SET form is observable: `STATS(expr)` reports the statistics propagation the optimizer
  /// performs, so with it disabled the function answers NULL (measured on 2.0.1).
  priv mut optimize : Bool
  /// `regex_match_operator_semantics = 'full'`. A session setting that changes what `~` means,
  /// so it is carried and read by the parser rather than ignored.
  priv mut regex_match_operator_full : Bool
  /// `order_by_non_integer_literal = true`: DuckDB refuses a non-integer literal as an ORDER BY
  /// key by default ("ORDER BY non-integer literal has no effect.") and accepts it as a
  /// constant, no-op key once the setting is on. The setting is carried because the answer
  /// differs between the two states -- one rejects the statement, the other sorts by the
  /// remaining keys -- so ignoring it would answer a question the user did not ask.
  priv mut order_by_non_integer_literal : Bool
  /// `scalar_subquery_error_on_multiple_rows`: TRUE (DuckDB's default) makes a scalar subquery
  /// that returns more than one row an error. With the setting off DuckDB returns one of the
  /// rows and does not define which; this engine returns the first, so the value is never a
  /// guess that a later scan could silently change. The setting exists because the two states
  /// answer differently, so ignoring it would answer a question the user did not ask.
  priv mut scalar_subquery_error_on_multiple_rows : Bool
  /// `integer_division = true`: `/` between two integers truncates toward zero and keeps an
  /// integer type instead of producing a DOUBLE, so `7/2` is `3` and not `3.5`. DuckDB 2.0.1
  /// applies it to integer operands only (measured: `7/2.0`, `7.0/2` and `DECIMAL/INTEGER` are
  /// still floating point division), and a zero divisor raises even for a floating point
  /// operand, which is why the setting is carried rather than mapped onto `//`.
  priv mut integer_division : Bool
  /// `ieee_floating_point_ops = false`: the floating point operations that DuckDB guards raise
  /// instead of answering infinity or NaN. Measured on 2.0.1 for the operations this engine
  /// implements: `x/0`, `x%0` and `power(0.0, negative)` are errors, while `1e308*1e308` still
  /// answers `inf` -- the setting is not a blanket finite-result check.
  priv mut ieee_floating_point_ops : Bool
  /// `error_on_division_by_zero = false`: a division or modulo by a zero divisor answers NULL
  /// instead of raising. Measured on 2.0.1: it turns `//`, `%`, `divide()`, `mod()` and a
  /// floating point operation already denied by `ieee_floating_point_ops=false` into NULL, and
  /// leaves IEEE 754 division answering infinity.
  priv mut error_on_division_by_zero : Bool
  /// `default_order = 'DESCENDING'`: the direction an ORDER BY key takes when it names none.
  /// Carried here and read by the parser, which records the direction on each key; an explicit
  /// ASC or DESC still wins, and `RESET default_order` restores ascending.
  priv mut default_order_descending : Bool
  /// `default_collation = 'nocase'`: the collation every VARCHAR comparison, GROUP BY key,
  /// ORDER BY key and DISTINCT value uses when the expression names no explicit `COLLATE`.
  ///
  /// The empty string is DuckDB's binary default (`RESET default_collation` restores it, and
  /// so does the value `'BINARY'`). The value is the normalised collation name, validated when
  /// the statement runs: a name the pinned oracle does not have is DuckDB's Catalog error.
  ///
  /// It is a SESSION value, not a stored one: changing it changes what the next statement
  /// means, never the rows already stored. (This engine's catalog stores a type, not a
  /// collation -- a column definition's `COLLATE` is refused by name in the parser -- so there
  /// is no stored collation for a later SET to rewrite.)
  priv mut default_collation : String
  /// `max_expression_depth`: the parser's expression depth limit, 1000 by default. DuckDB
  /// raises "Max expression depth limit of N exceeded" while parsing, before any later pass
  /// recurses over the expression tree, which is why the limit lives on the parser.
  priv mut max_expression_depth : Int32
  /// Statements stored by `PREPARE`, in creation order. One name means one statement: a second
  /// PREPARE with the same name replaces the first (measured on 2.0.1).
  priv mut prepared : Array[PreparedStatement]
  /// Working tables of the `WITH RECURSIVE` fixpoints being evaluated, innermost last.
  ///
  /// Execution state, not catalog: a recursive term references its own CTE, and the rows that
  /// reference sees are the ones the PREVIOUS iteration produced. Carrying it here is what lets
  /// the reference to a recursive CTE be an ordinary FROM source instead of a second binder.
  priv recursive_frames : Array[(String, Relation)]
  /// Macros created by `CREATE MACRO`, in creation order. One name means one macro: a second
  /// plain CREATE of the same name is a Catalog Error, and `OR REPLACE` replaces it (measured
  /// on 2.0.1).
  priv macros : Array[Macro]
  /// The views whose bodies are being expanded right now, as "main:<name>" / "temp:<name>".
  ///
  /// `CREATE OR REPLACE VIEW v AS SELECT ... FROM v` is ACCEPTED by DuckDB -- the body binds
  /// against the previous definition -- and the recursion only appears at the next reference,
  /// where 2.0.1 raises a Binder error ("infinite recursion detected: attempting to recursively
  /// bind view"). A view is expanded inline here, so the same statement would otherwise recurse
  /// until the stack dies; this stack is what turns it into that Binder error.
  priv expanding_views : Array[String]
  /// ENUM types created by `CREATE TYPE`, in creation order. A type name is resolved while the
  /// TYPE is parsed, so the parser sees this list; the executor is what adds to it.
  priv enums : Array[EnumType]
  /// ALIAS types created by `CREATE TYPE`, in creation order. Kept apart from `enums` because a
  /// cast to an enum is a label lookup while a cast to an alias is its base type's cast, and
  /// mixing the two lists would lose which rule applies. A CREATE TYPE name may not collide with
  /// a name in EITHER list.
  priv alias_types : Array[AliasType]
  /// Attached external catalogs registered via `Database::attach_catalog`.
  priv external_catalogs : Array[ExternalCatalog]
  /// Monotonic commit counter incremented on each committed persistent catalog/data write.
  priv mut commit_version : Int64
  /// Default connection context used by `Database::execute` / `execute_cancellable` / `open_query`.
  priv mut default_conn : Connection?
}

///|
/// One query result: schema plus chunked rows.
pub(all) struct QueryOutput {
  names : Array[String]
  types : Array[LogicalType]
  chunks : Array[Chunk]
}

///|
pub fn Database::new() -> Database {
  {
    tables: [],
    views: [],
    sequences: [],
    vector_size: engine_default_vector_size,
    optimize: true,
    regex_match_operator_full: false,
    order_by_non_integer_literal: false,
    scalar_subquery_error_on_multiple_rows: true,
    integer_division: false,
    ieee_floating_point_ops: true,
    error_on_division_by_zero: true,
    default_order_descending: false,
    default_collation: "",
    max_expression_depth: 1000,
    prepared: [],
    recursive_frames: [],
    macros: [],
    expanding_views: [],
    enums: [],
    alias_types: [],
    external_catalogs: [],
    commit_version: 0L,
    default_conn: None,
  }
}

///|
/// A database whose results are emitted in chunks of `vector_size` rows.
///
/// Exists so the chunk-size independence test can prove that partitioning never changes an
/// answer. A non-positive size falls back to the default rather than producing empty chunks.
pub fn Database::with_vector_size(vector_size : Int32) -> Database {
  let size = if vector_size > 0 {
    vector_size
  } else {
    engine_default_vector_size
  }
  {
    tables: [],
    views: [],
    sequences: [],
    vector_size: size,
    optimize: true,
    regex_match_operator_full: false,
    order_by_non_integer_literal: false,
    scalar_subquery_error_on_multiple_rows: true,
    integer_division: false,
    ieee_floating_point_ops: true,
    error_on_division_by_zero: true,
    default_order_descending: false,
    default_collation: "",
    max_expression_depth: 1000,
    prepared: [],
    recursive_frames: [],
    macros: [],
    expanding_views: [],
    enums: [],
    alias_types: [],
    external_catalogs: [],
    commit_version: 0L,
    default_conn: None,
  }
}

///|
/// A database that runs plans with or without the optimizer.
///
/// The unoptimized path is not a debugging leftover: it is the other half of
/// optimized-vs-unoptimized verification, and a rewrite nobody can turn off cannot be falsified.
pub fn Database::with_optimizer(self : Database, enabled : Bool) -> Database {
  let db = {
    tables: self.tables,
    views: self.views,
    sequences: self.sequences,
    vector_size: self.vector_size,
    optimize: enabled,
    regex_match_operator_full: self.regex_match_operator_full,
    order_by_non_integer_literal: self.order_by_non_integer_literal,
    scalar_subquery_error_on_multiple_rows: self.scalar_subquery_error_on_multiple_rows,
    integer_division: self.integer_division,
    ieee_floating_point_ops: self.ieee_floating_point_ops,
    error_on_division_by_zero: self.error_on_division_by_zero,
    default_order_descending: self.default_order_descending,
    default_collation: self.default_collation,
    max_expression_depth: self.max_expression_depth,
    prepared: self.prepared,
    recursive_frames: self.recursive_frames,
    macros: self.macros,
    expanding_views: self.expanding_views,
    enums: self.enums,
    alias_types: self.alias_types,
    external_catalogs: self.external_catalogs,
    commit_version: self.commit_version,
    default_conn: None,
  }
  db.default_conn = clone_default_connection_for_db(self.default_conn, db)
  db
}

///|
/// The working table of the recursive CTE being evaluated, innermost first.
///
/// A `WITH RECURSIVE` self-reference is not a table: it names the rows the previous iteration
/// produced. Looking it up here is what keeps that reference an ordinary FROM source instead of
/// a second binder, and the named refusal is what stops the same spelling outside a recursion
/// from reading a stale or unrelated table.
fn recursive_working_relation(
  db : Database,
  name : String,
) -> Relation raise EngineError {
  let target = name.to_lower()
  let mut index = db.recursive_frames.length() - 1
  while index >= 0 {
    let (candidate, relation) = db.recursive_frames[index]
    if candidate.to_lower() == target {
      return relation
    }
    index = index - 1
  }
  raise EngineError::NotSupported(
    feature="reference to a recursive CTE outside the definition being evaluated",
    detail="a WITH RECURSIVE self-reference names the working table only while that CTE's recursive term runs; anywhere else it would name a table the statement never created",
  )
}

///|
/// Evaluate a `WITH RECURSIVE` fixpoint.
///
/// The rule is SQL's, and it is the reason a recursive CTE is not a UNION of two queries:
/// `seed` runs once, then `step` runs REPEATEDLY, each time seeing only the rows the previous
/// iteration produced. UNION ALL keeps every produced row and stops when an iteration produces
/// none; UNION keeps only rows not produced before and stops when an iteration adds none. Both
/// forms are measured against DuckDB 2.0.1 by the corpus's own recursion.
///
/// `run` is the route that evaluates one SELECT body, so the plan route and the AST-walking
/// reference route each drive this same rule with their own executor; neither becomes the
/// other's witness for the recursion itself.
///
/// Two bounds are named rather than silent. More than `recursive_row_bound` rows, or more than
/// `recursive_iteration_bound` iterations, is refused by name: a recursion that needs them is a
/// recursion whose termination rule this engine cannot honour, and answering a prefix of it
/// would be a plausible wrong answer.
fn run_recursive_cte(
  db : Database,
  name : String,
  columns : Array[String],
  seed : SelectStmt,
  step : SelectStmt,
  all : Bool,
  run : (SelectStmt) -> Relation raise EngineError,
) -> Relation raise EngineError {
  let anchor = run(seed)
  let width = anchor.names.length()
  if width == 0 {
    raise EngineError::Binder(
      message="recursive CTE '" + name + "' returns no columns",
    )
  }
  // The declared column list renames the seed's output, and those names are what the recursive
  // term binds against -- `FROM r WHERE i < 20` reads column `i`, which only exists because the
  // CTE declared it.
  let anchor = derived_relation(anchor, None, columns)
  let names = anchor.names
  let mut types = anchor.types
  let mut result = anchor
  let mut working = anchor
  let mut iterations = 0
  while working.row_count > 0 {
    check_active_cancel()
    iterations = iterations + 1
    if iterations > recursive_iteration_bound {
      raise EngineError::NotSupported(
        feature="recursive CTE exceeding " +
          recursive_iteration_bound.to_string() +
          " iterations",
        detail="the recursion has not reached a fixed point within this engine's iteration bound; a prefix of it would not be the answer the query asks for",
      )
    }
    db.recursive_frames.push((name, working))
    let outcome = Ok(run(step)) catch { error => Err(error) }
    ignore(db.recursive_frames.pop())
    let stepped = match outcome {
      Ok(relation) => relation
      Err(error) => raise error
    }
    if stepped.names.length() != width {
      raise EngineError::Binder(
        message="recursive CTE '" +
          name +
          "' terms return different numbers of columns: " +
          width.to_string() +
          " and " +
          stepped.names.length().to_string(),
      )
    }
    // The two terms share one column type per position, decided the way a UNION decides it. The
    // working table is recast with the result, so a later iteration reads the same types the
    // first one produced.
    let unified : Array[LogicalType] = []
    for c = 0; c < width; c = c + 1 {
      unified.push(unify_setop_type(types[c], stepped.types[c]))
    }
    let mut changed = false
    for c = 0; c < width; c = c + 1 {
      if unified[c] != types[c] {
        changed = true
      }
    }
    if changed {
      types = unified
      result = cast_relation_to(result, types)
      working = cast_relation_to(working, types)
    }
    let stepped = cast_relation_to(stepped, types)
    // UNION ALL: every produced row is kept. UNION: only rows never produced before, and the
    // deduplication IS the termination rule -- an iteration that adds nothing ends it.
    let added = if all {
      stepped
    } else {
      filter_distinct_rows(dedupe_relation(stepped), result, false)
    }
    if added.row_count == 0 {
      break
    }
    result = concat_relations(result, added)
    if result.row_count > recursive_row_bound {
      raise EngineError::NotSupported(
        feature="recursive CTE producing more than " +
          recursive_row_bound.to_string() +
          " rows",
        detail="the recursion has not reached a fixed point within this engine's row bound; a prefix of it would not be the answer the query asks for",
      )
    }
    // The working table is the CTE, not the recursive term's projection: its columns are named
    // the way the CTE declared them, so the next iteration binds the same names the first one
    // did. Without the rename the second iteration sees the step's own output names.
    working = derived_relation(added, None, names)
  }
  result
}

///|
/// The iteration bound of a recursive CTE. Reaching it is a named refusal, never a truncation.
let recursive_iteration_bound : Int32 = 100000

///|
/// The row bound of a recursive CTE's accumulated result. Same rule as the iteration bound.
let recursive_row_bound : Int32 = 1000000

///|
/// Case-insensitive table lookup.
fn Database::find_table(self : Database, name : String) -> Table? {
  let target = name.to_lower()
  // A TEMP table lives in the session's own schema and SHADOWS the persistent table of the same
  // name (measured on 2.0.1: `SELECT * FROM t` reads the temp rows, and `DROP TABLE t` removes
  // the temp table first), so resolution is two passes and not one filter.
  match find_table_layer(self, target, true) {
    Some(table) => Some(table)
    None => find_table_layer(self, target, false)
  }
}

///|
/// The table of one schema layer, by case-insensitive name.
fn find_table_layer(db : Database, name : String, temp : Bool) -> Table? {
  let target = name.to_lower()
  for i = 0; i < db.tables.length(); i = i + 1 {
    if db.tables[i].temp == temp && db.tables[i].name.to_lower() == target {
      return Some(db.tables[i])
    }
  }
  None
}

///|
/// Case-insensitive view lookup, with the same TEMP shadowing rule as `find_table`.
fn Database::find_view(self : Database, name : String) -> View? {
  match find_view_layer(self, name, true) {
    Some(view) => Some(view)
    None => find_view_layer(self, name, false)
  }
}

///|
/// The view of one schema layer, by case-insensitive name.
fn find_view_layer(db : Database, name : String, temp : Bool) -> View? {
  let target = name.to_lower()
  for i = 0; i < db.views.length(); i = i + 1 {
    if db.views[i].temp == temp && db.views[i].name.to_lower() == target {
      return Some(db.views[i])
    }
  }
  None
}

///|
/// Execute the SQL string: every statement in it, in order, returning the LAST statement's
/// output.
///
/// DuckDB executes a semicolon-separated list in one command and answers with the last result,
/// so a call is not limited to one statement (see `batch.mbt` for the separator rules: only a
/// top-level `;` divides, and an empty statement is ignored). The first failure stops the batch
/// and is returned -- a statement before it has already run, which is DuckDB's measured behavior
/// too: `CREATE TABLE x ...; SELEC 1` leaves `x` behind.
///
/// This is the only place a `raise` is converted to a `Result`: callers inside the
/// engine propagate, and callers outside match on the structured error.
pub fn Database::execute(
  self : Database,
  sql : String,
) -> Result[QueryOutput, EngineError] {
  self.default_connection().execute(sql)
}

///|
/// Execute the SQL string with cooperative cancellation support.
pub fn Database::execute_cancellable(
  self : Database,
  sql : String,
  cancel : CancelToken,
) -> Result[QueryOutput, EngineError] {
  self.default_connection().execute_cancellable(sql, cancel)
}

///|
/// Whether the database's default connection has an open transaction.
///
/// A session can hold a transaction open across calls; this is how a caller avoids issuing a
/// second BEGIN, which this engine treats as an error that aborts the open transaction.
pub fn Database::in_transaction(self : Database) -> Bool {
  self.default_connection().in_transaction()
}

///|
/// Execute a statement through the reference path: the AST walked directly, no plan.
///
/// Kept deliberately. A plan is only trustworthy if there is something to compare it against,
/// and this is that something.
pub fn Database::execute_reference(
  self : Database,
  sql : String,
) -> Result[QueryOutput, EngineError] {
  self
  .default_connection()
  .run_reference(fn() {
    with_exec_context_result(ExecContext::from_database(self), fn() {
      let sql = expand_macro_calls(self, sql) catch {
        error => return Err(error)
      }
      match
        parse_sql_with(
          sql,
          self.regex_match_operator_full,
          default_order_descending=self.default_order_descending,
          max_expression_depth=self.max_expression_depth,
          enum_types=self.enums,
          alias_types=self.alias_types,
        ) {
        Err(error) => Err(error)
        Ok(statement) =>
          match statement {
            Select(stmt) =>
              Ok(execute_select_reference(self, stmt)) catch {
                error => Err(error)
              }
            _ =>
              Err(
                EngineError::NotSupported(
                  feature="reference path for non-SELECT statement",
                  detail="the reference path executes SELECT only",
                ),
              )
          }
      }
    })
  })
}

///|
/// Remove a table by name, returning whether one was found.
///
/// The catalog is an array, so removal keeps the order of the other tables. One helper is used
/// by DROP and by CREATE OR REPLACE so the two cannot disagree about which table disappears.
fn forget_table_layer(db : Database, name : String, temp : Bool) -> Bool {
  let mut found = false
  let kept : Array[Table] = []
  for table in db.tables {
    if !found && table.temp == temp && table.name.to_lower() == name.to_lower() {
      found = true
    } else {
      kept.push(table)
    }
  }
  db.tables.clear()
  for table in kept {
    db.tables.push(table)
  }
  found
}

///|
/// The ENUM type of one schema layer, by case-insensitive name.
fn find_enum(db : Database, name : String) -> EnumType? {
  let target = name.to_lower()
  for i = 0; i < db.enums.length(); i = i + 1 {
    if db.enums[i].name.to_lower() == target {
      return Some(db.enums[i])
    }
  }
  None
}

///|
/// Remove the ENUM type of a name, returning whether one was found. Creation order of the
/// other types is preserved, like the other catalog removers.
fn forget_enum(db : Database, name : String) -> Bool {
  let kept : Array[EnumType] = []
  let mut found = false
  for enum_type in db.enums {
    if !found && enum_type.name.to_lower() == name.to_lower() {
      found = true
    } else {
      kept.push(enum_type)
    }
  }
  db.enums.clear()
  for enum_type in kept {
    db.enums.push(enum_type)
  }
  found
}

///|
/// The ALIAS type of a name, by case-insensitive lookup.
fn find_alias(db : Database, name : String) -> AliasType? {
  let target = name.to_lower()
  for i = 0; i < db.alias_types.length(); i = i + 1 {
    if db.alias_types[i].name.to_lower() == target {
      return Some(db.alias_types[i])
    }
  }
  None
}

///|
/// Remove the ALIAS type of a name, returning whether one was found. Creation order of the other
/// types is preserved, like the other catalog removers.
fn forget_alias(db : Database, name : String) -> Bool {
  let kept : Array[AliasType] = []
  let mut found = false
  for alias_type in db.alias_types {
    if !found && alias_type.name.to_lower() == name.to_lower() {
      found = true
    } else {
      kept.push(alias_type)
    }
  }
  db.alias_types.clear()
  for alias_type in kept {
    db.alias_types.push(alias_type)
  }
  found
}

///|
/// Remove the view of one schema layer by name, returning whether one was found.
fn forget_view_layer(db : Database, name : String, temp : Bool) -> Bool {
  let mut found = false
  let kept : Array[View] = []
  for view in db.views {
    if !found && view.temp == temp && view.name.to_lower() == name.to_lower() {
      found = true
    } else {
      kept.push(view)
    }
  }
  db.views.clear()
  for view in kept {
    db.views.push(view)
  }
  found
}

///|
fn execute_statement(
  db : Database,
  statement : Statement,
) -> QueryOutput raise EngineError {
  check_active_cancel()
  match statement {
    Select(stmt) => execute_select(db, stmt)
    CreateTable(
      name~,
      columns~,
      collations~,
      generated~,
      defaults~,
      constraints~,
      if_not_exists~,
      or_replace~,
      temp~,
    ) => {
      let existing_table = find_table_layer(db, name, temp)
      let existing_view = find_view_layer(db, name, temp)
      let mut create = true
      if existing_table is Some(_) || existing_view is Some(_) {
        if or_replace {
          // The object kinds are not interchangeable: measured on 2.0.1, replacing a view with
          // a table (or the reverse) is a Catalog error rather than a drop-and-create.
          match existing_view {
            Some(_) =>
              raise EngineError::Catalog(
                message="Existing object '" +
                  name +
                  "' is of type View, trying to replace with type Table",
              )
            None => ()
          }
        } else if if_not_exists {
          create = false
        } else {
          raise EngineError::Catalog(
            message=match existing_table {
              Some(_) => "table '" + name + "' already exists"
              None => "view '" + name + "' already exists"
            },
          )
        }
      }
      if create {
        // A generated column is bound against the table's OWN schema before the catalog entry
        // is created: the expression's type IS the column type (measured on 2.0.1:
        // `b AS (a + 1)` over an INTEGER `a` is INTEGER), and DuckDB binds the expression at
        // CREATE rather than at the first read.
        //
        // The generated slots are typed UNKNOWN while binding, which makes a reference to one
        // detectable: this engine evaluates generated expressions over the stored columns only,
        // so an expression that reads another generated column is refused BY NAME instead of
        // being computed in an order the engine has not verified. DuckDB resolves that
        // dependency graph (and rejects a circular one); the corpus only reads base columns.
        let names : Array[String] = []
        let types : Array[LogicalType] = []
        for column in columns {
          let (column_name, column_type) = column
          names.push(column_name)
          types.push(column_type)
        }
        let schema : Schema = { names, types, origins: None, collations: None, }
        let bound_generated : Array[(Int32, BoundExpr)] = []
        for entry in generated {
          let (index, expression) = entry
          for other in generated {
            let (other_index, _) = other
            let (other_name, _) = columns[other_index]
            if expr_mentions_column(expression, other_name) {
              raise EngineError::NotSupported(
                feature="generated column that reads another generated column",
                detail="this engine evaluates a generated expression over the stored columns, so the dependency order between generated columns is not implemented; write the expression over base columns instead",
              )
            }
          }
          let bound = bind_expr(schema, expression)
          types[index] = bound.bound_type()
          bound_generated.push((index, bound))
        }
        // A DEFAULT is bound against the table's schema and must be a constant (DuckDB's own
        // Binder error is "DEFAULT expression cannot contain column references"). A default built
        // only from literals is evaluated once here, so a value the column type cannot hold is the
        // Conversion error DuckDB reports at CREATE; a default with a function call is NOT
        // evaluated here (that would run it once at CREATE, which DuckDB does not do), so such a
        // default's conversion error surfaces at the INSERT that uses it.
        let bound_defaults : Array[(Int32, BoundExpr)] = []
        for entry in defaults {
          let (index, expression) = entry
          let bound = bind_expr(schema, expression)
          if !bound_expression_is_constant(bound, names.length()) {
            raise EngineError::Binder(
              message="DEFAULT expression cannot contain column references",
            )
          }
          let casted = if bound.bound_type() == types[index] {
            bound
          } else {
            BCast(bound, types[index])
          }
          if expr_is_literal_only(expression) {
            ignore(eval_bound(Relation::unit(1), casted))
          }
          bound_defaults.push((index, casted))
        }
        // Validate the replacement schema BEFORE the old table is dropped. `CREATE OR REPLACE`
        // used to forget the table first, so an unsupported column type destroyed the table it
        // was supposed to replace -- a partial catalog write. DuckDB leaves the old table in
        // place when the statement fails.
        for column_type in types {
          if !logical_type_is_supported(column_type) {
            raise EngineError::NotSupported(
              feature="column type " + column_type.sql_name(),
              detail="this engine has no executable rule for this column type yet",
            )
          }
        }
        if existing_table is Some(_) {
          ignore(forget_table_layer(db, name, temp))
        }
        db.tables.push({
          name,
          temp,
          columns: names,
          types,
          generated: bound_generated,
          collations: column_collations_checked(collations),
          defaults: bound_defaults,
          constraints,
          rowids: [],
          pending: [],
          pending_rowids: [],
          typed: None,
          typed_dirty: false,
          next_rowid: 0L,
          version: 0L,
        })
        notify_local_table_write(name, temp)
      }
      QueryOutput::empty()
    }
    CreateTableAs(name~, query~, or_replace~, temp~, collations~) => {
      let existing_table = find_table_layer(db, name, temp)
      let existing_view = find_view_layer(db, name, temp)
      if existing_view is Some(_) && or_replace {
        raise EngineError::Catalog(
          message="Existing object '" +
            name +
            "' is of type View, trying to replace with type Table",
        )
      }
      if (existing_table is Some(_) || existing_view is Some(_)) && !or_replace {
        raise EngineError::Catalog(
          message=match existing_table {
            Some(_) => "table '" + name + "' already exists"
            None => "view '" + name + "' already exists"
          },
        )
      }
      let result = execute_select_relation(db, query)
      // The table stores the query's typed columns directly. Copying them into one
      // `Array[Scalar]` per row first (the old route) boxed every value twice: once into the
      // row and once into the typed storage the first read built. A CTAS over a materialised
      // range is exactly the case where that copy is the dominant cost, so it is skipped.
      //
      // A zero-column query has no typed storage to point at, and `Table::row_count` reads the
      // stored columns; those keep the row-wise route so their row count survives.
      let stored = result.types.length() > 0
      let empty_row : Array[Scalar] = []
      let rows : Array[Array[Scalar]] = if stored {
        []
      } else {
        Array::make(result.row_count, empty_row)
      }
      // DuckDB evaluates the query against the OLD table and replaces it afterwards, so
      // `CREATE OR REPLACE TABLE t AS SELECT ... FROM t` sees the rows it is replacing. The
      // drop therefore happens after the query has been read, not before it.
      if existing_table is Some(_) {
        ignore(forget_table_layer(db, name, temp))
      }
      let rowids = Array::makei(result.row_count, fn(i) { i.to_int64() })
      db.tables.push({
        name,
        temp,
        columns: result.names,
        types: result.types,
        generated: [],
        collations: collations_for_result(collations, result.names.length()),
        defaults: [],
        constraints: [],
        rowids: if stored {
          rowids
        } else {
          []
        },
        pending: rows,
        // The rows were just appended into a fresh table, so they carry the first identities.
        pending_rowids: if stored {
          []
        } else {
          Array::makei(rows.length(), fn(i) { i.to_int64() })
        },
        typed: if stored {
          Some(result.columns)
        } else {
          None
        },
        typed_dirty: !stored,
        next_rowid: result.row_count.to_int64(),
        version: 0L,
      })
      notify_local_table_write(name, temp)
      QueryOutput::empty()
    }
    CreateView(
      name~,
      columns~,
      query~,
      query_sql~,
      or_replace~,
      if_not_exists~,
      temp~,
    ) => {
      let existing_table = find_table_layer(db, name, temp)
      let existing_view = find_view_layer(db, name, temp)
      let mut create = true
      if existing_table is Some(_) || existing_view is Some(_) {
        if or_replace {
          // The kinds are not interchangeable; measured on 2.0.1, replacing a table with a view
          // is a Catalog error and leaves the table in place.
          match existing_table {
            Some(_) =>
              raise EngineError::Catalog(
                message="Existing object '" +
                  name +
                  "' is of type Table, trying to replace with type View",
              )
            None => ()
          }
        } else if if_not_exists {
          create = false
        } else {
          raise EngineError::Catalog(
            message=match existing_table {
              Some(_) => "table '" + name + "' already exists"
              None => "view '" + name + "' already exists"
            },
          )
        }
      }
      if create {
        // DuckDB BINDS the body at CREATE: measured on 2.0.1, a view naming a missing table is a
        // Catalog error and one naming a missing column is a Binder error, both raised by the
        // CREATE itself. The plan is built here and discarded -- the catalog keeps the query, and
        // each reference re-binds it, which is the late-binding rule measured separately.
        let plan = plan_select(db, query)
        let names = plan_output_names(plan)
        // DuckDB allows FEWER aliases than the query's columns and refuses more (measured).
        if columns.length() > names.length() {
          raise EngineError::Binder(
            message="More VIEW aliases than columns in query result",
          )
        }
        // OR REPLACE runs against the OLD view when the body names itself, so the bind above
        // happens before the old definition is forgotten.
        if existing_view is Some(_) {
          ignore(forget_view_layer(db, name, temp))
        }
        db.views.push({ name, columns, query, query_sql, temp, version: 0L, })
        notify_local_view_write(name, temp)
      }
      QueryOutput::empty()
    }
    InsertSelect(table~, path~, columns~, by_name~, query~, or_replace~) => {
      let target = match resolve_table_target_parts(db, path, table) {
        External(ext) => {
          let output = execute_select(db, query)
          return execute_insert_select_external(
            db, ext, table, columns, by_name, output,
          )
        }
        LocalView(_) =>
          raise EngineError::Catalog(
            message="cannot insert into view '" + table + "'",
          )
        LocalTable(t) => t
      }
      let output = execute_select(db, query)
      // Which target column each source column writes to. `BY NAME` matches on the name; the
      // default and `BY POSITION` match on position, over the whole table or over an explicit
      // column list. The row buffer is always the target's full width, so a BY NAME insert can
      // leave a column the query does not name as NULL -- which is DuckDB's rule, not padding.
      let indices : Array[Int32] = []
      if by_name {
        let seen : Array[String] = []
        for name in output.names {
          // Two source columns of the same name would both write one target column, and the
          // last would win. DuckDB rejects the statement (measured on 2.0.1: "Duplicate column
          // name \"i\" in INSERT"), so the pair must not be stored as if it were a match.
          for earlier in seen {
            if earlier.to_lower() == name.to_lower() {
              raise EngineError::Binder(
                message="Duplicate column name \"" + name + "\" in INSERT",
              )
            }
          }
          seen.push(name)
          match find_name(target.columns, name) {
            Some(index) => {
              // DuckDB's rule for a generated column is that it cannot be written: a BY NAME
              // insert that names one is the Binder error "Cannot insert into a generated
              // column", not a silent write to a value that is recomputed on read.
              if target.is_generated(index) {
                raise EngineError::Binder(
                  message="Cannot insert into a generated column",
                )
              }
              indices.push(index)
            }
            None =>
              raise EngineError::Binder(
                message="Table \"" +
                  table +
                  "\" does not have a column with name \"" +
                  name +
                  "\"",
              )
          }
        }
      } else if columns.length() > 0 {
        // A column list is a positional insert onto the named columns, in written order.
        if output.names.length() != columns.length() {
          raise EngineError::Binder(
            message="Column name/value mismatch for insert on \"" +
              table +
              "\": expected " +
              columns.length().to_string() +
              " columns but " +
              output.names.length().to_string() +
              " values were supplied",
          )
        }
        for index in resolve_insert_columns(table, target.columns, columns) {
          if target.is_generated(index) {
            raise EngineError::Binder(
              message="Cannot insert into a generated column",
            )
          }
          indices.push(index)
        }
      } else {
        // DuckDB binds the INSERT before running the query, so a width mismatch is an error even
        // though the query itself would succeed. Storing the shorter rows would pad the missing
        // columns with NULL, which is a partial row masquerading as data.
        // A generated column is not part of the positional list: measured on 2.0.1,
        // `INSERT INTO t VALUES (...)` over (a, b AS (a+1), c) takes two values and writes a
        // and c, and the generated count is not supplied.
        let insertable = target.insertable_indices()
        if output.names.length() != insertable.length() {
          raise EngineError::Binder(
            message="table '" +
              table +
              "' has " +
              insertable.length().to_string() +
              " columns but " +
              output.names.length().to_string() +
              " values were supplied",
          )
        }
        for c = 0; c < insertable.length(); c = c + 1 {
          indices.push(insertable[c])
        }
      }
      // DuckDB casts every source column to the target column type as part of the INSERT, and a
      // single uncastable value fails the whole statement. This used to append the query's raw
      // values without casting, so `insert into t select 'bad' from s` stored a VARCHAR value
      // in an INTEGER column -- a wrong state that no later statement could detect.
      //
      // The rows are staged and appended only after every cast has succeeded, so a failure
      // leaves the table exactly as it was, which is what DuckDB does.
      // A column the statement does not write takes its DEFAULT (NULL when it has none), which
      // is DuckDB's rule for both INSERT ... SELECT and INSERT ... BY NAME. The mask is computed
      // once: which target columns the source writes is a property of the statement.
      let written : Array[Bool] = Array::make(target.columns.length(), false)
      for index in indices {
        if index >= 0 && index < written.length() {
          written[index.to_int()] = true
        }
      }
      let defaulted : Array[Scalar] = []
      for index = 0; index < target.columns.length(); index = index + 1 {
        defaulted.push(
          if written[index] {
            Scalar::Null
          } else {
            target.default_value(index)
          },
        )
      }
      let staged : Array[Array[Scalar]] = []
      for chunk in output.chunks {
        check_active_cancel()
        for r = 0; r < chunk.row_count; r = r + 1 {
          if (r & 2047) == 0 {
            check_active_cancel()
          }
          let stored : Array[Scalar] = defaulted.copy()
          for c = 0; c < target.columns.length(); c = c + 1 {
            if written[c] {
              stored[c] = Scalar::Null
            }
          }
          for c = 0; c < output.names.length(); c = c + 1 {
            let target_index = indices[c]
            let from = output.types[c]
            let to = target.types[target_index]
            let value = chunk.value_at(r, c)
            // An identity cast is not a cast: routing it through `cast_scalar` would refuse a
            // LIST of the same type, whose values are already exact.
            stored[target_index] = if from == to {
              value
            } else {
              cast_scalar(value, from, to)
            }
          }
          staged.push(stored)
        }
      }
      if or_replace {
        target.delete_conflicting_rows(staged)
      }
      target.append_rows(staged)
      target.typed_dirty = true
      QueryOutput::empty()
    }
    DropTable(name~, path~, if_exists~) =>
      execute_drop_object(db, false, name, path, if_exists)
    DropView(name~, path~, if_exists~) =>
      execute_drop_object(db, true, name, path, if_exists)
    Insert(table~, path~, columns~, rows~, or_replace~) => {
      let target = match resolve_table_target_parts(db, path, table) {
        External(ext) =>
          return execute_insert_values_external(db, ext, table, columns, rows)
        LocalView(_) =>
          raise EngineError::Catalog(
            message="cannot insert into view '" + table + "'",
          )
        LocalTable(t) => t
      }
      // Without an explicit list the positional values map onto the INSERTABLE columns only:
      // measured on 2.0.1, a table (a, b AS (a+1), c) takes two values, not three.
      let insertable = target.insertable_indices()
      let width = if columns.length() == 0 {
        insertable.length()
      } else {
        columns.length()
      }
      // Resolve the explicit column list ONCE, not per cell: an unknown column or a name
      // written twice is a property of the statement, and resolving it up front also means a
      // duplicate cannot silently write the last value into the one column it names.
      let target_indices = if columns.length() == 0 {
        insertable
      } else {
        let resolved = resolve_insert_columns(table, target.columns, columns)
        for index in resolved {
          if target.is_generated(index) {
            raise EngineError::Binder(
              message="Cannot insert into a generated column",
            )
          }
        }
        resolved
      }
      // DuckDB leaves the table unchanged when any row of an INSERT fails, so the statement is
      // staged in a local buffer and appended only after every row has passed its cast. The
      // earlier code pushed each row as it went, which kept the rows before a failing one -- a
      // wrong state that outlives the statement.
      // A column the VALUES row does not write takes its DEFAULT (NULL when it has none).
      let written : Array[Bool] = Array::make(target.columns.length(), false)
      for index in target_indices {
        if index >= 0 && index < written.length() {
          written[index.to_int()] = true
        }
      }
      let defaulted : Array[Scalar] = []
      for index = 0; index < target.columns.length(); index = index + 1 {
        defaulted.push(
          if written[index] {
            Scalar::Null
          } else {
            target.default_value(index)
          },
        )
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
        let stored : Array[Scalar] = defaulted.copy()
        for i = 0; i < row.length(); i = i + 1 {
          let target_index = target_indices[i]
          // A literal needs no relation and no column: building one per cell made a
          // 100 000-row load allocate 200 000 single-element relations.
          let (scalar, scalar_type) = match row[i] {
            Literal(value~, logical_type~) => (value, logical_type)
            _ => {
              // `nextval('s')` in a VALUES cell is resolved here for the same reason as in a
              // SELECT: the evaluator needs the catalog entry whose state it advances.
              let value_column = eval_expr(
                unit,
                resolve_sequence_expr(db, row[i]),
              )
              (value_column.value_at(0), value_column.logical_type)
            }
          }
          stored[target_index] = cast_scalar(
            scalar,
            scalar_type,
            target.types[target_index],
          )
        }
        staged.push(stored)
      }
      if or_replace {
        target.delete_conflicting_rows(staged)
      }
      target.append_rows(staged)
      // Rebuilding here made every INSERT statement O(table), so a batched load was
      // quadratic. Mark it dirty instead and rebuild once, on the first read.
      target.typed_dirty = true
      QueryOutput::empty()
    }
    Update(table~, path~, table_alias~, assignments~, from~, where_~) =>
      execute_update(db, table, path, table_alias, assignments, from, where_)
    Delete(table~, path~, where_~) => execute_delete(db, table, path, where_)
    AlterColumnTypeUsing(table~, path~, column~, type_~, using_~, using_sql~) =>
      execute_alter_column_type_using(
        db, table, path, column, type_, using_, using_sql,
      )
    CreateEnum(name~, labels~, or_replace~) => {
      // Duplicate labels are the oracle's Invalid Input error, measured on 2.0.1:
      // "Attempted to create ENUM type with duplicate value sad".
      for i = 0; i < labels.length(); i = i + 1 {
        for j = i + 1; j < labels.length(); j = j + 1 {
          if labels[i] == labels[j] {
            raise EngineError::InvalidInput(
              message="Attempted to create ENUM type with duplicate value " +
                labels[i],
            )
          }
        }
      }
      // A user type name is one namespace: ENUM and ALIAS types share it, and a built-in type name
      // is already taken (measured on 2.0.1: `CREATE TYPE integer AS ENUM('a')` is the Catalog
      // error `Type with name "integer" already exists!`). The name is checked BEFORE any state
      // changes, so a rejected CREATE leaves the catalog exactly as it was.
      if is_duckdb_builtin_type_name(name) {
        raise EngineError::Catalog(
          message="Type with name \"" + name + "\" already exists!",
        )
      }
      let existing = find_enum(db, name) is Some(_) ||
        find_alias(db, name) is Some(_)
      if existing {
        if !or_replace {
          raise EngineError::Catalog(
            message="Type with name \"" + name + "\" already exists!",
          )
        }
        ignore(forget_enum(db, name))
        ignore(forget_alias(db, name))
      }
      db.enums.push({ name, labels, })
      notify_local_type_write(name)
      QueryOutput::empty()
    }
    CreateTypeAlias(name~, base~, or_replace~) => {
      // The same namespace rule as CreateEnum. `OR REPLACE` may change an ENUM into an ALIAS or
      // the reverse: measured on 2.0.1, `CREATE OR REPLACE TYPE mood AS INTEGER` replaces an
      // ENUM named mood and the name then types to INTEGER.
      if is_duckdb_builtin_type_name(name) {
        raise EngineError::Catalog(
          message="Type with name \"" + name + "\" already exists!",
        )
      }
      let existing = find_enum(db, name) is Some(_) ||
        find_alias(db, name) is Some(_)
      if existing {
        if !or_replace {
          raise EngineError::Catalog(
            message="Type with name \"" + name + "\" already exists!",
          )
        }
        ignore(forget_enum(db, name))
        ignore(forget_alias(db, name))
      }
      db.alias_types.push({ name, base, })
      notify_local_type_write(name)
      QueryOutput::empty()
    }
    CreateSequence(name~, start~, temp~) => {
      // A table and a sequence share one name space, as they do in DuckDB. Registering the
      // second object under an existing name would leave `FROM name` and `nextval('name')`
      // disagreeing about what the name means.
      if find_sequence_layer(db, name, temp) is Some(_) {
        raise EngineError::Catalog(
          message="sequence '" + name + "' already exists",
        )
      }
      if find_table_layer(db, name, temp) is Some(_) {
        raise EngineError::Catalog(
          message="a table named '" + name + "' already exists",
        )
      }
      db.sequences.push({
        name,
        temp,
        start,
        // The first `nextval` produces `start`; the counter is not advanced until then.
        last_value: 0L,
        started: false,
        version: 0L,
      })
      notify_local_sequence_write(name, temp)
      QueryOutput::empty()
    }
    CreateMacro(temp=true, ..) =>
      raise EngineError::NotSupported(
        feature="CREATE TEMP MACRO",
        detail="macros have no connection-local catalog; registering this macro would expose it to other connections",
      )
    CreateMacro(name~, params~, body~, is_table~, or_replace~, ..) => {
      let existing = find_macro(db, name) is Some(_)
      if existing && !or_replace {
        // Measured on 2.0.1: a second plain CREATE of the same name is a Catalog Error, and only
        // OR REPLACE overwrites.
        raise EngineError::Catalog(
          message="Macro Function with name \"" + name + "\" already exists!",
        )
      }
      if existing {
        ignore(forget_macro(db, name))
      }
      db.macros.push({ name, params, body, is_table, })
      notify_local_macro_write(name)
      QueryOutput::empty()
    }
    Set(name~, value~) => {
      // `SET regex_match_operator_semantics` is a real session setting: `full` makes `~` a full
      // match instead of a partial one. DuckDB accepts `partial`/`full` case-insensitively and
      // rejects anything else, so an unknown value is an invalid-input error rather than a
      // silently accepted default.
      if name.to_lower() == "regex_match_operator_semantics" {
        let text = match value {
          Literal(value=String(text), ..) => text
          _ =>
            raise EngineError::Binder(
              message="SET regex_match_operator_semantics requires a string literal",
            )
        }
        match text.to_lower() {
          "partial" => db.regex_match_operator_full = false
          "full" => db.regex_match_operator_full = true
          _ =>
            raise EngineError::InvalidInput(
              message="unrecognized value for setting regex_match_operator_semantics: " +
                text,
            )
        }
        return QueryOutput::empty()
      }
      // `order_by_non_integer_literal` is a real boolean session setting. DuckDB's default
      // rejects a non-integer literal ORDER BY key; with the setting the same key is a
      // constant with no effect. Both states are implemented (see `BindSortKeys`), so this
      // setting cannot be a lie: it changes whether a statement is rejected, and nothing has
      // to be silently ignored. Value forms measured on 2.0.1: the boolean literal, 1/0, and
      // the strings 'true'/'false'; anything else is an invalid-input error.
      if name.to_lower() == "order_by_non_integer_literal" {
        let enabled = match value {
          Literal(value=Bool(flag), ..) => Some(flag)
          Literal(value=Int(number), ..) =>
            if number == 1L {
              Some(true)
            } else if number == 0L {
              Some(false)
            } else {
              None
            }
          Literal(value=String(text), ..) =>
            match text.to_lower() {
              "true" => Some(true)
              "false" => Some(false)
              _ => None
            }
          _ => None
        }
        match enabled {
          Some(flag) => db.order_by_non_integer_literal = flag
          None =>
            raise EngineError::InvalidInput(
              message="SET order_by_non_integer_literal requires a boolean value",
            )
        }
        return QueryOutput::empty()
      }
      // `scalar_subquery_error_on_multiple_rows` is a real boolean session setting: TRUE (the
      // default) makes a scalar subquery that returns more than one row an error, and FALSE
      // makes it return one of the rows instead. Both states are implemented, so accepting
      // the setting cannot be a lie. Value forms are the same ones the other boolean settings
      // accept, measured on 2.0.1: the boolean literal, 1/0, and the strings 'true'/'false'.
      if name.to_lower() == "scalar_subquery_error_on_multiple_rows" {
        let enabled = match value {
          Literal(value=Bool(flag), ..) => Some(flag)
          Literal(value=Int(number), ..) =>
            if number == 1L {
              Some(true)
            } else if number == 0L {
              Some(false)
            } else {
              None
            }
          Literal(value=String(text), ..) =>
            match text.to_lower() {
              "true" => Some(true)
              "false" => Some(false)
              _ => None
            }
          _ => None
        }
        match enabled {
          Some(flag) => db.scalar_subquery_error_on_multiple_rows = flag
          None =>
            raise EngineError::InvalidInput(
              message="SET scalar_subquery_error_on_multiple_rows requires a boolean value",
            )
        }
        return QueryOutput::empty()
      }
      // The four remaining settings this engine CARRIES change what a statement returns, and all
      // of them are implemented in both states. Each one is measured on the pinned 2.0.1 lane:
      // the value forms are the boolean literal, 1/0 and the strings 'true'/'false', the same
      // ones the settings above accept.
      if name.to_lower() == "integer_division" {
        db.integer_division = session_bool_value(name, value)
        install_session_arithmetic(db)
        return QueryOutput::empty()
      }
      if name.to_lower() == "ieee_floating_point_ops" {
        db.ieee_floating_point_ops = session_bool_value(name, value)
        install_session_arithmetic(db)
        return QueryOutput::empty()
      }
      if name.to_lower() == "error_on_division_by_zero" {
        db.error_on_division_by_zero = session_bool_value(name, value)
        install_session_arithmetic(db)
        return QueryOutput::empty()
      }
      if name.to_lower() == "max_expression_depth" {
        // DuckDB takes an integer here and uses it as the parser's expression depth limit. A
        // value that is not a positive integer would make every expression pass or every
        // expression fail, so it is refused rather than clamped to something plausible.
        let limit = match value {
          Literal(value=Int(number), ..) =>
            if number > 0L && number <= 2147483647L {
              Some(number.to_int())
            } else {
              None
            }
          _ => None
        }
        match limit {
          Some(number) => db.max_expression_depth = number
          None =>
            raise EngineError::InvalidInput(
              message="SET max_expression_depth requires a positive integer value",
            )
        }
        return QueryOutput::empty()
      }
      if name.to_lower() == "default_order" {
        // Both spellings reach here: `SET default_order = 'DESC'` and the PRAGMA form DuckDB's
        // own test uses. An unrecognised value is an invalid-input error, not a silent default.
        db.default_order_descending = default_order_descending_from(Some(value))
        return QueryOutput::empty()
      }
      if name.to_lower() == "default_collation" {
        // `SET default_collation = 'nocase'` (and the bare spelling `= nocase`) makes every
        // plain VARCHAR comparison, GROUP BY key, ORDER BY key and DISTINCT value use that
        // collation unless the expression names an explicit COLLATE. The name is validated
        // HERE, which is where DuckDB reports an unknown one: `SET default_collation =
        // 'idontexist'` is the Catalog error "Collation with name idontexist does not exist!".
        db.default_collation = default_collation_name_from(value)
        // Install immediately as well as at statement entry: a batch such as
        // `SET default_collation='nocase'; SELECT 'a' = 'A'` runs both statements inside one
        // `execute` call, whose only install happens before the SET.
        install_session_collation(db)
        return QueryOutput::empty()
      }
      // `enable_optimizer` / `disable_optimizer` are DuckDB's linked pair: `SET
      // disable_optimizer=true` and `PRAGMA disable_optimizer` turn the planner's statistics
      // propagation off, which is OBSERVABLE through `STATS(expr)` (measured on 2.0.1: with the
      // optimizer disabled `SELECT STATS(i+1) FROM integers` answers NULL). The flag is carried
      // (it also selects the physical optimizer), so this is a real setting rather than a no-op.
      if name.to_lower() == "enable_optimizer" {
        db.optimize = session_bool_value(name, value)
        return QueryOutput::empty()
      }
      if name.to_lower() == "disable_optimizer" {
        db.optimize = !session_bool_value(name, value)
        return QueryOutput::empty()
      }
      // Every setting left is judged by ONE criterion: can it change a single value this engine
      // computes? A setting that only selects an execution strategy, a verification pass, a
      // resource limit or a diagnostic output channel cannot, and is accepted as an explicit,
      // documented no-op (see `session_noop_setting`). Anything else is REFUSED BY NAME:
      // `timezone` changes what a query means or returns, and silently ignoring it would answer
      // a question the user did not ask while reporting success. Naming the setting is what
      // makes the refusal actionable.
      if name.to_lower() == "timezone" || name.to_lower() == "time_zone" {
        raise EngineError::NotSupported(
          feature="SET " + name,
          detail="this engine's session time zone is FIXED to UTC (see temporal.mbt): the posix subset has no time zone database, and the pinned corpus records its zone-aware answers with +00; accepting another zone and ignoring it would change no value while claiming it did",
        )
      }
      if !session_noop_setting(name) {
        raise EngineError::NotSupported(
          feature="SET " + name,
          detail="this setting could change a value or an error this engine returns, so it is refused rather than ignored; the accepted no-ops are the execution-strategy, resource-limit, verification and profiling-output settings (see session_noop_setting), and the carried settings are regex_match_operator_semantics, order_by_non_integer_literal, scalar_subquery_error_on_multiple_rows, integer_division, ieee_floating_point_ops, error_on_division_by_zero, default_order, default_collation and max_expression_depth",
        )
      }
      QueryOutput::empty()
    }
    // There is no WAL or persistent file to flush, so the statement is a documented no-op.
    Checkpoint => QueryOutput::empty()
    // An index changes no query's rows, only how they are found, and this engine has no access
    // paths to build. The statement is validated -- the table must exist, as DuckDB requires --
    // and records nothing; the same rule the in-memory CHECKPOINT follows.
    CreateIndex(name~, table~, path~, columns~, if_not_exists~) => {
      ignore(name)
      ignore(columns)
      ignore(if_not_exists)
      match resolve_table_target_parts(db, path, table) {
        LocalTable(_) => ()
        _ =>
          raise EngineError::Catalog(
            message="Table with name " + table + " does not exist!",
          )
      }
      QueryOutput::empty()
    }
    Pragma(name~, value~) => {
      // A PRAGMA is DuckDB's older spelling of the same toggle. It is judged by the same
      // criterion as SET: a PRAGMA that selects an execution strategy, a verification pass, a
      // resource limit or a diagnostic output channel cannot change a value this engine
      // computes, so it is accepted as a documented no-op. A setting this engine carries has
      // its PRAGMA form accepted too, because it changes the same session value.
      //
      // `default_order` is one of the settings this engine CARRIES, so its PRAGMA form is the same
      // statement as the SET form and changes the same session value. DuckDB accepts both
      // spellings and its own test file uses the PRAGMA one.
      if name.to_lower() == "default_order" {
        db.default_order_descending = default_order_descending_from(value)
        return QueryOutput::empty()
      }
      // `PRAGMA default_collation='nocase'` is DuckDB's deprecated spelling of the same session
      // value (measured on 2.0.1: it prints a deprecation warning and changes the default).
      // This engine emits no warnings, so the pair is accepted as the same setting.
      if name.to_lower() == "default_collation" {
        let given = match value {
          Some(inner) => default_collation_name_from(inner)
          None =>
            raise EngineError::InvalidInput(
              message="PRAGMA default_collation requires a value",
            )
        }
        db.default_collation = given
        install_session_collation(db)
        return QueryOutput::empty()
      }
      // The optimizer pair is a real setting here too: a bare PRAGMA means TRUE (disable turns
      // propagation off), and the value forms are the same ones SET accepts.
      if name.to_lower() == "enable_optimizer" ||
        name.to_lower() == "disable_optimizer" {
        let enabled = match value {
          Some(inner) => session_bool_value(name, inner)
          None => true
        }
        db.optimize = if name.to_lower() == "disable_optimizer" {
          !enabled
        } else {
          enabled
        }
        return QueryOutput::empty()
      }
      // A bare PRAGMA means TRUE in DuckDB, so no value is required. The value is not evaluated:
      // it is a no-op either way, and evaluating an expression for a setting this engine does
      // not carry would invent a rule the oracle has not been checked against here.
      if !session_noop_setting(name) {
        raise EngineError::NotSupported(
          feature="PRAGMA " + name,
          detail="this pragma could change a value or an error this engine returns, so it is refused rather than ignored; only the execution-strategy, resource-limit, verification and profiling-output pragmas are accepted as documented no-ops (see session_noop_setting)",
        )
      }
      QueryOutput::empty()
    }
    Reset(name~) => {
      if name.to_lower() == "regex_match_operator_semantics" {
        db.regex_match_operator_full = false
      } else if name.to_lower() == "order_by_non_integer_literal" {
        db.order_by_non_integer_literal = false
      } else if name.to_lower() == "scalar_subquery_error_on_multiple_rows" {
        db.scalar_subquery_error_on_multiple_rows = true
      } else if name.to_lower() == "integer_division" {
        db.integer_division = false
      } else if name.to_lower() == "ieee_floating_point_ops" {
        db.ieee_floating_point_ops = true
      } else if name.to_lower() == "error_on_division_by_zero" {
        db.error_on_division_by_zero = true
      } else if name.to_lower() == "max_expression_depth" {
        db.max_expression_depth = 1000
      } else if name.to_lower() == "default_order" {
        db.default_order_descending = false
      } else if name.to_lower() == "default_collation" {
        db.default_collation = ""
      } else if name.to_lower() == "enable_optimizer" ||
        name.to_lower() == "disable_optimizer" {
        db.optimize = true
      } else if session_noop_setting(name) {
        // A setting accepted as a documented no-op is reset to the same nothing. DuckDB accepts
        // RESET threads (measured on 2.0.1); refusing the reset of a setting this engine already
        // accepted would make the pair inconsistent.
        ()
      } else {
        raise EngineError::NotSupported(
          feature="RESET " + name,
          detail="only RESET of a setting this engine carries or accepts as a documented no-op is implemented; resetting a setting it refuses would be a no-op whose value nobody checked",
        )
      }
      // The same immediate install the SET arm does, for `RESET ...` inside a batch:
      // the statement entry point already installed the values this reset is replacing.
      install_session_arithmetic(db)
      install_session_collation(db)
      QueryOutput::empty()
    }
    BeginTransaction | CommitTransaction | RollbackTransaction =>
      raise EngineError::Transaction(
        message="transaction control statement must execute via a Connection",
      )
  }
}

///|
/// The boolean a session setting was given, or an invalid-input error.
///
/// The forms are the ones DuckDB 2.0.1 accepts for every boolean setting this engine carries
/// (measured): the boolean literal, 1/0, and the strings 'true'/'false' case-insensitively.
fn session_bool_value(name : String, value : Expr) -> Bool raise EngineError {
  let enabled = match value {
    Literal(value=Bool(flag), ..) => Some(flag)
    Literal(value=Int(number), ..) =>
      if number == 1L {
        Some(true)
      } else if number == 0L {
        Some(false)
      } else {
        None
      }
    Literal(value=String(text), ..) =>
      match text.to_lower() {
        "true" => Some(true)
        "false" => Some(false)
        _ => None
      }
    _ => None
  }
  match enabled {
    Some(flag) => flag
    None =>
      raise EngineError::InvalidInput(
        message="SET " + name + " requires a boolean value",
      )
  }
}

///|
/// The direction `default_order` was given, or an invalid-input error.
///
/// Measured on 2.0.1: 'ASC', 'ASCENDING', 'DESC' and 'DESCENDING' are accepted
/// case-insensitively (`PRAGMA default_order='descending'` succeeds), and any other value is an
/// invalid-input error naming the option and the value -- including a boolean or a number,
/// which DuckDB reports as `Unrecognized parameter for option DEFAULT_ORDER "true"`. The
/// setting names the DEFAULT for a key that writes no direction; an explicit ASC or DESC still
/// wins.
fn default_order_descending_from(value : Expr?) -> Bool raise EngineError {
  let text = match value {
    Some(Literal(value=String(text), ..)) => text.to_lower()
    Some(Literal(value=Bool(flag), ..)) => if flag { "true" } else { "false" }
    Some(Literal(value=Int(number), ..)) => number.to_string()
    Some(_) =>
      raise EngineError::InvalidInput(
        message="default_order requires a string value",
      )
    None =>
      raise EngineError::InvalidInput(message="default_order requires a value")
  }
  match text {
    "asc" | "ascending" => false
    "desc" | "descending" => true
    _ =>
      raise EngineError::InvalidInput(
        message="Unrecognized parameter for option DEFAULT_ORDER \"" +
          text +
          "\".",
      )
  }
}

///|
/// The normalised collation name `SET default_collation` was given, or an error.
///
/// Measured on 2.0.1 for the value forms:
/// * a string literal (`'nocase'`), a bare identifier (`nocase`) and a dotted bare name
///   (`nocase.nfc`) all set the value;
/// * the empty string and the name `BINARY` both select the binary default (they answer
///   `current_setting('default_collation')` empty and compare exactly);
/// * any other name is DuckDB's Catalog error, raised when the SET runs rather than when the
///   next query compares: `SET default_collation='idontexist'` fails with "Collation with name
///   idontexist does not exist!".
///
/// `BINARY` is special-cased as a WHOLE name: measured, `SET default_collation='BINARY'` is
/// accepted while `SET default_collation='binary.nocase'` is the Catalog error, so BINARY is
/// not a segment a chain may start with.
fn default_collation_name_from(value : Expr) -> String raise EngineError {
  let text = match default_collation_value_text(value) {
    Some(text) => text
    None =>
      raise EngineError::InvalidInput(
        message="SET default_collation requires a collation name",
      )
  }
  let lowered = text.to_lower()
  if lowered == "" || lowered == "binary" {
    ""
  } else {
    // Validates every segment (`NOCASE.NFC` passes, `idontexist` is the Catalog error).
    ignore(collation_steps(lowered))
    lowered
  }
}

///|
/// The text of a value written after `SET default_collation =`: a string literal, or a bare
/// (possibly dotted) identifier expression.
fn default_collation_value_text(value : Expr) -> String? {
  match value {
    Literal(value=Scalar::String(text), ..) => Some(text)
    _ => default_collation_identifier_text(value)
  }
}

///|
/// A bare dotted name (`nocase`, `nocase.nfc`) as text, or `None` when the expression is not one.
fn default_collation_identifier_text(value : Expr) -> String? {
  match value {
    // `a.b` parses as a QUALIFIED column reference, not a field access, so the dotted bare
    // spelling `SET default_collation = nocase.nfc` arrives here with a qualifier.
    Column(name~, qualifier~) =>
      match qualifier {
        Some(prefix) => Some(prefix + "." + name)
        None => Some(name)
      }
    FieldAccess(expr~, field~) =>
      match default_collation_identifier_text(expr) {
        Some(base) => Some(base + "." + field)
        None => None
      }
    _ => None
  }
}

///|
/// Whether a session setting may be accepted as a DOCUMENTED NO-OP.
///
/// The test is not "is it convenient" but "could accepting it change a single value or a single
/// error this engine returns". A setting that only chooses HOW a query is executed, whether an
/// internal self-check runs, how much memory it may use, or where a diagnostic is written cannot
/// change a value, so it is accepted; a setting that changes what a query MEANS (`timezone`)
/// does not, and stays refused by name. The settings this engine actually implements
/// (`default_collation` included) are carried by `Database` instead, and are never routed
/// through this predicate.
///
/// Each accepted family and why it is inert here:
/// * `threads` -- every plan runs on one thread; there is no parallel operator to configure.
/// * `debug_force_external` -- selects a spilling execution strategy; the rows are identical by
///   definition, and this engine has no spilling operator to switch.
/// * `debug_disable_optimizer` / `disabled_optimizers` -- select which semantics-preserving
///   rewrites run. This engine's rewrites are verified to give the same rows with and without
///   them (the optimized-vs-unoptimized path exists for exactly that check), so the selection
///   cannot change a value. `enable_optimizer`/`disable_optimizer` are NOT here: `STATS(expr)`
///   observes whether propagation ran, so those two are carried by `Database` instead.
/// * `enable_profiling` / `disable_profiling` / `profiling_output` /
///   `profiling_renderer_settings` / `explain_output` -- write diagnostic output that no query
///   result depends on; this engine implements no profiler and no EXPLAIN, so the channel is
///   empty either way.
/// * `disable_verification` / `verify_parallelism` / `disable_verify_parallelism` /
///   `debug_verification_mode` -- switch DuckDB's internal self-checks, which never alter a row.
/// * `debug_verify_serializer` / `debug_verify_aggregate_state_export` -- switch the serializer
///   and aggregate-state export self-checks. A passing check leaves every row and every error
///   unchanged, and this engine has neither a serializer nor an exportable state to verify.
/// * `variant_minimum_shredding_size` -- selects the VARIANT storage layout (shredding). The
///   logical value, its comparisons and its rendering are identical either way, and this engine
///   stores variants unshredded, so there is no layout to tune.
/// * `memory_limit` -- a resource limit; it can only make a query fail earlier, and this engine
///   does no memory accounting, so no value depends on it.
fn session_noop_setting(name : String) -> Bool {
  match name.to_lower() {
    "threads"
    | "debug_force_external"
    | "debug_disable_optimizer"
    | "disabled_optimizers"
    | "enable_profiling"
    | "disable_profiling"
    | "profiling_output"
    | "profiling_renderer_settings"
    | "explain_output"
    | "disable_verification"
    | "verify_parallelism"
    | "disable_verify_parallelism"
    | "debug_verification_mode"
    | "debug_verify_serializer"
    | "debug_verify_aggregate_state_export"
    | "variant_minimum_shredding_size"
    | "memory_limit" => true
    _ => false
  }
}

///|
/// Rows in the table, counting rows still pending in the write buffer.
fn Table::row_count(self : Table) -> Int32 {
  let stored = match self.typed {
    Some(columns) =>
      if columns.length() > 0 {
        columns[0].row_count()
      } else {
        0
      }
    None => 0
  }
  stored + self.pending.length()
}

///|
/// Merge inserted rows into the typed storage.
///
/// Called by readers, so an insert costs O(inserted) and a read pays one typed copy of the
/// pending rows only. Rebuilding from the whole row list on every insert is what made batched
/// loads quadratic.
fn Table::flush(self : Table) -> Unit {
  if self.pending.length() == 0 {
    return
  }
  let width = self.types.length()
  let stored = match self.typed {
    Some(columns) => columns
    None => Array::makei(width, fn(c) { Column::nulls(self.types[c], 0) })
  }
  let added = self.pending.length()
  let grown = Array::makei(width, fn(c) {
    // A bulk load merges into empty columns. Building those straight from the pending rows is
    // one pass; materialising an intermediate scalar array first made the merge about twice
    // as expensive as the query that follows it.
    if stored[c].row_count() == 0 {
      column_from_pending(self.types[c], self.pending, c, added)
    } else {
      let values = Array::makei(added, fn(i) {
        let row = self.pending[i]
        if c < row.length() {
          row[c]
        } else {
          Scalar::Null
        }
      })
      stored[c].append(values)
    }
  })
  self.typed = Some(grown)
  // Identities move with the rows they were given to, in the same order, so a flush can never
  // renumber a row that was already visible.
  self.rowids = self.rowids + self.pending_rowids
  self.pending = []
  self.pending_rowids = []
  self.typed_dirty = false
}

///|
/// Replace a table's stored rows and identities in one step.
///
/// DML stages every new row first and calls this only after the whole statement has evaluated
/// and cast, so a failing row cannot leave the rows before it written. DuckDB leaves the table
/// unchanged when a statement fails; a partial write here would be a wrong STATE that outlives
/// the statement.
fn Table::replace_rows(
  self : Table,
  rows : Array[Array[Scalar]],
  rowids : Array[Int64],
) -> Unit raise EngineError {
  if rows.length() != rowids.length() {
    raise EngineError::Internal(
      message="a rewrite has " +
        rows.length().to_string() +
        " rows but " +
        rowids.length().to_string() +
        " identities",
    )
  }
  self.check_replacement_rows(rows)
  let built = Relation::from_rows(self.columns, self.types, rows)
  self.typed = Some(built.columns)
  self.rowids = rowids
  self.pending = []
  self.pending_rowids = []
  self.typed_dirty = false
  notify_local_table_write(self.name, self.temp)
}

///|
/// Remove the stored rows an `INSERT OR REPLACE` conflicts with: for every UNIQUE or PRIMARY
/// KEY constraint, a stored row whose key equals an incoming row's key is dropped before the
/// insert (NULL keys never collide, as in the constraint check). DuckDB replaces exactly those
/// rows; a row that conflicts on no constrained column stays.
fn Table::delete_conflicting_rows(
  self : Table,
  rows : Array[Array[Scalar]],
) -> Unit raise EngineError {
  let wanted : Array[(Int32, Map[String, Bool])] = []
  for constraint in self.constraints {
    let index = self.constraint_column_index(constraint.column)
    match constraint.kind {
      Unique | PrimaryKey => {
        let keys : Map[String, Bool] = Map([])
        for row in rows {
          let value = constraint_cell(row, index)
          if !value.is_null() {
            keys[value.to_canonical_string()] = true
          }
        }
        wanted.push((index, keys))
      }
      NotNull => ()
    }
  }
  if wanted.length() == 0 {
    return
  }
  // The pending rows are merged first, so the stored rows and their identities are one list.
  self.flush()
  let stored = self.row_count()
  let kept : Array[Array[Scalar]] = []
  let kept_rowids : Array[Int64] = []
  for r = 0; r < stored; r = r + 1 {
    let row = self.row_at(r)
    let mut conflicts = false
    for entry in wanted {
      let (index, keys) = entry
      let value = constraint_cell(row, index)
      if !value.is_null() && keys.contains(value.to_canonical_string()) {
        conflicts = true
      }
    }
    if !conflicts {
      kept.push(row)
      kept_rowids.push(self.rowids[r])
    }
  }
  self.replace_rows(kept, kept_rowids)
}

///|
/// The value an INSERT stores for a column it does not write: the bound DEFAULT expression, or
/// NULL when the column has none. The expression is a constant over the unit relation.
fn Table::default_value(
  self : Table,
  index : Int32,
) -> Scalar raise EngineError {
  for entry in self.defaults {
    let (at, expression) = entry
    if at.to_int() == index {
      return eval_bound(Relation::unit(1), expression).value_at(0)
    }
  }
  Scalar::Null
}

///|
/// Whether an expression is built only from literals (no function call, no column reference).
///
/// A DEFAULT is evaluated once at CREATE only when it is literal-only, so a value the column type
/// cannot hold is the Conversion error DuckDB reports at CREATE while a volatile default is never
/// run at CREATE (which would consume a sequence value DuckDB does not consume there).
fn expr_is_literal_only(expr : Expr) -> Bool {
  match expr {
    Literal(..) => true
    ListLiteral(elements~) => elements.all(fn(e) { expr_is_literal_only(e) })
    StructLiteral(fields~) => fields.all(fn(f) { expr_is_literal_only(f.1) })
    Unary(operand~, ..) => expr_is_literal_only(operand)
    Cast(expr~, ..) => expr_is_literal_only(expr)
    _ => false
  }
}

///|
/// The index of a constraint's column, or -1 when the table no longer names it.
fn Table::constraint_column_index(self : Table, name : String) -> Int32 {
  for i = 0; i < self.columns.length(); i = i + 1 {
    if self.columns[i] == name {
      return i
    }
  }
  -1
}

///|
/// The constraint cell of a row, or NULL when the row is too short to carry it.
fn constraint_cell(row : Array[Scalar], index : Int32) -> Scalar {
  if index >= 0 && index < row.length() {
    row[index]
  } else {
    Scalar::Null
  }
}

///|
/// DuckDB's NOT NULL message: `NOT NULL constraint failed: <table>.<column>`.
fn not_null_violation(table_name : String, column : String) -> String {
  "NOT NULL constraint failed: " + table_name + "." + column
}

///|
/// DuckDB's UNIQUE message: `Duplicate key "<column>: <value>" violates unique constraint.`
fn duplicate_key_violation(column : String, value : Scalar) -> String {
  "Duplicate key \"" +
  column +
  ": " +
  value.to_duckdb_string() +
  "\" violates unique constraint."
}

///|
/// DuckDB's PRIMARY KEY message: `Duplicate key "<column>: <value>" violates primary key
/// constraint.` (measured on 2.0.1; the UNIQUE sentence differs only in "unique").
fn primary_key_duplicate_violation(column : String, value : Scalar) -> String {
  "Duplicate key \"" +
  column +
  ": " +
  value.to_duckdb_string() +
  "\" violates primary key constraint."
}

///|
/// The duplicate message for a constraint KIND. A PRIMARY KEY duplicate keeps its own sentence;
/// the UNIQUE one says "unique constraint".
fn duplicate_constraint_violation(
  kind : ColumnConstraintKind,
  column : String,
  value : Scalar,
) -> String {
  match kind {
    PrimaryKey => primary_key_duplicate_violation(column, value)
    NotNull | Unique => duplicate_key_violation(column, value)
  }
}

///|
/// Check a replacement row set as the table's WHOLE new state: NOT NULL per row and UNIQUE
/// across the set. UPDATE and DELETE rewrite through `replace_rows`, and DuckDB applies the
/// same constraints to an UPDATE (`UPDATE p SET d = NULL` on a NOT NULL column is a constraint
/// error), so the check belongs to the rewrite rather than to INSERT alone.
fn Table::check_replacement_rows(
  self : Table,
  rows : Array[Array[Scalar]],
) -> Unit raise EngineError {
  for constraint in self.constraints {
    let index = self.constraint_column_index(constraint.column)
    match constraint.kind {
      NotNull =>
        for row in rows {
          let value = constraint_cell(row, index)
          if value.is_null() {
            raise EngineError::Constraint(
              message=not_null_violation(self.name, constraint.column),
            )
          }
        }
      Unique | PrimaryKey => {
        // PRIMARY KEY is NOT NULL plus a unique index: the NULL rule fires before the
        // duplicate rule (measured on 2.0.1, `INSERT INTO t (b INTEGER PRIMARY KEY) VALUES
        // (NULL)` is the NOT NULL failure), and its duplicate sentence says "primary key".
        if constraint.kind == PrimaryKey {
          for row in rows {
            let value = constraint_cell(row, index)
            if value.is_null() {
              raise EngineError::Constraint(
                message=not_null_violation(self.name, constraint.column),
              )
            }
          }
        }
        let seen : Map[String, Bool] = Map([])
        for row in rows {
          let value = constraint_cell(row, index)
          if !value.is_null() {
            let key = value.to_canonical_string()
            if seen.contains(key) {
              raise EngineError::Constraint(
                message=duplicate_constraint_violation(
                  constraint.kind,
                  constraint.column,
                  value,
                ),
              )
            }
            seen[key] = true
          }
        }
      }
    }
  }
}

///|
/// Append a BATCH of rows, each with its identity, after every constraint has passed.
///
/// The whole batch is validated before any row is stored, because DuckDB leaves the table
/// unchanged when an INSERT fails: appending row by row and checking as it went would keep the
/// rows before the first violation, a wrong state that outlives the statement.
///
/// `UNIQUE` skips NULLs: DuckDB's unique index permits any number of NULLs in a unique column
/// (measured on 2.0.0: two `INSERT ... VALUES (NULL)` rows into an `INT UNIQUE` column both
/// succeed), so a NULL is never a duplicate of another NULL. Values are compared by their
/// canonical text, which is exact within a column's declared type. The check scans the stored
/// rows; DuckDB keeps an index instead, which is a performance difference, not a value one.
///
/// The identity comes from `next_rowid`, which only ever increases. It is stored with the row at
/// INSERT time, so it is a property of the row and not of wherever the row happens to sit: a
/// DELETE removes the number along with the row and never hands it out again, and an UPDATE
/// rewrites values while the row keeps the number it already had.
fn Table::append_rows(
  self : Table,
  rows : Array[Array[Scalar]],
) -> Unit raise EngineError {
  for constraint in self.constraints {
    let index = self.constraint_column_index(constraint.column)
    match constraint.kind {
      NotNull =>
        for row in rows {
          if constraint_cell(row, index).is_null() {
            raise EngineError::Constraint(
              message=not_null_violation(self.name, constraint.column),
            )
          }
        }
      Unique | PrimaryKey => {
        // PRIMARY KEY is NOT NULL plus a unique index, so the NULL rule runs first and the
        // duplicate sentence says "primary key" (measured on 2.0.1).
        if constraint.kind == PrimaryKey {
          for row in rows {
            if constraint_cell(row, index).is_null() {
              raise EngineError::Constraint(
                message=not_null_violation(self.name, constraint.column),
              )
            }
          }
        }
        // Existing keys first: rows inserted since the last read, then the typed storage they
        // were merged from. The batch is checked against that set and against itself.
        let stored_keys : Map[String, Bool] = Map([])
        for existing in self.pending {
          let value = constraint_cell(existing, index)
          if !value.is_null() {
            stored_keys[value.to_canonical_string()] = true
          }
        }
        match self.typed {
          Some(columns) =>
            if index >= 0 && index < columns.length() {
              let column = columns[index]
              for r = 0; r < column.row_count(); r = r + 1 {
                let value = column.value_at(r)
                if !value.is_null() {
                  stored_keys[value.to_canonical_string()] = true
                }
              }
            }
          None => ()
        }
        // DuckDB words the two conflicts differently (measured on 2.0.0): a duplicate against a
        // STORED row is `Duplicate key "a: 1" violates unique constraint.`, while a duplicate
        // inside one multi-row INSERT is `PRIMARY KEY or UNIQUE constraint violation: duplicate
        // key "1"` (no column name, no trailing period).
        let batch_keys : Map[String, Bool] = Map([])
        for row in rows {
          let value = constraint_cell(row, index)
          if !value.is_null() {
            let key = value.to_canonical_string()
            if stored_keys.contains(key) {
              raise EngineError::Constraint(
                message=duplicate_constraint_violation(
                  constraint.kind,
                  constraint.column,
                  value,
                ),
              )
            }
            if batch_keys.contains(key) {
              raise EngineError::Constraint(
                message="PRIMARY KEY or UNIQUE constraint violation: duplicate key \"" +
                  value.to_duckdb_string() +
                  "\"",
              )
            }
            batch_keys[key] = true
          }
        }
      }
    }
  }
  for row in rows {
    self.pending.push(row)
    self.pending_rowids.push(self.next_rowid)
    self.next_rowid = self.next_rowid + 1L
  }
  notify_local_table_write(self.name, self.temp)
}

///|
/// The hidden ROWID column for rows `[start, start + count)`.
///
/// Reads the identity STORED with each row, never the row's position: the caller passes the
/// range of rows it wants, and the offset is applied to the stored identities rather than to a
/// counter that would silently renumber the table.
///
/// The caller must have flushed first, so `rowids` and `typed` describe the same rows.
fn Table::rowid_column(
  self : Table,
  start : Int32,
  count : Int32,
) -> Column raise EngineError {
  let values : Array[Int64] = []
  for i = 0; i < count.to_int(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let index = start.to_int() + i
    if index < 0 || index >= self.rowids.length() {
      raise EngineError::Internal(
        message="row identity " +
          index.to_string() +
          " is outside the " +
          self.rowids.length().to_string() +
          " stored identities",
      )
    }
    values.push(self.rowids[index])
  }
  Column::from_data(BigInt, ColumnData::Int64(FixedArray::from_array(values)))
}

///|
/// Whether the column at `index` is generated: computed from the row on read, never stored.
fn Table::is_generated(self : Table, index : Int32) -> Bool {
  for entry in self.generated {
    let (generated_index, _) = entry
    if generated_index == index {
      return true
    }
  }
  false
}

///|
/// The column indices an INSERT may write, in table order: every column except the generated
/// ones.
///
/// Measured on 2.0.1: `INSERT INTO t VALUES (...)` over `(a, b AS (a + 1), c)` takes TWO values
/// and writes a then c, and naming `b` in a column list is "Cannot insert into a generated
/// column".
fn Table::insertable_indices(self : Table) -> Array[Int32] {
  let out : Array[Int32] = []
  for index = 0; index < self.columns.length(); index = index + 1 {
    if !self.is_generated(index) {
      out.push(index)
    }
  }
  out
}

///|
/// Compute every generated column from the stored row and answer the full-width column list.
///
/// The expression was bound at CREATE against the table's own schema, so its column indices are
/// positions in this same width. `columns` arrives with the generated slots holding their stored
/// placeholder (NULL); those slots are replaced here, and a table without generated columns is
/// returned untouched.
fn Table::generated_columns(
  self : Table,
  columns : Array[Column],
) -> Array[Column] raise EngineError {
  if self.generated.length() == 0 {
    return columns
  }
  let out = columns.copy()
  let count = if out.length() > 0 { out[0].row_count() } else { 0 }
  let relation : Relation = {
    names: self.columns,
    types: self.types,
    columns: out,
    row_count: count,
  }
  for entry in self.generated {
    check_active_cancel()
    let (index, bound) = entry
    out[index] = eval_bound(relation, bound)
  }
  out
}

///|
/// Scan a contiguous slice `[start, start + count)` of a table with hidden rowid attached.
fn Table::scan_slice(
  self : Table,
  start : Int32,
  count : Int32,
) -> Relation raise EngineError {
  check_active_cancel()
  self.flush()
  check_active_cancel()
  let built = match self.typed {
    Some(columns) => columns
    None =>
      Array::makei(self.types.length(), fn(c) {
        Column::nulls(self.types[c], 0)
      })
  }
  let columns : Array[Column] = built.map(fn(column) {
    if start == 0 && count >= column.row_count() {
      column
    } else {
      column.slice(start, count)
    }
  })
  let columns = self.generated_columns(columns)
  let rowid = self.rowid_column(start, count)
  {
    names: self.columns + [hidden_rowid_column],
    types: self.types + [BigInt],
    columns: columns + [rowid],
    row_count: count,
  }
}

///|
/// One row as scalars, reading typed storage.
fn Table::row_at(self : Table, row : Int32) -> Array[Scalar] {
  let out : Array[Scalar] = []
  match self.typed {
    Some(columns) =>
      for c = 0; c < columns.length(); c = c + 1 {
        out.push(columns[c].value_at(row))
      }
    None => ()
  }
  out
}

///|
/// Build one typed column straight from the pending rows in a single pass.
///
/// `column_from_scalars` scans for validity and then fills, two passes over every cell. A bulk
/// load merges exactly once, so that pass costs about as much as the query that follows it.
fn column_from_pending(
  ty : LogicalType,
  rows : Array[Array[Scalar]],
  index : Int32,
  count : Int32,
) -> Column {
  let validity = ValidityBitmap::new(count, true)
  let n = count.to_int()
  match ty {
    Boolean => {
      let values = Array::makei(n, fn(_) { false })
      for i = 0; i < n; i = i + 1 {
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
    TinyInt | SmallInt | Integer | Date => {
      let values = Array::makei(n, fn(_) { 0 })
      for i = 0; i < n; i = i + 1 {
        match rows[i][index] {
          Int(v) => values[i] = v.to_int()
          Date(d) => values[i] = d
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
      let values = Array::makei(n, fn(_) { 0L })
      for i = 0; i < n; i = i + 1 {
        match rows[i][index] {
          Int(v) => values[i] = v
          Timestamp(v) => values[i] = v
          _ => validity.set(i, false)
        }
      }
      Column::from_data_with_validity(
        ty,
        ColumnData::Int64(FixedArray::from_array(values)),
        validity,
      )
    }
    // FLOAT and DOUBLE keep their own payload widths. Sharing one arm made every stored FLOAT
    // column a DOUBLE column wearing the FLOAT type: `create table hf(x float); insert into
    // hf values (2.7); select x from hf` printed 2.700000047683716 instead of 2.7, and a
    // one-row relation rebuilt from such a cell lost the value entirely, because
    // column_from_scalars builds a FLOAT column only from Scalar::Float (TRY(x::BIGNUM) over
    // that table answered 0). The scalars are cross-assigned through the same conversion the
    // INSERT cast performs, so neither direction rounds twice.
    Float => {
      let values = Array::make(n, 0.0F)
      for i = 0; i < n; i = i + 1 {
        match rows[i][index] {
          Float(x) => values[i] = x
          Double(d) => values[i] = Float::from_double(d)
          _ => validity.set(i, false)
        }
      }
      Column::from_data_with_validity(
        ty,
        ColumnData::Float(FixedArray::from_array(values)),
        validity,
      )
    }
    Double => {
      let values = Array::make(n, 0.0)
      for i = 0; i < n; i = i + 1 {
        match rows[i][index] {
          Double(d) => values[i] = d
          Float(x) => values[i] = Float::to_double(x)
          _ => validity.set(i, false)
        }
      }
      Column::from_data_with_validity(
        ty,
        ColumnData::Double(FixedArray::from_array(values)),
        validity,
      )
    }
    _ => {
      let collected : Array[Scalar] = []
      for i = 0; i < n; i = i + 1 {
        collected.push(rows[i][index])
      }
      column_from_scalars(ty, collected)
    }
  }
}

///|
/// A result set with no rows and no columns, for statements that do not return rows.
pub fn QueryOutput::empty() -> QueryOutput {
  { names: [], types: [], chunks: [], }
}

///|
/// Case-insensitive index lookup in a name list.
fn find_name(names : Array[String], name : String) -> Int32? {
  let target = name.to_lower()
  for i = 0; i < names.length(); i = i + 1 {
    if names[i].to_lower() == target {
      return Some(i)
    }
  }
  None
}

///|
/// Map an explicit INSERT column list onto target column indices.
///
/// DuckDB rejects a name the table does not have and a name written twice (measured on 2.0.1:
/// `INSERT INTO t (i, i) SELECT ...` is "Duplicate column name \"i\" in INSERT"). The duplicate is
/// not only a spelling problem here: rows are stored by index, so a duplicated name would write
/// one column twice and leave the statement's second target untouched.
fn resolve_insert_columns(
  table : String,
  target_columns : Array[String],
  columns : Array[String],
) -> Array[Int32] raise EngineError {
  let indices : Array[Int32] = []
  for column in columns {
    match find_name(target_columns, column) {
      Some(index) => indices.push(index)
      None =>
        raise EngineError::Binder(
          message="column '" +
            column +
            "' does not exist in table '" +
            table +
            "'",
        )
    }
  }
  for i = 0; i < indices.length(); i = i + 1 {
    for j = i + 1; j < indices.length(); j = j + 1 {
      if indices[i] == indices[j] {
        raise EngineError::Binder(
          message="Duplicate column name \"" + columns[j] + "\" in INSERT",
        )
      }
    }
  }
  indices
}

///|
/// Run a SELECT.

///|
/// Execute a SELECT by planning first, then running the plan.
///
/// The AST is not walked during execution any more: `plan_select` binds it into a
/// `LogicalPlan`, and `execute_plan` walks that. The previous direct path is kept as
/// `execute_select_reference`, so the two can be compared and so a bug has a witness.
fn execute_select(
  db : Database,
  stmt : SelectStmt,
) -> QueryOutput raise EngineError {
  let result = execute_select_relation(db, stmt)
  {
    names: result.names,
    types: result.types,
    chunks: relation_to_chunks(result, db.vector_size),
  }
}

///|
/// The SELECT body before it is cut into chunks.
///
/// `CREATE TABLE AS` stores the typed columns directly, so it needs the relation rather than
/// the chunk views. Splitting the two here keeps the plan/optimise/execute sequence in one
/// place: a caller that wanted columns and one that wanted chunks cannot disagree about which
/// plan ran.
fn execute_select_relation(
  db : Database,
  stmt : SelectStmt,
) -> Relation raise EngineError {
  check_active_cancel()
  let logical = plan_select(db, stmt)
  let physical = compile_physical(logical)
  let plan = if db.optimize { optimize_physical(physical) } else { physical }
  execute_physical(plan)
}

///|
/// The original AST-walking SELECT path, kept as a reference.
///
/// P0 item 8 asks for a reference execution route that does not depend on the plan. It is the
/// witness that the plan produces the same answers, and it is what `Database::execute_reference`
/// runs.
fn execute_select_reference(
  db : Database,
  stmt : SelectStmt,
) -> QueryOutput raise EngineError {
  // The reference path binds expressions itself, so it resolves sequence calls itself too; the
  // two execution routes must agree on what `nextval('s')` reads.
  execute_reference_select(db, resolve_sequences_in_select(db, stmt))
}

///|
/// The body of the reference path, once sequence calls carry their catalog entries.
fn execute_reference_select(
  db : Database,
  stmt : SelectStmt,
) -> QueryOutput raise EngineError {
  let limited = execute_reference_relation(db, stmt)
  {
    names: limited.names,
    types: limited.types,
    chunks: relation_to_chunks(limited, db.vector_size),
  }
}

///|
/// The reference path's SELECT body, returning the relation instead of chunks.
///
/// Split out so a derived table is executed through the same AST-walking primitives as the query
/// around it. Delegating it to the plan path would have made the reference route stop being an
/// independent witness for exactly the queries that introduce a second execution boundary.
fn execute_reference_relation(
  db : Database,
  stmt : SelectStmt,
) -> Relation raise EngineError {
  // Scalar subqueries are resolved against THIS route's own execution, exactly as the plan
  // route resolves them against the plan: the inner query is run by the AST walker below, so
  // the two routes remain independent witnesses for the subquery's value as well.
  let stmt = resolve_subqueries_in_select(db, stmt, fn(
    query,
  ) raise EngineError {
    execute_reference_relation(db, resolve_sequences_in_select(db, query))
  })
  // This route walks the AST and is the independent witness for the plan. It does not implement
  // set operations, and silently returning the first branch would be a plausible wrong answer,
  // so it refuses them by name instead. The plan path is the implemented route for UNION.
  if stmt.set_ops.length() > 0 {
    raise EngineError::NotSupported(
      feature="set operations on the reference execution path",
      detail="UNION is implemented by the plan path; the AST-walking reference path refuses it " +
        "rather than returning only the first branch",
    )
  }
  // Window calls are lifted here exactly as the planner lifts them: the projection that remains
  // refers to a placeholder column. `lift_windows` is a pure rewrite of the select list, not an
  // executor, so sharing it does not make this route depend on the plan.
  let window_calls : Array[WindowCall] = []
  let (source, source_origins) = build_source(db, stmt.from)
  // A modified star is expanded against the source schema before windows are lifted, exactly
  // as the planner does it: the two routes must turn the same star into the same list.
  let expanded_items = expand_star_items(
    source.names,
    source.types,
    Some(source_origins),
    stmt.items,
  )
  let expanded_items = if stmt.group_by.length() > 0 ||
    stmt.group_by_all ||
    stmt.having is Some(_) {
    expand_grouped_star(
      source.names,
      source.types,
      Some(source_origins),
      stmt.items,
    )
  } else {
    expanded_items
  }
  // Aliases are expanded before the lift, as the planner does it, so an earlier alias may be
  // named by a later item and by a window clause.
  let aliased_items = resolve_select_aliases(expanded_items, source.names)
  let items = lift_windows(aliased_items, window_calls)
  // The same column expansion the planner performs, so the two routes turn one select list into
  // the same items: `UNNEST(<struct>)` is one field read per leaf, never a row expansion.
  let items = expand_struct_unnest_items(items, fn(operand) raise EngineError {
    infer_expr_type(source, operand)
  })
  // QUALIFY filters the window stage, so it is resolved against the POST-LIFT items, exactly as
  // the planner resolves it: window calls in the predicate join the window stage and aliases
  // stand for the expression (or placeholder) they name.
  let qualify = match stmt.qualify {
    Some(predicate) =>
      Some(
        resolve_qualify_predicate(predicate, items, source.names, window_calls),
      )
    None => None
  }
  if stmt.distinct {
    reject_collated_distinct(items)
  }
  let filtered = match stmt.where_ {
    Some(predicate) => {
      let resolved_pred = resolve_where_aliases(
        predicate,
        aliased_items,
        source.names,
      )
      apply_filter(source, resolved_pred, origins=Some(source_origins))
    }
    None => source
  }
  // The same aggregate detection the planner uses, windows included: an aggregate inside a
  // window argument forces the implicit single group.
  let aggregated = stmt.group_by.length() > 0 ||
    stmt.group_by_all ||
    items_have_aggregate_everywhere(aliased_items)
  let aggregated = aggregated || stmt.having is Some(_)
  let expanding = items_have_unnest(items)
  // The same two QUALIFY shape rules the planner applies, from the same measurements: the clause
  // needs a window function in the same SELECT, and this engine filters only an ungrouped,
  // non-expanding body. Both routes must refuse the same shapes or an optimized/unoptimized
  // comparison would disagree about a statement one accepts.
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
  // The same refusal the planner makes, for the same reason: DuckDB expands after grouping and
  // this engine does not implement that combination, so the two routes must not disagree
  // about it.
  if aggregated && expanding {
    raise EngineError::NotSupported(
      feature="unnest with GROUP BY or an aggregate",
      detail="unnest expands rows after the grouping step, which this engine does not implement; it is implemented only in a plain select list",
    )
  }
  if expanding && window_calls.length() > 0 {
    raise EngineError::NotSupported(
      feature="unnest with a window function",
      detail="unnest changes the number of rows a window would be computed over; this engine implements the two operators separately",
    )
  }
  // The window operator is the SAME code the plan path runs, applied to the relation THIS route
  // built: the witness is that the rows and their order are the reference path own rows, not
  // the plan. Everything around the operator (FROM, WHERE, projection, ORDER BY) stays
  // independent, and for a grouped query the aggregate stage is this route own execution too.
  let mut windowed = filtered
  let projected = if aggregated {
    let source_schema : Schema = schema_with_origins(
      filtered.names,
      filtered.types,
      source_origins,
    )
    let groups = if stmt.group_by_all {
      group_by_all_keys(aliased_items, stmt.having)
    } else {
      // The group keys stay as WRITTEN: the aggregate operator normalises each one for the
      // hash (an explicit COLLATE, or the session default_collation) and keeps the written
      // expression for the projection, which answers the first input row's value.
      resolve_group_aliases(items, stmt.group_by, source_schema.names)
    }
    validate_group_keys(source_schema, groups)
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
        Item(..) => ()
      }
    }
    if window_calls.length() > 0 {
      // Windows run AFTER grouping, over the grouped rows: the aggregate stage computes one
      // value per group key and per aggregate expression, and the shared window operator then
      // appends its columns to that relation.
      let stage = build_grouped_stage(
        source_schema, groups, items, window_calls,
      )
      let aggregated_relation = execute_aggregate(filtered, stage.items, groups)
      let specs = bind_grouped_windows(stage, window_calls)
      let with_windows = with_window_columns(aggregated_relation, specs)
      windowed = with_windows
      project(with_windows, substitute_grouped_items(items, stage))
    } else {
      match stmt.having {
        None => execute_aggregate(filtered, items, groups)
        Some(predicate) => {
          let aggregate_items : Array[SelectItem] = []
          for item in items {
            aggregate_items.push(item)
          }
          let hidden_name = grouped_internal_name("having", 0)
          aggregate_items.push(Item(expr=predicate, as_name=Some(hidden_name)))
          let aggregated_relation = execute_aggregate(
            filtered, aggregate_items, groups,
          )
          // The hidden predicate column is last; filtering by it keeps the groups it answers
          // TRUE for, and the copy below drops the column so the reference route publishes
          // exactly the select list's schema, like the plan route.
          let filtered_relation = apply_filter(
            aggregated_relation,
            Column(name=hidden_name, qualifier=None),
          )
          let names : Array[String] = []
          let types : Array[LogicalType] = []
          let columns : Array[Column] = []
          for i = 0; i < items.length(); i = i + 1 {
            names.push(filtered_relation.names[i])
            types.push(filtered_relation.types[i])
            columns.push(filtered_relation.columns[i])
          }
          { names, types, columns, row_count: filtered_relation.row_count, }
        }
      }
    }
  } else if expanding {
    project_expanding(windowed, items, origins=Some(source_origins))
  } else {
    if window_calls.length() > 0 {
      let specs = bind_windows(
        {
          names: filtered.names,
          types: filtered.types,
          origins: None,
          collations: None,
        },
        window_calls,
      )
      windowed = with_window_columns(filtered, specs)
    }
    // QUALIFY filters the window stage's rows, before the projection and before DISTINCT/ORDER
    // BY/LIMIT. `apply_filter` binds the predicate against the relation the window operator
    // produced, which is the clause's scope (input columns plus window placeholders).
    let windowed = match qualify {
      Some(predicate) => apply_filter(windowed, predicate)
      None => windowed
    }
    project(windowed, items, origins=Some(source_origins))
  }
  // ORDER BY resolves against the projected scope, so output aliases work. Sorting before
  // LIMIT is what makes `ORDER BY x LIMIT n` return the n smallest, not an arbitrary n.
  // ORDER BY ALL expands to one positional key per output column, the same expansion the plan
  // path performs, so both routes sort by every output column in projection order.
  let order_by = match stmt.order_by_all {
    Some(all) => expand_order_all(projected.types, all)
    None => stmt.order_by
  }
  // The same non-integer-literal rule the plan path applies, from the same helper: the two
  // routes must reject and sort identically or an optimized/unoptimized comparison would
  // disagree about a statement one accepts.
  let order_by = order_by_keys_without_non_integer_literals(
    order_by,
    db.order_by_non_integer_literal,
  )
  // DISTINCT removes duplicate values from the projected rows before they are ordered, using
  // the same all-columns-are-equal rule (NULL equals NULL) the set-operation path uses. The
  // ORDER BY that DISTINCT allows is narrower than an ordinary one, so the keys are checked
  // first and a valid-but-unimplemented shape is refused by name.
  if stmt.distinct {
    check_distinct_order_by(
      projected,
      {
        names: windowed.names,
        types: windowed.types,
        origins: None,
        collations: None,
      },
      order_by,
    )
  }
  let deduplicated = if stmt.distinct {
    dedupe_relation(projected)
  } else {
    projected
  }
  if order_by.length() > 0 {
    reject_collated_order_by_items(items)
  }
  let ordered = apply_order_by(deduplicated, order_by)
  apply_limit(ordered, stmt.limit, stmt.offset, percent=stmt.limit_percent)
}

///|
/// Reject an ORDER BY that only `SELECT DISTINCT` makes valid.
///
/// With DISTINCT, DuckDB accepts a key over a source column the projection drops: it groups by
/// the projected values and orders by the FIRST row of each group. This route deduplicates the
/// projected rows, so it cannot reproduce that rule and refuses the shape by name. A key that
/// binds to neither the output nor the input stays a binder error, because DuckDB rejects it
/// too -- calling it unimplemented would claim a capability the oracle does not have.
fn check_distinct_order_by(
  projected : Relation,
  input_schema : Schema,
  order_by : Array[OrderKey],
) -> Unit raise EngineError {
  let output_schema : Schema = {
    names: projected.names,
    types: projected.types,
    origins: None,
    collations: None,
  }
  for key in order_by {
    match key.expr {
      Literal(value=Scalar::Int(position), ..) => {
        let index = position.to_int() - 1
        if index < 0 || index >= projected.types.length() {
          raise EngineError::Binder(message="ORDER BY position is out of range")
        }
      }
      other =>
        match (Some(bind_expr(output_schema, other)) catch { _ => None }) {
          Some(_) => ()
          None =>
            match (Some(bind_expr(input_schema, other)) catch { _ => None }) {
              Some(_) =>
                raise EngineError::NotSupported(
                  feature="SELECT DISTINCT with ORDER BY on a column it does not project",
                  detail="DuckDB groups by the projected values and orders by the first row of each group; this engine deduplicates the projected rows and implements ORDER BY only over them",
                )
              None => ()
            }
        }
    }
  }
}

///|
/// Run a view's stored query on the AST-walking reference path, then apply its column aliases.
///
/// A view is not a stored table, so a view reference runs its stored query through this route's
/// own executor first. Nothing is cached: DuckDB re-binds a view on every reference, measured on
/// 2.0.1 by dropping and re-creating the base table under a live view.
fn view_reference_relation(
  db : Database,
  view : View,
) -> Relation raise EngineError {
  begin_view_expansion(db, view)
  errdefer end_view_expansion(db)
  let relation = execute_reference_relation(
    db,
    resolve_sequences_in_select(db, view.query),
  )
  end_view_expansion(db)
  apply_view_column_names(relation, view.columns)
}

///|
/// The relation a `DESCRIBE <query>` produces: one row per column of the query's schema.
///
/// The six columns are DuckDB's own (`column_name`, `column_type`, `null`, `key`, `default`,
/// `extra`), all VARCHAR, measured on 2.0.1. For a QUERY every column is nullable and has no
/// key, default or extra, so those cells are NULL and `null` is `YES`; describing a table would
/// report catalogue details, which is why that form is refused by name in the parser.
///
/// Only the schema is needed, so this takes the inner query's output names and types. The caller
/// decides the schema (planning the inner query), never the inner rows: DESCRIBE must not
/// evaluate the query it describes.
fn describe_relation(
  names : Array[String],
  types : Array[LogicalType],
) -> Relation {
  let column_name : Array[Scalar] = []
  let column_type : Array[Scalar] = []
  let nullable : Array[Scalar] = []
  let key : Array[Scalar] = []
  let default_value : Array[Scalar] = []
  let extra : Array[Scalar] = []
  for i = 0; i < names.length(); i = i + 1 {
    column_name.push(Scalar::String(names[i]))
    // DuckDB prints the type's own name here, and quotes a type that cannot be spelled in SQL:
    // measured on 2.0.1, `DESCRIBE SELECT NULL AS c` reports column_type `"NULL"` (with the
    // quotes). `nested_name` is exactly `sql_name` with that one quoting rule.
    column_type.push(Scalar::String(types[i].nested_name()))
    nullable.push(Scalar::String("YES"))
    key.push(Scalar::Null)
    default_value.push(Scalar::Null)
    extra.push(Scalar::Null)
  }
  let out_names : Array[String] = [
    "column_name", "column_type", "null", "key", "default", "extra",
  ]
  let out_types : Array[LogicalType] = Array::make(6, LogicalType::Varchar)
  Relation::from_columns(out_names, out_types, [
    column_name, column_type, nullable, key, default_value, extra,
  ])
}

///|
/// The collation names a `CREATE TABLE ... AS` result stores, one per output column.
///
/// The query's items carry the names; a query that produces more or fewer columns than items
/// (a star, a set operation) has no collation to record, and every column stays plain.
fn collations_for_result(
  collations : Array[String?],
  width : Int32,
) -> Array[String?] {
  let result : Array[String?] = []
  for index = 0; index < width; index = index + 1 {
    if index < collations.length() {
      result.push(collations[index])
    } else {
      result.push((None : String?))
    }
  }
  result
}

///|
/// The collations a declared table stores, with each name validated.
///
/// DuckDB raises `Catalog Error: Collation with name <name> does not exist!` at CREATE, which is
/// what `collation_steps` raises for a name the pinned oracle does not have.
fn column_collations_checked(
  collations : Array[String?],
) -> Array[String?] raise EngineError {
  let checked : Array[String?] = []
  for entry in collations {
    match entry {
      Some(name) => {
        ignore(collation_steps(name))
        checked.push(Some(name))
      }
      None => checked.push((None : String?))
    }
  }
  checked
}

///|
/// Refuse a query over a table that carries a column collation, by name.
///
/// The catalog records the collation (a CTAS stores it), but comparisons, DISTINCT, ORDER BY and
/// HASH do not consult it yet: answering would use the binary rule, which is a different value
/// (measured: `count(DISTINCT s)` over the corpus's `collated` table would be 2 where DuckDB
/// answers 1). A named refusal keeps the gap a task instead of a wrong answer.
fn refuse_collated_columns(table : Table) -> Unit raise EngineError {
  for index = 0; index < table.collations.length(); index = index + 1 {
    match table.collations[index] {
      Some(collation) =>
        raise EngineError::NotSupported(
          feature="query over a table with a collated column",
          detail="column " +
            table.columns[index] +
            " of table " +
            table.name +
            " carries COLLATE " +
            collation +
            "; this engine stores the collation but does not apply it to comparisons, DISTINCT or HASH yet, so answering would use the binary rule",
        )
      None => ()
    }
  }
}

///|
/// Materialize the FROM clause, with the per-column source qualifier the star expansion needs.
///
/// The qualifier list is returned beside the relation because only the FROM clause knows it, and
/// the two must stay the same width: a star filter over one source cannot be answered from the
/// column names alone. Its rules are the planner's (see `build_plan_source`).
fn build_source(
  db : Database,
  from : FromSource?,
) -> (Relation, Array[String]) raise EngineError {
  match from {
    None => (Relation::unit(1), [])
    Some(TableRef(name~, path~, as_name~)) =>
      match resolve_table_target_parts(db, path, name) {
        // `transpose_rows` yields column-major data, which is what the columnar
        // constructor takes; passing it to the row-major one silently produced empty
        // tables, which the corpus caught immediately.
        LocalTable(table) => {
          refuse_collated_columns(table)
          table.flush()
          let stored = match table.typed {
            Some(built) => built
            // A table that has never received a row has no typed storage yet. Empty columns of
            // the declared types keep the relation's column count equal to its name count, which
            // the added hidden identity column relies on.
            None =>
              Array::makei(table.types.length(), fn(c) {
                Column::nulls(table.types[c], 0)
              })
          }
          // The generated slots hold their stored placeholder; the value DuckDB would show is
          // the expression over this row, computed here once per scan.
          let stored = table.generated_columns(stored)
          // The identity is a real column of the scanned relation, so this route filters,
          // sorts and slices it exactly like the plan path does.
          let rowid = table.rowid_column(0, table.row_count())
          (
            {
              names: table.columns + [hidden_rowid_column],
              types: table.types + [BigInt],
              columns: stored + [rowid],
              row_count: table.row_count(),
            },
            star_origins_for_table(table, as_name, table.name),
          )
        }
        LocalView(view) => {
          // A view is executed where it is named, through THIS route's own executor, so the
          // reference path stays an independent witness for the view's rows as well.
          let relation = view_reference_relation(db, view)
          let qualifier = match as_name {
            Some(alias_name) => alias_name
            None => view.name
          }
          (
            relation,
            star_origins_for_width(relation.names.length(), Some(qualifier)),
          )
        }
        External(ext) => {
          let pushdown = ScanPushdown::empty()
          notify_external_catalog_used(ext.catalog)
          let chunks = match (ext.scan)(pushdown) {
            Ok(chunks) => chunks
            Err(error) => raise error
          }
          (
            external_chunks_to_relation(ext, pushdown, chunks),
            star_origins_for_external(ext, as_name),
          )
        }
      }
    Some(ValuesRef(rows~, column_names~, as_name~)) => {
      let relation = eval_values(rows, column_names)
      (relation, star_origins_for_width(relation.names.length(), as_name))
    }
    // The reference path materialises the whole source too, so it goes through the same
    // generator and the same named bound as the planned path.
    Some(RangeRef(start~, step~, count~, value_type~, as_name~, column_names~)) =>
      (
        range_relation({
          start,
          step,
          count,
          value_type,
          name: range_column_name(as_name, column_names),
          base: "range",
        }),
        star_origins_for_width(1, as_name),
      )
    Some(GenerateSeriesRef(start~, step~, count~, as_name~, column_names~)) =>
      (
        range_relation({
          start,
          step,
          count,
          value_type: BigInt,
          name: table_fn_column_name("generate_series", as_name, column_names),
          base: "generate_series",
        }),
        star_origins_for_width(1, as_name),
      )
    Some(TableFnRef(name~, args~, named~, as_name~, column_names~)) => {
      let relation = table_fn_relation(
        db,
        name,
        args,
        named,
        as_name,
        column_names,
        // `FROM query(...)` executes its text through THIS route's AST walker, exactly as a
        // derived table here does, so this route is still the witness for the text's rows.
        run=fn(query) raise EngineError {
          execute_reference_relation(db, resolve_sequences_in_select(db, query))
        },
      )
      (relation, star_origins_for_width(relation.names.length(), as_name))
    }
    // `WITH RECURSIVE`: the fixpoint, materialised here. This route is the independent witness
    // for the plan, so its recursive term runs through the AST walker rather than the plan.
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
        execute_reference_relation(db, resolve_sequences_in_select(db, query))
      })
      let relation = derived_relation(relation, as_name, column_names)
      (relation, star_origins_for_width(relation.names.length(), as_name))
    }
    Some(RecursiveStepRef(name~, as_name~, column_names~)) => {
      let relation = derived_relation(
        recursive_working_relation(db, name),
        as_name,
        column_names,
      )
      (relation, star_origins_for_width(relation.names.length(), as_name))
    }
    Some(SubqueryRef(query~, as_name~, column_names~)) => {
      let relation = derived_relation(
        execute_reference_relation(db, resolve_sequences_in_select(db, query)),
        as_name,
        column_names,
      )
      (relation, star_origins_for_width(relation.names.length(), as_name))
    }
    // `FROM (DESCRIBE <query>)`: the relation is the query's SCHEMA, not its rows. The schema is
    // computed by planning the inner query -- the same schema function the plan path uses -- so
    // the DESCRIBE rows cannot depend on whether this route executes data. This route is still
    // the witness for the OUTER query's rows (filter, projection, ordering, limit), which is
    // what it would be compared against.
    Some(DescribeRef(query~, as_name~, column_names~)) => {
      let plan = plan_select(db, query)
      let relation = derived_relation(
        describe_relation(plan_output_names(plan), plan_output_types(plan)),
        as_name,
        column_names,
      )
      (relation, star_origins_for_width(relation.names.length(), as_name))
    }
    // `FROM (SUMMARIZE <query>)`: the statistics relation over the inner query's rows.
    Some(SummarizeRef(query~, as_name~, column_names~)) => {
      let relation = summarize_relation(
        execute_reference_relation(db, resolve_sequences_in_select(db, query)),
      )
      let relation = derived_relation(relation, as_name, column_names)
      (relation, star_origins_for_width(relation.names.length(), as_name))
    }
    // `FROM a, b` is a CROSS JOIN: each item is materialised through this same route, then every
    // combination of rows is produced. `cross_relations` refuses a product above its named bound
    // instead of allocating it.
    //
    // An `UNNEST` whose argument reads a column of an earlier item is DuckDB's implicit LATERAL,
    // exactly as on the plan path: the fold below reads it once per row of the items to its
    // left, through the same `cross_with_lateral_unnest` the planner calls.
    Some(CrossRef(items~)) =>
      if from_items_need_lateral_unnest(items) {
        cross_with_lateral_unnest(items, fn(item) raise EngineError {
          build_source(db, Some(item))
        })
      } else {
        let built = items.map(fn(item) raise EngineError {
          build_source(db, Some(item))
        })
        let relations : Array[Relation] = []
        let origins : Array[String] = []
        for pair in built {
          let (relation, source_origins) = pair
          relations.push(relation)
          for origin in source_origins {
            origins.push(origin)
          }
        }
        (cross_relations(relations), origins)
      }
    // An explicit join chain, folded left to right through the SAME `join_relations` the plan
    // path calls: the reference path is only a witness if it reaches the identical row rules.
    Some(JoinRef(base~, clauses~)) => {
      let (base_relation, base_origins) = build_source(db, Some(base))
      let mut relation = base_relation
      let mut origins = base_origins
      for clause in clauses {
        let (right, right_origins) = build_source(db, Some(clause.right))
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
      (relation, origins)
    }
  }
}

///|
/// Evaluate an inline VALUES relation and unify each column's type across rows.
fn eval_values(
  rows : Array[Array[Expr]],
  column_names : Array[String],
) -> Relation raise EngineError {
  if rows.length() == 0 {
    return Relation::empty()
  }
  let width = rows[0].length()
  let unit = Relation::unit(1)
  let cell_types : Array[Array[LogicalType]] = Array::makei(width, fn(_) { [] })
  let cell_values : Array[Array[Scalar]] = Array::makei(width, fn(_) { [] })
  for row in rows {
    if row.length() != width {
      raise EngineError::Binder(
        message="VALUES rows must all have the same number of columns",
      )
    }
    for c = 0; c < width; c = c + 1 {
      let column = eval_expr(unit, row[c])
      cell_types[c].push(column.logical_type)
      cell_values[c].push(column.value_at(0))
    }
  }
  let types : Array[LogicalType] = []
  let data : Array[Array[Scalar]] = []
  for c = 0; c < width; c = c + 1 {
    let unified = unify_types(cell_types[c])
    let casted : Array[Scalar] = []
    for i = 0; i < cell_values[c].length(); i = i + 1 {
      // A cell already at the column's unified type is copied as-is. Routing it through
      // `cast_scalar` anyway made an all-NULL column -- whose unified type is NULL, and
      // which has no CAST target at all -- fail to build, so a multi-column VALUES with
      // one all-NULL column was refused. The same rule is what `cast_relation_to` uses for
      // set operations: an identity cast is not a cast.
      let cell_type = cell_types[c][i]
      if cell_type == unified {
        casted.push(cell_values[c][i])
      } else {
        casted.push(cast_scalar(cell_values[c][i], cell_type, unified))
      }
    }
    types.push(unified)
    data.push(casted)
  }
  // DuckDB names an unnamed VALUES column `col0`, `col1`, ... (measured on 2.0.1: `SELECT * FROM
  // (VALUES (1,2))` reports col0 and col1, and `col0` is readable from a CTAS built that way).
  // The previous `column1`, `column2` spelling made every query that reads `col0` from a
  // VALUES-derived CTAS a binder error.
  let names = if column_names.length() == width {
    column_names
  } else {
    Array::makei(width, fn(i) { "col" + i.to_string() })
  }
  Relation::from_columns(names, types, data)
}

///|
/// The common type of two TUPLE types in one VALUES column.
///
/// DuckDB unifies tuples positionally, exactly as it does structs: a row whose tuple fields are
/// all NULL adopts the concrete row's field types. hash_comparison_keys.test builds a column of
/// TUPLE(VARIANT, VARCHAR) from rows that include (NULL, NULL), so without this rule the setup
/// statement is a binder error where the oracle stores a table.
fn unify_tuple_types(
  left : Array[LogicalType],
  right : Array[LogicalType],
) -> LogicalType raise EngineError {
  if left.length() != right.length() {
    raise EngineError::Binder(
      message="VALUES column mixes TUPLE with " +
        left.length().to_string() +
        " fields and TUPLE with " +
        right.length().to_string() +
        " fields",
    )
  }
  let fields : Array[LogicalType] = []
  for i = 0; i < left.length(); i = i + 1 {
    fields.push(unify_field_types(left[i], right[i]))
  }
  LogicalType::Tuple(fields)
}

///|
/// Unify a column's per-row literal types, the way DuckDB widens a VALUES column.
fn unify_types(types : Array[LogicalType]) -> LogicalType raise EngineError {
  let mut unified : LogicalType = LogicalType::Null
  for t in types {
    if t == LogicalType::Null {
      continue
    }
    if unified == LogicalType::Null {
      unified = t
    } else if unified == t {
      continue
    } else if unified.is_numeric() && t.is_numeric() {
      unified = promote_numeric(unified, t)
    } else {
      match (unified, t) {
        (Struct(left), Struct(right)) =>
          unified = unify_struct_types(left, right)
        // A LIST unifies the same way, element type by element type: ([1], []) in one column is
        // INTEGER[], because the empty list's element type is NULL and adopts INTEGER. Without
        // this, the same VALUES statement that works for structs would still refuse the list
        // spelling of the same idea.
        (List(left), List(right)) =>
          unified = LogicalType::List(unify_field_types(left, right))
        // An ARRAY unifies only with the SAME SIZE: the size is part of the type, so a column of
        // two array lengths is not one column.
        (Array(left_inner, left_size), Array(right_inner, right_size)) =>
          if left_size == right_size {
            unified = LogicalType::Array(
              unify_field_types(left_inner, right_inner),
              left_size,
            )
          } else {
            raise EngineError::Binder(
              message="VALUES column mixes " +
                unified.sql_name() +
                " with " +
                t.sql_name(),
            )
          }
        // A TUPLE (the `(a, b)` literal) unifies positionally, like a struct without names.
        (Tuple(left), Tuple(right)) => unified = unify_tuple_types(left, right)
        // A MAP unifies side by side the same way. A VALUES column of maps is how the corpus
        // builds a map table (hash_func.test), and the empty map's MAP("NULL", "NULL") type
        // adopts the concrete entry types without converting a value.
        (Map(left_key, left_value), Map(right_key, right_value)) =>
          unified = LogicalType::Map(
            unify_field_types(left_key, right_key),
            unify_field_types(left_value, right_value),
          )
        _ =>
          raise EngineError::Binder(
            message="VALUES column mixes " +
              unified.sql_name() +
              " with " +
              t.sql_name(),
          )
      }
    }
  }
  unified
}

///|
/// Apply WHERE, keeping rows whose predicate is exactly TRUE.
fn apply_filter(
  rel : Relation,
  predicate : Expr,
  origins~ : Array[String]? = None,
) -> Relation raise EngineError {
  check_active_cancel()
  // Bind before reading: an unknown column or a non-boolean predicate must fail before a single
  // row is touched, not halfway through a scan.
  let bound = coerce_to_boolean(
    bind_expr(
      { names: rel.names, types: rel.types, origins, collations: None, },
      predicate,
    ),
    "WHERE condition",
  )
  let keep = filter_rows(rel, bound)
  // Choosing rows is a typed gather: values stay in their own representation and the
  // validity bitmap comes along, so filtering never constructs a Scalar per cell.
  let gathered = rel.columns.map(fn(column) { column.gather(keep) })
  {
    names: rel.names,
    types: rel.types,
    columns: gathered,
    row_count: keep.length(),
  }
}

///|
/// The common type of two STRUCT types that appear in one VALUES column.
///
/// DuckDB unifies a struct whose field is NULL with a struct whose field is concrete:
/// ({'i': 1, 's': 'x'}, {'i': 2, 's': NULL}) is one column of STRUCT(i INTEGER, s VARCHAR), and
/// that is what CREATE TABLE ... AS VALUES ... stores. The rule here is deliberately narrow:
/// the same number of fields, the same names in the same order, and every field pair unifiable
/// by the ordinary rule (NULL adopts the concrete type, equal types stay, numerics promote).
/// Anything else stays refused by name rather than guessed -- DuckDB also aligns fields BY NAME
/// in some cases, and that alignment is not implemented here.
fn unify_struct_types(
  left : Array[StructField],
  right : Array[StructField],
) -> LogicalType raise EngineError {
  if left.length() != right.length() {
    raise EngineError::Binder(
      message="VALUES column mixes STRUCT with " +
        left.length().to_string() +
        " fields and STRUCT with " +
        right.length().to_string() +
        " fields",
    )
  }
  let fields : Array[StructField] = []
  for i = 0; i < left.length(); i = i + 1 {
    if left[i].name.to_lower() != right[i].name.to_lower() {
      raise EngineError::Binder(
        message="VALUES column mixes STRUCT field '" +
          left[i].name +
          "' with STRUCT field '" +
          right[i].name +
          "' in the same position",
      )
    }
    fields.push({
      name: left[i].name,
      type_: unify_field_types(left[i].type_, right[i].type_),
    })
  }
  LogicalType::Struct(fields)
}

///|
/// Unify two field types inside a struct that is being unified.
///
/// Only the rules stated in unify_struct_types apply; a pair with no rule is refused by name,
/// so a struct column never acquires a field type that no value could have.
fn unify_field_types(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  if left == right {
    left
  } else if left == LogicalType::Null {
    right
  } else if right == LogicalType::Null {
    left
  } else if left.is_numeric() && right.is_numeric() {
    promote_numeric(left, right)
  } else {
    match (left, right) {
      (Struct(a), Struct(b)) => unify_struct_types(a, b)
      (List(a), List(b)) => LogicalType::List(unify_field_types(a, b))
      (Array(left_inner, left_size), Array(right_inner, right_size)) =>
        if left_size == right_size {
          LogicalType::Array(
            unify_field_types(left_inner, right_inner),
            left_size,
          )
        } else {
          raise EngineError::Binder(
            message="VALUES column mixes array sizes " +
              left_size.to_string() +
              " and " +
              right_size.to_string(),
          )
        }
      (Map(left_key, left_value), Map(right_key, right_value)) =>
        LogicalType::Map(
          unify_field_types(left_key, right_key),
          unify_field_types(left_value, right_value),
        )
      (Tuple(left), Tuple(right)) => unify_tuple_types(left, right)
      _ =>
        raise EngineError::Binder(
          message="VALUES column mixes STRUCT field type " +
            left.sql_name() +
            " with " +
            right.sql_name(),
        )
    }
  }
}

///|
/// Whether any select-list item contains an aggregate call.
fn items_have_aggregate(items : Array[SelectItem]) -> Bool {
  for item in items {
    match item {
      Star | StarExpr(..) => ()
      Item(expr~, ..) => if contains_aggregate(expr) { return true }
    }
  }
  false
}

///|
/// Apply the projection list. `*` expands to every source column in order.
fn project(
  rel : Relation,
  items : Array[SelectItem],
  origins~ : Array[String]? = None,
) -> Relation raise EngineError {
  check_active_cancel()
  // A modified star is expanded here too: this route is the reference executor, and it must
  // answer the same query as the plan path rather than refusing the shape. `origins` is the FROM
  // clause's per-column qualifier, which is what a qualified star expands through; without it the
  // expansion cannot tell which source a column belongs to.
  let items = expand_star_items(rel.names, rel.types, origins, items)
  let schema : Schema = {
    names: rel.names,
    types: rel.types,
    origins,
    collations: None,
  }
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  // Projection keeps typed columns end to end. A star column is shared, not copied; an
  // expression column already arrives typed from the evaluator.
  let columns : Array[Column] = []
  let mut position = 0
  for item in items {
    check_active_cancel()
    match item {
      Star =>
        for c = 0; c < rel.names.length(); c = c + 1 {
          if !is_hidden_column(rel.names[c]) {
            names.push(rel.names[c])
            types.push(rel.types[c])
            columns.push(rel.columns[c])
          }
        }
      StarExpr(..) =>
        raise EngineError::Internal(
          message="a modified star reached project() without expansion",
        )
      Item(expr~, as_name~) => {
        // Bind once here rather than re-resolving names on every evaluation.
        let column = varith_project(rel, bind_expr(schema, expr))
        let name = match as_name {
          Some(value) => value
          None => default_output_name(expr, position)
        }
        names.push(name)
        types.push(column.logical_type)
        columns.push(column)
      }
    }
    position = position + 1
  }
  { names, types, columns, row_count: rel.row_count, }
}

///|
/// Apply the projection list, expanding every `unnest` item into rows.
///
/// This is the AST-walking route, and it deliberately does not go through the bound-expression
/// unnest operator: it evaluates the AST and infers types from the relation, so it stays an
/// independent implementation of the same rule. If the two routes disagreed, the differential
/// test that runs every query through both would say so.
///
/// The rules are DuckDB's, checked against 2.0.1: an input row expands to the length of its
/// LONGEST unnested list, shorter lists in the same row are padded with NULL, a NULL or empty
/// list contributes no row of its own, and lists are never zipped across input rows.
fn project_expanding(
  rel : Relation,
  items : Array[SelectItem],
  origins~ : Array[String]? = None,
) -> Relation raise EngineError {
  check_active_cancel()
  let items = expand_star_items(rel.names, rel.types, origins, items)
  let schema : Schema = {
    names: rel.names,
    types: rel.types,
    origins,
    collations: None,
  }
  // Every row-producing call in the select list, in first-appearance order and deduplicated.
  // The deduplication is what makes `SELECT unnest(l), unnest(l)` expand ONCE: two columns for
  // the same call would zip against each other, which is a different (and wrong) row count.
  let unnests : Array[Expr] = []
  let expands_item : Array[Bool] = []
  for item in items {
    match item {
      Star | StarExpr(..) => expands_item.push(false)
      Item(expr~, ..) => {
        expands_item.push(contains_unnest(expr))
        collect_unnest_exprs(expr, unnests)
      }
    }
  }
  if unnests.length() == 0 {
    // Only reachable when the walker skipped the call (an `unnest` in a lambda body belongs to
    // the higher-order call). Evaluating the list unchanged lets the binder refuse it by name
    // instead of this route inventing an empty result.
    return project(rel, items, origins~)
  }
  // Evaluate each call's operand once over the INPUT rows, then index its list per output row.
  // The calls are replaced by ordinary column references, which is the same rewrite the plan
  // route applies to its bound expression, so the enclosing expression is evaluated on BOTH
  // routes by the same machinery.
  let bindings : Array[(Expr, String)] = []
  let occurrences : Array[UnnestOccurrence] = []
  for i = 0; i < unnests.length(); i = i + 1 {
    match unnests[i] {
      Unnest(operand~, recursive~, max_depth~) => {
        reject_nested_unnest(operand)
        let operand_type = infer_expr_type(rel, operand)
        // A STRUCT operand expands COLUMNS, which is meaningful only as the root of a select
        // item; the column rewrite above already handled that shape, so a struct reaching here
        // is the shape DuckDB rejects with the binder's message. Kept in step with `bind_expr`.
        if operand_type is Struct(_) {
          raise EngineError::Binder(
            message="UNNEST() on a struct column can only be applied as the root element of a SELECT expression",
          )
        }
        let depth = unnest_expansion_depth(operand_type, recursive, max_depth)
        bindings.push((unnests[i], grouped_internal_name("unnest_expr", i)))
        occurrences.push({
          column: eval_expr(rel, operand),
          depth,
          element_type: unnest_type_at_depth(operand_type, depth),
        })
      }
      _ => ()
    }
  }
  let map = unnest_row_map(occurrences, rel.row_count)
  // The expanded relation the item expressions are evaluated against: the gathered input
  // columns followed by one element column per call.
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let columns : Array[Column] = []
  for c = 0; c < rel.names.length(); c = c + 1 {
    names.push(rel.names[c])
    types.push(rel.types[c])
    columns.push(rel.columns[c].gather(map.source))
  }
  for k = 0; k < occurrences.length(); k = k + 1 {
    names.push(grouped_internal_name("unnest_expr", k))
    types.push(occurrences[k].element_type)
    columns.push(unnest_occurrence_column(map, k, occurrences[k]))
  }
  let expanded : Relation = { names, types, columns, row_count: map.row_count, }
  let out_names : Array[String] = []
  let out_types : Array[LogicalType] = []
  let out : Array[Column] = []
  let mut position = 0
  for item in items {
    match item {
      Star =>
        for c = 0; c < rel.names.length(); c = c + 1 {
          if !is_hidden_column(rel.names[c]) {
            out_names.push(rel.names[c])
            out_types.push(rel.types[c])
            // A plain item repeats on every expanded row.
            out.push(rel.columns[c].gather(map.source))
          }
        }
      StarExpr(..) =>
        raise EngineError::Internal(
          message="a modified star reached project_expanding() without expansion",
        )
      Item(expr~, as_name~) => {
        let name = match as_name {
          Some(value) => value
          None => default_output_name(expr, position)
        }
        let substituted = substitute_unnest_columns(expr, bindings)
        let column = if expands_item[position] {
          eval_expr(expanded, substituted)
        } else {
          // No call in this item: evaluate it over the INPUT and gather, so a volatile
          // expression keeps its per-input-row meaning rather than running once per output row.
          match expr {
            Unnest(..) =>
              raise EngineError::Internal(
                message="an expanding item lost its unnest during collection",
              )
            other =>
              eval_bound(rel, bind_expr(schema, other)).gather(map.source)
          }
        }
        out_names.push(name)
        out_types.push(column.logical_type)
        out.push(column)
      }
    }
    position = position + 1
  }
  {
    names: out_names,
    types: out_types,
    columns: out,
    row_count: map.row_count,
  }
}

///|
/// The name DuckDB would give an unaliased projection item, for the cases the engine
/// can reproduce deterministically. Aliasing is always safe; this only removes noise
/// from simple queries.
fn default_output_name(expr : Expr, position : Int32) -> String {
  match expr {
    Column(name~, ..) => name
    Literal(value~, ..) => value.to_canonical_string()
    _ => "column" + (position + 1).to_string()
  }
}

///|
/// Apply OFFSET then LIMIT.
fn apply_limit(
  rel : Relation,
  limit : Expr?,
  offset : Expr?,
  percent~ : Bool = false,
) -> Relation raise EngineError {
  let skip = match offset {
    Some(expr) => const_int(expr, "OFFSET", when_null=0)
    None => 0
  }
  let take = match limit {
    Some(expr) =>
      if percent {
        // Measured on 2.0.1: the percentage is of the WHOLE input and OFFSET skips rows from
        // that count, so `LIMIT 20 % OFFSET 1` over five rows keeps row 2 rather than none.
        match const_percent(expr) {
          Some(value) => percent_row_count(rel.row_count, value)
          None => rel.row_count
        }
      } else {
        const_int(expr, "LIMIT", when_null=rel.row_count)
      }
    None => rel.row_count
  }
  let start = if skip > rel.row_count { rel.row_count } else { skip }
  let available = rel.row_count - start
  let count = if take > available { available } else { take }
  let gathered = rel.columns.map(fn(column) { column.slice(start, count) })
  { names: rel.names, types: rel.types, columns: gathered, row_count: count, }
}

///|
/// Evaluate a LIMIT/OFFSET argument, which must be a non-negative integer constant.
///
/// A non-integer constant is CAST to BIGINT rather than refused, which is what DuckDB does:
/// `LIMIT 1.25` keeps one row and `LIMIT 2.5` keeps three, because the literal `2.5` is a
/// DECIMAL and DECIMAL-to-integer rounds half away from zero. Going through `cast_scalar` means
/// the LIMIT rule is the CAST rule, so the two cannot drift apart; the previous code refused
/// every non-INTEGER argument and lost those steps.
///
/// A NULL argument is NOT an error. Measured on 2.0.1: `SELECT * FROM range(3) LIMIT NULL`
/// returns all three rows and `SELECT * FROM range(3) LIMIT NULL OFFSET 1` returns rows 1 and 2,
/// so NULL means "no restriction" -- `when_null` is what that is for the clause being evaluated
/// (unlimited for LIMIT, zero rows skipped for OFFSET).
///
/// A value above the row budget SATURATES rather than wrapping. `LIMIT 9223372036854775807` is
/// every row on 2.0.1, and narrowing the BIGINT straight to Int32 wrapped it to -1 and returned
/// no rows -- a silent wrong answer that a `statement ok` step would not catch.
fn const_int(
  expr : Expr,
  clause : String,
  when_null~ : Int32,
) -> Int32 raise EngineError {
  let column = eval_expr(Relation::unit(1), expr)
  match cast_scalar(column.value_at(0), column.logical_type, BigInt) {
    Int(i) =>
      if i < 0L {
        raise EngineError::Binder(message="LIMIT/OFFSET cannot be negative")
      } else if i > 2147483647L {
        2147483647
      } else {
        i.to_int()
      }
    Null => when_null
    _ => raise EngineError::Binder(message=clause + " must be an integer")
  }
}

///|
/// Evaluate a PERCENTAGE LIMIT argument, which must be a constant in 0..100.
///
/// Measured on 2.0.1: the argument is cast to DOUBLE, so an integer, a DECIMAL and a VARCHAR
/// spelling of the same number all work (`LIMIT '50' %` keeps half the rows), a NULL is not an
/// error and means no restriction, and a value outside 0..100 is
/// "Out of Range Error: Limit percent out of range, should be between 0% and 100%". A
/// percentage that is not a constant is refused by name: the oracle requires one (a column
/// reference is a Binder Error there), and a per-row percentage would make the clause mean
/// something the engine cannot express.
///
/// The result is `None` for a NULL percentage and `Some(value)` otherwise; the CALLER decides
/// what no-limit means for the clause it is evaluating. An out-of-range value is an
/// InvalidInput rejection rather than a named refusal, because the oracle rejects it too.
fn const_percent(expr : Expr) -> Double? raise EngineError {
  let column = eval_expr(Relation::unit(1), expr)
  let value = cast_scalar(column.value_at(0), column.logical_type, Double)
  match value {
    Double(percent) =>
      if percent > 100.0 || percent < 0.0 {
        raise EngineError::InvalidInput(
          message="Limit percent out of range, should be between 0% and 100%",
        )
      } else {
        Some(percent)
      }
    Null => None
    _ => raise EngineError::Binder(message="LIMIT percentage must be a number")
  }
}

///|
/// Convert a relation into fixed-size chunks.
fn relation_to_chunks(
  rel : Relation,
  vector_size : Int32,
) -> Array[Chunk] raise EngineError {
  let chunks : Array[Chunk] = []
  if rel.row_count == 0 || rel.types.length() == 0 {
    return chunks
  }
  let mut start = 0
  while start < rel.row_count {
    check_active_cancel()
    let length = if start + vector_size > rel.row_count {
      rel.row_count - start
    } else {
      vector_size
    }
    let columns : Array[Column] = []
    for c = 0; c < rel.types.length(); c = c + 1 {
      columns.push(rel.columns[c].slice(start, length))
    }
    match Chunk::make(rel.types, columns) {
      Ok(chunk) => chunks.push(chunk)
      Err(message) => raise EngineError::Internal(message~)
    }
    start = start + length
  }
  chunks
}

///|
/// Total ordering used for sorting. Never raises: a NULL is ordered explicitly, and two
/// values of the same column share a type, so there is no incomparable case left.
fn compare_for_sort(left : Scalar, right : Scalar, nulls_first : Bool) -> Int32 {
  let left_null = left.is_null()
  let right_null = right.is_null()
  if left_null && right_null {
    return 0
  }
  if left_null {
    return if nulls_first { -1 } else { 1 }
  }
  if right_null {
    return if nulls_first { 1 } else { -1 }
  }
  // `compare_scalars` raises on incomparable values; a sort must not, and two cells of one
  // column share a type, so treating that as equal is safe and keeps the sort total.
  compare_scalars(left, right) catch {
    _ => 0
  }
}

///|
/// Sort a relation by ORDER BY keys.
///
/// Insertion sort over an index array: stable, allocation-light, and obviously correct.
/// Result sets here are bounded by the corpus, and the moment a query makes this hot the
/// fix is a merge sort behind the same comparator.
fn apply_order_by(
  rel : Relation,
  keys : Array[OrderKey],
) -> Relation raise EngineError {
  check_active_cancel()
  if keys.length() == 0 {
    return rel
  }
  let sort_schema : Schema = {
    names: rel.names,
    types: rel.types,
    origins: None,
    collations: None,
  }
  // The keys are BOUND before the row-count shortcut decides there is nothing to sort. A one-row
  // (or empty) relation still has to reject an ORDER BY DuckDB rejects: an unknown column, a
  // position out of range, or a name that more than one source of a comma-separated FROM
  // provides. Returning early first made `select * from a, b order by x` answer a row on this
  // route while the plan route rejected it, and an error was never the query's answer.
  let bounds : Array[BoundExpr] = []
  for key in keys {
    // An explicit `COLLATE` on the key sorts by its normalised value, exactly as the plan path
    // does; the projected rows keep the original string.
    match collation_name_of(key.expr) {
      Some(_) => {
        // The plan path refuses this combination (its rewrite loses the marker the session
        // default checks for); refusing it here too keeps the two routes in agreement.
        match session_default_collation() {
          Some(_) =>
            raise EngineError::NotSupported(
              feature="explicit COLLATE in an ORDER BY key under SET default_collation",
              detail="the explicit collation and the session default would both apply to one sort key; this engine will not silently apply one or combine both",
            )
          None => ()
        }
        bounds.push(
          default_collation_bound(
            Some(key.expr),
            bind_expr(sort_schema, collation_key_expr(key.expr)),
          ),
        )
        continue
      }
      None => ()
    }
    // A bare integer in ORDER BY is a POSITION in the output, as in DuckDB and in the plan
    // path's binder. Reading it as a constant would make `ORDER BY 1` a no-op sort, which is a
    // different answer from the one the query asks for.
    let bound = match key.expr {
      Literal(value=Scalar::Int(position), ..) => {
        let index = position.to_int() - 1
        if index < 0 || index >= rel.names.length() {
          raise EngineError::Binder(message="ORDER BY position is out of range")
        }
        BColumn(index, rel.types[index])
      }
      // SORT keys bind before any comparison: an unknown column in ORDER BY must fail before the
      // sort starts, not during the comparison that first touches it.
      other => bind_expr(sort_schema, other)
    }
    // The session's default collation makes the sort compare the normalised text, exactly as a
    // written `COLLATE` on the key does (measured on 2.0.1: with `default_collation='nocase'`,
    // ('A'),('a'),('b'),('B') sorts as A, a, b, B).
    bounds.push(default_collation_bound(Some(key.expr), bound))
  }
  if rel.row_count <= 1 {
    return rel
  }
  let key_columns : Array[Column] = []
  let descending : Array[Bool] = []
  let nulls_first : Array[Bool] = []
  for i = 0; i < keys.length(); i = i + 1 {
    let key = keys[i]
    key_columns.push(eval_bound(rel, bounds[i]))
    descending.push(key.descending)
    // DuckDB's default is NULLS LAST in both directions (oracle-checked).
    nulls_first.push(
      match key.nulls_first {
        Some(value) => value
        None => false
      },
    )
  }
  let order = sort_row_indices(
    rel.row_count,
    key_columns,
    descending,
    nulls_first,
  )
  let gathered = rel.columns.map(fn(column) { column.gather(order) })
  {
    names: rel.names,
    types: rel.types,
    columns: gathered,
    row_count: rel.row_count,
  }
}

///|
/// Compare the rows at two indices under the ORDER BY key specification.
///
/// NULL placement is absolute, not relative to the direction: DuckDB's default puts NULLs last
/// for DESC too, so negating a NULL comparison would move them to the front.
fn compare_row_indices(
  key_columns : Array[Column],
  descending : Array[Bool],
  nulls_first : Array[Bool],
  a_index : Int32,
  b_index : Int32,
) -> Int32 {
  for k = 0; k < key_columns.length(); k = k + 1 {
    let a = key_columns[k].value_at(a_index)
    let b = key_columns[k].value_at(b_index)
    let c = if a.is_null() || b.is_null() {
      compare_for_sort(a, b, nulls_first[k])
    } else if descending[k] {
      -compare_for_sort(a, b, nulls_first[k])
    } else {
      compare_for_sort(a, b, nulls_first[k])
    }
    if c != 0 {
      return c
    }
  }
  0
}

///|
/// Sort row indices with a stable bottom-up merge sort.
///
/// Why not the insertion sort this replaced: it was O(n^2), and the baseline measured it at
/// 1.35 s for 4 000 rows and effectively unmeasurable at 100 000. Merge sort is O(n log n) and
/// stable, so equal keys keep their input order -- the same guarantee the insertion sort gave,
/// which SQL does not require but several existing results depend on.
fn sort_row_indices(
  row_count : Int32,
  key_columns : Array[Column],
  descending : Array[Bool],
  nulls_first : Array[Bool],
) -> Array[Int32] raise EngineError {
  let order : Array[Int32] = Array::makei(row_count, fn(i) { i })
  sort_index_array(order, key_columns, descending, nulls_first)
  order
}

///|
/// Sort an existing array of row indices in place with the same stable merge sort.
///
/// Split out of `sort_row_indices` so an aggregate can order one GROUP's rows without building a
/// relation for it: the aggregate's `ORDER BY` orders its own input, and a group's rows are an
/// arbitrary subset of the whole relation, not `0 .. n-1`.
fn sort_index_array(
  order : Array[Int32],
  key_columns : Array[Column],
  descending : Array[Bool],
  nulls_first : Array[Bool],
) -> Unit raise EngineError {
  check_active_cancel()
  let n = order.length()
  if n <= 1 {
    return
  }
  let buffer : Array[Int32] = Array::make(n, 0)
  let mut width = 1
  while width < n {
    check_active_cancel()
    let mut start = 0
    let mut next_check = cancel_check_interval
    while start < n {
      if start >= next_check {
        check_active_cancel()
        next_check = start + cancel_check_interval
      }
      let middle = if start + width < n { start + width } else { n }
      let end = if start + 2 * width < n { start + 2 * width } else { n }
      let mut left = start
      let mut right = middle
      let mut out = start
      while left < middle && right < end {
        // `<= 0` keeps the left run first on ties, which is what makes this stable.
        if compare_row_indices(
            key_columns,
            descending,
            nulls_first,
            order[left].to_int(),
            order[right].to_int(),
          ) <=
          0 {
          buffer[out] = order[left]
          left = left + 1
        } else {
          buffer[out] = order[right]
          right = right + 1
        }
        out = out + 1
      }
      while left < middle {
        buffer[out] = order[left]
        left = left + 1
        out = out + 1
      }
      while right < end {
        buffer[out] = order[right]
        right = right + 1
        out = out + 1
      }
      start = start + 2 * width
    }
    for i = 0; i < n; i = i + 1 {
      if (i & 2047) == 0 {
        check_active_cancel()
      }
      order[i] = buffer[i]
    }
    width = width * 2
  }
}

///|
/// Return the `limit` row indices starting at `offset` in the same stable order as
/// `sort_row_indices`, using a bounded max-heap of size `k = offset + limit` when `k` is
/// smaller than half the input (`O(n log k)` comparisons, `O(k)` memory) and falling back
/// to `sort_row_indices` otherwise.
fn top_n_row_indices(
  row_count : Int32,
  key_columns : Array[Column],
  descending : Array[Bool],
  nulls_first : Array[Bool],
  limit : Int32,
  offset : Int32,
) -> Array[Int32] raise EngineError {
  check_active_cancel()
  if row_count <= 0 || limit <= 0 || offset >= row_count {
    return []
  }
  let start = if offset < 0 { 0 } else { offset }
  let available = row_count - start
  let take = if limit > available { available } else { limit }
  let k = start + take
  if k >= row_count || k > row_count / 2 {
    let order = sort_row_indices(
      row_count, key_columns, descending, nulls_first,
    )
    return Array::makei(take, fn(i) { order[start + i] })
  }
  // Max-heap under the stable total order (compare_row_indices, tie-break by original index):
  // heap[0] is always the worst (largest) of the current top-k rows.
  let heap : Array[Int32] = Array::makei(k, fn(i) { i })
  fn cmp_stable(a : Int32, b : Int32) -> Int32 {
    let c = compare_row_indices(
      key_columns,
      descending,
      nulls_first,
      a.to_int(),
      b.to_int(),
    )
    if c != 0 {
      c
    } else if a < b {
      -1
    } else if a > b {
      1
    } else {
      0
    }
  }
  fn sift_down(len : Int32, start_idx : Int32) -> Unit {
    let mut idx = start_idx
    while true {
      let left = idx * 2 + 1
      if left >= len {
        break
      }
      let right = left + 1
      let mut largest = left
      if right < len && cmp_stable(heap[right], heap[left]) > 0 {
        largest = right
      }
      if cmp_stable(heap[largest], heap[idx]) > 0 {
        let tmp = heap[idx]
        heap[idx] = heap[largest]
        heap[largest] = tmp
        idx = largest
      } else {
        break
      }
    }
  }
  let mut i = k / 2 - 1
  while i >= 0 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    sift_down(k, i)
    i = i - 1
  }
  for r = k; r < row_count; r = r + 1 {
    if (r & 2047) == 0 {
      check_active_cancel()
    }
    if compare_row_indices(
        key_columns,
        descending,
        nulls_first,
        r,
        heap[0].to_int(),
      ) <
      0 {
      heap[0] = r
      sift_down(k, 0)
    }
  }
  let mut end = k - 1
  while end > 0 {
    if (end & 2047) == 0 {
      check_active_cancel()
    }
    let tmp = heap[0]
    heap[0] = heap[end]
    heap[end] = tmp
    sift_down(end, 0)
    end = end - 1
  }
  if start == 0 {
    heap
  } else {
    Array::makei(take, fn(j) { heap[start + j] })
  }
}
