///|
/// Lazily scanable source extracted from a non-blocking `PhysicalPlan`.
priv enum LazyScanSource {
  TableSource(Table)
  RangeSource(RangeSource)
  ExternalSource(ExternalTable, ScanPushdown)
}

///|
/// Mutable cursor pulling sliced batches from an `ExternalTable::scan` result.
priv struct ExternalStreamCursor {
  ext : ExternalTable
  pushdown : ScanPushdown
  mut loaded : Bool
  mut chunks : Array[Chunk]
  mut chunk_idx : Int32
  mut row_offset : Int32
}

///|
/// Decomposed non-blocking scan pipeline: `source -> [predicate] -> project(items) -> [limit]`.
priv struct LazyScanPlan {
  source : LazyScanSource
  predicate : BoundExpr?
  items : Array[PlanItem]
  limit : Int32
}

///|
/// Execution backing for a `QueryStream`.
priv enum QueryStreamState {
  LazyTable(Table, BoundExpr?, Array[PlanItem], Int32, Int32)
  LazyRange(RangeSource, BoundExpr?, Array[PlanItem], Int32)
  LazyExternal(ExternalStreamCursor, BoundExpr?, Array[PlanItem], Int32)
  BufferedRelation(Relation)
  BufferedOutput(QueryOutput)
  EmptyStream
}

///|
/// Pull-based, cooperatively cancellable query execution stream.
///
/// Created by `Database::open_query` / `Connection::open_query`. Direct table scans,
/// `ExternalTable` scans, and `range()`/`generate_series()` scans without blocking operators
/// produce at most `vector_size` rows per `next_chunk()` pull; blocking operators and DDL/DML
/// execute under cooperative cancellation and emit slices incrementally.
pub struct QueryStream {
  priv db : Database
  priv conn : Connection?
  priv stream_names : Array[String]
  priv stream_types : Array[LogicalType]
  priv cancel_token : CancelToken?
  priv stream_token : CancelToken
  priv state : QueryStreamState
  priv mut cursor : Int32
  priv mut emitted : Int32
  priv mut closed : Bool
  priv mut finished : Bool
}

///|
/// Unwrap a `PhysicalScan` and optional `PhysicalFilter` when backed by a lazy source.
fn extract_scan_and_filter(
  plan : PhysicalPlan,
) -> (LazyScanSource, BoundExpr?)? {
  match plan {
    PhysicalScan(SourceTable(table)) => Some((TableSource(table), None))
    PhysicalScan(SourceRange(source)) => Some((RangeSource(source), None))
    PhysicalScan(SourceExternal(ext, pushdown)) =>
      Some((ExternalSource(ext, pushdown), None))
    PhysicalFilter(PhysicalScan(SourceTable(table)), predicate) =>
      Some((TableSource(table), Some(predicate)))
    PhysicalFilter(PhysicalScan(SourceRange(source)), predicate) =>
      Some((RangeSource(source), Some(predicate)))
    PhysicalFilter(PhysicalScan(SourceExternal(ext, pushdown)), predicate) =>
      Some((ExternalSource(ext, pushdown), Some(predicate)))
    _ => None
  }
}

///|
/// Extract a lazy batch-pull plan when the physical plan is a non-blocking scan/filter/project
/// with optional zero-offset limit.
fn extract_lazy_scan(plan : PhysicalPlan) -> LazyScanPlan? {
  let (below_limit, limit) = match plan {
    PhysicalLimit(inner, limit, offset) => {
      if offset != 0 {
        return None
      }
      (inner, limit)
    }
    _ => (plan, 2147483647)
  }
  let (items, below_project, final_limit) = match below_limit {
    PhysicalProject(PhysicalLimit(inner, inner_limit, offset), items) => {
      if limit != 2147483647 || offset != 0 {
        return None
      }
      (items, inner, inner_limit)
    }
    PhysicalProject(inner, items) => (items, inner, limit)
    _ => return None
  }
  let (source, predicate) = match extract_scan_and_filter(below_project) {
    Some(pair) => pair
    None => return None
  }
  // A bounded query with sequences in a filtered pipeline must not slice before projecting, or it
  // would advance sequences fewer times than `Database::execute`.
  if final_limit < 2147483647 {
    match predicate {
      Some(pred) =>
        if pred.contains_sequence() || items_contain_sequence(items) {
          return None
        }
      None => ()
    }
  }
  Some({ source, predicate, items, limit: final_limit, })
}

///|
/// Open a SQL query or command as a pull-based `QueryStream` using the database's default
/// connection context.
pub fn Database::open_query(
  self : Database,
  sql : String,
  cancel~ : CancelToken? = None,
) -> Result[QueryStream, EngineError] {
  self.default_connection().open_query(sql, cancel~)
}

///|
/// Open a SQL query or command on `self` as a pull-based `QueryStream`.
///
/// Multi-statement inputs execute all statements prior to the final statement first (with
/// cooperative cancellation checks), and expose the final statement's schema and rows through the
/// returned `QueryStream`.
pub fn Connection::open_query(
  self : Connection,
  sql : String,
  cancel~ : CancelToken? = None,
) -> Result[QueryStream, EngineError] {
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
    if statements.length() == 0 {
      return Ok({
        db: self.db,
        conn: Some(self),
        stream_names: [],
        stream_types: [],
        cancel_token: cancel,
        stream_token: CancelToken::new(),
        state: EmptyStream,
        cursor: 0,
        emitted: 0,
        closed: false,
        finished: false,
      })
    }
    let last_index = statements.length() - 1
    for i = 0; i < last_index; i = i + 1 {
      check_active_cancel() catch {
        error => {
          self.mark_tx_aborted()
          return Err(error)
        }
      }
      match self.execute_one_statement(statements[i]) {
        Ok(_) => ()
        Err(error) => return Err(error)
      }
    }
    check_active_cancel() catch {
      error => {
        self.mark_tx_aborted()
        return Err(error)
      }
    }
    let last_sql = statements[last_index]
    match prepared_command(last_sql) {
      Some(_) => {
        let output = match self.execute_one_statement(last_sql) {
          Ok(out) => out
          Err(error) => return Err(error)
        }
        return Ok({
          db: self.db,
          conn: Some(self),
          stream_names: output.names,
          stream_types: output.types,
          cancel_token: cancel,
          stream_token: CancelToken::new(),
          state: BufferedOutput(output),
          cursor: 0,
          emitted: 0,
          closed: false,
          finished: false,
        })
      }
      None => ()
    }
    let statement = self.parse_ordinary_statement(last_sql) catch {
      error => return Err(error)
    }
    match self.tx {
      Some(tx) =>
        if tx.aborted {
          match statement {
            CommitTransaction | RollbackTransaction => ()
            _ =>
              return Err(
                EngineError::Transaction(
                  message="Current transaction is aborted (please ROLLBACK)",
                ),
              )
          }
        }
      None => ()
    }
    match statement {
      Select(stmt) => {
        let opened = Ok(
          self.run_in_context(false, () => {
            let logical = plan_select(self.db, stmt)
            let names = plan_output_names(logical)
            let types = plan_output_types(logical)
            let physical = compile_physical(logical)
            let plan = if self.db.optimize {
              optimize_physical(physical)
            } else {
              physical
            }
            match extract_lazy_scan(plan) {
              Some(lazy_plan) => {
                let state = match lazy_plan.source {
                  TableSource(table) =>
                    LazyTable(
                      table,
                      lazy_plan.predicate,
                      lazy_plan.items,
                      lazy_plan.limit,
                      table.row_count(),
                    )
                  RangeSource(source) =>
                    LazyRange(
                      source,
                      lazy_plan.predicate,
                      lazy_plan.items,
                      lazy_plan.limit,
                    )
                  ExternalSource(ext, pushdown) =>
                    LazyExternal(
                      {
                        ext,
                        pushdown,
                        loaded: false,
                        chunks: [],
                        chunk_idx: 0,
                        row_offset: 0,
                      },
                      lazy_plan.predicate,
                      lazy_plan.items,
                      lazy_plan.limit,
                    )
                }
                {
                  db: self.db,
                  conn: Some(self),
                  stream_names: names,
                  stream_types: types,
                  cancel_token: cancel,
                  stream_token: CancelToken::new(),
                  state,
                  cursor: 0,
                  emitted: 0,
                  closed: false,
                  finished: false,
                }
              }
              None => {
                let rel = execute_physical(plan)
                {
                  db: self.db,
                  conn: Some(self),
                  stream_names: rel.names,
                  stream_types: rel.types,
                  cancel_token: cancel,
                  stream_token: CancelToken::new(),
                  state: BufferedRelation(rel),
                  cursor: 0,
                  emitted: 0,
                  closed: false,
                  finished: false,
                }
              }
            }
          }),
        ) catch {
          error => Err(error)
        }
        opened
      }
      _ => {
        let output = self.execute_parsed_statement(statement) catch {
          error => {
            self.mark_tx_aborted()
            return Err(error)
          }
        }
        Ok({
          db: self.db,
          conn: Some(self),
          stream_names: output.names,
          stream_types: output.types,
          cancel_token: cancel,
          stream_token: CancelToken::new(),
          state: BufferedOutput(output),
          cursor: 0,
          emitted: 0,
          closed: false,
          finished: false,
        })
      }
    }
  })
}

///|
/// Column names of the stream result schema.
pub fn QueryStream::names(self : QueryStream) -> Array[String] {
  self.stream_names.copy()
}

///|
/// Logical column types of the stream result schema.
pub fn QueryStream::types(self : QueryStream) -> Array[LogicalType] {
  self.stream_types.copy()
}

///|
/// Request cancellation of this stream. Subsequent `next_chunk()` calls raise `Interrupted`.
pub fn QueryStream::cancel(self : QueryStream) -> Unit {
  self.stream_token.cancel()
}

///|
/// Cleanly close the stream early. Subsequent `next_chunk()` calls return `None`.
pub fn QueryStream::close(self : QueryStream) -> Unit {
  self.closed = true
  self.finished = true
}

///|
/// Whether the stream has finished (exhausted, closed, or aborted with an error/cancellation).
pub fn QueryStream::is_finished(self : QueryStream) -> Bool {
  self.finished
}

///|
fn QueryStream::check_cancelled(self : QueryStream) -> Unit raise EngineError {
  if self.stream_token.is_cancelled() {
    self.finished = true
    self.stream_token.check()
  }
  match self.cancel_token {
    Some(token) =>
      if token.is_cancelled() {
        self.finished = true
        token.check()
      }
    None => ()
  }
}

///|
/// Pull the next `Chunk`, or `None` once exhausted or closed.
pub fn QueryStream::next_chunk(self : QueryStream) -> Chunk? raise EngineError {
  if self.closed {
    self.finished = true
    return None
  }
  errdefer {
    self.finished = true
  }
  with_connection_runtime(self.conn, () => {
    self.check_cancelled()
    if self.finished {
      return None
    }
    with_exec_context(
      ExecContext::from_database(
        self.db,
        cancel_token=self.cancel_token,
        stream_token=Some(self.stream_token),
      ),
      () => {
        check_active_cancel()
        self.pull_next_chunk()
      },
    )
  })
}

///|
fn QueryStream::pull_next_chunk(self : QueryStream) -> Chunk? raise EngineError {
  match self.state {
    EmptyStream => {
      self.finished = true
      None
    }
    BufferedOutput(output) =>
      if self.cursor >= output.chunks.length() {
        self.finished = true
        None
      } else {
        let chunk = output.chunks[self.cursor]
        self.cursor = self.cursor + 1
        Some(chunk)
      }
    BufferedRelation(rel) =>
      if self.cursor >= rel.row_count || rel.types.length() == 0 {
        self.finished = true
        None
      } else {
        let remaining = rel.row_count - self.cursor
        let length = if self.db.vector_size < remaining {
          self.db.vector_size
        } else {
          remaining
        }
        let columns : Array[Column] = []
        for c = 0; c < rel.types.length(); c = c + 1 {
          columns.push(rel.columns[c].slice(self.cursor, length))
        }
        self.cursor = self.cursor + length
        match Chunk::make(rel.types, columns) {
          Ok(chunk) => Some(chunk)
          Err(message) => raise EngineError::Internal(message~)
        }
      }
    LazyTable(table, predicate, items, limit, snapshot_total) =>
      self.pull_lazy_table_chunk(table, predicate, items, limit, snapshot_total)
    LazyRange(source, predicate, items, limit) =>
      self.pull_lazy_range_chunk(source, predicate, items, limit)
    LazyExternal(cursor, predicate, items, limit) =>
      self.pull_lazy_external_chunk(cursor, predicate, items, limit)
  }
}

///|
fn QueryStream::next_batch_size(
  self : QueryStream,
  has_predicate : Bool,
  limit : Int32,
) -> Int32 {
  if has_predicate {
    self.db.vector_size
  } else {
    let wanted = limit - self.emitted
    if self.db.vector_size < wanted {
      self.db.vector_size
    } else {
      wanted
    }
  }
}

///|
fn QueryStream::pull_lazy_table_chunk(
  self : QueryStream,
  table : Table,
  predicate : BoundExpr?,
  items : Array[PlanItem],
  limit : Int32,
  snapshot_total : Int32,
) -> Chunk? raise EngineError {
  if self.emitted >= limit || items.length() == 0 {
    self.finished = true
    return None
  }
  while true {
    check_active_cancel()
    if self.emitted >= limit {
      self.finished = true
      return None
    }
    let table_rows = table.row_count()
    let total = if snapshot_total < table_rows {
      snapshot_total
    } else {
      table_rows
    }
    if self.cursor >= total {
      self.finished = true
      return None
    }
    let batch = self.next_batch_size(predicate is Some(_), limit)
    let start = self.cursor
    let stop = if start + batch < total { start + batch } else { total }
    self.cursor = stop
    let scanned = table.scan_slice(start, stop - start)
    match self.filter_and_project_batch(scanned, predicate, items, limit) {
      Some(chunk) => return Some(chunk)
      None => continue
    }
  }
  None
}

///|
fn QueryStream::pull_lazy_range_chunk(
  self : QueryStream,
  source : RangeSource,
  predicate : BoundExpr?,
  items : Array[PlanItem],
  limit : Int32,
) -> Chunk? raise EngineError {
  if self.emitted >= limit || items.length() == 0 {
    self.finished = true
    return None
  }
  while true {
    check_active_cancel()
    if self.emitted >= limit {
      self.finished = true
      return None
    }
    let total = source.count
    if self.cursor >= total {
      self.finished = true
      return None
    }
    let batch = self.next_batch_size(predicate is Some(_), limit)
    let start = self.cursor
    let stop = if start + batch < total { start + batch } else { total }
    self.cursor = stop
    let scanned = range_slice_relation(source, start, stop - start)
    match self.filter_and_project_batch(scanned, predicate, items, limit) {
      Some(chunk) => return Some(chunk)
      None => continue
    }
  }
  None
}

///|
fn QueryStream::pull_lazy_external_chunk(
  self : QueryStream,
  cursor : ExternalStreamCursor,
  predicate : BoundExpr?,
  items : Array[PlanItem],
  limit : Int32,
) -> Chunk? raise EngineError {
  if self.emitted >= limit || items.length() == 0 {
    self.finished = true
    return None
  }
  if !cursor.loaded {
    check_active_cancel()
    notify_external_catalog_used(cursor.ext.catalog)
    let raw_chunks = match (cursor.ext.scan)(cursor.pushdown) {
      Ok(chunks) => chunks
      Err(error) => raise error
    }
    let expected_types = projected_external_types(cursor.ext, cursor.pushdown)
    for raw in raw_chunks {
      check_active_cancel()
      validate_external_chunk_schema(cursor.ext, expected_types, raw)
    }
    cursor.chunks = raw_chunks
    cursor.loaded = true
  }
  while cursor.chunk_idx < cursor.chunks.length() {
    check_active_cancel()
    if self.emitted >= limit {
      self.finished = true
      return None
    }
    let raw = cursor.chunks[cursor.chunk_idx]
    let total_in_chunk = raw.row_count
    if cursor.row_offset >= total_in_chunk {
      cursor.chunk_idx = cursor.chunk_idx + 1
      cursor.row_offset = 0
      continue
    }
    let batch = self.next_batch_size(predicate is Some(_), limit)
    let remaining_in_chunk = total_in_chunk - cursor.row_offset
    let take = if batch < remaining_in_chunk {
      batch
    } else {
      remaining_in_chunk
    }
    let start = cursor.row_offset
    cursor.row_offset = cursor.row_offset + take
    if cursor.row_offset >= total_in_chunk {
      cursor.chunk_idx = cursor.chunk_idx + 1
      cursor.row_offset = 0
    }
    let scanned = external_chunk_slice_to_relation(
      cursor.ext,
      cursor.pushdown,
      raw,
      start,
      take,
    )
    match self.filter_and_project_batch(scanned, predicate, items, limit) {
      Some(chunk) => return Some(chunk)
      None => continue
    }
  }
  self.finished = true
  None
}

///|
fn QueryStream::filter_and_project_batch(
  self : QueryStream,
  scanned : Relation,
  predicate : BoundExpr?,
  items : Array[PlanItem],
  limit : Int32,
) -> Chunk? raise EngineError {
  let filtered = match predicate {
    Some(pred) => {
      let mask = eval_filter_predicate(scanned, pred)
      check_active_cancel()
      let keep = keep_true_rows(mask)
      if keep.length() == 0 {
        return None
      }
      {
        names: scanned.names,
        types: scanned.types,
        columns: scanned.columns.map(fn(column) { column.gather(keep) }),
        row_count: keep.length(),
      }
    }
    None => scanned
  }
  if filtered.row_count == 0 {
    return None
  }
  let remaining = limit - self.emitted
  let kept = if filtered.row_count > remaining {
    {
      names: filtered.names,
      types: filtered.types,
      columns: filtered.columns.map(fn(column) { column.slice(0, remaining) }),
      row_count: remaining,
    }
  } else {
    filtered
  }
  let columns : Array[Column] = []
  let types : Array[LogicalType] = []
  for item in items {
    check_active_cancel()
    let column = eval_bound(kept, item.bound)
    types.push(column.logical_type)
    columns.push(column)
  }
  self.emitted = self.emitted + kept.row_count
  match Chunk::make(types, columns) {
    Ok(chunk) => Some(chunk)
    Err(message) => raise EngineError::Internal(message~)
  }
}
