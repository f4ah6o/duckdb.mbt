///|
/// A pull-based result stream: the caller asks for one chunk at a time.
///
/// Why this exists: `Database::execute` materialises the whole relation before returning the
/// first row, so "time to first chunk" cannot be measured and `LIMIT 10` over a large table
/// still pays for every row. Here the scan advances a cursor, applies the predicate, applies the
/// limit, and only then projects -- so a limited query stops reading.
///
/// Scope is deliberately narrow: `SELECT ... FROM t [WHERE ...] [LIMIT n]` with no ORDER BY,
/// GROUP BY or DISTINCT. Those operators are blocking and cannot be streamed honestly; asking
/// for one here is refused rather than silently falling back to materialisation.
pub(all) struct ChunkStream {
  db : Database
  table : String
  items : Array[SelectItem]
  predicate : Expr?
  limit : Int32
  mut cursor : Int32
  mut emitted : Int32
  mut finished : Bool
}

///|
/// Pull the next chunk, or `None` once the stream is exhausted.
///
/// Each call reads at most one vector of source rows, so a limit smaller than a batch touches a
/// single batch. That is the property the benchmark measures.
pub fn ChunkStream::next_chunk(self : ChunkStream) -> Chunk? raise EngineError {
  if self.finished || self.emitted >= self.limit {
    self.finished = true
    return None
  }
  let table = match self.db.find_table(self.table) {
    Some(found) => found
    None =>
      raise EngineError::Catalog(
        message="table '" + self.table + "' does not exist",
      )
  }
  let total = table.rows.length()
  if self.cursor >= total {
    self.finished = true
    return None
  }
  let wanted = self.limit - self.emitted
  let batch = if self.db.vector_size < wanted {
    self.db.vector_size
  } else {
    wanted
  }
  let start = self.cursor
  let stop = if start + batch < total { start + batch } else { total }
  self.cursor = stop
  // Only this slice is materialised; nothing beyond the current batch is touched.
  let rows : Array[Array[Scalar]] = Array::makei(stop - start, fn(i) {
    table.rows[start + i]
  })
  let scanned = Relation::from_rows(table.columns, table.types, rows)
  let filtered = match self.predicate {
    Some(predicate) => apply_filter(scanned, predicate)
    None => scanned
  }
  // LIMIT is applied before projection: rows that will not be returned are never projected.
  let remaining = self.limit - self.emitted
  let kept = if filtered.row_count < remaining {
    filtered
  } else {
    apply_limit(filtered, None, None)
  }
  let projected = project(kept, self.items)
  if projected.row_count == 0 {
    if self.cursor >= total {
      self.finished = true
      return None
    }
    return self.next_chunk()
  }
  self.emitted = self.emitted + projected.row_count
  match Chunk::make(projected.types, projected.columns) {
    Ok(chunk) => Some(chunk)
    Err(message) => raise EngineError::Internal(message~)
  }
}

///|
/// Build a pull-based stream for a statement shape that can be streamed.
pub fn Database::stream(
  self : Database,
  sql : String,
) -> Result[ChunkStream, EngineError] {
  let statement = match parse_sql(sql) {
    Ok(parsed) => parsed
    Err(error) => return Err(error)
  }
  match statement {
    Select(stmt) => {
      if stmt.order_by.length() > 0 {
        return Err(
          EngineError::NotSupported(
            feature="streaming ORDER BY",
            detail="ORDER BY is blocking and is executed by the materialising path",
          ),
        )
      }
      if stmt.group_by.length() > 0 || items_have_aggregate(stmt.items) {
        return Err(
          EngineError::NotSupported(
            feature="streaming aggregation",
            detail="GROUP BY is blocking and is executed by the materialising path",
          ),
        )
      }
      if stmt.offset is Some(_) {
        return Err(
          EngineError::NotSupported(
            feature="streaming OFFSET",
            detail="not implemented for the pull-based path; use the materialising path",
          ),
        )
      }
      let table_name = match stmt.from {
        Some(TableRef(name~, ..)) => name
        Some(ValuesRef(..)) =>
          return Err(
            EngineError::NotSupported(
              feature="streaming VALUES",
              detail="the pull-based path reads a table",
            ),
          )
        None =>
          return Err(
            EngineError::NotSupported(
              feature="streaming SELECT without FROM",
              detail="the pull-based path reads a table",
            ),
          )
      }
      let limit = match stmt.limit {
        Some(expr) =>
          const_int(expr, "LIMIT") catch {
            error => return Err(error)
          }
        None => 2147483647
      }
      Ok({
        db: self,
        table: table_name,
        items: stmt.items,
        predicate: stmt.where_,
        limit,
        cursor: 0,
        emitted: 0,
        finished: false,
      })
    }
    _ =>
      Err(
        EngineError::NotSupported(
          feature="streaming non-SELECT statement",
          detail="the pull-based path executes SELECT only",
        ),
      )
  }
}
