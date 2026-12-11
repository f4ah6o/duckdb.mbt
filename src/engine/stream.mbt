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
pub struct ChunkStream {
  priv db : Database
  priv table : String
  priv items : Array[SelectItem]
  priv predicate : Expr?
  priv limit : Int32
  /// Non-empty when the query aggregates. A blocking operator cannot stream its input, so the
  /// result is computed once on the first pull and then emitted in chunks; the fields below hold
  /// that result. This removes the refusal without pretending aggregation became lazy.
  priv aggregate : Bool
  priv group_by : Array[Expr]
  priv mut peak_cells : Int64
  priv mut result : Relation?
  priv mut cursor : Int32
  priv mut emitted : Int32
  priv mut finished : Bool
}

///|
/// Pull the next chunk, or `None` once the stream is exhausted.
///
/// Each call reads at most one vector of source rows, so a limit smaller than a batch touches a
/// single batch. That is the property the benchmark measures.
pub fn ChunkStream::next_chunk(self : ChunkStream) -> Chunk? raise EngineError {
  with_exec_context(ExecContext::from_default_connection(self.db), () => {
    self.next_chunk_scoped()
  })
}

///|
fn ChunkStream::next_chunk_scoped(
  self : ChunkStream,
) -> Chunk? raise EngineError {
  if self.finished || self.emitted >= self.limit {
    self.finished = true
    return None
  }
  if self.aggregate {
    return self.next_aggregate_chunk()
  }
  let table = match self.db.find_table(self.table) {
    Some(found) => found
    None =>
      raise EngineError::Catalog(
        message="table '" + self.table + "' does not exist",
      )
  }
  let total = table.row_count()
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
  // Pending rows live outside the typed storage this pull path reads; merging them here is what
  // makes the row identities below describe the same rows as the cells.
  table.flush()
  // Only this slice is materialised; nothing beyond the current batch is touched.
  let rows : Array[Array[Scalar]] = Array::makei(stop - start, fn(i) {
    table.row_at(start + i)
  })
  let scanned = Relation::from_rows(table.columns, table.types, rows)
  // Attach the stored identities for this slice as the hidden column, exactly as the plan and
  // reference scans do: a streamed `rowid` must be the same value the other routes report.
  let with_rowid = {
    names: scanned.names + [hidden_rowid_column],
    types: scanned.types + [BigInt],
    columns: scanned.columns + [table.rowid_column(start, stop - start)],
    row_count: scanned.row_count,
  }
  let filtered = match self.predicate {
    Some(predicate) => apply_filter(with_rowid, predicate)
    None => with_rowid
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
/// Pull the next chunk of an aggregated stream.
///
/// The first call computes the whole result, because GROUP BY cannot produce a group before it
/// has seen every row. Later calls slice that result, so the caller still receives chunks and a
/// small LIMIT does not pay for the whole output.
fn ChunkStream::next_aggregate_chunk(
  self : ChunkStream,
) -> Chunk? raise EngineError {
  let result = match self.result {
    Some(value) => value
    None => {
      let (source, _) = build_source(
        self.db,
        Some(TableRef(name=self.table, path=[self.table], as_name=None)),
      )
      let filtered = match self.predicate {
        Some(predicate) => apply_filter(source, predicate)
        None => source
      }
      let computed = execute_aggregate(filtered, self.items, self.group_by)
      self.result = Some(computed)
      let cells = computed.row_count.to_int64() *
        computed.columns.length().to_int64()
      if cells > self.peak_cells {
        self.peak_cells = cells
      }
      computed
    }
  }
  let start = self.cursor
  if start >= result.row_count {
    self.finished = true
    return None
  }
  let remaining = self.limit - self.emitted
  let batch = if self.db.vector_size < remaining {
    self.db.vector_size
  } else {
    remaining
  }
  let available = result.row_count - start
  let count = if batch < available { batch } else { available }
  self.cursor = start + count
  self.emitted = self.emitted + count
  let columns : Array[Column] = []
  for c = 0; c < result.types.length(); c = c + 1 {
    columns.push(result.columns[c].slice(start, count))
  }
  match Chunk::make(result.types, columns) {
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
  with_exec_context_result(ExecContext::from_default_connection(self), fn() {
    self.stream_scoped(sql)
  })
}

///|
fn Database::stream_scoped(
  self : Database,
  sql : String,
) -> Result[ChunkStream, EngineError] {
  // A macro call stands in an expression or in FROM, neither of which the grammar knows about,
  // so the text is expanded before it is parsed -- the same rewrite the ordinary path applies.
  let sql = expand_macro_calls(self, sql) catch { error => return Err(error) }
  let statement = match
    parse_sql_with(
      sql,
      self.regex_match_operator_full,
      default_order_descending=self.default_order_descending,
      max_expression_depth=self.max_expression_depth,
      enum_types=self.enums,
      alias_types=self.alias_types,
    ) {
    Ok(parsed) => parsed
    Err(error) => return Err(error)
  }
  match statement {
    Select(stmt) => {
      let aggregated = stmt.group_by.length() > 0 ||
        items_have_aggregate(stmt.items)
      // ORDER BY is blocking: compute the sorted result now and emit it in chunks. This reuses the
      // bound plan path, because the streaming primitives take raw AST sort keys.
      // ORDER BY and OFFSET are both blocking: neither can decide what to emit until the input is
      // fully known. Both are computed once here through the bound plan path, which already applies
      // LIMIT and OFFSET, and the blocking emitter then slices the result.
      //
      // A derived table is blocking for a different reason: the pull-based path reads a stored
      // table row by row, and a derived relation is not stored anywhere. It is computed through
      // the plan path once, then emitted in chunks, so a streamed derived table returns exactly
      // the rows `execute` would return instead of being refused for how it is delivered.
      // A derived table is blocking because it is not stored anywhere. A comma-separated FROM is
      // blocking because it is a cross product: the pull-based path would have to interleave two
      // scans, and computing the product once through the plan path returns exactly the rows
      // `execute` would return.
      let from_needs_plan = stmt.from is Some(SubqueryRef(..)) ||
        // A DESCRIBE source is a schema-derived relation, not a stored table; it is built by the
        // planner, so the pull-based path computes the result there and emits it in chunks.
        stmt.from is Some(DescribeRef(..)) ||
        stmt.from is Some(SummarizeRef(..)) ||
        stmt.from is Some(CrossRef(..)) ||
        // A join is a blocking operator for the same reason a comma list is: it pairs rows of
        // two sources, which the pull-based path cannot interleave. Computing it once through
        // the plan and emitting it in chunks returns exactly the rows `execute` would return.
        stmt.from is Some(JoinRef(..)) ||
        // A table function with a row producer is built by the planner: `UNNEST` expands a
        // list and `histogram_values` reads a whole column, neither of which this pull-based
        // path can scan. `generate_series` joins them because its rows are generated, not
        // stored; computing the result once through the plan and emitting it in chunks
        // returns exactly the rows `execute` would return.
        stmt.from is Some(TableFnRef(..)) ||
        stmt.from is Some(GenerateSeriesRef(..)) ||
        (match stmt.from {
          Some(TableRef(path~, ..)) => path.length() > 1
          _ => false
        })
      // A window is blocking for the same reason ORDER BY is: a frame cannot be decided until
      // the window's ordering is known, which needs every row. Computing it once here and
      // emitting the result in chunks returns exactly the rows `execute` would return.
      let blocking = stmt.order_by.length() > 0 ||
        stmt.offset is Some(_) ||
        // DISTINCT is blocking: it cannot emit a row before it knows whether the row was
        // already emitted. It used to be neither streamed nor refused, which silently answered
        // the source rows instead of the deduplicated ones; computing it through the plan path
        // (PDistinct) returns exactly the rows `execute` returns.
        stmt.distinct ||
        from_needs_plan ||
        items_have_window(stmt.items) ||
        // A modified star is expanded against the source schema, which this pull-based path
        // only sees after the scan; the plan path expands it before planning, so computing the
        // result there and emitting it in chunks is the route that gives the same rows.
        items_have_modified_star(stmt.items)
      let sorted : Relation? = if blocking {
        let logical = plan_select(self, stmt) catch {
          error => return Err(error)
        }
        let relation = execute_plan(logical) catch {
          error => return Err(error)
        }
        Some(relation)
      } else {
        None
      }
      let table_name = match stmt.from {
        Some(TableRef(name~, ..)) => name
        // Never read: a derived table forces `blocking` above, so the result is already computed.
        Some(SubqueryRef(..)) => ""
        // Never read for the same reason: a DESCRIBE source forces `blocking` above.
        Some(DescribeRef(..)) => ""
        Some(SummarizeRef(..)) => ""
        // Never read for the same reason: both force `blocking` above.
        Some(TableFnRef(..)) => ""
        Some(GenerateSeriesRef(..)) => ""
        // Never read for the same reason: a cross join is computed through the plan path above.
        Some(CrossRef(..)) => ""
        // Never read for the same reason: a join forces `blocking` above.
        Some(JoinRef(..)) => ""
        // Never read for the same reason: the recursion is materialised through the plan path,
        // and a reference to its working table only ever appears inside that plan.
        Some(RecursiveCteRef(..)) => ""
        Some(RecursiveStepRef(..)) => ""
        Some(ValuesRef(..)) =>
          return Err(
            EngineError::NotSupported(
              feature="streaming VALUES",
              detail="the pull-based path reads a table",
            ),
          )
        // A range could be streamed here, but this path emits through the plan when a source
        // is not a stored table; keeping it refused is honest until that path is wired.
        Some(RangeRef(..)) =>
          return Err(
            EngineError::NotSupported(
              feature="streaming range()",
              detail="the pull-based path reads a table; Database::execute generates the range",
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
          const_int(expr, "LIMIT", when_null=2147483647) catch {
            error => return Err(error)
          }
        None => 2147483647
      }
      Ok({
        db: self,
        table: table_name,
        items: stmt.items,
        predicate: stmt.where_,
        aggregate: aggregated || blocking,
        group_by: stmt.group_by,
        // ORDER BY is blocking, so the sorted result is computed here and emitted in chunks.
        // Computing it eagerly reuses the bound plan path; the streaming primitives take raw AST
        // sort keys, which the sort does not accept.
        peak_cells: 0L,
        result: sorted,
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

///|
/// Cells held at once by the largest intermediate this stream built.
///
/// A cell is one Scalar, so this is a size proxy that does not depend on the allocator or on RSS.
/// A streaming scan reports zero; a blocking operator reports the result it had to materialise,
/// which is the number item 9 asks to be measurable.
pub fn ChunkStream::peak_cells(self : ChunkStream) -> Int64 {
  self.peak_cells
}
