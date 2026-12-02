///|
/// Default rows per chunk.
///
/// 2048 is DuckDB's standard vector size. It is a default, not an invariant: the
/// conformance suite varies the chunk size and requires identical results, which is
/// what makes it safe to retune later for a measured reason.
pub let engine_default_vector_size : Int32 = 2048

///|
/// Engine configuration.
pub(all) struct EngineConfig {
  /// Rows produced per chunk. Must be positive.
  vector_size : Int32
}

///|
pub fn EngineConfig::default() -> EngineConfig {
  { vector_size: engine_default_vector_size, }
}

///|
/// Validate the configuration, returning a reason when it is unusable.
pub fn EngineConfig::validate(self : EngineConfig) -> Result[Unit, String] {
  if self.vector_size <= 0 {
    Err("vector_size must be positive, got \{self.vector_size}")
  } else {
    Ok(())
  }
}

///|
/// A horizontal slice of a relation: one `Column` per output field.
///
/// Invariants: `types.length() == columns.length()`, every column's logical type equals
/// the declared type at the same index, and every column has exactly `row_count` rows.
pub(all) struct Chunk {
  /// Declared logical type of each output field.
  types : Array[LogicalType]
  /// Storage for each output field.
  columns : Array[Column]
  /// Rows in this chunk; zero for an empty result.
  row_count : Int32
}

///|
/// An empty chunk with no schema.
pub fn Chunk::empty() -> Chunk {
  { types: [], columns: [], row_count: 0, }
}

///|
/// Build a chunk from columns, deriving `row_count` and checking the invariants.
pub fn Chunk::make(
  types : Array[LogicalType],
  columns : Array[Column],
) -> Result[Chunk, String] {
  if types.length() != columns.length() {
    return Err(
      "chunk type count \{types.length()} does not match column count \{columns.length()}",
    )
  }
  let mut rows = -1
  for i = 0; i < columns.length(); i = i + 1 {
    let column = columns[i]
    if column.logical_type != types[i] {
      return Err(
        "column \{i} declares \{types[i].sql_name()} but stores \{column.logical_type.sql_name()}",
      )
    }
    // A slice is a view: the payload keeps its full length while `length` narrows the window,
    // so the payload must cover offset + length rather than equal it.
    if column.offset < 0 ||
      column.length < 0 ||
      column.offset + column.length > column.kind.row_count() {
      return Err(
        "column \{i} window \{column.offset}+\{column.length} exceeds payload length \{column.kind.row_count()}",
      )
    }
    if rows < 0 {
      rows = column.row_count()
    } else if rows != column.row_count() {
      return Err("column \{i} has \{column.row_count()} rows, expected \{rows}")
    }
  }
  Ok({ types, columns, row_count: if rows < 0 { 0 } else { rows }, })
}

///|
/// The value at (`row`, `column`), or `Scalar::Null` when out of range.
pub fn Chunk::value_at(self : Chunk, row : Int32, column : Int32) -> Scalar {
  if column < 0 || column >= self.columns.length() {
    return Scalar::Null
  }
  self.columns[column].value_at(row)
}

///|
/// Split a chunk into consecutive sub-chunks of at most `size` rows.
///
/// Used by the chunk-size-independence tests: re-slicing a chunk must not change any
/// observable value.
pub fn Chunk::reslice(self : Chunk, size : Int32) -> Array[Chunk] {
  let out : Array[Chunk] = []
  if size <= 0 || self.row_count == 0 {
    return out
  }
  let mut start = 0
  while start < self.row_count {
    let length = if start + size > self.row_count {
      self.row_count - start
    } else {
      size
    }
    out.push({
      types: self.types,
      columns: Array::makei(self.columns.length(), fn(i) {
        self.columns[i].slice(start, length)
      }),
      row_count: length,
    })
    start = start + length
  }
  out
}
