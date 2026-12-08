///|
/// Append a typed chunk to an existing table without materializing scalar rows.
/// The column names and types must match the table in storage order. The current
/// implementation accepts BIGINT, VARCHAR, DOUBLE, and BOOLEAN. The database
/// owns a copy of the appended values and validity bits after this call.
pub fn Database::append_chunk(
  self : Database,
  table_name : String,
  names : Array[String],
  chunk : Chunk,
) -> Result[Int32, String] {
  guard self.find_table(table_name) is Some(table) else {
    return Err("table does not exist: " + table_name)
  }
  let width = table.columns.length()
  if names != table.columns ||
    chunk.types != table.types ||
    chunk.columns.length() != width ||
    width == 0 ||
    chunk.row_count < 0 {
    return Err("chunk schema differs from table " + table.name)
  }
  let added = chunk.row_count
  if added > 2147483584 - table.row_count() ||
    table.next_rowid > 9223372036854775807L - added.to_int64() {
    return Err("typed append exceeds table capacity")
  }
  for i in 0..<width {
    let column = chunk.columns[i]
    let payload_length = column.kind.row_count()
    if column.logical_type != table.types[i] ||
      column.length != added ||
      column.offset < 0 ||
      column.offset > payload_length ||
      added > payload_length - column.offset {
      return Err("invalid typed column window at " + names[i])
    }
    let validity = column.validity
    if validity.length != payload_length ||
      validity.words.length() != bitmap_word_count(payload_length) {
      return Err("invalid typed validity bitmap at " + names[i])
    }
    match (column.logical_type, column.kind) {
      (BigInt, Flat(ColumnData::Int64(_)))
      | (Varchar, Flat(ColumnData::Varchar(_)))
      | (Double, Flat(ColumnData::Double(_)))
      | (Boolean, Flat(ColumnData::Bool(_))) => ()
      _ => return Err("unsupported typed column storage at " + names[i])
    }
  }
  if added == 0 {
    return Ok(0)
  }

  // Validate the entire chunk before touching pending rows or consuming row IDs.
  table.flush()
  let stored = match table.typed {
    Some(columns) => columns
    None => table.types.map(ty => Column::nulls(ty, 0))
  }
  let grown = Array::makei(width, i => {
    append_flat_column(stored[i], chunk.columns[i])
  })
  table.typed = Some(grown)
  for i in 0..<added {
    table.rowids.push(table.next_rowid + i.to_int64())
  }
  table.next_rowid += added.to_int64()
  self.commit_version = self.commit_version + 1L
  table.version = self.commit_version
  Ok(added)
}

///|
fn append_flat_column(existing : Column, incoming : Column) -> Column {
  let split = existing.length
  let length = split + incoming.length
  let validity = ValidityBitmap::new(length, false)
  for i in 0..<split {
    validity.set(i, existing.validity.is_valid(existing.offset + i))
  }
  for i in 0..<incoming.length {
    validity.set(split + i, incoming.validity.is_valid(incoming.offset + i))
  }
  let data = match (existing.kind, incoming.kind) {
    (Flat(ColumnData::Int64(a)), Flat(ColumnData::Int64(b))) =>
      ColumnData::Int64(append_fixed(a, b, existing, incoming))
    (Flat(ColumnData::Double(a)), Flat(ColumnData::Double(b))) =>
      ColumnData::Double(append_fixed(a, b, existing, incoming))
    (Flat(ColumnData::Bool(a)), Flat(ColumnData::Bool(b))) =>
      ColumnData::Bool(append_fixed(a, b, existing, incoming))
    (Flat(ColumnData::Varchar(a)), Flat(ColumnData::Varchar(b))) =>
      ColumnData::Varchar(
        Array::makei(length, i => {
          if i < split {
            a[existing.offset + i]
          } else {
            b[incoming.offset + i - split]
          }
        }),
      )
    _ => abort("append_chunk storage did not match table type")
  }
  Column::from_data_with_validity(existing.logical_type, data, validity)
}

///|
fn[T] append_fixed(
  existing : FixedArray[T],
  incoming : FixedArray[T],
  old : Column,
  added : Column,
) -> FixedArray[T] {
  FixedArray::makei(old.length + added.length, i => {
    if i < old.length {
      existing[old.offset + i]
    } else {
      incoming[added.offset + i - old.length]
    }
  })
}

///|
/// Discard the first `count` stored rows in insertion order. The surviving rows
/// keep their row IDs, and a subsequent append keeps allocating new identities.
pub fn Database::discard_table_prefix(
  self : Database,
  table_name : String,
  count : Int32,
) -> Result[Unit, String] {
  guard self.find_table(table_name) is Some(table) else {
    return Err("table does not exist: " + table_name)
  }
  let rows = table.row_count()
  if count < 0 || count > rows {
    return Err("invalid prefix count for " + table_name)
  }
  if count == 0 {
    return Ok(())
  }
  table.flush()
  if table.typed is Some(columns) {
    table.typed = Some(
      columns.map(column => {
        if count == rows {
          Column::nulls(column.logical_type, 0)
        } else {
          column.slice(count, rows - count)
        }
      }),
    )
  }
  table.rowids = table.rowids[count:].to_owned()
  self.commit_version = self.commit_version + 1L
  table.version = self.commit_version
  Ok(())
}
