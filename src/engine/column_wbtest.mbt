///|
test "column: NULL is distinct from empty string and zero" {
  let validity = ValidityBitmap::all_valid(3)
  validity.set(1, false)
  let strings = ColumnData::Varchar(["", "x", "y"])
  let column = Column::from_data_with_validity(
    LogicalType::Varchar,
    strings,
    validity,
  )
  // Row 0 is the empty string, not NULL; row 1 is NULL, not the text 'x'.
  inspect(column.value_at(0) is String(_), content="true")
  inspect(column.value_at(1) is Null, content="true")
  inspect(column.value_at(2) is String(_), content="true")
  let int_data = ColumnData::Int32([0, 0, 0])
  let int_validity = ValidityBitmap::all_valid(3)
  int_validity.set(0, false)
  let ints = Column::from_data_with_validity(
    LogicalType::Integer,
    int_data,
    int_validity,
  )
  inspect(ints.value_at(0) is Null, content="true")
  inspect(ints.value_at(1).to_canonical_string(), content="0")
}

///|
test "column: nulls constructor marks every row invalid" {
  let column = Column::nulls(LogicalType::BigInt, 4)
  inspect(column.row_count(), content="4")
  inspect(column.validity.count_nulls(), content="4")
  inspect(column.value_at(3) is Null, content="true")
}

///|
test "column: slice preserves values across the boundary" {
  let data = ColumnData::Int64([1L, 2L, 3L, 4L])
  let column = Column::from_data(LogicalType::BigInt, data)
  let sliced = column.slice(1, 2)
  inspect(sliced.row_count(), content="2")
  inspect(sliced.value_at(0).to_canonical_string(), content="2")
  inspect(sliced.value_at(1).to_canonical_string(), content="3")
}

///|
test "column: date and timestamp keep their logical identity" {
  let dates = Column::from_data(LogicalType::Date, ColumnData::Int32([19785]))
  inspect(dates.value_at(0) is Date(_), content="true")
  let ts = Column::from_data(
    LogicalType::Timestamp,
    ColumnData::Int64([1717418096789000L]),
  )
  inspect(ts.value_at(0) is Timestamp(_), content="true")
}
///|
/// Slice boundaries must preserve values, including the edges of the valid range.
///
/// These assertions do not care whether a slice copies or aliases: they hold for both, which is
/// what makes them useful before the typed-columnar migration rather than after it. A view with a
/// wrong offset still reports the right row count, so the values at the first and last index are
/// what actually distinguishes a correct slice from a shifted one.
test "column: slice edges keep their values" {
  let data = ColumnData::Int32([10, 20, 30, 40, 50])
  let column = Column::from_data(LogicalType::Integer, data)
  // Empty slice at the end must not read past the payload.
  inspect(column.slice(5, 0).row_count(), content="0")
  // Single row at the last index.
  inspect(column.slice(4, 1).value_at(0).to_canonical_string(), content="50")
  // Middle window: first and last indices are the ones a wrong offset corrupts.
  let middle = column.slice(1, 3)
  inspect(middle.value_at(0).to_canonical_string(), content="20")
  inspect(middle.value_at(2).to_canonical_string(), content="40")
  // A slice of a slice keeps the same values.
  let nested = middle.slice(1, 1)
  inspect(nested.value_at(0).to_canonical_string(), content="30")
  inspect(nested.row_count(), content="1")
}

///|
/// A slice must keep NULLs attached to their rows, not to their positions.
///
/// Validity is the part a view is most likely to get wrong: the bitmap stays sized to the payload,
/// so a slice has to shift it by the same offset as the values.
test "column: slice keeps validity aligned with values" {
  let data = ColumnData::Int32([1, 2, 3, 4])
  let validity = ValidityBitmap::all_valid(4)
  validity.set(1, false)
  validity.set(3, false)
  let column = Column::from_data_with_validity(
    LogicalType::Integer,
    data,
    validity,
  )
  let window = column.slice(1, 2)
  inspect(window.row_count(), content="2")
  inspect(window.value_at(0).is_null(), content="true")
  inspect(window.value_at(1).to_canonical_string(), content="3")
}