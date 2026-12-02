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
test "column: slice copies rather than aliases" {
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
/// Appending to a column must preserve the existing window and place the new values after it.
///
/// This is what lets a table keep typed storage as authoritative instead of recording rows that
/// have to be converted again on every read.
test "column: append extends a windowed column" {
  let data = ColumnData::Int32([1, 2, 3, 4])
  let column = Column::from_data(LogicalType::Integer, data)
  // Start from a view so the append has to respect an existing offset.
  let window = column.slice(1, 2)
  let grown = window.append([Scalar::Int(9L), Scalar::Null])
  inspect(grown.row_count(), content="4")
  inspect(grown.value_at(0).to_canonical_string(), content="2")
  inspect(grown.value_at(1).to_canonical_string(), content="3")
  inspect(grown.value_at(2).to_canonical_string(), content="9")
  inspect(grown.value_at(3).is_null(), content="true")
  // The source window is untouched.
  inspect(window.row_count(), content="2")
  inspect(window.value_at(0).to_canonical_string(), content="2")
}

///|
/// Appending keeps NULLs where they were, including the ones carried from the window.
test "column: append keeps earlier nulls" {
  let validity = ValidityBitmap::all_valid(3)
  validity.set(1, false)
  let column = Column::from_data_with_validity(
    LogicalType::Integer,
    ColumnData::Int32([5, 6, 7]),
    validity,
  )
  let grown = column.append([Scalar::Int(8L)])
  inspect(grown.value_at(0).to_canonical_string(), content="5")
  inspect(grown.value_at(1).is_null(), content="true")
  inspect(grown.value_at(2).to_canonical_string(), content="7")
  inspect(grown.value_at(3).to_canonical_string(), content="8")
}
