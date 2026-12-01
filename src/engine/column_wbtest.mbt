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
