///|
/// A fully materialized intermediate relation: names, types, and one scalar array per
/// column.
///
/// P1 materializes at operator boundaries because every supported operator is
/// cardinality-preserving or cardinality-reducing over a bounded input, and because a
/// streaming pipeline is only worth its complexity once a measurement justifies it. The
/// chunk boundaries are still real: results are emitted as 2048-row `Chunk`s and the
/// chunk-size-independence tests hold the operators to that.
pub(all) struct Relation {
  names : Array[String]
  types : Array[LogicalType]
  data : Array[Array[Scalar]]
  row_count : Int32
}

///|
/// A relation with no columns and `row_count` rows. Used for `SELECT` without `FROM`.
pub fn Relation::unit(row_count : Int32) -> Relation {
  { names: [], types: [], data: [], row_count, }
}

///|
/// A relation with no columns and no rows.
pub fn Relation::empty() -> Relation {
  { names: [], types: [], data: [], row_count: 0, }
}

///|
/// Case-insensitive column lookup. Returns the leftmost match, matching SQL's rule for
/// unqualified references in a single-table scope.
fn Relation::find_column(self : Relation, name : String) -> Int32? {
  let target = name.to_lower()
  for i = 0; i < self.names.length(); i = i + 1 {
    if self.names[i].to_lower() == target {
      return Some(i)
    }
  }
  None
}

///|
/// Build a typed column from one scalar array, marking NULL entries in the bitmap.
pub fn column_from_scalars(
  logical_type : LogicalType,
  values : Array[Scalar],
) -> Column {
  let n = values.length()
  let validity = ValidityBitmap::new(n, true)
  for i = 0; i < n; i = i + 1 {
    if values[i].is_null() {
      validity.set(i, false)
    }
  }
  let data = match logical_type {
    Boolean =>
      ColumnData::Bool(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Bool(b) => b
            _ => false
          }
        }),
      )
    TinyInt | SmallInt | Integer | Date =>
      ColumnData::Int32(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Int(v) => v.to_int()
            Date(d) => d
            _ => 0
          }
        }),
      )
    BigInt | Timestamp =>
      ColumnData::Int64(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Int(v) => v
            Timestamp(t) => t
            _ => 0L
          }
        }),
      )
    Float =>
      ColumnData::Float(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Float(f) => f
            _ => 0.0F
          }
        }),
      )
    Double =>
      ColumnData::Double(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Double(d) => d
            _ => 0.0
          }
        }),
      )
    Varchar =>
      ColumnData::Varchar(
        Array::makei(n, fn(i) {
          match values[i] {
            String(s) => s
            _ => ""
          }
        }),
      )
    Blob =>
      ColumnData::Blob(
        Array::makei(n, fn(i) {
          match values[i] {
            Blob(b) => b
            _ => Bytes::make(0, b'\x00')
          }
        }),
      )
    HugeInt =>
      ColumnData::HugeInt(
        Array::makei(n, fn(i) {
          match values[i] {
            HugeInt(h) => h
            Int(v) => @big.BigInt::from_int64(v)
            _ => @big.BigInt::from_int64(0L)
          }
        }),
      )
    Decimal(_, _) =>
      ColumnData::Decimal(
        Array::makei(n, fn(i) {
          match values[i] {
            Decimal(u, _) => u
            _ => @big.BigInt::from_int64(0L)
          }
        }),
      )
    Null | Unknown => ColumnData::Bool(FixedArray::make(n, false))
  }
  Column::from_data_with_validity(logical_type, data, validity)
}
