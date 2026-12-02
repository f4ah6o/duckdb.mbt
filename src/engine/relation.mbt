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
  /// Typed contiguous storage: one column per result column, each with its own validity
  /// bitmap. Rows are never materialised as `Scalar` arrays on the operator path.
  columns : Array[Column]
  row_count : Int32
}

///|
/// A relation with no columns and `row_count` rows. Used for `SELECT` without `FROM`.
pub fn Relation::unit(row_count : Int32) -> Relation {
  { names: [], types: [], columns: [], row_count, }
}

///|
/// A relation with no columns and no rows.
pub fn Relation::empty() -> Relation {
  { names: [], types: [], columns: [], row_count: 0, }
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
    TinyInt | UTinyInt | SmallInt | USmallInt | Integer | Date =>
      ColumnData::Int32(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Int(v) => v.to_int()
            Date(d) => d
            _ => 0
          }
        }),
      )
    BigInt | UInteger | Timestamp =>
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
    HugeInt | UHugeInt | UBigInt =>
      // UHUGEINT shares HUGEINT's 128-bit physical payload: the logical type distinguishes the
      // two ranges, exactly as Int32 stores TINYINT through INTEGER. No value is ever stored
      // outside its logical type's range, because every constructor is a range-checked cast or a
      // literal whose type was chosen from its value.
      ColumnData::HugeInt(
        Array::makei(n, fn(i) {
          match values[i] {
            HugeInt(h) => h
            UHugeInt(h) => h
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
    Bignum =>
      ColumnData::Bignum(
        Array::makei(n, fn(i) {
          match values[i] {
            Bignum(u) => u
            _ => @big.BigInt::from_int64(0L)
          }
        }),
      )
    Interval =>
      ColumnData::Interval(
        Array::makei(n, fn(i) {
          match values[i] {
            Interval(iv) => iv
            _ => Interval::zero()
          }
        }),
      )
    List(_) =>
      ColumnData::List(
        Array::makei(n, fn(i) {
          match values[i] {
            List(elements) => elements
            _ => []
          }
        }),
      )
    // A struct row is stored positional; the field names already live in the column's type, so
    // repeating them per row would be a second copy of the schema that could drift.
    Struct(_) =>
      ColumnData::Struct(Array::makei(n, fn(i) { values[i].struct_values() }))
    Null | Unknown => ColumnData::Bool(FixedArray::make(n, false))
  }
  Column::from_data_with_validity(logical_type, data, validity)
}

///|
/// A relation built from row-major scalars.
///
/// Row-major input survives only at the edges -- table load, `VALUES`, aggregate output --
/// where the values genuinely arrive as rows. Everything between operators is columnar, and
/// this is the single place that conversion is allowed to happen.
pub fn Relation::from_rows(
  names : Array[String],
  types : Array[LogicalType],
  rows : Array[Array[Scalar]],
) -> Relation {
  let n = rows.length()
  let columns : Array[Column] = []
  for c = 0; c < types.length(); c = c + 1 {
    let values : Array[Scalar] = Array::makei(n, fn(i) {
      if c < rows[i].length() {
        rows[i][c]
      } else {
        Scalar::Null
      }
    })
    columns.push(column_from_scalars(types[c], values))
  }
  { names, types, columns, row_count: n, }
}

///|
/// A relation built from column-major scalars, one array per column.
///
/// `VALUES` produces column-major data already (it has to unify each column's type), so this
/// avoids transposing twice.
pub fn Relation::from_columns(
  names : Array[String],
  types : Array[LogicalType],
  data : Array[Array[Scalar]],
) -> Relation {
  let columns : Array[Column] = []
  for c = 0; c < types.length(); c = c + 1 {
    let values = if c < data.length() { data[c] } else { [] }
    columns.push(column_from_scalars(types[c], values))
  }
  let row_count = if data.length() == 0 { 0 } else { data[0].length() }
  { names, types, columns, row_count, }
}
