///|
/// The column a table scan carries the row's identity in.
///
/// It is a REAL column of the scanned relation, so every operator -- filter, sort, slice, cross
/// join, window -- moves it together with its row without knowing what it is. That is the point:
/// the identity cannot drift away from the row it belongs to.
///
/// It is HIDDEN from `*`. The leading NUL cannot be written by SQL text, so no user column can
/// collide with it and no star expansion can select it by accident. Table scans append it; every
/// projection drops it, which is why it never reaches a result.
let hidden_rowid_column : String = "\u{0}rowid"

///|
/// Whether a source column is one of the engine's hidden columns.
fn is_hidden_column(name : String) -> Bool {
  name == hidden_rowid_column
}

///|
/// The index of the hidden row identity column in a scope, or None when the scope has no table to
/// take an identity from (a VALUES list, a derived table, a range).
///
/// MORE THAN ONE such column means an unqualified `rowid` covers two tables. DuckDB rejects that
/// as an ambiguous reference rather than picking a side, and so does this: answering one table's
/// identity where the query named neither would be a plausible wrong value. The marker is not
/// named in the message because the user never wrote it.
fn hidden_rowid_index(names : Array[String]) -> Int32? raise EngineError {
  let mut found : Int32? = None
  for i = 0; i < names.length(); i = i + 1 {
    if is_hidden_column(names[i]) {
      match found {
        None => found = Some(i)
        Some(_) =>
          raise EngineError::Binder(
            message="Ambiguous reference to column name \"rowid\"",
          )
      }
    }
  }
  found
}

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
/// The most rows a comma-separated FROM may produce.
///
/// `FROM a, b` is a CROSS JOIN, so its row count is the PRODUCT of its items'. This engine has no
/// streaming nested loop: both routes materialise the product. The bound is therefore a named
/// refusal rather than an allocation, exactly like `max_materialised_range_rows`.
///
/// The value is measured. The corpus's largest comma-FROM is
/// `range(1, 1001) r(n), range(0, 1001) k(k)` -- 1,001,000 rows, the constant-input
/// kurtosis/skewness loops -- so 1,100,000 is the smallest bound that decides those steps. On the
/// conformance run the raise from 1,000,000 costs +100% js wall time (about 9s to 18s) and a peak
/// RSS of about 556MB, while wasm-gc stays at 8.4s / about 524MB; the product itself is two typed
/// INT64 columns (16MB), so most of the peak is the aggregate state above it. A query beyond this
/// bound is still refused by name, and this is not a streaming nested loop.
let max_cross_join_rows : Int64 = 1100000L

///|
/// The row count a CROSS JOIN of sources with these row counts produces, or a refusal by name.
///
/// Computed in 64 bits: the product of two 32-bit counts is not representable in 32, and
/// wrapping here would let a huge join through the guard. The planner calls this BEFORE
/// materialising any item, so a product that is too large costs nothing.
fn cross_join_row_count(counts : Array[Int32]) -> Int32 raise EngineError {
  let mut total : Int64 = 1L
  for count in counts {
    total = total * count.to_int64()
    if total > max_cross_join_rows {
      raise EngineError::NotSupported(
        feature="cross join row count",
        detail="a comma-separated FROM produces " +
          total.to_string() +
          " rows, above this engine's bound of " +
          max_cross_join_rows.to_string() +
          "; every combination is materialised",
      )
    }
  }
  total.to_int()
}

///|
/// The CROSS JOIN of the given relations, in FROM order.
///
/// SQL's comma-separated FROM means `a CROSS JOIN b`: every combination of one row from each
/// item, with the columns concatenated in FROM order. A duplicated column name is kept twice, and
/// a reference to it is then AMBIGUOUS: DuckDB answers "Binder Error: Ambiguous reference to
/// column name", so the binder rejects it rather than picking a side. A qualified
/// reference is not represented in the schema at all, so `t1.i` cannot be silently read as
/// `t2.i` either.
///
/// Row order is the FROM-major order a nested loop produces: the LATER items vary fastest, which
/// is why index `i` takes row `(i / repeat_k) % n_k` of item `k`, where `repeat_k` is the product of
/// the row counts of the items after `k`.
fn cross_relations(relations : Array[Relation]) -> Relation raise EngineError {
  check_active_cancel()
  // `SELECT` without FROM is one empty row, so an empty list is that same relation.
  if relations.length() == 0 {
    return Relation::unit(1)
  }
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  for relation in relations {
    for name in relation.names {
      names.push(name)
    }
    for type_ in relation.types {
      types.push(type_)
    }
  }
  let count = cross_join_row_count(
    relations.map(fn(relation) { relation.row_count }),
  )
  if count == 0 {
    return {
      names,
      types,
      columns: types.map(fn(type_) { Column::nulls(type_, 0) }),
      row_count: 0,
    }
  }
  // `after[k]` is how many output rows one row of item k covers: the product of the row counts
  // of the items to its right. Built right to left so no step can overflow (the total already
  // fits an Int32, so every suffix product does too).
  let after : Array[Int64] = Array::make(relations.length(), 1L)
  let mut acc : Int64 = 1L
  let mut k = relations.length() - 1
  while k >= 0 {
    after[k] = acc
    acc = acc * relations[k].row_count.to_int64()
    k = k - 1
  }
  let columns : Array[Column] = []
  for index = 0; index < relations.length(); index = index + 1 {
    let relation = relations[index]
    let repeat = after[index]
    let rows = relation.row_count.to_int64()
    for c = 0; c < relation.columns.length(); c = c + 1 {
      let values : Array[Scalar] = Array::make(count, Scalar::Null)
      for i = 0; i < count; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let row = i.to_int64() / repeat % rows
        values[i] = relation.columns[c].value_at(row.to_int())
      }
      columns.push(column_from_scalars(relation.types[c], values))
    }
  }
  { names, types, columns, row_count: count, }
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
    // An ENUM stores the label INDEX; the label list is part of the logical type. As with every
    // other arm, a value of the wrong variant is stored as index 0 rather than relabelled.
    Enum(_) =>
      ColumnData::Int32(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Enum(index~, ..) => index.to_int()
            _ => 0
          }
        }),
      )
    BigInt
    | UInteger
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs
    | Time
    | TimeNs =>
      ColumnData::Int64(
        FixedArray::makei(n, fn(i) {
          match values[i] {
            Int(v) => v
            Timestamp(t) => t
            // A Temporal payload is accepted only when its unit matches the column's type;
            // a mismatched value is stored as zero rather than coerced, which is the same
            // contract every other arm keeps.
            Temporal(kind=value_kind, value=v, ..) =>
              match temporal_kind_of_type(logical_type) {
                Some(expected) => if value_kind == expected { v } else { 0L }
                None => 0L
              }
            _ => 0L
          }
        }),
      )
    TimeTz =>
      ColumnData::TimeTz(
        Array::makei(n, fn(i) {
          match values[i] {
            Temporal(kind=TimeTzMicros, value=v, offset=o) =>
              { time: v, offset: o, }
            _ => { time: 0L, offset: 0, }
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
    Bit =>
      // The BIT payload is its bit text; the logical type is the distinction (see
      // LogicalType::Bit). Anything but a text payload is stored as the one-bit zero rather than
      // guessed at, the same contract the other arms keep.
      ColumnData::Varchar(
        Array::makei(n, fn(i) {
          match values[i] {
            String(s) => s
            _ => "0"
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
    HugeInt | UHugeInt | UBigInt | Uuid =>
      // UHUGEINT shares HUGEINT's 128-bit physical payload: the logical type distinguishes the
      // two ranges, exactly as Int32 stores TINYINT through INTEGER. No value is ever stored
      // outside its logical type's range, because every constructor is a range-checked cast or a
      // literal whose type was chosen from its value.
      ColumnData::HugeInt(
        Array::makei(n, fn(i) {
          match values[i] {
            HugeInt(h) => h
            UHugeInt(h) => h
            Uuid(h) => h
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
    // An ARRAY shares the LIST payload: the declared type carries the fixed size, and the value
    // is the same ordered sequence.
    Array(_, _) =>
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
    // A TUPLE row is positional too, so it shares the STRUCT payload and stores the same
    // field-value arrays; the declared type is what says the fields have no names.
    Struct(_) | Tuple(_) =>
      ColumnData::Struct(Array::makei(n, fn(i) { values[i].struct_values() }))
    // A map row keeps its entry list in insertion order. A value whose variant is not a MAP is
    // stored as the empty map rather than relabelled, the same contract every other arm keeps.
    Map(_, _) =>
      ColumnData::Map(
        Array::makei(n, fn(i) {
          match values[i] {
            Map(entries) => entries
            _ => []
          }
        }),
      )
    // A VARIANT keeps each row's boxed value: its run-time type is part of the value, so there
    // is no per-column storage class to normalise it into.
    Geometry =>
      ColumnData::Blob(
        Array::makei(n, fn(i) {
          match values[i] {
            Blob(b) => b
            _ => Bytes::make(0, b'\x00')
          }
        }),
      )
    UnionType(_) => ColumnData::Variant(values)
    Variant => ColumnData::Variant(values)
    // A state is boxed per row like a VARIANT: its kind and fields are part of the value.
    AggregateState(..) =>
      ColumnData::AggregateState(
        Array::makei(n, fn(i) {
          match values[i] {
            AggregateState(..) as state => state
            _ => Scalar::Null
          }
        }),
      )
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
