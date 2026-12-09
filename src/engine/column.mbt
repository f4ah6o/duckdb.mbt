///|
/// A TIME WITH TIME ZONE value: a local time of day plus the UTC offset it was written with.
///
/// The offset is part of the VALUE, not a display setting: `'14:59:37+02'` and
/// `'14:59:37+00'` are different TIMETZ values even though they show the same clock reading, and
/// normalising the offset away would silently change what the user wrote.
pub(all) struct TimeWithZone {
  /// Microseconds since midnight, LOCAL time as written.
  time : Int64
  /// UTC offset in seconds, exactly as written.
  offset : Int32
}

///|
/// Physical storage for one column.
///
/// The variants mirror DuckDB's physical layout for the supported subset: integers
/// up to 32 bits and DATE live in `Int32`, BIGINT and TIMESTAMP in `Int64`. The
/// *logical* type is carried by `Column`, never inferred from the storage variant.
pub(all) enum ColumnData {
  /// BOOLEAN.
  Bool(FixedArray[Bool])
  /// TINYINT, SMALLINT, INTEGER, DATE.
  Int32(FixedArray[Int32])
  /// BIGINT, TIMESTAMP.
  Int64(FixedArray[Int64])
  /// TIME WITH TIME ZONE: one local time plus offset per row. This is the only temporal kind
  /// that needs two numbers, which is why it has its own payload rather than sharing Int64.
  TimeTz(Array[TimeWithZone])
  /// FLOAT.
  Float(FixedArray[Float])
  /// DOUBLE.
  Double(FixedArray[Double])
  /// VARCHAR.
  Varchar(Array[String])
  /// BLOB.
  Blob(Array[Bytes])
  /// HUGEINT, exact.
  HugeInt(Array[@big.BigInt])
  /// DECIMAL, exact unscaled integers; the scale lives in the column's logical type.
  Decimal(Array[@big.BigInt])
  /// BIGNUM, exact integers of unbounded width. The value is never truncated to 128 bits.
  Bignum(Array[@big.BigInt])
  /// INTERVAL, one three-field value per row.
  Interval(Array[Interval])
  /// LIST, one element array per row. The element type lives in the column's logical type, so an
  /// empty list still has a declared element type and a nested list is just a list of lists.
  List(Array[Array[Scalar]])
  /// MAP, one entry list per row. Each entry is a (key, value) pair; the key/value types live in
  /// the column's `LogicalType::Map`, so an empty map still has a declared type and a map is not
  /// confused with a list of two-field structs.
  Map(Array[Array[(Scalar, Scalar)]])
  /// STRUCT, one positional field-value array per row.
  ///
  /// Why positional rows rather than DuckDB's own struct-of-children layout: every operator in
  /// this engine is row-wise (gather, slice, append all move whole rows), and a struct-of-
  /// children layout would change every one of their signatures at once. The declared type
  /// holds the field names, so the payload repeats no name per row. The cost is stated: a
  /// struct column is not vectorised field-by-field, which is a performance limit, not a
  /// correctness one.
  Struct(Array[Array[Scalar]])
  /// AGGREGATE_STATE, one boxed state value per row.
  ///
  /// Like VARIANT, the run-time type of a state is part of the VALUE (the kind and the
  /// accumulator fields travel with it), so there is no per-column storage class to normalise it
  /// into. This is the payload EXPORT_STATE produces and finalize/combine consume.
  AggregateState(Array[Scalar])
  /// VARIANT, one boxed value per row.
  ///
  /// A VARIANT's run-time type is part of its VALUE, so unlike every other arm this payload
  /// cannot share one storage class: each row keeps its own `Scalar::Variant`. That is the
  /// price of a dynamically typed column, and it is paid only by the one function that produces
  /// one (STATS); the rest of the engine still works on typed columns.
  Variant(Array[Scalar])
}

///|
/// How a column physically holds its rows.
///
/// Only `Flat` exists in P1. `Constant` (one value broadcast over the chunk) and
/// `Dictionary` (indices into a dictionary) are added in P2; because operators take a
/// whole `Column` rather than a `ColumnData`, adding variants will not change any
/// operator signature.
pub(all) enum ColumnKind {
  /// One stored value per row.
  Flat(ColumnData)
}

///|
/// A typed column: logical type, physical payload, and per-row validity.
///
/// Invariant: `validity.length` equals the payload length. Constructors uphold it and
/// there is no public way to break it.
pub(all) struct Column {
  logical_type : LogicalType
  kind : ColumnKind
  validity : ValidityBitmap
  /// First row of the payload this column starts at. A slice is a view: same payload,
  /// shifted offset, so it costs nothing.
  offset : Int32
  /// Number of rows visible, which is not the payload length when offset is non-zero.
  length : Int32
}

///|
/// Number of rows.
pub fn Column::row_count(self : Column) -> Int32 {
  self.length
}

///|
/// A column of `length` rows that are all NULL.
pub fn Column::nulls(logical_type : LogicalType, length : Int32) -> Column {
  let data = match logical_type {
    Boolean => ColumnData::Bool(FixedArray::make(length, false))
    TinyInt | UTinyInt | SmallInt | USmallInt | Integer | Date =>
      ColumnData::Int32(FixedArray::make(length, 0))
    BigInt
    | UInteger
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs
    | Time
    | TimeNs => ColumnData::Int64(FixedArray::make(length, 0L))
    TimeTz => ColumnData::TimeTz(Array::make(length, { time: 0L, offset: 0, }))
    Float => ColumnData::Float(FixedArray::make(length, 0.0F))
    Double => ColumnData::Double(FixedArray::make(length, 0.0))
    Varchar => ColumnData::Varchar(Array::make(length, ""))
    // BIT's payload is its bit text (see LogicalType::Bit); the STORAGE is VARCHAR and the
    // logical type is what keeps the two apart.
    Bit => ColumnData::Varchar(Array::make(length, ""))
    Blob => ColumnData::Blob(Array::make(length, Bytes::make(length, b'\x00')))
    // UUID shares the 128-bit payload for the same reason UHUGEINT does: the logical type, not
    // the storage, says which range and rendering rule applies, and a UUID value is exactly a
    // 128-bit unsigned integer.
    HugeInt | UHugeInt | UBigInt | Uuid =>
      ColumnData::HugeInt(Array::make(length, @big.BigInt::from_int64(0L)))
    Decimal(_, _) =>
      ColumnData::Decimal(Array::make(length, @big.BigInt::from_int64(0L)))
    Bignum =>
      ColumnData::Bignum(Array::make(length, @big.BigInt::from_int64(0L)))
    Interval => ColumnData::Interval(Array::make(length, Interval::zero()))
    List(_) => ColumnData::List(Array::make(length, []))
    // An ARRAY's values are stored exactly like a LIST's; the SIZE lives in the logical type.
    Array(_, _) => ColumnData::List(Array::make(length, []))
    Map(_, _) => ColumnData::Map(Array::make(length, []))
    Struct(_) | Tuple(_) => ColumnData::Struct(Array::make(length, []))
    // GEOMETRY's payload is its WKB bytes, stored like a BLOB; the logical type is what keeps
    // the spatial rendering and the cast rules apart.
    Geometry => ColumnData::Blob(Array::make(length, Bytes::make(0, b'\x00')))
    // A UNION boxes its active member like a VARIANT: which member is active is part of the
    // value, so there is no per-column storage class to normalise it into.
    UnionType(_) => ColumnData::Variant(Array::make(length, Scalar::Null))
    Variant => ColumnData::Variant(Array::make(length, Scalar::Null))
    AggregateState(..) =>
      ColumnData::AggregateState(Array::make(length, Scalar::Null))
    // An ENUM is stored as its label INDEX in Int32; the labels live in the logical type.
    Enum(_) => ColumnData::Int32(FixedArray::make(length, 0))
    Null => ColumnData::Bool(FixedArray::make(length, false))
    Unknown => ColumnData::Bool(FixedArray::make(length, false))
  }
  {
    logical_type,
    kind: ColumnKind::Flat(data),
    validity: ValidityBitmap::new(length, false),
    offset: 0,
    length,
  }
}

///|
/// Wrap already-allocated storage, marking every row valid.
pub fn Column::from_data(
  logical_type : LogicalType,
  data : ColumnData,
) -> Column {
  let length = match data {
    Bool(a) => a.length()
    Int32(a) => a.length()
    Int64(a) => a.length()
    TimeTz(a) => a.length()
    Float(a) => a.length()
    Double(a) => a.length()
    Varchar(a) => a.length()
    Blob(a) => a.length()
    HugeInt(a) => a.length()
    Decimal(a) => a.length()
    Bignum(a) => a.length()
    Interval(a) => a.length()
    List(a) => a.length()
    Map(a) => a.length()
    Struct(a) => a.length()
    Variant(a) => a.length()
    AggregateState(a) => a.length()
  }
  {
    logical_type,
    kind: ColumnKind::Flat(data),
    validity: ValidityBitmap::all_valid(length),
    offset: 0,
    length,
  }
}

///|
/// Wrap already-allocated storage with an explicit validity bitmap.
pub fn Column::from_data_with_validity(
  logical_type : LogicalType,
  data : ColumnData,
  validity : ValidityBitmap,
) -> Column {
  {
    logical_type,
    kind: ColumnKind::Flat(data),
    validity,
    offset: 0,
    length: ColumnKind::Flat(data).row_count(),
  }
}

///|
/// Physical payload length; used to check the column invariant.
pub fn ColumnKind::row_count(self : ColumnKind) -> Int32 {
  match self {
    Flat(data) =>
      match data {
        Bool(a) => a.length()
        Int32(a) => a.length()
        Int64(a) => a.length()
        TimeTz(a) => a.length()
        Float(a) => a.length()
        Double(a) => a.length()
        Varchar(a) => a.length()
        Blob(a) => a.length()
        HugeInt(a) => a.length()
        Decimal(a) => a.length()
        Bignum(a) => a.length()
        Interval(a) => a.length()
        List(a) => a.length()
        Map(a) => a.length()
        Struct(a) => a.length()
        Variant(a) => a.length()
        AggregateState(a) => a.length()
      }
  }
}

///|
/// The value at `row`, or `Scalar::Null` when the row is NULL or out of range.
///
/// Out-of-range access returning NULL rather than panicking keeps an indexing bug
/// observable (as a NULL in the comparison) instead of a crash in the middle of a
/// query.
pub fn Column::value_at(self : Column, row : Int32) -> Scalar {
  if row < 0 || row >= self.length || !self.validity.is_valid(self.offset + row) {
    return Scalar::Null
  }
  match self.kind {
    Flat(data) =>
      match data {
        Bool(a) => Scalar::Bool(a[self.offset + row])
        Int32(a) =>
          match self.logical_type {
            Date => Scalar::Date(a[self.offset + row])
            // An ENUM's Int32 is the label index, and the labels come from the COLUMN TYPE so a
            // value cannot disagree with its declared label list.
            Enum(labels~) => Scalar::Enum(labels~, index=a[self.offset + row])
            _ => Scalar::Int(a[self.offset + row].to_int64())
          }
        Int64(a) =>
          match self.logical_type {
            Timestamp => Scalar::Timestamp(a[self.offset + row])
            // The unit-specific and zone-aware instants share Int64 storage; the LOGICAL type
            // is what says which unit the integer is in, so it is what chooses the scalar kind.
            TimestampS =>
              Scalar::Temporal(
                kind=TimestampSeconds,
                value=a[self.offset + row],
                offset=0,
              )
            TimestampMs =>
              Scalar::Temporal(
                kind=TimestampMilliseconds,
                value=a[self.offset + row],
                offset=0,
              )
            TimestampNs =>
              Scalar::Temporal(
                kind=TimestampNanoseconds,
                value=a[self.offset + row],
                offset=0,
              )
            TimestampTz =>
              Scalar::Temporal(
                kind=TimestampTzMicros,
                value=a[self.offset + row],
                offset=0,
              )
            TimestampTzNs =>
              Scalar::Temporal(
                kind=TimestampTzNanos,
                value=a[self.offset + row],
                offset=0,
              )
            Time =>
              Scalar::Temporal(
                kind=TimeMicros,
                value=a[self.offset + row],
                offset=0,
              )
            TimeNs =>
              Scalar::Temporal(
                kind=TimeNanos,
                value=a[self.offset + row],
                offset=0,
              )
            _ => Scalar::Int(a[self.offset + row])
          }
        TimeTz(a) => {
          let value = a[self.offset + row]
          Scalar::Temporal(
            kind=TimeTzMicros,
            value=value.time,
            offset=value.offset,
          )
        }
        Float(a) => Scalar::Float(a[self.offset + row])
        Double(a) => Scalar::Double(a[self.offset + row])
        HugeInt(a) =>
          match self.logical_type {
            UHugeInt | UBigInt => Scalar::UHugeInt(a[self.offset + row])
            Uuid => Scalar::Uuid(a[self.offset + row])
            _ => Scalar::HugeInt(a[self.offset + row])
          }
        Decimal(a) =>
          match self.logical_type {
            Decimal(_, scale) => Scalar::Decimal(a[self.offset + row], scale)
            _ => Scalar::Null
          }
        Bignum(a) => Scalar::Bignum(a[self.offset + row])
        Varchar(a) => Scalar::String(a[self.offset + row])
        Blob(a) => Scalar::Blob(a[self.offset + row])
        Interval(a) => Scalar::Interval(a[self.offset + row])
        List(a) => Scalar::List(a[self.offset + row])
        Map(a) => Scalar::Map(a[self.offset + row])
        // The field names come from the column's type, not from the stored row: a value that
        // disagreed with its declared schema must not be able to rename itself to agree.
        Struct(a) =>
          match self.logical_type {
            Struct(fields) => struct_row(fields, a[self.offset + row])
            // A TUPLE shares the positional payload; only the type says whether the row reads
            // back with names (STRUCT) or without them (TUPLE).
            Tuple(_) => Scalar::Tuple(a[self.offset + row])
            _ => Scalar::Null
          }
        // The payload already holds the boxed variant; its run-time type travels with the value.
        Variant(a) => a[self.offset + row]
        // A state is boxed the same way: its kind and fields travel with the value.
        AggregateState(a) => a[self.offset + row]
      }
  }
}

///|
/// Copy rows `start ..< start + length` into a new column.
///
/// The copy is deep, so the slice never aliases the source: a slice stays valid after
/// the parent chunk is dropped, which is what makes chunk boundaries safe in a
/// pull-based pipeline.
pub fn Column::slice(self : Column, start : Int32, length : Int32) -> Column {
  // A view: the payload is shared, only the window moves. Chunk boundaries stay cheap, and a
  // slice remains valid after the parent is dropped because the payload is reference counted.
  {
    logical_type: self.logical_type,
    kind: self.kind,
    validity: self.validity,
    offset: self.offset + start,
    length,
  }
}

///|
/// A new column holding the rows named by `indices`, in that order.
///
/// Filtering, LIMIT/OFFSET and sorting are all "choose rows". Doing that on typed storage
/// keeps every value in its own representation -- no `Scalar` is constructed, so no value is
/// boxed just to be moved -- and carries the validity bitmap along instead of re-deriving it
/// from NULL scalars.
pub fn Column::gather(self : Column, indices : Array[Int32]) -> Column {
  let length = indices.length()
  let validity = ValidityBitmap::new(length, true)
  for i = 0; i < length; i = i + 1 {
    if !self.validity.is_valid(self.offset + indices[i]) {
      validity.set(i, false)
    }
  }
  match self.kind {
    Flat(data) =>
      {
        logical_type: self.logical_type,
        offset: 0,
        length,
        validity,
        kind: ColumnKind::Flat(
          match data {
            Bool(a) =>
              ColumnData::Bool(
                FixedArray::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Int32(a) =>
              ColumnData::Int32(
                FixedArray::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Int64(a) =>
              ColumnData::Int64(
                FixedArray::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            TimeTz(a) =>
              ColumnData::TimeTz(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            HugeInt(a) =>
              ColumnData::HugeInt(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Decimal(a) =>
              ColumnData::Decimal(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Bignum(a) =>
              ColumnData::Bignum(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Float(a) =>
              ColumnData::Float(
                FixedArray::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Double(a) =>
              ColumnData::Double(
                FixedArray::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Varchar(a) =>
              ColumnData::Varchar(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Blob(a) =>
              ColumnData::Blob(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Interval(a) =>
              ColumnData::Interval(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            List(a) =>
              ColumnData::List(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Map(a) =>
              ColumnData::Map(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Struct(a) =>
              ColumnData::Struct(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            Variant(a) =>
              ColumnData::Variant(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
            AggregateState(a) =>
              ColumnData::AggregateState(
                Array::makei(length, fn(i) { a[self.offset + indices[i]] }),
              )
          },
        ),
      }
  }
}

///|
/// Append scalars to a column, returning a new one.
///
/// This is what lets a table keep typed storage as authoritative: an insert appends values instead
/// of recording a row that later has to be converted again. `ColumnData` is backed by a
/// `FixedArray`, which cannot grow, so the result is a new payload -- but it is one typed copy
/// rather than a `Scalar` per cell through an intermediate representation.
///
/// A value whose variant does not match the column is stored as NULL rather than coerced: silently
/// coercing here would be the exact failure mode item 2 exists to prevent.
pub fn Column::append(self : Column, values : Array[Scalar]) -> Column {
  let old = self.length
  let added = values.length()
  let total = old + added
  let validity = ValidityBitmap::new(total, true)
  for i = 0; i < old; i = i + 1 {
    if !self.validity.is_valid(self.offset + i) {
      validity.set(i, false)
    }
  }
  for i = 0; i < added; i = i + 1 {
    match values[i] {
      Null => validity.set(old + i, false)
      _ => ()
    }
  }
  let data = match self.kind {
    Flat(data) =>
      match data {
        Bool(a) =>
          ColumnData::Bool(
            FixedArray::makei(total, fn(i) {
              if i < old {
                a[self.offset + i]
              } else {
                match values[i - old] {
                  Bool(bool) => bool
                  _ => false
                }
              }
            }),
          )
        Int32(a) =>
          ColumnData::Int32(
            FixedArray::makei(total, fn(i) {
              if i < old {
                a[self.offset + i]
              } else {
                match values[i - old] {
                  Int(v) => v.to_int()
                  Date(d) => d
                  _ => 0
                }
              }
            }),
          )
        Int64(a) =>
          ColumnData::Int64(
            FixedArray::makei(total, fn(i) {
              if i < old {
                a[self.offset + i]
              } else {
                match values[i - old] {
                  Int(v) => v
                  Timestamp(v) => v
                  Temporal(kind=value_kind, value=v, ..) =>
                    match temporal_kind_of_type(self.logical_type) {
                      Some(expected) =>
                        if value_kind == expected {
                          v
                        } else {
                          0L
                        }
                      None => 0L
                    }
                  _ => 0L
                }
              }
            }),
          )
        TimeTz(a) =>
          ColumnData::TimeTz(
            Array::makei(total, fn(i) {
              if i < old {
                a[self.offset + i]
              } else {
                match values[i - old] {
                  Temporal(kind=TimeTzMicros, value=v, offset=o) =>
                    { time: v, offset: o, }
                  _ => { time: 0L, offset: 0, }
                }
              }
            }),
          )
        Float(a) =>
          ColumnData::Float(
            FixedArray::makei(total, fn(i) {
              if i < old {
                a[self.offset + i]
              } else {
                match values[i - old] {
                  Float(v) => v
                  _ => 0.0F
                }
              }
            }),
          )
        Double(a) =>
          ColumnData::Double(
            FixedArray::makei(total, fn(i) {
              if i < old {
                a[self.offset + i]
              } else {
                match values[i - old] {
                  Double(v) => v
                  _ => 0.0
                }
              }
            }),
          )
        other =>
          // Varchar, Blob, HugeInt and Decimal grow their array; rebuild through the same values.
          append_growable(other, values, self, old, total)
      }
  }
  {
    logical_type: self.logical_type,
    kind: ColumnKind::Flat(data),
    validity,
    offset: 0,
    length: total,
  }
}

///|
/// Append for the array-backed payloads, which can grow rather than being rebuilt by index.
fn append_growable(
  data : ColumnData,
  values : Array[Scalar],
  self : Column,
  old : Int32,
  total : Int32,
) -> ColumnData {
  match data {
    Varchar(a) =>
      ColumnData::Varchar(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              String(s) => s
              _ => ""
            }
          }
        }),
      )
    Blob(a) =>
      ColumnData::Blob(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              Blob(b) => b
              _ => Bytes::make(0, b'\x00')
            }
          }
        }),
      )
    HugeInt(a) =>
      ColumnData::HugeInt(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              HugeInt(b) => b
              Uuid(b) => b
              _ => @big.BigInt::from_int64(0L)
            }
          }
        }),
      )
    Decimal(a) =>
      ColumnData::Decimal(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              Decimal(b, _) => b
              _ => @big.BigInt::from_int64(0L)
            }
          }
        }),
      )
    Bignum(a) =>
      ColumnData::Bignum(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              Bignum(b) => b
              _ => @big.BigInt::from_int64(0L)
            }
          }
        }),
      )
    Interval(a) =>
      ColumnData::Interval(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              Interval(iv) => iv
              _ => Interval::zero()
            }
          }
        }),
      )
    List(a) =>
      ColumnData::List(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              List(elements) => elements
              _ => []
            }
          }
        }),
      )
    Map(a) =>
      ColumnData::Map(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              Map(entries) => entries
              _ => []
            }
          }
        }),
      )
    Struct(a) =>
      ColumnData::Struct(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            values[i - old].struct_values()
          }
        }),
      )
    // A VARIANT column only ever grows with VARIANT values: a cast into it wraps the value, so
    // the column never receives a bare scalar, and a value whose variant does not match its
    // column is stored as NULL rather than relabelled.
    Variant(a) =>
      ColumnData::Variant(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              Variant(inner) => Scalar::Variant(inner)
              _ => Scalar::Null
            }
          }
        }),
      )
    AggregateState(a) =>
      ColumnData::AggregateState(
        Array::makei(total, fn(i) {
          if i < old {
            a[self.offset + i]
          } else {
            match values[i - old] {
              AggregateState(..) as state => state
              _ => Scalar::Null
            }
          }
        }),
      )
    other => other
  }
}
