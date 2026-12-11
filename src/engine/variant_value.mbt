///|
/// The VALUE rules of DuckDB's VARIANT: encoding a value into one, unwrapping one back into a
/// typed value, and the cross-type order two variants compare by.
///
/// Why this is a separate file from `variant_stats.mbt`: STATS decides WHICH statistics a value
/// has; this file decides what a VARIANT value IS and how two of them order. Both share the one
/// `Scalar::Variant` representation and the one renderer (`variant_display_string`), so a
/// `stats(...)` result and a value built by a cast travel through exactly the same machinery.
///
/// Every rule below is measured against DuckDB 2.0.1. The order is DuckDB's own variant
/// comparator: a value orders by a TYPE RANK first and by value second, with every integer,
/// decimal and bignum folded into one NUMBER rank (compared numerically) and FLOAT/DOUBLE into
/// one REAL rank. The rank numbers are DuckDB's `VariantComparisonType` ordinals, so a value's
/// place in the order is the enum's own and not a second ordering invented here.

///|
/// One value with any nested `Variant` wrappers removed.
///
/// A variant never holds a variant in DuckDB, but a LIST built from variant-typed elements does
/// carry the boxed form, so unwrapping makes the rank rules total instead of shape-dependent.
fn variant_unwrap(value : Scalar) -> Scalar {
  match value {
    Variant(inner) => variant_unwrap(inner)
    _ => value
  }
}

///|
/// DuckDB's `VariantComparisonType` rank of one value: the type class a variant orders by.
///
/// Measured cross-rank results on 2.0.1: TRUE < 1 < 1::DOUBLE < 'a' < BLOB < DATE < TIME <
/// INTERVAL < [1] < {'a': 1}. DATE shares the TIMESTAMP rank because a DATE compares as midnight
/// of that day (measured: DATE '2020-01-01' = TIMESTAMP '2020-01-01' is true), while the
/// zone-aware timestamp family has its own rank above it (measured: TIMESTAMPTZ
/// '2020-01-01 00:00:00+00' = TIMESTAMP '2020-01-01' is false).
fn variant_rank(value : Scalar) -> Int32 {
  match value {
    // A union takes its active member's rank, exactly as the variant encoding does.
    UnionValue(value~, ..) => variant_rank(value)
    Null => 17
    Bool(_) => 1
    // Every integer width, DECIMAL and BIGNUM fold into one NUMBER rank: measured, 1::TINYINT,
    // 1::BIGINT, 1::HUGEINT and 1.00::DECIMAL all compare EQUAL to 1::INTEGER.
    Int(_) | HugeInt(_) | UHugeInt(_) | Bignum(_) | Decimal(_, _) => 2
    Float(_) | Double(_) => 3
    String(_) => 4
    // An enum casts into a variant as its LABEL text, so a variant carrying one carries the
    // STRING rank (measured on 2.0.1: (('ok'::e)::VARIANT)::VARCHAR is ok).
    Enum(..) => 4
    Blob(_) => 5
    Uuid(_) => 6
    Date(_) | Timestamp(_) => 7
    Temporal(kind~, ..) =>
      match kind {
        TimestampSeconds | TimestampMilliseconds | TimestampNanoseconds => 7
        TimestampTzMicros | TimestampTzNanos => 8
        TimeMicros | TimeNanos => 9
        TimeTzMicros => 10
      }
    // Unreachable: casting an aggregate state to VARIANT is refused by name (cast_scalar), so
    // no variant payload holds one. The arm keeps the match total rather than inventing a rank.
    AggregateState(..) => 16
    Interval(_) => 11
    // Measured on 2.0.1: a TUPLE encodes as a VARIANT(ARRAY) -- ROW(1,2)::VARIANT equals
    // [1,2]::VARIANT and displays as [1, 2] -- so it shares the ARRAY rank. The encoder
    // stores a tuple as a List, so a Variant payload never actually holds a Tuple; the arm
    // keeps the match total.
    List(_) | Tuple(_) => 15
    Struct(_) => 16
    // Unreachable: a MAP is refused as a VARIANT input (cast_scalar), so no variant payload holds
    // one. The arm keeps the match total rather than inventing a rank that no measurement
    // supports.
    Map(_) => 16
    // Unreachable: callers unwrap first. The arm keeps the match total with the NULL value's
    // rank, which is where a nested NULL belongs.
    Variant(_) => 17
  }
}

///|
/// A shape mismatch inside one rank. Ranks are decided by the value's own shape, so reaching this
/// means the two helpers disagree with `variant_rank`; it fails loudly instead of inventing an
/// order.
fn variant_shape_error() -> Int32 raise EngineError {
  raise EngineError::Internal(
    message="two variant values of the same comparison rank had different shapes",
  )
}

///|
/// Order two variant values exactly as DuckDB's variant comparator does: rank first, value
/// second.
fn compare_variant_values(
  left : Scalar,
  right : Scalar,
) -> Int32 raise EngineError {
  let left = variant_unwrap(left)
  let right = variant_unwrap(right)
  let left_rank = variant_rank(left)
  let right_rank = variant_rank(right)
  if left_rank != right_rank {
    return if left_rank < right_rank { -1 } else { 1 }
  }
  match left_rank {
    1 =>
      match (left, right) {
        (Bool(a), Bool(b)) => if a == b { 0 } else if a { 1 } else { -1 }
        _ => variant_shape_error()
      }
    2 => compare_variant_numbers(left, right)
    3 => variant_real_key(left).compare(variant_real_key(right))
    4 =>
      match (left, right) {
        (String(a), String(b)) => compare_strings(a, b)
        _ => variant_shape_error()
      }
    5 =>
      match (left, right) {
        (Blob(a), Blob(b)) => a.lexical_compare(b)
        _ => variant_shape_error()
      }
    6 =>
      match (left, right) {
        (Uuid(a), Uuid(b)) => a.compare(b)
        _ => variant_shape_error()
      }
    7 => variant_timestamp_nanos(left).compare(variant_timestamp_nanos(right))
    8 => variant_timestamp_nanos(left).compare(variant_timestamp_nanos(right))
    9 => variant_time_nanos(left).compare(variant_time_nanos(right))
    // TIME WITH TIME ZONE has a dedicated byte-comparable transform in DuckDB whose ordering of
    // two equal local times with different offsets was not reproducible from measurements here,
    // so the pair is refused instead of being given the plain (time, offset) order.
    10 =>
      raise EngineError::NotSupported(
        feature="comparison over a VARIANT holding a TIME WITH TIME ZONE",
        detail="DuckDB orders a variant's TIMETZ values by a dedicated sort key whose ranking of equal local times with different offsets was not pinned here",
      )
    11 =>
      match (left, right) {
        (Interval(a), Interval(b)) =>
          interval_stat_micros(a).compare(interval_stat_micros(b))
        _ => variant_shape_error()
      }
    15 =>
      match (left, right) {
        (List(a), List(b)) => compare_variant_arrays(a, b)
        _ => variant_shape_error()
      }
    16 =>
      match (left, right) {
        (Struct(a), Struct(b)) => compare_variant_objects(a, b)
        _ => variant_shape_error()
      }
    // The NULL_VALUE rank: every NULL is the same value, and it sits above every other rank so a
    // nested NULL sorts LAST -- measured: [1,2]::VARIANT < [1,NULL]::VARIANT is true.
    _ =>
      match (left, right) {
        (Null, Null) => 0
        _ => variant_shape_error()
      }
  }
}

///|
/// Order two NUMBER-rank values numerically, exactly.
///
/// Every NUMBER-rank value has an exact scaled integer form, so the comparison is an integer
/// comparison at the common scale: 1::INTEGER = 1.000::DECIMAL without routing anything through
/// Double. (Measured on 2.0.1: that pair is true, and so is 0.1::DECIMAL = 0.10::DECIMAL.)
fn compare_variant_numbers(
  left : Scalar,
  right : Scalar,
) -> Int32 raise EngineError {
  match (exact_decimal_parts(left), exact_decimal_parts(right)) {
    (Some((a, sa)), Some((b, sb))) => {
      let scale = if sa > sb { sa } else { sb }
      a.mul(pow10_decimal(scale - sa)).compare(b.mul(pow10_decimal(scale - sb)))
    }
    _ => variant_shape_error()
  }
}

///|
/// The order-preserving key DuckDB's variant comparator builds for a REAL-rank value.
///
/// DuckDB encodes a DOUBLE with its radix order, which is the IEEE total order: every bit is
/// flipped for a negative value (so -0.0 sits just below +0.0) and the sign bit is set otherwise
/// (so a NaN sorts above +inf). Measured on 2.0.1: -0.0::DOUBLE::VARIANT < 0.0::DOUBLE::VARIANT is
/// TRUE, -0.0::DOUBLE::VARIANT = 0.0::DOUBLE::VARIANT is FALSE, and inf < nan is true. Comparing
/// the plain doubles would answer FALSE for the first (they are equal), so the key is built.
fn variant_real_key(value : Scalar) -> UInt64 {
  let number = match value {
    Double(d) => d
    Float(f) => Float::to_double(f)
    _ => 0.0
  }
  let bits = number.reinterpret_as_uint64()
  if bits >> 63 == 1UL {
    bits.lnot()
  } else {
    bits | 9223372036854775808UL
  }
}

///|
/// A TIMESTAMP-rank value as nanoseconds since the epoch, exactly.
///
/// DATE is the same instant as midnight of that day, which is why the two share a rank. The
/// conversion is 128-bit: a date near the calendar limit multiplied by nanoseconds-per-day does
/// not fit in 64 bits.
fn variant_timestamp_nanos(value : Scalar) -> @big.BigInt raise EngineError {
  match value {
    Date(days) =>
      @big.BigInt::from_int64(days.to_int64()).mul(
        @big.BigInt::from_int64(86400000000000L),
      )
    Timestamp(micros) =>
      @big.BigInt::from_int64(micros).mul(@big.BigInt::from_int64(1000L))
    Temporal(kind~, value~, ..) =>
      match kind {
        TimestampSeconds =>
          @big.BigInt::from_int64(value).mul(
            @big.BigInt::from_int64(1000000000L),
          )
        TimestampMilliseconds =>
          @big.BigInt::from_int64(value).mul(@big.BigInt::from_int64(1000000L))
        TimestampNanoseconds => @big.BigInt::from_int64(value)
        TimestampTzMicros =>
          @big.BigInt::from_int64(value).mul(@big.BigInt::from_int64(1000L))
        TimestampTzNanos => @big.BigInt::from_int64(value)
        _ =>
          raise EngineError::Internal(
            message="a non-timestamp temporal value reached the TIMESTAMP rank",
          )
      }
    _ =>
      raise EngineError::Internal(
        message="a non-timestamp value reached the TIMESTAMP rank",
      )
  }
}

///|
/// A TIME-rank value as nanoseconds since midnight.
fn variant_time_nanos(value : Scalar) -> @big.BigInt raise EngineError {
  match value {
    Temporal(kind~, value~, ..) =>
      match kind {
        TimeMicros =>
          @big.BigInt::from_int64(value).mul(@big.BigInt::from_int64(1000L))
        TimeNanos => @big.BigInt::from_int64(value)
        _ =>
          raise EngineError::Internal(
            message="a non-TIME temporal value reached the TIME rank",
          )
      }
    _ =>
      raise EngineError::Internal(
        message="a non-TIME value reached the TIME rank",
      )
  }
}

///|
/// Order two ARRAY-rank values: element by element, then shorter first.
///
/// DuckDB encodes a list as its elements followed by a terminator that is smaller than any
/// element's rank byte, which makes a shorter list sort before a longer one that shares its
/// prefix. Measured on 2.0.1: [1] < [2], [1,2] < [1,2,0], and [] < [NULL].
fn compare_variant_arrays(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Int32 raise EngineError {
  let common = if left.length() < right.length() {
    left.length()
  } else {
    right.length()
  }
  for i = 0; i < common; i = i + 1 {
    let ordering = compare_variant_elements(left[i], right[i])
    if ordering != 0 {
      return ordering
    }
  }
  if left.length() == right.length() {
    0
  } else if left.length() < right.length() {
    -1
  } else {
    1
  }
}

///|
/// Order two values that sit INSIDE a list or an object.
///
/// A nested NULL is not SQL NULL here: it is DuckDB's NULL_VALUE rank, which is above every other
/// rank, so it sorts last. Measured: [1,2]::VARIANT < [1,NULL]::VARIANT is true while the reverse
/// is false.
fn compare_variant_elements(
  left : Scalar,
  right : Scalar,
) -> Int32 raise EngineError {
  match (variant_unwrap(left), variant_unwrap(right)) {
    (Null, Null) => 0
    (Null, _) => 1
    (_, Null) => -1
    (a, b) => compare_variant_values(a, b)
  }
}

///|
/// Order two OBJECT-rank values: entry by entry in string-sorted key order, then shorter first.
///
/// DuckDB walks an object's entries in string-sorted key order so that two objects that only
/// differ in key order compare EQUAL (measured: {'b': 10, 'a': 1}::VARIANT = {'a': 1, 'b': 10} is
/// true), and it writes each key before its value, so a shared key is decided by the values
/// (measured: {'a': 2} < {'a': 1, 'b': 2} is false). There is no entry count in the encoding, so
/// an object that is a prefix of another sorts first (measured: {'a': 1} < {'a': 1, 'b': 2}).
fn compare_variant_objects(
  left : Array[(String, Scalar)],
  right : Array[(String, Scalar)],
) -> Int32 raise EngineError {
  let left_entries = sorted_variant_entries(left)
  let right_entries = sorted_variant_entries(right)
  let common = if left_entries.length() < right_entries.length() {
    left_entries.length()
  } else {
    right_entries.length()
  }
  for i = 0; i < common; i = i + 1 {
    let (left_name, left_value) = left_entries[i]
    let (right_name, right_value) = right_entries[i]
    let ordering = compare_strings(left_name, right_name)
    if ordering != 0 {
      return ordering
    }
    let ordering = compare_variant_elements(left_value, right_value)
    if ordering != 0 {
      return ordering
    }
  }
  if left_entries.length() == right_entries.length() {
    0
  } else if left_entries.length() < right_entries.length() {
    -1
  } else {
    1
  }
}

///|
/// A variant OBJECT's entries in the order DuckDB walks them: by key, lexicographically.
fn sorted_variant_entries(
  fields : Array[(String, Scalar)],
) -> Array[(String, Scalar)] {
  let entries = fields.copy()
  entries.sort_by(fn(a, b) {
    let (left, _) = a
    let (right, _) = b
    compare_strings(left, right)
  })
  entries
}

///|
/// Encode a value into a VARIANT: the cast's `... ::VARIANT` direction.
///
/// DuckDB's variant encoder accepts every type this engine can represent, so the rule is the
/// identity for a value that is already a variant and a one-level wrap otherwise. A SQL NULL keeps
/// the VARIANT type and stays NULL (measured: typeof(NULL::INT::VARIANT) is VARIANT and the value
/// is NULL), so it is stored unwrapped.
fn cast_to_variant(value : Scalar) -> Scalar {
  match value {
    Null => Null
    Variant(_) => value
    // Measured on 2.0.1: a TUPLE encodes as a VARIANT(ARRAY), not an OBJECT --
    // ROW(1,2)::VARIANT::VARCHAR is '[1, 2]' and it equals [1,2]::VARIANT -- so the tuple's
    // values are stored as a list and the existing LIST variant rules decide rank, order and
    // display. Casting one back to a typed TUPLE stays the LIST refusal.
    Tuple(values) => Variant(List(values))
    other => Variant(other)
  }
}

///|
/// The SQL type of the value a variant carries, for the cast back out.
///
/// The one piece of information a `Scalar` does not keep is the DECLARED width of an integer or
/// decimal. That is not observable through this cast: every integer target range-checks the
/// value it receives, so a TINYINT, INTEGER or BIGINT variant of the same number converts (or
/// fails) identically -- measured on 2.0.1, 255::UTINYINT::VARIANT::TINYINT and
/// 255::VARIANT::TINYINT both fail while 1::UBIGINT::VARIANT::BIGINT and
/// 1::VARIANT::BIGINT both answer 1. The canonical integer type is therefore BIGINT, and a
/// DECIMAL's own scale is preserved because it IS observable in the value and its display.
fn variant_inner_type(value : Scalar) -> LogicalType {
  match value {
    UnionValue(value~, ..) => variant_inner_type(value)
    Null => Null
    Bool(_) => Boolean
    Int(_) => BigInt
    Float(_) => Float
    Double(_) => Double
    String(_) => Varchar
    // An enum reaches a variant as its label text (cast_scalar wraps the label), so its inner
    // type is VARCHAR; the arm keeps this function total.
    Enum(..) => Varchar
    Blob(_) => Blob
    Date(_) => Date
    Timestamp(_) => Timestamp
    Temporal(kind~, ..) =>
      match kind {
        TimestampSeconds => TimestampS
        TimestampMilliseconds => TimestampMs
        TimestampNanoseconds => TimestampNs
        TimestampTzMicros => TimestampTz
        TimestampTzNanos => TimestampTzNs
        TimeMicros => Time
        TimeNanos => TimeNs
        TimeTzMicros => TimeTz
      }
    Interval(_) => Interval
    HugeInt(_) => HugeInt
    UHugeInt(_) => UHugeInt
    Uuid(_) => Uuid
    // The width is not recoverable; 38 is DECIMAL's maximum precision and no target conversion
    // reads it (the TARGET decides the width it converts to), so it cannot leak into an answer.
    Decimal(_, scale) => Decimal(38, scale)
    Bignum(_) => Bignum
    List(_) => List(Null)
    // A tuple is encoded as an ARRAY, so its carried SQL type is a list of an unknown
    // element type; only the refusal messages read it (a typed cast back is refused).
    Tuple(_) => List(Null)
    Struct(_) => Struct([])
    // Unreachable: MAP-to-VARIANT is refused by name, so this type is never observed.
    Map(_) => LogicalType::Map(Null, Null)
    // Unreachable: aggregate-state-to-VARIANT is refused by name, so this type is never
    // observed.
    AggregateState(..) =>
      AggregateState(kind=AggregateKind::Count, arg=Null, result=Null)
    Variant(_) => Variant
  }
}

///|
/// Convert a VARIANT to `target`: the cast's `::type` direction.
///
/// Measured rules on 2.0.1: a NULL variant converts to NULL of any target; a variant converts to
/// VARCHAR as its DISPLAY text (`(1::VARIANT)::VARCHAR` is '1', `('a'::VARIANT)::VARCHAR` is 'a',
/// `({'a':1}::VARIANT)::VARCHAR` is "{'a': 1}"); every other target converts the CARRIED value
/// with the ordinary cast, so `('1'::VARIANT)::BIGINT` is 1 and `('abc'::VARIANT)::BIGINT` is a
/// CONVERSION error (which TRY_CAST turns into NULL).
///
/// A LIST or STRUCT variant is refused by name: DuckDB's variant carries each child's SQL type and
/// this representation does not, so a typed cast back would have to guess the element/field types.
fn cast_from_variant(
  value : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  match value {
    Null => Null
    Variant(inner) =>
      if target == LogicalType::Variant {
        value
      } else if inner.is_null() {
        Scalar::Null
      } else if target == Varchar {
        Scalar::String(variant_display_string(inner))
      } else {
        match inner {
          // A variant of a container casts back to a LIST or a STRUCT in DuckDB, which needs the
          // child SQL types this representation does not keep; refused by name. Casting one to a
          // SCALAR target is not a missing feature but a value DuckDB itself rejects (measured:
          // Can't convert VARIANT(ARRAY) value '[1, 2]' to 'BIGINT'), so that arm is a
          // CONVERSION error -- which also makes TRY_CAST answer NULL, as the oracle does.
          List(_) | Struct(_) =>
            if target is List(_) || target is Struct(_) {
              raise EngineError::NotSupported(
                feature="CAST from VARIANT to " + target.sql_name(),
                detail="a variant of a LIST or STRUCT does not carry its element/field types here, so the typed cast cannot be exact",
              )
            } else {
              raise EngineError::Conversion(
                message="Can't convert a VARIANT of a " +
                  (if inner is List(_) { "LIST" } else { "STRUCT" }) +
                  " value '" +
                  variant_display_string(inner) +
                  "' to '" +
                  target.sql_name() +
                  "'",
              )
            }
          _ => cast_scalar(inner, variant_inner_type(inner), target)
        }
      }
    _ =>
      raise EngineError::Internal(
        message="a VARIANT cast received a value that is not a VARIANT",
      )
  }
}
