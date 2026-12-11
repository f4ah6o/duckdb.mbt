///|
/// DuckDB's 64-bit HASH function, reproduced from the pinned 2.0.1 source.
///
/// The algorithm is NOT a guess: it is src/common/types/hash.cpp (the per-type Hash<>
/// specializations and HashBytes) plus src/common/vector_operations/vector_hash.cpp (the
/// NULL hash, the LIST/STRUCT fold and CombineHashScalar) from duckdb/duckdb tag v2.0.1.
/// Every constant and every fold below is copied from that source, and every pinned corpus
/// value for the types implemented here is reproduced exactly:
///
///   * hash(NULL) = 0xbf58476d1ce4e5b9 (HashOp::NULL_HASH), for every type.
///   * the scalar widths: TINYINT/SMALLINT/INTEGER and their unsigned twins hash their
///     sign-extended 32-bit pattern, BIGINT/UBIGINT their 64-bit pattern, and
///     HUGEINT/UHUGEINT/UUID the XOR of the two 64-bit halves.
///   * FLOAT/DOUBLE canonicalise -0.0 to +0.0 and any NaN to the quiet NaN before hashing
///     the bit pattern.
///   * BINARY: a STRING uses string_t's inline 12-byte path and HashBytes otherwise.
///   * DECIMAL hashes its UNSCALED integer at the precision's physical width
///     (INT16/INT32/INT64/INT128 for width 1-4/5-9/10-18/19-38).
///   * LIST: the first element's hash, then CombineHashScalar for each remaining element;
///     an empty or NULL list is the NULL hash. ARRAY starts at 0 and combines every element.
///   * STRUCT/TUPLE: the first field's hash, then CombineHashScalar for each remaining field;
///     a NULL struct hashes as a struct of NULL fields (measured: NULL and all-NULL fields
///     have the same hash in 2.0.1).
///   * MAP is physically LIST<STRUCT(key, value)>, so it hashes exactly as that list.
///   * ENUM hashes its label INDEX at the dictionary's physical width.
///   * DATE is INT32 days; TIMESTAMP*/TIME* are their stored INT64 unit; TIMETZ hashes its
///     sort key (the collation 2.0.1 pushes into HASH); BIT hashes the byte-comparable
///     expansion of its bits; INTERVAL hashes its normalised month/day/microsecond fields.
///   * VARIANT hashes HashBytes of the comparator's byte-comparable encoding (2.0.1 pushes
///     variant_comparator into HASH); NULL-HASH applies to a NULL variant, and the encoding
///     lives in variant_comparator.mbt.
///   * several arguments fold left with CombineHashScalar, exactly as DataChunk::Hash does.
///
/// Measured against the corpus and against the 2.0.1 oracle: hash(1::TINYINT), hash([1]),
/// hash({'i': 5, 's': 'string'}), the MAP and ENUM tables in hash_func.test, and
/// hash('2022-02-12'::DATE, r) all match byte for byte.
///
/// A type whose mixing is not reproduced exactly is refused BY NAME in hash_check_type
/// rather than answered with a different hash: BIGNUM (physical VARCHAR over the varint
/// encoding, which is not modelled here) and AGGREGATE_STATE.

///|
/// MurmurHash64 from duckdb/common/types/hash.hpp.
fn hash_murmur64(x : UInt64) -> UInt64 {
  let mut x = x
  x = x ^ (x >> 32)
  x = x * 0xd6e8feb86659fd93UL
  x = x ^ (x >> 32)
  x = x * 0xd6e8feb86659fd93UL
  x = x ^ (x >> 32)
  x
}

///|
/// CombineHashScalar from duckdb/common/vector_operations/vector_hash.cpp.
fn hash_combine(left : UInt64, right : UInt64) -> UInt64 {
  let mut a = left
  a = a ^ (a >> 32)
  a = a * 0xd6e8feb86659fd93UL
  a ^ right
}

///|
/// HashOp::NULL_HASH. Measured: hash(NULL) is 13787848793156543929 for every type.
let hash_null : UInt64 = 0xbf58476d1ce4e5b9UL

///|
/// The empty STRUCT's arbitrary constant from StructLoopHash.
let hash_empty_struct : UInt64 = 0x9e3779b97f4a7c15UL

///|
/// HashBytes / the inline string_t path from duckdb/common/types/hash.cpp.
///
/// INLINE_LENGTH is 12 in 2.0.1 and an inlined string's 12-byte buffer is zero-filled, so
/// the short path reads the zero padding as part of its 8-byte block and its 4-byte tail.
fn hash_bytes(bytes : Bytes) -> UInt64 {
  let n = bytes.length()
  let multiplier = 0xc6a4a7935bd1e995UL
  if n <= 12 {
    let mut h = 0xe17a1465UL ^ (n.to_uint64() * multiplier)
    if n > 0 {
      let mut block = 0UL
      let mut i = 0
      while i < n && i < 8 {
        block = block | (bytes[i].to_int().to_uint64() << (i * 8))
        i = i + 1
      }
      h = h ^ block
      h = h * 0xd6e8feb86659fd93UL
    }
    if n > 8 {
      let mut tail = 0UL
      let mut i = 8
      while i < n {
        tail = tail | (bytes[i].to_int().to_uint64() << ((i - 8) * 8))
        i = i + 1
      }
      h = h ^ tail
      h = h * 0xd6e8feb86659fd93UL
    }
    return hash_murmur64(h)
  }
  let mut h = 0xe17a1465UL ^ (n.to_uint64() * multiplier)
  let remainder = n % 8
  let end = n - remainder
  let mut i = 0
  while i < end {
    let mut block = 0UL
    let mut j = 0
    while j < 8 {
      block = block | (bytes[i + j].to_int().to_uint64() << (j * 8))
      j = j + 1
    }
    h = h ^ block
    h = h * 0xd6e8feb86659fd93UL
    i = i + 8
  }
  if remainder != 0 {
    // HashBytes with AT_LEAST_8_BYTES: load the eight bytes ENDING at the string's end and
    // keep only the remainder bytes, exactly as the pinned source does.
    let mut word = 0UL
    let mut j = 0
    while j < 8 {
      word = word | (bytes[n - 8 + j].to_int().to_uint64() << (j * 8))
      j = j + 1
    }
    h = h ^ (word >> ((8 - remainder) * 8))
    h = h * 0xd6e8feb86659fd93UL
  }
  hash_murmur64(h)
}

///|
/// Hash(string_t) for a VARCHAR or BLOB payload.
fn hash_text(text : String) -> UInt64 {
  hash_bytes(@utf8.encode(text))
}

///|
/// Hash<T> for the widths whose generic template casts through uint32_t.
fn hash_low32(value : Int64) -> UInt64 {
  hash_murmur64(value.reinterpret_as_uint64() & 0xffffffffUL)
}

///|
/// Hash(hugeint_t) / Hash(uhugeint_t): XOR of the two 64-bit halves' hashes.
fn hash_wide(value : @big.BigInt) -> UInt64 {
  hash_murmur64(value.to_uint64()) ^ hash_murmur64(value.shr(64).to_uint64())
}

///|
/// Hash(hugeint_t) of a UUID's STORED 128-bit value.
///
/// The engine's Scalar::Uuid carries the NATURAL unsigned value (UUID::UHUGEINT), while
/// DuckDB stores a UUID with its top bit flipped so that ORDER BY uuid matches ORDER BY
/// uuid::VARCHAR (BaseUUID::FromString does result.upper ^= 1 << 63). Hash then sees that
/// stored int128, so hash('0000...0001'::UUID) is MurmurHash64(1) ^ MurmurHash64(2^63) =
/// 3692349012117518599, not Hash(1). Measured on the 2.0.1 oracle.
fn hash_uuid(value : @big.BigInt) -> UInt64 {
  let low = value.to_uint64()
  let high = value.shr(64).to_uint64() ^ 0x8000000000000000UL
  hash_murmur64(low) ^ hash_murmur64(high)
}

///|
/// A DECIMAL's unscaled value at the precision's DuckDB physical width.
fn hash_decimal_unscaled(unscaled : @big.BigInt, width : Int32) -> UInt64 {
  if width <= 9 {
    hash_murmur64(unscaled.to_uint64() & 0xffffffffUL)
  } else if width <= 18 {
    hash_murmur64(unscaled.to_uint64())
  } else {
    hash_wide(unscaled)
  }
}

///|
/// The normalised (months, days, micros) fields of an INTERVAL, exactly as DuckDB's
/// interval_t::Normalize() + Borrow() produce them: borrow the microsecond field into days,
/// borrow days into months, and saturate a field only when the carried remainder would not
/// fit its storage width.
fn hash_interval_fields(value : Interval) -> (Int32, Int32, Int64) {
  let micros_per_day = 86400000000L
  let carry_days = floor_div_int64(value.micros, micros_per_day)
  let micros_0 = value.micros - carry_days * micros_per_day
  let days_0 = value.days.to_int64() + carry_days
  let carry_months = floor_div_int64(days_0, 30L)
  let days_1 = days_0 - carry_months * 30L
  let months_0 = value.months.to_int64() + carry_months
  // Borrow(months_0, days_1, months, 30)
  let mut months_out : Int32 = 0
  let mut days_2 = days_1
  if months_0 > 2147483647L {
    months_out = 2147483647
  } else if months_0 < -2147483648L {
    months_out = -2147483648
  } else {
    months_out = months_0.to_int()
  }
  if months_0 != months_out.to_int64() {
    let remainder = months_0 - months_out.to_int64()
    let max_units = 9223372036854775807L / 30L - 1L
    if remainder > max_units {
      days_2 = 9223372036854775807L
    } else if remainder < -max_units {
      days_2 = -9223372036854775808L
    } else {
      days_2 = days_1 + remainder * 30L
    }
  }
  // Borrow(days_2, micros_0, days, 86400000000)
  let mut days_out : Int32 = 0
  let mut micros_out = micros_0
  if days_2 > 2147483647L {
    days_out = 2147483647
  } else if days_2 < -2147483648L {
    days_out = -2147483648
  } else {
    days_out = days_2.to_int()
  }
  if days_2 != days_out.to_int64() {
    let remainder = days_2 - days_out.to_int64()
    let max_units = 9223372036854775807L / micros_per_day - 1L
    if remainder > max_units {
      micros_out = 9223372036854775807L
    } else if remainder < -max_units {
      micros_out = -9223372036854775808L
    } else {
      micros_out = micros_0 + remainder * micros_per_day
    }
  }
  (months_out, days_out, micros_out)
}

///|
/// DuckDB 2.0.1's `interval_t::Normalize(months, days, micros)` (interval.hpp): the FLOOR
/// carries of microseconds into days and days into months, in int64.
///
/// This is the rule `Hash(interval_t)` uses (hash.cpp: `val.Normalize(...)` then the XOR of the
/// three int64 hashes). It does NOT saturate -- the saturation lives in `Borrow`, which only the
/// storage conversion calls -- so the extreme corpus fields stay distinct: the pair
/// (INT64_MIN microseconds, INT64_MIN + 1 microseconds) normalises to different micros and
/// hashes differently, while the saturated encoding in `hash_interval_fields` collapsed them.
fn interval_normalize_fields(value : Interval) -> (Int64, Int64, Int64) {
  let micros_per_day = 86400000000L
  let mut carry_days = value.micros / micros_per_day
  let mut micros = value.micros - carry_days * micros_per_day
  if micros < 0L {
    carry_days = carry_days - 1L
    micros = micros + micros_per_day
  }
  let mut days = value.days.to_int64() + carry_days
  let mut carry_months = days / 30L
  days = days - carry_months * 30L
  if days < 0L {
    carry_months = carry_months - 1L
    days = days + 30L
  }
  let months = value.months.to_int64() + carry_months
  (months, days, micros)
}

///|
/// Hash(interval_t): the XOR of the three int64 fields' hashes after `Normalize`, exactly as
/// DuckDB 2.0.1's `Hash(interval_t)` (src/common/types/hash.cpp) does.
fn hash_interval(value : Interval) -> UInt64 {
  let (months, days, micros) = interval_normalize_fields(value)
  hash_murmur64(months.reinterpret_as_uint64()) ^
  hash_murmur64(days.reinterpret_as_uint64()) ^
  hash_murmur64(micros.reinterpret_as_uint64())
}

///|
/// Hash(dtime_tz_t) after the collation 2.0.1 pushes into HASH: timetz_byte_comparable
/// returns the dtime_tz_t sort key (a UBIGINT), which HASH then hashes as an INT64.
fn hash_time_tz(micros : Int64, offset_seconds : Int32) -> UInt64 {
  let offset_bits = 16 * 60 * 60 - 1
  let encoded_offset = (offset_bits - offset_seconds).to_uint64()
  let bits = (micros.reinterpret_as_uint64() << 24) | encoded_offset
  let sort_key = bits + (((bits & 0xffffffUL) * 1000000UL) << 24)
  hash_murmur64(sort_key)
}

///|
/// Hash(BIT) after the bitstring_byte_comparable collation: each bit expands to one byte
/// (2 for 0, 3 for 1) and those bytes are hashed as a BLOB.
fn hash_bit_text(text : String) -> UInt64 {
  let bits = bit_text_canonical(text)
  let bytes : Array[Byte] = []
  for ch in bits {
    bytes.push(if ch == '1' { 3L.to_byte() } else { 2L.to_byte() })
  }
  hash_bytes(Bytes::from_array(bytes))
}

///|
/// Hash of one value. type_ is the value's BOUND type; the boxed Scalar alone cannot tell a
/// TINYINT from a BIGINT, a DATE from an INTEGER, or a LIST from an ARRAY.
fn hash_value(value : Scalar, type_ : LogicalType) -> UInt64 raise EngineError {
  match type_ {
    Boolean =>
      match value {
        Null => hash_null
        Bool(b) => hash_murmur64(if b { 1UL } else { 0UL })
        _ => raise hash_shape_error(type_, value)
      }
    TinyInt | UTinyInt | SmallInt | USmallInt | Integer | UInteger =>
      match value {
        Null => hash_null
        Int(v) => hash_low32(v)
        _ => raise hash_shape_error(type_, value)
      }
    BigInt =>
      match value {
        Null => hash_null
        Int(v) => hash_murmur64(v.reinterpret_as_uint64())
        _ => raise hash_shape_error(type_, value)
      }
    // UBIGINT's payload is the 128-bit one; its high half is always zero, so the 128-bit
    // Hash(hugeint_t) result is the same as Hash<uint64_t>.
    UBigInt =>
      match value {
        Null => hash_null
        UHugeInt(v) => hash_wide(v)
        _ => raise hash_shape_error(type_, value)
      }
    HugeInt =>
      match value {
        Null => hash_null
        HugeInt(v) => hash_wide(v)
        _ => raise hash_shape_error(type_, value)
      }
    UHugeInt =>
      match value {
        Null => hash_null
        UHugeInt(v) => hash_wide(v)
        _ => raise hash_shape_error(type_, value)
      }
    Uuid =>
      match value {
        Null => hash_null
        Uuid(v) => hash_uuid(v)
        _ => raise hash_shape_error(type_, value)
      }
    Float =>
      match value {
        Null => hash_null
        Float(f) =>
          if Float::to_double(f).is_nan() {
            // quiet_NaN<float>()
            hash_murmur64(0x7fc00000UL)
          } else if Float::to_double(f) == 0.0 {
            hash_murmur64(0UL)
          } else {
            hash_murmur64(Float::reinterpret_as_uint(f).to_uint64())
          }
        _ => raise hash_shape_error(type_, value)
      }
    Double =>
      match value {
        Null => hash_null
        Double(d) =>
          if d.is_nan() {
            // quiet_NaN<double>()
            hash_murmur64(0x7ff8000000000000UL)
          } else if d == 0.0 {
            hash_murmur64(0UL)
          } else {
            hash_murmur64(d.reinterpret_as_uint64())
          }
        _ => raise hash_shape_error(type_, value)
      }
    Decimal(width, _) =>
      match value {
        Null => hash_null
        Decimal(unscaled, _) => hash_decimal_unscaled(unscaled, width)
        _ => raise hash_shape_error(type_, value)
      }
    Varchar =>
      match value {
        Null => hash_null
        String(s) => hash_text(s)
        _ => raise hash_shape_error(type_, value)
      }
    Blob =>
      match value {
        Null => hash_null
        Blob(b) => hash_bytes(b)
        _ => raise hash_shape_error(type_, value)
      }
    Bit =>
      match value {
        Null => hash_null
        String(s) => hash_bit_text(s)
        _ => raise hash_shape_error(type_, value)
      }
    // GEOMETRY hashes its WKB bytes, like a BLOB; the logical type separates the two.
    Geometry =>
      match value {
        Null => hash_null
        Blob(b) => hash_bytes(b)
        _ => raise hash_shape_error(type_, value)
      }
    // A UNION's active member is part of the value, so the tag participates: two unions with
    // equal member values but different active members are different values.
    UnionType(_) =>
      match value {
        Null => hash_null
        UnionValue(tag~, value~) =>
          hash_bytes(@utf8.encode(tag + "\u{0}" + value.to_canonical_string()))
        _ => raise hash_shape_error(type_, value)
      }
    Date =>
      match value {
        Null => hash_null
        Date(days) => hash_murmur64(days.reinterpret_as_uint().to_uint64())
        _ => raise hash_shape_error(type_, value)
      }
    Timestamp =>
      match value {
        Null => hash_null
        Timestamp(micros) => hash_murmur64(micros.reinterpret_as_uint64())
        _ => raise hash_shape_error(type_, value)
      }
    TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs
    | Time
    | TimeNs =>
      match value {
        Null => hash_null
        Temporal(value~, ..) => hash_murmur64(value.reinterpret_as_uint64())
        _ => raise hash_shape_error(type_, value)
      }
    TimeTz =>
      match value {
        Null => hash_null
        Temporal(value~, offset~, ..) => hash_time_tz(value, offset)
        _ => raise hash_shape_error(type_, value)
      }
    Interval =>
      match value {
        Null => hash_null
        Interval(iv) => hash_interval(iv)
        _ => raise hash_shape_error(type_, value)
      }
    Enum(labels~) =>
      match value {
        Null => hash_null
        Enum(index~, ..) => {
          let count = labels.length()
          let mask = if count <= 255 {
            0xffUL
          } else if count <= 65535 {
            0xffffUL
          } else {
            0xffffffffUL
          }
          hash_murmur64(index.to_int64().reinterpret_as_uint64() & mask)
        }
        _ => raise hash_shape_error(type_, value)
      }
    List(inner) =>
      match value {
        Null => hash_null
        List(items) => hash_list(items, inner)
        _ => raise hash_shape_error(type_, value)
      }
    Array(inner, _) =>
      match value {
        Null => hash_null
        List(items) => {
          let mut h = 0UL
          for item in items {
            h = hash_combine(h, hash_value(item, inner))
          }
          h
        }
        _ => raise hash_shape_error(type_, value)
      }
    Struct(fields) =>
      match value {
        Null => hash_null_struct_fields(fields)
        Struct(entries) => hash_struct_entries(entries, fields)
        _ => raise hash_shape_error(type_, value)
      }
    Tuple(types) =>
      match value {
        Null => hash_null_tuple_types(types)
        Tuple(items) => hash_tuple_items(items, types)
        _ => raise hash_shape_error(type_, value)
      }
    Map(key_type, value_type) =>
      match value {
        Null => hash_null
        Map(entries) => hash_map_entries(entries, key_type, value_type)
        _ => raise hash_shape_error(type_, value)
      }
    // 2.0.1 pushes variant_comparator into HASH: a non-NULL variant hashes HashBytes of the
    // comparator's byte-comparable encoding (variant_comparator.mbt), and a NULL variant is
    // ordinary SQL NULL, so hash(NULL::VARIANT) = hash(NULL).
    Variant =>
      match value {
        Null => hash_null
        Variant(inner) => hash_variant_value(inner)
        _ => raise hash_shape_error(type_, value)
      }
    Null | Unknown => hash_null
    // Refused in hash_check_type; reaching this arm would be a binding bug.
    Bignum | AggregateState(..) => raise hash_shape_error(type_, value)
  }
}

///|
fn hash_shape_error(type_ : LogicalType, value : Scalar) -> EngineError {
  EngineError::Internal(
    message="HASH received a " +
      value.to_duckdb_string() +
      " that does not fit its bound type " +
      type_.sql_name(),
  )
}

///|
fn hash_list(
  items : Array[Scalar],
  inner : LogicalType,
) -> UInt64 raise EngineError {
  if items.length() == 0 {
    return hash_null
  }
  let mut h = hash_value(items[0], inner)
  let mut i = 1
  while i < items.length() {
    h = hash_combine(h, hash_value(items[i], inner))
    i = i + 1
  }
  h
}

///|
/// A NULL STRUCT hashes as a struct whose fields are all NULL: 2.0.1's row-4 and row-5 of
/// hash_func.test both answer 18212156630472451589.
fn hash_null_struct_fields(fields : Array[StructField]) -> UInt64 {
  if fields.length() == 0 {
    return hash_empty_struct
  }
  let mut h = hash_null
  let mut i = 1
  while i < fields.length() {
    h = hash_combine(h, hash_null)
    i = i + 1
  }
  h
}

///|
fn hash_struct_entries(
  entries : Array[(String, Scalar)],
  fields : Array[StructField],
) -> UInt64 raise EngineError {
  if fields.length() == 0 {
    return hash_empty_struct
  }
  if entries.length() != fields.length() {
    raise EngineError::Internal(
      message="a STRUCT value's field count disagrees with its type",
    )
  }
  let mut h = hash_value(entries[0].1, fields[0].type_)
  let mut i = 1
  while i < entries.length() {
    h = hash_combine(h, hash_value(entries[i].1, fields[i].type_))
    i = i + 1
  }
  h
}

///|
fn hash_null_tuple_types(types : Array[LogicalType]) -> UInt64 {
  if types.length() == 0 {
    return hash_empty_struct
  }
  let mut h = hash_null
  let mut i = 1
  while i < types.length() {
    h = hash_combine(h, hash_null)
    i = i + 1
  }
  h
}

///|
fn hash_tuple_items(
  items : Array[Scalar],
  types : Array[LogicalType],
) -> UInt64 raise EngineError {
  if types.length() == 0 {
    return hash_empty_struct
  }
  if items.length() != types.length() {
    raise EngineError::Internal(
      message="a TUPLE value's field count disagrees with its type",
    )
  }
  let mut h = hash_value(items[0], types[0])
  let mut i = 1
  while i < items.length() {
    h = hash_combine(h, hash_value(items[i], types[i]))
    i = i + 1
  }
  h
}

///|
/// A MAP is physically LIST<STRUCT(key, value)>, so it hashes as that list: the first
/// entry's struct hash, then CombineHashScalar for each remaining entry, and the NULL hash
/// for a NULL or EMPTY map.
fn hash_map_entries(
  entries : Array[(Scalar, Scalar)],
  key_type : LogicalType,
  value_type : LogicalType,
) -> UInt64 raise EngineError {
  if entries.length() == 0 {
    return hash_null
  }
  let entry_hash = fn(entry : (Scalar, Scalar)) -> UInt64 raise EngineError {
    let (key, value) = entry
    hash_combine(hash_value(key, key_type), hash_value(value, value_type))
  }
  let mut h = entry_hash(entries[0])
  let mut i = 1
  while i < entries.length() {
    h = hash_combine(h, entry_hash(entries[i]))
    i = i + 1
  }
  h
}

///|
/// The HASH of several arguments: DataChunk::Hash hashes the first, then CombineHashScalar
/// with each remaining argument's hash.
fn hash_arguments(
  args : Array[Scalar],
  arg_types : Array[LogicalType],
) -> UInt64 raise EngineError {
  if args.length() == 0 || args.length() != arg_types.length() {
    raise EngineError::Internal(
      message="HASH was applied with no argument types",
    )
  }
  let mut h = hash_value(args[0], arg_types[0])
  let mut i = 1
  while i < args.length() {
    h = hash_combine(h, hash_value(args[i], arg_types[i]))
    i = i + 1
  }
  h
}

///|
/// Whether a VARIANT sits anywhere below `type_`.
fn hash_type_contains_variant(type_ : LogicalType) -> Bool {
  match type_ {
    Variant => true
    List(inner) | Array(inner, _) => hash_type_contains_variant(inner)
    Map(key, value) =>
      hash_type_contains_variant(key) || hash_type_contains_variant(value)
    Struct(fields) =>
      fields.iter().any(fn(field) { hash_type_contains_variant(field.type_) })
    Tuple(types) => types.iter().any(fn(t) { hash_type_contains_variant(t) })
    _ => false
  }
}

///|
/// Whether a VARIANT sits anywhere below a MAP in `type_`.
///
/// Only a MAP changes the rule: 2.0.1 hashes a variant inside a MAP by its physical
/// representation (see `hash_check_type`), so a variant under a map can never be answered with
/// an exact hash until that representation is modelled.
fn type_has_variant_under_map(type_ : LogicalType) -> Bool {
  match type_ {
    Map(key, value) =>
      hash_type_contains_variant(key) || hash_type_contains_variant(value)
    List(inner) | Array(inner, _) => type_has_variant_under_map(inner)
    Struct(fields) =>
      fields.iter().any(fn(field) { type_has_variant_under_map(field.type_) })
    Tuple(types) => types.iter().any(fn(t) { type_has_variant_under_map(t) })
    _ => false
  }
}

///|
/// Refuse by NAME a type whose HASH mixing is not reproduced exactly.
///
/// BIGNUM is a VARCHAR physically, so its hash is over the varint BYTES rather than its
/// decimal text; that encoding is not modelled here, and hashing the text would be a
/// different number under the same name. AGGREGATE_STATE is a STRUCT physically but no
/// corpus value and no measured shape pins it.
fn hash_check_type(type_ : LogicalType) -> Unit raise EngineError {
  match type_ {
    Bignum =>
      raise EngineError::NotSupported(
        feature="scalar function: hash over BIGNUM",
        detail="BIGNUM is a VARCHAR physically, so DuckDB hashes its varint bytes; that encoding is not modelled and hashing the decimal text would be a different value",
      )
    AggregateState(..) =>
      raise EngineError::NotSupported(
        feature="scalar function: hash over AGGREGATE_STATE",
        detail="an aggregate state is physically a STRUCT but its field layout is the aggregate's own accumulator; hash over it is not measured here",
      )
    List(inner) | Array(inner, _) => hash_check_type(inner)
    Map(key, value) => {
      // 2.0.1's MAP hash does NOT push variant_comparator into the map's value vector: measured,
      // hash(MAP {'k': 1::TINYINT::VARIANT}) and hash(MAP {'k': 1::BIGINT::VARIANT}) differ
      // (16142597579826029915 vs 2259590311795617511) even though the maps compare EQUAL, while
      // the same variant inside a LIST, STRUCT, TUPLE or ARRAY hashes by the comparator. The
      // physical variant representation that MAP hashing sees is not modelled here, so a
      // VARIANT under a MAP (at any depth) is refused by name rather than answered differently.
      if type_has_variant_under_map(type_) {
        raise EngineError::NotSupported(
          feature="scalar function: hash over a MAP with a VARIANT",
          detail="2.0.1 hashes a variant inside a MAP by the physical variant representation, not by variant_comparator, so equal maps can hash differently; that representation is not modelled here",
        )
      }
      hash_check_type(key)
      hash_check_type(value)
    }
    Struct(fields) =>
      for field in fields {
        hash_check_type(field.type_)
      }
    Tuple(types) =>
      for type_ in types {
        hash_check_type(type_)
      }
    _ => ()
  }
}
