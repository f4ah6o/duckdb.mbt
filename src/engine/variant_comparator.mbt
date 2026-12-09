///|
/// The byte-comparable encoding of a VARIANT that DuckDB 2.0.1's HASH hashes.
///
/// 2.0.1 pushes `variant_comparator` into HASH: for a non-NULL VARIANT value it computes the
/// comparator's byte-comparable encoding and hashes those bytes (`HashBytes`), and for a NULL
/// value the ordinary validity rule gives NULL_HASH. This file reproduces that encoding, so
/// `hash(v)` is the byte-identical 2.0.1 value, not merely a value that agrees with the
/// comparator's equality.
///
/// How the encoding is pinned: DuckDB 2.0.1 exposes the encoding itself as the scalar function
/// `variant_comparator(VARIANT) -> BLOB`, and the identity
/// `hash(v) = hash(variant_comparator(v))` holds on every probe below (measured with
/// `@duckdb/node-api` 2.0.1; e.g. `hash(1::TINYINT::VARIANT)` and
/// `hash(variant_comparator(1::TINYINT::VARIANT))` are both 2153693735294362390). The layout
/// below is read off that function for every variant rank this engine can produce, and the
/// expected hashes in `variant_comparator_wbtest.mbt` are the oracle's own output.
///
/// Layout, one leading rank byte then a rank-specific body:
///
///   * BOOLEAN 0x01: one byte, 0x00 FALSE / 0x01 TRUE.
///   * NUMBER  0x02: sign byte 0x00 negative / 0x01 zero / 0x02 positive. Zero is the two bytes
///     `02 01`. Otherwise the significant decimal digits (trailing zeros removed), each stored
///     as digit+1, terminated by 0x00, with the decimal exponent E (the power of ten of the
///     leading digit) stored in an 8-byte big-endian field `2^63 + E` before the digits. A
///     negative value is the bitwise complement of the positive body. This is what folds every
///     integer width, DECIMAL and BIGNUM into one order: 1, 1.00, 1::BIGNUM all encode
///     `02 02 80 00 00 00 00 00 00 00 02 00`.
///   * REAL    0x03: 8-byte sortable key. ±0 is 0x8000000000000000 (so -0.0 = 0.0), +inf is
///     0xFFFFFFFFFFFFFFFE, NaN is 0xFFFFFFFFFFFFFFFF, -inf is 0; otherwise the IEEE bits with
///     the sign bit set for a positive value and every bit flipped for a negative one.
///   * STRING  0x04: each UTF-8 byte + 1, then 0x00. The +1 keeps 0x00 free as the terminator;
///     UTF-8 never contains an 0xFF byte, so the increment cannot wrap.
///   * BLOB    0x05: raw bytes with 0x00 and 0x01 escaped as `01 00` / `01 01`, then 0x00.
///   * UUID    0x06: the 16-byte natural big-endian value.
///   * DATE / TIMESTAMP 0x07 and TIMESTAMPTZ 0x08: 16-byte big-endian `2^127 + nanos`.
///   * TIME    0x09: 8-byte big-endian `2^63 + nanos`.
///   * INTERVAL 0x0B: the normalized (months, days, micros) fields, each offset by half its
///     range: 4-byte `months + 2^31`, 4-byte `days + 2^31`, 8-byte `micros + 2^63`.
///   * LIST / ARRAY 0x0E and OBJECT 0x0F: the elements (objects: string-sorted keys first, each
///     key stored as a STRING body without the rank byte) then 0x00. A nested NULL is the
///     one-byte rank 0x10.
///
/// TIME WITH TIME ZONE (0x0A) is refused by name: its encoder is a dedicated sort-key
/// transform, and this engine's variant comparator already refuses to order two TIMETZ
/// variants for the same reason (an unmeasured key), so hashing one would be a value nothing
/// else here can compare against.

///|
/// The nested-null rank byte of a value INSIDE a variant list or object.
///
/// A top-level NULL VARIANT is SQL NULL and hashes as NULL_HASH; a NULL nested in a container
/// is a VALUE with this rank, which sorts after every other rank. The two cases are different
/// on purpose: `hash(NULL::VARIANT) = hash(NULL)` while `hash([NULL]::VARIANT)` hashes a list
/// whose element is the rank byte below.
let variant_null_rank : Byte = b'\x10'

///|
/// Append `bytes` to `out`.
fn variant_push_bytes(out : Array[Byte], bytes : Bytes) -> Unit {
  let mut i = 0
  while i < bytes.length() {
    out.push(bytes[i])
    i = i + 1
  }
}

///|
/// Append `value` as an 8-byte big-endian unsigned integer.
fn variant_push_u64(out : Array[Byte], value : UInt64) -> Unit {
  variant_push_bytes(out, @big.BigInt::from_uint64(value).to_octets(length=8))
}

///|
/// Append `value` as a 4-byte big-endian unsigned integer.
fn variant_push_u32(out : Array[Byte], value : Int64) -> Unit {
  variant_push_bytes(out, @big.BigInt::from_int64(value).to_octets(length=4))
}

///|
/// Append one decimal digit of a NUMBER as digit+1, so a stored byte is never 0x00.
fn variant_push_digit(out : Array[Byte], digit : Int32) -> Unit {
  out.push((digit + 1).to_byte())
}

///|
/// Encode a NUMBER-rank value: integers of every width, DECIMAL and BIGNUM.
///
/// The value is exact (`exact_decimal_parts`), so a DECIMAL and an integer with the same value
/// produce the same digits and exponent, which is why they hash equally.
fn variant_encode_number(
  out : Array[Byte],
  value : Scalar,
) -> Unit raise EngineError {
  match exact_decimal_parts(value) {
    None =>
      raise EngineError::Internal(
        message="a value outside the NUMBER rank reached the variant NUMBER encoding",
      )
    Some((unscaled, scale)) => {
      if unscaled.is_zero() {
        out.push(b'\x02')
        out.push(b'\x01')
        return
      }
      let negative = unscaled.compare_int(0) < 0
      let text = unscaled.abs().to_string()
      let chars = text.to_array()
      // The significant digits are the decimal text without its trailing zeros; the exponent
      // of the leading digit is unchanged by that removal.
      let mut end = chars.length()
      while end > 1 && chars[end - 1] == '0' {
        end = end - 1
      }
      let exponent = chars.length().to_int64() - 1L - scale.to_int64()
      // The exponent of the leading digit, made sortable by the half-range offset: 2^63 + E
      // (measured: 2^63 for E = 0, 2^63 - 1 for E = -1, 2^63 + 256 for E = 256).
      let wide = @big.BigInt::from_int64(1L)
        .shl(63)
        .add(@big.BigInt::from_int64(exponent))
      let body : Array[Byte] = []
      variant_push_bytes(body, wide.to_octets(length=8))
      let mut i = 0
      while i < end {
        variant_push_digit(body, chars[i].to_int() - '0'.to_int())
        i = i + 1
      }
      body.push(b'\x00')
      out.push(b'\x02')
      if negative {
        out.push(b'\x00')
        for byte in body {
          out.push((255 - byte.to_int()).to_byte())
        }
      } else {
        out.push(b'\x02')
        for byte in body {
          out.push(byte)
        }
      }
    }
  }
}

///|
/// The 8-byte sortable key of a REAL-rank value.
///
/// DuckDB reserves sentinels so the encoding is a total order: NaN is the largest key, +inf
/// sits just below it and -inf just above every negative finite value, and ±0 share
/// 0x8000000000000000 (measured on 2.0.1: -0.0::DOUBLE::VARIANT = 0.0::DOUBLE::VARIANT is TRUE
/// and their comparator encodings are identical). Everything else is the IEEE bit pattern with
/// the sign bit set for a positive value and all bits flipped for a negative one.
fn variant_real_key_bytes(value : Scalar) -> UInt64 {
  let number = match value {
    Double(d) => d
    Float(f) => Float::to_double(f)
    _ => 0.0
  }
  if number.is_nan() {
    0xFFFFFFFFFFFFFFFFUL
  } else if number.is_inf() {
    if number < 0.0 {
      0UL
    } else {
      0xFFFFFFFFFFFFFFFEUL
    }
  } else if number == 0.0 {
    0x8000000000000000UL
  } else {
    let bits = number.reinterpret_as_uint64()
    if bits >> 63 == 1UL {
      bits.lnot()
    } else {
      bits | 0x8000000000000000UL
    }
  }
}

///|
/// Append a STRING body: every UTF-8 byte + 1, then 0x00.
fn variant_push_string_body(out : Array[Byte], text : String) -> Unit {
  let bytes = @utf8.encode(text)
  let mut i = 0
  while i < bytes.length() {
    out.push((bytes[i].to_int() + 1).to_byte())
    i = i + 1
  }
  out.push(b'\x00')
}

///|
/// Append a BLOB body: raw bytes, with 0x00 and 0x01 escaped so 0x00 stays the terminator.
fn variant_push_blob_body(out : Array[Byte], bytes : Bytes) -> Unit {
  let mut i = 0
  while i < bytes.length() {
    let byte = bytes[i].to_int()
    if byte <= 1 {
      out.push(b'\x01')
      out.push(byte.to_byte())
    } else {
      out.push(bytes[i])
    }
    i = i + 1
  }
  out.push(b'\x00')
}

///|
/// The nanosecond count of a DATE/TIMESTAMP-rank value.
///
/// A DATE is midnight of that day; TIMESTAMP is microseconds and every unit-specific
/// timestamp scales to nanoseconds. The count is 128-bit because a date near the calendar limit
/// times nanoseconds-per-day does not fit 64 bits.
fn variant_timestamp_encoding_nanos(
  value : Scalar,
) -> @big.BigInt raise EngineError {
  let nanos_per_micro = @big.BigInt::from_int64(1000L)
  match value {
    Date(days) =>
      @big.BigInt::from_int64(days.to_int64()).mul(
        @big.BigInt::from_int64(86400000000000L),
      )
    Timestamp(micros) => @big.BigInt::from_int64(micros).mul(nanos_per_micro)
    Temporal(kind~, value~, ..) =>
      match kind {
        TimestampSeconds =>
          @big.BigInt::from_int64(value).mul(
            @big.BigInt::from_int64(1000000000L),
          )
        TimestampMilliseconds =>
          @big.BigInt::from_int64(value).mul(@big.BigInt::from_int64(1000000L))
        TimestampNanoseconds => @big.BigInt::from_int64(value)
        TimestampTzMicros => @big.BigInt::from_int64(value).mul(nanos_per_micro)
        TimestampTzNanos => @big.BigInt::from_int64(value)
        _ =>
          raise EngineError::Internal(
            message="a non-timestamp temporal value reached the variant TIMESTAMP encoding",
          )
      }
    _ =>
      raise EngineError::Internal(
        message="a non-timestamp value reached the variant TIMESTAMP encoding",
      )
  }
}

///|
/// The nanosecond count of a TIME-rank value.
fn variant_time_encoding_nanos(value : Scalar) -> Int64 raise EngineError {
  match value {
    Temporal(kind~, value~, ..) =>
      match kind {
        TimeMicros => value * 1000L
        TimeNanos => value
        _ =>
          raise EngineError::Internal(
            message="a non-TIME temporal value reached the variant TIME encoding",
          )
      }
    _ =>
      raise EngineError::Internal(
        message="a non-TIME value reached the variant TIME encoding",
      )
  }
}

///|
/// Encode one value into `out`, appending the rank byte and its body.
///
/// Nested `Variant` wrappers are removed first: a variant never holds a variant in DuckDB, and
/// a container built from variant-typed elements may still carry the boxed form.
fn variant_encode(out : Array[Byte], value : Scalar) -> Unit raise EngineError {
  match variant_unwrap(value) {
    // A union reaches a variant as its active member (DuckDB's variant of a UNION is the
    // member value), so the encoding is the member's.
    UnionValue(value~, ..) => variant_encode(out, value)
    Null => out.push(variant_null_rank)
    Bool(flag) => {
      out.push(b'\x01')
      out.push(if flag { b'\x01' } else { b'\x00' })
    }
    Int(_) | HugeInt(_) | UHugeInt(_) | Bignum(_) | Decimal(_, _) =>
      variant_encode_number(out, value)
    Float(_) | Double(_) => {
      out.push(b'\x03')
      variant_push_u64(out, variant_real_key_bytes(value))
    }
    String(text) => {
      out.push(b'\x04')
      variant_push_string_body(out, text)
    }
    // An enum reaches a variant as its label text, so it encodes in the STRING rank. The arm
    // keeps the encoding total for a payload built by a caller that skipped that cast.
    Enum(labels~, index~) => {
      out.push(b'\x04')
      variant_push_string_body(out, labels[index.to_int()])
    }
    Blob(bytes) => {
      out.push(b'\x05')
      variant_push_blob_body(out, bytes)
    }
    Uuid(id) => {
      out.push(b'\x06')
      variant_push_bytes(out, id.to_octets(length=16))
    }
    Date(_) | Timestamp(_) => {
      out.push(b'\x07')
      let nanos = variant_timestamp_encoding_nanos(value)
      let offset = nanos.add(@big.BigInt::from_int64(1L).shl(127))
      variant_push_bytes(out, offset.to_octets(length=16))
    }
    Temporal(kind~, ..) =>
      match kind {
        TimestampSeconds | TimestampMilliseconds | TimestampNanoseconds => {
          out.push(b'\x07')
          let nanos = variant_timestamp_encoding_nanos(value)
          let offset = nanos.add(@big.BigInt::from_int64(1L).shl(127))
          variant_push_bytes(out, offset.to_octets(length=16))
        }
        TimestampTzMicros | TimestampTzNanos => {
          out.push(b'\x08')
          let nanos = variant_timestamp_encoding_nanos(value)
          let offset = nanos.add(@big.BigInt::from_int64(1L).shl(127))
          variant_push_bytes(out, offset.to_octets(length=16))
        }
        TimeMicros | TimeNanos => {
          out.push(b'\x09')
          let nanos = variant_time_encoding_nanos(value)
          variant_push_u64(
            out,
            0x8000000000000000UL + nanos.reinterpret_as_uint64(),
          )
        }
        // The TIMETZ sort key is not modelled; see the file header.
        TimeTzMicros =>
          raise EngineError::NotSupported(
            feature="hash over a VARIANT holding a TIME WITH TIME ZONE",
            detail="DuckDB encodes a variant TIMETZ with a dedicated sort key, and this engine's variant comparator refuses to order two TIMETZ variants because that key was not pinned here",
          )
      }
    Interval(interval) => {
      out.push(b'\x0b')
      let (months, days, micros) = hash_interval_fields(interval)
      variant_push_u32(out, months.to_int64() + 2147483648L)
      variant_push_u32(out, days.to_int64() + 2147483648L)
      variant_push_bytes(
        out,
        @big.BigInt::from_int64(micros)
        .add(@big.BigInt::from_int64(1L).shl(63))
        .to_octets(length=8),
      )
    }
    // A TUPLE encodes as an ARRAY in DuckDB (ROW(1,2)::VARIANT equals [1,2]::VARIANT).
    List(items) | Tuple(items) => {
      out.push(b'\x0e')
      for item in items {
        variant_encode(out, item)
      }
      out.push(b'\x00')
    }
    Struct(entries) => {
      out.push(b'\x0f')
      for entry in sorted_variant_entries(entries) {
        let (name, field_value) = entry
        variant_push_string_body(out, name)
        variant_encode(out, field_value)
      }
      out.push(b'\x00')
    }
    // A MAP is refused as a VARIANT input by cast_scalar, and its variant rule (DuckDB encodes
    // it as an OBJECT) was not measured here; a nested one is refused rather than guessed.
    Map(_) =>
      raise EngineError::NotSupported(
        feature="hash over a VARIANT holding a MAP",
        detail="DuckDB encodes a variant MAP as an OBJECT and this engine's variant value does not carry a map's key/value types, so the encoding was not pinned",
      )
    AggregateState(..) =>
      raise EngineError::Internal(
        message="an aggregate state reached the variant encoding, but casting one to VARIANT is refused",
      )
    // `variant_unwrap` removes every Variant wrapper, so this arm is unreachable.
    Variant(_) =>
      raise EngineError::Internal(
        message="a variant wrapper survived variant_unwrap",
      )
  }
}

///|
/// The hash of one VARIANT value: `HashBytes` of its byte-comparable encoding.
///
/// A top-level NULL is SQL NULL (DuckDB's `variant_comparator` answers NULL and HASH's validity
/// rule gives NULL_HASH), which the caller handles; a NULL payload here would be a bug and
/// hashes as NULL_HASH anyway so a boxed NULL variant can never disagree with `hash(NULL)`.
fn hash_variant_value(value : Scalar) -> UInt64 raise EngineError {
  match variant_unwrap(value) {
    Null => hash_null
    inner => {
      let out : Array[Byte] = []
      variant_encode(out, inner)
      hash_bytes(Bytes::from_array(out))
    }
  }
}
