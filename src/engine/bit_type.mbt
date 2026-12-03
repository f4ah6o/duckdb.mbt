///|
/// BIT (bitstring) values.
///
/// The payload is the canonical bit TEXT (`String`), stored in a VARCHAR column: every
/// operation implemented here is defined on the bit sequence itself, and rendering it is the
/// same text. The logical type `Bit` is what keeps a BIT value from being treated as VARCHAR --
/// casts to BLOB and to the integers parse the bits, and a function that does not list BIT in
/// its type rule is a binder error. The representation is stated as a limit: it is not a packed
/// bitmap, so a BIT column costs one string per row.

///|
/// The canonical payload text. The empty bitstring is the one-bit zero: measured on 2.0.1,
/// `''::BIT` renders `0`, bit_length is 1 and it equals `'0'::BIT`.
pub fn bit_text_canonical(text : String) -> String {
  if text == "" {
    "0"
  } else {
    text
  }
}

///|
/// The bit text of a BIT scalar, or a loud failure when the payload is not text.
pub fn bit_value_text(value : Scalar) -> String raise EngineError {
  match value {
    Scalar::String(text) => bit_text_canonical(text)
    Scalar::Null => "0"
    _ =>
      raise EngineError::Internal(
        message="a BIT value reached evaluation without a bit-text payload",
      )
  }
}

///|
/// Convert VARCHAR to BIT. Only `0` and `1` are accepted; the empty string is the one-bit zero
/// (oracle-checked). Any other character is DuckDB's conversion error.
pub fn cast_varchar_to_bit(value : Scalar) -> Scalar raise EngineError {
  match value {
    Scalar::Null => Scalar::Null
    Scalar::String(text) => {
      let mut out = ""
      for ch in text {
        if ch == '0' || ch == '1' {
          out = out + ch.to_string()
        } else {
          raise EngineError::Conversion(
            message="Invalid character encountered in string -> bit conversion: '" +
              ch.to_string() +
              "'",
          )
        }
      }
      Scalar::String(bit_text_canonical(out))
    }
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to BIT from a value",
        detail="only VARCHAR and BLOB sources are converted to BIT",
      )
  }
}

///|
/// Convert BLOB to BIT: every byte contributes eight bits, most significant first. An EMPTY BLOB
/// is a conversion error (oracle: `''::BLOB::BIT` is `Conversion Error: Cannot cast empty BLOB
/// to BIT`), which is exactly what makes TRY_CAST answer NULL for it.
pub fn cast_blob_to_bit(value : Scalar) -> Scalar raise EngineError {
  match value {
    Scalar::Null => Scalar::Null
    Scalar::Blob(bytes) => {
      if bytes.length() == 0 {
        raise EngineError::Conversion(message="Cannot cast empty BLOB to BIT")
      }
      let sb = StringBuilder()
      for byte in bytes {
        let byte_value = byte.to_int()
        let mut shift = 7
        while shift >= 0 {
          if ((byte_value >> shift) & 1) == 1 {
            sb.write_char('1')
          } else {
            sb.write_char('0')
          }
          shift = shift - 1
        }
      }
      Scalar::String(sb.to_string())
    }
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to BIT from a value",
        detail="only VARCHAR and BLOB sources are converted to BIT",
      )
  }
}

///|
/// BIT to BLOB: the bits are LEFT-padded to a whole byte and read most significant first
/// (oracle: `'0101'::BIT::BLOB` is `\x05` and `'1010'` is `\x0A`).
pub fn bit_to_blob(value : Scalar) -> Scalar raise EngineError {
  match value {
    Scalar::Null => Scalar::Null
    Scalar::String(text) => {
      let bits = bit_text_canonical(text)
      let padding = (8 - bits.length() % 8) % 8
      let bytes : Array[Byte] = []
      let mut current = 0
      let mut filled = 0
      let mut padded = 0
      while padded < padding {
        current = current * 2
        filled = filled + 1
        padded = padded + 1
      }
      for ch in bits {
        let bit = if ch == '1' { 1 } else { 0 }
        current = current * 2 + bit
        filled = filled + 1
        if filled == 8 {
          bytes.push(current.to_byte())
          current = 0
          filled = 0
        }
      }
      Scalar::Blob(Bytes::from_array(bytes))
    }
    _ =>
      raise EngineError::Internal(
        message="a BIT to BLOB cast received a non-bit payload",
      )
  }
}

///|
/// The fixed bit width of an integer logical type, or 0 when the type is not one this engine
/// converts to or from BIT.
fn bit_integer_width(type_ : LogicalType) -> Int32 {
  match type_ {
    TinyInt | UTinyInt => 8
    SmallInt | USmallInt => 16
    Integer | UInteger => 32
    BigInt | UBigInt => 64
    _ => 0
  }
}

///|
/// 2^n as an exact BigInt, for two's-complement arithmetic on 64-bit payloads.
fn bit_pow2(n : Int32) -> @big.BigInt {
  let mut value = @big.BigInt::from_int64(1L)
  let two = @big.BigInt::from_int64(2L)
  for i = 0; i < n; i = i + 1 {
    let _ = i
    value = value.mul(two)
  }
  value
}

///|
/// The low `width` bits of an exact integer, most significant first.
fn bit_bigint_to_bits(value : @big.BigInt, width : Int32) -> String {
  let zero = @big.BigInt::from_int64(0L)
  let two = @big.BigInt::from_int64(2L)
  let bits : Array[Char] = Array::make(width.to_int(), '0')
  let mut current = value
  let mut index = width - 1
  while index >= 0 {
    let remainder = current.mod(two)
    if remainder.compare(zero) != 0 {
      bits[index.to_int()] = '1'
    }
    current = current.div(two)
    index = index - 1
  }
  let sb = StringBuilder()
  for ch in bits {
    sb.write_char(ch)
  }
  sb.to_string()
}

///|
/// An integer scalar as a BIT of its own TYPE's width, in two's complement:
/// `5::TINYINT::BIT` is `00000101` and `(-1)::TINYINT::BIT` is `11111111` (oracle-checked).
pub fn integer_to_bit(
  value : Scalar,
  type_ : LogicalType,
) -> Scalar raise EngineError {
  let width = bit_integer_width(type_)
  if width == 0 {
    raise EngineError::NotSupported(
      feature="CAST to BIT from " + type_.sql_name(),
      detail="only the 64-bit and narrower integer types, VARCHAR and BLOB are converted to BIT",
    )
  }
  match value {
    Scalar::Null => Scalar::Null
    Scalar::Int(v) => {
      let mut wide = @big.BigInt::from_int64(v)
      // Reinterpret a negative value as its unsigned two's complement at the type's width (for
      // a 64-bit value that is 2^64 + v, which Int64 cannot hold).
      if v < 0L {
        wide = wide.add(bit_pow2(width))
      }
      Scalar::String(bit_bigint_to_bits(wide, width))
    }
    // UBigInt stores its payload as UHUGEINT, and its 64-bit pattern is the value itself.
    Scalar::UHugeInt(v) => Scalar::String(bit_bigint_to_bits(v, width))
    _ =>
      raise EngineError::Internal(
        message="an integer-to-BIT cast received a non-integer payload",
      )
  }
}

///|
/// A BIT as an integer of the target type, or DuckDB's conversion error when the bits do not
/// fit: `'11111111'::BIT::TINYINT` is -1 (the eight bits ARE the target width), `'1'::BIT` is 1
/// (a shorter string is not sign-extended), and nine bits into TINYINT is out of range.
pub fn bit_to_integer(
  value : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  let width = bit_integer_width(target)
  if width == 0 {
    raise EngineError::NotSupported(
      feature="CAST from BIT to " + target.sql_name(),
      detail="only the 64-bit and narrower integer types, VARCHAR and BLOB are converted from BIT",
    )
  }
  match value {
    Scalar::Null => Scalar::Null
    Scalar::String(text) => {
      let bits = bit_text_canonical(text)
      if bits.length() > width {
        raise EngineError::Conversion(
          message="Bitstring doesn't fit inside of " + target.sql_name(),
        )
      }
      let two = @big.BigInt::from_int64(2L)
      let mut magnitude = @big.BigInt::from_int64(0L)
      for ch in bits {
        magnitude = magnitude.mul(two)
        if ch == '1' {
          magnitude = magnitude.add(@big.BigInt::from_int64(1L))
        }
      }
      // A bitstring that FILLS the target width is a two's-complement pattern; a shorter one is
      // a plain magnitude (measured: '1'::BIT::TINYINT is 1, not -1).
      if bits.length() == width && bits[0] == '1' {
        magnitude = magnitude.sub(bit_pow2(width))
      }
      match target {
        UBigInt =>
          if magnitude.compare(@big.BigInt::from_int64(9223372036854775807L)) >
            0 {
            Scalar::UHugeInt(magnitude)
          } else {
            Scalar::Int(bit_bigint_to_int64(magnitude))
          }
        _ => Scalar::Int(bit_bigint_to_int64(magnitude))
      }
    }
    _ =>
      raise EngineError::Internal(
        message="a BIT-to-integer cast received a non-bit payload",
      )
  }
}

///|
/// A BigInt as Int64, or a conversion failure when it is outside the range.
fn bit_bigint_to_int64(value : @big.BigInt) -> Int64 raise EngineError {
  match (Some(@str.parse_int64(value.to_string())) catch { _ => None }) {
    Some(parsed) => parsed
    None =>
      raise EngineError::Conversion(message="integer value is out of range")
  }
}

///|
/// How many one bits the text holds.
pub fn bit_count_text(text : String) -> Int64 {
  let mut count = 0L
  for ch in bit_text_canonical(text) {
    if ch == '1' {
      count = count + 1L
    }
  }
  count
}

///|
/// `get_bit(bitstring, index)`: the bit at `index`, counting from the LEFT (oracle: index 0 of
/// `010110` is 0 and index 1 is 1). An index outside the string is an invalid-argument error.
pub fn bit_get(
  value : Scalar,
  index_value : Scalar,
) -> Scalar raise EngineError {
  match (value, index_value) {
    (Scalar::Null, _) | (_, Scalar::Null) => Scalar::Null
    (Scalar::String(text), Scalar::Int(index)) => {
      let bits = bit_text_canonical(text)
      if index < 0L || index >= bits.length().to_int64() {
        raise EngineError::InvalidInput(
          message="bit index " +
            index.to_string() +
            " out of valid range (0.." +
            (bits.length() - 1).to_string() +
            ")",
        )
      }
      let ch = bits[index.to_int()]
      Scalar::Int(if ch == '1' { 1L } else { 0L })
    }
    _ =>
      raise EngineError::Internal(
        message="get_bit received values that are not a bitstring and an integer",
      )
  }
}

///|
/// `BIT_AND`/`BIT_OR`/`BIT_XOR` over two bitstrings. DuckDB requires EQUAL lengths (measured:
/// OR of a 4-bit and a 5-bit string is `Cannot OR bit strings of different sizes`).
pub fn bit_binary_text(
  op : String,
  left : String,
  right : String,
) -> String raise EngineError {
  let a = bit_text_canonical(left)
  let b = bit_text_canonical(right)
  if a.length() != b.length() {
    raise EngineError::InvalidInput(
      message="Cannot " + op + " bit strings of different sizes",
    )
  }
  let sb = StringBuilder()
  for i = 0; i < a.length(); i = i + 1 {
    let x = a[i] == '1'
    let y = b[i] == '1'
    let bit = match op {
      "AND" => x && y
      "OR" => x || y
      _ => x != y
    }
    sb.write_char(if bit { '1' } else { '0' })
  }
  sb.to_string()
}

///|
/// `bitstring_agg(arg [, min, max])`: a bitstring whose LEFT-most bit is `min` and whose
/// right-most bit is `max`, with a set bit for every argument value. The default range is the
/// observed min and max of the group (DuckDB reads them from the scan statistics; for a table
/// built by CREATE TABLE AS the observed extremes are the same numbers). A range longer than
/// INT32_MAX is DuckDB's out-of-range error.
pub fn bitstring_agg_text(
  values : Array[Scalar],
  explicit_range : Scalar?,
) -> Scalar raise EngineError {
  if values.is_empty() {
    return Scalar::Null
  }
  let mut min_value = 0L
  let mut max_value = 0L
  let mut found = false
  for value in values {
    match value {
      Scalar::Int(v) =>
        if !found {
          min_value = v
          max_value = v
          found = true
        } else {
          if v < min_value {
            min_value = v
          }
          if v > max_value {
            max_value = v
          }
        }
      _ =>
        raise EngineError::NotSupported(
          feature="bitstring_agg over a non-integer value",
          detail="only the integer types up to 64 bits are aggregated",
        )
    }
  }
  match explicit_range {
    Some(Scalar::List(range)) =>
      if range.length() == 2 {
        match (range[0], range[1]) {
          (Scalar::Int(low), Scalar::Int(high)) => {
            min_value = low
            max_value = high
          }
          _ =>
            raise EngineError::Binder(
              message="bitstring_agg's min and max must be integer values",
            )
        }
      }
    _ => ()
  }
  let span = @big.BigInt::from_int64(max_value)
    .sub(@big.BigInt::from_int64(min_value))
    .add(@big.BigInt::from_int64(1L))
  let limit = @big.BigInt::from_int64(2147483647L)
  if span.compare(limit) > 0 {
    raise EngineError::Conversion(
      message="The range between min and max value (" +
        min_value.to_string() +
        " <-> " +
        max_value.to_string() +
        ") is too large for bitstring aggregation",
    )
  }
  let length = bit_bigint_to_int64(span).to_int()
  let bits : Array[Char] = Array::make(length, '0')
  for value in values {
    match value {
      Scalar::Int(v) => {
        let index = v - min_value
        if index >= 0L && index < length.to_int64() {
          bits[index.to_int()] = '1'
        }
      }
      _ => ()
    }
  }
  let sb = StringBuilder()
  for ch in bits {
    sb.write_char(ch)
  }
  Scalar::String(sb.to_string())
}
