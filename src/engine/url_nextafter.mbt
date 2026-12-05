///|
/// `url_encode` / `url_decode`, and `nextafter`.
///
/// url_encode: percent-encodes every byte outside the unreserved set `A-Z a-z 0-9 - _ . ~`,
/// with UPPERCASE hex digits. Measured: url_encode(' ') is %20, url_encode('!*()') is
/// %21%2A%28%29, url_encode('á') is %C3%A1 and url_encode('a+b') is a%2Bb.
///
/// url_decode: decodes %XX (hex case-insensitive); a partial or invalid escape stays LITERAL
/// (measured: url_decode('%') is %, url_decode('%5') is %5, url_decode('%X') is %X,
/// url_decode('%%') is %%), and '+' is NOT a space. The decoded bytes must be valid UTF-8
/// (measured: url_decode('%FF%FF%FF') is an error).

///|
/// Whether a byte is in URL_ENCODE's unreserved set.
fn url_unreserved(byte : Int32) -> Bool {
  (byte >= 65 && byte <= 90) ||
  (byte >= 97 && byte <= 122) ||
  (byte >= 48 && byte <= 57) ||
  byte == 45 ||
  byte == 95 ||
  byte == 46 ||
  byte == 126
}

///|
/// One uppercase hex digit.
fn url_hex_digit(value : Int32) -> Char {
  if value < 10 {
    (48 + value).unsafe_to_char()
  } else {
    (55 + value).unsafe_to_char()
  }
}

///|
/// Whether a character is a hex digit, and its value.
fn url_hex_value(ch : Char) -> Int32? {
  let code = ch.to_int()
  if code >= 48 && code <= 57 {
    Some(code - 48)
  } else if code >= 97 && code <= 102 {
    Some(code - 87)
  } else if code >= 65 && code <= 70 {
    Some(code - 55)
  } else {
    None
  }
}

///|
/// `url_encode(string)`.
fn url_encode_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(text) => {
      let out = StringBuilder()
      for byte in re_utf8_bytes(text) {
        if url_unreserved(byte) {
          out.write_char(byte.unsafe_to_char())
        } else {
          out.write_char('%')
          out.write_char(url_hex_digit(byte >> 4))
          out.write_char(url_hex_digit(byte & 15))
        }
      }
      Scalar::String(out.to_string())
    }
    _ =>
      raise EngineError::Internal(
        message="url_encode was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// `url_decode(string)`.
fn url_decode_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(text) => {
      let chars = text.to_array()
      let bytes : Array[Int32] = []
      let mut i = 0
      while i < chars.length() {
        let decoded = if chars[i] == '%' && i + 2 < chars.length() {
          match (url_hex_value(chars[i + 1]), url_hex_value(chars[i + 2])) {
            (Some(high), Some(low)) => Some(high * 16 + low)
            (_, _) => None
          }
        } else {
          None
        }
        match decoded {
          Some(byte) => {
            bytes.push(byte)
            i = i + 3
          }
          None => {
            // An escape that does not decode is kept as the byte it was written with.
            bytes.push(chars[i].to_int() & 255)
            i = i + 1
          }
        }
      }
      let out = StringBuilder()
      let mut pos = 0
      while pos < bytes.length() {
        match re_decode_rune(bytes, pos) {
          Some((code_point, rune_len)) => {
            out.write_char(code_point.unsafe_to_char())
            pos = pos + rune_len
          }
          None =>
            raise EngineError::InvalidInput(
              message="decoded value is invalid UTF8",
            )
        }
      }
      Scalar::String(out.to_string())
    }
    _ =>
      raise EngineError::Internal(
        message="url_decode was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// The smallest positive subnormal of a DOUBLE, as its bit pattern.
fn double_smallest_subnormal() -> Double {
  1L.reinterpret_as_double()
}

///|
/// `nextafter(x, y)`: the next representable DOUBLE in the direction of y. Measured on 2.0.1:
/// nextafter(99.0, 1.0) < 99, nextafter(99.0, 99.0) = 99, nextafter(99.0, 100.0) > 99, and
/// stepping away and back answers 99 again.
fn nextafter_double(x : Double, y : Double) -> Double {
  if x != x || y != y {
    return x + y
  }
  if x == y {
    return x
  }
  if x == 0.0 {
    // Both zeros are 0.0 here; the direction alone decides the result's sign.
    let smallest = double_smallest_subnormal()
    return if y > 0.0 { smallest } else { -smallest }
  }
  let bits = x.reinterpret_as_int64()
  let towards_larger = y > x
  let step = if towards_larger == (bits >= 0L) { 1L } else { -1L }
  (bits + step).reinterpret_as_double()
}

///|
/// FLOAT's twin of nextafter_double; the bit pattern is 32-bit.
fn nextafter_float(x : Float, y : Float) -> Float {
  let a = Float::to_double(x)
  let b = Float::to_double(y)
  if a != a || b != b {
    return Float::from_double(a + b)
  }
  if a == b {
    return x
  }
  if a == 0.0 {
    let smallest = Float::reinterpret_from_int(1)
    return if b > 0.0 { smallest } else { -smallest }
  }
  let bits = Float::reinterpret_as_int(x)
  let towards_larger = b > a
  let step = if towards_larger == (bits >= 0) { 1 } else { -1 }
  Float::reinterpret_from_int(bits + step)
}

///|
/// Apply `nextafter` at the bound result type: FLOAT stays FLOAT, everything else is DOUBLE.
fn nextafter_value(args : Array[Scalar], result_type : LogicalType) -> Scalar {
  match (numeric_to_double(args[0]), numeric_to_double(args[1])) {
    (Some(x), Some(y)) =>
      if result_type == LogicalType::Float {
        Scalar::Float(
          nextafter_float(Float::from_double(x), Float::from_double(y)),
        )
      } else {
        Scalar::Double(nextafter_double(x, y))
      }
    (_, _) => Scalar::Null
  }
}
