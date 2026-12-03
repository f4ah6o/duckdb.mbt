///|
/// `to_hex` / `to_binary` (with their `hex` / `bin` aliases) and `from_hex` / `from_binary`.
///
/// Measured on DuckDB 2.0.1:
///
/// * a signed 8/16/32/64-bit integer prints as its 64-bit TWO'S COMPLEMENT: the integer widths
///   are implicitly cast to BIGINT, so `to_hex(-1::TINYINT)`, `(-1::SMALLINT)`, `(-1::INTEGER)`
///   and `(-1::BIGINT)` are all 16 F's, while `to_hex(127::TINYINT)` is `7F` (leading zeros are
///   dropped);
/// * HUGEINT prints as the 128-bit two's complement (`to_hex(-1::HUGEINT)` is 32 F's);
/// * an unsigned integer prints its magnitude (`to_hex(255::UTINYINT)` is `FF`);
/// * BIGNUM prints a sign and its MAGNITUDE, not its storage bytes (`to_hex(-256::BIGNUM)` is
///   `-100`), which is why the negative BIGNUM text cannot be read back by `from_hex`;
/// * VARCHAR and BLOB print their bytes (`to_hex('abc')` is `616263`);
/// * `from_hex`/`from_binary` answer a BLOB of the parsed digits and reject a non-digit with
///   "Invalid input for hex digit" / "Invalid input for binary digit", which is what makes the
///   round trip of a negative BIGNUM an ERROR rather than a value.
///
/// The candidate list is exactly VARCHAR, BLOB, BIGINT, UBIGINT, HUGEINT, UHUGEINT and BIGNUM;
/// FLOAT/DOUBLE/DECIMAL are not in it and DuckDB reaches them through its implicit
/// floating-to-BIGNUM cast, which this engine does not implement. That argument is refused by
/// NAME here instead of being given an approximate hex.

///|
/// Uppercase text of an exact integer in the given radix.
fn hex_integer_text(value : @big.BigInt, radix : Int32) -> String {
  case_map_string(value.to_string(radix~), true)
}

///|
/// 2^bits as an exact integer, for the two's-complement renderings.
fn hex_two_to(bits : Int32) -> @big.BigInt {
  @big.BigInt::from_int(2).pow(@big.BigInt::from_int(bits))
}

///|
/// A byte's two uppercase hex digits.
fn hex_byte_text(value : Int32) -> String {
  let digits = "0123456789ABCDEF"
  let high = value / 16
  let low = value % 16
  digits[high:high + 1].to_owned() + digits[low:low + 1].to_owned()
}

///|
/// One byte as exactly eight binary digits.
fn hex_binary_byte(value : Int32) -> String {
  let out = StringBuilder()
  let mut bit = 7
  while bit >= 0 {
    out.write_string(if ((value >> bit) & 1) == 1 { "1" } else { "0" })
    bit = bit - 1
  }
  out.to_string()
}

///|
/// A byte string rendered in base 16 (two digits per byte) or base 2 (eight digits per byte).
fn hex_bytes_text(bytes : Bytes, radix : Int32) -> String {
  let out = StringBuilder()
  for i = 0; i < bytes.length(); i = i + 1 {
    let value = bytes[i].to_int()
    if radix == 16 {
      out.write_string(hex_byte_text(value))
    } else {
      out.write_string(hex_binary_byte(value))
    }
  }
  out.to_string()
}

///|
/// A BIGNUM's rendering in the given radix: a sign and its MAGNITUDE.
///
/// An unbounded integer has no width to complement into, which is why `to_hex(-256::BIGNUM)` is
/// `-100` while `to_hex(-256::HUGEINT)` is 128 bits of two's complement (oracle-checked). A
/// FLOAT or DOUBLE argument arrives here through the same rule, since DuckDB reaches them by
/// implicitly casting to BIGNUM.
fn hex_bignum_text(value : @big.BigInt, radix : Int32) -> Scalar {
  if value.compare_int(0) < 0 {
    Scalar::String("-" + hex_integer_text(value.neg(), radix))
  } else {
    Scalar::String(hex_integer_text(value, radix))
  }
}

///|
/// `to_hex(x)` / `to_binary(x)`: the measured rendering of the scalar's own variant.
fn hex_value(args : Array[Scalar], radix : Int32) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    // Signed 64-bit and narrower: sign-extend to 64 bits before rendering.
    Int(v) => {
      let exact = if v < 0L {
        @big.BigInt::from_int64(v) + hex_two_to(64)
      } else {
        @big.BigInt::from_int64(v)
      }
      Scalar::String(hex_integer_text(exact, radix))
    }
    // HUGEINT: sign-extend to 128 bits.
    HugeInt(v) => {
      let exact = if v.compare_int(0) < 0 { v + hex_two_to(128) } else { v }
      Scalar::String(hex_integer_text(exact, radix))
    }
    // UHUGEINT (and the narrower unsigned types, which are held the same way): magnitude.
    UHugeInt(v) => Scalar::String(hex_integer_text(v, radix))
    // BIGNUM is unbounded, so there is no fixed width to complement into: DuckDB writes a sign
    // and the magnitude.
    Bignum(v) => hex_bignum_text(v, radix)
    String(text) => Scalar::String(hex_bytes_text(@utf8.encode(text), radix))
    Blob(bytes) => Scalar::String(hex_bytes_text(bytes, radix))
    // A FLOAT or DOUBLE is rendered as the BIGNUM the implicit cast produces, so the digits
    // are the exact integer the floating number denotes: to_hex(2.5::FLOAT) is '2' (half to
    // even), and to_hex(1e300::DOUBLE) is the full 301-digit value in the radix. A non-finite
    // argument is that cast's Conversion error, never a hex for NaN or infinity (oracle-checked).
    Float(f) =>
      hex_bignum_text(bigint_of_double_rounded(Float::to_double(f)), radix)
    Double(d) => hex_bignum_text(bigint_of_double_rounded(d), radix)
    _ =>
      raise EngineError::Internal(
        message="to_hex was bound with an unsupported argument type",
      )
  }
}

///|
/// The value of one digit in the given radix, or `None` for a non-digit.
fn hex_digit_of_radix(ch : Char, radix : Int32) -> Int32? {
  let code = ch.to_int()
  if code >= 48 && code <= 57 {
    let digit = code - 48
    if digit < radix {
      return Some(digit)
    }
    return None
  }
  if code >= 65 && code <= 70 {
    return Some(code - 65 + 10)
  }
  if code >= 97 && code <= 102 {
    return Some(code - 97 + 10)
  }
  None
}

///|
/// `from_hex(text)` / `from_binary(text)`: parse the digits into a BLOB of whole bytes.
fn unhex_value(args : Array[Scalar], radix : Int32) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(text) => {
      let chars = text.to_array()
      let per_byte = if radix == 16 { 2 } else { 8 }
      if chars.length() == 0 {
        return Scalar::Blob(Bytes::make(0, b'\x00'))
      }
      // Reject a non-digit before producing any bytes, with DuckDB's message.
      for ch in chars {
        match hex_digit_of_radix(ch, radix) {
          Some(_) => ()
          None =>
            raise EngineError::InvalidInput(
              message="Invalid input for " +
                (if radix == 16 { "hex" } else { "binary" }) +
                " digit",
            )
        }
      }
      // The digit sequence is padded on the LEFT to a whole byte: from_hex('F') is 0x0F and
      // from_binary('101') is 0x05 (measured).
      let padding = (per_byte - chars.length() % per_byte) % per_byte
      let digit_count = padding + chars.length()
      let out : Array[Byte] = Array::make(digit_count / per_byte, b'\x00')
      let width = if radix == 16 { 4 } else { 1 }
      let mut byte_index = 0
      let mut accumulator = 0
      let mut bit = 0
      // The left padding contributes leading zero digits.
      let mut pad = 0
      while pad < padding {
        bit = bit + width
        pad = pad + 1
        if bit == 8 {
          out[byte_index] = accumulator.to_byte()
          byte_index = byte_index + 1
          accumulator = 0
          bit = 0
        }
      }
      for ch in chars {
        let digit = match hex_digit_of_radix(ch, radix) {
          Some(value) => value
          None => 0
        }
        let mut step = width - 1
        while step >= 0 {
          accumulator = accumulator * 2 + ((digit >> step) & 1)
          bit = bit + 1
          if bit == 8 {
            out[byte_index] = accumulator.to_byte()
            byte_index = byte_index + 1
            accumulator = 0
            bit = 0
          }
          step = step - 1
        }
      }
      Scalar::Blob(Bytes::from_array(out))
    }
    _ =>
      raise EngineError::Internal(
        message="from_hex was bound with a non-VARCHAR argument",
      )
  }
}
