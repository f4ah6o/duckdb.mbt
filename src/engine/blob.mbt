///|
/// Render BLOB bytes exactly as `CAST(blob AS VARCHAR)` does in DuckDB 2.0.1.
///
/// Oracle-checked against the pinned library, byte by byte: a printable ASCII byte
/// (0x20..0x7E) is written verbatim EXCEPT `'` (0x27) and `\` (0x5C), which are written as
/// `\x27` and `\x5C`; every other byte is written as `\xNN` with UPPER-case hex digits.
/// The escape marker itself must never appear raw, and a raw quote would make the text
/// ambiguous inside a nested value, which is why those two printable bytes are escaped.
///
/// The mapping is injective: a literal `\` in the output always begins an escape, so two
/// different blobs never render to the same text. That is what lets the renderer double as
/// the stable canonical form used for grouping and set-operation deduplication.
pub fn blob_text(bytes : Bytes) -> String {
  let sb = StringBuilder()
  for b in bytes {
    let value = b.to_int()
    let backslash = '\\'.to_int()
    let quote = '\''.to_int()
    if value >= 0x20 && value <= 0x7e && value != quote && value != backslash {
      sb.write_char(value.unsafe_to_char())
    } else {
      sb.write_view("\\x")
      sb.write_char(blob_hex_digit(value / 16))
      sb.write_char(blob_hex_digit(value % 16))
    }
  }
  sb.to_string()
}

///|
/// One UPPER-case hex digit, the spelling DuckDB's blob renderer uses.
fn blob_hex_digit(n : Int32) -> Char {
  if n < 10 {
    ('0'.to_int() + n).unsafe_to_char()
  } else {
    ('A'.to_int() + n - 10).unsafe_to_char()
  }
}

///|
/// Decode DuckDB's BLOB escape syntax from a VARCHAR value.
///
/// Measured on 2.0.1, the only escape is `\xHH` with EXACTLY two hex digits: `\x41` is the
/// byte 0x41, `\\` is an error (a backslash is not self-escaping), `\x4` and `\xZZ` are
/// errors, and a raw byte above 0x7F is an error because every non-ASCII byte must be
/// escaped. The failures are CONVERSION errors, so `TRY_CAST` answers NULL for them while a
/// plain cast does not: both behaviours are the oracle's.
pub fn blob_from_varchar(text : String) -> Bytes raise EngineError {
  let chars = text.to_array()
  let out : Array[Byte] = []
  let n = chars.length()
  let mut i = 0
  while i < n {
    let ch = chars[i]
    if ch == '\\' {
      // DuckDB requires the `x` and BOTH hex digits; a shorter tail is reported as an
      // unterminated escape at the end of the blob, exactly as the oracle does.
      if i + 3 >= n {
        raise EngineError::Conversion(
          message="Invalid hex escape code encountered in string -> blob conversion of string \"" +
            text +
            "\": unterminated escape code at end of blob",
        )
      }
      let token = blob_escape_token(chars, i)
      if chars[i + 1] != 'x' {
        raise EngineError::Conversion(
          message="Invalid hex escape code encountered in string -> blob conversion of string \"" +
            text +
            "\": " +
            token,
        )
      }
      match (hex_digit_value(chars[i + 2]), hex_digit_value(chars[i + 3])) {
        (Some(high), Some(low)) => out.push((high * 16 + low).to_byte())
        _ =>
          raise EngineError::Conversion(
            message="Invalid hex escape code encountered in string -> blob conversion of string \"" +
              text +
              "\": " +
              token,
          )
      }
      i = i + 4
    } else {
      let value = ch.to_int()
      if value > 0x7f {
        raise EngineError::Conversion(
          message="Invalid byte encountered in STRING -> BLOB conversion of string \"" +
            text +
            "\". All non-ascii characters must be escaped with hex codes (e.g. \\xAA)",
        )
      }
      out.push(value.to_byte())
      i = i + 1
    }
  }
  Bytes::from_array(out)
}

///|
/// The four characters DuckDB quotes back in an invalid-escape message: the backslash, the
/// marker and the two digits it tried to read.
fn blob_escape_token(chars : Array[Char], start : Int32) -> String {
  let sb = StringBuilder()
  let mut i = start
  let stop = if start + 4 < chars.length() { start + 4 } else { chars.length() }
  while i < stop {
    sb.write_char(chars[i])
    i = i + 1
  }
  sb.to_string()
}

///|
/// Bytewise BLOB order, which is what DuckDB's `memcmp` gives: the first differing byte
/// decides, and a proper prefix sorts first.
///
/// Oracle-checked on 2.0.1: `''` < `'A'` < `'a'` < `'ab'` < `'\xFF'`, and
/// `'\x00'` < `'\x00\x00'`. The core library's `Compare for Bytes` is LENGTH-first, so it
/// cannot be used here: length-first would order `'ab'` before `'a'`.
pub fn blob_compare(left : Bytes, right : Bytes) -> Int32 {
  let shared = if left.length() < right.length() {
    left.length()
  } else {
    right.length()
  }
  let mut i = 0
  while i < shared {
    let a = left[i].to_int()
    let b = right[i].to_int()
    if a != b {
      return if a < b { -1 } else { 1 }
    }
    i = i + 1
  }
  left.length().compare(right.length())
}
