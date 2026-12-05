///|
/// `overlay(string PLACING replacement FROM start [FOR count])` and
/// `substring(string FROM start [FOR count])`, whose semantics are pinned against the
/// libduckdb 2.0.1 oracle.

///|
/// Whether a logical type is acceptable where a VARCHAR argument is expected.
fn varchar_argument(ty : LogicalType) -> Bool {
  match ty {
    Varchar | Null | Unknown => true
    _ => false
  }
}

///|
/// Whether a logical type is acceptable where an integer argument is expected.
fn integer_argument_type(ty : LogicalType) -> Bool {
  match ty {
    TinyInt
    | SmallInt
    | Integer
    | BigInt
    | HugeInt
    | UHugeInt
    | Null
    | Unknown => true
    _ => false
  }
}

///|
/// Saturating Int64 addition. Character positions come from BIGINT arguments, and a position
/// one past the end is as meaningful as the exact value, so wrapping would be a wrong answer
/// where saturating is the correct one.
fn sat_add(a : Int64, b : Int64) -> Int64 {
  if b > 0L && a > 9223372036854775807L - b {
    9223372036854775807L
  } else if b < 0L && a < -9223372036854775808L - b {
    -9223372036854775808L
  } else {
    a + b
  }
}

///|
fn clamp_int64(value : Int64, low : Int64, high : Int64) -> Int64 {
  if value < low {
    low
  } else if value > high {
    high
  } else {
    value
  }
}

///|
/// An integer argument as Int64, saturating at the Int64 bounds. `None` means the scalar is
/// not an integer at all, which the type rule has already refused.
fn integer_argument(value : Scalar) -> Int64? {
  match value {
    Int(v) => Some(v)
    HugeInt(v) | UHugeInt(v) =>
      if v.compare_int64(9223372036854775807L) > 0 {
        Some(9223372036854775807L)
      } else if v.compare_int64(-9223372036854775808L) < 0 {
        Some(-9223372036854775808L)
      } else {
        Some(v.to_int64())
      }
    _ => None
  }
}

///|
/// `right(string, count)`: the last `count` Unicode code points, or, for a negative count,
/// everything after the first `|count|` code points.
///
/// Oracle-checked against 2.0.1: right('abc', 1) is 'c', right('abc', 4) is 'abc',
/// right('abc', -1) is 'bc', right('abc', -4) is '', and right('🦆ab', 1) is 'b' (code
/// points, not bytes or grapheme clusters). INT64_MIN as the count saturates rather than
/// overflowing when negated, so it answers the empty string.
fn right_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match args[0] {
    String(source) => {
      let count = match integer_argument(args[1]) {
        Some(value) => value
        None =>
          raise EngineError::Internal(
            message="right was bound with a non-integer count",
          )
      }
      let chars = source.to_array()
      let length = chars.length().to_int64()
      // `start` is the first selected position, 0-based. A non-negative count selects the
      // suffix of that length; a negative count selects everything after that many leading
      // code points.
      let start = if count >= 0L {
        if count >= length {
          0L
        } else {
          length - count
        }
      } else if count == -9223372036854775808L {
        length
      } else {
        -count
      }
      let out = StringBuilder()
      let mut i = start
      while i < length {
        out.write_char(chars[i.to_int()])
        i = i + 1L
      }
      Scalar::String(out.to_string())
    }
    _ =>
      raise EngineError::Internal(
        message="right was bound with a non-VARCHAR source",
      )
  }
}

///|
/// `overlay(source, replacement, start [, count])`.
///
/// Oracle-checked rules: positions are 1-based Unicode code points; characters before
/// position 1 are prepended rather than replacing anything; a start past the end appends;
/// an omitted or negative count means `length(replacement)`; and any NULL argument answers
/// NULL.
fn overlay_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match (args[0], args[1]) {
    (String(source), String(replacement)) => {
      let start = match integer_argument(args[2]) {
        Some(v) => v
        None =>
          raise EngineError::Internal(
            message="overlay was bound with a non-integer start",
          )
      }
      let replacement_length = replacement.to_array().length().to_int64()
      let count = if args.length() == 4 {
        match integer_argument(args[3]) {
          Some(v) => if v < 0L { replacement_length } else { v }
          None =>
            raise EngineError::Internal(
              message="overlay was bound with a non-integer count",
            )
        }
      } else {
        replacement_length
      }
      let source_chars = source.to_array()
      let length = source_chars.length().to_int64()
      // Characters kept before the replacement, and the 1-based position of the first
      // character kept after it. Both are clamped into the source, which is what makes a
      // negative start prepend and a start past the end append.
      let prefix_end = clamp_int64(sat_add(start, -1L), 0L, length)
      let suffix_start = clamp_int64(sat_add(start, count), 1L, length + 1L)
      let out = StringBuilder()
      let mut i = 0L
      while i < prefix_end {
        out.write_char(source_chars[i.to_int()])
        i = i + 1L
      }
      for c in replacement {
        out.write_char(c)
      }
      let mut j = suffix_start - 1L
      while j < length {
        out.write_char(source_chars[j.to_int()])
        j = j + 1L
      }
      Scalar::String(out.to_string())
    }
    _ =>
      raise EngineError::Internal(
        message="overlay was bound with non-VARCHAR arguments",
      )
  }
}

///|
/// `chr(code_point)`: the one-character string for a Unicode code point.
///
/// Oracle-checked: DuckDB rejects negatives, anything above U+10FFFF, and the surrogate block
/// U+D800..U+DFFF with an "Invalid UTF8 Codepoint" error, so none of those can reach the
/// string builder.
fn chr_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    _ => {
      let code = match integer_argument(args[0]) {
        Some(v) => v
        None =>
          raise EngineError::Internal(
            message="chr was bound with a non-integer code point",
          )
      }
      let surrogate = code >= 55296L && code <= 57343L
      if code < 0L || code > 1114111L || surrogate {
        raise EngineError::InvalidInput(
          message="Invalid UTF8 Codepoint " + code.to_string(),
        )
      }
      // The range (including the surrogate block) is checked above, so the widening is safe.
      Scalar::String(code.to_int().unsafe_to_char().to_string())
    }
  }
}

///|
/// `repeat(text, count)`: `text` repeated `count` times. Oracle-checked: a count of zero or
/// less answers the empty string, and a NULL argument answers NULL.
fn repeat_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match args[0] {
    String(text) => {
      let count = match integer_argument(args[1]) {
        Some(v) => v
        None =>
          raise EngineError::Internal(
            message="repeat was bound with a non-integer count",
          )
      }
      if count <= 0L || text.length() == 0 {
        return Scalar::String("")
      }
      // A huge count is not a value: refuse rather than allocate until the process dies.
      let total = text.to_array().length().to_int64() * count
      if total > 16777216L {
        raise EngineError::NotSupported(
          feature="repeat longer than 16 MiB",
          detail="the result would be larger than this engine is willing to materialize",
        )
      }
      let out = StringBuilder()
      let mut i = 0L
      while i < count {
        for c in text {
          out.write_char(c)
        }
        i = i + 1L
      }
      Scalar::String(out.to_string())
    }
    // `repeat(BLOB, n)` repeats the BYTES and answers a BLOB; DuckDB renders it as the same hex
    // text, but the type is BLOB (`typeof(repeat(blob '00', 2))` is BLOB on 2.0.1).
    Blob(bytes) => {
      let count = match integer_argument(args[1]) {
        Some(v) => v
        None =>
          raise EngineError::Internal(
            message="repeat was bound with a non-integer count",
          )
      }
      if count <= 0L || bytes.length() == 0 {
        return Scalar::Blob(Bytes::make(0, b'\x00'))
      }
      let total = bytes.length().to_int64() * count
      if total > 16777216L {
        raise EngineError::NotSupported(
          feature="repeat longer than 16 MiB",
          detail="the result would be larger than this engine is willing to materialize",
        )
      }
      Scalar::Blob(bytes.repeat(count.to_int()))
    }
    _ =>
      raise EngineError::Internal(
        message="repeat was bound with a non-VARCHAR, non-BLOB source",
      )
  }
}

///|
/// The 1-based position a SUBSTRING start denotes. A negative start counts from the end,
/// and 0 stays 0 so the interval starts before the string and is clipped.
fn substring_start_position(start : Int64, length : Int64) -> Int64 {
  if start > 0L {
    start
  } else if start < 0L {
    sat_add(length + 1L, start)
  } else {
    0L
  }
}

///|
/// DuckDB's own range check on a substring offset, measured on 2.0.1: the accepted offset range
/// is [-4294967296, 4294967295], and a value outside it is an Out of Range Error rather than a
/// clipped answer.
fn substring_check_offset(offset : Int64) -> Unit raise EngineError {
  if offset > 4294967295L {
    raise EngineError::InvalidInput(
      message="Substring offset outside of supported range (> 4294967295)",
    )
  }
  if offset < -4294967296L {
    raise EngineError::InvalidInput(
      message="Substring offset outside of supported range (< -4294967296)",
    )
  }
}

///|
/// DuckDB's own range check on a substring length, measured on 2.0.1: the accepted range is
/// [-4294967296, 4294967295], checked after the offset.
fn substring_check_length(length : Int64) -> Unit raise EngineError {
  if length > 4294967295L {
    raise EngineError::InvalidInput(
      message="Substring length outside of supported range (> 4294967295)",
    )
  }
  if length < -4294967296L {
    raise EngineError::InvalidInput(
      message="Substring length outside of supported range (< -4294967296)",
    )
  }
}

///|
/// `substring(source, start [, count])`.
///
/// Oracle-checked: the interval is `[start, start + count)` over 1-based code points when the
/// count is non-negative and `[start + count, start)` when it is negative (characters to the
/// LEFT of the start), clipped to the string.
fn substring_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match args[0] {
    String(source) => {
      let raw_start = match integer_argument(args[1]) {
        Some(v) => v
        None =>
          raise EngineError::Internal(
            message="substring was bound with a non-integer start",
          )
      }
      // DuckDB checks both arguments against a 32-bit-signed-byte range before reading the
      // string: the offset must be in [-2^32, 2^32-1] and so must the length. Outside that the
      // call is an Out of Range Error, not a clipped answer -- accepting INT64_MIN as a length
      // silently produced the whole string. The offset is checked first, as DuckDB does.
      substring_check_offset(raw_start)
      let source_chars = source.to_array()
      let length = source_chars.length().to_int64()
      let position = substring_start_position(raw_start, length)
      let (from, to) = if args.length() == 3 {
        let count = match integer_argument(args[2]) {
          Some(v) => v
          None =>
            raise EngineError::Internal(
              message="substring was bound with a non-integer count",
            )
        }
        substring_check_length(count)
        if count < 0L {
          (sat_add(position, count), position)
        } else {
          (position, sat_add(position, count))
        }
      } else {
        (position, sat_add(length, 1L))
      }
      let begin = clamp_int64(from, 1L, sat_add(length, 1L))
      let end = clamp_int64(to, 1L, sat_add(length, 1L))
      let out = StringBuilder()
      let mut i = begin
      while i < end {
        out.write_char(source_chars[(i - 1L).to_int()])
        i = i + 1L
      }
      Scalar::String(out.to_string())
    }
    _ =>
      raise EngineError::Internal(
        message="substring was bound with a non-VARCHAR source",
      )
  }
}
