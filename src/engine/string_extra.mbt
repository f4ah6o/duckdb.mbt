///|
/// Small VARCHAR scalar functions: ASCII, UNICODE, BIT_LENGTH, REVERSE, LEFT, STARTS_WITH and
/// CONTAINS.
///
/// Every rule here is measured against the pinned 2.0.1 oracle:
///   * ASCII('') is 0 and UNICODE('') is -1; both answer the FIRST code point, not a byte and
///     not a grapheme (ASCII('Ω') is 937, BIT_LENGTH('€') is 24);
///   * BIT_LENGTH counts UTF-8 BYTES times eight, so it is 0 for the empty string;
///   * REVERSE reverses code points;
///   * LEFT counts code points like RIGHT: a negative count drops that many from the END
///     (LEFT('abc', -1) is 'ab');
///   * STARTS_WITH and CONTAINS propagate NULL and accept an empty needle (true).

///|
/// The first Unicode code point's value, or `empty` when the string is empty.
fn first_code_point(text : String, empty : Int64) -> Int64 {
  let chars = text.to_array()
  if chars.length() == 0 {
    empty
  } else {
    chars[0].to_int().to_int64()
  }
}

///|
/// `ascii(string)`: the code point of the first character (0 for the empty string).
fn ascii_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(text) => Scalar::Int(first_code_point(text, 0L))
    _ =>
      raise EngineError::Internal(
        message="ascii was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// `unicode(string)`: the code point of the first character (-1 for the empty string).
fn unicode_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(text) => Scalar::Int(first_code_point(text, -1L))
    _ =>
      raise EngineError::Internal(
        message="unicode was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// `bit_length(string)`: the number of UTF-8 bits, as BIGINT.
fn bit_length_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(text) => Scalar::Int(utf8_byte_length(text).to_int64() * 8L)
    _ =>
      raise EngineError::Internal(
        message="bit_length was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// `reverse(string)`: the code points in reverse order.
fn reverse_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(text) => {
      let chars = text.to_array()
      let out = StringBuilder()
      let mut i = chars.length() - 1
      while i >= 0 {
        out.write_char(chars[i])
        i = i - 1
      }
      Scalar::String(out.to_string())
    }
    _ =>
      raise EngineError::Internal(
        message="reverse was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// `left(string, count)`: the first `count` code points, or, for a negative count, everything
/// before the last `|count|` code points.
fn left_value(args : Array[Scalar]) -> Scalar raise EngineError {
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
            message="left was bound with a non-integer count",
          )
      }
      let chars = source.to_array()
      let length = chars.length().to_int64()
      let end = if count >= 0L {
        if count >= length {
          length
        } else {
          count
        }
      } else if count == -9223372036854775808L {
        0L
      } else {
        let dropped = -count
        if dropped >= length {
          0L
        } else {
          length - dropped
        }
      }
      let out = StringBuilder()
      let mut i = 0L
      while i < end {
        out.write_char(chars[i.to_int()])
        i = i + 1L
      }
      Scalar::String(out.to_string())
    }
    _ =>
      raise EngineError::Internal(
        message="left was bound with a non-VARCHAR source",
      )
  }
}

///|
/// `starts_with(string, prefix)`: NULL when either argument is NULL.
fn starts_with_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match (args[0], args[1]) {
    (Null, _) | (_, Null) => Scalar::Null
    (String(text), String(prefix)) => Scalar::Bool(text.has_prefix(prefix))
    _ =>
      raise EngineError::Internal(
        message="starts_with was bound with a non-VARCHAR argument",
      )
  }
}

///|
/// `contains(string, search)`: NULL when either argument is NULL; the empty needle is found.
fn string_contains_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match (args[0], args[1]) {
    (Null, _) | (_, Null) => Scalar::Null
    (String(text), String(needle)) =>
      Scalar::Bool(
        match text.find(needle) {
          Some(_) => true
          None => false
        },
      )
    _ =>
      raise EngineError::Internal(
        message="contains was bound with a non-VARCHAR argument pair",
      )
  }
}
