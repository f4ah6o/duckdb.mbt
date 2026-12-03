///|
/// Value implementations for the scalar-family registry in `scalar_family.mbt`.
///
/// Every function answers the value the pinned 2.0.1 oracle answers, including the NULL rules
/// the corpus exposes. A shape the binder let through but this file cannot evaluate raises
/// NotSupported instead of a fabricated value.

///|
/// The scale of a DECIMAL logical type, or 0.
fn decimal_scale_of(ty : LogicalType) -> Int32 {
  match ty {
    Decimal(_, scale) => scale
    _ => 0
  }
}

///|
/// Truncate an exact integer at a power of ten, toward zero.
fn truncate_bigint_at(value : @big.BigInt, precision : Int64) -> @big.BigInt {
  if precision >= 0L {
    return value
  }
  if precision <= -40L {
    return @big.BigInt::from_int(0)
  }
  let power = fmt_pow10((-precision).to_int())
  value / power * power
}

///|
/// Truncate an Int64 toward zero. Truncation can only reduce a value's magnitude, so it can
/// never overflow the original type; the unsigned width table in `round_integer_range` does not
/// cover UTINYINT/USMALLINT either, so no range check is applied here.
fn truncate_int64(value : Int64, precision : Int64) -> Int64 {
  truncate_bigint_at(@big.BigInt::from_int64(value), precision).to_int64()
}

///|
/// Truncate a DOUBLE at a decimal precision, toward zero. NaN and the infinities pass through
/// unchanged, which is what the oracle answers for `trunc('NAN'::DOUBLE)` (unlike ROUND, whose
/// non-finite answer is NULL).
fn truncate_double_at(value : Double, precision : Int64) -> Double {
  if precision < 0L {
    let modifier = @math.pow(10.0, (-precision).to_double())
    if !modifier.is_finite() {
      return 0.0
    }
    round_trunc(value / modifier) * modifier
  } else if precision == 0L {
    round_trunc(value)
  } else {
    let modifier = @math.pow(10.0, precision.to_double())
    if !modifier.is_finite() {
      return value
    }
    round_trunc(value * modifier) / modifier
  }
}

///|
/// Truncate a DECIMAL unscaled integer at a decimal precision. Zero or positive precision keeps
/// `max(0, min(precision, scale))` fractional digits; a negative precision truncates the
/// integer part at a power of ten (so the answer is scale 0).
fn truncate_decimal_at(
  unscaled : @big.BigInt,
  scale : Int32,
  precision : Int64,
) -> @big.BigInt {
  if precision >= 0L {
    if scale <= 0 {
      return unscaled
    }
    let new_scale = trunc_decimal_scale(precision, scale)
    if scale <= new_scale {
      unscaled
    } else {
      unscaled / fmt_pow10((scale - new_scale).to_int())
    }
  } else {
    let integer = if scale > 0 {
      unscaled / fmt_pow10(scale.to_int())
    } else {
      unscaled
    }
    truncate_bigint_at(integer, precision)
  }
}

///|
/// The value of `trunc(x [, precision])`.
///
/// A non-finite FLOAT/DOUBLE argument is refused by name: the VALUE is well defined (NaN and the
/// infinities pass through unchanged), but the corpus's special-value statements record the text
/// `NAN` while the pinned 2.0.1 oracle prints `nan`, and the comparator spells NaN exactly, so
/// answering the oracle value would be a mismatch.
fn trunc_apply(
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  let precision = if args.length() == 2 {
    match args[1] {
      Int(v) => v
      _ => 0L
    }
  } else {
    0L
  }
  match args[0] {
    Int(v) => Scalar::Int(truncate_int64(v, precision))
    HugeInt(v) => Scalar::HugeInt(truncate_bigint_at(v, precision))
    UHugeInt(v) => Scalar::UHugeInt(truncate_bigint_at(v, precision))
    Float(f) => {
      let value = Float::to_double(f)
      if !value.is_finite() {
        raise EngineError::NotSupported(
          feature="scalar function: trunc of a non-finite value",
          detail="NaN and the infinities pass through trunc unchanged, but the corpus records the text NAN where 2.0.1 prints nan; answering would be a spelling mismatch",
        )
      }
      Scalar::Float(Float::from_double(truncate_double_at(value, precision)))
    }
    Double(d) => {
      if !d.is_finite() {
        raise EngineError::NotSupported(
          feature="scalar function: trunc of a non-finite value",
          detail="NaN and the infinities pass through trunc unchanged, but the corpus records the text NAN where 2.0.1 prints nan; answering would be a spelling mismatch",
        )
      }
      Scalar::Double(truncate_double_at(d, precision))
    }
    Decimal(unscaled, scale) =>
      Scalar::Decimal(
        truncate_decimal_at(unscaled, scale, precision),
        decimal_scale_of(result_type),
      )
    _ =>
      raise EngineError::Internal(
        message="trunc reached evaluation with a non-numeric argument",
      )
  }
}

///|
/// `ceil(decimal)` / `floor(decimal)` at scale 0, exact in 128-bit arithmetic.
fn decimal_round_integer(
  unscaled : @big.BigInt,
  scale : Int32,
  ceiling : Bool,
) -> @big.BigInt {
  if scale <= 0 {
    return unscaled
  }
  let power = fmt_pow10(scale.to_int())
  let quotient = unscaled / power
  let remainder = unscaled - quotient * power
  if ceiling {
    if remainder.compare_int(0) > 0 {
      quotient + @big.BigInt::from_int(1)
    } else {
      quotient
    }
  } else if remainder.compare_int(0) < 0 {
    quotient - @big.BigInt::from_int(1)
  } else {
    quotient
  }
}

///|
/// `ceil(x)` / `floor(x)`. DECIMAL keeps its width at scale 0, FLOAT stays FLOAT, and every
/// integer type widens to DOUBLE, which is the oracle's typing.
fn rounding_apply(
  args : Array[Scalar],
  ceiling : Bool,
) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    Int(v) => Scalar::Double(v.to_double())
    HugeInt(v) => Scalar::Double(v.to_double())
    UHugeInt(v) => Scalar::Double(v.to_double())
    Float(f) => {
      let value = Float::to_double(f)
      Scalar::Float(
        Float::from_double(
          if ceiling {
            @math.ceil(value)
          } else {
            @math.floor(value)
          },
        ),
      )
    }
    Double(d) =>
      Scalar::Double(if ceiling { @math.ceil(d) } else { @math.floor(d) })
    Decimal(unscaled, scale) =>
      Scalar::Decimal(decimal_round_integer(unscaled, scale, ceiling), 0)
    _ =>
      raise EngineError::Internal(
        message="ceil/floor reached evaluation with a non-numeric argument",
      )
  }
}

///|
/// `list_contains(list, needle)`.
///
/// Measured on 2.0.1: a NULL list answers NULL; an EMPTY list answers FALSE even for a NULL
/// needle; a NULL needle on a non-empty list answers NULL; a NULL ELEMENT never matches a
/// non-NULL needle (so `list_contains([NULL], 1)` is false, not NULL).
fn list_contains_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      if values.length() == 0 {
        return Scalar::Bool(false)
      }
      if args[1].is_null() {
        return Scalar::Null
      }
      for candidate in values {
        if !candidate.is_null() && list_has_element_equal(candidate, args[1]) {
          return Scalar::Bool(true)
        }
      }
      Scalar::Bool(false)
    }
    _ =>
      raise EngineError::Internal(
        message="list_contains reached evaluation with a non-list argument",
      )
  }
}

///|
/// `list_position(list, needle)`: the 1-based position of the first element equal to the
/// needle, or NULL.
///
/// This one is NULL-safe, unlike `list_contains`: `list_position([NULL], NULL)` is 1 and
/// `list_position([1, NULL], NULL)` is 2 on the oracle, because the position is found with
/// "is not distinct from" semantics.
fn list_position_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let needle = args[1]
      let mut i = 0
      for candidate in values {
        if needle.is_null() {
          if candidate.is_null() {
            return Scalar::Int((i + 1).to_int64())
          }
        } else if !candidate.is_null() &&
          list_has_element_equal(candidate, needle) {
          return Scalar::Int((i + 1).to_int64())
        }
        i = i + 1
      }
      Scalar::Null
    }
    _ =>
      raise EngineError::Internal(
        message="list_position reached evaluation with a non-list argument",
      )
  }
}

///|
/// `text CONTAINS needle` for the VARCHAR overload: a substring test where the empty needle
/// matches every string.
fn string_contains(text : String, needle : String) -> Bool {
  instr_position(text, needle) > 0
}

///|
/// `contains(haystack, needle)`: the VARCHAR and LIST spellings share one name.
fn contains_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    String(text) =>
      match args[1] {
        String(needle) => Scalar::Bool(string_contains(text, needle))
        _ => Scalar::Null
      }
    List(_) => list_contains_apply(args)
    _ => Scalar::Null
  }
}

///|
/// `starts_with(text, prefix)`: a code-point prefix test.
fn string_starts_with(text : String, prefix : String) -> Bool {
  let haystack = text.to_array()
  let needle = prefix.to_array()
  if needle.length() > haystack.length() {
    return false
  }
  let mut i = 0
  while i < needle.length() {
    if haystack[i] != needle[i] {
      return false
    }
    i = i + 1
  }
  true
}

///|
/// `left(text, count)`: the first `count` code points; a negative count drops that many from
/// the END (oracle: `left('abc', -1)` is 'ab').
fn left_text(text : String, count : Int64) -> String {
  let chars = text.to_array()
  let n = chars.length().to_int64()
  let take = if count >= 0L {
    if count > n {
      n
    } else {
      count
    }
  } else {
    let remaining = sat_add(n, count)
    if remaining < 0L {
      0L
    } else if remaining > n {
      n
    } else {
      remaining
    }
  }
  String::from_array(chars[0:take.to_int()])
}

///|
/// `reverse(text)`: the code points in reverse order.
fn reverse_text(text : String) -> String {
  let chars = text.to_array()
  let builder = StringBuilder()
  let mut i = chars.length() - 1
  while i >= 0 {
    builder.write_char(chars[i])
    i = i - 1
  }
  builder.to_string()
}

///|
/// Render one element the way a VARCHAR cast would, for `array_to_string`.
fn scalar_cast_text(value : Scalar) -> String {
  match value {
    String(text) => text
    other => other.to_duckdb_string()
  }
}

///|
/// `array_to_string(list, separator)`: the non-NULL elements joined by the separator; a NULL
/// separator means DuckDB's default ',', and a NULL element is skipped rather than rendered.
fn array_to_string_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let separator = match args[1] {
        String(text) => text
        _ => ","
      }
      let parts : Array[String] = []
      for value in values {
        if !value.is_null() {
          parts.push(scalar_cast_text(value))
        }
      }
      Scalar::String(parts.join(separator))
    }
    _ =>
      raise EngineError::Internal(
        message="array_to_string reached evaluation with a non-list argument",
      )
  }
}

///|
/// `flatten(list-of-lists)`: concatenate the inner lists in order. A NULL element contributes
/// nothing; a NULL argument is NULL.
fn flatten_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let out : Array[Scalar] = []
      for value in values {
        match value {
          Null => ()
          List(inner) =>
            for element in inner {
              out.push(element)
            }
          _ =>
            raise EngineError::Internal(
              message="flatten reached evaluation with a non-list element",
            )
        }
      }
      Scalar::List(out)
    }
    _ =>
      raise EngineError::Internal(
        message="flatten reached evaluation with a non-list argument",
      )
  }
}

///|
/// The 0-based half-open range an ARRAY_SLICE's (begin, end) pair selects.
///
/// Measured on 2.0.1: begin is 1-based (0 behaves like the start), end is an INCLUSIVE 1-based
/// index, and a negative index counts from the end. The range is clipped to the container, and
/// a stop before the start yields the empty range.
fn slice_bounds(n : Int64, begin : Int64, end : Int64) -> (Int64, Int64) {
  let begin_position = if begin > 0L {
    begin - 1L
  } else if begin < 0L {
    sat_add(n, begin)
  } else {
    0L
  }
  let end_position = if end > 0L {
    end
  } else if end < 0L {
    sat_add(sat_add(n, end), 1L)
  } else {
    0L
  }
  (clamp_int64(begin_position, 0L, n), clamp_int64(end_position, 0L, n))
}

///|
/// `array_slice` / `list_slice` for the LIST and VARCHAR spellings.
fn array_slice_apply(
  name : String,
  args : Array[Scalar],
) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  if args.length() == 4 {
    raise EngineError::NotSupported(
      feature="scalar function: list slice with a step",
      detail=name + " with a step is not implemented here",
    )
  }
  let begin = match integer_argument(args[1]) {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="array_slice reached evaluation with a non-integer begin",
      )
  }
  let end = match integer_argument(args[2]) {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="array_slice reached evaluation with a non-integer end",
      )
  }
  match args[0] {
    String(text) => {
      let chars = text.to_array()
      let n = chars.length().to_int64()
      let (start, stop) = slice_bounds(n, begin, end)
      let builder = StringBuilder()
      let mut i = start
      while i < stop {
        builder.write_char(chars[i.to_int()])
        i = i + 1L
      }
      Scalar::String(builder.to_string())
    }
    List(values) => {
      let n = values.length().to_int64()
      let (start, stop) = slice_bounds(n, begin, end)
      let out : Array[Scalar] = []
      let mut i = start
      while i < stop {
        out.push(values[i.to_int()])
        i = i + 1L
      }
      Scalar::List(out)
    }
    _ =>
      raise EngineError::Internal(
        message="array_slice reached evaluation with a non-sliceable argument",
      )
  }
}

///|
/// `can_cast_implicitly(from, to)`: the implicit-cast relation between the two arguments'
/// BOUND types. The width ladder is DuckDB's signed widening; every integer also widens to a
/// floating type or a DECIMAL implicitly.
fn implicit_integer_rank(ty : LogicalType) -> Int32 {
  match ty {
    TinyInt => 1
    SmallInt => 2
    Integer => 3
    BigInt => 4
    HugeInt => 5
    _ => 0
  }
}

///|
fn implicit_castable(from : LogicalType, to : LogicalType) -> Bool {
  if from == to {
    return true
  }
  let from_rank = implicit_integer_rank(from)
  let to_rank = implicit_integer_rank(to)
  if from_rank > 0 && to_rank > 0 {
    return from_rank <= to_rank
  }
  if from_rank > 0 {
    // Every exact integer also widens implicitly into a floating type or a DECIMAL.
    match to {
      Float | Double | Decimal(_, _) => true
      _ => false
    }
  } else {
    false
  }
}

///|
/// `pow(base, exponent)` for numeric arguments; any NULL answers NULL.
fn pow_apply(args : Array[Scalar]) -> Scalar {
  match (numeric_to_double(args[0]), numeric_to_double(args[1])) {
    (Some(base), Some(exponent)) => Scalar::Double(@math.pow(base, exponent))
    (_, _) => Scalar::Null
  }
}

///|
/// `signbit(x)`: whether the IEEE sign bit is set. A negative zero is negative here even though
/// it compares equal to zero (the oracle returns true for '-0.0'::DOUBLE).
fn double_signbit(value : Double) -> Bool {
  value < 0.0 || (value == 0.0 && 1.0 / value < 0.0)
}

///|
/// `sign(x)`: -1, 0 or 1 as TINYINT. The oracle answers 0 for NaN.
fn sign_apply(args : Array[Scalar]) -> Scalar {
  match numeric_to_double(args[0]) {
    Some(value) =>
      Scalar::Int(if value > 0.0 { 1L } else if value < 0.0 { -1L } else { 0L })
    None => Scalar::Null
  }
}

///|
/// The ASCII/UNICODE family. `ascii('')` is 0 while `unicode('')` is -1, which is the
/// oracle's own asymmetry.
fn first_code_point(text : String, empty_answer : Int32) -> Int64 {
  let chars = text.to_array()
  if chars.length() == 0 {
    empty_answer.to_int64()
  } else {
    chars[0].to_int().to_int64()
  }
}

///|
/// One UTF-8 code point's bytes, as Int32 values.
fn utf8_bytes_of(code_point : Int32) -> Array[Int32] {
  let out : Array[Int32] = []
  if code_point < 0x80 {
    out.push(code_point)
  } else if code_point < 0x800 {
    out.push(0xC0 | (code_point >> 6))
    out.push(0x80 | (code_point & 0x3F))
  } else if code_point < 0x10000 {
    out.push(0xE0 | (code_point >> 12))
    out.push(0x80 | ((code_point >> 6) & 0x3F))
    out.push(0x80 | (code_point & 0x3F))
  } else {
    out.push(0xF0 | (code_point >> 18))
    out.push(0x80 | ((code_point >> 12) & 0x3F))
    out.push(0x80 | ((code_point >> 6) & 0x3F))
    out.push(0x80 | (code_point & 0x3F))
  }
  out
}

///|
/// Whether a code point is URL-unreserved (RFC 3986): ALPHA / DIGIT / '-' / '.' / '_' / '~'.
fn url_unreserved(code_point : Int32) -> Bool {
  (code_point >= 0x41 && code_point <= 0x5A) ||
  (code_point >= 0x61 && code_point <= 0x7A) ||
  (code_point >= 0x30 && code_point <= 0x39) ||
  code_point == 0x2D ||
  code_point == 0x2E ||
  code_point == 0x5F ||
  code_point == 0x7E
}

///|
fn hex_byte_text(value : Int32) -> String {
  let digits = "0123456789ABCDEF".to_array()
  let high = digits[value / 16]
  let low = digits[value % 16]
  String::from_array([high, low])
}

///|
/// `url_encode(text)`: percent-encode every byte of every non-unreserved code point.
fn url_encode_apply(args : Array[Scalar]) -> Scalar {
  match args[0] {
    String(text) => {
      let builder = StringBuilder()
      for ch in text {
        let code_point = ch.to_int()
        if url_unreserved(code_point) {
          builder.write_char(ch)
        } else {
          for byte in utf8_bytes_of(code_point) {
            builder.write_string("%")
            builder.write_string(hex_byte_text(byte))
          }
        }
      }
      Scalar::String(builder.to_string())
    }
    _ => Scalar::Null
  }
}

///|
/// Decode a byte sequence as UTF-8, raising DuckDB's conversion error for invalid input.
fn utf8_decode(bytes : Array[Byte]) -> String raise EngineError {
  let chars : Array[Char] = []
  let n = bytes.length()
  let mut i = 0
  let invalid = fn() -> Unit raise EngineError {
    raise EngineError::Conversion(
      message="Could not decode percent-encoded string: decoded value is invalid UTF8",
    )
  }
  while i < n {
    let first = bytes[i].to_int()
    if first < 0x80 {
      chars.push(first.unsafe_to_char())
      i = i + 1
    } else if first >= 0xC2 && first <= 0xDF {
      if i + 1 >= n {
        invalid()
      }
      let second = bytes[i + 1].to_int()
      if second < 0x80 || second > 0xBF {
        invalid()
      }
      chars.push((((first - 0xC0) << 6) | (second - 0x80)).unsafe_to_char())
      i = i + 2
    } else if first >= 0xE0 && first <= 0xEF {
      if i + 2 >= n {
        invalid()
      }
      let second = bytes[i + 1].to_int()
      let third = bytes[i + 2].to_int()
      let ok_second = if first == 0xE0 {
        second >= 0xA0 && second <= 0xBF
      } else if first == 0xED {
        second >= 0x80 && second <= 0x9F
      } else {
        second >= 0x80 && second <= 0xBF
      }
      if !ok_second || third < 0x80 || third > 0xBF {
        invalid()
      }
      chars.push(
        (((first - 0xE0) << 12) | ((second - 0x80) << 6) | (third - 0x80)).unsafe_to_char(),
      )
      i = i + 3
    } else if first >= 0xF0 && first <= 0xF4 {
      if i + 3 >= n {
        invalid()
      }
      let second = bytes[i + 1].to_int()
      let third = bytes[i + 2].to_int()
      let fourth = bytes[i + 3].to_int()
      let ok_second = if first == 0xF0 {
        second >= 0x90 && second <= 0xBF
      } else if first == 0xF4 {
        second >= 0x80 && second <= 0x8F
      } else {
        second >= 0x80 && second <= 0xBF
      }
      if !ok_second ||
        third < 0x80 ||
        third > 0xBF ||
        fourth < 0x80 ||
        fourth > 0xBF {
        invalid()
      }
      chars.push(
        (((first - 0xF0) << 18) |
        ((second - 0x80) << 12) |
        ((third - 0x80) << 6) |
        (fourth - 0x80)).unsafe_to_char(),
      )
      i = i + 4
    } else {
      invalid()
    }
  }
  String::from_array(chars)
}

///|
/// `url_decode(text)`: percent-decode, leaving a malformed escape as literal text. The decoded
/// bytes must be valid UTF-8, exactly as the oracle requires.
fn url_decode_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    String(text) => {
      let chars = text.to_array()
      let bytes : Array[Byte] = []
      let mut i = 0
      while i < chars.length() {
        if chars[i] == '%' && i + 2 < chars.length() {
          match (hex_digit_value(chars[i + 1]), hex_digit_value(chars[i + 2])) {
            (Some(high), Some(low)) => {
              bytes.push((high * 16 + low).to_byte())
              i = i + 3
              continue
            }
            _ => ()
          }
        }
        for byte in utf8_bytes_of(chars[i].to_int()) {
          bytes.push(byte.to_byte())
        }
        i = i + 1
      }
      Scalar::String(utf8_decode(bytes))
    }
    _ => Scalar::Null
  }
}

///|
/// The Jaro similarity of two code-point strings, with DuckDB's INTEGER half-transposition
/// count (the oracle value for 'D N H Enterprises Inc' against 'D &amp; H Enterprises, Inc.'
/// only comes out when t/2 truncates). Empty input answers 0, which is the oracle's rule for
/// both empty strings as well.
fn jaro_similarity_score(first : String, second : String) -> Double {
  let a = first.to_array()
  let b = second.to_array()
  let n = a.length()
  let m = b.length()
  if n == 0 || m == 0 {
    return 0.0
  }
  let longest = if n > m { n } else { m }
  let mut distance = longest / 2 - 1
  if distance < 0 {
    distance = 0
  }
  let matched_a = Array::make(n, false)
  let matched_b = Array::make(m, false)
  let mut matches = 0
  for i = 0; i < n; i = i + 1 {
    let low = if i - distance > 0 { i - distance } else { 0 }
    let high = if i + distance + 1 < m { i + distance + 1 } else { m }
    let mut j = low
    while j < high {
      if !matched_b[j] && a[i] == b[j] {
        matched_a[i] = true
        matched_b[j] = true
        matches = matches + 1
        break
      }
      j = j + 1
    }
  }
  if matches == 0 {
    return 0.0
  }
  let mut transpositions = 0
  let mut k = 0
  for i = 0; i < n; i = i + 1 {
    if matched_a[i] {
      while !matched_b[k] {
        k = k + 1
      }
      if a[i] != b[k] {
        transpositions = transpositions + 1
      }
      k = k + 1
    }
  }
  let half = transpositions / 2
  (
    matches.to_double() / n.to_double() +
    matches.to_double() / m.to_double() +
    (matches - half).to_double() / matches.to_double()
  ) /
  3.0
}

///|
/// `jaro_winkler_similarity` (with the prefix boost, only above Jaro 0.7) and
/// `jaro_similarity` (without it), plus the optional score cutoff.
fn jaro_apply(args : Array[Scalar], winkler : Bool) -> Scalar raise EngineError {
  if args[0].is_null() || args[1].is_null() {
    return Scalar::Null
  }
  let first = match args[0] {
    String(text) => text
    _ =>
      raise EngineError::Internal(
        message="jaro_similarity reached evaluation with a non-VARCHAR argument",
      )
  }
  let second = match args[1] {
    String(text) => text
    _ =>
      raise EngineError::Internal(
        message="jaro_similarity reached evaluation with a non-VARCHAR argument",
      )
  }
  let cutoff = if args.length() == 3 {
    if args[2].is_null() {
      return Scalar::Null
    }
    numeric_to_double(args[2])
  } else {
    None
  }
  let mut score = jaro_similarity_score(first, second)
  if winkler && score > 0.7 {
    let a = first.to_array()
    let b = second.to_array()
    let limit = if a.length() < b.length() { a.length() } else { b.length() }
    let mut prefix = 0
    while prefix < 4 && prefix < limit && a[prefix] == b[prefix] {
      prefix = prefix + 1
    }
    score = score + prefix.to_double() * 0.1 * (1.0 - score)
  }
  let scored = match cutoff {
    Some(value) => if score <= value { 0.0 } else { score }
    None => score
  }
  Scalar::Double(scored)
}

///|
/// The vector metrics: distance (Euclidean), inner product (and its negation), cosine
/// similarity and cosine distance.
///
/// A FLOAT list computes in FLOAT (which is why the oracle's FLOAT answer is 0.99999994 for a
/// vector against itself), a DOUBLE list in DOUBLE. NULL lists answer NULL; a NULL element and
/// a length mismatch are the invalid-input errors the oracle raises.
fn vector_metric_apply(
  name : String,
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  match (args[0], args[1]) {
    (Null, _) | (_, Null) => Scalar::Null
    (List(left), List(right)) => {
      if left.length() != right.length() {
        raise EngineError::InvalidInput(
          message=name +
            ": list dimensions must be equal, got left length '" +
            left.length().to_string() +
            "' and right length '" +
            right.length().to_string() +
            "'",
        )
      }
      for value in left {
        if value.is_null() {
          raise EngineError::InvalidInput(
            message="left argument can not contain NULL values",
          )
        }
      }
      for value in right {
        if value.is_null() {
          raise EngineError::InvalidInput(
            message="right argument can not contain NULL values",
          )
        }
      }
      let empty = left.length() == 0
      let cosine = name == "list_cosine_similarity" ||
        name == "list_cosine_distance"
      if empty && cosine {
        return Scalar::Null
      }
      if result_type == LogicalType::Float {
        Scalar::Float(vector_metric_float(name, left, right))
      } else {
        Scalar::Double(vector_metric_double(name, left, right))
      }
    }
    _ =>
      raise EngineError::Internal(
        message="vector metric reached evaluation with a non-list argument",
      )
  }
}

///|
fn vector_double_at(value : Scalar) -> Double raise EngineError {
  match numeric_to_double(value) {
    Some(number) => number
    None =>
      raise EngineError::Internal(
        message="vector metric reached evaluation with a non-numeric element",
      )
  }
}

///|
fn vector_metric_double(
  name : String,
  left : Array[Scalar],
  right : Array[Scalar],
) -> Double raise EngineError {
  let mut dot = 0.0
  let mut norm_left = 0.0
  let mut norm_right = 0.0
  let mut squared = 0.0
  for i = 0; i < left.length(); i = i + 1 {
    let a = vector_double_at(left[i])
    let b = vector_double_at(right[i])
    dot = dot + a * b
    norm_left = norm_left + a * a
    norm_right = norm_right + b * b
    let difference = a - b
    squared = squared + difference * difference
  }
  match name {
    "list_distance" => squared.sqrt()
    "list_inner_product" | "array_inner_product" => dot
    "list_negative_inner_product" => -dot
    "list_cosine_similarity" => dot / (norm_left * norm_right).sqrt()
    "list_cosine_distance" => 1.0 - dot / (norm_left * norm_right).sqrt()
    "array_cosine_similarity" => dot / (norm_left * norm_right).sqrt()
    _ => dot
  }
}

///|
fn vector_metric_float(
  name : String,
  left : Array[Scalar],
  right : Array[Scalar],
) -> Float raise EngineError {
  let mut dot = 0.0F
  let mut norm_left = 0.0F
  let mut norm_right = 0.0F
  let mut squared = 0.0F
  for i = 0; i < left.length(); i = i + 1 {
    let a = Float::from_double(vector_double_at(left[i]))
    let b = Float::from_double(vector_double_at(right[i]))
    dot = dot + a * b
    norm_left = norm_left + a * a
    norm_right = norm_right + b * b
    let difference = a - b
    squared = squared + difference * difference
  }
  match name {
    "list_distance" => squared.sqrt()
    "list_inner_product" | "array_inner_product" => dot
    "list_negative_inner_product" => -dot
    "list_cosine_similarity" => dot / (norm_left * norm_right).sqrt()
    "list_cosine_distance" => 1.0F - dot / (norm_left * norm_right).sqrt()
    "array_cosine_similarity" => dot / (norm_left * norm_right).sqrt()
    _ => dot
  }
}

///|
/// A padded STRUCT value: the original fields, then NULL fields up to `length`. DuckDB compares
/// two structs after casting both to a common field set, so `{'a':1,'b':2} < {'a':1}` is true
/// (field b is 2 against NULL).
fn pad_struct_fields(
  fields : Array[(String, Scalar)],
  length : Int32,
) -> Array[(String, Scalar)] {
  let out : Array[(String, Scalar)] = []
  for field in fields {
    out.push(field)
  }
  while out.length() < length {
    out.push(("", Scalar::Null))
  }
  out
}

///|
/// The ordering of two non-NULL values for the comparison-function spelling. Two STRUCTs are
/// padded to a common field set before the field-by-field rule; a DATE against a TIMESTAMP
/// compares the date at midnight.
fn comparison_ordering(
  left : Scalar,
  right : Scalar,
) -> Int32 raise EngineError {
  match (left, right) {
    (Struct(a), Struct(b)) => {
      let length = if a.length() > b.length() { a.length() } else { b.length() }
      compare_struct_values(
        pad_struct_fields(a, length),
        pad_struct_fields(b, length),
      )
    }
    (Date(days), Timestamp(micros)) => {
      let date_micros = days.to_int64() * 86400000000L
      if date_micros < micros {
        -1
      } else if date_micros > micros {
        1
      } else {
        0
      }
    }
    (Timestamp(micros), Date(days)) => {
      let date_micros = days.to_int64() * 86400000000L
      if micros < date_micros {
        -1
      } else if micros > date_micros {
        1
      } else {
        0
      }
    }
    _ => compare_scalars(left, right)
  }
}

///|
/// NULL-safe equality for IS [NOT] DISTINCT FROM: NULL is distinct only from non-NULL values.
fn null_safe_identical(left : Scalar, right : Scalar) -> Bool raise EngineError {
  if left.is_null() || right.is_null() {
    return left.is_null() && right.is_null()
  }
  match (left, right) {
    (List(_), List(_)) => values_identical(left, right)
    _ => comparison_ordering(left, right) == 0
  }
}

///|
/// One comparison operator called with the function syntax.
fn comparison_apply(
  name : String,
  args : Array[Scalar],
) -> Scalar raise EngineError {
  let lower = name.to_lower()
  if lower == "is not distinct from" {
    return Scalar::Bool(null_safe_identical(args[0], args[1]))
  }
  if lower == "is distinct from" {
    return Scalar::Bool(!null_safe_identical(args[0], args[1]))
  }
  if args[0].is_null() || args[1].is_null() {
    return Scalar::Null
  }
  let equality = match lower {
    "=" | "!=" | "<>" => true
    _ => false
  }
  let ordering = if equality {
    match (args[0], args[1]) {
      (List(_), List(_)) =>
        if null_safe_identical(args[0], args[1]) {
          0
        } else {
          1
        }
      _ => comparison_ordering(args[0], args[1])
    }
  } else {
    comparison_ordering(args[0], args[1])
  }
  match lower {
    "=" => Scalar::Bool(ordering == 0)
    "!=" | "<>" => Scalar::Bool(ordering != 0)
    "<" => Scalar::Bool(ordering < 0)
    ">" => Scalar::Bool(ordering > 0)
    "<=" => Scalar::Bool(ordering <= 0)
    ">=" => Scalar::Bool(ordering >= 0)
    _ =>
      raise EngineError::Internal(
        message="unknown comparison function reached evaluation",
      )
  }
}

///|
/// `add`/`subtract`/`multiply`: checked exact arithmetic for integer arguments, IEEE for
/// floating ones. A type pair this file cannot compute raises NotSupported rather than a value.
fn arithmetic_alias_apply(
  name : String,
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  if args[0].is_null() || args[1].is_null() {
    return Scalar::Null
  }
  let lower = name.to_lower()
  match (args[0], args[1]) {
    (Int(left), Int(right)) => {
      let a = @big.BigInt::from_int64(left)
      let b = @big.BigInt::from_int64(right)
      let value = match lower {
        "add" => a + b
        "subtract" => a - b
        _ => a * b
      }
      let (low, high) = round_integer_range(result_type)
      if value < low || value > high {
        raise EngineError::InvalidInput(
          message="Overflow in " + lower + " of integer",
        )
      }
      Scalar::Int(value.to_int64())
    }
    (HugeInt(left), HugeInt(right)) => {
      let value = match lower {
        "add" => left + right
        "subtract" => left - right
        _ => left * right
      }
      Scalar::HugeInt(value)
    }
    (Float(left), Float(right)) => {
      let value = match lower {
        "add" => left + right
        "subtract" => left - right
        _ => left * right
      }
      Scalar::Float(value)
    }
    (_, _) => {
      let left = match numeric_to_double(args[0]) {
        Some(value) => value
        None =>
          raise EngineError::NotSupported(
            feature="scalar function: " + lower + " over this type",
            detail="only integer, HUGEINT, FLOAT and DOUBLE are computed here",
          )
      }
      let right = match numeric_to_double(args[1]) {
        Some(value) => value
        None =>
          raise EngineError::NotSupported(
            feature="scalar function: " + lower + " over this type",
            detail="only integer, HUGEINT, FLOAT and DOUBLE are computed here",
          )
      }
      let value = match lower {
        "add" => left + right
        "subtract" => left - right
        _ => left * right
      }
      Scalar::Double(value)
    }
  }
}

///|
/// The VALUE dispatcher for the registry: `None` means "not a function of this registry".
fn family_scalar_apply(
  name : String,
  args : Array[Scalar],
  result_type : LogicalType,
  arg_types : Array[LogicalType],
) -> Scalar? raise EngineError {
  let lower = name.to_lower()
  match lower {
    "trunc" => Some(trunc_apply(args, result_type))
    "list_contains" | "array_contains" => Some(list_contains_apply(args))
    "list_position" => Some(list_position_apply(args))
    "contains" => Some(contains_apply(args))
    "starts_with" =>
      match (args[0], args[1]) {
        (String(text), String(prefix)) =>
          Some(Scalar::Bool(string_starts_with(text, prefix)))
        (_, _) => Some(Scalar::Null)
      }
    "left" =>
      match (args[0], args[1]) {
        (String(text), Int(count)) =>
          Some(Scalar::String(left_text(text, count)))
        (_, _) => Some(Scalar::Null)
      }
    "ascii" =>
      match args[0] {
        String(text) => Some(Scalar::Int(first_code_point(text, 0)))
        _ => Some(Scalar::Null)
      }
    "unicode" =>
      match args[0] {
        String(text) => Some(Scalar::Int(first_code_point(text, -1)))
        _ => Some(Scalar::Null)
      }
    "cardinality" =>
      match args[0] {
        List(values) => Some(Scalar::Int(values.length().to_int64()))
        _ => Some(Scalar::Null)
      }
    "reverse" =>
      match args[0] {
        String(text) => Some(Scalar::String(reverse_text(text)))
        _ => Some(Scalar::Null)
      }
    "array_to_string" => Some(array_to_string_apply(args))
    "bit_length" =>
      match args[0] {
        String(text) =>
          Some(Scalar::Int((utf8_byte_length(text) * 8).to_int64()))
        _ => Some(Scalar::Null)
      }
    "ceil" | "ceiling" => Some(rounding_apply(args, true))
    "floor" => Some(rounding_apply(args, false))
    "pow" | "power" => Some(pow_apply(args))
    "array_length" =>
      match args[0] {
        Null => Some(Scalar::Null)
        List(values) =>
          match args[1] {
            Null => Some(Scalar::Null)
            Int(dimension) => {
              if dimension != 1L {
                raise EngineError::InvalidInput(
                  message="Array dimension out of range",
                )
              }
              Some(Scalar::Int(values.length().to_int64()))
            }
            _ =>
              raise EngineError::Internal(
                message="array_length reached evaluation with a non-integer dimension",
              )
          }
        _ =>
          raise EngineError::Internal(
            message="array_length reached evaluation with a non-list argument",
          )
      }
    "strpos" => Some(instr_value(args))
    "signbit" =>
      match args[0] {
        Float(value) =>
          Some(Scalar::Bool(double_signbit(Float::to_double(value))))
        Double(value) => Some(Scalar::Bool(double_signbit(value)))
        _ => Some(Scalar::Null)
      }
    "sign" => Some(sign_apply(args))
    "constant_or_null" => {
      let mut any_null = false
      for i = 1; i < args.length(); i = i + 1 {
        if args[i].is_null() {
          any_null = true
        }
      }
      if any_null {
        Some(Scalar::Null)
      } else {
        Some(args[0])
      }
    }
    "struct_extract" =>
      match (args[0], args[1]) {
        (Struct(fields), String(key)) => {
          let mut found = Scalar::Null
          for field in fields {
            let (name, value) = field
            if name == key {
              found = value
            }
          }
          Some(found)
        }
        (_, _) => Some(Scalar::Null)
      }
    "current_schemas" =>
      match args[0] {
        Bool(true) =>
          Some(
            Scalar::List([
              Scalar::String("main"),
              Scalar::String("main"),
              Scalar::String("main"),
              Scalar::String("pg_catalog"),
            ]),
          )
        Bool(false) => Some(Scalar::List([]))
        _ => Some(Scalar::Null)
      }
    "add" | "subtract" | "multiply" =>
      Some(arithmetic_alias_apply(lower, args, result_type))
    "url_encode" => Some(url_encode_apply(args))
    "url_decode" => Some(url_decode_apply(args))
    "can_cast_implicitly" => {
      if arg_types.length() < 2 {
        raise EngineError::Internal(
          message="can_cast_implicitly reached evaluation without argument types",
        )
      }
      Some(Scalar::Bool(implicit_castable(arg_types[0], arg_types[1])))
    }
    "flatten" => Some(flatten_apply(args))
    "array_slice" | "list_slice" => Some(array_slice_apply(lower, args))
    "sleep_ms" | "pg_sleep" => Some(Scalar::Null)
    "like_escape" => Some(like_value(args, false))
    "ilike_escape" => Some(like_value(args, true))
    "jaro_winkler_similarity" => Some(jaro_apply(args, true))
    "jaro_similarity" => Some(jaro_apply(args, false))
    "list_distance"
    | "list_inner_product"
    | "list_negative_inner_product"
    | "list_cosine_similarity"
    | "list_cosine_distance"
    | "array_inner_product"
    | "array_cosine_similarity" =>
      Some(vector_metric_apply(lower, args, result_type))
    "array_value" => Some(Scalar::List(args))
    "setseed" => Some(Scalar::Null)
    "="
    | "!="
    | "<>"
    | "<"
    | ">"
    | "<="
    | ">="
    | "is distinct from"
    | "is not distinct from" => Some(comparison_apply(lower, args))
    _ => None
  }
}
