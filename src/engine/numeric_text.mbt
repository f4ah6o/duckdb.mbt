///|
/// Exact numeric-text parsing and exact floating-point-to-integer rounding.
///
/// These conversions are the precision boundary of the engine: a VARCHAR or DOUBLE source must
/// produce exactly the digits DuckDB produces, or the answer is a plausible wrong value. Every
/// rule here is oracle-checked against DuckDB 2.0.1 (see the tests in
/// `numeric_text_wbtest.mbt`); nothing is routed through MoonBit's `Double` formatter.

///|
/// 2^128-1: UHUGEINT's maximum.
fn uhugeint_max_value() -> @big.BigInt {
  @big.BigInt::from_int64(1L).shl(128).sub(@big.BigInt::from_int64(1L))
}

///|
/// 2^127-1: HUGEINT's maximum.
fn hugeint_max_value() -> @big.BigInt {
  @big.BigInt::from_int64(1L).shl(127).sub(@big.BigInt::from_int64(1L))
}

///|
/// 2^64-1: UBIGINT's maximum.
fn ubigint_max_value() -> @big.BigInt {
  @big.BigInt::from_int64(1L).shl(64).sub(@big.BigInt::from_int64(1L))
}

///|
/// Number of decimal digits in the magnitude of `value` (0 for zero).
fn decimal_digit_count(value : @big.BigInt) -> Int32 {
  if value.is_zero() {
    return 0
  }
  value.abs().to_string().length().to_int()
}

///|
/// The exact value of a DOUBLE rounded to an integer, half to EVEN.
///
/// DuckDB rounds a floating source half to even before the range check: 0.5 and -0.5 cast to 0,
/// 2.5 to 2 and 3.5 to 4 (oracle-checked). A decimal STRING source rounds half AWAY from zero
/// instead ('2.5'::BIGINT is 3), so the two paths deliberately do not share a rounding rule.
///
/// The value is decomposed from its IEEE-754 bits rather than from its shortest decimal
/// spelling: `1e30` is 1000000000000000019884624838656 as a double, and printing it as `1e30`
/// would invent a value the user never had.
fn bigint_of_double_rounded(value : Double) -> @big.BigInt raise EngineError {
  bigint_of_double_rounding(value, false)
}

///|
/// The exact value of a DOUBLE rounded to an integer, half AWAY from zero.
///
/// This is DECIMAL's rule and only DECIMAL's: `4.5::DOUBLE::DECIMAL(38,0)` is 5 while
/// `4.5::DOUBLE::BIGINT` is 4 (oracle-checked on 2.0.1). The decomposition is shared with the
/// half-to-even form so the two cannot disagree about the exact binary value, which is where
/// `1e30` and `1e23` are decided.
fn bigint_of_double_rounded_away(
  value : Double,
) -> @big.BigInt raise EngineError {
  bigint_of_double_rounding(value, true)
}

///|
/// The shared IEEE-754 decomposition behind both rounding rules.
fn bigint_of_double_rounding(
  value : Double,
  ties_away : Bool,
) -> @big.BigInt raise EngineError {
  if value != value || value == 1.0 / 0.0 || value == -1.0 / 0.0 {
    raise EngineError::Conversion(
      message="cannot cast a non-finite DOUBLE to an integer",
    )
  }
  let bits = value.reinterpret_as_uint64()
  let negative = bits >> 63 == 1UL
  let biased = ((bits >> 52) & 0x7FFUL).to_int()
  let fraction = bits & 0xFFFFFFFFFFFFFUL
  if biased == 0 {
    // Subnormal: |value| < 2^-1022, so rounding to an integer gives zero (or negative zero).
    return @big.BigInt::from_int64(0L)
  }
  let mantissa = fraction | 0x10000000000000UL
  // value = mantissa * 2^exponent, exactly.
  let exponent = biased - 1023 - 52
  let magnitude = if exponent >= 0 {
    @big.BigInt::from_uint64(mantissa).shl(exponent)
  } else {
    let shift = -exponent
    if shift >= 64 {
      @big.BigInt::from_int64(0L)
    } else {
      let quotient = mantissa >> shift
      let half = 1UL << (shift - 1)
      // The remainder is everything below the quotient's bit range; masking with (half - 1)
      // would drop the bit AT the half position and turn every tie into a down-round.
      let remainder = mantissa & ((1UL << shift) - 1UL)
      let rounded = if remainder > half ||
        (remainder == half && (ties_away || (quotient & 1UL) == 1UL)) {
        quotient + 1UL
      } else {
        quotient
      }
      @big.BigInt::from_uint64(rounded)
    }
  }
  if negative {
    magnitude.neg()
  } else {
    magnitude
  }
}

///|
/// Round an exact scaled integer to an integer, half AWAY from zero.
///
/// This is the decimal rule: `2.5` at scale 1 becomes 3, and `-2.5` becomes -3. Used by every
/// text-to-integer cast and by DECIMAL-to-integer casts.
fn bigint_of_scaled_rounded(
  unscaled : @big.BigInt,
  scale : Int32,
) -> @big.BigInt {
  if scale <= 0 {
    return unscaled.mul(pow10_decimal(-scale))
  }
  let divisor = pow10_decimal(scale)
  let quotient = unscaled.div(divisor)
  let remainder = unscaled.sub(quotient.mul(divisor))
  let twice = remainder.abs().mul(@big.BigInt::from_int64(2L))
  if twice.compare(divisor) >= 0 {
    if unscaled.compare_int(0) < 0 {
      quotient.sub(@big.BigInt::from_int64(1L))
    } else {
      quotient.add(@big.BigInt::from_int64(1L))
    }
  } else {
    quotient
  }
}

///|
/// A decimal text split into its exact parts: `(negative, digits, power)` where the value is
/// `(if negative then -1 else 1) * digits * 10^power`.
///
/// The grammar is DuckDB's numeric-string grammar, oracle-checked: optional sign, digits with an
/// optional decimal point (`.5` and `1.` are both numbers), an optional `e`/`E` exponent with
/// its own sign and at least one digit, and nothing else. Only ASCII spaces are trimmed; a tab
/// or newline inside the text makes it not a number (DuckDB rejects `'12\t'::BIGINT`).
///
/// A single `_` between two digits is a separator, not a value, and DuckDB accepts it in every
/// numeric-string form: `'1_0'::DOUBLE` is 10, `'1_0.5'::DECIMAL(3,1)` is 10.5 and
/// `'1_0e1'::DOUBLE` is 100 (all oracle-checked). A leading, trailing or doubled underscore is
/// not a number.
fn parse_decimal_parts(text : String) -> (Bool, @big.BigInt, Int32)? {
  let chars = trim_spaces(text).to_array()
  let n = chars.length()
  if n == 0 {
    return None
  }
  let mut i = 0
  let mut negative = false
  if chars[i] == '+' || chars[i] == '-' {
    negative = chars[i] == '-'
    i = i + 1
  }
  let integer_start = i
  let (integer_digits, integer_end) = scan_decimal_digits(
    chars, integer_start, n,
  )
  i = integer_end
  let mut fraction_digits = ""
  if i < n && chars[i] == '.' {
    i = i + 1
    let fraction_start = i
    let (scanned, fraction_end) = scan_decimal_digits(chars, fraction_start, n)
    fraction_digits = scanned
    i = fraction_end
  }
  let digits_text = integer_digits + fraction_digits
  if digits_text.length() == 0 {
    return None
  }
  let mut exponent = 0L
  if i < n && (chars[i] == 'e' || chars[i] == 'E') {
    i = i + 1
    let mut exponent_negative = false
    if i < n && (chars[i] == '+' || chars[i] == '-') {
      exponent_negative = chars[i] == '-'
      i = i + 1
    }
    let exponent_start = i
    while i < n && chars[i].is_ascii_digit() {
      i = i + 1
    }
    if i == exponent_start {
      return None
    }
    match
      (Some(@str.parse_int64(slice_chars(chars, exponent_start, i))) catch {
        _ => None
      }) {
      Some(value) => exponent = if exponent_negative { -value } else { value }
      // An exponent outside Int64 is not a number DuckDB accepts either; refusing it here also
      // keeps a pathological string from asking for 10^9999999999.
      None => return None
    }
  }
  if i != n {
    return None
  }
  let digits = match
    (Some(@str.parse_bigint(digits_text, radix=10)) catch { _ => None }) {
    Some(value) => value
    None => return None
  }
  let power = exponent - fraction_digits.length().to_int64()
  if power > 2147483647L || power < -2147483648L {
    return None
  }
  Some((negative, digits, power.to_int()))
}

///|
/// Scan a run of ASCII digits that may carry single `_` separators between two digits.
///
/// The separator rules are DuckDB's: an underscore is ignored only when a digit precedes it and
/// a digit follows it, so a leading, trailing or doubled underscore stops the run and leaves the
/// rest of the text unconsumed -- which makes the whole string "not a number" instead of a
/// partially read value.
fn scan_decimal_digits(
  chars : Array[Char],
  start : Int32,
  end : Int32,
) -> (String, Int32) {
  let sb = StringBuilder()
  let mut i = start
  let mut previous_was_digit = false
  while i < end {
    let c = chars[i]
    if c.is_ascii_digit() {
      sb.write_char(c)
      previous_was_digit = true
      i = i + 1
      continue
    }
    if c == '_' &&
      previous_was_digit &&
      i + 1 < end &&
      chars[i + 1].is_ascii_digit() {
      i = i + 1
      continue
    }
    break
  }
  (sb.to_string(), i)
}

///|
/// Trim leading and trailing ASCII spaces, which is the only whitespace DuckDB's numeric-string
/// cast accepts (`' 12 '` is 12; `'12\t'` is a conversion error).
fn trim_spaces(text : String) -> String {
  let chars = text.to_array()
  let mut start = 0
  let n = chars.length()
  while start < n && chars[start] == ' ' {
    start = start + 1
  }
  let mut end = n
  while end > start && chars[end - 1] == ' ' {
    end = end - 1
  }
  slice_chars(chars, start, end)
}

///|
/// Parse an integer from DuckDB's numeric-string grammar, rounded half away from zero.
///
/// `max_digits` bounds the literal before any power of ten is built: a decimal integer with
/// more digits than the destination type can hold is out of range, not a huge allocation.
fn integer_from_decimal_text(text : String, max_digits : Int32) -> @big.BigInt? {
  match parse_decimal_parts(text) {
    None => None
    Some((negative, digits, power)) => {
      let magnitude = if digits.is_zero() {
        @big.BigInt::from_int64(0L)
      } else if power >= 0 {
        let total = decimal_digit_count(digits) + power
        if total > max_digits {
          return None
        }
        digits.mul(pow10_decimal(power))
      } else {
        let shift = -power
        if shift > decimal_digit_count(digits) + 1 {
          @big.BigInt::from_int64(0L)
        } else {
          bigint_of_scaled_rounded(digits, shift)
        }
      }
      Some(if negative { magnitude.neg() } else { magnitude })
    }
  }
}

///|
/// Parse an integer written in `0x`/`0b` notation, the spelling DuckDB accepts for a
/// hexadecimal or binary integer literal inside a string cast.
///
/// Oracle-checked details: leading spaces are skipped but a trailing space is NOT accepted here
/// (unlike the decimal grammar), the prefix is case-insensitive, a single `_` between two digits
/// is ignored (`0x1_0` is 16), and a sign before the prefix is not part of the grammar
/// (`'-0x10'::UHUGEINT` is a conversion error).
fn integer_from_prefixed_text(text : String) -> @big.BigInt? {
  let chars = text.to_array()
  let n = chars.length()
  let mut i = 0
  while i < n && chars[i] == ' ' {
    i = i + 1
  }
  if i + 1 >= n || chars[i] != '0' {
    return None
  }
  let marker = chars[i + 1].to_int()
  let radix = if marker == 'x'.to_int() || marker == 'X'.to_int() {
    16
  } else if marker == 'b'.to_int() || marker == 'B'.to_int() {
    2
  } else {
    return None
  }
  let mut index = i + 2
  let mut value = @big.BigInt::from_int64(0L)
  let mut seen_digit = false
  let mut previous_was_digit = false
  while index < n {
    let c = chars[index]
    if c == '_' {
      // An underscore is a digit separator only: it cannot lead, trail, or double up.
      if !previous_was_digit || index + 1 >= n {
        return None
      }
      previous_was_digit = false
      index = index + 1
      continue
    }
    let digit = if radix == 16 {
      hex_digit_value(c)
    } else {
      binary_digit_value(c)
    }
    match digit {
      None => return None
      Some(d) => {
        value = value
          .mul(@big.BigInt::from_int64(radix.to_int64()))
          .add(@big.BigInt::from_int64(d.to_int64()))
        seen_digit = true
        previous_was_digit = true
      }
    }
    index = index + 1
  }
  if !seen_digit {
    return None
  }
  Some(value)
}

///|
fn hex_digit_value(c : Char) -> Int32? {
  if c >= '0' && c <= '9' {
    Some(c.to_int() - '0'.to_int())
  } else if c >= 'a' && c <= 'f' {
    Some(c.to_int() - 'a'.to_int() + 10)
  } else if c >= 'A' && c <= 'F' {
    Some(c.to_int() - 'A'.to_int() + 10)
  } else {
    None
  }
}

///|
fn binary_digit_value(c : Char) -> Int32? {
  if c == '0' || c == '1' {
    Some(c.to_int() - '0'.to_int())
  } else {
    None
  }
}

///|
/// -2^127: HUGEINT's minimum.
fn hugeint_min_value() -> @big.BigInt {
  @big.BigInt::from_int64(1L).shl(127).neg()
}

///|
/// The exact unscaled integer of a decimal text at `scale`, or `None` when the text is not a
/// number or the value does not fit `width` digits.
///
/// The rounding is half away from zero and it is applied exactly: `'2.345'::DECIMAL(10,2)` is
/// 2.35 and `'2.344'` is 2.34, decided on the digits the user wrote rather than on a double.
/// `'1e-9999'` is 0 (the value is far below the last representable digit) while an exponent
/// outside Int32 is not a number DuckDB accepts and is refused.
fn decimal_unscaled_from_text(
  text : String,
  width : Int32,
  scale : Int32,
) -> @big.BigInt? {
  match parse_decimal_parts(text) {
    None => None
    Some((negative, digits, power)) => {
      let mut magnitude = @big.BigInt::from_int64(0L)
      if !digits.is_zero() {
        let target_power = power.to_int64() + scale.to_int64()
        if target_power >= 0 {
          if target_power > 2147483647L {
            return None
          }
          let shift = target_power.to_int()
          if decimal_digit_count(digits) + shift > width {
            return None
          }
          magnitude = digits.mul(pow10_decimal(shift))
        } else {
          let shift = -target_power
          if shift > (decimal_digit_count(digits) + 1).to_int64() {
            // |value| is below half of the last representable digit, so it rounds to zero.
            magnitude = @big.BigInt::from_int64(0L)
          } else {
            magnitude = bigint_of_scaled_rounded(digits, shift.to_int())
          }
        }
      }
      if decimal_digit_count(magnitude) > width {
        return None
      }
      Some(if negative { magnitude.neg() } else { magnitude })
    }
  }
}

///|
/// Parse a DOUBLE from DuckDB's numeric-string grammar, saturating where DuckDB saturates.
///
/// MoonBit's `parse_double` is correctly rounded inside DOUBLE's finite range and REFUSES an
/// overflowing literal, while DuckDB turns one into infinity: `1e1000`, `1e309` and
/// `1.7976931348623159e308` are `Infinity` on 2.0.1, and so is `'1e1000'::DOUBLE`. Refusing them
/// is a wrong refusal, so the failure is classified instead of propagated.
///
/// The classification is not a guess: `parse_double` succeeds for every magnitude at or below
/// DOUBLE's maximum (measured up to `1.7976931348623158e308`, which rounds to the maximum) and
/// fails only above it, so a failure whose decimal exponent is at least 308 is an overflow.
/// Underflow already saturates to zero in `parse_double` (`1e-400` is 0).
fn parse_double_text(text : String) -> Double? {
  match (Some(@str.parse_double(text)) catch { _ => None }) {
    Some(value) => Some(value)
    None =>
      match parse_decimal_parts(text) {
        None => None
        Some((negative, digits, power)) =>
          if digits.is_zero() {
            Some(if negative { -0.0 } else { 0.0 })
          } else {
            let decimal_exponent = (decimal_digit_count(digits) + power - 1).to_int64()
            if decimal_exponent >= 308L {
              Some(if negative { -1.0 / 0.0 } else { 1.0 / 0.0 })
            } else {
              None
            }
          }
      }
  }
}
