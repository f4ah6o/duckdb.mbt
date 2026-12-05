///|
/// `round(x)` and `round(x, precision)`, pinned against libduckdb 2.0.1.
///
/// DuckDB has one implementation per type family and they are not the same arithmetic:
///
/// * integers are a no-op without a precision, and with one they round at a power of ten in
///   128-bit arithmetic and then check the result still fits the original type;
/// * DECIMAL rounds its unscaled integer, adding half a unit before the division so the tie
///   goes away from zero;
/// * FLOAT and DOUBLE use `RoundToNearestAwayFromZero` on the *binary* value, so the exact
///   double decides: `round(2.675, 2)` is `2.67` because the stored value is below the
///   midpoint, and the product is corrected with Dekker's error term rather than trusted.
///
/// A non-finite input is NULL for both arities, which the oracle shows for `inf` and `nan`
/// even though the C++ operator would return the value unchanged.

///|
/// Truncation toward zero, preserving the sign of a zero result.
fn round_trunc(value : Double) -> Double {
  if value >= 0.0 {
    @math.floor(value)
  } else {
    @math.ceil(value)
  }
}

///|
/// DuckDB's `RoundToNearestAwayFromZero`.
///
/// The comparison with one half is exact because the fraction of a double is exact at this
/// magnitude, so this is not `floor(x + 0.5)`: for a value in (-1, 0) the result keeps the
/// negative zero that truncation produced, and `round(-0.4)` is `-0.0`.
fn round_nearest_away(value : Double) -> Double {
  if !value.is_finite() {
    return value
  }
  let truncated = round_trunc(value)
  let fraction = value - truncated
  let magnitude = if fraction < 0.0 { -fraction } else { fraction }
  if magnitude < 0.5 {
    return truncated
  }
  if value < 0.0 {
    truncated - 1.0
  } else {
    truncated + 1.0
  }
}

///|
/// The error of `a * b` computed by Dekker's algorithm.
///
/// DuckDB uses this to decide a midpoint that the product lands on but the input is not on:
/// the stored 2.675 is below 2.675, while `2.675 * 100` rounds onto 267.5 exactly.
fn round_product_error(a : Double, b : Double, product : Double) -> Double {
  let splitter = 134217729.0
  let a_scaled = splitter * a
  let a_high = a_scaled - (a_scaled - a)
  let a_low = a - a_high
  let b_scaled = splitter * b
  let b_high = b_scaled - (b_scaled - b)
  let b_low = b - b_high
  a_high * b_high - product + a_high * b_low + a_low * b_high + a_low * b_low
}

///|
/// `round(value)` for a finite-or-not double.
///
/// A non-finite value answers `None`, which the caller turns into NULL: that is the oracle's
/// behaviour even though `RoundToNearestAwayFromZero` alone would return the value.
fn round_double_unary(value : Double) -> Double? {
  if !value.is_finite() {
    return None
  }
  Some(round_nearest_away(value))
}

///|
/// `round(value, precision)` for a double.
fn round_double_precision(value : Double, precision : Int64) -> Double? {
  if !value.is_finite() {
    return None
  }
  if precision < 0L {
    let modifier = @math.pow(10.0, -precision.to_double())
    if !modifier.is_finite() {
      // Every finite value rounds to zero at a precision this large.
      return Some(0.0)
    }
    let rounded = round_nearest_away(value / modifier) * modifier
    if !rounded.is_finite() {
      return Some(value)
    }
    return Some(rounded)
  }
  let modifier = @math.pow(10.0, precision.to_double())
  let scaled = value * modifier
  let mut error = 0.0
  if precision > 0L &&
    precision <= 22L &&
    (scaled - round_trunc(scaled)).abs() == 0.5 {
    error = round_product_error(value, modifier, scaled)
  }
  let nearest = if error != 0.0 {
    if error < 0.0 {
      @math.floor(scaled)
    } else {
      @math.ceil(scaled)
    }
  } else {
    round_nearest_away(scaled)
  }
  let rounded = nearest / modifier
  if !rounded.is_finite() {
    return Some(value)
  }
  Some(rounded)
}

///|
/// Round an integer at a power of ten in exact 128-bit arithmetic.
///
/// The tie goes away from zero, and a power of ten at or beyond DuckDB's cached table makes
/// every value zero without any division.
fn round_integer_bigint(value : @big.BigInt, precision : Int64) -> @big.BigInt {
  if precision >= 0L {
    return value
  }
  if precision <= -40L {
    return @big.BigInt::from_int(0)
  }
  let power = fmt_pow10(-precision.to_int())
  let half = power / @big.BigInt::from_int(2)
  let quotient = value / power
  let remainder = value % power
  let rounded = if remainder > half {
    quotient + @big.BigInt::from_int(1)
  } else if remainder.compare(half) == 0 {
    quotient + @big.BigInt::from_int(1)
  } else if remainder < -half {
    quotient - @big.BigInt::from_int(1)
  } else if remainder.compare(-half) == 0 {
    quotient - @big.BigInt::from_int(1)
  } else {
    quotient
  }
  rounded * power
}

///|
/// The inclusive range of a signed integer type at the given width.
fn round_integer_range(result_type : LogicalType) -> (@big.BigInt, @big.BigInt) {
  let low : Int64 = match result_type {
    TinyInt => -128L
    SmallInt => -32768L
    Integer => -2147483648L
    BigInt => -9223372036854775808L
    _ => 0L
  }
  let high : Int64 = match result_type {
    TinyInt => 127L
    SmallInt => 32767L
    Integer => 2147483647L
    BigInt => 9223372036854775807L
    _ => 0L
  }
  (@big.BigInt::from_int64(low), @big.BigInt::from_int64(high))
}

///|
/// Round an integer and check the result still fits the type DuckDB computes in.
fn round_int64_checked(
  value : Int64,
  precision : Int64,
  result_type : LogicalType,
) -> Int64 raise EngineError {
  let rounded = round_integer_bigint(@big.BigInt::from_int64(value), precision)
  let (low, high) = round_integer_range(result_type)
  if rounded < low || rounded > high {
    raise EngineError::InvalidInput(message="Overflow in ROUND of integer")
  }
  rounded.to_int64()
}

///|
/// Round a 128-bit integer, checking the 128-bit range.
fn round_hugeint_checked(
  value : @big.BigInt,
  precision : Int64,
) -> @big.BigInt raise EngineError {
  let rounded = round_integer_bigint(value, precision)
  let limit = @big.BigInt::from_int(2).pow(@big.BigInt::from_int(127))
  if rounded.compare(limit) >= 0 || rounded.compare(-limit) < 0 {
    raise EngineError::InvalidInput(message="Overflow in ROUND of integer")
  }
  rounded
}

///|
/// `round(decimal)`: add or subtract half a unit at the scale, then truncate toward zero.
///
/// This is `RoundDecimalOperator`: the addition is the integer half of the scale's power of
/// ten, so an odd power still rounds a genuine half away from zero.
fn round_decimal_unary(unscaled : @big.BigInt, scale : Int32) -> @big.BigInt {
  if scale <= 0 {
    return unscaled
  }
  let power = fmt_pow10(scale.to_int())
  let addition = power / @big.BigInt::from_int(2)
  let adjusted = if unscaled.compare_int(0) < 0 {
    unscaled - addition
  } else {
    unscaled + addition
  }
  adjusted / power
}

///|
/// The DECIMAL result type of `round`/`round_even`/`trunc` at a constant precision.
///
/// Measured on DuckDB 2.0.1 over DECIMAL(width, scale):
///
/// * a NON-NEGATIVE precision keeps the width and sets the scale to `min(precision, scale)`, so
///   a precision at or beyond the scale is the identity (`round(1.2345::DECIMAL(8,4), 100)` is
///   DECIMAL(8,4));
/// * a NEGATIVE precision sets the scale to 0. Rounding can carry one leading digit, so the
///   width grows by one only when the input scale is 0 and every digit is an integer digit:
///   `round(9999::DECIMAL(4,0), -1)` is DECIMAL(5,0), while `round(999.9::DECIMAL(4,1), -3)`
///   stays DECIMAL(4,0). The width is capped at 38, and a value that then does not fit raises
///   DuckDB's "Overflow in ROUND of DECIMAL".
/// * `trunc` never grows a value, so it keeps the width at every precision (`can_grow=false`).
fn decimal_round_result_type(
  width : Int32,
  scale : Int32,
  precision : Int64,
  can_grow : Bool,
) -> LogicalType {
  if precision < 0L {
    if can_grow && scale == 0 {
      let widened = width + 1
      if widened > 38 {
        Decimal(38, 0)
      } else {
        Decimal(widened, 0)
      }
    } else {
      Decimal(width, 0)
    }
  } else {
    let p = precision.to_int()
    Decimal(width, if p < scale { p } else { scale })
  }
}

///|
/// 10^magnitude as an exact integer, or None when it is far beyond any DECIMAL's 38 digits.
///
/// A magnitude past the cap only ever appears in `round(x, p)` with a large negative p, where
/// the answer is zero because every 38-digit value is below half the power of ten.
fn decimal_pow10(magnitude : Int64) -> @big.BigInt? {
  if magnitude > 60L {
    return None
  }
  Some(fmt_pow10(magnitude.to_int()))
}

///|
/// `RoundToNearestAwayFromZero` or `RoundToNearestEven` of `unscaled / power`, exactly.
///
/// The quotient is truncated toward zero first, so the tie rule only ever moves it away from
/// zero by one at a genuine half. `round` uses the away-from-zero rule (`ROUND(10.5)` is 11),
/// `round_even` the even rule (`round_even(10.5, 0)` is 10 and `round_even(11.5, 0)` is 12).
fn decimal_round_div(
  unscaled : @big.BigInt,
  power : @big.BigInt,
  ties_to_even : Bool,
) -> @big.BigInt {
  let quotient = unscaled / power
  if !ties_to_even {
    let half = power / @big.BigInt::from_int(2)
    if unscaled.compare_int(0) < 0 {
      return (unscaled - half) / power
    }
    return (unscaled + half) / power
  }
  let remainder = unscaled % power
  let magnitude = remainder.abs()
  let doubled = magnitude * @big.BigInt::from_int(2)
  let ordering = doubled.compare(power)
  if ordering < 0 {
    return quotient
  }
  let odd = quotient % @big.BigInt::from_int(2) != @big.BigInt::from_int(0)
  if ordering > 0 || odd {
    if unscaled.compare_int(0) < 0 {
      return quotient - @big.BigInt::from_int(1)
    }
    return quotient + @big.BigInt::from_int(1)
  }
  quotient
}

///|
/// `round(decimal, precision)` / `round_even(decimal, precision)`, exact.
fn decimal_round_precision(
  unscaled : @big.BigInt,
  scale : Int32,
  precision : Int64,
  result_type : LogicalType,
  ties_to_even : Bool,
) -> Scalar raise EngineError {
  let (width, result_scale) = match result_type {
    Decimal(width, scale) => (width, scale)
    _ =>
      raise EngineError::Internal(
        message="a non-DECIMAL result type reached decimal rounding",
      )
  }
  if precision >= 0L {
    if result_scale == scale {
      return Scalar::Decimal(unscaled, scale)
    }
    let power = match decimal_pow10((scale - result_scale).to_int64()) {
      Some(value) => value
      None => return Scalar::Decimal(unscaled, result_scale)
    }
    return Scalar::Decimal(
      decimal_round_div(unscaled, power, ties_to_even),
      result_scale,
    )
  }
  // A negative precision rounds at 10^-precision and the result has scale 0. The dropped digit
  // count is scale + |precision|, so a magnitude at or beyond the DECIMAL width is always zero.
  let magnitude = -precision
  let dropped = scale.to_int64() + magnitude
  let quotient = match decimal_pow10(dropped) {
    Some(power) => decimal_round_div(unscaled, power, ties_to_even)
    None => @big.BigInt::from_int(0)
  }
  let factor = match decimal_pow10(magnitude) {
    Some(value) => value
    None => return Scalar::Decimal(@big.BigInt::from_int(0), 0)
  }
  let result = quotient * factor
  let limit = fmt_pow10(width.to_int())
  // DECIMAL(width, 0) holds -(10^width - 1) .. 10^width - 1, so BOTH endpoints are excluded.
  if result.compare(limit) >= 0 || result.compare(-limit) <= 0 {
    raise EngineError::InvalidInput(message="Overflow in ROUND of DECIMAL")
  }
  Scalar::Decimal(result, 0)
}

///|
/// `trunc(decimal, precision)`: drop digits toward zero, exact.
///
/// The result type rule is the same shape as `round`'s except that truncation cannot carry a
/// leading digit, so a negative precision never widens the type.
fn decimal_trunc_precision(
  unscaled : @big.BigInt,
  scale : Int32,
  precision : Int64,
  result_type : LogicalType,
) -> Scalar raise EngineError {
  let result_scale = match result_type {
    Decimal(_, scale) => scale
    _ =>
      raise EngineError::Internal(
        message="a non-DECIMAL result type reached decimal truncation",
      )
  }
  if precision >= 0L {
    if result_scale == scale {
      return Scalar::Decimal(unscaled, scale)
    }
    let power = match decimal_pow10((scale - result_scale).to_int64()) {
      Some(value) => value
      None => return Scalar::Decimal(unscaled, result_scale)
    }
    return Scalar::Decimal(unscaled / power, result_scale)
  }
  let magnitude = -precision
  let dropped = scale.to_int64() + magnitude
  let quotient = match decimal_pow10(dropped) {
    Some(power) => unscaled / power
    None => @big.BigInt::from_int(0)
  }
  let factor = match decimal_pow10(magnitude) {
    Some(value) => value
    None => return Scalar::Decimal(@big.BigInt::from_int(0), 0)
  }
  Scalar::Decimal(quotient * factor, 0)
}
