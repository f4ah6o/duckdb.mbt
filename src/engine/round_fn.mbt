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
