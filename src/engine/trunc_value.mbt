///|
/// `trunc` over the integer, DECIMAL, FLOAT and DOUBLE types.
///
/// Measured on the pinned 2.0.1 oracle:
///   * the one-argument form is the IDENTITY on integers and keeps the argument's type exactly
///     (typeof(trunc(54::TINYINT)) is TINYINT, trunc(15::UHUGEINT) is UHUGEINT) -- unlike
///     `round`, which promotes the unsigned widths;
///   * the two-argument form keeps the same type and truncates toward zero at `10^-precision`
///     digits: trunc(54::TINYINT, -1) is 50, trunc(-27::TINYINT, -1) is -20, trunc(5, -2) is 0,
///     and a positive precision changes nothing (trunc(54, 2) is 54);
///   * an untyped NULL is BIGINT, and `trunc(NULL::INTEGER, -1)` is INTEGER.
///   * FLOAT and DOUBLE keep their width (`typeof(trunc(1.5::FLOAT, 2))` is FLOAT and
///     `typeof(trunc(1.5::DOUBLE, NULL))` is DOUBLE) and use `std::trunc` toward zero; the
///     two-argument form is DuckDB's `TruncOperatorPrecision`, including the rule that a
///     non-finite intermediate returns the INPUT (so `trunc('NAN'::DOUBLE, 2)` is NaN and
///     `trunc('infinity'::DOUBLE, 2)` is inf). The corpus writes those cells as `NAN`,
///     `infinity` and `-infinity`; the SQLLogicTest comparator accepts them through
///     ApproxEqual, which is why the family is judged at all now.
///
/// The precision parameter binds TINYINT, SMALLINT or INTEGER only: the oracle rejects
/// `trunc(1.5::DOUBLE, 2::BIGINT)` with "No function matches ... trunc(DOUBLE, BIGINT)".

///|
/// 10^magnitude as an exact integer for an integer truncation. Returns None when the power
/// exceeds every supported integer type's width, which makes the truncated value zero.
fn trunc_pow10(magnitude : Int64) -> @big.BigInt? {
  if magnitude > 39L {
    return None
  }
  let mut result = @big.BigInt::from_int64(1L)
  let ten = @big.BigInt::from_int64(10L)
  let mut i = 0L
  while i < magnitude {
    result = result.mul(ten)
    i = i + 1L
  }
  Some(result)
}

///|
/// `trunc(integer)`: the value itself.
fn trunc_integer_identity(value : Scalar) -> Scalar {
  value
}

///|
/// `trunc(integer, precision)`: truncate toward zero at `10^-precision`.
///
/// Every integer type is held exactly (Int64 for TINYINT..BIGINT, BigInt for HUGEINT and
/// UHUGEINT), so the only arithmetic is division by a power of ten and multiplication back.
fn trunc_integer_precision(value : Scalar, precision : Int64) -> Scalar {
  if precision >= 0L {
    return value
  }
  let magnitude = if precision == -9223372036854775808L {
    9223372036854775807L
  } else {
    -precision
  }
  let factor = match trunc_pow10(magnitude) {
    Some(power) => power
    None => return Scalar::Int(0L)
  }
  match value {
    Int(v) => {
      // A power of ten that does not fit Int64 makes every Int64 a zero after truncation.
      if magnitude >= 19L {
        return Scalar::Int(0L)
      }
      let divisor = factor.to_int64()
      Scalar::Int(v / divisor * divisor)
    }
    HugeInt(v) => Scalar::HugeInt(v.div(factor).mul(factor))
    UHugeInt(v) => Scalar::UHugeInt(v.div(factor).mul(factor))
    _ => value
  }
}

///|
/// `trunc(FLOAT)`: `std::trunc`, toward zero. A FLOAT's truncation is exactly representable in
/// FLOAT (a value with |x| > 2^24 is already an integer), so the double truncation is rounded
/// back without changing the answer.
fn trunc_float_identity(value : Float) -> Float {
  Float::from_double(@math.trunc(Float::to_double(value)))
}

///|
/// `trunc(FLOAT|DOUBLE, precision)`: DuckDB 2.0.1's `TruncOperatorPrecision`
/// (extension/core_functions/scalar/math/numeric.cpp).
///
/// The modifier is `10^(±precision)` computed in DOUBLE, the intermediate is truncated toward
/// zero in DOUBLE, and -- the rule that makes NaN and infinity pass through unchanged -- when
/// the intermediate is infinite or NaN the ORIGINAL input is returned. Measured on 2.0.1:
/// `trunc('NAN'::DOUBLE, 2)` is NaN, `trunc('infinity'::DOUBLE, 2)` is inf, and
/// `trunc(1.2345, 2147483647)` is 1.2345 because the positive branch's intermediate overflows.
fn trunc_floating_precision(value : Double, precision : Int64) -> Double {
  let precision_float = precision.to_double()
  let truncated = if precision < 0L {
    // pow(10, -precision) can overflow for a very negative precision; the product below then
    // becomes NaN and the input is returned, exactly as the oracle does.
    let modifier = @math.pow(10.0, -precision_float)
    @math.trunc(value / modifier) * modifier
  } else {
    let modifier = @math.pow(10.0, precision_float)
    @math.trunc(value * modifier) / modifier
  }
  if truncated.is_inf() || truncated.is_nan() {
    value
  } else {
    truncated
  }
}
