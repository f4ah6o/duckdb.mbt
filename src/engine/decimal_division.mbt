///|
/// `decimal_division(dividend, divisor [, scale])`.
///
/// Both arguments are DECIMAL; an integer argument binds as its canonical DECIMAL(p, 0)
/// (TINYINT 3, SMALLINT 5, INTEGER 10, BIGINT 19, HUGEINT/UHUGEINT 38, UTINYINT 3,
/// USMALLINT 5, UINTEGER 10, UBIGINT 20). The result type is DuckDB 2.0.1's
/// `DecimalDivisionResolveTypes` rule:
///
///   result_scale = explicit scale (0..38) if given, else max(6, s1 + p2 + 1)
///   result_width = p1 - s1 + s2 + result_scale
///
/// A zero width, or a scale or width above 38, is refused with DuckDB's own wording. The VALUE
/// is computed from the raw unscaled integers with no operand pre-rounding: the quotient is
/// rounded HALF TO EVEN at the result scale, so 5 / 8 at scale 2 is 0.62 rather than 0.63. A
/// zero divisor is invalid input and a rounded result that does not fit the declared width is
/// out of range.

///|
/// Refuse a call the way DuckDB's overload resolution does: name the function and the argument
/// types it could not match.
fn decimal_division_no_match(args : Array[ScalarCallArg]) -> String {
  let types = args.map(fn(arg) { arg.type_.sql_name() }).join(", ")
  "No function matches the given name and argument types 'decimal_division(" +
  types +
  ")'. You might need to add explicit type casts."
}

///|
/// The result type of a `decimal_division` call, from the argument types plus the constant
/// explicit scale when there is one.
///
/// A NULL argument makes the observable result NULL, which is what the oracle prints for both
/// the value and `typeof` (DuckDB constant-folds the call). The explicit scale must be a bind-
/// time constant; the binder cannot read a column here, and DuckDB refuses one too.
fn decimal_division_type(
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let arity = args.length()
  if arity != 2 && arity != 3 {
    raise EngineError::Binder(message=decimal_division_no_match(args))
  }
  // The scale parameter is INTEGER. DuckDB's overload accepts the integer types that cast to
  // INTEGER without loss (the two narrow signed types and the two narrow unsigned ones) and
  // rejects BIGINT and every wider type.
  if arity == 3 {
    match args[2].type_ {
      TinyInt | UTinyInt | SmallInt | USmallInt | Integer | Null => ()
      _ => raise EngineError::Binder(message=decimal_division_no_match(args))
    }
  }
  // A DOUBLE, FLOAT, VARCHAR or BIGNUM operand has no DECIMAL shape, and DuckDB has no implicit
  // cast from those to DECIMAL, so the call is not this function's overload.
  let lhs_ok = args[0].type_ == Null ||
    decimal_operand_shape(args[0].type_) is Some(_)
  let rhs_ok = args[1].type_ == Null ||
    decimal_operand_shape(args[1].type_) is Some(_)
  if !lhs_ok || !rhs_ok {
    raise EngineError::Binder(message=decimal_division_no_match(args))
  }
  if args[0].type_ == Null || args[1].type_ == Null {
    return Null
  }
  let (p1, s1) = match decimal_operand_shape(args[0].type_) {
    Some(shape) => shape
    // Unreachable after the check above; keeping the function total is cheaper than a silently
    // invented width.
    None => raise EngineError::Binder(message=decimal_division_no_match(args))
  }
  let (p2, s2) = match decimal_operand_shape(args[1].type_) {
    Some(shape) => shape
    None => raise EngineError::Binder(message=decimal_division_no_match(args))
  }
  let explicit_scale : Int32? = if arity == 3 {
    match args[2].literal {
      // A NULL scale constant makes the whole call NULL.
      Some(Scalar::Null) => return Null
      Some(Scalar::Int(value)) => {
        if value < 0L || value > 38L {
          raise EngineError::InvalidInput(
            message="decimal_division: scale must be between 0 and 38, got " +
              value.to_string(),
          )
        }
        Some(value.to_int())
      }
      // The declared type checked above says INTEGER, so a non-integer constant cannot occur;
      // refusing beats reading an unrelated value as a scale.
      Some(_) =>
        raise EngineError::Binder(message=decimal_division_no_match(args))
      None =>
        raise EngineError::Binder(
          message="The \"scale\" argument in function \"decimal_division\" must be a constant expression",
        )
    }
  } else {
    None
  }
  let result_scale = match explicit_scale {
    Some(scale) => scale
    None => {
      let derived = s1 + p2 + 1
      if derived > 6 {
        derived
      } else {
        6
      }
    }
  }
  // DuckDB's order matters: the zero-width check comes before the MAX_WIDTH checks.
  let result_width = p1 - s1 + s2 + result_scale
  if result_width < 1 {
    raise EngineError::InvalidInput(
      message="decimal_division: scale " +
        result_scale.to_string() +
        " produces a zero-width result for these input types",
    )
  }
  if result_scale > 38 {
    raise EngineError::InvalidInput(
      message="Needed scale " +
        result_scale.to_string() +
        " to accurately represent the division result, but this is out of range of the DECIMAL type. Max scale is 38; could not perform an accurate division. Either add a cast to DOUBLE, or add an explicit cast to a decimal with a lower scale.",
    )
  }
  if result_width > 38 {
    raise EngineError::InvalidInput(
      message="Needed width " +
        result_width.to_string() +
        " to accurately represent the division result, but this is out of range of the DECIMAL type. Max width is 38; could not perform an accurate division. Either add a cast to DOUBLE, or add an explicit cast to a decimal with a lower scale.",
    )
  }
  Decimal(result_width, result_scale)
}

///|
/// One `decimal_division` operand as an exact unscaled integer and its scale.
///
/// The DECIMAL arm keeps both fields. An integer argument is the value at scale 0 after the
/// implicit cast to its canonical DECIMAL(p, 0): a HUGEINT or UHUGEINT that needs more than 38
/// digits does not fit DECIMAL(38,0) and is a conversion error naming that type, exactly as the
/// oracle answers. No other scalar can reach here; the type rule refused it.
fn decimal_division_operand(
  value : Scalar,
) -> (@big.BigInt, Int32) raise EngineError {
  match value {
    Decimal(unscaled, scale) => (unscaled, scale)
    Int(value) => (@big.BigInt::from_int64(value), 0)
    HugeInt(value) => (decimal_division_checked_decimal38(value), 0)
    UHugeInt(value) => (decimal_division_checked_decimal38(value), 0)
    _ =>
      raise EngineError::Internal(
        message="decimal_division operand is not DECIMAL or an integer",
      )
  }
}

///|
/// The range check the implicit integer -> DECIMAL(38,0) cast performs.
fn decimal_division_checked_decimal38(
  value : @big.BigInt,
) -> @big.BigInt raise EngineError {
  if decimal_digit_count(value) > 38 {
    raise EngineError::Conversion(
      message="Could not cast value " + value.to_string() + " to DECIMAL(38,0)",
    )
  }
  value
}

///|
/// Round `numerator / divisor` to an integer HALF TO EVEN, exactly.
///
/// The sign is decided separately from the magnitude, so the tie rule is one rule for positive
/// and negative quotients: `-1 / 8` at scale 2 is `-0.12`, not `-0.13`.
fn decimal_division_round(
  numerator : @big.BigInt,
  divisor : @big.BigInt,
) -> @big.BigInt {
  let zero = @big.BigInt::from_int64(0L)
  let negative = (numerator.compare_int(0) < 0) != (divisor.compare_int(0) < 0)
  let abs_numerator = numerator.abs()
  let abs_divisor = divisor.abs()
  let quotient = abs_numerator.div(abs_divisor)
  let remainder = abs_numerator.sub(quotient.mul(abs_divisor))
  let distance_to_next = abs_divisor.sub(remainder)
  let quotient_is_odd = quotient.mod(@big.BigInt::from_int64(2L)).compare(zero) !=
    0
  let rounded = if remainder.compare(distance_to_next) > 0 ||
    (remainder.compare(distance_to_next) == 0 && quotient_is_odd) {
    quotient.add(@big.BigInt::from_int64(1L))
  } else {
    quotient
  }
  if negative {
    rounded.neg()
  } else {
    rounded
  }
}

///|
/// Apply `decimal_division` once the binder has decided DECIMAL(width, scale).
///
/// `scale_exp = s2 + scale - s1`: a non-negative exponent scales the numerator up, a negative
/// one scales the divisor up, so the division is always between integers and no operand is
/// rounded before the single rounding step.
fn decimal_division_apply(
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  match result_type {
    Null => Null
    Decimal(width, scale) => {
      if args.length() != 2 && args.length() != 3 {
        raise EngineError::Internal(
          message="decimal_division was applied with the wrong arity",
        )
      }
      if args[0].is_null() || args[1].is_null() {
        return Null
      }
      let (dividend, dividend_scale) = decimal_division_operand(args[0])
      let (divisor, divisor_scale) = decimal_division_operand(args[1])
      if divisor.is_zero() {
        raise EngineError::InvalidInput(
          message="decimal_division: division by zero",
        )
      }
      let scale_exp = divisor_scale + scale - dividend_scale
      let (numerator, scaled_divisor) = if scale_exp >= 0 {
        (dividend.mul(pow10_decimal(scale_exp)), divisor)
      } else {
        (dividend, divisor.mul(pow10_decimal(-scale_exp)))
      }
      let rounded = decimal_division_round(numerator, scaled_divisor)
      if decimal_digit_count(rounded) > width {
        raise EngineError::InvalidInput(
          message="decimal_division: result out of range for result type",
        )
      }
      Decimal(rounded, scale)
    }
    _ =>
      raise EngineError::Internal(
        message="decimal_division needs its bound DECIMAL result type",
      )
  }
}
