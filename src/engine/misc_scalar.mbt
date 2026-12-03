///|
/// A batch of small scalar functions: POW/POWER, SIGNBIT, ISNAN, STRPOS/INSTR,
/// ARRAY_TO_STRING, CONSTANT_OR_NULL, LIST_RESIZE, SLEEP_MS, and CEIL/FLOOR over DECIMAL.
///
/// Every rule below was measured on the pinned 2.0.1 oracle; the measurements are on each
/// function.

///|
/// `pow(x, y)` / `power(x, y)`: DOUBLE for every numeric argument pair, NULL when either
/// argument is NULL. Measured: typeof(pow(2, 3)) is DOUBLE and pow(2, 10) is 1024.0.
fn pow_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match (numeric_to_double(args[0]), numeric_to_double(args[1])) {
    (Some(base), Some(exponent)) => {
      // With IEEE behaviour OFF, DuckDB refuses zero raised to a negative power instead of
      // answering infinity (measured on 2.0.1: "Out of Range Error: zero raised to a negative
      // power is undefined"). `pow(0.0, 0.0)` is 1.0 in both states.
      if !ieee_floating_point_ops_enabled() && base == 0.0 && exponent < 0.0 {
        raise EngineError::Conversion(
          message="Out of Range Error: zero raised to a negative power is undefined",
        )
      }
      Scalar::Double(@math.pow(base, exponent))
    }
    (_, _) => Scalar::Null
  }
}

///|
/// Refuse a logarithm's argument outside its domain, with IEEE behaviour OFF.
///
/// Measured on DuckDB 2.0.1: with `ieee_floating_point_ops=false`, `ln(0)`, `log(0)`, `log2(0)`
/// and `log10(0)` are "cannot take logarithm of zero" and a negative argument is "cannot take
/// logarithm of a negative number", while with it on they answer `-inf` and `nan`. This is the
/// same family `Sqrt`/`Asin`/`Acos` belong to in DuckDB; those functions are not implemented
/// here at all, so they are refused by name rather than guarded.
fn check_logarithm_domain(value : Double) -> Unit raise EngineError {
  if ieee_floating_point_ops_enabled() {
    return
  }
  if value == 0.0 {
    raise EngineError::Conversion(
      message="Out of Range Error: cannot take logarithm of zero",
    )
  }
  if value < 0.0 {
    raise EngineError::Conversion(
      message="Out of Range Error: cannot take logarithm of a negative number",
    )
  }
}

///|
/// `signbit(x)`: whether the value's sign bit is set. Measured: signbit('-0.0'::DOUBLE) is
/// true and signbit('0.0'::DOUBLE) is false, which `x < 0` cannot distinguish.
fn signbit_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    Double(value) => Scalar::Bool(value.reinterpret_as_int64() < 0L)
    Float(value) => Scalar::Bool(Float::reinterpret_as_int(value) < 0)
    _ =>
      raise EngineError::Internal(
        message="signbit was bound with a non-floating argument",
      )
  }
}

///|
/// `isnan(x)`: true exactly for a NaN FLOAT or DOUBLE.
fn isnan_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    Double(value) => Scalar::Bool(value != value)
    Float(value) => Scalar::Bool(value != value)
    _ =>
      raise EngineError::Internal(
        message="isnan was bound with a non-floating argument",
      )
  }
}

///|
/// `array_to_string(list, separator)`: the non-NULL elements rendered and joined. Measured:
/// a NULL element is SKIPPED ([1, NULL, 3] with '-' is '1-3'), a NULL separator means ',' and
/// a NULL list answers NULL.
fn array_to_string_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let separator = match args[1] {
        Null => ","
        String(text) => text
        _ =>
          raise EngineError::Internal(
            message="array_to_string was bound with a non-VARCHAR separator",
          )
      }
      let parts : Array[String] = []
      for value in values {
        if !value.is_null() {
          parts.push(value.to_canonical_string())
        }
      }
      Scalar::String(parts.join(separator))
    }
    _ =>
      raise EngineError::Internal(
        message="array_to_string was bound with a non-LIST argument",
      )
  }
}

///|
/// `constant_or_null(x, y, ...)`: x when every other argument is non-NULL, otherwise NULL.
/// The result type is x's own type. Measured: constant_or_null(true, 1) is true,
/// constant_or_null(true, NULL::INT) is NULL, and a three-argument call with a NULL third
/// argument is NULL while its type stays the first argument's.
fn constant_or_null_value(args : Array[Scalar]) -> Scalar {
  if args[0].is_null() {
    return Scalar::Null
  }
  let mut i = 1
  while i < args.length() {
    if args[i].is_null() {
      return Scalar::Null
    }
    i = i + 1
  }
  args[0]
}

///|
/// `list_resize(list, size[, default])`: the list truncated to `size` elements or padded to it
/// with `default` (NULL when there is no third argument). Measured:
///   * a NULL list answers NULL;
///   * a NULL size answers the EMPTY list, and so does a size of 0;
///   * a negative size is a Conversion Error (out of range for UINT64);
///   * a huge size is rejected rather than allocated (DuckDB: "maximum allowed vector size").
fn list_resize_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      if list_search_null_like(args[1]) {
        return Scalar::List([])
      }
      let size = match integer_argument(args[1]) {
        Some(value) => value
        None =>
          raise EngineError::Internal(
            message="list_resize was bound with a non-integer size",
          )
      }
      if size < 0L {
        raise EngineError::Conversion(
          message="Type INT64 with value " +
            size.to_string() +
            " can't be cast because the value is out of range for the destination type UINT64",
        )
      }
      if size > 1000000L * 1000000L {
        raise EngineError::InvalidInput(message="maximum allowed vector size")
      }
      let target = size.to_int()
      let padding : Scalar = if args.length() == 3 {
        args[2]
      } else {
        Scalar::Null
      }
      let out : Array[Scalar] = []
      let mut i = 0
      while i < target {
        if i < values.length() {
          out.push(values[i])
        } else {
          out.push(padding)
        }
        i = i + 1
      }
      Scalar::List(out)
    }
    _ =>
      raise EngineError::Internal(
        message="list_resize was bound with a non-LIST argument",
      )
  }
}

///|
/// `ceil(decimal)` (up = true) and `floor(decimal)`: the decimal truncated toward positive or
/// negative infinity, at scale 0. The result keeps the argument's precision, which is what the
/// oracle reports: typeof(ceil('0.1'::DECIMAL)) is DECIMAL(18,0).
///
/// The division truncates toward zero, so the sign is restored from the remainder: a positive
/// remainder rounds UP for ceil and a negative one rounds DOWN for floor.
fn ceil_floor_decimal(value : Scalar, up : Bool) -> Scalar raise EngineError {
  match value {
    Null => Scalar::Null
    Decimal(unscaled, scale) => {
      if scale <= 0 {
        return Scalar::Decimal(unscaled, 0)
      }
      let factor = pow10_decimal(scale)
      let quotient = unscaled.div(factor)
      let remainder = unscaled.sub(quotient.mul(factor))
      let adjustment = if up {
        if remainder.compare_int(0) > 0 {
          1
        } else {
          0
        }
      } else if remainder.compare_int(0) < 0 {
        -1
      } else {
        0
      }
      Scalar::Decimal(
        if adjustment == 0 {
          quotient
        } else if adjustment > 0 {
          quotient.add(@big.BigInt::from_int64(1L))
        } else {
          quotient.sub(@big.BigInt::from_int64(1L))
        },
        0,
      )
    }
    _ =>
      raise EngineError::Internal(
        message="a decimal ceil/floor call reached evaluation with a non-DECIMAL value",
      )
  }
}
