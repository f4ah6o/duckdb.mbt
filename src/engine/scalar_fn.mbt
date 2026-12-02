///|
/// Scalar function registry.
///
/// Functions are data rather than a growing `match` in the evaluator, so adding one is a typing
/// rule and an application rule, and an unknown name is an explicit refusal.

///|
/// Result type of a scalar call, or an explicit refusal.
pub fn scalar_type(
  name : String,
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  match name.to_lower() {
    "upper" | "lower" =>
      match first_arg(arg_types, name) {
        Varchar => Varchar
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="upper and lower take a VARCHAR argument",
          )
      }
    "length" =>
      match first_arg(arg_types, name) {
        Varchar | Blob => BigInt
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="length takes a VARCHAR or BLOB argument",
          )
      }
    "abs" =>
      if first_arg(arg_types, name).is_numeric() {
        first_arg(arg_types, name)
      } else {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="abs takes a numeric argument",
        )
      }
    "coalesce" =>
      let mut found = Null
      for ty in arg_types {
        if found == Null && ty != Null {
          found = ty
        }
      }
      found
    other =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail="{other} is not implemented; supported: upper, lower, length, abs, coalesce",
      )
  }
}

///|
/// First argument type, refusing a call with no arguments.
fn first_arg(arg_types : Array[LogicalType], name : String) -> LogicalType {
  if arg_types.length() == 0 {
    abort("{name} needs at least one argument")
  }
  arg_types[0]
}

///|
/// Apply a scalar function to one row's already-evaluated arguments.
pub fn scalar_apply(name : String, args : Array[Scalar]) -> Scalar raise EngineError {
  match name.to_lower() {
    "upper" =>
      match args[0] {
        String(s) => Scalar::String(s.to_upper())
        _ => Scalar::Null
      }
    "lower" =>
      match args[0] {
        String(s) => Scalar::String(s.to_lower())
        _ => Scalar::Null
      }
    "length" =>
      match args[0] {
        String(s) => Scalar::Int(s.length().to_int64())
        Blob(b) => Scalar::Int(b.length().to_int64())
        _ => Scalar::Null
      }
    "abs" =>
      match args[0] {
        Int(v) => Scalar::Int(if v < 0L { -v } else { v })
        Double(v) => Scalar::Double(if v < 0.0 { -v } else { v })
        Float(v) => Scalar::Float(if v < 0.0F { -v } else { v })
        _ => Scalar::Null
      }
    "coalesce" =>
      for value in args {
        match value {
          Null => ()
          _ => return value
        }
      }
      Scalar::Null
    other =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail="{other} is not implemented",
      )
  }
}