///|
/// Scalar function registry.
///
/// Functions are data, not a growing `match` inside the evaluator: a name carries a typing rule
/// and an application rule, and an unknown name is an explicit refusal rather than a parse error.

///|
/// Result type of a scalar call, or an explicit refusal.
pub fn scalar_type(
  name : String,
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  let arity = arg_types.length()
  match name.to_lower() {
    "upper" | "lower" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="{name} takes exactly one argument",
        )
      }
      match arg_types[0] {
        Varchar => Varchar
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="{name} takes a VARCHAR argument",
          )
      }
    }
    "length" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="length takes exactly one argument",
        )
      }
      match arg_types[0] {
        Varchar | Blob => BigInt
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="length takes a VARCHAR or BLOB argument",
          )
      }
    }
    "abs" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="abs takes exactly one argument",
        )
      }
      if arg_types[0].is_numeric() {
        arg_types[0]
      } else {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="abs takes a numeric argument",
        )
      }
    }
    "round" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail=name + " takes exactly one argument",
        )
      }
      if arg_types[0].is_numeric() {
        arg_types[0]
      } else {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="round takes a numeric argument",
        )
      }
    }
    "typeof" => Varchar
    "concat" => Varchar
    "replace" => Varchar
    "coalesce" => {
      let mut found : LogicalType = LogicalType::Null
      for ty in arg_types {
        if found == LogicalType::Null && ty != LogicalType::Null {
          found = ty
        }
      }
      found
    }
    other =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail=other +
          " is not implemented; supported: upper, lower, length, abs, coalesce",
      )
  }
}

///|
/// Apply a scalar function to one row's already-evaluated arguments.
pub fn scalar_apply(
  name : String,
  args : Array[Scalar],
) -> Scalar raise EngineError {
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
    "concat" => {
      let mut out = ""
      for value in args {
        match value {
          String(s) => out = out + s
          _ => ()
        }
      }
      Scalar::String(out)
    }
    "replace" =>
      match args[0] {
        String(s) =>
          match args[1] {
            String(from) =>
              match args[2] {
                String(to) => Scalar::String(s.replace(old=from, new=to))
                _ => Scalar::Null
              }
            _ => Scalar::Null
          }
        _ => Scalar::Null
      }
    "coalesce" => {
      let mut out = Scalar::Null
      let mut taken = false
      for value in args {
        if !taken {
          match value {
            Null => ()
            _ => {
              out = value
              taken = true
            }
          }
        }
      }
      out
    }
    other =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail=other + " is not implemented",
      )
  }
}
