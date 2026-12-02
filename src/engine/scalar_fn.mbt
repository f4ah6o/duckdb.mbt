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
    "ln" | "log" | "log10" | "log2" | "exp" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail=name + " takes exactly one argument",
        )
      }
      if arg_types[0].is_numeric() {
        Double
      } else {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail=name + " takes a numeric argument",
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
    "equi_width_bins" => equi_width_bins_type(arg_types)
    "concat" => Varchar
    "replace" => Varchar
    // `nextval`/`currval` are stateful and are resolved against the sequence catalog before
    // binding. This registry is pure and has no handle, so a call that reaches it unresolved is
    // refused explicitly rather than given a guessed value.
    "nextval" | "currval" =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail=name +
          " is stateful and needs the sequence catalog; it is resolved during binding, not here",
      )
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
  scalar_apply_typed(name, args, LogicalType::Unknown)
}

///|
/// Apply a scalar function when the binder has already decided the result type.
///
/// Most functions do not need it, but `equi_width_bins` produces a LIST whose element type is
/// part of the value contract, so the evaluator passes the bound type through.
fn scalar_apply_typed(
  name : String,
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  match name.to_lower() {
    "equi_width_bins" =>
      match result_type {
        List(inner) => equi_width_bins_apply(inner, args)
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="equi_width_bins needs its bound LIST result type",
          )
      }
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
    "ln" =>
      match args[0] {
        Double(v) => Scalar::Double(@math.ln(v))
        Int(v) => Scalar::Double(@math.ln(v.to_double()))
        _ => Scalar::Null
      }
    "log" | "log10" =>
      match args[0] {
        Double(v) => Scalar::Double(@math.log10(v))
        Int(v) => Scalar::Double(@math.log10(v.to_double()))
        _ => Scalar::Null
      }
    "log2" =>
      match args[0] {
        Double(v) => Scalar::Double(@math.log2(v))
        Int(v) => Scalar::Double(@math.log2(v.to_double()))
        _ => Scalar::Null
      }
    "exp" =>
      match args[0] {
        Double(v) => Scalar::Double(@math.exp(v))
        Int(v) => Scalar::Double(@math.exp(v.to_double()))
        _ => Scalar::Null
      }
    "ceil" =>
      match args[0] {
        Double(v) => Scalar::Double(@math.ceil(v))
        Int(v) => Scalar::Double(@math.ceil(v.to_double()))
        _ => Scalar::Null
      }
    "floor" =>
      match args[0] {
        Double(v) => Scalar::Double(@math.floor(v))
        Int(v) => Scalar::Double(@math.floor(v.to_double()))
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
    "nextval" | "currval" =>
      // Unreachable through the engine, which resolves these calls before evaluation; kept so a
      // direct caller of this registry gets a refusal instead of a value with no state behind it.
      raise EngineError::NotSupported(
        feature="scalar function",
        detail=name +
          " is stateful and is resolved during binding, not by this registry",
      )
    other =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail=other + " is not implemented",
      )
  }
}
