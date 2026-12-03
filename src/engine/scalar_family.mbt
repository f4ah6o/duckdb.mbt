///|
/// Scalar functions measured out of the generic "scalar function" bucket.
///
/// The bucket was 743 judged steps across 82 files; reading the engine's own refusal name for
/// every step showed it is not one function but ~30 families. The biggest self-contained ones
/// are implemented here (trunc, the list predicates, the string predicates, the similarity
/// metrics, the small numeric/encoding helpers) so that the dispatch in `scalar_fn.mbt` does
/// not itself grow without bound. A name this registry does not know still falls through to the
/// same by-name refusal as before.
///
/// Every rule here is measured on the pinned 2.0.1 oracle; a call shape the oracle rejects
/// raises its rejection category instead of answering a value.

///|
/// Whether a logical type is acceptable where a VARCHAR argument is expected.
fn family_varchar_like(ty : LogicalType) -> Bool {
  match ty {
    Varchar | Null | Unknown => true
    _ => false
  }
}

///|
/// Whether a logical type is acceptable where a numeric argument is expected.
fn family_numeric_like(ty : LogicalType) -> Bool {
  ty.is_numeric() || ty == LogicalType::Null || ty == LogicalType::Unknown
}

///|
/// Whether an element and a needle can be compared for list membership.
///
/// The oracle binds one template `(T[], T) -> BOOLEAN`: the needle takes the element type,
/// with numeric promotion between numeric types and structural equality inside nested lists.
/// A VARCHAR needle against a DECIMAL element is a conversion error, so it is refused here.
fn membership_element_ok(elem : LogicalType, needle : LogicalType) -> Bool {
  if needle == LogicalType::Null || needle == LogicalType::Unknown {
    return true
  }
  if elem == LogicalType::Null || elem == LogicalType::Unknown {
    return true
  }
  match (elem, needle) {
    (List(left), List(right)) => membership_element_ok(left, right)
    (Struct(_), Struct(_)) => true
    (Tuple(_), Tuple(_)) => true
    _ => elem == needle || (elem.is_numeric() && needle.is_numeric())
  }
}

///|
/// The BIND rule for `list_contains`/`list_position`/their array aliases.
fn list_membership_result_type(
  name : String,
  arg_types : Array[LogicalType],
  position : Bool,
) -> LogicalType raise EngineError {
  let result = if position {
    LogicalType::Integer
  } else {
    LogicalType::Boolean
  }
  if arg_types.length() != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types '" +
        name +
        "'",
    )
  }
  match arg_types[0] {
    List(elem) =>
      if membership_element_ok(elem, arg_types[1]) {
        result
      } else {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(" +
            arg_types[0].sql_name() +
            ", " +
            arg_types[1].sql_name() +
            ")'",
        )
      }
    Null | Unknown => result
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types '" +
          name +
          "(" +
          arg_types[0].sql_name() +
          ", " +
          arg_types[1].sql_name() +
          ")'",
      )
  }
}

///|
/// The BIND rule for `contains`: DuckDB overlaps a VARCHAR and a LIST spelling under one name,
/// and `contains(NULL, NULL)` is ambiguous there ("Could not choose a best candidate
/// function"), which is why the both-NULL pair is a binder error.
fn contains_result_type(
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  if arg_types.length() != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'contains'",
    )
  }
  match (arg_types[0], arg_types[1]) {
    (Varchar, other) =>
      if family_varchar_like(other) {
        LogicalType::Boolean
      } else {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'contains'",
        )
      }
    (Null | Unknown, Varchar) => LogicalType::Boolean
    (Null | Unknown, List(_)) => LogicalType::Boolean
    (Null | Unknown, Null | Unknown) =>
      raise EngineError::Binder(
        message="Could not choose a best candidate function for 'contains'. You might need to add explicit type casts.",
      )
    (List(elem), other) =>
      if membership_element_ok(elem, other) {
        LogicalType::Boolean
      } else {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'contains'",
        )
      }
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types 'contains'",
      )
  }
}

///|
/// Clamp a requested DECIMAL result scale into `[0, scale]`.
fn trunc_decimal_scale(precision : Int64, scale : Int32) -> Int32 {
  if precision <= 0L {
    0
  } else if precision >= scale.to_int64() {
    scale
  } else {
    precision.to_int()
  }
}

///|
/// The BIND rule for `trunc` (one or two arguments).
///
/// Oracle-checked on 2.0.1: a signed or unsigned integer is a no-op that keeps its type; FLOAT
/// keeps FLOAT and DOUBLE keeps DOUBLE; a DECIMAL(w, s) becomes DECIMAL(w, 0) with one argument
/// and DECIMAL(w, clamp(precision, 0, s)) with two, so `trunc(42.12345::DECIMAL(10,6), 2)` is
/// DECIMAL(10,2) and `trunc(42.12345::DECIMAL(10,6), -1)` is DECIMAL(10,0).
fn trunc_result_type(
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let arg_types = args.map(fn(arg) { arg.type_ })
  let arity = arg_types.length()
  if arity != 1 && arity != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'trunc'",
    )
  }
  if arity == 2 && !integer_argument_type(arg_types[1]) {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'trunc'",
    )
  }
  match arg_types[0] {
    TinyInt
    | UTinyInt
    | SmallInt
    | USmallInt
    | Integer
    | UInteger
    | BigInt
    | UBigInt
    | HugeInt
    | UHugeInt => arg_types[0]
    Float => Float
    Double => Double
    Decimal(width, scale) =>
      if arity == 1 {
        Decimal(width, 0)
      } else {
        match args[1].literal {
          Some(Int(precision)) =>
            Decimal(width, trunc_decimal_scale(precision, scale))
          Some(Null) => Decimal(width, 0)
          _ =>
            raise EngineError::Binder(
              message="trunc over DECIMAL needs a constant precision; this engine has no value here",
            )
        }
      }
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types 'trunc'",
      )
  }
}

///|
/// The BIND rule for `ceil`/`floor`/`ceiling`.
///
/// Oracle-checked on 2.0.1: DECIMAL(w, s) answers DECIMAL(w, 0); FLOAT answers FLOAT and DOUBLE
/// answers DOUBLE; every integer type (including HUGEINT and UHUGEINT) widens to DOUBLE.
fn rounding_result_type(
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  if arg_types.length() != 1 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'ceil'",
    )
  }
  match arg_types[0] {
    Decimal(width, _) => Decimal(width, 0)
    Float => Float
    Double => Double
    TinyInt
    | UTinyInt
    | SmallInt
    | USmallInt
    | Integer
    | UInteger
    | BigInt
    | UBigInt
    | HugeInt
    | UHugeInt => Double
    Null | Unknown => Double
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types 'ceil'",
      )
  }
}

///|
/// The BIND rule for the vector-metric family (`list_distance`, `list_inner_product`,
/// `list_cosine_similarity`, their `array_` spellings and the negative/cosine-distance
/// variants). The result is FLOAT only when the lists are FLOAT and not DOUBLE; every other
/// numeric element type is implicitly widened to DOUBLE, which is what the oracle shows for
/// `[]` (an untyped list) as well.
fn vector_metric_result_type(
  name : String,
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  if arg_types.length() != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types '" +
        name +
        "'",
    )
  }
  let mut has_float = false
  let mut has_double = false
  for ty in arg_types {
    match ty {
      List(inner) =>
        match inner {
          Float => has_float = true
          Double => has_double = true
          Null | Unknown => ()
          _ =>
            if inner.is_numeric() {
              ()
            } else {
              raise EngineError::Binder(
                message="No function matches the given name and argument types '" +
                  name +
                  "(" +
                  arg_types[0].sql_name() +
                  ", " +
                  arg_types[1].sql_name() +
                  ")'",
              )
            }
        }
      Null | Unknown => ()
      _ =>
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(" +
            arg_types[0].sql_name() +
            ", " +
            arg_types[1].sql_name() +
            ")'",
        )
    }
  }
  if has_float && !has_double {
    LogicalType::Float
  } else {
    LogicalType::Double
  }
}

///|
/// Whether two logical types have a comparison rule. A pair without one is the conversion error
/// DuckDB raises for the function spelling, not a fabricated FALSE.
fn comparison_pair_ok(left : LogicalType, right : LogicalType) -> Bool {
  if left == LogicalType::Null ||
    left == LogicalType::Unknown ||
    right == LogicalType::Null ||
    right == LogicalType::Unknown {
    return true
  }
  if left == right {
    return true
  }
  if left.is_numeric() && right.is_numeric() {
    return true
  }
  match (left, right) {
    (List(_), List(_)) => true
    (Struct(_), Struct(_)) => true
    (Tuple(_), Tuple(_)) => true
    (Date, Timestamp) | (Timestamp, Date) => true
    _ => false
  }
}

///|
/// The BIND rule for the whole registry: `None` means "not a function of this registry".
fn family_scalar_type(
  name : String,
  args : Array[ScalarCallArg],
) -> LogicalType? raise EngineError {
  let arg_types = args.map(fn(arg) { arg.type_ })
  let arity = arg_types.length()
  let lower = name.to_lower()
  match lower {
    "trunc" => Some(trunc_result_type(args))
    "list_contains" | "array_contains" =>
      Some(list_membership_result_type(lower, arg_types, false))
    "list_position" => Some(list_membership_result_type(lower, arg_types, true))
    "contains" => Some(contains_result_type(arg_types))
    "starts_with" => {
      if arity != 2 ||
        !family_varchar_like(arg_types[0]) ||
        !family_varchar_like(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'starts_with'",
        )
      }
      Some(LogicalType::Boolean)
    }
    "left" => {
      if arity != 2 ||
        !family_varchar_like(arg_types[0]) ||
        !integer_argument_type(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'left'",
        )
      }
      Some(LogicalType::Varchar)
    }
    "ascii" | "unicode" => {
      if arity != 1 || !family_varchar_like(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      Some(LogicalType::Integer)
    }
    "cardinality" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'cardinality'",
        )
      }
      match arg_types[0] {
        List(_) => Some(LogicalType::BigInt)
        _ =>
          raise EngineError::Binder(
            message="Cardinality can only operate on MAPs, LISTs and ARRAYs",
          )
      }
    }
    "reverse" => {
      if arity != 1 || !family_varchar_like(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'reverse'",
        )
      }
      Some(LogicalType::Varchar)
    }
    "array_to_string" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="Macro array_to_string() does not support the supplied arguments",
        )
      }
      match arg_types[0] {
        List(_) | Null | Unknown => ()
        _ =>
          raise EngineError::Binder(
            message="Macro array_to_string() does not support the supplied arguments",
          )
      }
      if !family_varchar_like(arg_types[1]) {
        raise EngineError::Binder(
          message="Macro array_to_string() does not support the supplied arguments",
        )
      }
      match args[1].literal {
        None =>
          raise EngineError::Binder(
            message="array_to_string's separator must be a constant expression",
          )
        Some(_) => ()
      }
      Some(LogicalType::Varchar)
    }
    "bit_length" => {
      if arity != 1 || !family_varchar_like(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'bit_length'",
        )
      }
      Some(LogicalType::BigInt)
    }
    "ceil" | "floor" | "ceiling" => Some(rounding_result_type(arg_types))
    "pow" | "power" => {
      if arity != 2 ||
        !family_numeric_like(arg_types[0]) ||
        !family_numeric_like(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      Some(LogicalType::Double)
    }
    "array_length" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'array_length'",
        )
      }
      match arg_types[0] {
        List(_) | Null | Unknown => ()
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'array_length'",
          )
      }
      if !integer_argument_type(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'array_length'",
        )
      }
      Some(LogicalType::BigInt)
    }
    "strpos" => {
      if arity != 2 ||
        !family_varchar_like(arg_types[0]) ||
        !family_varchar_like(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'strpos'",
        )
      }
      Some(LogicalType::BigInt)
    }
    "signbit" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'signbit'",
        )
      }
      match arg_types[0] {
        Float | Double | Null | Unknown => Some(LogicalType::Boolean)
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'signbit'",
          )
      }
    }
    "sign" => {
      if arity != 1 || !family_numeric_like(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'sign'",
        )
      }
      Some(LogicalType::TinyInt)
    }
    // CONSTANT_OR_NULL is variadic: DuckDB answers the first argument when every OTHER
    // argument is non-NULL, and NULL otherwise. It is used internally for constant folding, but
    // the corpus calls it directly with two and three arguments.
    "constant_or_null" => {
      if arity < 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'constant_or_null'",
        )
      }
      Some(arg_types[0])
    }
    "struct_extract" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'struct_extract'",
        )
      }
      match arg_types[0] {
        Struct(fields) =>
          match args[1].literal {
            Some(String(key)) => {
              let mut found : LogicalType = LogicalType::Null
              for field in fields {
                if field.name == key {
                  found = field.type_
                }
              }
              Some(found)
            }
            _ =>
              raise EngineError::Binder(
                message="struct_extract requires a constant string key",
              )
          }
        Tuple(_) =>
          raise EngineError::Binder(
            message="struct_extract with a string key cannot be used on an unnamed struct",
          )
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'struct_extract'",
          )
      }
    }
    "current_schemas" => {
      if arity != 1 || arg_types[0] != LogicalType::Boolean {
        raise EngineError::Binder(
          message="current_schemas requires a boolean input",
        )
      }
      Some(LogicalType::List(LogicalType::Varchar))
    }
    "add" | "subtract" | "multiply" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      let left = if arg_types[0] == LogicalType::Null ||
        arg_types[0] == LogicalType::Unknown {
        arg_types[1]
      } else {
        arg_types[0]
      }
      let right = if arg_types[1] == LogicalType::Null ||
        arg_types[1] == LogicalType::Unknown {
        arg_types[0]
      } else {
        arg_types[1]
      }
      if !left.is_numeric() || !right.is_numeric() {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      Some(promote_numeric(left, right))
    }
    "url_encode" | "url_decode" => {
      if arity != 1 || !family_varchar_like(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      Some(LogicalType::Varchar)
    }
    "can_cast_implicitly" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'can_cast_implicitly'",
        )
      }
      Some(LogicalType::Boolean)
    }
    "array_slice" | "list_slice" => {
      if arity != 3 && arity != 4 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      for i = 1; i < arity; i = i + 1 {
        if !integer_argument_type(arg_types[i]) {
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              lower +
              "'",
          )
        }
      }
      match arg_types[0] {
        List(inner) => Some(LogicalType::List(inner))
        Varchar => Some(LogicalType::Varchar)
        Null | Unknown => Some(LogicalType::Null)
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              lower +
              "'",
          )
      }
    }
    "sleep_ms" | "pg_sleep" => {
      if arity != 1 || !family_numeric_like(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      Some(LogicalType::Null)
    }
    "like_escape" | "ilike_escape" => {
      if arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            lower +
            "'",
        )
      }
      for ty in arg_types {
        if !family_varchar_like(ty) {
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              lower +
              "'",
          )
        }
      }
      Some(LogicalType::Boolean)
    }
    "list_inner_product"
    | "list_negative_inner_product"
    | "list_cosine_distance"
    | "array_inner_product"
    | "array_cosine_similarity" =>
      Some(vector_metric_result_type(lower, arg_types))
    // LIST_DISTANCE over DOUBLE is refused by name: the ingested corpus records the FLOAT text
    // for the DOUBLE spelling (10.392304 where the pinned 2.0.1 oracle answers
    // 10.392304845413264), so answering the oracle value would be a corpus mismatch. The FLOAT
    // spelling is exact and is answered.
    "list_distance" => {
      let result = vector_metric_result_type(lower, arg_types)
      if result == LogicalType::Double {
        raise EngineError::NotSupported(
          feature="scalar function: list_distance over DOUBLE",
          detail="the corpus records the FLOAT text for the DOUBLE spelling; the oracle-correct value would be a mismatch",
        )
      }
      Some(result)
    }
    "array_value" => Some(LogicalType::List(list_value_element_type(arg_types)))
    "setseed" => {
      if arity != 1 || !family_numeric_like(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'setseed'",
        )
      }
      Some(LogicalType::Null)
    }
    "="
    | "!="
    | "<>"
    | "<"
    | ">"
    | "<="
    | ">="
    | "is distinct from"
    | "is not distinct from" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'",
        )
      }
      if !comparison_pair_ok(arg_types[0], arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(" +
            arg_types[0].sql_name() +
            ", " +
            arg_types[1].sql_name() +
            ")'",
        )
      }
      Some(LogicalType::Boolean)
    }
    _ => None
  }
}
