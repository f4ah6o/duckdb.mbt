///|
/// Scalar function registry.
///
/// Functions are data, not a growing `match` inside the evaluator: a name carries a typing rule
/// and an application rule, and an unknown name is an explicit refusal rather than a parse error.

///|
/// The root-cause bucket a missing scalar function belongs to.
///
/// "scalar function" used to be one 526-step bucket in docs/UNSUPPORTED.md even though it held
/// twenty-five unrelated families. The feature name *is* the engine's refusal key and the
/// published ranking groups by it, so the split belongs here: each family is then ranked by the
/// cases it actually blocks. A name that is not listed falls back to plain "scalar function", so
/// a new function cannot silently join an already-measured family.
fn missing_scalar_feature(name : String) -> String {
  match name {
    "levenshtein" | "damerau_levenshtein" | "editdist3" | "jaccard" =>
      "scalar function: edit distance"
    "concat_ws" => "scalar function: concat_ws"
    "printf" | "format" => "scalar function: printf/format"
    "trim" | "ltrim" | "rtrim" | "lpad" | "rpad" | "translate" =>
      "scalar function: trim/pad/translate"
    // The path-parsing family (parse_path, parse_filename, parse_dirname, parse_dirpath,
    // path_join) used to be this map's biggest row, 116 cases. It has an implementation now
    // (path_functions.mbt), so it is not a missing capability and its row is gone rather than
    // left claiming one.
    "regexp_extract"
    | "regexp_replace"
    | "regexp_matches"
    | "regexp_extract_all"
    | "string_split_regex" => "scalar function: regex"
    "list_unique"
    | "list_has_any"
    | "list_has_all"
    | "list_where"
    | "list_value"
    | "array_unique"
    | "array_extract"
    | "list_extract"
    | "string_split" => "scalar function: list functions"
    // round(x) had a type rule but no application rule, so every call was refused at
    // evaluation with the generic key. It is its own root cause: round(x, precision) is the
    // form the corpus asks for, and the single-argument form is not implemented either.
    "round" => "scalar function: round/precision"
    "bar" => "scalar function: bar"
    // COS is implemented for the numeric arguments DuckDB auto-casts to DOUBLE; the one
    // remaining gap is a VARCHAR argument, which DuckDB binds and then converts (a conversion
    // error for a value that is not a number). This engine has no VARCHAR-to-DOUBLE cast, so
    // that call is refused by name rather than answered with a NULL.
    "cos" => "scalar function: cos"
    // MAP constructs a distinct DuckDB type, not a list of key/value pairs; refusing by name
    // keeps it from being confused with a LIST-backed workaround.
    "map" => "MAP type"
    "overlay" => "scalar function: overlay"
    "xor" | "bit_count" => "scalar function: bitwise"
    // The grapheme family (length_grapheme, substring_grapheme, left_grapheme, right_grapheme)
    // used to be this map's whole entry. It has an implementation now (grapheme.mbt) whose
    // segmentation is measured from the oracle, so its row is gone rather than left claiming a
    // capability the engine does not have.
    "stats" => "scalar function: STATS (VARIANT)"
    // The jaro family and the LIST distance family used to be refused here with the same
    // rounded-text measurement. Both are implemented now (jaro.mbt, and the list kernels in
    // this file), and the SQLLogicTest comparator applies the oracle's numeric rule, so they
    // are not missing capabilities and have no bucket.
    // The statistics aggregates (regr_*, corr, var_pop/var_samp, kurtosis*, skewness, sem) used
    // to be refused here because the harness compared their rounded corpus cells as exact text.
    // They are aggregates now (parser.mbt's aggregate tables, aggregate_statistics.mbt) and the
    // harness applies DuckDB's own numeric comparison, so this map no longer names them.
    // These four are not string/number scalar functions at all: a call is the syntax they are
    // written with, not their implementation cost, so they get their own root causes.
    "try" => "TRY(expr) error handling"
    "current_setting" => "current_setting"
    "to_aggregate_state" => "aggregate state functions"
    _ => "scalar function"
  }
}

///|
/// The error for a scalar call whose NAME the registry does not implement.
///
/// Two different facts hide behind one unknown name, and DuckDB reports them differently:
///
///   * the name IS a DuckDB function this engine has not implemented (measured on 2.0.1:
///     `array_distance`, `uuid`, `variance`, and every other name in `duckdb_functions()`).
///     DuckDB binds it; this engine has no rule for it, so it is refused BY NAME and the gap
///     stays a visible task. Reporting it as a Catalog error would claim DuckDB has no such
///     function, which is false, and would turn a missing implementation into a mistyped name.
///   * the name is not a DuckDB function at all (measured on 2.0.1: `SELECT replacezxcv('a',
///     'b')` is the Catalog error "Scalar Function with name replacezxcv does not exist").
///     There is no missing capability to record here, and refusing it "by name" would make the
///     refusal look implemented; DuckDB's Catalog rejection is the answer.
///
/// The distinction is measured from DuckDB's own catalog (see `duckdb_function_names.mbt`), not
/// guessed from the shape of the name.
///
/// `supported_hint` is appended to the refusal's detail at the one call site that has always
/// carried the "supported: ..." sentence; it is empty at the call site that does not.
fn unknown_scalar_function_error(
  name : String,
  supported_hint : String,
) -> EngineError {
  if is_known_duckdb_function_name(name) {
    EngineError::NotSupported(
      feature=missing_scalar_feature(name),
      detail=missing_scalar_detail(name) + supported_hint,
    )
  } else {
    // Measured wording on 2.0.1: `Catalog Error: Scalar Function with name replacezxcv does not
    // exist!` (the trailing suggestion is DuckDB's, not part of the message contract).
    EngineError::Catalog(
      message="Scalar Function with name " + name + " does not exist!",
    )
  }
}

///|
/// Why a missing scalar function is refused, in the words that make the missing capability
/// discoverable. The generic sentence only names the function; families whose blocker is not
/// "write the function body" say what is actually absent.
fn missing_scalar_detail(name : String) -> String {
  match name {
    // The path family's note moved with its implementation: parse_path returns VARCHAR[] (a LIST
    // of components -- SELECT parse_path('/a/b.csv') is [/, a, b.csv]) and the other four return
    // VARCHAR, which is what path_functions.mbt now produces.
    "regexp_extract"
    | "regexp_replace"
    | "regexp_matches"
    | "regexp_extract_all"
    | "string_split_regex" =>
      name + " needs a regular-expression engine; this engine has none"
    // Oracle-checked against 2.0.1: stats does NOT return a STRUCT, it returns VARIANT, a
    // dynamically typed value. Its field set depends on the ARGUMENT's type -- a list argument
    // gets child_stats, a string argument gets min_string_length/max_string_length, a plain
    // integer argument has neither -- so a fixed struct type could not describe it.
    //
    // STATS itself is answered in the binder (binder.mbt) for a CONSTANT argument, where the
    // VARIANT's field set can be derived from the value and pinned against the oracle. This
    // registry path has no argument VALUE, and DuckDB's statistics for a column come from the
    // scan's zonemaps after filter propagation, which this engine does not model.
    "stats" =>
      "stats is answered at bind time for a constant argument; this path has no argument value, and DuckDB's statistics for a column come from the scan's zonemaps after filter propagation, which this engine does not model"
    // ROW(...) is implemented (a TUPLE value), so there is no missing-capability sentence for
    // it; the ROW(...) TYPE spelling stays a STRUCT, exactly as in DuckDB.
    "try" =>
      "TRY(expr) needs error interception on a sub-expression; this engine has no such node"
    // MEASURED on the pinned 2.0.1 oracle, kept as the evidence for refusing rather than
    // modelling: typeof(to_aggregate_state(1, 'sum', ['DECIMAL(38,2)'])) is AGGREGATE_STATE, but
    // the VALUE is the aggregate's own accumulator -- for sum over a DECIMAL it is the unscaled
    // HUGEINT, which the C API reports as a HUGEINT column -- and finalize divides it by
    // 10^scale and range-checks it against the DECIMAL width (unscaled 10^38 overflows
    // DECIMAL(38,2), 38 nines does not). Reproducing that for ONE aggregate and ONE argument
    // shape would pass the three corpus steps while claiming an aggregate-state TYPE this engine
    // does not have: every other aggregate's state is its own private memory (a hash table, a
    // sort buffer, a distinct set), and none of that is modelled here. Refused by name instead.
    "to_aggregate_state" =>
      "to_aggregate_state produces an aggregate state value; this engine has no state type (measured: typeof is AGGREGATE_STATE, the value is the aggregate's internal accumulator -- a HUGEINT for sum over DECIMAL, which finalize divides by 10^scale and range-checks)"
    "map" =>
      "the MAP literal and the two-list MAP(keys, values) constructor are implemented; this call shape is not, and a LIST of key/value pairs is a different value"
    // The statistics family used to be measured here as "refused because the harness compared
    // rounded text exactly". The harness now applies DuckDB's ApproxEqual rule and the family is
    // implemented, so its measurement lives beside the implementation
    // (aggregate_statistics.mbt) and in the corpus pins instead of on a refusal.
    _ => name + " is not implemented"
  }
}

///|
/// One scalar-call argument at bind time: its logical type, plus its value when the argument is
/// a constant the binder could read.
///
/// A function's result TYPE can depend on a constant argument, not only on the argument types:
/// `decimal_division`'s explicit scale chooses the result scale, so the scale value decides
/// `DECIMAL(width, scale)`. The binder and the AST type inference both know that literal, so
/// they pass it here instead of the registry guessing a type it cannot see.
priv struct ScalarCallArg {
  type_ : LogicalType
  literal : Scalar?
}

///|
/// Whether a two-argument `round`/`round_even`/`trunc` gets the untyped NULL as its precision.
/// DuckDB types the whole call NULL (`typeof(round(12::DECIMAL(3,0), NULL))` is "NULL").
fn decimal_precision_is_null(args : Array[ScalarCallArg]) -> Bool {
  args[1].type_ == Null
}

///|
/// The bind-time constant precision of a two-argument `round`/`round_even`/`trunc`.
///
/// DuckDB derives the DECIMAL result scale from the precision's VALUE, not only its type, so a
/// computed precision has no overload (measured: `SELECT ROUND(12::DECIMAL(3,0), i)` is a
/// Binder Error). A literal -- including a signed one, which the binder folds -- is a constant.
fn decimal_precision_constant(
  name : String,
  args : Array[ScalarCallArg],
) -> Int64 raise EngineError {
  match args[1].literal {
    Some(Int(value)) => value
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types '" +
          name +
          "(x, " +
          args[1].type_.sql_name() +
          ")'. You might need to add explicit type casts.",
      )
  }
}

///|
/// Whether a scalar-call argument is an untyped, non-negative integer literal.
///
/// The binder's operator path reads this from the EXPRESSION (integer_literal_is_unsigned); a
/// call argument only has the evaluated constant, which is the same evidence for the one rule
/// that needs it: an integer literal beside UHUGEINT binds as UHUGEINT rather than widening the
/// pair to DOUBLE.
fn call_arg_is_unsigned_literal(arg : ScalarCallArg) -> Bool {
  match arg.literal {
    Some(Int(v)) => v >= 0L
    Some(UHugeInt(_)) => true
    _ => false
  }
}

///|
/// Whether a scalar-call argument is an integer literal of any sign.
fn call_arg_is_integer_literal(arg : ScalarCallArg) -> Bool {
  match arg.literal {
    Some(Int(_)) | Some(HugeInt(_)) | Some(UHugeInt(_)) => true
    _ => false
  }
}

///|
/// Result type of a scalar call from argument TYPES alone, or an explicit refusal.
///
/// This is the entry point for callers that know only the types. It is exactly
/// `scalar_type_for_call` with no literals, so a function that needs one refuses by name rather
/// than inventing a result type.
pub fn scalar_type(
  name : String,
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  scalar_type_for_call(
    name,
    arg_types.map(fn(type_) { { type_, literal: None, } }),
  )
}

///|
/// Result type of a scalar call, with each argument's bind-time constant when one exists.
fn scalar_type_for_call(
  name : String,
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let arg_types = args.map(arg => arg.type_)
  let arity = arg_types.length()
  // `INTERVAL (expr) unit`, desugared by the parser into this internal call. Its arity and unit
  // are checked by the binder's own arm; this entry exists so that `infer_expr_type` can type
  // the AST node before anything is bound (a GROUP BY key or an aggregate argument goes through
  // that route).
  if name.to_lower() == interval_amount_call() {
    if arity != 2 {
      raise EngineError::Internal(
        message="the INTERVAL amount constructor takes an amount and a unit",
      )
    }
    return Interval
  }
  match name.to_lower() {
    // `to_microseconds(BIGINT)` is DuckDB's interval constructor from a microsecond count. Its
    // overload takes BIGINT (an integer literal is cast to it); HUGEINT, UHUGEINT and the
    // non-integer types have no overload, which is DuckDB's binder error (measured on 2.0.1).
    "to_microseconds" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'to_microseconds(...)': it takes exactly one BIGINT argument",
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
        | Null
        | Unknown => Interval
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'to_microseconds(" +
              other.sql_name() +
              ")'.",
          )
      }
    }
    // `normalized_interval(INTERVAL)`: the same duration with the microsecond field carried into
    // days and the day field carried into 30-day months, saturating at the storage limits.
    "normalized_interval" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'normalized_interval(...)': it takes exactly one INTERVAL argument",
        )
      }
      match arg_types[0] {
        Interval | Null | Unknown => Interval
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'normalized_interval(" +
              other.sql_name() +
              ")'.",
          )
      }
    }
    // `MAP {k: v, ...}`: the argument list alternates key and value expressions. Each side has
    // one type here (DuckDB unifies numerics across a side; this engine refuses a mixed side by
    // name rather than guessing a promotion it has not measured). A NULL key is a runtime
    // Invalid Input error, which is where DuckDB raises it too.
    "map literal" => {
      if arity == 0 || arity % 2 != 0 {
        raise EngineError::Internal(
          message="a MAP literal reached the binder with an odd argument list",
        )
      }
      let keys : Array[LogicalType] = []
      let values : Array[LogicalType] = []
      let mut i = 0
      while i + 1 < arity {
        keys.push(arg_types[i])
        values.push(arg_types[i + 1])
        i = i + 2
      }
      LogicalType::Map(
        map_component_type(keys, "key"),
        map_component_type(values, "value"),
      )
    }
    // `MAP_FROM_ENTRIES(list)`: DuckDB's list of two-field structs, taken POSITIONALLY: the
    // first field is the key and the second the value (measured: LIST_ZIP's unnamed structs
    // work, and so do fields named key/value). A struct with any other arity matches no
    // overload, which is DuckDB's Binder error.
    "map_from_entries" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'map_from_entries'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        List(element) =>
          match element {
            // LIST_ZIP builds a TUPLE per index, so a tuple of two types is the other
            // accepted shape (measured: list_zip over VARIANT lists is TUPLE(VARIANT, VARIANT)[]).
            Tuple(types) =>
              if types.length() == 2 {
                LogicalType::Map(types[0], types[1])
              } else {
                raise EngineError::Binder(
                  message="No function matches the given name and argument types 'map_from_entries(" +
                    arg_types[0].sql_name() +
                    ")'. You might need to add explicit type casts.",
                )
              }
            Struct(fields) =>
              if fields.length() == 2 {
                LogicalType::Map(fields[0].type_, fields[1].type_)
              } else {
                raise EngineError::Binder(
                  message="No function matches the given name and argument types 'map_from_entries(" +
                    arg_types[0].sql_name() +
                    ")'. You might need to add explicit type casts.",
                )
              }
            Null => LogicalType::Map(Null, Null)
            _ =>
              raise EngineError::Binder(
                message="No function matches the given name and argument types 'map_from_entries(" +
                  arg_types[0].sql_name() +
                  ")'. You might need to add explicit type casts.",
              )
          }
        Null => LogicalType::Map(Null, Null)
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'map_from_entries(" +
              arg_types[0].sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // `MAP(keys, values)`: DuckDB's list form, one MAP entry per aligned pair. Both arguments
    // must be LISTs; the NULL literal is accepted and answers a NULL map of the NULL type
    // (measured: typeof(MAP(NULL, NULL)) is MAP("NULL", "NULL")).
    "map" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'map'. You might need to add explicit type casts.",
        )
      }
      match (arg_types[0], arg_types[1]) {
        (List(key), List(value)) => LogicalType::Map(key, value)
        (Null, Null) => LogicalType::Map(Null, Null)
        (Null, List(value)) => LogicalType::Map(Null, value)
        (List(key), Null) => LogicalType::Map(key, Null)
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'map'. You might need to add explicit type casts.",
          )
      }
    }
    // UCASE/LCASE are DuckDB's SQL-standard spellings of upper/lower.
    "upper" | "lower" | "ucase" | "lcase" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="{name} takes exactly one argument",
        )
      }
      match arg_types[0] {
        // A NULL literal is a legal VARCHAR argument: DuckDB answers upper(NULL) = NULL.
        Varchar | Null | Unknown => Varchar
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="{name} takes a VARCHAR argument",
          )
      }
    }
    // DuckDB spells the same function both ways: len is an alias of length. It answers for a
    // VARCHAR, a BLOB, and a LIST, where a LIST's length is its element count as BIGINT.
    "length" | "len" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail=name + " takes exactly one argument",
        )
      }
      match arg_types[0] {
        // A bare NULL is a legal argument: measured on 2.0.1, `len(NULL)` is NULL typed
        // BIGINT. Leaving Null out of this list refused a call the oracle answers.
        Varchar | Blob | List(_) | Array(_, _) | Null | Unknown => BigInt
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail=name + " takes a VARCHAR, BLOB or LIST argument",
          )
      }
    }
    // ARRAY_EXTRACT / LIST_EXTRACT: the i-th element of a LIST or the i-th character of a
    // VARCHAR, 1-based with negatives counting from the end. The result type is the argument's
    // own: an element type for a list, VARCHAR for a string. The index must be an integer;
    // DuckDB refuses `array_extract('ab', 1.5)` at bind time.
    // CARDINALITY: the element count of a LIST or an ARRAY, the entry count of a MAP. Measured on
    // 2.0.1, every other argument type is a Binder error -- not a NULL -- with the oracle's own
    // wording, so a `statement error` step for `cardinality(42)` is a real rejection.
    "cardinality" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="cardinality takes exactly one argument",
        )
      }
      match arg_types[0] {
        List(_) | Array(_, _) | Map(_, _) => BigInt
        _ =>
          raise EngineError::Binder(
            message="Cardinality can only operate on MAPs, LISTs and ARRAYs",
          )
      }
    }
    // ARRAY_LENGTH(x[, dim]): the size of a LIST or a fixed-size ARRAY along the 1-based
    // dimension `dim`. The measured rules -- what each dimension answers, what dimension 0, a
    // dimension beyond the nesting, a NULL dimension, a NULL `x`, an empty list and a ragged
    // list do, and why a LIST has no second dimension -- are on `array_length_call_type`.
    "array_length" => array_length_call_type(args)
    "array_extract" | "list_extract" => {
      if arity != 2 {
        raise EngineError::NotSupported(
          feature="scalar function: list functions",
          detail=name + " takes exactly two arguments",
        )
      }
      // A MAP lookup is keyed, not indexed: the second argument is a KEY value of the map's key
      // type, so the integer-index rule below does not apply. Measured on 2.0.1:
      // MAP {'a': 1}['a'] is 1 and MAP {'a': 1}['b'] is NULL.
      match arg_types[0] {
        Map(_, value) => return value
        // An ARRAY index is a 1-based element position like a LIST's: it keeps the same
        // integer-index rule below and answers the element type.
        Array(inner, _) => return inner
        // A VARIANT has its OWN extraction overloads (`variant_extract`), with their own index
        // type and constancy rules; see `variant_extract_call_type`.
        Variant => return variant_extract_call_type(args[1])
        _ => ()
      }
      let index_is_integer = match arg_types[1] {
        TinyInt
        | SmallInt
        | Integer
        | BigInt
        | HugeInt
        | UHugeInt
        | Null
        | Unknown => true
        _ => false
      }
      if !index_is_integer {
        raise EngineError::NotSupported(
          feature="scalar function: list functions",
          detail=name +
            " takes an integer index; " +
            arg_types[1].sql_name() +
            " is not one",
        )
      }
      match arg_types[0] {
        List(inner) => inner
        Varchar | Null | Unknown => Varchar
        other =>
          raise EngineError::NotSupported(
            feature="scalar function: list functions",
            detail=name + " takes a VARCHAR or a LIST, not " + other.sql_name(),
          )
      }
    }
    // `x[begin:end]` on a VARCHAR or a LIST. The name has a space so it cannot be written as a
    // function: DuckDB spells this array_slice, but its user-callable array_slice takes a step
    // and coerces its bounds differently, so the postfix form keeps its own internal name.
    //
    // The bounds rule is oracle-checked against DuckDB 2.0.1 and differs from array_extract:
    // `'hello'[0:2]` is 'he' (begin below 1 clamps to 1) while `'hello'[0]` is '' (0 selects
    // nothing). See slice_apply.
    "slice operator" => {
      if arity != 2 && arity != 3 {
        raise EngineError::NotSupported(
          feature="slice operator",
          detail="a slice takes a source and a begin, or a source, a begin and an end",
        )
      }
      let mut i = 1
      while i < arity {
        if !integer_argument_type(arg_types[i]) {
          raise EngineError::NotSupported(
            feature="slice operator",
            detail="a slice bound must be an integer; " +
              arg_types[i].sql_name() +
              " is not one",
          )
        }
        i = i + 1
      }
      match arg_types[0] {
        List(inner) => List(inner)
        Varchar | Unknown => Varchar
        // An untyped NULL source keeps DuckDB's NULL result type
        // (typeof(NULL[1:2]) is "NULL"); a typed VARCHAR source is VARCHAR.
        Null => Null
        other =>
          raise EngineError::NotSupported(
            feature="slice operator",
            detail="a slice operates on a LIST or a VARCHAR, not " +
              other.sql_name(),
          )
      }
    }
    // ARRAY_SLICE / LIST_SLICE: DuckDB's named slice. The three-argument form is the same
    // begin/end rule the postfix `x[begin:end]` uses (oracle-checked: array_slice('hello',0,2)
    // is 'he' and array_slice('hello',-4,-2) is 'ell'), and a fourth STEP argument walks the
    // resolved range in that step, a negative step walking backwards. Slicing a fixed-size
    // ARRAY yields a LIST, which is what the oracle reports for
    // typeof(array_slice([9,8,7]::INT[3],1,2)): INTEGER[].
    "array_slice" | "list_slice" => {
      if arity != 3 && arity != 4 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail=name + " takes a source, a begin, an end and an optional step",
        )
      }
      let mut i = 1
      while i < arity {
        if !integer_argument_type(arg_types[i]) {
          raise EngineError::NotSupported(
            feature="scalar function",
            detail=name +
              " takes integer bounds; " +
              arg_types[i].sql_name() +
              " is not one",
          )
        }
        i = i + 1
      }
      match arg_types[0] {
        List(inner) => List(inner)
        Array(inner, _) => List(inner)
        Varchar | Unknown => Varchar
        // An untyped NULL source keeps DuckDB's NULL type: typeof(array_slice(NULL,1,2)) is NULL.
        Null => Null
        other =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail=name +
              " operates on a LIST, an ARRAY or a VARCHAR, not " +
              other.sql_name(),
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
      } else if arg_types[0] == Null {
        // An untyped NULL keeps the type DuckDB gives the call: typeof(abs(NULL)) is BIGINT, so
        // `ABS(1), ABS(-1), ABS(NULL)` folds the third cell to a typed NULL instead of being
        // refused. Measured on 2.0.1.
        BigInt
      } else {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="abs takes a numeric argument",
        )
      }
    }
    // `expr = ANY(list)`: BOOLEAN. The probe is compared with the LIST's element type through the
    // same comparability rule an equality uses; an untyped NULL on either side still types
    // BOOLEAN (measured: `4 = ANY(NULL::INT[])` is FALSE, not NULL).
    "quantified_any_eq" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'any'. You might need to add explicit type casts.",
        )
      }
      let element = match arg_types[0] {
        List(element) => element
        Null | Unknown => Unknown
        other =>
          raise EngineError::Binder(
            message="ANY/ALL requires a LIST argument, not " + other.sql_name(),
          )
      }
      let probe = arg_types[1]
      if element != Unknown && probe != Unknown && !comparable(element, probe) {
        raise EngineError::NotSupported(
          feature="quantified comparison between " +
            probe.sql_name() +
            " and " +
            element.sql_name() +
            " LIST",
          detail="the probe and the list elements need a measured coercion rule; this pair has none",
        )
      }
      Boolean
    }
    // `list_sum(list)`: SUM's declared type over the LIST's element type. Measured on 2.0.1:
    // INTEGER[]/BOOLEAN[] answer HUGEINT, DECIMAL(w,s)[] answers DECIMAL(38,s), FLOAT[] and
    // UHUGEINT[] answer DOUBLE, BIGNUM[] stays BIGNUM, and a NULL or untyped list answers
    // HUGEINT. A type SUM has no overload for is DuckDB's own Binder error (`No matching
    // aggregate function`), measured for VARCHAR[] and INTERVAL[].
    "list_sum" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'list_sum'.",
        )
      }
      let element = match arg_types[0] {
        List(element) => element
        Null | Unknown => Unknown
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'list_sum(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
      match element {
        // An untyped or NULL list still names a SUM type: measured, `typeof(list_sum([]))` is
        // HUGEINT (the empty list is typed like an INTEGER one).
        Null | Unknown => HugeInt
        TinyInt
        | UTinyInt
        | SmallInt
        | USmallInt
        | Integer
        | UInteger
        | BigInt
        | UBigInt
        | HugeInt
        | UHugeInt
        | Boolean
        | Float
        | Double
        | Decimal(_, _)
        | Bignum => aggregate_result_type_from(AggFunc::Sum, Some(element))
        _ => raise EngineError::Binder(message="No matching aggregate function")
      }
    }
    // `isfinite(x)`: FALSE for an infinity (and for a NaN). Measured on 2.0.1: BOOLEAN for the
    // floating types, the integers, DECIMAL, DATE and the timestamp family (whose unit's INT64
    // sentinel is the infinity), NULL answers NULL, and TIME/TIMETZ have no overload at all.
    "isfinite" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'isfinite'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Float
        | Double
        | TinyInt
        | UTinyInt
        | SmallInt
        | USmallInt
        | Integer
        | UInteger
        | BigInt
        | UBigInt
        | HugeInt
        | UHugeInt
        | Bignum
        | Decimal(_, _)
        | Date
        | Timestamp
        | TimestampS
        | TimestampMs
        | TimestampNs
        | TimestampTz
        | TimestampTzNs
        | Null
        | Unknown => Boolean
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'isfinite(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // SIGN: -1, 0 or 1 as TINYINT for every numeric argument type. Measured on 2.0.1:
    // typeof(sign(1.5)) and typeof(sign(1::DECIMAL(3,1))) are TINYINT, sign('nan'::DOUBLE) and
    // sign(-0.0) are 0, and sign(inf)/sign(-inf) are 1/-1. sign(NULL) folds to a NULL TINYINT.
    "sign" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'sign'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        TinyInt
        | SmallInt
        | Integer
        | BigInt
        | UTinyInt
        | USmallInt
        | UInteger
        | UBigInt
        | HugeInt
        | UHugeInt
        | Float
        | Double
        | Decimal(_, _)
        | Null
        | Unknown => TinyInt
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'sign(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }

    // `divide(x, y)` and `mod(x, y)`: truncating integer division and its remainder. On integer
    // arguments DuckDB answers the same type it does for `//` and `%` (divide(7,2) is 3, not
    // 3.5), and a zero divisor is an invalid-input error. This engine implements the signed
    // integer and floating forms plus the DECIMAL forms measured below; an unsigned-integer or
    // other argument type is refused by name instead of approximated.
    //
    // The DECIMAL rule is measured on the local CLI (v2.0.0; the corpus step that needs it is
    // `select mod(b, 2.1) from modme`, judged by the pinned 2.0.1 recording):
    // - `mod` follows `%`'s DECIMAL width rule exactly -- the larger scale and the larger
    //   integer-digit count, DOUBLE when that width would pass 38 digits. Measured:
    //   mod(INTEGER, DECIMAL(2,1)) is DECIMAL(11,1), mod(BIGINT, DECIMAL(2,1)) is
    //   DECIMAL(20,1), mod(DECIMAL(2,1), TINYINT) is DECIMAL(4,1), mod(INTEGER,
    //   DECIMAL(10,5)) is DECIMAL(15,5) and mod(HUGEINT, DECIMAL(2,1)) is DOUBLE.
    // - `divide` is TRUE division when a DECIMAL is involved: divide(7, 2.1) is 3.33... in
    //   DOUBLE, not the truncating 3 the integer overload gives. Measured: divide(DECIMAL,
    //   INTEGER) and divide(DECIMAL, DECIMAL) are DOUBLE; a FLOAT beside the DECIMAL keeps
    //   FLOAT (divide(FLOAT, DECIMAL) is FLOAT), which `promote_numeric` already decides.
    // A floating argument beside the DECIMAL keeps the ordinary DOUBLE/FLOAT promotion, which
    // the same measurements confirm (mod(DOUBLE, DECIMAL) is DOUBLE, mod(FLOAT, DECIMAL) is
    // FLOAT), so only the all-exact pair needs the decimal branch.
    "divide" | "mod" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': " +
            name +
            " takes exactly two arguments",
        )
      }
      for ty in arg_types {
        match ty {
          TinyInt
          | SmallInt
          | Integer
          | BigInt
          | HugeInt
          | Float
          | Double
          | Decimal(_, _)
          | Null
          | Unknown => ()
          UTinyInt | USmallInt | UInteger | UBigInt | UHugeInt =>
            raise EngineError::NotSupported(
              feature="scalar function: divide/mod over an unsigned integer",
              detail=name +
                " is implemented for signed integer and floating arguments; the unsigned promotion has no verified rule here",
            )
          _ =>
            raise EngineError::NotSupported(
              feature="scalar function: divide/mod over a non-integer",
              detail=name +
                " is implemented for signed integer and floating arguments; " +
                ty.sql_name() +
                " would need DuckDB's DECIMAL division rule",
            )
        }
      }
      match (arg_types[0], arg_types[1]) {
        (Null | Unknown, Null | Unknown) => BigInt
        (Null | Unknown, other) => other
        (other, Null | Unknown) => other
        _ => {
          let exact_decimal_pair = (match (arg_types[0], arg_types[1]) {
              (Decimal(_, _), _) | (_, Decimal(_, _)) => true
              _ => false
            }) &&
            !arg_types[0].is_floating() &&
            !arg_types[1].is_floating()
          if exact_decimal_pair {
            if name == "mod" {
              // The `%` DECIMAL rule, not a `mod`-specific one: measured equal on every pair
              // above, including the 38-digit DOUBLE fallback.
              decimal_arithmetic_type(Modulo, arg_types[0], arg_types[1])
            } else {
              // Measured: true division over a DECIMAL answers DOUBLE, while the integer
              // overload above truncates.
              Double
            }
          } else {
            promote_numeric(arg_types[0], arg_types[1])
          }
        }
      }
    }
    // `cos(x)` is one template `(DOUBLE) -> DOUBLE`: DuckDB auto-casts every numeric argument
    // (INTEGER through HUGEINT/UHUGEINT and DECIMAL) and an untyped NULL, and rejects every other
    // type at bind time. A VARCHAR argument is the one case DuckDB BINDS and then converts, so
    // this engine refuses it by name instead of answering NULL, which would be a value no
    // computation produced.
    "cos" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': " +
            name +
            " takes exactly one DOUBLE argument",
        )
      }
      match arg_types[0] {
        Varchar =>
          raise EngineError::NotSupported(
            feature="scalar function: cos",
            detail="DuckDB binds a VARCHAR argument to cos and converts it to DOUBLE; this engine has no VARCHAR-to-DOUBLE cast",
          )
        ty =>
          if ty.is_numeric() || ty == Null || ty == Unknown {
            Double
          } else {
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(" +
                ty.sql_name() +
                ")': no implicit cast to DOUBLE",
            )
          }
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
      if arity != 1 && arity != 2 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail=name + " takes one or two arguments",
        )
      }
      if arity == 2 {
        // DuckDB binds the precision parameter as INTEGER and does not accept a BIGINT there
        // (the narrowing is lossy), so `round(1.5, 3::BIGINT)` is a binder error.
        match arg_types[1] {
          TinyInt | SmallInt | Integer | Null => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(x, " +
                arg_types[1].sql_name() +
                ")'",
            )
        }
      }
      match arg_types[0] {
        // Rounding a DECIMAL without a precision is exact and its result scale is 0. With a
        // precision the result *type* depends on the value of the precision argument, which
        // DuckDB reads at bind time; the binder passes the literal, so the scale is the
        // clamped precision and the width follows decimal_round_result_type.
        Decimal(width, scale) =>
          if arity == 1 {
            Decimal(width, 0)
          } else if decimal_precision_is_null(args) {
            LogicalType::Null
          } else {
            decimal_round_result_type(
              width,
              scale,
              decimal_precision_constant(name, args),
              true,
            )
          }
        // `round(NULL)` resolves to BIGINT, the default integer type, like the oracle.
        Null => BigInt
        // DuckDB's `round` has signed-integer overloads (TINYINT..HUGEINT) and a DOUBLE one; an
        // UNSIGNED argument is implicitly cast to a signed width, so its result type is not the
        // argument's. Measured on 2.0.1: round(UTINYINT|USMALLINT|UINTEGER[, p]) is BIGINT,
        // round(UBIGINT[, p]) is HUGEINT, and round(UHUGEINT[, p]) is DOUBLE -- there is no
        // 128-bit unsigned overload at all, so the value converts to DOUBLE and rounds there.
        UTinyInt | USmallInt | UInteger => BigInt
        UBigInt => HugeInt
        UHugeInt => Double
        ty =>
          if ty.is_numeric() {
            ty
          } else {
            raise EngineError::NotSupported(
              feature="scalar function",
              detail="round takes a numeric argument",
            )
          }
      }
    }
    // `round_even(x, precision)`: DuckDB has no one-argument form, and for DECIMAL the result
    // type follows the same width/scale rule as `round` (measured: `round_even(9999::DECIMAL(4,0),
    // -1)` is DECIMAL(5,0)). The other argument families are refused by name below.
    "round_even" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match arg_types[1] {
        TinyInt | SmallInt | Integer | Null => ()
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(x, " +
              arg_types[1].sql_name() +
              ")'",
          )
      }
      match arg_types[0] {
        Decimal(width, scale) =>
          if decimal_precision_is_null(args) {
            LogicalType::Null
          } else {
            decimal_round_result_type(
              width,
              scale,
              decimal_precision_constant(name, args),
              true,
            )
          }
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="round_even is implemented for DECIMAL arguments; the integer, FLOAT and DOUBLE overloads are not",
          )
      }
    }
    // Decimal division is the first function here whose result WIDTH and SCALE depend on a
    // constant argument VALUE, not only on the argument types. Its binding rules live in
    // decimal_division.mbt so the type rule and the value rule stay next to each other.
    "decimal_division" => decimal_division_type(args)
    // `overlay(string PLACING replacement FROM start [FOR count])` and
    // `substring(string FROM start [FOR count])`. Their keyword spellings are rewritten into
    // these calls by the parser, so one type rule covers both spellings.
    "overlay" => {
      if arity != 3 && arity != 4 {
        raise EngineError::NotSupported(
          feature="scalar function: overlay",
          detail="overlay takes three or four arguments",
        )
      }
      if !varchar_argument(arg_types[0]) || !varchar_argument(arg_types[1]) {
        raise EngineError::NotSupported(
          feature="scalar function: overlay",
          detail="overlay takes a VARCHAR string and a VARCHAR replacement",
        )
      }
      if !integer_argument_type(arg_types[2]) ||
        (arity == 4 && !integer_argument_type(arg_types[3])) {
        raise EngineError::NotSupported(
          feature="scalar function: overlay",
          detail="overlay's start and count must be integers",
        )
      }
      Varchar
    }
    "substring" | "substr" => {
      if arity != 2 && arity != 3 {
        raise EngineError::NotSupported(
          feature="scalar function: substring",
          detail="substring takes two or three arguments",
        )
      }
      if !varchar_argument(arg_types[0]) {
        raise EngineError::NotSupported(
          feature="scalar function: substring",
          detail="substring takes a VARCHAR source",
        )
      }
      if !integer_argument_type(arg_types[1]) ||
        (arity == 3 && !integer_argument_type(arg_types[2])) {
        raise EngineError::NotSupported(
          feature="scalar function: substring",
          detail="substring's start and count must be integers",
        )
      }
      Varchar
    }
    // LIKE / ILIKE / GLOB. The parser rewrites the infix operators into these calls; the
    // names contain a space so they cannot be written as identifiers, which is why a user
    // cannot call them as functions (DuckDB exposes no such functions either).
    "like operator" | "ilike operator" => {
      if arity != 2 && arity != 3 {
        raise EngineError::NotSupported(
          feature="operator: LIKE",
          detail="LIKE takes a pattern and an optional escape argument",
        )
      }
      if !varchar_argument(arg_types[0]) || !varchar_argument(arg_types[1]) {
        raise EngineError::NotSupported(
          feature="operator: LIKE",
          detail="LIKE requires VARCHAR operands; DuckDB binds no implicit cast to VARCHAR here",
        )
      }
      if arity == 3 && !varchar_argument(arg_types[2]) {
        raise EngineError::NotSupported(
          feature="operator: LIKE",
          detail="LIKE's ESCAPE argument must be VARCHAR",
        )
      }
      Boolean
    }
    "glob operator" => {
      if arity != 2 {
        raise EngineError::NotSupported(
          feature="operator: GLOB",
          detail="GLOB takes exactly two arguments",
        )
      }
      if !varchar_argument(arg_types[0]) || !varchar_argument(arg_types[1]) {
        raise EngineError::NotSupported(
          feature="operator: GLOB",
          detail="GLOB requires VARCHAR operands",
        )
      }
      Boolean
    }
    // `like_escape(string, like_specifier, escape_character)` and `ilike_escape`: the function
    // spellings of LIKE/ILIKE with an EXPLICIT escape (an empty escape means "no escape"). The
    // escape argument is required, and there is no implicit cast: measured on 2.0.1,
    // `like_escape(1, '1', '')` is "No function matches the given name and argument types
    // 'like_escape(INTEGER_LITERAL, STRING_LITERAL, STRING_LITERAL)'".
    "like_escape" | "ilike_escape" => {
      if arity != 3 ||
        !varchar_argument(arg_types[0]) ||
        !varchar_argument(arg_types[1]) ||
        !varchar_argument(arg_types[2]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(" +
            arg_types.map(fn(type_) { type_.sql_name() }).join(", ") +
            ")'. You might need to add explicit type casts.",
        )
      }
      Boolean
    }
    // `add`, `subtract`, `multiply`, `divide`: DuckDB's function spellings of the arithmetic
    // operators. The result type IS the operator's rule -- including the BIGNUM arm and the
    // UHUGEINT literal arm -- so the alias cannot drift from the operator.
    "add" | "subtract" | "multiply" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      let op = match name.to_lower() {
        "add" => Add
        "subtract" => Subtract
        _ => Multiply
      }
      binary_result_type_with_literals(
        op,
        arg_types[0],
        call_arg_is_unsigned_literal(args[0]),
        call_arg_is_integer_literal(args[0]),
        arg_types[1],
        call_arg_is_unsigned_literal(args[1]),
        call_arg_is_integer_literal(args[1]),
      )
    }
    // Comparison operators called as functions: DuckDB exposes `"="(a, b)`, `"<"(a, b)` and the
    // rest as quoted function names. They bind through the same comparison rules as the
    // operators; a pair the operator refuses is a BINDER error here too.
    "=" | "==" | "!=" | "<>" | "<" | "<=" | ">" | ">=" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      // The operator's own result-type rule, so a pair the operator refuses is refused here with
      // the same feature name (a LIST pair of different element types stays a named refusal, not
      // a binder error that would turn the step into a mismatch).
      let op = match name.to_lower() {
        "=" | "==" => BinaryOp::Eq
        "!=" | "<>" => BinaryOp::NotEq
        "<" => BinaryOp::Lt
        "<=" => BinaryOp::LtEq
        ">" => BinaryOp::Gt
        _ => BinaryOp::GtEq
      }
      // A pair with no common comparison type stays a NAMED refusal here, as it was before the
      // struct-union and DATE/TIMESTAMP rules existed. The two families that keep one are
      // exactly the two the operator path cannot decide: two structs whose field types do not
      // unify, and two temporal types outside the DATE / TIMESTAMP family this engine has
      // measured (a TIME beside a DATE, a zone-aware type beside a local one).
      match comparison_common_type(arg_types[0], arg_types[1]) {
        Some(_) => ()
        None =>
          match (arg_types[0], arg_types[1]) {
            (Struct(_), Struct(_)) =>
              if arg_types[0] != arg_types[1] {
                raise EngineError::NotSupported(
                  feature="comparison function call over STRUCTs of different arity",
                  detail="DuckDB's cross-arity struct order is not the positional rule this engine implements",
                )
              }
            _ => ()
          }
      }
      if is_temporal_type(arg_types[0]) &&
        is_temporal_type(arg_types[1]) &&
        arg_types[0] != arg_types[1] &&
        comparison_common_type(arg_types[0], arg_types[1]) is None {
        raise EngineError::NotSupported(
          feature="comparison function call over different temporal types",
          detail="DuckDB casts one temporal type to the other here; this engine has no cross-temporal comparison rule for this pair",
        )
      }
      binary_result_type(op, arg_types[0], arg_types[1])
    }
    "is distinct from" | "is not distinct from" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      // The call obeys the operator's rule exactly. The one cross-type pair that rule accepts
      // is the LIST family (see IsDistinct in the binder); a LIST beside a non-LIST is the
      // oracle's own rejection (`Unimplemented type for cast`), and every other different pair
      // stays a NAMED refusal so that a coercion DuckDB would perform is not reported as a
      // rejection this engine never made.
      if arg_types[0] != arg_types[1] &&
        arg_types[0] != Null &&
        arg_types[1] != Null {
        let list_family = (
            arg_types[0] is List(_) ||
            arg_types[1] is List(_) ||
            arg_types[0] is Array(_, _) ||
            arg_types[1] is Array(_, _)
          ) &&
          comparable(arg_types[0], arg_types[1])
        // A pair with a common comparison type is compared after the same cast the `=`/`!=`
        // spellings use (`comparison_common_type`): `"IS NOT DISTINCT FROM"([1], ['1'])` is
        // true in DuckDB because the two lists compare as text, exactly as `"="([1], ['1'])`
        // is. `is_distinct_call_value` performs the cast on the values.
        let needs_cast = comparison_common_type(arg_types[0], arg_types[1])
          is Some(_)
        if !list_family && !needs_cast {
          let list_beside_non_list = match (arg_types[0], arg_types[1]) {
            (List(_), other) => !(other is List(_) || other is Array(_, _))
            (other, List(_)) => !(other is List(_) || other is Array(_, _))
            (Array(_, _), other) => !(other is List(_) || other is Array(_, _))
            (other, Array(_, _)) => !(other is List(_) || other is Array(_, _))
            _ => false
          }
          if list_beside_non_list {
            raise EngineError::Binder(
              message="cannot compare " +
                arg_types[0].sql_name() +
                " with " +
                arg_types[1].sql_name(),
            )
          } else {
            raise EngineError::NotSupported(
              feature="IS DISTINCT FROM between different types",
              detail=arg_types[0].sql_name() +
                " and " +
                arg_types[1].sql_name() +
                " have no implemented comparison coercion",
            )
          }
        }
      }
      Boolean
    }
    // to_hex/to_binary and their hex/bin aliases. The candidate list is VARCHAR, BLOB, the
    // integer widths, HUGEINT, UHUGEINT, BIGNUM, FLOAT and DOUBLE. DuckDB reaches a FLOAT or
    // DOUBLE through its implicit floating-to-BIGNUM cast, so the value rendered is the exact
    // integer the floating number denotes (to_hex(2.5::FLOAT) is '2' and
    // to_hex(1e300::DOUBLE) is 1e300's full 301-digit value in hex, oracle-checked); a
    // non-finite argument is that cast's Conversion error. DECIMAL is NOT a candidate in the
    // oracle either -- to_hex(1.5::DECIMAL(2,1)) is a Binder error there -- so it stays a
    // Binder error here rather than being given a plausible hex.
    "to_hex" | "hex" | "to_binary" | "bin" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Varchar
        | Blob
        | TinyInt
        | SmallInt
        | Integer
        | BigInt
        | UTinyInt
        | USmallInt
        | UInteger
        | UBigInt
        | HugeInt
        | UHugeInt
        | Bignum
        | Float
        | Double
        | Null
        | Unknown => Varchar
        Decimal(_, _) =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(DECIMAL)'. You might need to add explicit type casts.",
          )
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "'. You might need to add explicit type casts.",
          )
      }
    }
    "from_hex" | "from_binary" => {
      if arity != 1 || !varchar_argument(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      Blob
    }
    "chr" => {
      // No chr overload takes a different arity, so DuckDB answers its Binder error
      // (measured: SELECT CHR() is "No function matches the given name and argument types");
      // a refusal here would call an unavailable overload a missing feature.
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'chr'. You might need to add explicit type casts.",
        )
      }
      if !integer_argument_type(arg_types[0]) {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="chr takes an integer code point",
        )
      }
      Varchar
    }
    // `right(string, count)`: the last `count` Unicode CODE POINTS of a VARCHAR, counted
    // from the end. A negative count drops that many code points from the FRONT
    // (oracle: right('abc', -1) is 'bc'), and any NULL argument answers NULL.
    // RIGHT_GRAPHEME is a different function (grapheme clusters); see grapheme.mbt.
    "right" => {
      if arity != 2 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="right takes exactly two arguments",
        )
      }
      if !varchar_argument(arg_types[0]) {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="right takes a VARCHAR string",
        )
      }
      if !integer_argument_type(arg_types[1]) {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="right's count must be an integer",
        )
      }
      Varchar
    }
    // The grapheme family counts EXTENDED GRAPHEME CLUSTERS (UAX #29) rather than code points.
    // The segmentation lives in grapheme.mbt and is measured from the pinned oracle, so these
    // arms only decide arity and argument types.
    //
    // The count parameters bind BIGINT, and DuckDB does NOT accept a HUGEINT there:
    // `right_grapheme('a', 9223372036854775808)` is a Binder Error ("No function matches"), not a
    // saturated count. `integer_argument_type` accepts HUGEINT, so the count is checked against
    // the narrower set and refused by name instead of being silently clamped into a wrong
    // answer.
    "length_grapheme" => {
      if arity != 1 || !varchar_argument(arg_types[0]) {
        raise grapheme_binder_error(name, "length_grapheme(VARCHAR)")
      }
      BigInt
    }
    "left_grapheme" | "right_grapheme" => {
      if arity != 2 ||
        !varchar_argument(arg_types[0]) ||
        !grapheme_count_type(arg_types[1]) {
        raise grapheme_binder_error(name, name + "(VARCHAR, BIGINT)")
      }
      Varchar
    }
    "substring_grapheme" => {
      if (arity != 2 && arity != 3) ||
        !varchar_argument(arg_types[0]) ||
        !grapheme_count_type(arg_types[1]) ||
        (arity == 3 && !grapheme_count_type(arg_types[2])) {
        raise grapheme_binder_error(
          name, "substring_grapheme(VARCHAR, BIGINT [, BIGINT])",
        )
      }
      Varchar
    }
    "repeat" => {
      // DuckDB has exactly two overloads: repeat(VARCHAR, INTEGER) -> VARCHAR and
      // repeat(BLOB, INTEGER) -> BLOB. Any other call is a BINDER error, which the corpus's four
      // `statement error` steps require (a NotSupported refusal would not count as a rejection).
      if arity != 2 || !integer_argument_type(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Varchar | Null | Unknown => Varchar
        Blob => Blob
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              arg_types[0].sql_name() +
              ", " +
              arg_types[1].sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // The small VARCHAR family. Every measurement behind these rules is on the module doc of
    // string_extra.mbt, next to the value code.
    "ascii" | "unicode" => {
      if arity != 1 || !varchar_argument(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(VARCHAR)'",
        )
      }
      Integer
    }
    "bit_length" => {
      // VARCHAR counts UTF-8 bytes times eight; BIT counts its bits. Both answer BIGINT.
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(VARCHAR)'",
        )
      }
      if arg_types[0] == Bit {
        BigInt
      } else if varchar_argument(arg_types[0]) {
        BigInt
      } else {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(" +
            arg_types[0].sql_name() +
            ")'",
        )
      }
    }
    "reverse" => {
      if arity != 1 || !varchar_argument(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(VARCHAR)'",
        )
      }
      Varchar
    }
    // LEFT is RIGHT's mirror: the same code-point count rule, the same NULL rule.
    "left" => {
      if arity != 2 ||
        !varchar_argument(arg_types[0]) ||
        !integer_argument_type(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(VARCHAR, BIGINT)'",
        )
      }
      Varchar
    }
    // STARTS_WITH and CONTAINS over VARCHAR: one template, NULL when either side is NULL.
    // CONTAINS(NULL, NULL) is the exception: DuckDB has several CONTAINS overloads and cannot
    // choose between them when both arguments are untyped, so it is a Binder Error.
    "starts_with" => {
      if arity != 2 ||
        !varchar_argument(arg_types[0]) ||
        !varchar_argument(arg_types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(VARCHAR, VARCHAR)'",
        )
      }
      Boolean
    }
    "contains" =>
      match arg_types[0] {
        List(_) => list_search_result_type(name, arg_types, true)
        Varchar | Null | Unknown =>
          if arg_types.length() == 2 &&
            varchar_argument(arg_types[1]) &&
            (arg_types[0] != Null || arg_types[1] != Null) &&
            (arg_types[0] != Unknown || arg_types[1] != Unknown) {
            Boolean
          } else {
            raise EngineError::Binder(
              message="Could not choose a best candidate function for 'contains'. You might need to add explicit type casts.",
            )
          }
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "'. You might need to add explicit type casts.",
          )
      }
    // The list-membership family: (T[], T) -> BOOLEAN for its contains spelling and INTEGER
    // for its position spelling. list_search_result_type holds the needle/element rules.
    "list_contains" | "array_contains" | "list_has" | "array_has" =>
      list_search_result_type(name, arg_types, true)
    "list_position" | "array_position" =>
      list_search_result_type(name, arg_types, false)
    // The MAP spelling of the same membership question; its rules live beside the list
    // implementation in list_contains.mbt.
    "map_contains" => map_contains_result_type(arg_types)
    // TRUNC over the integer, DECIMAL and FLOAT/DOUBLE types: identity without a precision for
    // integers (DECIMAL still drops its fraction, so its scale becomes 0), truncation toward
    // zero at 10^-precision with one. The FLOAT/DOUBLE forms keep the argument's own width
    // (measured: typeof(trunc(1.5::FLOAT, 2)) is FLOAT and typeof(trunc(1.5::DOUBLE, NULL)) is
    // DOUBLE); the arithmetic is in trunc_value.mbt. DECIMAL is exact and follows
    // decimal_round_result_type.
    "trunc" => {
      if arity != 1 && arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      if arity == 2 {
        match arg_types[1] {
          TinyInt | SmallInt | Integer | Null | Unknown => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(x, " +
                arg_types[1].sql_name() +
                ")'",
            )
        }
      }
      match arg_types[0] {
        TinyInt
        | SmallInt
        | Integer
        | BigInt
        | HugeInt
        | UTinyInt
        | USmallInt
        | UInteger
        | UBigInt
        | UHugeInt => arg_types[0]
        Decimal(width, scale) =>
          if arity == 1 {
            Decimal(width, 0)
          } else if decimal_precision_is_null(args) {
            LogicalType::Null
          } else {
            decimal_round_result_type(
              width,
              scale,
              decimal_precision_constant(name, args),
              false,
            )
          }
        Null | Unknown => BigInt
        Float | Double => arg_types[0]
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              arg_types[0].sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // POW/POWER: one DOUBLE template over every numeric pair (measured: typeof(pow(2,3)) is
    // DOUBLE, and an untyped NULL is accepted).
    "pow" | "power" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      for ty in arg_types {
        match ty {
          TinyInt
          | SmallInt
          | Integer
          | BigInt
          | HugeInt
          | UTinyInt
          | USmallInt
          | UInteger
          | UBigInt
          | UHugeInt
          // BIGNUM reaches the DOUBLE template through DuckDB's implicit cast; measured:
          // pow(2::BIGNUM, 3) is 8 and typeof is DOUBLE, exactly as `2::BIGNUM ^ 3`.
          | Bignum
          | Float
          | Double
          | Decimal(_, _)
          | Null
          | Unknown => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(" +
                ty.sql_name() +
                ")': no cast to DOUBLE",
            )
        }
      }
      Double
    }
    // SIGNBIT and ISNAN: FLOAT or DOUBLE in, BOOLEAN out.
    "signbit" | "isnan" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Float | Double | Null | Unknown => Boolean
        ty =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              ty.sql_name() +
              ")': no implicit cast to FLOAT",
          )
      }
    }
    "array_to_string" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      // The SEPARATOR must be a constant expression (measured on 2.0.1: a VARCHAR column in that
      // position is the Binder error `The "arg" argument in function "string_agg" must be a
      // constant expression`, even when the list itself is NULL). DuckDB folds arithmetic, this
      // binder does not, so only a literal (or a list of literals) counts as constant here.
      if args[1].literal is None {
        raise EngineError::Binder(
          message="The \"arg\" argument in function \"string_agg\" must be a constant expression",
        )
      }
      match arg_types[0] {
        List(_) | Array(_, _) | Null | Unknown =>
          if varchar_argument(arg_types[1]) {
            Varchar
          } else {
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(LIST, " +
                arg_types[1].sql_name() +
                ")'",
            )
          }
        ty =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              ty.sql_name() +
              ", VARCHAR)'",
          )
      }
    }
    // CONSTANT_OR_NULL(x, y, ...): x when every other argument is non-NULL, NULL otherwise,
    // typed as x (measured: typeof(constant_or_null(true, 1)) is BOOLEAN and
    // typeof(constant_or_null({'a': 'x'}, NULL::INT)) is STRUCT(a VARCHAR)).
    "constant_or_null" =>
      if arity < 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'constant_or_null'",
        )
      } else {
        // An UNTYPED NULL anywhere in the argument list makes the folded result untyped:
        // measured on 2.0.1, typeof(constant_or_null(true, NULL)) is NULL while
        // typeof(constant_or_null(true, NULL::INT)) is BOOLEAN.
        let mut untyped = arg_types[0] == LogicalType::Null
        for i = 1; i < arity; i = i + 1 {
          if arg_types[i] == LogicalType::Null {
            untyped = true
          }
        }
        if untyped {
          LogicalType::Null
        } else {
          arg_types[0]
        }
      }
    // LIST_RESIZE(list, size[, default]): the list's own type. A NULL list stays the NULL type
    // (measured: typeof(list_resize(NULL, 1)) is NULL). ARRAY_RESIZE is the same function under
    // its other spelling -- the oracle's own test loops over both names and expects identical
    // answers -- so it shares this rule instead of getting a second one that could drift.
    "list_resize" | "array_resize" => {
      if arity != 2 && arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        List(_) | Array(_, _) => {
          // The size parameter is DECLARED UINT64 by the oracle (see `function_parameters.mbt`),
          // so every type its implicit cast matrix converts to UINT64 is accepted here; the
          // binder inserts the cast that produces the value. A type that cannot reach UINT64
          // keeps this rejection, which the oracle also raises (as its own cast error).
          if !accepted_by_declared_unsigned_size(arg_types[1]) {
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(LIST, " +
                arg_types[1].sql_name() +
                ")'",
            )
          }
          arg_types[0]
        }
        Null | Unknown => Null
        ty =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              ty.sql_name() +
              ")'",
          )
      }
    }
    // SLEEP_MS(ms): returns NULL, of the NULL type. The engine has no portable blocking sleep
    // (native, js and wasm lanes share one implementation), so the wait is not modelled; the
    // corpus's timing steps sit behind a `require json` gate.
    "sleep_ms" =>
      if arity != 1 || !integer_argument_type(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'sleep_ms'",
        )
      } else {
        Null
      }
    // CEIL/FLOOR: DECIMAL keeps its precision at scale 0; FLOAT keeps FLOAT and DOUBLE stays
    // DOUBLE; every integer argument -- TINYINT through UHUGEINT, and BIGNUM -- converts to
    // DOUBLE (measured on 2.0.1: typeof(ceil(1::HUGEINT)) and typeof(floor(1::BIGNUM)) are
    // DOUBLE, and the 128-bit value is the DOUBLE rounding, e.g. -1.329227995784916e+36 for
    // -1329227995784915872903807060280344576). The rounding is exact for the DOUBLE value, so
    // the SQLLogicTest corpus's integer-looking cells are judged by ApproxEqual, not text.
    "ceil" | "floor" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Decimal(width, _) => Decimal(width, 0)
        Float => Float
        Double | Null | Unknown => Double
        TinyInt
        | SmallInt
        | Integer
        | BigInt
        | UTinyInt
        | USmallInt
        | UInteger
        | UBigInt => Double
        HugeInt | UHugeInt | Bignum => Double
        ty =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              ty.sql_name() +
              ")'",
          )
      }
    }
    "url_encode" | "url_decode" => {
      if arity != 1 || !varchar_argument(arg_types[0]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(VARCHAR)'",
        )
      }
      Varchar
    }
    // NEXTAFTER(x, y): the next representable value in y's direction. A FLOAT argument pair
    // stays FLOAT; every other accepted pair converts to DOUBLE.
    "nextafter" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'nextafter'",
        )
      }
      for ty in arg_types {
        match ty {
          TinyInt
          | SmallInt
          | Integer
          | BigInt
          | HugeInt
          | UTinyInt
          | USmallInt
          | UInteger
          | UBigInt
          | Float
          | Double
          | Decimal(_, _)
          | Null
          | Unknown => ()
          ty =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'nextafter(" +
                ty.sql_name() +
                ")'",
            )
        }
      }
      match (arg_types[0], arg_types[1]) {
        (Float, Float) => Float
        (Float, Null | Unknown) | (Null | Unknown, Float) => Float
        // Every other accepted pair binds to DOUBLE (measured: the two-integer pair
        // nextafter(99, 1) is 98.99999999999999 DOUBLE, and nextafter(1::INTEGER, 2.0::DOUBLE)
        // is DOUBLE). The corpus's integer-pair cells are written 99 / 1; the SQLLogicTest
        // comparator's ApproxEqual rule is what makes the DOUBLE answer judgeable there.
        _ => Double
      }
    }
    "typeof" => Varchar
    "current_database" => {
      if arity != 0 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'current_database(...)': current_database takes no arguments",
        )
      }
      Varchar
    }
    // ROW(...) is DuckDB's TUPLE constructor: an anonymous, positional value whose type names the
    // ARGUMENT types. There is no name to resolve, so the rule is the argument list itself; a
    // zero-argument ROW() is a binder error in DuckDB as well.
    "row" =>
      if arity == 0 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'row()'",
        )
      } else {
        Tuple(arg_types.copy())
      }
    // Fuzzy string distance. DuckDB 2.0.1 binds these only for VARCHAR arguments -- an INTEGER
    // argument is a binder error, not an implicit cast -- and its answer is BIGINT counted in
    // Unicode code points (oracle: levenshtein('🦆','a') = 1).
    // editdist3 is the third spelling of DuckDB's distance family: oracle-checked that it agrees
    // with levenshtein on transpositions ('ab'/'ba' is 2), on code points and on NULL, and that
    // 2.0.1 binds it for exactly two VARCHAR arguments with a BIGINT result.
    "levenshtein" | "damerau_levenshtein" | "editdist3" => {
      if arity != 2 {
        // DuckDB has no other arity for these: a one- or three-argument call is a binder
        // error, not an unimplemented feature (oracle-checked against 2.0.1).
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': " +
            name +
            " takes exactly two VARCHAR arguments",
        )
      }
      for ty in arg_types {
        match ty {
          Varchar | Null | Unknown => ()
          _ =>
            // 2.0.1 binds these only for VARCHAR; an INTEGER argument is a binder error, not
            // an implicit cast, so the category is Binder rather than NotSupported.
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(...)': " +
                ty.sql_name() +
                " is not implicitly cast to VARCHAR",
            )
        }
      }
      BigInt
    }
    // `printf` and `format` take a format string and any number of arguments. DuckDB binds
    // the first parameter as VARCHAR and refuses a call whose first argument is not
    // implicitly castable to it, so the same rule is stated here rather than discovered
    // during evaluation.
    "printf" | "format" =>
      if arity < 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "()'",
        )
      } else {
        match arg_types[0] {
          Varchar | Null => Varchar
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(...)': the first argument must be VARCHAR",
            )
        }
      }
    // `list_sort(list)` sorts the elements of a LIST and keeps its type: the result is the same
    // LIST type the argument had, so `list_sort([3,1])` is still `INTEGER[]`.
    "list_sort" | "array_sort" => {
      if arity != 1 && arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      if arity == 2 {
        // The direction is a CONSTANT of DuckDB's OrderType enum; the corpus writes it as a
        // string literal, and a non-literal is refused by name rather than read at run time.
        match args[1].literal {
          Some(Scalar::String(text)) =>
            match text.to_upper() {
              "ASC" | "ASCENDING" | "DESC" | "DESCENDING" | "DEFAULT" => ()
              _ =>
                raise EngineError::Binder(
                  message="Enum value: unrecognized value " +
                    "\"" +
                    text +
                    "\"" +
                    " for enum " +
                    "\"" +
                    "OrderType" +
                    "\"",
                )
            }
          _ =>
            raise EngineError::NotSupported(
              feature="scalar function: list_sort direction",
              detail="the direction must be a constant ASC/DESC string; a computed direction was not measured",
            )
        }
      }
      let sorted_type = if name.to_lower() == "array_sort" {
        // ARRAY_SORT accepts an ARRAY and answers a LIST of the same element type (measured:
        // typeof(array_sort(NULL::INT[3])) is INTEGER[]).
        match arg_types[0] {
          Array(inner, _) => LogicalType::List(inner)
          _ => arg_types[0]
        }
      } else {
        arg_types[0]
      }
      match arg_types[0] {
        List(_) | Array(_, _) => sorted_type
        // A NULL argument is NULL, as for every function here; there is no element type to
        // infer, so the declared type names the untyped NULL element DuckDB also reports.
        Null => List(LogicalType::Null)
        other =>
          raise EngineError::NotSupported(
            feature="list_sort over a non-LIST value",
            detail="list_sort sorts the elements of a LIST; " +
              other.sql_name() +
              " is not one",
          )
      }
    }
    // setseed(DOUBLE) answers NULL; see tail_scalar.mbt for the measurement.
    "setseed" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'setseed'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Double
        | Float
        | TinyInt
        | SmallInt
        | Integer
        | BigInt
        | HugeInt
        | UTinyInt
        | USmallInt
        | UInteger
        | UBigInt
        | UHugeInt
        | Decimal(_, _)
        | Null
        | Unknown => Null
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'setseed(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // FLATTEN concatenates one level of nesting. Oracle-checked on 2.0.1: the result element
    // type is the CHILD list's element type (flatten([[1,2],[3,4]]) is INTEGER[]), a child of
    // type NULL gives NULL[] (flatten([NULL]) is [] and flatten([[NULL]]) is [NULL]), and an
    // untyped NULL argument keeps the NULL type (typeof(flatten(NULL)) is NULL). A one-level
    // ARRAY of ARRAYs or ARRAYs of LISTs is accepted and flattens to a LIST.
    "flatten" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'flatten'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        List(inner) =>
          match inner {
            List(element) => List(element)
            Null => List(Null)
            _ =>
              raise EngineError::Binder(
                message="No function matches the given name and argument types 'flatten'. You might need to add explicit type casts.",
              )
          }
        Array(inner, _) =>
          match inner {
            List(element) => List(element)
            Array(element, _) => List(element)
            _ =>
              raise EngineError::Binder(
                message="No function matches the given name and argument types 'flatten'. You might need to add explicit type casts.",
              )
          }
        Null => Null
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'flatten'. You might need to add explicit type casts.",
          )
      }
    }
    // LIST_ZIP: one TUPLE per index, each holding the aligned element of every zipped LIST.
    // Oracle-checked on 2.0.1: the result type is LIST(TUPLE(<each argument's element type>))
    // (typeof(list_zip([1,2,3])) is TUPLE(INTEGER)[]), a trailing BOOLEAN argument is a FLAG
    // (true truncates to the shortest input, false or absent pads with NULL to the longest), a
    // NULL list is unknown-length for padding but zero for truncation, and an ARRAY argument is
    // accepted like a LIST. A non-list, non-flag argument is a binder error.
    "list_zip" => {
      if arity == 0 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'list_zip'. You might need to add explicit type casts.",
        )
      }
      let has_flag = match arg_types[arity - 1] {
        Boolean => true
        _ => false
      }
      let zipped_count = if has_flag { arity - 1 } else { arity }
      if zipped_count == 0 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'list_zip'. You might need to add explicit type casts.",
        )
      }
      let elements : Array[LogicalType] = []
      let mut i = 0
      while i < zipped_count {
        let element = match arg_types[i] {
          List(inner) => inner
          Array(inner, _) => inner
          Null | Unknown => Null
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'list_zip'. You might need to add explicit type casts.",
            )
        }
        elements.push(element)
        i = i + 1
      }
      List(Tuple(elements))
    }
    // The list/array vector family: inner product, its negation, distance and cosine
    // similarity/distance, and the 3-element cross product. DuckDB binds these to FLOAT or
    // DOUBLE only. For the LIST forms a numeric element is cast to DOUBLE, so INTEGER and
    // DECIMAL lists answer DOUBLE and two FLOAT lists answer FLOAT (oracle-checked:
    // typeof(list_inner_product([1,2],[3,4])) is DOUBLE and the FLOAT[] form is FLOAT). The
    // ARRAY forms are stricter: an INTEGER ARRAY is a Binder error for
    // array_inner_product/array_distance/array_cosine_*, while array_cross_product casts it to
    // DOUBLE[3] (both measured on 2.0.1). The cross product returns a fixed ARRAY type, the
    // others a scalar of the same float width as their elements.
    "list_inner_product" | "list_negative_inner_product" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match (arg_types[0], arg_types[1]) {
        (List(left), List(right)) => vector_list_element_type(name, left, right)
        (Null, List(right)) => vector_list_element_type(name, Null, right)
        (List(left), Null) => vector_list_element_type(name, left, Null)
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "'. You might need to add explicit type casts.",
          )
      }
    }
    "array_inner_product"
    | "array_negative_inner_product"
    | "array_distance"
    | "array_cosine_similarity"
    | "array_cosine_distance"
    | "array_cross_product" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match (arg_types[0], arg_types[1]) {
        (Array(left, left_size), Array(right, right_size)) => {
          if left_size != right_size {
            raise EngineError::Binder(
              message=name + ": Array arguments must be of the same size",
            )
          }
          if name == "array_cross_product" && left_size != 3 {
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "'. You might need to add explicit type casts.",
            )
          }
          let element = vector_array_element_type(name, left, right)
          if name == "array_cross_product" {
            Array(element, 3)
          } else {
            element
          }
        }
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "'. You might need to add explicit type casts.",
          )
      }
    }
    // The LIST distance family: list_distance, list_cosine_similarity and
    // list_cosine_distance. DuckDB's candidate set is the FLOAT[] and DOUBLE[] overloads; which
    // one is chosen was measured on 2.0.1:
    //   * a FLOAT[] beside a literal list (INTEGER or DOUBLE elements) answers FLOAT, because
    //     the literal is implicitly cast to the typed side's element type;
    //   * a FLOAT[] beside an EXPLICIT DOUBLE[] (`::DOUBLE[]`, which is not a bind-time
    //     constant here) answers DOUBLE;
    //   * two literal lists answer DOUBLE (neither side is typed);
    //   * any other numeric pair answers DOUBLE.
    // `ScalarCallArg.literal` is exactly the literal/cast distinction those measurements need.
    "list_distance" | "list_cosine_similarity" | "list_cosine_distance" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
      }
      match (arg_types[0], arg_types[1]) {
        (List(left), List(right)) =>
          list_distance_result_type(name, left, right, args)
        (Null, List(right)) =>
          list_distance_result_type(name, Null, right, args)
        (List(left), Null) => list_distance_result_type(name, left, Null, args)
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "'. You might need to add explicit type casts.",
          )
      }
    }

    // `list_concat`/`array_cat`: variadic LIST concatenation. Oracle-checked against 2.0.1:
    // a NULL argument contributes no elements (it does not make the result NULL), and every
    // LIST argument is cast to one common element type. The common type implemented here
    // widens FLOAT to DOUBLE and recurses into nested LISTs; any other mixture is a binder
    // error, as it is in DuckDB.
    "list_concat" | "array_cat" =>
      // DuckDB's zero-argument call answers the empty VARCHAR rather than an empty LIST; the
      // answer is kept instead of inventing a list type the value would contradict.
      if arity == 0 {
        Varchar
      } else {
        let mut inner : LogicalType = LogicalType::Null
        let mut any_list = false
        for ty in arg_types {
          match ty {
            Null | Unknown => ()
            List(element) =>
              if any_list {
                inner = list_concat_element_type(inner, element)
              } else {
                inner = element
                any_list = true
              }
            other =>
              raise EngineError::Binder(
                message="No function matches the given name and argument types '" +
                  name +
                  "': " +
                  other.sql_name() +
                  " is not a LIST",
              )
          }
        }
        // Every argument was NULL: DuckDB answers an untyped NULL, not an empty list.
        if any_list {
          List(inner)
        } else {
          LogicalType::Null
        }
      }
    // `list_append(list, element)` and `list_prepend(element, list)` add one ELEMENT, not a
    // list. Their NULL rules differ from list_concat's: a NULL list is the empty list to
    // append to (`list_append(NULL, 3)` is `[3]`), and a NULL element is appended as NULL.
    "list_append" | "array_push_back" => {
      if arity != 2 {
        raise EngineError::Binder(
          message=name + " takes a LIST and one element",
        )
      }
      list_append_result_type(name, arg_types[0], arg_types[1])
    }
    "list_prepend" | "array_prepend" => {
      if arity != 2 {
        raise EngineError::Binder(
          message=name + " takes one element and a LIST",
        )
      }
      list_append_result_type(name, arg_types[1], arg_types[0])
    }
    // ARRAY_PUSH_FRONT is the odd spelling: it takes the LIST first and the element second,
    // unlike list_prepend/array_prepend. Oracle-checked against 2.0.1
    // (array_push_front([2,3], 1) is [1, 2, 3]).
    "array_push_front" => {
      if arity != 2 {
        raise EngineError::Binder(
          message=name + " takes a LIST and one element",
        )
      }
      list_append_result_type(name, arg_types[0], arg_types[1])
    }
    // `least`/`greatest` are variadic comparisons that IGNORE NULL arguments: a NULL does not
    // poison the answer, unlike almost every other function (oracle: least(1, ..., NULL) is the
    // smallest non-NULL argument). The result is the common type of the non-NULL arguments;
    // DuckDB refuses a call with no arguments and a set of types it cannot combine.
    "least" | "greatest" => {
      if arity == 0 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "()'",
        )
      }
      let mut found : LogicalType = LogicalType::Null
      for ty in arg_types {
        found = least_greatest_common_type(found, ty)
      }
      found
    }
    "equi_width_bins" => equi_width_bins_type(arg_types)
    // `list_has_any`/`list_has_all`: one template `(T[], T[]) -> BOOLEAN`, so a wrong arity or
    // a pair of lists whose element types cannot be deduced to one type is a binder error, not
    // a NULL answer.
    "list_has_any" | "list_has_all" | "array_has_any" | "array_has_all" => {
      if arity != 2 {
        raise EngineError::Binder(
          message=name + " takes exactly two list arguments",
        )
      }
      let ok = match (arg_types[0], arg_types[1]) {
        (List(left), List(right)) => list_has_element_types_ok(left, right)
        (List(_), Null) | (Null, List(_)) | (Null, Null) => true
        _ => false
      }
      if !ok {
        raise EngineError::Binder(
          message="Cannot deduce template type for " + name,
        )
      }
      Boolean
    }
    // `list_intersect`/`array_intersect`: one template `(T[], T[]) -> T[]`, so the element
    // types must be deducible to one type exactly as they are for list_has_any/list_has_all.
    "list_intersect" | "array_intersect" => {
      if arity != 2 {
        raise EngineError::Binder(
          message=name + " takes exactly two list arguments",
        )
      }
      let ok = match (arg_types[0], arg_types[1]) {
        (List(left), List(right)) => list_has_element_types_ok(left, right)
        (List(_), Null) | (Null, List(_)) | (Null, Null) => true
        _ => false
      }
      if !ok {
        raise EngineError::Binder(
          message="Cannot deduce template type for " + name,
        )
      }
      match (arg_types[0], arg_types[1]) {
        (List(left), List(right)) => {
          let inner = if left == LogicalType::Null {
            right
          } else if right == LogicalType::Null || left == right {
            left
          } else if left == LogicalType::Boolean && right.is_numeric() {
            // DuckDB casts a BOOLEAN element to the numeric element type (measured:
            // list_intersect([true, false], [1, 0]) answers [0, 1]).
            right
          } else if right == LogicalType::Boolean && left.is_numeric() {
            left
          } else {
            promote_numeric(left, right)
          }
          List(inner)
        }
        (List(inner), Null) | (Null, List(inner)) => List(inner)
        _ => List(LogicalType::Null)
      }
    }
    // CONCAT has TWO overload families in DuckDB and the arguments select one. Every argument
    // being a scalar casts it to VARCHAR and ignores NULL; any LIST argument selects the LIST
    // form, which requires every other argument to be a LIST too (a NULL contributes nothing) and
    // answers the concatenated list. Measured on 2.0.1: `concat([42])` is `[42]`,
    // `concat([42], [84])` is `[42, 84]`, `concat([42], NULL)` is `[42]`, while
    // `concat([42], 'x')` and `concat([42], [84], 'str')` are binder errors ("Cannot concatenate
    // types INTEGER[], INTEGER[] and VARCHAR - an explicit cast is required"). Refusing every
    // list argument lost the legal single- and multi-list forms.
    "concat" => {
      // DuckDB has no zero-argument overload ("No function matches the given name and argument
      // types 'concat()'"); answering the empty string there was a value the oracle refuses.
      if arity == 0 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'concat()'. You might need to add explicit type casts.",
        )
      }
      // An ARRAY is the fixed-size spelling of a list and selects the same LIST overload:
      // measured on 2.0.1, concat(NULL::INT[3], [1]) is [1] and typeof(concat(NULL::INT[3], NULL::INT[2]))
      // is INTEGER[]. Treating an ARRAY as a scalar answered `concat('a', NULL::INT[3])` with
      // 'a' where DuckDB rejects the pair as "Cannot concatenate types VARCHAR and INTEGER[3]".
      let mut has_list = false
      for ty in arg_types {
        match ty {
          List(_) | Array(_, _) => has_list = true
          _ => ()
        }
      }
      if has_list {
        let elements : Array[LogicalType] = []
        for ty in arg_types {
          match ty {
            List(element) => elements.push(element)
            Array(element, _) => elements.push(element)
            Null => ()
            _ =>
              raise EngineError::Binder(
                message="Cannot concatenate types " +
                  concat_argument_type_list(arg_types) +
                  " - an explicit cast is required",
              )
          }
        }
        List(list_element_type(elements))
      } else {
        Varchar
      }
    }
    // TRIM/LTRIM/RTRIM take one VARCHAR, or a VARCHAR and a VARCHAR set of characters.
    // DuckDB 2.0.1 does not implicitly cast any of them.
    //
    // Every call outside those two overloads is a BINDER error, not an unimplemented feature:
    // the oracle answers `ltrim()` and `ltrim('hello','world','aaa')` with "Binder Error: No
    // function matches the given name and argument types" (test_trim.test pins exactly that
    // message). Recording it as NotSupported made two `statement error` steps look like
    // refusals instead of the rejections they ask for. (DuckDB's grammar rejects the
    // zero-argument `TRIM()` earlier, as a Parser Error, because TRIM is written with its own
    // syntax; this engine parses it as an ordinary call and rejects it here, at bind time,
    // which is also a real rejection of the same invalid statement.)
    "trim" | "ltrim" | "rtrim" => {
      if arity != 1 && arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': " +
            name +
            " takes one or two VARCHAR arguments",
        )
      }
      for ty in arg_types {
        match ty {
          Varchar | Null | Unknown => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(" +
                ty.sql_name() +
                ")': " +
                ty.sql_name() +
                " is not implicitly cast to VARCHAR",
            )
        }
      }
      Varchar
    }
    // TRANSLATE takes exactly three VARCHAR arguments; 2.0.1 does not implicitly cast them, so
    // any other call is a binder error at overload resolution (oracle-checked: translate(1) and
    // translate(1,2,3,4) both report "Binder Error: No function matches ...").
    "translate" => {
      if arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': translate takes exactly three VARCHAR arguments",
        )
      }
      for ty in arg_types {
        match ty {
          Varchar | Null | Unknown => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(" +
                ty.sql_name() +
                ")': " +
                ty.sql_name() +
                " is not implicitly cast to VARCHAR",
            )
        }
      }
      Varchar
    }
    // JACCARD takes two VARCHAR arguments and answers DOUBLE; 2.0.1 does not implicitly cast.
    "jaccard" => {
      if arity != 2 {
        raise EngineError::NotSupported(
          feature="scalar function: edit distance",
          detail="jaccard takes exactly two VARCHAR arguments",
        )
      }
      for ty in arg_types {
        match ty {
          Varchar | Null | Unknown => ()
          _ =>
            raise EngineError::NotSupported(
              feature="scalar function: edit distance",
              detail="jaccard takes VARCHAR arguments; " +
                ty.sql_name() +
                " is not implicitly cast in 2.0.1",
            )
        }
      }
      Double
    }
    // BAR takes three or four DOUBLE arguments (x, min, max[, width]) and answers VARCHAR.
    // DuckDB implicitly casts the integer and decimal family to DOUBLE, so any numeric type is
    // accepted; a non-numeric argument is refused rather than guessed.
    "bar" => {
      if arity != 3 && arity != 4 {
        raise EngineError::NotSupported(
          feature="scalar function: bar",
          detail="bar takes x, min, max and an optional width",
        )
      }
      for ty in arg_types {
        match ty {
          Null | Unknown => ()
          other =>
            if !other.is_numeric() {
              raise EngineError::NotSupported(
                feature="scalar function: bar",
                detail="bar takes numeric arguments; " +
                  other.sql_name() +
                  " is not one",
              )
            }
        }
      }
      Varchar
    }
    // LIST_MODE and LIST_ENTROPY are the LIST-level forms of the MODE and ENTROPY aggregates.
    // Measured on the local CLI (v2.0.0; the corpus step is mode_rewrite.test, judged by the
    // pinned 2.0.1 recording):
    // - list_mode answers the most frequent non-NULL element in the ELEMENT's own type, ties
    //   keep the first occurrence, and an empty/all-NULL/NULL list answers NULL;
    // - list_entropy answers DOUBLE, 0.0 for an empty or all-NULL list and NULL for a NULL list.
    // A non-LIST argument is DuckDB's Binder error (its overload takes LIST), while an ARRAY is
    // accepted through the same implicit ARRAY-to-LIST cast list_unique uses. The value rules
    // are on list_mode_value/list_entropy_value.
    "list_mode" | "list_entropy" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': " +
            name +
            " takes exactly one LIST argument",
        )
      }
      match arg_types[0] {
        List(inner) | Array(inner, _) =>
          if name == "list_mode" {
            inner
          } else {
            Double
          }
        Null | Unknown =>
          if name == "list_mode" {
            LogicalType::Null
          } else {
            Double
          }
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // LIST_UNIQUE (alias ARRAY_UNIQUE) takes one LIST and answers the number of distinct
    // non-NULL elements as UBIGINT (oracle: `typeof(list_unique([1.0, 1.0]))` is UBIGINT). A
    // NULL argument is the untyped NULL list, not a wrong type.
    //
    // A wrong arity and a non-LIST argument are BINDER errors, not refusals: DuckDB's binder has
    // no such overload, and `statement error` steps in the corpus cover all three shapes. A
    // NotSupported here would count a refusal as if it were the rejection the step wants.
    "list_unique" | "array_unique" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': " +
            name +
            " takes exactly one LIST argument",
        )
      }
      // An ARRAY is accepted too: DuckDB casts ARRAY to LIST implicitly for a function argument
      // (measured on 2.0.1: list_unique([1,2,3]::INT[3]) is 3), and an ARRAY value is stored as a
      // Scalar::List here, so the same count applies. A genuinely non-list argument stays the
      // Binder error the oracle reports.
      match arg_types[0] {
        List(_) | Array(_, _) | Null | Unknown => UBigInt
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              other.sql_name() +
              ")': " +
              other.sql_name() +
              " is not a LIST",
          )
      }
    }
    // LIST_DISTINCT takes one LIST or ARRAY and answers a LIST of the same element type.
    // Measured on 2.0.1: typeof(list_distinct([1,2]::INT[2])) is INTEGER[], a NULL ELEMENT is
    // DROPPED rather than kept once (`list_distinct([1, NULL])` is [1]), and an untyped NULL
    // argument answers the NULL type.
    "list_distinct" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'list_distinct(...)': list_distinct takes exactly one LIST argument",
        )
      }
      match arg_types[0] {
        List(inner) => List(inner)
        Array(inner, _) => List(inner)
        Null | Unknown => Null
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'list_distinct(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // LIST_VALUE is variadic: every argument becomes one element of a LIST. The element type
    // is the common type of the arguments, with the untyped NULL adopting the others. Nested
    // lists unify their element types the same way, so `LIST_VALUE([1], [NULL])` is
    // INTEGER[][] rather than a refusal -- oracle-checked against DuckDB 2.0.1.
    "list_value" => LogicalType::List(list_value_element_type(arg_types))
    // ARRAY_VALUE(...) is LIST_VALUE's fixed-size sibling: the arguments unify to one element
    // type and the result is an ARRAY of exactly that many elements (oracle-checked:
    // typeof(array_value(1,2,3)) is INTEGER[3] and typeof(array_value(NULL,1)) is INTEGER[2]).
    // DuckDB refuses the empty call as an Invalid Input error, so a zero-argument array_value
    // is a value error here too rather than a refusal or an empty ARRAY of unknown width.
    "array_value" => {
      if arity == 0 {
        raise EngineError::InvalidInput(
          message="array_value requires at least one argument",
        )
      }
      LogicalType::Array(list_value_element_type(arg_types), arity)
    }
    // STRUCT_EXTRACT(struct, 'field'): the named field's own value and type (oracle:
    // typeof(struct_extract(NULL::STRUCT(a DATE), 'a')) is DATE, and
    // struct_extract({'a':1,'b':'x'},'b') is 'x'). A TUPLE has no field names, so DuckDB
    // refuses the string-key form on it ("unnamed struct, use a numeric index instead"), and a
    // key that is not in the struct is its Binder error naming the key -- never NULL, so a typo
    // cannot become a value.
    "struct_extract" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'struct_extract'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Struct(fields) =>
          match args[1].literal {
            Some(String(text)) =>
              match struct_field_index(fields, text) {
                Some(index) => fields[index.to_int()].type_
                None =>
                  raise EngineError::Binder(
                    message="Could not find key \"" + text + "\" in struct",
                  )
              }
            // A non-constant key has no field to name at bind time. DuckDB resolves it per
            // row; this engine refuses it by name instead of answering NULL.
            _ =>
              raise EngineError::NotSupported(
                feature="scalar function: struct_extract with a non-constant field name",
                detail="the field is chosen at bind time here, so a computed key would need a per-row field lookup this engine does not implement",
              )
          }
        Tuple(_) =>
          raise EngineError::Binder(
            message="struct_extract with a string key cannot be used on an unnamed struct, use a numeric index instead",
          )
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'struct_extract'. You might need to add explicit type casts.",
          )
      }
    }
    // MAP_EXTRACT(map, key): the values whose key equals `key`, as a LIST of the map's VALUE
    // type (oracle: typeof(map_extract(MAP{1:'a'},1)) is VARCHAR[] and
    // typeof(map_extract(NULL::MAP(INT,DATE),1)) is DATE[]). An absent or NULL key answers the
    // EMPTY list, never NULL; a NULL map answers NULL.
    "map_extract" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'map_extract'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Map(_, value) => LogicalType::List(value)
        _ =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'map_extract(" +
              arg_types[0].sql_name() +
              ", " +
              arg_types[1].sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // STRING_SPLIT / STR_SPLIT: a VARCHAR split on a literal separator, as a VARCHAR LIST.
    // DuckDB has a two-argument VARCHAR overload; anything else is refused rather than
    // coerced. An empty separator splits into characters; a NULL separator answers the whole
    // string as the only element (oracle-checked, `string_split('abc', NULL)` is `[abc]`).
    "string_split" | "str_split" => {
      if arity != 2 {
        raise EngineError::NotSupported(
          feature="scalar function: list functions",
          detail=name + " takes exactly two VARCHAR arguments",
        )
      }
      match arg_types[0] {
        Varchar | Null | Unknown => ()
        other =>
          raise EngineError::NotSupported(
            feature="scalar function: list functions",
            detail=name +
              " takes a VARCHAR string; " +
              other.sql_name() +
              " is not one",
          )
      }
      match arg_types[1] {
        Varchar | Null | Unknown => List(Varchar)
        other =>
          raise EngineError::NotSupported(
            feature="scalar function: list functions",
            detail=name +
              " takes a VARCHAR separator; " +
              other.sql_name() +
              " is not one",
          )
      }
    }
    // LIST_WHERE(list, mask): the mask selects positions, so the result keeps the list's own
    // element type (its length is the MASK's length, not the list's). DuckDB types either
    // untyped-NULL argument as the NULL logical type and answers NULL.
    "list_where" => {
      if arity != 2 {
        raise EngineError::NotSupported(
          feature="scalar function: list functions",
          detail=name + " takes exactly two arguments: LIST, LIST",
        )
      }
      // A fixed-size ARRAY is the LIST family's other spelling: DuckDB casts it to a LIST for
      // this call and reports a LIST result (measured on 2.0.1: typeof(list_where([1,2,3]::INT[3],
      // [true,false,true]::BOOLEAN[3])) is INTEGER[]), so the element type is what the result
      // keeps and the size plays no part in the answer.
      match arg_types[0] {
        Null | Unknown => Null
        List(inner) | Array(inner, _) =>
          match arg_types[1] {
            Null | Unknown => Null
            List(Boolean) | Array(Boolean, _) | List(Null) => List(inner)
            other =>
              raise EngineError::NotSupported(
                feature="scalar function: list functions",
                detail=name +
                  " takes a BOOLEAN mask; " +
                  other.sql_name() +
                  " is not one",
              )
          }
        other =>
          raise EngineError::NotSupported(
            feature="scalar function: list functions",
            detail=name +
              " takes a LIST as its first argument; " +
              other.sql_name() +
              " is not one",
          )
      }
    }
    // LPAD/RPAD take exactly three arguments: VARCHAR, INTEGER, VARCHAR. 2.0.1 has no other
    // overload and casts neither the count nor the fill, so a BIGINT count or an INTEGER fill
    // is rejected at overload resolution, not coerced.
    //
    // The rejection is a BINDER error (oracle: "Binder Error: No function matches the given
    // name and argument types 'lpad(STRING_LITERAL, INTEGER_LITERAL, INTEGER_LITERAL)'" with the
    // one candidate `lpad(string VARCHAR, count INTEGER, "character" VARCHAR)`). Refusing it as
    // NotSupported recorded test_pad.test's eight `statement error` steps as unimplemented
    // features instead of the Binder errors they ask for.
    "lpad" | "rpad" => {
      if arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)': " +
            name +
            " takes (VARCHAR, INTEGER, VARCHAR)",
        )
      }
      match arg_types[0] {
        Varchar | Null | Unknown => ()
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(" +
              other.sql_name() +
              ", ...)': " +
              other.sql_name() +
              " is not implicitly cast to VARCHAR",
          )
      }
      match arg_types[1] {
        Integer | SmallInt | TinyInt | Null | Unknown => ()
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(..., " +
              other.sql_name() +
              ", ...)': " +
              other.sql_name() +
              " is not implicitly cast to INTEGER",
          )
      }
      match arg_types[2] {
        Varchar | Null | Unknown => ()
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types '" +
              name +
              "(..., " +
              other.sql_name() +
              ")': " +
              other.sql_name() +
              " is not implicitly cast to VARCHAR",
          )
      }
      Varchar
    }
    // CONCAT_WS needs a VARCHAR separator plus at least one string argument. DuckDB 2.0.1 does
    // not implicitly cast the separator (concat_ws(1, 'a') is a binder error), and it flattens a
    // LIST argument one level.
    "concat_ws" => {
      if arity < 2 {
        // 2.0.1 raises a BINDER error here ("No function matches ... 'concat_ws()'"), not a
        // missing-feature error: the call is invalid DuckDB, not a feature this engine lacks.
        // The distinction is observable in the SQLLogicTest harness, which counts a NotSupported
        // refusal as UNSUPPORTED and a binder rejection as a correctly refused step.
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'concat_ws(...)': concat_ws takes a VARCHAR separator and at least one argument",
        )
      }
      match arg_types[0] {
        Varchar | Null => ()
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'concat_ws(" +
              other.sql_name() +
              ", ...)': " +
              other.sql_name() +
              " is not implicitly cast to VARCHAR",
          )
      }
      // A LIST-of-LIST cannot be flattened into text. 2.0.1 refuses it with "concat_ws() does
      // not support nested lists", at bind time and as a Binder error, so the category is
      // Binder here instead of a missing-feature refusal.
      for i = 1; i < arity; i = i + 1 {
        match arg_types[i] {
          List(List(_)) =>
            raise EngineError::Binder(
              message="concat_ws() does not support nested lists",
            )
          _ => ()
        }
      }
      Varchar
    }
    // INSTR is BIGINT-valued and binds only for VARCHAR arguments, exactly like levenshtein: an
    // INTEGER argument is a binder error in 2.0.1, not an implicit cast.
    "instr" | "strpos" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'instr(...)': instr takes exactly two VARCHAR arguments",
        )
      }
      for ty in arg_types {
        match ty {
          Varchar | Null | Unknown => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'instr(...)': " +
                ty.sql_name() +
                " is not implicitly cast to VARCHAR",
            )
        }
      }
      BigInt
    }
    // BIT_COUNT counts the one bits of the value's representation at its TYPE's width. 2.0.1's
    // overloads are TINYINT/SMALLINT/INTEGER/BIGINT -> TINYINT and HUGEINT -> SMALLINT; the
    // narrow unsigned types are accepted through an implicit cast and answer TINYINT as well.
    // UHUGEINT has no overload, so it is a binder error rather than an approximated count.
    "bit_count" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'bit_count(...)': bit_count takes exactly one argument",
        )
      }
      match arg_types[0] {
        // BIT counts its set bits and answers BIGINT (oracle: typeof(bit_count(BIT)) is
        // BIGINT, unlike the integer overloads' TINYINT/SMALLINT).
        Bit => BigInt
        HugeInt => SmallInt
        TinyInt
        | SmallInt
        | Integer
        | BigInt
        | UTinyInt
        | USmallInt
        | UInteger
        | UBigInt
        | Null
        | Unknown => TinyInt
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'bit_count(" +
              other.sql_name() +
              ")': " +
              other.sql_name() +
              " has no bit_count overload",
          )
      }
    }
    // get_bit(bitstring, index) reads one bit by position from the LEFT and answers INTEGER.
    "get_bit" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'get_bit(...)': get_bit takes exactly two arguments",
        )
      }
      match arg_types[0] {
        Bit | Null | Unknown =>
          match arg_types[1] {
            Null | Unknown => Integer
            _ =>
              if integer_argument_type(arg_types[1]) {
                Integer
              } else {
                raise EngineError::Binder(
                  message="No function matches the given name and argument types 'get_bit(BIT, " +
                    arg_types[1].sql_name() +
                    ")'",
                )
              }
          }
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'get_bit(" +
              other.sql_name() +
              ", ...)': the first argument must be a BIT value",
          )
      }
    }
    // XOR is the bitwise XOR over the INTEGER family with the arithmetic promotion rule.
    // 2.0.1 has no UHUGEINT/signed overload (a binder error), and two untyped NULLs bind as
    // BIGINT (oracle: typeof(xor(NULL, NULL))).
    "xor" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'xor(...)': xor takes exactly two integer arguments",
        )
      }
      let left = arg_types[0]
      let right = arg_types[1]
      let left_untyped = left == Null || left == Unknown
      let right_untyped = right == Null || right == Unknown
      if !(left.is_integer() || left_untyped) ||
        !(right.is_integer() || right_untyped) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'xor(" +
            left.sql_name() +
            ", " +
            right.sql_name() +
            ")': xor takes two INTEGER operands",
        )
      }
      if left_untyped && right_untyped {
        return BigInt
      }
      if left_untyped {
        return right
      }
      if right_untyped {
        return left
      }
      if left == UHugeInt || right == UHugeInt {
        if left == UHugeInt && right == UHugeInt {
          return UHugeInt
        }
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'xor(" +
            left.sql_name() +
            ", " +
            right.sql_name() +
            ")': 2.0.1 has no UHUGEINT/signed XOR overload",
        )
      }
      promote_numeric(left, right)
    }
    // MAKE_TIMESTAMP's two 2.0.1 forms: (micros BIGINT) and
    // (year, month, day, hour, minute BIGINT, seconds DOUBLE). A HUGEINT argument has no
    // implicit cast to BIGINT in 2.0.1 (a binder error), while the narrow integer types do.
    "make_timestamp" =>
      if arity == 1 {
        match arg_types[0] {
          TinyInt | SmallInt | Integer | BigInt | Null | Unknown => Timestamp
          other =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'make_timestamp(" +
                other.sql_name() +
                ")': " +
                other.sql_name() +
                " is not implicitly cast to BIGINT",
            )
        }
      } else if arity == 6 {
        for i = 0; i < 5; i = i + 1 {
          match arg_types[i] {
            TinyInt | SmallInt | Integer | BigInt | Null | Unknown => ()
            other =>
              raise EngineError::Binder(
                message="No function matches the given name and argument types 'make_timestamp(...)': " +
                  other.sql_name() +
                  " is not implicitly cast to BIGINT",
              )
          }
        }
        match arg_types[5] {
          Float
          | Double
          | TinyInt
          | SmallInt
          | Integer
          | BigInt
          | Decimal(_, _)
          | Null
          | Unknown => Timestamp
          other =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'make_timestamp(...)': " +
                other.sql_name() +
                " is not implicitly cast to DOUBLE",
            )
        }
      } else {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'make_timestamp': 2.0.1 has a one-argument and a six-argument form",
        )
      }
    // MAKE_TIMESTAMP_NS(nanos BIGINT) -> TIMESTAMP_NS. Measured on 2.0.1: the argument is
    // implicitly cast from every integer width up to UINTEGER, while HUGEINT, UHUGEINT and
    // UBIGINT have no implicit cast to BIGINT and are the binder error DuckDB raises.
    "make_timestamp_ns" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'make_timestamp_ns(...)': it takes exactly one BIGINT argument",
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
        | Null
        | Unknown => TimestampNs
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'make_timestamp_ns(" +
              other.sql_name() +
              ")': " +
              other.sql_name() +
              " is not implicitly cast to BIGINT",
          )
      }
    }
    // EPOCH_NS is BIGINT and has an overload per temporal type. TIMESTAMP and TIMESTAMP_NS are
    // implemented (the units are exact); the other temporal kinds keep a named refusal rather
    // than being answered in the wrong unit. A non-temporal argument is DuckDB's own binder
    // error: there is no VARCHAR/DOUBLE overload.
    "epoch_ns" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'epoch_ns(...)': it takes exactly one temporal argument",
        )
      }
      match arg_types[0] {
        Timestamp | TimestampNs | Null | Unknown => BigInt
        other =>
          if is_temporal_type(other) {
            raise EngineError::NotSupported(
              feature="epoch_ns over " + other.sql_name(),
              detail="epoch_ns is implemented for TIMESTAMP and TIMESTAMP_NS; the other temporal kinds have their own unit convention and are refused rather than answered in the wrong unit",
            )
          } else {
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'epoch_ns(" +
                other.sql_name() +
                ")'.",
            )
          }
      }
    }
    // TRY_STRPTIME is TIMESTAMP-valued and needs a VARCHAR text plus a CONSTANT VARCHAR format;
    // 2.0.1 raises a Binder error for a non-constant format and for a wrong argument type.
    "try_strptime" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'try_strptime(...)': try_strptime takes a VARCHAR text and a VARCHAR format",
        )
      }
      for ty in arg_types {
        match ty {
          Varchar | Null | Unknown => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'try_strptime(...)': " +
                ty.sql_name() +
                " is not implicitly cast to VARCHAR",
            )
        }
      }
      match args[1].literal {
        None =>
          raise EngineError::Binder(
            message="The \"format\" argument in function \"try_strptime\" must be a constant expression",
          )
        Some(Null) => ()
        Some(String(format)) =>
          match strptime_unsupported_specifier(format) {
            Some(specifier) =>
              raise EngineError::NotSupported(
                feature="strptime format specifier " + specifier,
                detail="2.0.1 supports this specifier but this engine implements only %Y %y %m %d %H %M %S %f and %%",
              )
            None => ()
          }
        Some(_) =>
          raise EngineError::Internal(
            message="a constant try_strptime format was bound as a non-VARCHAR value",
          )
      }
      Timestamp
    }
    // HASH is VARIADIC over ANY: hash(x, y, ...) hashes the first value and folds every
    // remaining value into it with CombineHashScalar. The VALUE is DuckDB's own 64-bit hash
    // (hash_value.mbt, reproduced from the 2.0.1 source) and the result type is UBIGINT.
    // Zero arguments are DuckDB's binder error, and a type whose mixing is not reproduced
    // exactly is refused BY NAME at bind time rather than answered with a different number.
    "hash" => {
      if arity == 0 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'hash()'. You might need to add explicit type casts.",
        )
      }
      for type_ in arg_types {
        hash_check_type(type_)
      }
      UBigInt
    }
    // MD5 is VARCHAR -> VARCHAR. The pin also has a BLOB overload, which hashes the raw bytes,
    // and no INTEGER one (measured on 2.0.1: md5(1) is a binder error).
    "md5" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'md5(...)': md5 takes exactly one VARCHAR or BLOB argument",
        )
      }
      match arg_types[0] {
        Varchar | Blob | Null | Unknown => Varchar
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'md5(" +
              other.sql_name() +
              ") ' . You might need to add explicit type casts.",
          )
      }
    }
    // NFC_NORMALIZE is VARCHAR -> VARCHAR and binds only for a VARCHAR argument, like
    // strip_accents: 2.0.1 raises a binder error for an INTEGER rather than casting it.
    "nfc_normalize" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'nfc_normalize(...)': nfc_normalize takes exactly one VARCHAR argument",
        )
      }
      match arg_types[0] {
        Varchar | Null | Unknown => Varchar
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'nfc_normalize(" +
              other.sql_name() +
              ") : " +
              other.sql_name() +
              " is not implicitly cast to VARCHAR",
          )
      }
    }
    // STRIP_ACCENTS is VARCHAR -> VARCHAR and binds only for a VARCHAR argument (2.0.1 raises a
    // binder error for an INTEGER, not an implicit cast).
    "strip_accents" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'strip_accents(...)': strip_accents takes exactly one VARCHAR argument",
        )
      }
      match arg_types[0] {
        Varchar | Null | Unknown => Varchar
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'strip_accents(" +
              other.sql_name() +
              ")': " +
              other.sql_name() +
              " is not implicitly cast to VARCHAR",
          )
      }
    }
    // `replace(string, source, target)`: exactly THREE VARCHAR arguments. DuckDB has no
    // one-, two- or four-argument overload and raises a Binder error for each, so answering
    // NULL for `replace(1)` was a plausible value where the oracle refuses the call. NULL is
    // accepted in any position (it is implicitly cast to VARCHAR) and the result is NULL.
    "replace" => {
      if arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'replace(" +
            "...)' with " +
            arity.to_string() +
            " arguments: replace takes a VARCHAR string, a VARCHAR source and a VARCHAR target",
        )
      }
      for ty in arg_types {
        match ty {
          Varchar | Null | Unknown => ()
          other =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'replace(...)': " +
                other.sql_name() +
                " is not implicitly cast to VARCHAR",
            )
        }
      }
      Varchar
    }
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
    // `NULLIF` is bound as its own node (see BoundExpr::BNullIf) so that each argument is
    // evaluated once. This arm exists for `infer_expr_type`, which types a raw AST call
    // without binding it, and it states the same rule: the result is the first argument's
    // type, NULL included (oracle-checked against 2.0.1).
    "nullif" => {
      if arity != 2 {
        raise EngineError::NotSupported(
          feature="scalar function",
          detail="nullif takes exactly two arguments",
        )
      }
      arg_types[0]
    }
    // parse_path(path[, separator]) -> VARCHAR[]. The separator option is one of system,
    // forward_slash, backslash and both_slash; anything else (NULL, '', '@') means both_slash.
    "parse_path" => {
      path_require_arity(name, arity, 1, 2)
      path_require_varchar(arg_types[0], name, 1)
      if arity == 2 {
        path_require_varchar(arg_types[1], name, 2)
      }
      List(Varchar)
    }
    // parse_filename has four overloads: (path), (path, separator), (path, trim_extension) and
    // (path, trim_extension, separator). Which one a TWO-argument call means is decided by the
    // second argument's TYPE, exactly as DuckDB's overload resolution decides it: a BOOLEAN is
    // trim_extension, a VARCHAR is the separator.
    "parse_filename" => {
      path_require_arity(name, arity, 1, 3)
      path_require_varchar(arg_types[0], name, 1)
      if arity >= 2 {
        match arg_types[1] {
          Boolean | Varchar | Null | Unknown => ()
          other =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "': argument 2 is " +
                other.sql_name() +
                ", and parse_filename takes a BOOLEAN trim_extension or a VARCHAR separator",
            )
        }
      }
      if arity == 3 {
        path_require_varchar(arg_types[2], name, 3)
      }
      Varchar
    }
    // parse_dirname and parse_dirpath take (path) or (path, separator); a BOOLEAN second
    // argument has no overload (oracle-checked: a binder error, not a coercion).
    "parse_dirname" | "parse_dirpath" => {
      path_require_arity(name, arity, 1, 2)
      path_require_varchar(arg_types[0], name, 1)
      if arity == 2 {
        path_require_varchar(arg_types[1], name, 2)
      }
      Varchar
    }
    // path_join is variadic over VARCHAR and takes at least one path.
    "path_join" => {
      if arity < 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'path_join'",
        )
      }
      for i = 0; i < arity; i = i + 1 {
        path_require_varchar(arg_types[i], name, i + 1)
      }
      Varchar
    }
    // The regular-expression family. Its typing rules depend on CONSTANT arguments (the
    // regexp_extract group index and every options string), so they live next to the
    // implementation in regex_functions.mbt rather than being guessed from types here.
    "regexp_matches"
    | "regexp_full_match"
    | "regexp_replace"
    | "regexp_extract"
    | "regexp_extract_all"
    | "string_split_regex"
    | "regexp_split_to_array"
    | "regex quantifier operator" =>
      re_scalar_result_type(name.to_lower(), args)
    // The measured tail of the scalar-function bucket. Each rule lives next to its
    // implementation in tail_scalar.mbt, which carries the 2.0.1 measurement.
    "can_cast_implicitly" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'can_cast_implicitly'. You might need to add explicit type casts.",
        )
      }
      Boolean
    }
    "list_select" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'list_select'. You might need to add explicit type casts.",
        )
      }
      match arg_types[1] {
        List(_) | Null | Unknown => ()
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'list_select(LIST, " +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
      match arg_types[0] {
        List(inner) => List(inner)
        Array(inner, _) => List(inner)
        Null | Unknown => Null
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'list_select(" +
              other.sql_name() +
              ", ...)'. You might need to add explicit type casts.",
          )
      }
    }
    // list_grade_up answers the positions that sort the list, so its type is BIGINT[] whatever
    // the element type is (measured on 2.0.1: typeof(list_grade_up(NULL::INT[])) is BIGINT[]).
    // An UNTYPED NULL has no element type to sort, and the oracle's answer for it was not
    // measured, so it is refused by name rather than answered.
    "list_grade_up" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function: list_grade_up",
          detail="only the one-argument form is implemented; the direction and NULL-order arguments were not measured",
        )
      }
      match arg_types[0] {
        List(_) => List(BigInt)
        Null | Unknown =>
          raise EngineError::NotSupported(
            feature="scalar function: list_grade_up over an untyped NULL",
            detail="an untyped NULL has no element type and the oracle's answer for it was not measured",
          )
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'list_grade_up(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // list_reverse_sort keeps the argument's LIST type, exactly as list_sort does (measured:
    // typeof(list_reverse_sort(NULL::INT[])) is INTEGER[]).
    "list_reverse_sort" => {
      if arity != 1 {
        raise EngineError::NotSupported(
          feature="scalar function: list_reverse_sort",
          detail="only the one-argument form is implemented",
        )
      }
      match arg_types[0] {
        List(_) => arg_types[0]
        Null | Unknown =>
          raise EngineError::NotSupported(
            feature="scalar function: list_reverse_sort over an untyped NULL",
            detail="an untyped NULL has no element type and the oracle's answer for it was not measured",
          )
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'list_reverse_sort(" +
              other.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
      }
    }
    // range()/generate_series() in SELECT position answer a LIST. The integer overloads give
    // BIGINT[]; the three-argument form whose step is an INTERVAL is the TIMESTAMP overload and
    // gives TIMESTAMP[] (measured: typeof(generate_series(timestamp '2020-01-01', timestamp
    // '2020-03-01', interval '1 day')) is TIMESTAMP[]). A DATE bound, a TIMESTAMP_S bound or a
    // two-argument timestamp call has an overload in the oracle that was not measured here, so
    // it is refused by name instead of guessed.
    "range" | "generate_series" => {
      if arity < 1 || arity > 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)'. You might need to add explicit type casts.",
        )
      }
      // A TIMESTAMP bound selects the timestamp overload, whose step must be an INTERVAL (or
      // the untyped NULL, which answers NULL).
      if arity == 3 && (arg_types[0] == Timestamp || arg_types[1] == Timestamp) {
        match arg_types[2] {
          Interval | Null | Unknown => ()
          _ =>
            raise EngineError::NotSupported(
              feature="scalar function: range()/generate_series() over a TIMESTAMP bound",
              detail="a TIMESTAMP series takes an INTERVAL step; the step given is " +
                arg_types[2].sql_name(),
            )
        }
        for i = 0; i < 2; i = i + 1 {
          match arg_types[i] {
            Timestamp | Null | Unknown => ()
            _ =>
              raise EngineError::NotSupported(
                feature="scalar function: range()/generate_series() over a non-TIMESTAMP bound",
                detail="only the TIMESTAMP bounds were measured; a DATE or unit-specific timestamp overload is not implemented",
              )
          }
        }
        return List(Timestamp)
      }
      let mut all_integer = true
      for type_ in arg_types {
        match type_ {
          Null | Unknown => ()
          _ => if integer_type_width(type_) is None { all_integer = false }
        }
      }
      if all_integer {
        return List(BigInt)
      }
      raise EngineError::NotSupported(
        feature="scalar function: range()/generate_series() over a non-integer argument",
        detail="only the integer overloads and the TIMESTAMP-with-INTERVAL-step overload were measured",
      )
    }
    // SWITCH(value, map, default): the map's value type, unified with the default. Only the MAP
    // overload was measured.
    "switch" => {
      if arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'switch'. You might need to add explicit type casts.",
        )
      }
      match arg_types[1] {
        Map(_, value) =>
          match (value, arg_types[2]) {
            (Null, default) => default
            (value, Null) | (value, Unknown) => value
            (value, default) =>
              if value == default {
                value
              } else {
                raise EngineError::NotSupported(
                  feature="scalar function: switch",
                  detail="a default whose type differs from the map's value type was not measured",
                )
              }
          }
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function: switch",
            detail="SWITCH is implemented for the MAP overload only",
          )
      }
    }
    // current_schemas(BOOLEAN) answers the session search path. This engine does not model a
    // search path, so a BOOLEAN argument is refused by name; the argument TYPE check is the
    // oracle's (measured: current_schemas('true') is the Binder error "current_schemas requires
    // a boolean input"), which is what the corpus's statement error step asks for.
    "current_schemas" => {
      if arity != 1 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'current_schemas'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        Boolean | Null | Unknown =>
          raise EngineError::NotSupported(
            feature="current_schemas",
            detail="the session search path is not modelled; only the argument-type rejection is implemented",
          )
        _ =>
          raise EngineError::Binder(
            message="current_schemas requires a boolean input",
          )
      }
    }
    // list_aggr(list, 'sum'): HUGEINT for an integer element type (measured:
    // typeof(list_aggr(NULL::INT[], 'sum')) is HUGEINT). Other aggregate names and element
    // types were not measured and are refused at evaluation.
    "list_aggr" => {
      if arity != 2 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'list_aggr'. You might need to add explicit type casts.",
        )
      }
      match arg_types[0] {
        List(inner) | Array(inner, _) =>
          match inner {
            Null | Unknown => HugeInt
            _ =>
              if integer_type_width(inner) is Some(_) {
                HugeInt
              } else {
                raise EngineError::NotSupported(
                  feature="scalar function: list_aggr",
                  detail="list_aggr(list, 'sum') is implemented for integer elements only",
                )
              }
          }
        Null | Unknown => Null
        other =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'list_aggr(" +
              other.sql_name() +
              ", ...)'. You might need to add explicit type casts.",
          )
      }
    }
    // jaro similarity: two VARCHAR arguments and an optional numeric score cutoff. Measured on
    // 2.0.1: a non-VARCHAR argument is "No function matches ..." (there is no implicit numeric
    // to VARCHAR cast for this call), and the cutoff accepts the numeric types DuckDB casts to
    // DOUBLE, DECIMAL(2,1) literals included. The result is DOUBLE for every input, including
    // an untyped NULL pair.
    "jaro_similarity" | "jaro_winkler_similarity" => {
      if arity < 2 || arity > 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "(...)'. You might need to add explicit type casts.",
        )
      }
      for i = 0; i < 2; i = i + 1 {
        match arg_types[i] {
          Varchar | Null | Unknown => ()
          _ =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types '" +
                name +
                "(" +
                arg_types[0].sql_name() +
                ", " +
                arg_types[1].sql_name() +
                ")'. You might need to add explicit type casts.",
            )
        }
      }
      if arity == 3 {
        match arg_types[2] {
          Null | Unknown => ()
          other =>
            if !other.is_numeric() {
              raise EngineError::Binder(
                message="No function matches the given name and argument types '" +
                  name +
                  "(VARCHAR, VARCHAR, " +
                  other.sql_name() +
                  ")'. You might need to add explicit type casts.",
              )
            }
        }
      }
      Double
    }
    other =>
      raise unknown_scalar_function_error(
        other, "; supported: upper, lower, length, abs, coalesce",
      )
  }
}

///|
/// `array_length(x)` and `array_length(x, dim)`: the size of `x` along the 1-based dimension
/// `dim`, as BIGINT.
///
/// Every rule below was measured on the pinned 2.0.1 oracle:
///
///   * `dim` is optional and defaults to 1 (`array_length([1,2,3])` is 3).
///   * A LIST answers its element count for dimension 1 and nothing else. Every other dimension
///     -- 0, a negative one, 2 -- is DuckDB's own "array_length for lists with dimensions other
///     than 1 not implemented" error, so a ragged list has no first-inner-length rule to copy:
///     `array_length([[1,2],[3]], 2)` is an error in the oracle, not 2.
///   * A fixed-size ARRAY answers the size its TYPE declares along that dimension:
///     INTEGER[2][3] is 3 for dimension 1 and 2 for dimension 2. A dimension outside 1..(the
///     number of nested ARRAY sizes) is an out-of-range error naming the bound; a LIST nested
///     inside an ARRAY (INTEGER[][2]) contributes no dimension, so dimension 2 is out of range
///     there.
///   * A NULL `dim` answers NULL.
///   * A NULL `x` answers NULL before the dimension is looked at, so
///     `array_length(NULL::INTEGER[3], 2)` is NULL rather than an out-of-range error.
///   * The dimension parameter is BIGINT: TINYINT, SMALLINT, INTEGER, BIGINT, UTINYINT,
///     USMALLINT and UINTEGER bind; UBIGINT, HUGEINT, DECIMAL, DOUBLE and BOOLEAN are Binder
///     errors. A VARCHAR binds only as a string LITERAL (DuckDB's implicit cast), whose text
///     must parse as an integer, so `array_length([1,2], 'x')` is the oracle's conversion error;
///     a VARCHAR expression has no implicit cast and is a Binder error. DuckDB's constant
///     folder answers NULL when the LIST argument is a constant NULL and never evaluates the
///     string cast, so only an UNTYPED NULL list -- which can only be NULL -- skips the parse
///     here; a TYPED constant NULL list with an unparsable dimension is refused where the
///     oracle folds, because this engine folds nothing at bind time and answering NULL for
///     `array_length(null_array_column, 'x')` -- which the oracle rejects -- would be a
///     plausible wrong value.
///   * A non-list argument is a Binder error. A VARIANT argument is refused by name: the oracle
///     answers NULL for a constant NULL variant (its binder folds the whole call) but
///     "array_length can only be used on arrays or lists" for any variant VALUE, and answering
///     NULL for a variant column would be a plausible wrong value. This engine cannot tell a
///     constant NULL variant from a variant column, so it refuses both.
fn array_length_call_type(
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let arity = args.length()
  if arity != 1 && arity != 2 {
    raise EngineError::Binder(message=array_length_no_match(args))
  }
  match args[0].type_ {
    List(_) | Array(_, _) | Null | Unknown => ()
    Variant =>
      raise EngineError::Binder(
        message="array_length can only be used on arrays or lists",
      )
    _ => raise EngineError::Binder(message=array_length_no_match(args))
  }
  if arity == 2 {
    match args[1].type_ {
      TinyInt
      | SmallInt
      | Integer
      | BigInt
      | UTinyInt
      | USmallInt
      | UInteger
      | Null
      | Unknown => ()
      Varchar =>
        match args[1].literal {
          Some(String(text)) =>
            // An untyped NULL list is NULL whatever the dimension says, and DuckDB's constant
            // folder never evaluates the cast for it (`array_length(NULL, 'x')` is NULL). The
            // dimension's TYPE is still checked: `array_length(NULL, 1.5)` is a Binder error.
            if args[0].type_ != Null && args[0].type_ != Unknown {
              match array_length_dim_from_text(text) {
                Some(_) => ()
                None =>
                  raise EngineError::Conversion(
                    message="Could not convert string '" + text + "' to INT64",
                  )
              }
            }
          _ => raise EngineError::Binder(message=array_length_no_match(args))
        }
      _ => raise EngineError::Binder(message=array_length_no_match(args))
    }
  }
  BigInt
}

///|
/// The oracle's binder wording for an `array_length` call it has no overload for.
fn array_length_no_match(args : Array[ScalarCallArg]) -> String {
  let names = args.map(fn(arg) { arg.type_.sql_name() })
  "No function matches the given name and argument types 'array_length(" +
  names.join(", ") +
  ")'. You might need to add explicit type casts."
}

///|
/// Parse an `array_length` dimension written as a string literal.
///
/// DuckDB's implicit VARCHAR-to-BIGINT cast trims surrounding whitespace and accepts a leading
/// sign; measured on 2.0.1, `array_length([1,2], ' 1')` and `array_length([1,2], '+1')` are both
/// 2, while `'x'` is the conversion error quoted above.
fn array_length_dim_from_text(text : String) -> Int64? {
  let trimmed = text.trim().to_owned()
  let body = if trimmed.has_prefix("+") {
    trimmed[1:].to_owned()
  } else {
    trimmed
  }
  Some(@str.parse_int64(body)) catch {
    _ => None
  }
}

///|
/// The optional dimension argument of `array_length`, or None when it is NULL.
///
/// A VARCHAR dimension is reachable only as a string literal, which the binder has already
/// parsed; parsing again here keeps a direct `scalar_apply` caller from bypassing the rule.
fn array_length_dimension(args : Array[Scalar]) -> Int64? raise EngineError {
  if args.length() == 1 {
    return Some(1L)
  }
  match args[1] {
    Null => None
    Int(value) => Some(value)
    String(text) =>
      match array_length_dim_from_text(text) {
        Some(value) => Some(value)
        None =>
          raise EngineError::Conversion(
            message="Could not convert string '" + text + "' to INT64",
          )
      }
    _ =>
      raise EngineError::Internal(
        message="array_length was evaluated with a non-integer dimension",
      )
  }
}

///|
/// The sizes an ARRAY type declares, outermost first: INTEGER[2][3] answers [3, 2].
fn array_dimension_sizes(type_ : LogicalType) -> Array[Int32] {
  let sizes : Array[Int32] = []
  array_dimension_sizes_into(type_, sizes)
  sizes
}

///|
fn array_dimension_sizes_into(
  type_ : LogicalType,
  sizes : Array[Int32],
) -> Unit {
  match type_ {
    Array(inner, size) => {
      sizes.push(size)
      array_dimension_sizes_into(inner, sizes)
    }
    _ => ()
  }
}

///|
/// One dimension of a fixed-size ARRAY, read from its TYPE.
fn array_length_of_array(
  type_ : LogicalType,
  dim : Int64,
) -> Scalar raise EngineError {
  let sizes = array_dimension_sizes(type_)
  if dim < 1L || dim > sizes.length().to_int64() {
    raise EngineError::InvalidInput(
      message="array_length dimension '" +
        dim.to_string() +
        "' out of range (min: '1', max: '" +
        sizes.length().to_string() +
        "')",
    )
  }
  Scalar::Int(sizes[(dim - 1L).to_int()].to_int64())
}

///|
/// `array_length` at evaluation.
///
/// `arg_types` carries the bound argument types because an ARRAY's sizes live in its TYPE, not
/// in its value: `[1,2,3]::INTEGER[3]` and `[1,2,3]` are the same value at runtime, and only the
/// ARRAY type knows the declared extent that dimension 1..n answers.
fn array_length_apply(
  args : Array[Scalar],
  arg_types : Array[LogicalType],
) -> Scalar raise EngineError {
  // A NULL list or array answers NULL before the dimension is looked at (measured:
  // array_length(NULL::INTEGER[3], 2) is NULL, not an out-of-range error).
  match args[0] {
    Null => return Scalar::Null
    List(values) =>
      match array_length_dimension(args) {
        None => Scalar::Null
        Some(dim) => {
          let bound = if arg_types.length() > 0 {
            arg_types[0]
          } else {
            LogicalType::List(LogicalType::Unknown)
          }
          match bound {
            Array(_, _) => array_length_of_array(bound, dim)
            _ =>
              // A LIST has one dimension to measure. DuckDB itself raises "array_length for
              // lists with dimensions other than 1 not implemented" for every other dimension,
              // including 0, a negative one and a ragged list's second dimension, so there is
              // no inner-length value to answer with.
              if dim == 1L {
                Scalar::Int(values.length().to_int64())
              } else {
                // DuckDB rejects this call itself, with "array_length for lists with
                // dimensions other than 1 not implemented". It is an InvalidInput rejection
                // rather than a NotSupported refusal: the engine HAS judged the statement and
                // knows there is no value to answer, which is exactly what the oracle says.
                // (A fixed-size ARRAY takes the range-check path above instead, because DuckDB
                // answers "array_length dimension 'n' out of range" for it.)
                raise EngineError::InvalidInput(
                  message="array_length for lists with dimensions other than 1 not implemented",
                )
              }
          }
        }
      }
    _ =>
      raise EngineError::Internal(
        message="array_length was evaluated on a value that is not a list",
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
/// A numeric scalar as a Double, for the functions that return DOUBLE anyway.
///
/// `ln`, `log`, `log2`, `exp`, `ceil`, `floor` and `cos` all return DOUBLE, so converting a
/// HUGEINT, an UHUGEINT or a DECIMAL here loses nothing the result could have kept -- DuckDB
/// auto-casts those arguments to DOUBLE for the same functions. `abs` must NOT use this: it
/// keeps the argument's exact type, so it converts nothing.
///
/// Why it exists: those arms used to match only `Int` and `Double`, and fell through to
/// `Scalar::Null` for every other numeric type. SUM over an integer column is HUGEINT, so
/// `ln(sum(x))` answered NULL -- a value no computation produced.
fn numeric_to_double(value : Scalar) -> Double? {
  match value {
    Int(v) => Some(v.to_double())
    Double(v) => Some(v)
    Float(v) => Some(Float::to_double(v))
    HugeInt(v) => Some(v.to_double())
    // UHUGEINT was missing, so `cos(100::UHUGEINT)` and `ln(x::UHUGEINT)` answered NULL -- a
    // value no computation produced. DuckDB widens it exactly as it widens HUGEINT.
    UHugeInt(v) => Some(v.to_double())
    // BIGNUM has an implicit cast to DOUBLE in DuckDB (measured:
    // can_cast_implicitly(1::BIGNUM, NULL::DOUBLE) is true), so a function with a DOUBLE
    // template sees its rounded value instead of NULL.
    Bignum(v) => Some(v.to_double())
    Decimal(unscaled, scale) => {
      let mut divisor = 1.0
      let mut i = 0
      while i < scale.to_int() {
        divisor = divisor * 10.0
        i = i + 1
      }
      Some(unscaled.to_double() / divisor)
    }
    _ => None
  }
}

///|
/// The two `IS [NOT] DISTINCT FROM` argument VALUES after the pair's comparison cast.
///
/// The operator's binder path casts its operands with `coerce_pair`; this function spelling
/// evaluates values, so it applies `comparison_common_type` itself. A pair with no common type is
/// returned as written -- the type rule has already decided whether the pair is allowed.
fn is_distinct_operands(
  args : Array[Scalar],
  arg_types : Array[LogicalType],
) -> (Scalar, Scalar) raise EngineError {
  if args.length() != 2 || arg_types.length() != 2 {
    return (args[0], args[1])
  }
  match comparison_common_type(arg_types[0], arg_types[1]) {
    Some(common) =>
      (
        cast_scalar(args[0], arg_types[0], common),
        cast_scalar(args[1], arg_types[1], common),
      )
    None => (args[0], args[1])
  }
}

///|
/// Evaluate one quoted-function comparison, casting the operands the way the infix operator does.
///
/// The infix spelling is cast at BIND time by `coerce_pair`; `"="(a, b)` evaluates VALUES and has
/// no bound expressions to rewrite, so the same `comparison_common_type` rule is applied to the
/// values here. Without it a pair like a DATE and a TIMESTAMP would compare two different stored
/// payloads -- a value no rule produced -- and a pair of structs with different shapes would
/// compare positionally instead of by field name.
///
/// A pair with no common type is compared as written: the type rule has already decided that the
/// pair is comparable without a cast (the alternative is a Binder error or a named refusal).
fn comparison_call_value(
  op : BinaryOp,
  args : Array[Scalar],
  arg_types : Array[LogicalType],
) -> Scalar raise EngineError {
  if args.length() != 2 || arg_types.length() != 2 {
    return eval_binary_scalar(op, args[0], args[1], Boolean)
  }
  match comparison_common_type(arg_types[0], arg_types[1]) {
    Some(common) =>
      eval_binary_scalar(
        op,
        cast_scalar(args[0], arg_types[0], common),
        cast_scalar(args[1], arg_types[1], common),
        Boolean,
      )
    None => eval_binary_scalar(op, args[0], args[1], Boolean)
  }
}

///|
/// Apply a scalar function when the binder has already decided the result type.
///
/// Most functions do not need it, but `equi_width_bins` produces a LIST whose element type is
/// part of the value contract, so the evaluator passes the bound type through.
///
/// `arg_types` carries each argument's BOUND type, because a few functions need more than the
/// result type: `bit_count` counts the ones of the value at its SOURCE width, and that width is
/// not recoverable from a boxed Int64 (-59 is the same payload for TINYINT and BIGINT). The
/// evaluator passes the bound types; a direct caller of `scalar_apply` leaves it empty, and a
/// function that needs them raises rather than guessing a width.
fn scalar_apply_typed(
  name : String,
  args : Array[Scalar],
  result_type : LogicalType,
  arg_types~ : Array[LogicalType] = [],
) -> Scalar raise EngineError {
  // A collated COLUMN that reaches evaluation was not consumed anywhere that has a measured
  // collation rule (comparisons, COUNT(DISTINCT) and HASH strip the marker at bind time).
  // Answering here would use the binary rule -- a different value -- so the position is refused
  // by name instead.
  if name == collated_column_node_name {
    raise EngineError::NotSupported(
      feature="a collated column in this position",
      detail="this engine applies a column's collation to comparisons, COUNT(DISTINCT) and HASH; any other position would use the binary rule, so it is refused rather than answered with a different value",
    )
  }
  // `INTERVAL (expr) unit`. The plan route binds the amount to DOUBLE, but the AST route
  // (`infer_expr_type`/`eval_expr`, which evaluates aggregate arguments and GROUP BY keys) hands
  // over whatever type the amount has, so the value goes through the ordinary CAST to DOUBLE
  // here. That is the same rule in both routes, which is why the cast is not duplicated in the
  // binder.
  if name.to_lower() == interval_amount_call() {
    let amount = cast_to_double(args[0])
    let unit_word = match args[1] {
      String(word) => word
      _ =>
        raise EngineError::Internal(
          message="the INTERVAL amount constructor needs a unit literal",
        )
    }
    let unit = match interval_amount_unit_of(unit_word.to_lower()) {
      Some(found) => found
      None =>
        raise EngineError::Internal(
          message="the INTERVAL amount constructor carried an unknown unit '" +
            unit_word +
            "'",
        )
    }
    return match amount {
      Null => Scalar::Null
      Double(value) => Scalar::Interval(interval_from_amount(value, unit))
      _ =>
        raise EngineError::Internal(
          message="the INTERVAL amount constructor received a value that is not a DOUBLE",
        )
    }
  }
  match name.to_lower() {
    // `to_microseconds(v)` builds the interval whose microseconds field is v. The binder has
    // already restricted v to the integer types that implicitly cast to BIGINT.
    "to_microseconds" =>
      match args[0] {
        Null => Scalar::Null
        Int(v) => Scalar::Interval({ months: 0, days: 0, micros: v, })
        _ =>
          raise EngineError::Internal(
            message="to_microseconds received a value that is not an integer",
          )
      }
    "normalized_interval" =>
      match args[0] {
        Null => Scalar::Null
        Interval(iv) => Scalar::Interval(interval_normalized(iv))
        _ =>
          raise EngineError::Internal(
            message="normalized_interval received a value that is not an interval",
          )
      }
    // The regular-expression family: one implementation for every spelling, with the
    // binder-chosen result type passed through for the group-name STRUCT variants.
    "regexp_matches"
    | "regexp_full_match"
    | "regexp_replace"
    | "regexp_extract"
    | "regexp_extract_all"
    | "string_split_regex"
    | "regexp_split_to_array"
    | "regex quantifier operator" =>
      re_scalar_apply(name.to_lower(), args, result_type)
    "equi_width_bins" =>
      match result_type {
        List(inner) => equi_width_bins_apply(inner, args)
        _ =>
          raise EngineError::NotSupported(
            feature="scalar function",
            detail="equi_width_bins needs its bound LIST result type",
          )
      }
    // ROW(...) builds a TUPLE from the argument values in order. The binder decided the type, so
    // the value is just the positional payload -- a NULL argument stays NULL rather than making
    // the whole tuple NULL, which is what `ROW(NULL, 2)` answers.
    "row" => Scalar::Tuple(args.copy())
    "current_database" => Scalar::String("memory")
    "upper" | "ucase" =>
      match args[0] {
        String(s) => Scalar::String(case_map_string(s, true))
        _ => Scalar::Null
      }
    "levenshtein" | "editdist3" =>
      match (args[0], args[1]) {
        (String(a), String(b)) =>
          Scalar::Int(levenshtein_distance(a, b).to_int64())
        (_, _) => Scalar::Null
      }
    "damerau_levenshtein" =>
      match (args[0], args[1]) {
        (String(a), String(b)) =>
          Scalar::Int(damerau_levenshtein_distance(a, b).to_int64())
        (_, _) => Scalar::Null
      }
    "lower" | "lcase" =>
      match args[0] {
        String(s) => Scalar::String(case_map_string(s, false))
        _ => Scalar::Null
      }
    "length" | "len" =>
      match args[0] {
        String(s) => Scalar::Int(s.length().to_int64())
        // DuckDB 2.0.1 has NO `length(BLOB)` overload: it answers a binder error and asks for
        // an explicit cast, while `octet_length(BLOB)` is the byte count. Answering the length
        // here would be a plausible wrong value, so the missing overload is a binder error.
        Blob(_) =>
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'length(BLOB)'. You might need to add explicit type casts.",
          )
        List(values) => Scalar::Int(values.length().to_int64())
        _ => Scalar::Null
      }
    "array_extract" | "list_extract" => array_extract_apply(args)
    // cardinality() is a property of a sequential value: a LIST's length, a MAP's entry count, an
    // ARRAY element count. Other types are a Binder error in the oracle, not NULL.
    "cardinality" =>
      match args[0] {
        List(values) => Scalar::Int(values.length().to_int64())
        Map(entries) => Scalar::Int(entries.length().to_int64())
        _ => Scalar::Null
      }
    // ARRAY_LENGTH(x[, dim]): the measured rules, and the reason an ARRAY reads its sizes from
    // the bound type, are on `array_length_apply`.
    "array_length" => array_length_apply(args, arg_types)
    // `MAP {k: v, ...}`: pair the already-evaluated arguments and validate the keys, which is
    // where a NULL or duplicate key becomes DuckDB's Invalid Input error.
    "map literal" => {
      let entries : Array[(Scalar, Scalar)] = []
      let mut i = 0
      while i + 1 < args.length() {
        entries.push((args[i], args[i + 1]))
        i = i + 2
      }
      Scalar::Map(check_map_entries(entries))
    }
    // `MAP(keys, values)`: DuckDB's list form. A length mismatch is an Invalid Input error, and a
    // NULL list answers a NULL map.
    "map" =>
      match (args[0], args[1]) {
        (List(keys), List(values)) => {
          if keys.length() != values.length() {
            raise EngineError::InvalidInput(
              message="The map key list does not align with the map value list.",
            )
          }
          let entries : Array[(Scalar, Scalar)] = []
          for i = 0; i < keys.length(); i = i + 1 {
            entries.push((keys[i], values[i]))
          }
          Scalar::Map(check_map_entries(entries))
        }
        (Null, _) | (_, Null) => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a MAP(keys, values) call reached evaluation with a non-LIST argument",
          )
      }
    // `MAP_FROM_ENTRIES(list)`: positional pairs from a list of two-field structs; the key
    // validation is the same Invalid Input rule MAP literals use (measured: a NULL key is
    // "Map keys can not be NULL.").
    // `union_value(tag := value)`: the binder wrapped the call as (tag literal, value) and put the
    // single declared member in the result type.
    "union_value" =>
      match (result_type, args[1]) {
        (UnionType(tags), value) =>
          if tags.length() == 1 {
            Scalar::UnionValue(tag=tags[0].0, value~)
          } else {
            raise EngineError::Internal(
              message="union_value was bound with more than one member",
            )
          }
        _ =>
          raise EngineError::Internal(
            message="union_value was bound without a single-member UNION type",
          )
      }
    // `union_extract(u, 'tag')`: the active member. An inactive tag (and a NULL union) answers
    // NULL, which is what the oracle does once the tag is a member of the union TYPE.
    "union_extract" =>
      match args[0] {
        Null => Scalar::Null
        UnionValue(tag~, value~) =>
          match args[1] {
            String(wanted) => if tag == wanted { value } else { Scalar::Null }
            _ =>
              raise EngineError::Internal(
                message="union_extract was bound without a literal tag",
              )
          }
        _ =>
          raise EngineError::Internal(
            message="union_extract reached evaluation without a UNION value",
          )
      }
    "map_from_entries" =>
      match args[0] {
        Null => Scalar::Null
        List(entries) => {
          let pairs : Array[(Scalar, Scalar)] = []
          for entry in entries {
            match entry {
              Tuple(values) =>
                if values.length() == 2 {
                  pairs.push((values[0], values[1]))
                } else {
                  raise EngineError::Internal(
                    message="a map_from_entries entry did not have two fields",
                  )
                }
              Struct(fields) =>
                if fields.length() == 2 {
                  pairs.push((fields[0].1, fields[1].1))
                } else {
                  raise EngineError::Internal(
                    message="a map_from_entries entry did not have two fields",
                  )
                }
              Null =>
                raise EngineError::InvalidInput(
                  message="Map keys can not be NULL.",
                )
              _ =>
                raise EngineError::Internal(
                  message="a map_from_entries element was not a struct",
                )
            }
          }
          Scalar::Map(check_map_entries(pairs))
        }
        _ =>
          raise EngineError::Internal(
            message="a map_from_entries call reached evaluation with a non-LIST argument",
          )
      }
    "slice operator" => slice_apply(args)
    "array_slice" | "list_slice" => slice_function_apply(name, args)
    "divide" => divide_mod_apply(args, result_type, false)
    "mod" => divide_mod_apply(args, result_type, true)
    // LIST_SUM over the elements: the SUM aggregate itself, run over a synthetic column of the
    // list's values, so the exact INTEGER/DECIMAL/BIGNUM accumulation is the one SUM already
    // implements (and both execution paths reach it through the same call).
    "list_sum" =>
      match args[0] {
        Null => Scalar::Null
        List(elements) =>
          if elements.length() == 0 {
            Scalar::Null
          } else {
            let element_type = list_sum_element_type(
              arg_types, elements, result_type,
            )
            let column = column_from_scalars(element_type, elements)
            let rows : Array[Int32] = Array::makei(elements.length(), fn(
              index,
            ) {
              index
            })
            eval_aggregate(
              Some(column),
              None,
              AggFunc::Sum,
              rows,
              elements.length(),
              None,
            )
          }
        _ => raise EngineError::Binder(message="No matching aggregate function")
      }
    // QUANTIFIED `= ANY(list)`: TRUE on a match, NULL when there is no match but a NULL element,
    // and FALSE for an empty or NULL list (measured on 2.0.1). The element comparison uses the
    // LIST's own equality rule, so a promoted element type still compares exactly.
    "quantified_any_eq" =>
      match args[0] {
        Null => Scalar::Bool(false)
        List(elements) =>
          if elements.length() == 0 {
            Scalar::Bool(false)
          } else if args[1] is Null {
            Scalar::Null
          } else {
            let mut matched = false
            let mut saw_null = false
            for element in elements {
              if !matched {
                if element.is_null() {
                  saw_null = true
                } else if list_has_element_equal(element, args[1]) {
                  matched = true
                }
              }
            }
            if matched {
              Scalar::Bool(true)
            } else if saw_null {
              Scalar::Null
            } else {
              Scalar::Bool(false)
            }
          }
        _ =>
          raise EngineError::Internal(
            message="quantified_any_eq expects a LIST as its first argument",
          )
      }
    // ISFINITE: FALSE for an infinity (and NaN); everything else the type rule admits is finite.
    "isfinite" =>
      match args[0] {
        Null => Scalar::Null
        Float(f) =>
          Scalar::Bool(
            !Float::to_double(f).is_nan() && !Float::to_double(f).is_inf(),
          )
        Double(d) => Scalar::Bool(!d.is_nan() && !d.is_inf())
        Date(days) =>
          Scalar::Bool(
            days != date_infinity_days && days != date_neg_infinity_days,
          )
        Timestamp(micros) =>
          Scalar::Bool(
            micros != temporal_infinity && micros != temporal_neg_infinity,
          )
        Temporal(value~, ..) =>
          Scalar::Bool(
            value != temporal_infinity && value != temporal_neg_infinity,
          )
        _ => Scalar::Bool(true)
      }
    // SIGN answers TINYINT: -1, 0 or 1. A comparison per arm keeps NaN and -0.0 at 0 without a
    // special case, which is exactly the oracle's answer (sign('nan') is 0, sign(-0.0) is 0,
    // sign(inf) is 1).
    "sign" =>
      match args[0] {
        Null => Scalar::Null
        Int(v) =>
          Scalar::Int(if v < 0L { -1L } else if v > 0L { 1L } else { 0L })
        Float(f) =>
          Scalar::Int(if f < 0.0F { -1L } else if f > 0.0F { 1L } else { 0L })
        Double(d) =>
          Scalar::Int(if d < 0.0 { -1L } else if d > 0.0 { 1L } else { 0L })
        HugeInt(v) =>
          Scalar::Int(
            if v.compare_int(0) < 0 {
              -1L
            } else if v.is_zero() {
              0L
            } else {
              1L
            },
          )
        // An unsigned value is never negative, so it is either zero or one.
        UHugeInt(v) => Scalar::Int(if v.is_zero() { 0L } else { 1L })
        Decimal(unscaled, _) =>
          Scalar::Int(
            if unscaled.compare_int(0) < 0 {
              -1L
            } else if unscaled.is_zero() {
              0L
            } else {
              1L
            },
          )
        _ =>
          raise EngineError::Internal(
            message="sign was bound with an unsupported argument type",
          )
      }
    "abs" =>
      match args[0] {
        Int(v) => Scalar::Int(if v < 0L { -v } else { v })
        Double(v) => Scalar::Double(if v < 0.0 { -v } else { v })
        Float(v) => Scalar::Float(if v < 0.0F { -v } else { v })
        // HUGEINT and DECIMAL are exact types, and `abs` must not approximate them: the
        // unscaled integer is negated and the scale is untouched. Before this arm existed,
        // `abs(sum(x))` -- SUM over an integer column is HUGEINT -- returned NULL, which is a
        // value no computation produced. Reachable only through an aggregate inside a scalar
        // expression, which is exactly the shape this engine now lifts.
        HugeInt(v) =>
          Scalar::HugeInt(if v.compare_int(0) < 0 { v.abs() } else { v })
        // An unsigned value is already its own magnitude.
        UHugeInt(v) => Scalar::UHugeInt(v)
        Decimal(unscaled, scale) =>
          Scalar::Decimal(
            if unscaled.compare_int(0) < 0 {
              unscaled.abs()
            } else {
              unscaled
            },
            scale,
          )
        Null => Scalar::Null
        _ =>
          raise EngineError::NotSupported(
            feature="abs over this type",
            detail="only integers, HUGEINT, DECIMAL, FLOAT and DOUBLE have an absolute value here",
          )
      }
    "ln" =>
      match numeric_to_double(args[0]) {
        Some(v) => {
          check_logarithm_domain(v)
          Scalar::Double(@math.ln(v))
        }
        None => Scalar::Null
      }
    "log" | "log10" =>
      match numeric_to_double(args[0]) {
        Some(v) => {
          check_logarithm_domain(v)
          Scalar::Double(@math.log10(v))
        }
        None => Scalar::Null
      }
    "log2" =>
      match numeric_to_double(args[0]) {
        Some(v) => {
          check_logarithm_domain(v)
          Scalar::Double(@math.log2(v))
        }
        None => Scalar::Null
      }
    "exp" =>
      match numeric_to_double(args[0]) {
        Some(v) => Scalar::Double(@math.exp(v))
        None => Scalar::Null
      }
    // COS comes from the platform math library (libm on native, Math.cos on js, a ported fdlibm
    // on wasm). The corpus value is a platform-stable one: 100::HUGEINT widens to exactly 100.0,
    // and every lane renders cos(100.0) as DuckDB 2.0.1 does (the recorded override is the
    // pinned oracle's own text). No approximation is introduced here.
    "cos" =>
      match numeric_to_double(args[0]) {
        Some(v) => Scalar::Double(@math.cos(v))
        None => Scalar::Null
      }
    // `round(x)` and `round(x, precision)`. The one-argument form is a no-op for integers, a
    // half-away-from-zero rounding for FLOAT/DOUBLE (NULL when the value is not finite), and
    // an exact scale-0 rounding for DECIMAL.
    "round" =>
      if args[0].is_null() || (args.length() == 2 && args[1].is_null()) {
        Scalar::Null
      } else {
        let precision = if args.length() == 2 {
          match args[1] {
            Int(v) => Some(v)
            _ => None
          }
        } else {
          None
        }
        match args[0] {
          Int(v) =>
            match precision {
              None => Scalar::Int(v)
              Some(d) => Scalar::Int(round_int64_checked(v, d, result_type))
            }
          HugeInt(v) =>
            match precision {
              None => Scalar::HugeInt(v)
              Some(d) => Scalar::HugeInt(round_hugeint_checked(v, d))
            }
          Float(f) =>
            match precision {
              None =>
                match round_double_unary(Float::to_double(f)) {
                  Some(rounded) => Scalar::Float(Float::from_double(rounded))
                  None => Scalar::Null
                }
              Some(d) =>
                match round_double_precision(Float::to_double(f), d) {
                  Some(rounded) => Scalar::Float(Float::from_double(rounded))
                  None => Scalar::Null
                }
            }
          Double(x) =>
            match precision {
              None =>
                match round_double_unary(x) {
                  Some(rounded) => Scalar::Double(rounded)
                  None => Scalar::Null
                }
              Some(d) =>
                match round_double_precision(x, d) {
                  Some(rounded) => Scalar::Double(rounded)
                  None => Scalar::Null
                }
            }
          // UHUGEINT has no 128-bit unsigned `round`: DuckDB converts it to DOUBLE and rounds
          // there, so `round(1::UHUGEINT, 0)` is the DOUBLE 1.0 ("1.0" as VARCHAR) and not NULL.
          UHugeInt(v) =>
            match precision {
              None =>
                match round_double_unary(v.to_double()) {
                  Some(rounded) => Scalar::Double(rounded)
                  None => Scalar::Null
                }
              Some(d) =>
                match round_double_precision(v.to_double(), d) {
                  Some(rounded) => Scalar::Double(rounded)
                  None => Scalar::Null
                }
            }
          Decimal(unscaled, scale) =>
            match precision {
              None => Scalar::Decimal(round_decimal_unary(unscaled, scale), 0)
              // The binder decided the result scale from the constant precision; the value is
              // the exact unscaled rounding at that scale.
              Some(d) =>
                decimal_round_precision(unscaled, scale, d, result_type, false)
            }
          _ => Scalar::Null
        }
      }
    // `round_even(x, precision)`: banker's rounding (ties to even), exact for DECIMAL.
    "round_even" =>
      if args[0].is_null() || args[1].is_null() {
        Scalar::Null
      } else {
        match args[0] {
          Decimal(unscaled, scale) =>
            match args[1] {
              Int(precision) =>
                decimal_round_precision(
                  unscaled, scale, precision, result_type, true,
                )
              _ => Scalar::Null
            }
          _ =>
            raise EngineError::NotSupported(
              feature="scalar function",
              detail="round_even is implemented for DECIMAL arguments; the integer, FLOAT and DOUBLE overloads are not",
            )
        }
      }
    // `decimal_division` computes from the BOUND DECIMAL(width, scale): the scale is part of the
    // result type the binder decided, so execution never re-derives it.
    "decimal_division" => decimal_division_apply(args, result_type)
    "concat" =>
      // The LIST overload concatenates the arguments' elements, exactly as `list_concat` does;
      // the binder decided the result type, so the value follows it.
      match result_type {
        List(_) => list_concat_apply(args, result_type)
        _ => {
          // DuckDB casts every argument of concat to VARCHAR and ignores NULL. Appending only the
          // arguments that were ALREADY strings silently dropped the others: `concat('hello number ',
          // 100::HUGEINT)` answered "hello number " instead of "hello number 100". The renderer is
          // the same VARCHAR cast the engine uses elsewhere, so a HUGEINT, an UHUGEINT, a DECIMAL, a
          // DOUBLE and a BOOLEAN all contribute their display text.
          let mut out = ""
          for value in args {
            match value {
              Null => ()
              String(s) => out = out + s
              other => out = out + other.to_duckdb_string()
            }
          }
          Scalar::String(out)
        }
      }
    "like operator" => like_value(args, false)
    "ilike operator" => like_value(args, true)
    // The function spellings share the operator's matcher, including its lazy trailing-escape
    // error and the ILIKE lowercase fold of the escape character.
    "like_escape" => like_value(args, false)
    "ilike_escape" => like_value(args, true)
    // The operator aliases share the operator evaluation, so NULL propagation, division by zero
    // and every exact path are the same code.
    "add" => eval_binary_scalar(Add, args[0], args[1], result_type)
    "subtract" => eval_binary_scalar(Subtract, args[0], args[1], result_type)
    "multiply" => eval_binary_scalar(Multiply, args[0], args[1], result_type)
    // Comparison functions: the operator evaluator, so NULL propagation and the exact nested
    // rules are shared with the infix spelling. The infix spelling is CAST at bind time
    // (`coerce_pair`); this one evaluates VALUES, so it performs the same cast here from the
    // bound argument types -- otherwise `"<="(DATE '...', TIMESTAMP '...')` would compare a DATE
    // payload with a TIMESTAMP payload and answer a value no rule produced.
    "=" | "==" => comparison_call_value(BinaryOp::Eq, args, arg_types)
    "!=" | "<>" => comparison_call_value(BinaryOp::NotEq, args, arg_types)
    "<" => comparison_call_value(BinaryOp::Lt, args, arg_types)
    "<=" => comparison_call_value(BinaryOp::LtEq, args, arg_types)
    ">" => comparison_call_value(BinaryOp::Gt, args, arg_types)
    ">=" => comparison_call_value(BinaryOp::GtEq, args, arg_types)
    // IS [NOT] DISTINCT FROM is NULL-safe: two NULLs are not distinct, exactly one NULL is.
    "is distinct from" | "is not distinct from" => {
      let negated = name.to_lower() == "is not distinct from"
      // The same value coercion the comparison operators use: a pair with a common type is
      // cast first, so a list pair with different element types compares as text here too.
      let (a, b) = is_distinct_operands(args, arg_types)
      let distinct = match (a, b) {
        (Null, Null) => false
        (Null, _) | (_, Null) => true
        _ => !values_identical(a, b)
      }
      Bool(if negated { !distinct } else { distinct })
    }
    "to_hex" | "hex" => hex_value(args, 16)
    "to_binary" | "bin" => hex_value(args, 2)
    "from_hex" => unhex_value(args, 16)
    "from_binary" => unhex_value(args, 2)
    "glob operator" => glob_value(args)
    "chr" => chr_value(args)
    "right" => right_value(args)
    "left" => left_value(args)
    "ascii" => ascii_value(args)
    "unicode" => unicode_value(args)
    "bit_length" =>
      if !arg_types.is_empty() && arg_types[0] == Bit {
        match args[0] {
          Scalar::Null => Scalar::Null
          Scalar::String(text) =>
            Scalar::Int(bit_text_canonical(text).length().to_int64())
          _ =>
            raise EngineError::Internal(
              message="bit_length over BIT received a non-bit payload",
            )
        }
      } else {
        bit_length_value(args)
      }
    "reverse" => reverse_value(args)
    "starts_with" => starts_with_value(args)
    // CONTAINS is overloaded: a LIST first argument is the membership spelling, a VARCHAR one
    // is the substring spelling. The binder chose which, so the runtime value decides here.
    "contains" =>
      match args[0] {
        List(_) => list_search_apply(true, args, arg_types)
        _ => string_contains_value(args)
      }
    "list_contains" | "array_contains" | "list_has" | "array_has" =>
      list_search_apply(true, args, arg_types)
    "list_position" | "array_position" =>
      list_search_apply(false, args, arg_types)
    "map_contains" => map_contains_apply(args, arg_types)
    // TRUNC: the one-argument integer form is the identity, the two-argument form truncates
    // toward zero at 10^-precision. Both keep the argument's type.
    "trunc" =>
      if args[0].is_null() || (args.length() == 2 && args[1].is_null()) {
        // A NULL value is NULL at every precision. The integer path used to answer 0 for a
        // precision whose power of ten does not fit (`trunc(NULL::INTEGER, -40)`), because the
        // power-of-ten check ran before the value was inspected.
        Scalar::Null
      } else {
        match args[0] {
          // DECIMAL truncation is exact: scale 0 without a precision, and the binder's scale at
          // a constant precision.
          Decimal(unscaled, scale) =>
            if args.length() == 2 {
              match integer_argument(args[1]) {
                Some(precision) =>
                  decimal_trunc_precision(
                    unscaled, scale, precision, result_type,
                  )
                None => Scalar::Null
              }
            } else {
              decimal_trunc_precision(unscaled, scale, 0L, result_type)
            }
          Float(number) =>
            if args.length() == 2 {
              match integer_argument(args[1]) {
                Some(precision) =>
                  Scalar::Float(
                    Float::from_double(
                      trunc_floating_precision(
                        Float::to_double(number),
                        precision,
                      ),
                    ),
                  )
                None => Scalar::Null
              }
            } else {
              Scalar::Float(trunc_float_identity(number))
            }
          Double(number) =>
            if args.length() == 2 {
              match integer_argument(args[1]) {
                Some(precision) =>
                  Scalar::Double(trunc_floating_precision(number, precision))
                None => Scalar::Null
              }
            } else {
              Scalar::Double(@math.trunc(number))
            }
          _ =>
            if args.length() == 2 {
              match integer_argument(args[1]) {
                Some(precision) => trunc_integer_precision(args[0], precision)
                None => Scalar::Null
              }
            } else {
              trunc_integer_identity(args[0])
            }
        }
      }
    "pow" | "power" => pow_value(args)
    "signbit" => signbit_value(args)
    "isnan" => isnan_value(args)
    "strpos" => instr_value(args)
    "array_to_string" => array_to_string_value(args)
    "constant_or_null" => constant_or_null_value(args)
    "list_resize" | "array_resize" => list_resize_value(args)
    // SLEEP_MS's only value is NULL; the blocking wait is not modelled (see the type rule).
    "sleep_ms" => Scalar::Null
    "url_encode" => url_encode_value(args)
    "url_decode" => url_decode_value(args)
    "nextafter" => nextafter_value(args, result_type)
    // CEIL/FLOOR: a DECIMAL argument keeps its precision truncated at scale 0; every other
    // bound type is DOUBLE (or FLOAT, which the FLOAT arm preserves).
    "ceil" =>
      match args[0] {
        Decimal(_, _) => ceil_floor_decimal(args[0], true)
        Float(value) =>
          Scalar::Float(Float::from_double(@math.ceil(Float::to_double(value))))
        _ =>
          match numeric_to_double(args[0]) {
            Some(v) => Scalar::Double(@math.ceil(v))
            None => Scalar::Null
          }
      }
    "floor" =>
      match args[0] {
        Decimal(_, _) => ceil_floor_decimal(args[0], false)
        Float(value) =>
          Scalar::Float(
            Float::from_double(@math.floor(Float::to_double(value))),
          )
        _ =>
          match numeric_to_double(args[0]) {
            Some(v) => Scalar::Double(@math.floor(v))
            None => Scalar::Null
          }
      }
    "length_grapheme" => length_grapheme_value(args)
    "substring_grapheme" => substring_grapheme_value(args)
    "left_grapheme" => left_grapheme_value(args)
    "right_grapheme" => right_grapheme_value(args)
    "repeat" => repeat_value(args)
    "overlay" => overlay_value(args)
    "substring" | "substr" => substring_value(args)
    "trim" => trim_value(args, true, true)
    "ltrim" => trim_value(args, true, false)
    "rtrim" => trim_value(args, false, true)
    "translate" => translate_value(args)
    "jaccard" => jaccard_value(args)
    "bar" => bar_value(args)
    "list_unique" | "array_unique" => list_unique_value(args)
    "list_distinct" => list_distinct_value(args)
    "list_mode" => list_mode_value(args)
    "list_entropy" => list_entropy_value(args)
    "lpad" => pad_value(name, args, true)
    "rpad" => pad_value(name, args, false)
    "concat_ws" => {
      let rest : Array[Scalar] = []
      for i = 1; i < args.length(); i = i + 1 {
        rest.push(args[i])
      }
      concat_ws_value(args[0], rest)
    }
    "replace" =>
      match args[0] {
        String(s) =>
          match args[1] {
            String(from) =>
              match args[2] {
                // DuckDB replaces EVERY non-overlapping occurrence, left to right;
                // `String::replace` replaces only the first one, which answered
                // `replace('aardvark','a','x')` as 'xardvark'. An empty source matches
                // nothing in DuckDB (it returns the input unchanged), while `replace_all` with
                // an empty needle inserts between every character, so that case is answered
                // explicitly.
                String(to) =>
                  Scalar::String(
                    if from.length() == 0 {
                      s
                    } else {
                      s.replace_all(old=from, new=to)
                    },
                  )
                _ => Scalar::Null
              }
            _ => Scalar::Null
          }
        _ => Scalar::Null
      }
    // NULLs go last, as DuckDB sorts them in BOTH directions: a NULL element is absent from
    // the ordering, not the smallest value, so it is partitioned out before the sort and
    // appended after it. The remaining elements are sorted by the same stable merge sort the
    // exact quantile uses -- so an element type that has no order (a nested LIST) raises
    // "comparison over LIST" instead of silently keeping the input order.
    "list_sort" | "array_sort" =>
      list_sort_call_value(args, list_sort_ascending(args))
    "list_concat" | "array_cat" => list_concat_apply(args, result_type)
    "list_append" | "array_push_back" =>
      list_append_apply(args, result_type, false, 1)
    "list_prepend" | "array_prepend" =>
      list_append_apply(args, result_type, true, 0)
    "array_push_front" => list_append_apply(args, result_type, true, 1)
    "least" | "greatest" => least_greatest_apply(name, args)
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
    // `printf`/`format`: a NULL format string or NULL argument yields NULL, which is DuckDB's
    // rule (`PrintfFunction` writes NULL when any argument slot is invalid) and the reason
    // `format('{}', NULL)` is SQL NULL rather than the text 'NULL'.
    "printf" | "format" => {
      let mut any_null = false
      for value in args {
        if value.is_null() {
          any_null = true
        }
      }
      if any_null {
        Scalar::Null
      } else {
        match args[0] {
          String(text) => {
            let rest : Array[Scalar] = []
            let mut i = 1
            while i < args.length() {
              rest.push(args[i])
              i = i + 1
            }
            if name.to_lower() == "printf" {
              Scalar::String(printf_apply(text, rest))
            } else {
              Scalar::String(format_apply(text, rest))
            }
          }
          _ =>
            raise EngineError::Internal(
              message=name + " was bound without a VARCHAR format string",
            )
        }
      }
    }
    // ARRAY_VALUE builds the same payload as LIST_VALUE; only the declared type differs (a fixed
    // ARRAY instead of a LIST), so the element casting is shared verbatim and an argument that
    // is NULL stays NULL.
    "array_value" => {
      let inner = match result_type {
        Array(element, _) => element
        _ => LogicalType::Unknown
      }
      if inner == LogicalType::Unknown || arg_types.length() != args.length() {
        Scalar::List(args)
      } else {
        let out : Array[Scalar] = []
        for i = 0; i < args.length(); i = i + 1 {
          if args[i] is Null {
            out.push(Scalar::Null)
          } else {
            out.push(cast_scalar(args[i], arg_types[i], inner))
          }
        }
        Scalar::List(out)
      }
    }
    // LIST_VALUE collects its already-evaluated arguments as one LIST. The binder has already
    // decided the element type, so no coercion happens here; a mixed-type call was refused
    // there rather than being silently stored under one element type.
    // LIST_VALUE casts each argument to the deduced ELEMENT type. Without that, a list of
    // arrays keeps each argument's own element type and an INTEGER array inside a DOUBLE element
    // type would display 1 instead of 1.0 -- a wrong value, not a formatting difference. A NULL
    // argument stays NULL, and a direct caller with no argument types keeps the raw values.
    "list_value" => {
      let inner = match result_type {
        List(element) => element
        _ => LogicalType::Unknown
      }
      if inner == LogicalType::Unknown || arg_types.length() != args.length() {
        Scalar::List(args)
      } else {
        let out : Array[Scalar] = []
        for i = 0; i < args.length(); i = i + 1 {
          if args[i] is Null {
            out.push(Scalar::Null)
          } else {
            out.push(cast_scalar(args[i], arg_types[i], inner))
          }
        }
        Scalar::List(out)
      }
    }
    "list_where" => list_where_apply(args)
    // STRUCT_EXTRACT reads the field by POSITION, resolved from the declared type and the
    // constant key at bind time, so no name is compared per row. A NULL struct is NULL, not an
    // error: the field of NULL is NULL. The bind rule has already rejected an unnamed TUPLE and
    // a missing key, so the arms below cannot be reached with a value they cannot answer.
    "struct_extract" =>
      match args[0] {
        Null => Scalar::Null
        _ => {
          let key = match args[1] {
            String(text) => text
            _ =>
              raise EngineError::Internal(
                message="struct_extract was bound without a constant field name",
              )
          }
          let position = match arg_types[0] {
            Struct(declared) => struct_field_index(declared, key)
            _ => None
          }
          let values = args[0].struct_values()
          match position {
            Some(index) =>
              if index.to_int() < values.length() {
                values[index.to_int()]
              } else {
                Scalar::Null
              }
            None =>
              raise EngineError::Internal(
                message="struct_extract reached evaluation without a resolved field",
              )
          }
        }
      }
    // MAP_EXTRACT answers the LIST of values under the key; a key with no match answers the
    // empty list, which is what DuckDB returns for an absent or NULL key. A NULL map is NULL.
    // The KEY is matched by exact value, the same comparison the map constructor uses to reject a
    // duplicate key, so an extracted value can never come from a different key.
    "map_extract" =>
      match args[0] {
        Null => Scalar::Null
        Map(entries) => {
          let out : Array[Scalar] = []
          for entry in entries {
            let (key, value) = entry
            if values_identical(key, args[1]) {
              out.push(value)
            }
          }
          Scalar::List(out)
        }
        _ =>
          raise EngineError::Internal(
            message="map_extract was bound with a non-MAP argument",
          )
      }
    "string_split" | "str_split" => string_split_apply(args)
    // `list_has_any`/`list_has_all`: a NULL list answers NULL; otherwise the elements are
    // matched as values, never through `=`, so NULL elements never match.
    "list_has_any" | "array_has_any" =>
      match (args[0], args[1]) {
        (List(left), List(right)) =>
          Scalar::Bool(list_has_apply(false, left, right))
        _ => Scalar::Null
      }
    "list_has_all" | "array_has_all" =>
      match (args[0], args[1]) {
        (List(left), List(right)) =>
          Scalar::Bool(list_has_apply(true, left, right))
        _ => Scalar::Null
      }
    "list_intersect" | "array_intersect" =>
      list_intersect_apply(args, arg_types, result_type)
    "flatten" => flatten_apply(args)
    "list_zip" => list_zip_apply(args, arg_types)
    "list_inner_product"
    | "list_negative_inner_product"
    | "list_distance"
    | "list_cosine_similarity"
    | "list_cosine_distance"
    | "array_inner_product"
    | "array_negative_inner_product"
    | "array_distance"
    | "array_cosine_similarity"
    | "array_cosine_distance"
    | "array_cross_product" => vector_function_apply(name, args, result_type)
    "instr" => instr_value(args)
    "bit_count" => {
      if arg_types.length() != 1 {
        raise EngineError::Internal(
          message="bit_count needs its bound argument type to know the source width",
        )
      }
      if arg_types[0] == Bit {
        match args[0] {
          Scalar::Null => Scalar::Null
          Scalar::String(text) => Scalar::Int(bit_count_text(text))
          _ =>
            raise EngineError::Internal(
              message="bit_count over BIT received a non-bit payload",
            )
        }
      } else {
        bit_count_of(args[0], bit_count_width(arg_types[0]))
      }
    }
    "get_bit" => bit_get(args[0], args[1])
    "xor" => xor_scalar(args[0], args[1], result_type)
    "make_timestamp" => make_timestamp_value(args)
    "make_timestamp_ns" =>
      // The binder restricted the argument to the integer widths that implicitly cast to
      // BIGINT, so a NULL or an integer payload is the only shape here.
      match args[0] {
        Null => Scalar::Null
        Int(nanos) =>
          Scalar::Temporal(kind=TimestampNanoseconds, value=nanos, offset=0)
        _ =>
          raise EngineError::Internal(
            message="make_timestamp_ns received a value that is not an integer",
          )
      }
    "epoch_ns" =>
      // Measured on 2.0.1: a TIMESTAMP contributes micros * 1000 nanoseconds, a TIMESTAMP_NS
      // contributes its stored count exactly, and an infinite value of either family answers
      // NULL (there is no nanosecond count for infinity).
      match args[0] {
        Null => Scalar::Null
        Timestamp(micros) =>
          if micros == temporal_infinity || micros == temporal_neg_infinity {
            Scalar::Null
          } else {
            Scalar::Int(epoch_nanos_from_micros(micros))
          }
        Temporal(kind=TimestampNanoseconds, value=nanos, ..) =>
          if nanos == temporal_infinity || nanos == temporal_neg_infinity {
            Scalar::Null
          } else {
            Scalar::Int(nanos)
          }
        _ =>
          raise EngineError::Internal(
            message="epoch_ns received a value that is not a timestamp",
          )
      }
    "try_strptime" => try_strptime_value(args)
    "strip_accents" => strip_accents_value(args)
    "nfc_normalize" => nfc_normalize_value(args)
    "md5" => md5_value(args)
    "hash" => {
      if arg_types.length() != args.length() {
        raise EngineError::Internal(
          message="HASH needs one bound type per argument",
        )
      }
      Scalar::UHugeInt(
        @big.BigInt::from_uint64(hash_arguments(args, arg_types)),
      )
    }
    "nextval" | "currval" =>
      // Unreachable through the engine, which resolves these calls before evaluation; kept so a
      // direct caller of this registry gets a refusal instead of a value with no state behind it.
      raise EngineError::NotSupported(
        feature="scalar function",
        detail=name +
          " is stateful and is resolved during binding, not by this registry",
      )
    "parse_path" => parse_path_value(args)
    "parse_filename" => parse_filename_value(args)
    "parse_dirname" => parse_dirname_value(args)
    "parse_dirpath" => parse_dirpath_value(args)
    "path_join" => path_join_value(args)
    // The measured tail of the scalar-function bucket; see tail_scalar.mbt.
    "can_cast_implicitly" => can_cast_implicitly_value(arg_types)
    "setseed" => setseed_value(args)
    "list_select" => list_select_value(args)
    "list_grade_up" => list_grade_up_value(args)
    "list_reverse_sort" => list_reverse_sort_value(args)
    "range" | "generate_series" => {
      let inclusive = name.to_lower() == "generate_series"
      match result_type {
        List(Timestamp) => timestamp_series_value(args, inclusive)
        _ => integer_series_value(args, inclusive)
      }
    }
    "switch" => switch_value(args)
    "list_aggr" => list_aggr_value(args)
    // jaro similarity: the score over CHARACTERS with rapidfuzz's window, prefix boost and
    // cutoff; see jaro.mbt for the measured rules.
    "jaro_similarity" | "jaro_winkler_similarity" =>
      jaro_similarity_value(name, args)
    other => raise unknown_scalar_function_error(other, "")
  }
}

///|
/// `array_extract(list_or_string, index)` / `list_extract(...)`.
///
/// Oracle-checked against DuckDB 2.0.1: the index is 1-based, a negative index counts from the
/// end, an index of 0 selects nothing, and an offset outside the argument answers NULL for a
/// LIST but the EMPTY STRING for a VARCHAR. A NULL list, string or index answers NULL. A
/// string offset beyond DuckDB's 32-bit bound is an out-of-range error, not an empty string.
fn array_extract_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match (args[0], args[1]) {
    (String(text), Int(index)) => Scalar::String(character_at(text, index))
    // A MAP lookup: the second argument is a KEY, not an index. A missing key answers NULL
    // (measured on 2.0.1: MAP {'a': 1}['b'] is NULL), and the entry order is irrelevant to the
    // lookup. keys are compared with the same exact equality a duplicate-key check uses.
    (Map(entries), key) => {
      let mut found = Scalar::Null
      for entry in entries {
        let (entry_key, value) = entry
        if values_identical(entry_key, key) {
          found = value
          break
        }
      }
      found
    }
    (List(values), Int(index)) => {
      let n = values.length().to_int64()
      let position = if index > 0L { index - 1L } else { n + index }
      if position < 0L || position >= n {
        Scalar::Null
      } else {
        values[position.to_int()]
      }
    }
    // `variant[index]` on a VARIANT: DuckDB's variant_extract(VARIANT, UINTEGER). The index
    // rules (constant-only, 1-based, no negatives) are enforced at bind time by
    // variant_extract_call_type, so a value reaching here is a legal 1..UINT32_MAX position.
    // Measured on 2.0.1: a position past the end answers NULL, and a variant that does NOT hold
    // an ARRAY answers NULL for every index -- it is not an error.
    (Variant(inner), Int(index)) => variant_element_at(inner, index)
    _ => Scalar::Null
  }
}

///|
/// The element a VARIANT array holds at `index`, already re-boxed as a VARIANT.
///
/// Only an ARRAY payload is indexable: measured on 2.0.1, `(1::VARIANT)[1]`, `('abc'::VARIANT)[1]`
/// and `({'a':1}::VARIANT)[1]` are all NULL.
fn variant_element_at(inner : Scalar, index : Int64) -> Scalar {
  match inner {
    List(values) => {
      let position = index - 1L
      if position < 0L || position >= values.length().to_int64() {
        Scalar::Null
      } else {
        Scalar::Variant(values[position.to_int()])
      }
    }
    _ => Scalar::Null
  }
}

///|
/// The result type of `variant_extract(VARIANT, index)`, with DuckDB's index rules.
///
/// Oracle-measured on 2.0.1:
///   * the only integer overload is `variant_extract(VARIANT, UINTEGER) -> VARIANT`, so the
///     result is a VARIANT (`typeof(([10,20,30]::VARIANT)[1])` is `VARIANT`);
///   * the index must be a CONSTANT: a UINTEGER column is a Binder error ("The \"index\"
///     argument in function \"variant_extract\" must be a constant expression");
///   * a bare integer LITERAL is narrowed to UINTEGER whatever its own width, so `[1]`,
///     `[2147483648]` and `[4294967295]` all bind, while a typed INTEGER/BIGINT EXPRESSION has
///     no matching overload (`1 + 0`, `1::INTEGER` and `1::BIGINT` are Binder errors);
///   * a constant 0 is a Binder error whatever the variant holds at run time, and a negative or
///     above-UINTEGER constant is an Invalid Input cast error.
///
/// The field overload `variant_extract(VARIANT, VARCHAR)` (`(v)['a']`) is NOT implemented: it is
/// a separate rule with its own constancy requirement, so the shape is named instead of being
/// answered by the element rule.
fn variant_extract_call_type(
  arg : ScalarCallArg,
) -> LogicalType raise EngineError {
  match arg.type_ {
    Null | Unknown => Variant
    Varchar =>
      raise EngineError::NotSupported(
        feature="scalar function: variant_extract with a field name",
        detail="DuckDB's variant_extract(VARIANT, VARCHAR) reads a FIELD and requires that field to be a constant; this engine implements only the integer element form",
      )
    // The index must be a bind-time literal, which is the one form of constant this binder can
    // read (`literal`). A UINTEGER column has a value only at run time, so it is refused with
    // DuckDB's own wording.
    UInteger | UTinyInt | USmallInt =>
      match arg.literal {
        Some(_) => Variant
        None =>
          raise EngineError::Binder(
            message="The \"index\" argument in function \"variant_extract\" must be a constant expression",
          )
      }
    // A bare integer literal arrives as INTEGER or BIGINT depending on its width; DuckDB
    // narrows any of them to UINTEGER. An expression of the same type has no overload.
    Integer | BigInt =>
      match arg.literal {
        Some(Int(value)) => {
          if value == 0L {
            raise EngineError::Binder(
              message="Extracting index 0 from VARIANT(ARRAY) is invalid, indexes are 1-based",
            )
          }
          if value < 0L || value > 4294967295L {
            raise EngineError::InvalidInput(
              message="Failed to cast value: Type " +
                (if arg.type_ == BigInt { "INT64" } else { "INT32" }) +
                " with value " +
                value.to_string() +
                " can't be cast because the value is out of range for the destination type UINT32",
            )
          }
          Variant
        }
        _ =>
          raise EngineError::Binder(
            message=variant_extract_no_overload(arg.type_),
          )
      }
    other =>
      raise EngineError::Binder(message=variant_extract_no_overload(other))
  }
}

///|
/// DuckDB's no-overload binder message for one `variant_extract(VARIANT, <type>)` call.
fn variant_extract_no_overload(t : LogicalType) -> String {
  "No function matches the given name and argument types 'variant_extract(VARIANT, " +
  t.sql_name() +
  ")'. You might need to add explicit type casts."
}

///|
/// One character of a VARCHAR, as a Unicode code point.
fn character_at(text : String, index : Int64) -> String raise EngineError {
  if index > 4294967295L || index < -4294967296L {
    raise EngineError::InvalidInput(
      message="substring offset outside of supported range: " +
        index.to_string(),
    )
  }
  let characters = text.to_array()
  let length = characters.length().to_int64()
  let position = if index > 0L { index - 1L } else { length + index }
  if position < 0L || position >= length {
    ""
  } else {
    characters[position.to_int()].to_string()
  }
}

///|
/// The half-open `[from, to)` code-point range a slice selects, or `(0, 0)` for empty.
///
/// Oracle-checked against DuckDB 2.0.1 (`'hello'[0:2]` = 'he', `[-4:-2]` = 'ell',
/// `[1:0]` = '', `[-3000000000:]` = the whole string):
///   * indexes are 1-based and both ends are INCLUSIVE;
///   * a NEGATIVE index counts from the end: `n + index + 1`;
///   * a begin below 1 clamps to 1, an end above `n` clamps to `n`;
///   * begin > end, begin > n, or end < 1 is empty.
///
/// The additions are guarded so an Int64 bound cannot overflow: `n` is at most 2^31, so a bound
/// at or below `-(n + 1)` is simply the out-of-range side rather than `n + bound + 1`.
fn slice_positions(n : Int64, begin : Int64, end : Int64) -> (Int64, Int64) {
  let raw_begin = if begin >= 0L {
    begin
  } else if begin <= -n - 1L {
    0L
  } else {
    n + begin + 1L
  }
  let raw_end = if end >= 0L {
    end
  } else if end <= -n - 1L {
    0L
  } else {
    n + end + 1L
  }
  let lo = clamp_int64(raw_begin, 1L, n + 1L)
  let hi = clamp_int64(raw_end, 0L, n)
  if hi < lo {
    (0L, 0L)
  } else {
    (lo - 1L, hi)
  }
}

///|
/// `source[begin:end]`, DuckDB's array_slice for a VARCHAR or a LIST.
///
/// Any NULL argument answers NULL. The string form is measured in Unicode code points, which is
/// what DuckDB counts; the list form selects the elements in the range.
fn slice_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  let begin = match integer_argument(args[1]) {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="a slice was bound with a non-integer begin",
      )
  }
  match args[0] {
    String(text) => {
      let characters = text.to_array()
      let length = characters.length().to_int64()
      let end = match args.length() {
        3 =>
          match integer_argument(args[2]) {
            Some(value) => value
            None =>
              raise EngineError::Internal(
                message="a slice was bound with a non-integer end",
              )
          }
        _ => length
      }
      let (from, to) = slice_positions(length, begin, end)
      let out = StringBuilder()
      let mut i = from
      while i < to {
        out.write_char(characters[i.to_int()])
        i = i + 1L
      }
      Scalar::String(out.to_string())
    }
    List(values) => {
      let length = values.length().to_int64()
      let end = match args.length() {
        3 =>
          match integer_argument(args[2]) {
            Some(value) => value
            None =>
              raise EngineError::Internal(
                message="a slice was bound with a non-integer end",
              )
          }
        _ => length
      }
      let (from, to) = slice_positions(length, begin, end)
      let selected : Array[Scalar] = []
      let mut i = from
      while i < to {
        selected.push(values[i.to_int()])
        i = i + 1L
      }
      Scalar::List(selected)
    }
    _ =>
      raise EngineError::Internal(
        message="a slice was bound with neither a VARCHAR nor a LIST",
      )
  }
}

///|
/// `array_slice`/`list_slice`: the named form of the slice operator, with an optional STEP.
///
/// The begin/end positions are the same rule `slice_apply` uses (1-based, negative counting
/// from the end, a begin below 1 clamping to 1 and an end past the length clamping to it), and
/// the oracle pins both directions: `list_slice([1,2,3,4,5],5,1,-1)` is [5,4,3,2,1],
/// `list_slice([1,2,3,4,5],10,3,-2)` is [5,3] (begin clamps to the length, END is inclusive),
/// `list_slice([1,2,3,4,5],5,-100,-1)` is [5,4,3,2,1] (a too-negative end clamps to 1), and
/// `list_slice([1,2,3,4,5],-100,-101,-1)` is [] (both sides resolve before the start). A zero
/// step is DuckDB's "Slice step cannot be zero" invalid-input error. DuckDB itself does not
/// implement a step over a VARCHAR, so that call is refused by name rather than answered with
/// a guess.
fn slice_function_apply(
  name : String,
  args : Array[Scalar],
) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  if args.length() == 4 && args[0] is String(_) {
    raise EngineError::NotSupported(
      feature="scalar function: slice with a step over VARCHAR",
      detail=name +
        " with a step over a string is not implemented by DuckDB either (it suggests str_split and array_to_string); this engine refuses it rather than inventing an answer",
    )
  }
  let begin = match integer_argument(args[1]) {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="a slice was bound with a non-integer begin",
      )
  }
  let end = match integer_argument(args[2]) {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="a slice was bound with a non-integer end",
      )
  }
  let step = match args.length() {
    4 =>
      match integer_argument(args[3]) {
        Some(value) => value
        None =>
          raise EngineError::Internal(
            message="a slice was bound with a non-integer step",
          )
      }
    _ => 1L
  }
  if step == 0L {
    raise EngineError::InvalidInput(message="Slice step cannot be zero")
  }
  let indices = match args[0] {
    String(text) => text.to_array().length().to_int64()
    List(values) => values.length().to_int64()
    _ =>
      raise EngineError::Internal(
        message="a slice was bound with neither a VARCHAR nor a LIST",
      )
  }
  // The selected ZERO-BASED positions, in output order. The ascending path reuses the
  // postfix slice's half-open rule; the descending path resolves each bound once (negative
  // counts from the end, a bound at or below -n-1 resolving to zero) and then walks down,
  // keeping every position at or above BOTH 1 and the resolved end.
  let positions : Array[Int64] = []
  if step > 0L {
    let (from, to) = slice_positions(indices, begin, end)
    let mut i = from
    while i < to {
      positions.push(i)
      i = i + step
    }
  } else {
    let raw_begin = if begin >= 0L {
      begin
    } else if begin <= -indices - 1L {
      0L
    } else {
      indices + begin + 1L
    }
    let raw_end = if end >= 0L {
      end
    } else if end <= -indices - 1L {
      0L
    } else {
      indices + end + 1L
    }
    let mut i = clamp_int64(raw_begin, 0L, indices)
    while i >= 1L && i >= raw_end {
      positions.push(i - 1L)
      i = i + step
    }
  }
  match args[0] {
    String(text) => {
      let characters = text.to_array()
      let out = StringBuilder()
      for position in positions {
        out.write_char(characters[position.to_int()])
      }
      Scalar::String(out.to_string())
    }
    List(values) => {
      let selected : Array[Scalar] = []
      for position in positions {
        selected.push(values[position.to_int()])
      }
      Scalar::List(selected)
    }
    _ => Scalar::Null
  }
}

///|
/// `flatten`: concatenate one nesting level. A NULL outer list is NULL; a NULL CHILD list
/// contributes no elements (DuckDB's `flatten([NULL, [1], NULL])` is [1]); a child list's own
/// NULL elements are kept. The binder guarantees the children are LISTs, so anything else
/// here is an internal invariant violation rather than a SQL answer.
fn flatten_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let flattened : Array[Scalar] = []
      for value in values {
        match value {
          Null => ()
          List(inner) =>
            for element in inner {
              flattened.push(element)
            }
          _ =>
            raise EngineError::Internal(
              message="flatten reached evaluation with a non-LIST child",
            )
        }
      }
      Scalar::List(flattened)
    }
    _ =>
      raise EngineError::Internal(
        message="flatten reached evaluation with a non-LIST argument",
      )
  }
}

///|
/// LIST_ZIP builds a TUPLE per index. The binder decided which trailing argument is the
/// truncation FLAG (type BOOLEAN); a NULL BOOLEAN flag behaves as false, and an untyped NULL
/// is a zipped argument whose length is unknown, not a flag. With the flag false the output
/// length is the longest non-NULL input (NULLs pad the shorter ones); with it true the length
/// is the shortest input, where a NULL or empty list makes it zero. All measured on 2.0.1.
fn list_zip_apply(
  args : Array[Scalar],
  arg_types : Array[LogicalType],
) -> Scalar raise EngineError {
  if args.length() == 0 {
    raise EngineError::Internal(
      message="list_zip reached evaluation with no arguments",
    )
  }
  let has_flag = arg_types.length() == args.length() &&
    (match arg_types[args.length() - 1] {
      Boolean => true
      _ => false
    })
  let zipped_count = if has_flag { args.length() - 1 } else { args.length() }
  let truncate = if has_flag {
    match args[args.length() - 1] {
      Bool(value) => value
      _ => false
    }
  } else {
    false
  }
  let lengths : Array[Int64] = []
  let mut i = 0
  while i < zipped_count {
    let length = match args[i] {
      Null => -1L
      List(values) => values.length().to_int64()
      _ =>
        raise EngineError::Internal(
          message="list_zip reached evaluation with a non-LIST argument",
        )
    }
    lengths.push(length)
    i = i + 1
  }
  let output_length = if truncate {
    let mut shortest = -1L
    for length in lengths {
      let usable = if length < 0L { 0L } else { length }
      if shortest < 0L || usable < shortest {
        shortest = usable
      }
    }
    if shortest < 0L {
      0L
    } else {
      shortest
    }
  } else {
    let mut longest = 0L
    for length in lengths {
      if length > longest {
        longest = length
      }
    }
    longest
  }
  let tuples : Array[Scalar] = []
  let mut row = 0L
  while row < output_length {
    let fields : Array[Scalar] = []
    let mut j = 0
    while j < zipped_count {
      let value = match args[j] {
        Null => Scalar::Null
        List(values) =>
          if row < values.length().to_int64() {
            values[row.to_int()]
          } else {
            Scalar::Null
          }
        _ => Scalar::Null
      }
      fields.push(value)
      j = j + 1
    }
    tuples.push(Scalar::Tuple(fields))
    row = row + 1
  }
  Scalar::List(tuples)
}

///|
/// The vector family's element rule. DuckDB's candidate set is FLOAT/DOUBLE; an INTEGER or
/// DECIMAL element is implicitly cast to DOUBLE for the LIST forms and for the cross product,
/// while array_inner_product/array_distance/array_cosine_* reject it at bind time with
/// "Arguments must be arrays of FLOAT or DOUBLE". Two FLOAT elements answer FLOAT; anything
/// that needs a cast answers DOUBLE.
fn vector_element_type(
  name : String,
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  let mut float = false
  let mut double = false
  for ty in [left, right] {
    match ty {
      Float => float = true
      Double => double = true
      Null => ()
      TinyInt
      | UTinyInt
      | SmallInt
      | USmallInt
      | Integer
      | UInteger
      | BigInt
      | UBigInt
      | HugeInt
      | UHugeInt
      | Decimal(_, _) =>
        if name == "list_inner_product" ||
          name == "list_negative_inner_product" ||
          name == "array_cross_product" {
          double = true
        } else {
          raise EngineError::Binder(
            message=name + ": Arguments must be arrays of FLOAT or DOUBLE",
          )
        }
      _ =>
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'. You might need to add explicit type casts.",
        )
    }
  }
  if float && !double {
    Float
  } else {
    Double
  }
}

///|
/// The LIST arms of the vector family bind through this: two LIST types (or a typed NULL
/// beside one) with a numeric element. 
fn vector_list_element_type(
  name : String,
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  vector_element_type(name, left, right)
}

///|
/// Whether a scalar call argument is a bind-time CONSTANT. The LIST distance overload choice
/// depends on it: a literal list is cast to the typed side's element type, while an explicit
/// `::DOUBLE[]` cast is not a constant here and keeps its own type.
fn scalar_call_arg_is_constant(arg : ScalarCallArg) -> Bool {
  match arg.literal {
    Some(_) => true
    None => false
  }
}

///|
/// The element type of one LIST distance argument, refusing a non-numeric one with DuckDB's
/// binder-error shape. `Null`/`Unknown` (an untyped literal list) contributes no type.
fn list_distance_element_type(
  name : String,
  element : LogicalType,
) -> LogicalType raise EngineError {
  match element {
    Null | Unknown => Null
    _ =>
      if element.is_numeric() {
        element
      } else {
        raise EngineError::Binder(
          message=name +
            ": Arguments must be lists of FLOAT or DOUBLE, not " +
            element.sql_name(),
        )
      }
  }
}

///|
/// The result type of list_distance / list_cosine_similarity / list_cosine_distance. The
/// measured overload rules are on the caller in `scalar_type_for_call`.
fn list_distance_result_type(
  name : String,
  left : LogicalType,
  right : LogicalType,
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let left_element = list_distance_element_type(name, left)
  let right_element = list_distance_element_type(name, right)
  let left_constant = scalar_call_arg_is_constant(args[0])
  let right_constant = scalar_call_arg_is_constant(args[1])
  if left_constant && right_constant {
    Double
  } else if left_constant {
    if right_element == Float {
      Float
    } else {
      Double
    }
  } else if right_constant {
    if left_element == Float {
      Float
    } else {
      Double
    }
  } else if left_element == Float && right_element == Float {
    Float
  } else {
    Double
  }
}

///|
/// The ARRAY arms of the vector family bind through this. The sizes were already compared; an
/// untyped NULL beside an ARRAY is not one of DuckDB's candidates, so it stays a binder error.
fn vector_array_element_type(
  name : String,
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  vector_element_type(name, left, right)
}

///|
/// A numeric element of a vector argument as a DOUBLE.
fn vector_number(value : Scalar) -> Double raise EngineError {
  match numeric_to_double(value) {
    Some(number) => number
    None =>
      raise EngineError::Internal(
        message="a vector function reached evaluation with a non-numeric element",
      )
  }
}

///|
/// A vector argument's elements. An ARRAY value is stored exactly like a LIST, so both reach
/// here as `Scalar::List`.
fn vector_argument_values(
  name : String,
  value : Scalar,
) -> Array[Scalar] raise EngineError {
  match value {
    List(values) => values
    _ =>
      raise EngineError::Internal(
        message=name + " reached evaluation with a non-LIST argument",
      )
  }
}

///|
/// Apply the vector family. The scalar forms answer FLOAT or DOUBLE following the element
/// type, and DuckDB's own value rule is pinned by measurement: a FLOAT inner product
/// ACCUMULATES IN FLOAT (list_inner_product over ten 0.1/0.2/... FLOAT squares answers
/// 29.329998 on 2.0.1, the float-accumulated sum, not the double sum rounded once). NULL
/// parent arrays answer NULL; a NULL ELEMENT is an invalid-input error naming the side; a
/// length mismatch is an invalid-input error too. The cross product returns a 3-element LIST
/// value under an ARRAY(3) type.
fn vector_function_apply(
  name : String,
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  if args[0].is_null() || args[1].is_null() {
    return Scalar::Null
  }
  let left = vector_argument_values(name, args[0])
  let right = vector_argument_values(name, args[1])
  if left.length() != right.length() {
    raise EngineError::InvalidInput(
      message=name +
        ": list dimensions must be equal, got left length '" +
        left.length().to_string() +
        "' and right length '" +
        right.length().to_string() +
        "'",
    )
  }
  let mut n = 0
  while n < left.length() {
    if left[n].is_null() {
      raise EngineError::InvalidInput(
        message=name + ": left argument can not contain NULL values",
      )
    }
    if right[n].is_null() {
      raise EngineError::InvalidInput(
        message=name + ": right argument can not contain NULL values",
      )
    }
    n = n + 1
  }
  let element_type = match result_type {
    Array(inner, _) => inner
    other => other
  }
  if name == "array_cross_product" {
    if left.length() != 3 {
      raise EngineError::InvalidInput(
        message="array_cross_product: Array arguments must be of size 3",
      )
    }
    let values : Array[Scalar] = []
    if element_type == Float {
      let l1 = Float::from_double(vector_number(left[0]))
      let l2 = Float::from_double(vector_number(left[1]))
      let l3 = Float::from_double(vector_number(left[2]))
      let r1 = Float::from_double(vector_number(right[0]))
      let r2 = Float::from_double(vector_number(right[1]))
      let r3 = Float::from_double(vector_number(right[2]))
      values.push(Scalar::Float(l2 * r3 - l3 * r2))
      values.push(Scalar::Float(l3 * r1 - l1 * r3))
      values.push(Scalar::Float(l1 * r2 - l2 * r1))
    } else {
      let l1 = vector_number(left[0])
      let l2 = vector_number(left[1])
      let l3 = vector_number(left[2])
      let r1 = vector_number(right[0])
      let r2 = vector_number(right[1])
      let r3 = vector_number(right[2])
      values.push(Scalar::Double(l2 * r3 - l3 * r2))
      values.push(Scalar::Double(l3 * r1 - l1 * r3))
      values.push(Scalar::Double(l1 * r2 - l2 * r1))
    }
    return Scalar::List(values)
  }
  // The LIST distance family and the ARRAY forms whose names DuckDB defines as the same
  // kernel. The empty-list rule is measured: list_distance([], []) is 0 while
  // list_cosine_similarity([], []) is NULL (array_kernels.hpp: DistanceOp has ALLOW_EMPTY,
  // the cosine ops do not), and a cosine distance subtracts in the SAME width so that
  // `list_cosine_distance(a,b) = 1 - list_cosine_similarity(a,b)` is an exact equality.
  if is_distance_vector_name(name) {
    if element_type == Float {
      return Scalar::Float(vector_distance_float(left, right))
    }
    return Scalar::Double(vector_distance_double(left, right))
  }
  if is_cosine_vector_name(name) {
    if left.length() == 0 {
      return Scalar::Null
    }
    let distance = is_cosine_distance_name(name)
    if element_type == Float {
      return Scalar::Float(vector_cosine_float(left, right, distance))
    }
    return Scalar::Double(vector_cosine_double(left, right, distance))
  }
  if element_type == Float {
    // list_inner_product ACCUMULATES IN FLOAT: measured on 2.0.1, ten 0.1/0.2/... FLOAT
    // squares answer 29.329998, the float-accumulated sum rather than the double sum rounded
    // once. The negation is the same sum negated.
    let mut sum = 0.0F
    let mut i = 0
    while i < left.length() {
      let l = Float::from_double(vector_number(left[i]))
      let r = Float::from_double(vector_number(right[i]))
      sum = sum + l * r
      i = i + 1
    }
    if is_negative_inner_product_name(name) {
      Scalar::Float(-sum)
    } else {
      Scalar::Float(sum)
    }
  } else {
    let mut sum = 0.0
    let mut i = 0
    while i < left.length() {
      sum = sum + vector_number(left[i]) * vector_number(right[i])
      i = i + 1
    }
    if is_negative_inner_product_name(name) {
      Scalar::Double(-sum)
    } else {
      Scalar::Double(sum)
    }
  }
}

///|
/// The four names DuckDB defines over the same kernels: the LIST forms this engine adds and
/// the ARRAY forms it already had. Keeping one predicate per behaviour means the two
/// spellings cannot drift into different arithmetic.
fn is_distance_vector_name(name : String) -> Bool {
  name == "array_distance" || name == "list_distance"
}

///|
fn is_cosine_vector_name(name : String) -> Bool {
  name == "array_cosine_similarity" ||
  name == "array_cosine_distance" ||
  name == "list_cosine_similarity" ||
  name == "list_cosine_distance"
}

///|
fn is_cosine_distance_name(name : String) -> Bool {
  name == "array_cosine_distance" || name == "list_cosine_distance"
}

///|
fn is_negative_inner_product_name(name : String) -> Bool {
  name == "array_negative_inner_product" ||
  name == "list_negative_inner_product"
}

///|
/// Euclidean distance over FLOAT elements: `sqrt(sum((l - r)^2))`, accumulated in FLOAT like
/// `DistanceOp` (array_kernels.hpp). An empty pair is 0, which is why `list_distance([], [])`
/// is 0 while the cosine ops answer NULL.
fn vector_distance_float(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Float raise EngineError {
  let mut sum = 0.0F
  let mut i = 0
  while i < left.length() {
    let difference = Float::from_double(vector_number(left[i])) -
      Float::from_double(vector_number(right[i]))
    sum = sum + difference * difference
    i = i + 1
  }
  // The oracle's FLOAT distance is a FLOAT sqrt; std::sqrt(float) and a double sqrt rounded to
  // FLOAT differ only in double-rounding cases, and the corpus compares with ApproxEqual.
  Float::from_double(sum.to_double().sqrt())
}

///|
fn vector_distance_double(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Double raise EngineError {
  let mut sum = 0.0
  let mut i = 0
  while i < left.length() {
    let difference = vector_number(left[i]) - vector_number(right[i])
    sum = sum + difference * difference
    i = i + 1
  }
  sum.sqrt()
}

///|
/// Cosine similarity over FLOAT elements, transcribed from `CosineSimilarityOp`
/// (array_kernels.hpp): accumulate dot and both norms in FLOAT; when the dot or the norm
/// product is not finite, or the norm product underflows, redo the computation with each
/// vector scaled by its largest absolute value (the similarity is unchanged); clamp the answer
/// to [-1, 1], keeping a NaN as NaN.
fn vector_cosine_float(
  left : Array[Scalar],
  right : Array[Scalar],
  distance : Bool,
) -> Float raise EngineError {
  let mut dot = 0.0F
  let mut norm_left = 0.0F
  let mut norm_right = 0.0F
  let mut i = 0
  while i < left.length() {
    let l = Float::from_double(vector_number(left[i]))
    let r = Float::from_double(vector_number(right[i]))
    dot = dot + l * r
    norm_left = norm_left + l * l
    norm_right = norm_right + r * r
    i = i + 1
  }
  let norm_product = Float::to_double(norm_left * norm_right)
  let similarity = if !Float::to_double(dot).is_finite() ||
    !norm_product.is_finite() ||
    norm_product < 1.1754943508222875e-38 {
    vector_cosine_scaled_float(left, right)
  } else {
    clamp_float(Float::from_double(Float::to_double(dot) / norm_product.sqrt()))
  }
  if distance {
    Float::from_double(1.0 - Float::to_double(similarity))
  } else {
    similarity
  }
}

///|
/// The scaled fallback of `CosineSimilarityOp::ScaledSimilarity` in FLOAT: a zero or
/// non-finite maximum makes the similarity undefined and answers NaN.
fn vector_cosine_scaled_float(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Float raise EngineError {
  let mut max_left = 0.0F
  let mut max_right = 0.0F
  for i = 0; i < left.length(); i = i + 1 {
    let l = Float::from_double(vector_number(left[i]))
    let r = Float::from_double(vector_number(right[i]))
    let absolute_left = if l < 0.0F { -l } else { l }
    let absolute_right = if r < 0.0F { -r } else { r }
    if absolute_left > max_left {
      max_left = absolute_left
    }
    if absolute_right > max_right {
      max_right = absolute_right
    }
  }
  if max_left == 0.0F ||
    max_right == 0.0F ||
    !Float::to_double(max_left).is_finite() ||
    !Float::to_double(max_right).is_finite() {
    return 0.0F / 0.0F
  }
  let mut dot = 0.0F
  let mut norm_left = 0.0F
  let mut norm_right = 0.0F
  for i = 0; i < left.length(); i = i + 1 {
    let l = Float::from_double(vector_number(left[i])) / max_left
    let r = Float::from_double(vector_number(right[i])) / max_right
    dot = dot + l * r
    norm_left = norm_left + l * l
    norm_right = norm_right + r * r
  }
  clamp_float(
    Float::from_double(
      Float::to_double(dot) / Float::to_double(norm_left * norm_right).sqrt(),
    ),
  )
}

///|
/// `Clamp` in array_kernels.hpp: NaN stays NaN, everything else is bounded to [-1, 1].
fn clamp_float(value : Float) -> Float {
  let number = Float::to_double(value)
  if number != number {
    value
  } else if value < -1.0F {
    -1.0F
  } else if value > 1.0F {
    1.0F
  } else {
    value
  }
}

///|
/// The DOUBLE cosine kernel: the same steps as the FLOAT one, with DuckDB's double minimum
/// normal as the underflow bound.
fn vector_cosine_double(
  left : Array[Scalar],
  right : Array[Scalar],
  distance : Bool,
) -> Double raise EngineError {
  let mut dot = 0.0
  let mut norm_left = 0.0
  let mut norm_right = 0.0
  let mut i = 0
  while i < left.length() {
    let l = vector_number(left[i])
    let r = vector_number(right[i])
    dot = dot + l * r
    norm_left = norm_left + l * l
    norm_right = norm_right + r * r
    i = i + 1
  }
  let norm_product = norm_left * norm_right
  let similarity = if !dot.is_finite() ||
    !norm_product.is_finite() ||
    norm_product < 2.2250738585072014e-308 {
    vector_cosine_scaled_double(left, right)
  } else {
    clamp_double(dot / norm_product.sqrt())
  }
  if distance {
    1.0 - similarity
  } else {
    similarity
  }
}

///|
fn vector_cosine_scaled_double(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Double raise EngineError {
  let mut max_left = 0.0
  let mut max_right = 0.0
  for i = 0; i < left.length(); i = i + 1 {
    let l = vector_number(left[i]).abs()
    let r = vector_number(right[i]).abs()
    if l > max_left {
      max_left = l
    }
    if r > max_right {
      max_right = r
    }
  }
  if max_left == 0.0 ||
    max_right == 0.0 ||
    !max_left.is_finite() ||
    !max_right.is_finite() {
    return 0.0 / 0.0
  }
  let mut dot = 0.0
  let mut norm_left = 0.0
  let mut norm_right = 0.0
  for i = 0; i < left.length(); i = i + 1 {
    let l = vector_number(left[i]) / max_left
    let r = vector_number(right[i]) / max_right
    dot = dot + l * r
    norm_left = norm_left + l * l
    norm_right = norm_right + r * r
  }
  clamp_double(dot / (norm_left * norm_right).sqrt())
}

///|
fn clamp_double(value : Double) -> Double {
  if value != value {
    value
  } else if value < -1.0 {
    -1.0
  } else if value > 1.0 {
    1.0
  } else {
    value
  }
}

///|
/// The element type of `LIST_VALUE(...)`: the common type of every argument.
///
/// The untyped NULL contributes nothing, and two LIST types unify their element types instead
/// of being refused, which is what makes `LIST_VALUE([1], [NULL])` INTEGER[][]. A pair with no
/// common type is refused by name: DuckDB coerces (e.g. INTEGER and DECIMAL), and this engine
/// would rather say so than silently store a value under a type it does not have.
///
/// The two refusal categories are kept apart. An element pair INSIDE a LIST, ARRAY or STRUCT is
/// TYPED on both sides, so an incompatible pair is DuckDB's own Binder error "Cannot deduce
/// template type 'T'" (measured: list_value over INTEGER[] and VARCHAR[]). A TOP-LEVEL pair may
/// involve an untyped string literal, which DuckDB casts to the other argument's type
/// (measured: list_value('1', 2) is [1, 2]), and this binder does not keep that untyped-ness
/// here, so the pair stays a by-name refusal rather than being called a Binder error the oracle
/// would not raise.
fn list_value_element_type(
  types : Array[LogicalType],
) -> LogicalType raise EngineError {
  let mut found = LogicalType::Null
  for type_ in types {
    found = unify_list_value_element(found, type_)
  }
  found
}

///|
fn unify_list_value_element(
  left : LogicalType,
  right : LogicalType,
  nested~ : Bool = false,
) -> LogicalType raise EngineError {
  if left == LogicalType::Null {
    return right
  }
  if right == LogicalType::Null {
    return left
  }
  if left == right {
    return left
  }
  match (left, right) {
    (List(left_inner), List(right_inner)) =>
      LogicalType::List(
        unify_list_value_element(left_inner, right_inner, nested=true),
      )
    // Two ARRAYs need the same SIZE and a common element type; the size mismatch is the oracle's
    // Conversion error, and a non-numeric element mismatch is its Binder error "Cannot deduce
    // template type" (measured: list_value over INTEGER[2], VARCHAR[2], DOUBLE[2]).
    (Array(left_inner, left_size), Array(right_inner, right_size)) =>
      if left_size != right_size {
        raise EngineError::Conversion(
          message="Cannot cast array of size " +
            left_size.to_string() +
            " to array of size " +
            right_size.to_string(),
        )
      } else if left_inner == right_inner {
        LogicalType::Array(left_inner, left_size)
      } else if left_inner == LogicalType::Null {
        LogicalType::Array(right_inner, left_size)
      } else if right_inner == LogicalType::Null {
        LogicalType::Array(left_inner, left_size)
      } else if left_inner.is_numeric() && right_inner.is_numeric() {
        LogicalType::Array(promote_numeric(left_inner, right_inner), left_size)
      } else {
        raise EngineError::Binder(message="Cannot deduce template type")
      }
    // Two STRUCTs unify field by field (measured: STRUCT(a INTEGER, b VARCHAR) beside
    // STRUCT(a "NULL", b VARCHAR) is STRUCT(a INTEGER, b VARCHAR), which is the corpus's
    // list_value_structs step). The field NAMES must line up: DuckDB merges differently named
    // structs into the union of their fields and this engine does not model that merge, so the
    // pair is refused rather than given a guessed type.
    (Struct(left_fields), Struct(right_fields)) => {
      // Different field names are DuckDB's union-of-fields merge, which this engine does not
      // model; refusing by name is honest, while a same-named field pair with incompatible
      // types is the oracle's own Binder error.
      if left_fields.length() != right_fields.length() {
        raise EngineError::NotSupported(
          feature="scalar function: list functions",
          detail="LIST_VALUE over structs with different field sets needs DuckDB's field merge and this engine does not model it",
        )
      }
      let unified : Array[StructField] = []
      for i = 0; i < left_fields.length(); i = i + 1 {
        if left_fields[i].name != right_fields[i].name {
          raise EngineError::NotSupported(
            feature="scalar function: list functions",
            detail="LIST_VALUE over structs with different field sets needs DuckDB's field merge and this engine does not model it",
          )
        }
        unified.push({
          name: left_fields[i].name,
          type_: unify_list_value_element(
            left_fields[i].type_,
            right_fields[i].type_,
            nested=true,
          ),
        })
      }
      LogicalType::Struct(unified)
    }
    // DuckDB's template deduction coerces numeric pairs, but its DECIMAL width rule (measured:
    // INTEGER beside DECIMAL(2,1) is DECIMAL(11,1), SMALLINT is DECIMAL(6,1), BIGINT is
    // DECIMAL(20,1)) is not implemented here, so a DECIMAL pair is refused by name rather than
    // given a narrower type that would still hold the same value under the wrong name.
    (Decimal(_, _), _) | (_, Decimal(_, _)) =>
      raise EngineError::NotSupported(
        feature="scalar function: list functions",
        detail="LIST_VALUE over " +
          left.sql_name() +
          " and " +
          right.sql_name() +
          " needs DuckDB's DECIMAL template width rule, which this engine does not model",
      )
    // Every remaining numeric pair is an exact widening this engine already performs
    // (measured: list_value(1::INTEGER, 2::BIGINT) is BIGINT[] and list_value(1::FLOAT,
    // 2::INTEGER) is FLOAT[]). A typed non-numeric pair is the oracle's Binder error
    // "Cannot deduce template type 'T'" (measured: INTEGER[] beside VARCHAR[] and
    // VARCHAR beside INTEGER).
    _ =>
      if left.is_numeric() && right.is_numeric() {
        promote_numeric(left, right)
      } else if nested {
        raise EngineError::Binder(message="Cannot deduce template type")
      } else {
        raise EngineError::NotSupported(
          feature="scalar function: list functions",
          detail="LIST_VALUE arguments must share one common type; DuckDB casts an untyped string literal to the other argument's type and this engine does not keep that distinction here",
        )
      }
  }
}

///|
/// `list_where(list, mask)`: the elements of `list` whose position the mask selects.
///
/// Oracle-checked against DuckDB 2.0.1. The MASK decides the result length: it is walked from
/// its first element, a selected position beyond the end of the list contributes NULL, and an
/// unselected position contributes nothing -- so a shorter mask truncates the list and a longer
/// one can extend it with NULL. A NULL mask element is an invalid-input error (DuckDB: "NULLs
/// are not allowed as list elements in the second input parameter"); a NULL list or mask
/// answers NULL. A non-BOOLEAN mask was refused at bind time.
fn list_where_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  match (args[0], args[1]) {
    (List(values), List(mask)) => {
      let out : Array[Scalar] = []
      let mut i = 0
      while i < mask.length() {
        match mask[i] {
          Bool(true) =>
            out.push(if i < values.length() { values[i] } else { Scalar::Null })
          Bool(false) => ()
          Null =>
            raise EngineError::InvalidInput(
              message="NULLs are not allowed as list elements in the second input parameter.",
            )
          _ =>
            raise EngineError::InvalidInput(
              message="list_where requires a BOOLEAN mask",
            )
        }
        i = i + 1
      }
      Scalar::List(out)
    }
    _ => Scalar::Null
  }
}

///|
/// The element type DuckDB's `MaxLogicalType` picks for two INTEGER types: widening when both
/// have the same signedness, and `CombineNumericTypes` (src/common/types.cpp) otherwise.
///
/// A signed/unsigned pair has no implicit cast when the unsigned width is at least the signed
/// one (a signed value may be negative), so DuckDB falls through to the combine branches, which
/// are tested in LogicalTypeId order: BIGINT|UBIGINT -> HUGEINT, INTEGER|UINTEGER -> BIGINT,
/// SMALLINT|USMALLINT -> INTEGER, TINYINT|UTINYINT -> SMALLINT, UHUGEINT|HUGEINT -> DOUBLE. The
/// answer depends on the PAIR, not just on the widths: measured on 2.0.1, tinyint beside
/// usmallint is INTEGER, tinyint beside uinteger is BIGINT, bigint beside uhugeint is HUGEINT,
/// and hugeint beside uhugeint is DOUBLE.
fn list_concat_integral_common(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType {
  let left_signed = signed_int_width(left)
  let right_signed = signed_int_width(right)
  let left_unsigned = unsigned_width(left)
  let right_unsigned = unsigned_width(right)
  match (left_signed, right_signed, left_unsigned, right_unsigned) {
    (Some(a), Some(b), _, _) => if a >= b { left } else { right }
    (_, _, Some(a), Some(b)) => if a >= b { left } else { right }
    // A wider signed type absorbs the unsigned one by implicit cast.
    (Some(a), _, _, Some(b)) =>
      if a > b {
        left
      } else {
        list_concat_combine_mixed_integer(left, right)
      }
    (_, Some(b), Some(a), _) =>
      if b > a {
        right
      } else {
        list_concat_combine_mixed_integer(left, right)
      }
    _ => left
  }
}

///|
/// DuckDB's `LogicalTypeId` ordering for the integer types, which `CombineNumericTypes` uses to
/// arrange the pair before checking its branches (TINYINT 11 .. HUGEINT 50, UTINYINT 28 ..
/// UHUGEINT 49).
fn integer_type_enum_id(type_ : LogicalType) -> Int32 {
  match type_ {
    TinyInt => 11
    SmallInt => 12
    Integer => 13
    BigInt => 14
    UTinyInt => 28
    USmallInt => 29
    UInteger => 30
    UBigInt => 31
    UHugeInt => 49
    HugeInt => 50
    _ => 0
  }
}

///|
/// `CombineNumericTypes` for a signed/unsigned integer pair that has no implicit cast.
fn list_concat_combine_mixed_integer(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType {
  let (small, large) = if integer_type_enum_id(left) <=
    integer_type_enum_id(right) {
    (left, right)
  } else {
    (right, left)
  }
  if small == BigInt || large == UBigInt {
    HugeInt
  } else if small == Integer || large == UInteger {
    BigInt
  } else if small == SmallInt || large == USmallInt {
    Integer
  } else if small == TinyInt || large == UTinyInt {
    SmallInt
  } else {
    Double
  }
}

///|
/// The element type two `list_concat` LIST arguments share, or a binder error.
///
/// DuckDB coerces every numeric pair to a common type; this engine implements the numeric
/// combinations the corpus exercises -- FLOAT/DOUBLE widening, every INTEGER pair through
/// `list_concat_integral_common`, and structural equality -- and refuses another mixture.
fn list_concat_element_type(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  if left == LogicalType::Null {
    return right
  }
  if right == LogicalType::Null {
    return left
  }
  if left == right {
    return left
  }
  match (left, right) {
    (Float, Double) | (Double, Float) => Double
    (List(a), List(b)) => List(list_concat_element_type(a, b))
    // Every integer pair is decided by `list_concat_integral_common`, which is DuckDB's
    // `MaxLogicalType`: widening between the same signedness, and `CombineNumericTypes` for a
    // mixed pair. The corpus's `foreach type_a <integral>` / `foreach type_b <integral>` loops
    // exercise all 100 pairs. DECIMAL mixtures keep the refusal below: their combine rule grows
    // the width by the other side's decimal width and is not implemented here.
    _ =>
      if left.is_integer() && right.is_integer() {
        list_concat_integral_common(left, right)
      } else {
        raise EngineError::Binder(
          message="Cannot concatenate lists of types " +
            LogicalType::List(left).sql_name() +
            " and " +
            LogicalType::List(right).sql_name() +
            " - an explicit cast is required",
        )
      }
  }
}

///|
/// Result type of `list_append`/`list_prepend`, given the LIST type and the element type.
///
/// A NULL LIST is the empty list, so its element type comes from the element argument. A NULL
/// ELEMENT adopts the list's element type; two NULLs make an untyped NULL list, which is what
/// DuckDB reports for `list_append(NULL, NULL)`.
fn list_append_result_type(
  name : String,
  list_type : LogicalType,
  element_type : LogicalType,
) -> LogicalType raise EngineError {
  match list_type {
    List(inner) =>
      match element_type {
        Null | Unknown => List(inner)
        _ => List(list_concat_element_type(inner, element_type))
      }
    Null | Unknown =>
      match element_type {
        Null | Unknown => List(LogicalType::Null)
        other => List(other)
      }
    other =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types '" +
          name +
          "': " +
          other.sql_name() +
          " is not a LIST",
      )
  }
}

///|
/// Apply `list_concat`/`array_cat`: the elements of every LIST argument in order, with NULL
/// arguments contributing nothing.
fn list_concat_apply(
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  match result_type {
    // DuckDB's zero-argument call is the empty VARCHAR; the binder decided that type, so the
    // value follows it rather than becoming a list.
    Varchar => Scalar::String("")
    // Every argument was NULL: the answer is an untyped NULL, not an empty list.
    Null => Scalar::Null
    List(inner) => {
      let out : Array[Scalar] = []
      for value in args {
        match value {
          Null => ()
          List(values) =>
            for element in values {
              out.push(list_element_coerced(element, inner))
            }
          _ =>
            raise EngineError::Internal(
              message="list_concat reached evaluation without a LIST argument",
            )
        }
      }
      Scalar::List(out)
    }
    _ =>
      raise EngineError::Internal(
        message="list_concat reached evaluation without a LIST result type",
      )
  }
}

///|
/// Join a call's argument types the way DuckDB's "Cannot concatenate types ..." message does:
/// comma-separated with ` and ` before the last.
fn concat_argument_type_list(types : Array[LogicalType]) -> String {
  let names = types.map(fn(t) { t.sql_name() })
  if names.length() == 1 {
    return names[0]
  }
  let head = names[:names.length() - 1].join(", ")
  head + " and " + names[names.length() - 1]
}

///|
/// Apply `list_append`/`list_prepend`: one element before or after a LIST's elements. A NULL
/// list is treated as empty, so `list_append(NULL, 3)` is `[3]`.
///
/// `element_index` is not always 0: `array_push_front(list, element)` puts the list first,
/// while `list_prepend(element, list)` puts the element first, and both prepend.
fn list_append_apply(
  args : Array[Scalar],
  result_type : LogicalType,
  prepend : Bool,
  element_index : Int32,
) -> Scalar raise EngineError {
  let element = args[element_index]
  let list = args[1 - element_index]
  let inner = match result_type {
    List(inner) => inner
    _ =>
      raise EngineError::Internal(
        message="list_append reached evaluation without a LIST result type",
      )
  }
  let coerced = list_element_coerced(element, inner)
  let out : Array[Scalar] = []
  if prepend {
    out.push(coerced)
  }
  match list {
    Null => ()
    List(values) =>
      for value in values {
        out.push(value)
      }
    _ =>
      raise EngineError::Internal(
        message="list_append reached evaluation without a LIST argument",
      )
  }
  if !prepend {
    out.push(coerced)
  }
  Scalar::List(out)
}

///|
/// Convert one element to a LIST's declared element type where the conversion is exact.
///
/// The binder has already accepted the argument types, so the only conversion it can have left
/// is the FLOAT -> DOUBLE widening `list_concat_element_type` performs. Anything else is an
/// invariant violation rather than a value to guess.
fn list_element_coerced(
  value : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  match value {
    Null => Scalar::Null
    Float(f) =>
      match target {
        Double => Scalar::Double(Float::to_double(f))
        Float => value
        _ =>
          raise EngineError::Internal(
            message="a FLOAT element reached a LIST whose element type is " +
              target.sql_name(),
          )
      }
    // A wider INTEGER element type needs a real conversion once the width crosses the Int64
    // scalar's storage: `list_concat([1]::tinyint[], [2]::hugeint[])` binds HUGEINT[] and its
    // elements have to be BigInt values. The narrower targets (the mixed-pair cases above where
    // the combine rule picks SMALLINT/INTEGER/BIGINT) go through the ordinary CAST so an
    // out-of-range UHUGEINT element is the same conversion error DuckDB raises.
    Int(v) =>
      match target {
        HugeInt => Scalar::HugeInt(@big.BigInt::from_int64(v))
        UHugeInt => Scalar::UHugeInt(@big.BigInt::from_int64(v))
        _ => value
      }
    HugeInt(v) =>
      match target {
        Double => Scalar::Double(v.to_double())
        HugeInt => value
        UHugeInt => Scalar::UHugeInt(v)
        _ => cast_scalar(value, HugeInt, target)
      }
    UHugeInt(v) =>
      match target {
        Double => Scalar::Double(v.to_double())
        UHugeInt => value
        HugeInt => Scalar::HugeInt(v)
        _ => cast_scalar(value, UHugeInt, target)
      }
    _ => value
  }
}

///|
/// The common type of two `least`/`greatest` arguments, or an explicit binder refusal.
///
/// Oracle-checked against 2.0.1. The pair is combined the way DuckDB combines it: equal types
/// stay, two DECIMALs take the wider one (least(1.0, 10.0) is DECIMAL(3,1)), and the non-decimal
/// numerics follow the ordinary promotion (least(1, 2::BIGINT) is BIGINT). A DECIMAL mixed with
/// a non-DECIMAL is a combination this engine does not implement exactly, so it is refused by
/// name rather than producing a value under a type it would have to guess.
fn least_greatest_common_type(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  if left == LogicalType::Null || left == LogicalType::Unknown {
    return right
  }
  if right == LogicalType::Null || right == LogicalType::Unknown {
    return left
  }
  if left == right {
    return left
  }
  match (left, right) {
    (Decimal(w1, s1), Decimal(w2, s2)) =>
      if s1 > s2 {
        left
      } else if s2 > s1 {
        right
      } else if w1 >= w2 {
        left
      } else {
        right
      }
    (Decimal(_), _) | (_, Decimal(_)) =>
      raise EngineError::Binder(
        message="Cannot combine types of " +
          left.sql_name() +
          " and " +
          right.sql_name() +
          " - an explicit cast is required",
      )
    _ =>
      if left.is_numeric() && right.is_numeric() {
        promote_numeric(left, right)
      } else {
        raise EngineError::Binder(
          message="Cannot combine types of " +
            left.sql_name() +
            " and " +
            right.sql_name() +
            " - an explicit cast is required",
        )
      }
  }
}

///|
/// Apply `least`/`greatest`: fold the non-NULL arguments with the engine's own comparison.
///
/// The winner is returned as the value that produced it, so a DECIMAL keeps its exact unscaled
/// integer and no argument is passed through a floating projection. Ties keep the first
/// argument, which is what DuckDB's fold does and is unobservable for equal values.
fn least_greatest_apply(
  name : String,
  args : Array[Scalar],
) -> Scalar raise EngineError {
  let pick_least = name.to_lower() == "least"
  let mut best = Scalar::Null
  let mut has_best = false
  for value in args {
    if value.is_null() {
      continue
    }
    if !has_best {
      best = value
      has_best = true
    } else {
      let ordering = compare_scalars(value, best)
      if (pick_least && ordering < 0) || (!pick_least && ordering > 0) {
        best = value
      }
    }
  }
  best
}

///|
/// `divide(x, y)` / `mod(x, y)` over signed integers, exactly: truncating division toward
/// zero, the remainder carrying the dividend's sign, and an invalid-input error for a zero
/// divisor.
///
/// The RESULT TYPE comes from the binder (the ordinary integer promotion), so a quotient that
/// does not fit it is a conversion error rather than a wrapped value: INT64_MIN / -1 is out of
/// range for BIGINT, as DuckDB reports, and TINYINT range checks apply the same way.
fn divide_mod_apply(
  args : Array[Scalar],
  result_type : LogicalType,
  modulo : Bool,
) -> Scalar raise EngineError {
  if args[0].is_null() || args[1].is_null() {
    return Scalar::Null
  }
  // The floating form is fmod-like for `mod` and an ordinary division for `divide`. Measured on
  // 2.0.1: `mod(1.0, 0.0)` is NaN while `divide(1.0, 0)` raises the division-by-zero error, and
  // the result keeps FLOAT when both operands are FLOAT.
  if result_type == LogicalType::Double || result_type == LogicalType::Float {
    let x = match numeric_to_double(args[0]) {
      Some(value) => value
      None =>
        raise EngineError::Internal(
          message="divide/mod was bound with a non-numeric argument",
        )
    }
    let y = match numeric_to_double(args[1]) {
      Some(value) => value
      None =>
        raise EngineError::Internal(
          message="divide/mod was bound with a non-numeric argument",
        )
    }
    if !modulo && y == 0.0 {
      if division_by_zero_raises() {
        raise EngineError::InvalidInput(
          message="Division by zero in expression divide",
        )
      }
      return Scalar::Null
    }
    let value = if modulo { double_modulo(x, y) } else { x / y }
    return if result_type == LogicalType::Float {
      Scalar::Float(Float::from_double(value))
    } else {
      Scalar::Double(value)
    }
  }
  // The DECIMAL `mod`: the result type is the `%` width/scale rule, and the VALUE is the exact
  // integer remainder of the two operands rescaled to that shared scale -- the same arithmetic
  // `%` runs, so `-7.5 % 2` is -1.5 and a zero divisor is DuckDB's division-by-zero error (or
  // NULL when the setting turns that off), exactly like the integer arm below.
  match result_type {
    Decimal(width, scale) =>
      return eval_arith_decimal(Modulo, args[0], args[1], width, scale)
    _ => ()
  }
  let left = match integer_operand(args[0]) {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="divide/mod was bound with a non-integer argument",
      )
  }
  let right = match integer_operand(args[1]) {
    Some(value) => value
    None =>
      raise EngineError::Internal(
        message="divide/mod was bound with a non-integer argument",
      )
  }
  if right.compare_int(0) == 0 {
    // DuckDB 2.0.1: an error by default, NULL when `error_on_division_by_zero` is off.
    if division_by_zero_raises() {
      raise EngineError::InvalidInput(
        message="Division by zero in expression " +
          (if modulo { "mod" } else { "divide" }),
      )
    }
    return Scalar::Null
  }
  let result = if modulo { left.mod(right) } else { left.div(right) }
  match result_type {
    HugeInt => Scalar::HugeInt(result)
    ty => {
      if integer_bit_width(ty) > 0 {
        if result.compare(integer_min_value(ty)) < 0 ||
          result.compare(integer_max_value(ty)) > 0 {
          raise EngineError::Conversion(
            message="value " +
              result.to_string() +
              " is out of range for the destination type " +
              ty.sql_name(),
          )
        }
      }
      Scalar::Int(result.to_int64())
    }
  }
}

///|
/// The one type of a MAP literal's key (or value) side.
///
/// DuckDB unifies the expressions on each side of `MAP {k: v, ...}`. This engine accepts one
/// type per side (a NULL literal adopts the other side's type) and REFUSES a mixed side by name:
/// the numeric promotion DuckDB applies there has not been measured, and guessing it would
/// answer a value of the wrong type.
fn map_component_type(
  types : Array[LogicalType],
  what : String,
) -> LogicalType raise EngineError {
  let mut unified : LogicalType = LogicalType::Null
  for type_ in types {
    if type_ == LogicalType::Null {
      continue
    }
    if unified == LogicalType::Null {
      unified = type_
    } else if unified != type_ {
      raise EngineError::NotSupported(
        feature="MAP literal with mixed " + what + " types",
        detail="DuckDB unifies the " +
          what +
          " types across a map literal; this engine requires one type per side and refuses a mix rather than guessing the promotion",
      )
    }
  }
  unified
}

///|
/// The element type `list_sum` builds its synthetic SUM column with.
///
/// The binder's argument types carry the LIST's declared element type (which is what gives an
/// empty list a type); a direct call without them falls back to the first non-NULL element's
/// variant, and to the declared SUM type when every element is NULL.
fn list_sum_element_type(
  arg_types : Array[LogicalType],
  elements : Array[Scalar],
  result_type : LogicalType,
) -> LogicalType {
  for type_ in arg_types {
    match type_ {
      List(element) => return element
      _ => ()
    }
  }
  for element in elements {
    match element {
      Null => ()
      Bool(_) => return Boolean
      Int(_) => return BigInt
      HugeInt(_) => return HugeInt
      UHugeInt(_) => return UHugeInt
      Float(_) => return Float
      Double(_) => return Double
      Decimal(_, scale) => return Decimal(38, scale)
      Bignum(_) => return Bignum
      _ => return result_type
    }
  }
  result_type
}
