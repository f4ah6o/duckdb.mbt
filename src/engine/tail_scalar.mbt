///|
/// The tail of the "scalar function" bucket: the functions the corpus asks for one at a time,
/// each implemented only as far as the oracle was measured.
///
/// Every rule here was checked against DuckDB 2.0.1 through the pinned @duckdb/node-api. Where
/// a form was not measured, the function refuses BY NAME instead of guessing, so an unmeasured
/// shape is an UNSUPPORTED step and never a wrong value.

///|
/// Why CAN_CAST_IMPLICITLY refuses a pair: the grid below covers the scalar types the corpus
/// exercises; a pair the rules do not decide is refused rather than guessed.
fn can_cast_implicitly_detail(
  from_ty : LogicalType,
  to_ty : LogicalType,
) -> String {
  "the implicit-cast grid measured on 2.0.1 does not name " +
  from_ty.sql_name() +
  " -> " +
  to_ty.sql_name()
}

///|
/// DuckDB's implicit-cast relation, measured on 2.0.1 over a 26x26 grid of the scalar types
/// this engine has (BOOLEAN, the five signed and five unsigned integer widths, FLOAT, DOUBLE,
/// two DECIMALs, VARCHAR, BLOB, DATE, TIME, TIMESTAMP, TIMESTAMP_S/MS/NS, TIMESTAMPTZ, INTERVAL
/// and UUID).
///
/// The measured rules, which this function reproduces exactly:
///
///   * A type casts implicitly to itself.
///   * An integer casts to a WIDER integer of either signedness, and to the same-width integer
///     only when the signedness matches. So BIGINT -> INTEGER is false, while UTINYINT ->
///     USMALLINT and UTINYINT -> SMALLINT are both true.
///   * Every integer casts to FLOAT, DOUBLE and any DECIMAL; FLOAT casts to DOUBLE; any DECIMAL
///     casts to any other DECIMAL (even a narrower one) and to FLOAT/DOUBLE.
///   * Nothing but BOOLEAN casts to BOOLEAN, and no numeric type casts to an integer or to
///     DECIMAL from FLOAT/DOUBLE.
///   * VARCHAR, BLOB, TIME, INTERVAL and UUID cast only to themselves; a string is not an
///     implicit numeric cast.
///   * DATE casts to the TIMESTAMP family and TIMESTAMPTZ; TIMESTAMP casts to TIMESTAMP,
///     TIMESTAMP_NS and TIMESTAMPTZ; TIMESTAMP_S to the whole timestamp family plus TIMESTAMPTZ;
///     TIMESTAMP_MS to TIMESTAMP, TIMESTAMP_MS, TIMESTAMP_NS and TIMESTAMPTZ; TIMESTAMP_NS to
///     TIMESTAMP, TIMESTAMP_NS; TIMESTAMPTZ only to itself.
///   * The untyped NULL casts implicitly to everything (measured: can_cast_implicitly(NULL,
///     NULL::BIGINT) is true).
///
/// A pair that involves a nested or VARIANT type is refused by name: the grid did not cover it,
/// and a guessed false/true would be a value the oracle never answered.
fn implicit_cast_allowed(
  from_ty : LogicalType,
  to_ty : LogicalType,
) -> Bool raise EngineError {
  if from_ty == to_ty {
    return true
  }
  match (from_ty, to_ty) {
    (Null, _) => return true
    (Unknown, _) | (_, Unknown) =>
      raise EngineError::NotSupported(
        feature="scalar function: can_cast_implicitly",
        detail=can_cast_implicitly_detail(from_ty, to_ty),
      )
    _ => ()
  }
  match (integer_type_width(from_ty), integer_type_width(to_ty)) {
    (Some(from_), Some(to_)) =>
      // Wider is implicit in either direction of signedness; equal width only within one.
      if to_ > from_ {
        return true
      } else if to_ == from_ {
        return is_unsigned_width(from_ty) == is_unsigned_width(to_ty)
      } else {
        return false
      }
    _ => ()
  }
  if integer_type_width(from_ty) is Some(_) {
    match to_ty {
      Float | Double | Decimal(_, _) => return true
      _ => return false
    }
  }
  match (from_ty, to_ty) {
    (Float, Double) => true
    (Float, Decimal(_, _)) | (Double, Decimal(_, _)) => false
    (Decimal(_, _), Float) | (Decimal(_, _), Double) => true
    (Decimal(_, _), Decimal(_, _)) => true
    (Decimal(_, _), _) => false
    (Double, _) => false
    (Float, _) => false
    // Temporal widening, exactly the measured set.
    (Date, Timestamp)
    | (Date, TimestampS)
    | (Date, TimestampMs)
    | (Date, TimestampNs)
    | (Date, TimestampTz) => true
    (Timestamp, TimestampNs) | (Timestamp, TimestampTz) => true
    (TimestampS, Timestamp)
    | (TimestampS, TimestampMs)
    | (TimestampS, TimestampNs)
    | (TimestampS, TimestampTz) => true
    (TimestampMs, Timestamp)
    | (TimestampMs, TimestampNs)
    | (TimestampMs, TimestampTz) => true
    (TimestampNs, Timestamp) => true
    // Every pair of grid types that the rules above did not accept is a measured FALSE; a pair
    // outside the grid was never measured and is refused instead of guessed.
    _ =>
      if is_measured_cast_type(from_ty) && is_measured_cast_type(to_ty) {
        false
      } else {
        raise EngineError::NotSupported(
          feature="scalar function: can_cast_implicitly",
          detail=can_cast_implicitly_detail(from_ty, to_ty),
        )
      }
  }
}

///|
/// Whether a type was one of the 26 the implicit-cast grid measured.
fn is_measured_cast_type(type_ : LogicalType) -> Bool {
  match type_ {
    Boolean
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
    | Float
    | Double
    | Decimal(_, _)
    | Varchar
    | Blob
    | Date
    | Time
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | Interval
    | Uuid
    | Null => true
    _ => false
  }
}

///|
/// The bit width of an integer logical type, or None for a non-integer.
fn integer_type_width(type_ : LogicalType) -> Int32? {
  match type_ {
    TinyInt | UTinyInt => Some(8)
    SmallInt | USmallInt => Some(16)
    Integer | UInteger => Some(32)
    BigInt | UBigInt => Some(64)
    HugeInt | UHugeInt => Some(128)
    _ => None
  }
}

///|
/// Whether a logical type is one of the unsigned widths, UHUGEINT included.
///
/// This is deliberately NOT semantics.mbt's is_unsigned_type: that helper leaves UHUGEINT out
/// because it answers a value-range question, while the implicit-cast grid needs the 128-bit
/// unsigned width too (measured: UHUGEINT -/-> HUGEINT and HUGEINT -/-> UHUGEINT are both false).
fn is_unsigned_width(type_ : LogicalType) -> Bool {
  match type_ {
    UTinyInt | USmallInt | UInteger | UBigInt | UHugeInt => true
    _ => false
  }
}

///|
/// can_cast_implicitly(x, y): whether x's BOUND type casts implicitly to y's. The values are
/// irrelevant to the answer -- the second argument is conventionally a typed NULL -- so the
/// function reads the bound types the evaluator threaded through, not the row.
fn can_cast_implicitly_value(
  arg_types : Array[LogicalType],
) -> Scalar raise EngineError {
  if arg_types.length() != 2 {
    raise EngineError::Internal(
      message="can_cast_implicitly needs its two bound argument types",
    )
  }
  Scalar::Bool(implicit_cast_allowed(arg_types[0], arg_types[1]))
}

///|
/// list_select(list, indices): one element per index, 1-based, with an index outside
/// 1..length answering NULL rather than being skipped.
///
/// Measured on 2.0.1: list_select([1,2,3],[2,1]) is [2, 1], list_select([1,2,3],[5]) is [NULL],
/// list_select([1,2,3],[-1,0,4]) is [NULL, NULL, NULL], and list_select of an EMPTY list with
/// [1] is [NULL] -- the length of the answer is the length of the index list, never zero.
fn list_select_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match (args[0], args[1]) {
    (Null, _) | (_, Null) => Scalar::Null
    (List(values), List(indices)) => {
      let out : Array[Scalar] = []
      for index in indices {
        match index {
          Int(position) =>
            if position >= 1L && position <= values.length().to_int64() {
              out.push(values[position.to_int() - 1])
            } else {
              out.push(Scalar::Null)
            }
          _ =>
            raise EngineError::Internal(
              message="list_select was bound with a non-integer index",
            )
        }
      }
      Scalar::List(out)
    }
    _ =>
      raise EngineError::Internal(
        message="list_select was bound with a non-list argument",
      )
  }
}

///|
/// list_grade_up(list): the 1-BASED positions that would sort the list, NULLs last.
///
/// Measured on 2.0.1: list_grade_up([3,1,2]) is [2, 3, 1] (the position of 1, then of 2, then of
/// 3) and list_grade_up([3,NULL,1]) is [3, 1, 2] -- a NULL sorts after every value, exactly as
/// list_sort places it. The sort is stable, so equal values keep their input order.
fn list_grade_up_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let non_null : Array[Int64] = []
      let nulls : Array[Int64] = []
      for i = 0; i < values.length(); i = i + 1 {
        if values[i].is_null() {
          nulls.push(i.to_int64() + 1L)
        } else {
          non_null.push(i.to_int64() + 1L)
        }
      }
      // Stable merge sort over the POSITIONS, ordered by the element they point at.
      let n = non_null.length()
      if n > 1 {
        let buffer : Array[Int64] = Array::make(n, non_null[0])
        let mut width = 1
        while width < n {
          let mut start = 0
          while start < n {
            let middle = if start + width < n { start + width } else { n }
            let end = if start + 2 * width < n { start + 2 * width } else { n }
            let mut left = start
            let mut right = middle
            let mut out = start
            while left < middle && right < end {
              let left_index = non_null[left].to_int() - 1
              let right_index = non_null[right].to_int() - 1
              if compare_scalars(values[left_index], values[right_index]) <= 0 {
                buffer[out] = non_null[left]
                left = left + 1
              } else {
                buffer[out] = non_null[right]
                right = right + 1
              }
              out = out + 1
            }
            while left < middle {
              buffer[out] = non_null[left]
              left = left + 1
              out = out + 1
            }
            while right < end {
              buffer[out] = non_null[right]
              right = right + 1
              out = out + 1
            }
            start = start + 2 * width
          }
          for i = 0; i < n; i = i + 1 {
            non_null[i] = buffer[i]
          }
          width = width * 2
        }
      }
      let out : Array[Scalar] = []
      for position in non_null {
        out.push(Scalar::Int(position))
      }
      for position in nulls {
        out.push(Scalar::Int(position))
      }
      Scalar::List(out)
    }
    _ =>
      raise EngineError::Internal(
        message="list_grade_up was bound with a non-list argument",
      )
  }
}

///|
/// list_sort(list[, direction]): the elements in order, NULLs last.
///
/// Measured on 2.0.1: list_sort([3,NULL,1], 'ASC') is [1, 3, NULL] and
/// list_sort([3,NULL,1], 'DESC') is [3, 1, NULL] -- with NULL LAST in both directions, which is
/// why the descending case reverses only the non-NULL prefix. The direction is DuckDB's
/// OrderType enum: ASC, ASCENDING, DESC, DESCENDING and DEFAULT are accepted and any other
/// spelling is the oracle's own "unrecognized value ... for enum OrderType" Binder error.
fn list_sort_call_value(
  args : Array[Scalar],
  ascending : Bool,
) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let non_null : Array[Scalar] = []
      let nulls : Array[Scalar] = []
      for value in values {
        if value.is_null() {
          nulls.push(value)
        } else {
          non_null.push(value)
        }
      }
      scalar_sort(non_null)
      let out : Array[Scalar] = []
      if ascending {
        for value in non_null {
          out.push(value)
        }
      } else {
        let mut i = non_null.length() - 1
        while i >= 0 {
          out.push(non_null[i])
          i = i - 1
        }
      }
      for value in nulls {
        out.push(value)
      }
      Scalar::List(out)
    }
    _ =>
      raise EngineError::Internal(
        message="list_sort was bound with a non-list argument",
      )
  }
}

///|
/// The direction of a two-argument list_sort/array_sort, read from the measured OrderType set.
fn list_sort_ascending(args : Array[Scalar]) -> Bool raise EngineError {
  if args.length() == 1 {
    return true
  }
  match args[1] {
    Null => true
    String(text) =>
      match text.to_upper() {
        "ASC" | "ASCENDING" | "DEFAULT" => true
        "DESC" | "DESCENDING" => false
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
      raise EngineError::Internal(
        message="list_sort was bound with a non-VARCHAR direction",
      )
  }
}

///|
/// list_reverse_sort(list): list_sort in descending order, NULLs last.
///
/// Measured on 2.0.1: list_reverse_sort([3,1,2]) is [3, 2, 1], list_reverse_sort([3,NULL,1]) is
/// [3, 1, NULL] and list_reverse_sort(['b','a']) is [b, a]. The NULLs stay last in this
/// direction too, which is why this is not just the reverse of list_sort's output.
fn list_reverse_sort_value(args : Array[Scalar]) -> Scalar raise EngineError {
  list_sort_call_value(args, false)
}

///|
/// The largest LIST a series function will materialise. DuckDB itself caps a series; this cap
/// exists so one step cannot allocate unbounded memory, and a series above it is refused by
/// name rather than truncated.
let series_row_limit : Int32 = 1000000

///|
fn series_too_long() -> EngineError {
  EngineError::NotSupported(
    feature="scalar function: range()/generate_series() with a very large result",
    detail="the list would hold more than " +
      series_row_limit.to_string() +
      " values, which is above the size this engine materialises",
  )
}

///|
/// Whether a series should produce its next value, given the step's sign.
fn series_continues(
  current : Int64,
  stop : Int64,
  positive : Bool,
  inclusive : Bool,
) -> Bool {
  if positive {
    if inclusive {
      current <= stop
    } else {
      current < stop
    }
  } else if inclusive {
    current >= stop
  } else {
    current > stop
  }
}

///|
/// range(...) and generate_series(...) over integers, answering the LIST form.
///
/// Measured on 2.0.1: range(10) is [0..9] typed BIGINT[], range(1,4) is [1,2,3],
/// range(1,10,2) is [1,3,5,7,9], range(5,0,-2) is [5,3,1], range(0,-5,-2) is [0,-2,-4], and a
/// step of 0 answers [] for both functions. generate_series includes its stop
/// (generate_series(1,3) is [1,2,3]) while range excludes it (range(1,4) is [1,2,3]), a
/// direction the step does not travel answers [] rather than an error, and a NULL argument
/// answers NULL.
fn integer_series_value(
  args : Array[Scalar],
  inclusive : Bool,
) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  // The one-argument form is a STOP: range(10) starts at 0, exactly as the table function does.
  let (start, stop) = if args.length() == 1 {
    let bound = match args[0] {
      Int(value) => value
      _ =>
        raise EngineError::Internal(
          message="range was bound with a non-integer argument",
        )
    }
    (0L, bound)
  } else {
    (
      match args[0] {
        Int(value) => value
        _ =>
          raise EngineError::Internal(
            message="range was bound with a non-integer argument",
          )
      },
      match args[1] {
        Int(value) => value
        _ =>
          raise EngineError::Internal(
            message="range was bound with a non-integer argument",
          )
      },
    )
  }
  let step = if args.length() == 3 {
    match args[2] {
      Int(value) => value
      _ =>
        raise EngineError::Internal(
          message="range was bound with a non-integer argument",
        )
    }
  } else {
    1L
  }
  let out : Array[Scalar] = []
  if step == 0L {
    return Scalar::List(out)
  }
  let mut current = start
  let mut produced = 0
  while series_continues(current, stop, step > 0L, inclusive) {
    if produced >= series_row_limit {
      raise series_too_long()
    }
    out.push(Scalar::Int(current))
    produced = produced + 1
    let next = current + step
    // A step can only overflow after 2^63 iterations, which the row cap above stops long
    // before; the check keeps a wrapped value from being pushed.
    if step > 0L && next < current {
      raise series_too_long()
    }
    if step < 0L && next > current {
      raise series_too_long()
    }
    current = next
  }
  Scalar::List(out)
}

///|
/// The sign of an interval as a whole, or an error when its fields disagree, which is what the
/// oracle reports for interval '3' month - interval '3' day.
fn interval_series_sign(value : Interval) -> Int32 raise EngineError {
  let mut positive = false
  let mut negative = false
  if value.months > 0 {
    positive = true
  } else if value.months < 0 {
    negative = true
  }
  if value.days > 0 {
    positive = true
  } else if value.days < 0 {
    negative = true
  }
  if value.micros > 0L {
    positive = true
  } else if value.micros < 0L {
    negative = true
  }
  if positive && negative {
    raise EngineError::InvalidInput(
      message="Interval with mix of negative/positive entries not supported",
    )
  }
  if positive {
    1
  } else if negative {
    -1
  } else {
    0
  }
}

///|
/// generate_series(timestamp, timestamp, interval) and its range sibling, answering the LIST
/// form typed TIMESTAMP[].
///
/// Measured on 2.0.1: generate_series includes its stop and range excludes it; a positive step
/// with start > stop, or a negative one with start < stop, answers []; a zero step answers []; a
/// NULL bound answers NULL; a mixed-sign interval is the Invalid Input "Interval with mix of
/// negative/positive entries not supported"; and an infinite bound is the Invalid Input
/// "Interval infinite bounds not supported" -- both are real rejections, which is what the
/// corpus's statement error steps ask for.
fn timestamp_series_value(
  args : Array[Scalar],
  inclusive : Bool,
) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  let start = match args[0] {
    Timestamp(value) => value
    _ =>
      raise EngineError::Internal(
        message="generate_series was bound with a non-TIMESTAMP bound",
      )
  }
  let stop = match args[1] {
    Timestamp(value) => value
    _ =>
      raise EngineError::Internal(
        message="generate_series was bound with a non-TIMESTAMP bound",
      )
  }
  let step = match args[2] {
    Interval(value) => value
    _ =>
      raise EngineError::Internal(
        message="generate_series was bound with a non-INTERVAL step",
      )
  }
  let infinite = start == temporal_infinity ||
    start == temporal_neg_infinity ||
    stop == temporal_infinity ||
    stop == temporal_neg_infinity
  if infinite {
    raise EngineError::InvalidInput(
      message="Interval infinite bounds not supported",
    )
  }
  let out : Array[Scalar] = []
  let sign = interval_series_sign(step)
  if sign == 0 {
    return Scalar::List(out)
  }
  let mut current = start
  let mut produced = 0
  while series_continues(current, stop, sign > 0, inclusive) {
    if produced >= series_row_limit {
      raise series_too_long()
    }
    out.push(Scalar::Timestamp(current))
    produced = produced + 1
    current = interval_add_to_timestamp(current, step, 1L)
  }
  Scalar::List(out)
}

///|
/// switch(value, map, default): the map's value for the key equal to value, or the default.
///
/// Measured on 2.0.1: switch(2, MAP {1: 'a', 2: 'b'}, 'c') is 'b' and the result type is the
/// map's value type (VARCHAR here). The MAP form is the only one this function accepts; DuckDB's
/// other overloads were not measured, so the binder refuses them by name.
fn switch_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[1] {
    Null => args[2]
    Map(entries) => {
      for entry in entries {
        let (key, value) = entry
        if !args[0].is_null() && compare_scalars(key, args[0]) == 0 {
          return value
        }
      }
      args[2]
    }
    _ =>
      raise EngineError::NotSupported(
        feature="scalar function: switch",
        detail="SWITCH is implemented for the MAP overload only",
      )
  }
}

///|
/// setseed(x): sets the connection's random seed and answers NULL.
///
/// Measured on 2.0.1: SELECT setseed(0.42) answers NULL (typeof is NULL) and succeeds. The
/// seeding itself is not modelled -- this engine has no random()/uuid() to seed (both are
/// refused by name) -- but the call is valid SQL whose only observable effect here is the NULL
/// it returns.
fn setseed_value(args : Array[Scalar]) -> Scalar raise EngineError {
  if args.length() != 1 {
    raise EngineError::Internal(
      message="setseed was bound with the wrong number of arguments",
    )
  }
  Scalar::Null
}

///|
/// list_aggr(list, 'sum'): the aggregate named by the constant second argument, applied to the
/// list's elements.
///
/// Only 'sum' is implemented, because only 'sum' was measured against 2.0.1: the result is
/// HUGEINT for an integer element type (measured: typeof(list_aggr([1,2,3], 'sum')) is HUGEINT
/// and the value is 6; typeof(list_aggr(NULL::INT[], 'sum')) is HUGEINT too), NULL for a NULL
/// list and for an empty one, and NULL elements are skipped. Every other aggregate name -- and
/// every non-integer element type -- is refused by name rather than approximated.
fn list_aggr_value(args : Array[Scalar]) -> Scalar raise EngineError {
  let aggregate = match args[1] {
    String(text) => text.to_lower()
    _ =>
      raise EngineError::Internal(
        message="list_aggr was bound with a non-VARCHAR aggregate name",
      )
  }
  if aggregate != "sum" {
    raise EngineError::NotSupported(
      feature="scalar function: list_aggr",
      detail="only list_aggr(list, 'sum') is implemented; '" +
        aggregate +
        "' has not been measured",
    )
  }
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let mut total = @big.BigInt::from_int64(0L)
      let mut any = false
      for value in values {
        match value {
          Null => ()
          Int(item) => {
            total = total + @big.BigInt::from_int64(item)
            any = true
          }
          HugeInt(item) => {
            total = total + item
            any = true
          }
          _ =>
            raise EngineError::NotSupported(
              feature="scalar function: list_aggr",
              detail="list_aggr(list, 'sum') is implemented for integer elements only",
            )
        }
      }
      if any {
        Scalar::HugeInt(total)
      } else {
        Scalar::Null
      }
    }
    _ =>
      raise EngineError::Internal(
        message="list_aggr was bound with a non-list argument",
      )
  }
}
