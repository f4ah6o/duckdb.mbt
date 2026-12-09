///|
/// The aggregate functions whose intermediate state this engine can expose as a value.
///
/// Why a closed set: EXPORT_STATE publishes the aggregate's ACCUMULATOR, not its result, and
/// an accumulator is only a value when it is a scalar or a fixed struct. The members here are
/// exactly those, measured on the pinned 2.0.1 oracle:
///
///   count(x)      INT64                              (a scalar)
///   sum(int/bool) INT128; SUM(decimal) the unscaled INT128
///   sum(double)   DOUBLE                             (FLOAT/UHUGEINT sum in DOUBLE too)
///   min/max(x)    the argument's own type            (a scalar)
///   avg(numeric)  STRUCT(count, value)               (value as SUM would hold it)
///   avg(interval) STRUCT(count, value INTERVAL)
///   fsum          STRUCT(value DOUBLE, err DOUBLE)
///   favg          STRUCT(count UBIGINT, value DOUBLE, err DOUBLE)
///
/// Everything else is refused by name. list, histogram, quantile_cont, approx_top_k, mode,
/// any_value, the arg_* family, bitstring_agg and the regr/statistics family keep a hash table,
/// a sort buffer or a distinct set as their state; STDDEV keeps three fields whose combine rule
/// (a merge formula over (count, mean, dsquared)) was not measured here. Publishing a guessed
/// layout for any of them would be a plausible wrong state, so the refusal names the aggregate
/// instead.
#derive(Eq, Debug)
pub(all) enum AggregateKind {
  Count
  Sum
  Avg
  Min
  Max
  Fsum
  Favg
  /// `lttb(x, y, n)`: the buffered points, in the aggregate's ORDER BY order.
  ///
  /// `n` is the target point count, which DuckDB stores as a CONSTANT PARAMETER of the state
  /// type. It lives in the kind here for the same reason: finalize needs it, and a state
  /// imported into a column of this type must be able to recover it.
  Lttb(Int64)
}

///|
/// The canonical SQL name of the aggregate, which is what to_aggregate_state takes and what a
/// "different functions" error prints.
pub fn AggregateKind::name(self : AggregateKind) -> String {
  match self {
    Count => "count"
    Sum => "sum"
    Avg => "avg"
    Min => "min"
    Max => "max"
    Fsum => "fsum"
    Favg => "favg"
    Lttb(_) => "lttb"
  }
}

///|
/// The aggregate kind a name denotes, case-insensitively; None names an aggregate this engine
/// does not expose a state for.
pub fn aggregate_kind_of_name(text : String) -> AggregateKind? {
  match text.to_lower() {
    "count" => Some(AggregateKind::Count)
    "sum" => Some(AggregateKind::Sum)
    "avg" => Some(AggregateKind::Avg)
    "min" => Some(AggregateKind::Min)
    "max" => Some(AggregateKind::Max)
    "fsum" | "kahan_sum" | "sumkahan" => Some(AggregateKind::Fsum)
    "favg" => Some(AggregateKind::Favg)
    _ => None
  }
}

///|
/// The state kind of a parsed aggregate, or None when its state is not a value this engine can
/// publish. None is the EXPORT_STATE refusal: DuckDB itself reports
/// "does not have a state type callback defined" for sum(BIGNUM), which is the same shape of
/// absence.
pub fn aggregate_kind_of_func(func : AggFunc) -> AggregateKind? {
  match func {
    AggFunc::Count => Some(AggregateKind::Count)
    AggFunc::Sum => Some(AggregateKind::Sum)
    AggFunc::Avg => Some(AggregateKind::Avg)
    AggFunc::Min => Some(AggregateKind::Min)
    AggFunc::Max => Some(AggregateKind::Max)
    AggFunc::Fsum => Some(AggregateKind::Fsum)
    AggFunc::Favg => Some(AggregateKind::Favg)
    // lttb's state is the buffered point list, and n is the constant parameter DuckDB keeps
    // in the state TYPE, so it is carried in the kind.
    AggFunc::Lttb(n) => Some(AggregateKind::Lttb(n))
    _ => None
  }
}

///|
/// The AGGREGATE_STATE logical type for one aggregate's state.
///
/// It carries the kind and BOTH types, because finalize is decided statically: its result type
/// is result, while the state's storage is described by arg (a DECIMAL sum keeps the unscaled
/// integer and the scale separately, and an INTERVAL average keeps months/days/micros).
pub fn aggregate_state_type(
  kind : AggregateKind,
  arg : LogicalType,
  result : LogicalType,
) -> LogicalType {
  AggregateState(kind~, arg~, result~)
}

///|
/// The state's field names, in the order DuckDB's own state struct declares them.
pub fn AggregateKind::field_names(self : AggregateKind) -> Array[String] {
  match self {
    Count => ["count"]
    Sum => ["value"]
    Avg => ["count", "value"]
    Min | Max => ["value"]
    Fsum => ["value", "err"]
    Favg => ["count", "value", "err"]
    // One field, so the state renders as its value (the oracle renders lttb's state as a
    // bare list) and a single-field state IS the buffered list.
    Lttb(_) => ["points"]
  }
}

///|
/// A state value, carrying its kind and accumulator fields.
///
/// The kind travels in the VALUE as well as in the type because a state can be handled where no
/// type is available (a list element, a boxed cell); rendering and finalize then still know what
/// they are looking at.
pub fn aggregate_state_value(
  kind : AggregateKind,
  fields : Array[(String, Scalar)],
) -> Scalar {
  Scalar::AggregateState(kind~, fields~)
}

///|
/// Render a state the way DuckDB 2.0.1 renders one.
///
/// Measured: a state that is a single value prints that value BARE (sum prints 6, min prints 1),
/// while a multi-field state prints as a STRUCT with the field names in single quotes (avg prints
/// {'count': 3, 'value': 6}, fsum prints {'value': 9007199254740992.0, 'err': -1.0}). The field
/// VALUES use the nested rendering rule (a DOUBLE prints 4.0, a DECIMAL's unscaled integer
/// prints 40), which is why this reuses the struct/list machinery rather than the top-level
/// canonical string.
fn aggregate_state_text(fields : Array[(String, Scalar)]) -> String {
  if fields.length() == 1 {
    let (_, value) = fields[0]
    return list_element_string(value)
  }
  let parts : Array[String] = []
  for field in fields {
    let (name, value) = field
    parts.push(struct_key_text(name) + ": " + list_element_string(value))
  }
  "{" + parts.join(", ") + "}"
}

///|
/// The accumulator a SUM or AVG keeps over a group's non-NULL values in DuckDB's layout: an
/// exact INTEGER sum, or a DOUBLE sum for the floating types. The logical type decides which,
/// not the values that happen to arrive, so an empty DOUBLE group still has a DOUBLE zero.
///
/// Returns (integral, int_total, float_total).
fn accumulate_sum(
  column : Column,
  rows : Array[Int32],
) -> (Bool, @big.BigInt, Double) raise EngineError {
  let mut integral = true
  let mut int_total = @big.BigInt::from_int64(0L)
  let mut float_total = 0.0
  match column.logical_type {
    // DECIMAL sums the UNSCALED integers exactly; the scale is applied by finalize.
    Decimal(_, _) => {
      for row in rows {
        match column.value_at(row) {
          Decimal(unscaled, _) => int_total = int_total.add(unscaled)
          Null => ()
          _ =>
            raise EngineError::Internal(
              message="an aggregate state read a value that is not a decimal",
            )
        }
      }
      return (true, int_total, 0.0)
    }
    // DuckDB has no state callback for SUM over BIGNUM (measured: 'Aggregate function "sum"
    // does not have a state type callback defined - cannot convert to its state'). The plain
    // sum is implemented here, but its state is not a value, so it is refused by name rather
    // than invented.
    Bignum =>
      raise EngineError::NotSupported(
        feature="EXPORT_STATE over sum(BIGNUM)",
        detail="DuckDB has no state callback for a BIGNUM sum, so there is no state value to publish; the plain sum stays implemented",
      )
    _ => ()
  }
  if is_temporal_type(column.logical_type) {
    raise EngineError::NotSupported(
      feature="SUM over " + column.logical_type.sql_name(),
      detail="an instant or a time of day has no additive meaning; DuckDB's calendar SUM rule is not implemented here",
    )
  }
  let hugeint_min = integer_min_value(LogicalType::HugeInt)
  let hugeint_max = integer_max_value(LogicalType::HugeInt)
  for row in rows {
    match column.value_at(row) {
      Int(value) => int_total = int_total.add(@big.BigInt::from_int64(value))
      HugeInt(value) => {
        int_total = int_total.add(value)
        if int_total.compare(hugeint_min) < 0 ||
          int_total.compare(hugeint_max) > 0 {
          raise EngineError::InvalidInput(
            message="Overflow in HUGEINT addition",
          )
        }
      }
      Bool(value) =>
        int_total = int_total.add(
          @big.BigInt::from_int64(if value { 1L } else { 0L }),
        )
      // FLOAT, DOUBLE and UHUGEINT keep a DOUBLE accumulator: typeof(sum(FLOAT)) is DOUBLE and
      // typeof(sum(UHUGEINT)) is DOUBLE, exactly as the plain aggregate reports.
      Float(value) => {
        integral = false
        float_total = float_total + value.to_double()
      }
      Double(value) => {
        integral = false
        float_total = float_total + value
      }
      UHugeInt(value) => {
        integral = false
        float_total = float_total + value.to_double()
      }
      Null => ()
      _ =>
        raise EngineError::NotSupported(
          feature="SUM over non-numeric values",
          detail="only integer, double and decimal sums have a state value here",
        )
    }
  }
  (integral, int_total, float_total)
}

///|
/// The count of non-NULL values in a group, which is the count field of COUNT and AVG.
fn aggregate_non_null_count(column : Column, rows : Array[Int32]) -> Int64 {
  let mut count = 0L
  for row in rows {
    if column.validity.is_valid(row) {
      count = count + 1L
    }
  }
  count
}

///|
/// The interval accumulator: DuckDB keeps months, days and microseconds independently, and so
/// does its AVG state. Returns (months, days, micros, count).
fn accumulate_interval_sum(
  column : Column,
  rows : Array[Int32],
) -> (Int64, Int64, Int64, Int64) raise EngineError {
  let mut months : Int64 = 0L
  let mut days : Int64 = 0L
  let mut micros : Int64 = 0L
  let mut count : Int64 = 0L
  for row in rows {
    match column.value_at(row) {
      Interval(value) => {
        months = interval_sum_field(months, value.months.to_int64(), "month")
        days = interval_sum_field(days, value.days.to_int64(), "day")
        micros = interval_sum_field(micros, value.micros, "microsecond")
        count = count + 1L
      }
      Null => ()
      _ =>
        raise EngineError::Internal(
          message="AVG over INTERVAL read a value that is not an interval",
        )
    }
  }
  (months, days, micros, count)
}

///|
/// The state a group's rows produce for one aggregate, as a value.
///
/// This is the exporter's accumulator. It is NOT a second implementation of the answer: every
/// field is what the plain aggregate's own code computes before its final step, and
/// finalize_aggregate_state applies that step.
fn aggregate_state_of_group(
  func : AggFunc,
  argument : Column?,
  key : Column?,
  rows : Array[Int32],
  size : Int32,
  order : GroupOrder?,
) -> Scalar raise EngineError {
  let kind = match aggregate_kind_of_func(func) {
    Some(kind) => kind
    None =>
      raise EngineError::NotSupported(
        feature="EXPORT_STATE over " + aggregate_sql_name(func),
        detail="this aggregate's state is a hash table, a sort buffer or a set of distinct values rather than a value this engine can publish; the aggregates with a measured state value are count, sum, min, max, avg, fsum and favg",
      )
  }
  match kind {
    Count => {
      let count = match argument {
        None => size.to_int64()
        Some(column) => aggregate_non_null_count(column, rows)
      }
      aggregate_state_value(Count, [("count", Scalar::Int(count))])
    }
    Sum => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let (integral, int_total, float_total) = accumulate_sum(column, ordered)
      let any = aggregate_non_null_count(column, ordered) > 0L
      // SUM over no rows, or over only NULLs, is NULL rather than a zero state.
      if !any {
        return Scalar::Null
      }
      let value = if integral {
        Scalar::HugeInt(int_total)
      } else {
        Scalar::Double(float_total)
      }
      aggregate_state_value(Sum, [("value", value)])
    }
    Min | Max => {
      let column = argument.unwrap()
      let want_min = kind == AggregateKind::Min
      let mut best = Scalar::Null
      for row in rows {
        let value = column.value_at(row)
        if value.is_null() {
          continue
        }
        if best.is_null() {
          best = value
        } else {
          let ordering = compare_scalars(value, best) catch {
            _ =>
              raise EngineError::NotSupported(
                feature="EXPORT_STATE over MIN/MAX of this type",
                detail="the values do not have an order this engine can compare",
              )
          }
          if (want_min && ordering < 0) || (!want_min && ordering > 0) {
            best = value
          }
        }
      }
      if best.is_null() {
        Scalar::Null
      } else {
        aggregate_state_value(kind, [("value", best)])
      }
    }
    Avg => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      match column.logical_type {
        Interval => {
          let (months, days, micros, count) = accumulate_interval_sum(
            column, ordered,
          )
          let value = Scalar::Interval({
            months: months.to_int(),
            days: days.to_int(),
            micros,
          })
          aggregate_state_value(Avg, [
            ("count", Scalar::Int(count)),
            ("value", value),
          ])
        }
        // avg(TIMETZ): the state's value is the UTC microsecond total (measured: the state of
        // TIMETZ '12:34:56+02' is {'count': 1, 'value': 38096000000}, i.e. 10:34:56 in UTC),
        // and finalize renders it at the engine's fixed +00 offset.
        TimeTz => {
          let count = aggregate_non_null_count(column, ordered)
          let mut total = @big.BigInt::from_int64(0L)
          for row in ordered {
            match column.value_at(row) {
              Temporal(kind=TimeTzMicros, value~, ..) =>
                total = total.add(@big.BigInt::from_int64(value))
              Null => ()
              _ =>
                raise EngineError::Internal(
                  message="an average state read a value that is not a time with time zone",
                )
            }
          }
          aggregate_state_value(Avg, [
            ("count", Scalar::Int(count)),
            ("value", Scalar::HugeInt(total)),
          ])
        }
        // avg(TIMESTAMP): the accumulator is the microsecond total, as SUM would hold it (DuckDB
        // renders the state as {'count': n, 'value': <micros>}).
        Timestamp => {
          let count = aggregate_non_null_count(column, ordered)
          let mut total = @big.BigInt::from_int64(0L)
          for row in ordered {
            match column.value_at(row) {
              Timestamp(micros) =>
                total = total.add(@big.BigInt::from_int64(micros))
              Null => ()
              _ =>
                raise EngineError::Internal(
                  message="an average state read a value that is not a timestamp",
                )
            }
          }
          aggregate_state_value(Avg, [
            ("count", Scalar::Int(count)),
            ("value", Scalar::HugeInt(total)),
          ])
        }
        _ => {
          let count = aggregate_non_null_count(column, ordered)
          let (integral, int_total, float_total) = accumulate_sum(
            column, ordered,
          )
          // The VALUE is what SUM would hold for this argument type, which is why an empty
          // group answers {'count': 0, 'value': 0} for integers and 0.0 for doubles.
          let value = match column.logical_type {
            Float | Double | UHugeInt => Scalar::Double(float_total)
            _ =>
              if integral {
                Scalar::HugeInt(int_total)
              } else {
                Scalar::Double(float_total)
              }
          }
          aggregate_state_value(Avg, [
            ("count", Scalar::Int(count)),
            ("value", value),
          ])
        }
      }
    }
    Fsum | Favg => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let mut sum = 0.0
      let mut compensation = 0.0
      let mut count = 0L
      for row in ordered {
        match numeric_to_double(column.value_at(row)) {
          Some(input) => {
            count = count + 1L
            let total = sum + input
            if sum.abs() >= input.abs() {
              compensation = compensation + (sum - total + input)
            } else {
              compensation = compensation + (input - total + sum)
            }
            sum = total
          }
          None => ()
        }
      }
      // DuckDB's fsum state field is the NEGATED compensation: its finalize answers
      // value - err, and the pinned oracle prints {'value': 9007199254740992.0, 'err': -1.0}
      // for (9007199254740992, 1), where this accumulator's sum is the same number and its
      // compensation is +1.
      let err = -compensation
      if kind == AggregateKind::Fsum {
        // Measured: an fsum over no non-NULL row is the NULL state, while favg keeps a zero
        // struct. The asymmetry is the oracle's, not this engine's.
        if count == 0L {
          Scalar::Null
        } else {
          aggregate_state_value(Fsum, [
            ("value", Scalar::Double(sum)),
            ("err", Scalar::Double(err)),
          ])
        }
      } else {
        aggregate_state_value(Favg, [
          ("count", Scalar::Int(count)),
          ("value", Scalar::Double(sum)),
          ("err", Scalar::Double(err)),
        ])
      }
    }
    // The state IS the buffered point list: the update path appends one STRUCT(x, y) per
    // non-NULL point, and finalize applies the same selection the direct call uses. DuckDB's
    // exporter keeps this list, so a state can be stored and finalized later.
    Lttb(n) => {
      let _ = n
      let x_column = match argument {
        Some(column) => column
        None =>
          raise EngineError::Internal(
            message="lttb exported a state without its x column",
          )
      }
      let y_column = match key {
        Some(column) => column
        None =>
          raise EngineError::Internal(
            message="lttb exported a state without its y column",
          )
      }
      let ordered = ordered_group_rows(rows, order)
      let points : Array[Scalar] = []
      for row in ordered {
        let x = x_column.value_at(row)
        let y = y_column.value_at(row)
        if !x.is_null() && !y.is_null() {
          points.push(Scalar::Struct([("x", x), ("y", y)]))
        }
      }
      if points.is_empty() {
        // An empty group's state is NULL, like list()'s: the oracle's export of a group with
        // no point prints NULL and finalizing it stays NULL.
        Scalar::Null
      } else {
        aggregate_state_value(kind, [("points", Scalar::List(points))])
      }
    }
  }
}

///|
/// One field of a state by position, or SQL NULL when the field is absent (which is what
/// DuckDB's struct cast does for a missing field).
fn aggregate_field(fields : Array[(String, Scalar)], index : Int32) -> Scalar {
  if index < fields.length() {
    let (_, value) = fields[index]
    value
  } else {
    Scalar::Null
  }
}

///|
/// A state's fields, or an internal error when the value is not a state. The binder has already
/// checked the type, so reaching the error means an invariant was broken, not a user mistake.
fn aggregate_state_fields_of(
  state : Scalar,
) -> Array[(String, Scalar)] raise EngineError {
  match state {
    AggregateState(fields~, ..) => fields
    _ =>
      raise EngineError::Internal(
        message="an aggregate-state call received a value that is not a state",
      )
  }
}

///|
/// The accumulator type a state's VALUE field is stored in.
///
/// Measured on 2.0.1 through the state type `to_aggregate_state` reports: a SUM over any integer
/// or BOOLEAN column is INT128, over DECIMAL the unscaled INT128, over FLOAT/DOUBLE/UHUGEINT a
/// DOUBLE, and an AVG keeps whatever its SUM would (INTERVAL for an interval average).
fn aggregate_state_accum_type(
  arg : LogicalType,
) -> LogicalType raise EngineError {
  match arg {
    // An untyped NULL argument keeps the integer accumulator, which is what DuckDB's default
    // average state is.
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
    | Boolean
    | Decimal(_, _) => HugeInt
    Float | Double | UHugeInt => Double
    Interval => Interval
    other =>
      raise EngineError::NotSupported(
        feature="aggregate state over " + other.sql_name(),
        detail="this engine exposes a state only for the numeric, BOOLEAN and INTERVAL argument types whose accumulator it models",
      )
  }
}

///|
/// finalize(state): the value the aggregate would have answered, computed from its state.
fn finalize_aggregate_state(
  state : Scalar,
  kind : AggregateKind,
  arg : LogicalType,
) -> Scalar raise EngineError {
  if state is Null {
    return Scalar::Null
  }
  let fields = aggregate_state_fields_of(state)
  match kind {
    Count => aggregate_field(fields, 0)
    Min | Max => aggregate_field(fields, 0)
    Sum => {
      let value = aggregate_field(fields, 0)
      match arg {
        // A DECIMAL sum's state is the UNSCALED integer; finalize applies the scale and the
        // 38-digit range DuckDB checks (the result type is DECIMAL(38,s)).
        Decimal(_, scale) => {
          let unscaled = match value {
            HugeInt(v) => v
            _ =>
              raise EngineError::Internal(
                message="a decimal sum state did not hold an integer",
              )
          }
          if decimal_digit_count(unscaled) > 38 {
            raise EngineError::InvalidInput(
              message="Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(38)",
            )
          }
          Scalar::Decimal(unscaled, scale)
        }
        _ => value
      }
    }
    Avg => {
      let count = match aggregate_field(fields, 0) {
        Int(n) => n
        _ =>
          raise EngineError::Internal(
            message="an average state had no integer count",
          )
      }
      if count == 0L {
        return Scalar::Null
      }
      let value = aggregate_field(fields, 1)
      match (arg, value) {
        (Interval, Interval(interval)) => {
          let averaged = interval_average_of_sums(
            interval.months.to_int64(),
            interval.days.to_int64(),
            interval.micros,
            count,
          )
          Scalar::Interval(averaged)
        }
        (Decimal(_, scale), HugeInt(unscaled)) =>
          Scalar::Double(
            unscaled.to_double() / count.to_double() / pow10_double(scale),
          )
        (
          TinyInt
          | UTinyInt
          | SmallInt
          | USmallInt
          | Integer
          | UInteger
          | BigInt
          | UBigInt
          | HugeInt
          | Boolean,
          HugeInt(unscaled),
        ) => Scalar::Double(unscaled.to_double() / count.to_double())
        (Float | Double | UHugeInt | Decimal(_, _), Double(total)) =>
          Scalar::Double(total / count.to_double())
        // avg(TIMESTAMP): the microsecond total over the count, truncated toward zero (measured
        // on 2.0.1: a sum of -1 micro over 2 rows is 0, i.e. 1970-01-01 00:00:00, not the floor).
        (Timestamp, HugeInt(total)) =>
          Scalar::Timestamp(
            total.div(@big.BigInt::from_int64(count)).to_int64(),
          )
        (TimeTz, HugeInt(total)) =>
          Scalar::Temporal(
            kind=TimeTzMicros,
            value=total.div(@big.BigInt::from_int64(count)).to_int64(),
            offset=0,
          )
        _ =>
          raise EngineError::NotSupported(
            feature="finalize of an average state over " + arg.sql_name(),
            detail="the average's accumulator for this argument type is not implemented",
          )
      }
    }
    Fsum => {
      let value = match aggregate_field(fields, 0) {
        Double(v) => v
        _ => raise EngineError::Internal(message="an fsum state had no value")
      }
      let err = match aggregate_field(fields, 1) {
        Double(v) => v
        Null => 0.0
        _ => raise EngineError::Internal(message="an fsum state had no error")
      }
      // Measured on 2.0.1: finalize is value - err, and an infinite running sum is answered
      // as that infinity rather than as infinity minus a NaN compensation.
      Scalar::Double(if value.is_inf() { value } else { value - err })
    }
    Favg => {
      let count = match aggregate_field(fields, 0) {
        Int(n) => n
        _ => raise EngineError::Internal(message="an favg state had no count")
      }
      let value = match aggregate_field(fields, 1) {
        Double(v) => v
        _ => raise EngineError::Internal(message="an favg state had no value")
      }
      let err = match aggregate_field(fields, 2) {
        Double(v) => v
        Null => 0.0
        _ => raise EngineError::Internal(message="an favg state had no error")
      }
      if count == 0L {
        Scalar::Null
      } else {
        let total = if value.is_inf() { value } else { value - err }
        Scalar::Double(total / count.to_double())
      }
    }
    // finalize applies exactly the selection a direct call applies, so an exported state and
    // the plain aggregate cannot disagree (the corpus's own round-trip step pins that).
    Lttb(n) => {
      let points = match aggregate_field(fields, 0) {
        List(values) => values
        Null => return Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="an lttb state did not hold a point list",
          )
      }
      lttb_select(points, n)
    }
  }
}

///|
/// DuckDB's fieldwise INTERVAL average over already-summed fields, in 128-bit arithmetic.
///
/// The rule is the one `avg_interval` documents (derived from and verified against 2.0.1): the
/// month remainder becomes 30 days, the day remainder becomes microseconds, and the micros field
/// keeps DuckDB's own quirk of adding `micros % count` instead of dividing it. The CARRY products
/// are computed in unbounded integers because count is a 64-bit row count: with a count of
/// 200000000 and a day remainder of 200000000 the product overflows Int64, and DuckDB 2.0.1
/// answers the exact average there instead of overflowing -- that is precisely the corpus case
/// avg_interval_large_count.test pins.
fn interval_average_of_sums(
  months : Int64,
  days : Int64,
  micros : Int64,
  count : Int64,
) -> Interval raise EngineError {
  let divisor = @big.BigInt::from_int64(count)
  let months_out = months / count
  let months_remainder = months % count
  let carried_days = @big.BigInt::from_int64(months_remainder).mul(
    @big.BigInt::from_int64(30L),
  )
  let days_out = days / count + carried_days.div(divisor).to_int64()
  let days_remainder = @big.BigInt::from_int64(days % count)
    .add(carried_days.mod(divisor))
    .to_int64()
  let carried_micros = @big.BigInt::from_int64(days_remainder).mul(
    @big.BigInt::from_int64(86400000000L),
  )
  let micros_out_big = carried_micros
    .div(divisor)
    .add(@big.BigInt::from_int64(micros / count + micros % count))
  if micros_out_big.abs().bit_length() > 63 {
    raise EngineError::NotSupported(
      feature="AVG over INTERVAL",
      detail="the averaged microsecond field does not fit DuckDB's 64-bit interval field",
    )
  }
  let micros_out = micros_out_big.to_int64()
  if months_out < -2147483648L || months_out > 2147483647L {
    raise EngineError::NotSupported(
      feature="AVG over INTERVAL",
      detail="the averaged month field does not fit DuckDB's 32-bit interval field",
    )
  }
  if days_out < -2147483648L || days_out > 2147483647L {
    raise EngineError::NotSupported(
      feature="AVG over INTERVAL",
      detail="the averaged day field does not fit DuckDB's 32-bit interval field",
    )
  }
  { months: months_out.to_int(), days: days_out.to_int(), micros: micros_out, }
}

///|
/// Add two intervals field by field, refusing rather than wrapping a field that does not fit.
fn interval_state_add(
  left : Interval,
  right : Interval,
) -> Interval raise EngineError {
  let months = interval_sum_field(
    left.months.to_int64(),
    right.months.to_int64(),
    "month",
  )
  let days = interval_sum_field(
    left.days.to_int64(),
    right.days.to_int64(),
    "day",
  )
  let micros = interval_sum_field(left.micros, right.micros, "microsecond")
  {
    months: interval_field_to_int32(months, "month"),
    days: interval_field_to_int32(days, "day"),
    micros,
  }
}

///|
fn interval_field_to_int32(
  value : Int64,
  field : String,
) -> Int32 raise EngineError {
  if value < -2147483648L || value > 2147483647L {
    raise EngineError::NotSupported(
      feature="combine of aggregate states over INTERVAL",
      detail="the combined " +
        field +
        " field does not fit DuckDB's 32-bit interval field",
    )
  }
  value.to_int()
}

///|
/// Multiply an interval's fields by a multiplicity, refusing rather than wrapping.
fn interval_state_scale(
  interval : Interval,
  multiplicities : Int64,
) -> Interval raise EngineError {
  let months = interval_product(
    interval.months.to_int64(),
    multiplicities,
    "month field",
  )
  let days = interval_product(
    interval.days.to_int64(),
    multiplicities,
    "day field",
  )
  let micros = interval_product(
    interval.micros,
    multiplicities,
    "microsecond field",
  )
  {
    months: interval_field_to_int32(months, "month"),
    days: interval_field_to_int32(days, "day"),
    micros,
  }
}

///|
/// Add two accumulator values of the same storage kind.
fn accumulator_add(left : Scalar, right : Scalar) -> Scalar raise EngineError {
  match (left, right) {
    (HugeInt(a), HugeInt(b)) => Scalar::HugeInt(a.add(b))
    (Double(a), Double(b)) => Scalar::Double(a + b)
    (Interval(a), Interval(b)) => Scalar::Interval(interval_state_add(a, b))
    _ =>
      raise EngineError::Internal(
        message="two aggregate states with different accumulators were combined",
      )
  }
}

///|
/// Multiply an accumulator value by a multiplicity.
fn accumulator_scale(
  value : Scalar,
  multiplicities : Int64,
) -> Scalar raise EngineError {
  match value {
    HugeInt(a) =>
      Scalar::HugeInt(a.mul(@big.BigInt::from_int64(multiplicities)))
    Double(a) => Scalar::Double(a * multiplicities.to_double())
    Interval(a) => Scalar::Interval(interval_state_scale(a, multiplicities))
    _ =>
      raise EngineError::Internal(
        message="an aggregate state's accumulator could not be scaled",
      )
  }
}

///|
/// The compensated-sum merge DuckDB uses when two fsum/favg states are combined.
///
/// Its state stores value and err with the invariant `value - err = the exact sum`. Merging two
/// states therefore needs the ROUNDING ERROR of the value addition, which is the 2Sum error term:
/// new_value = value_a + value_b and new_err = err_a + err_b - e, where e is the exact
/// (value_a + value_b) - (value_a + value_b as doubled). Measured on 2.0.1: combining the state
/// of (9007199254740992) with the state of (1) gives {value: 9007199254740992.0, err: -1.0}, which
/// is exactly this formula and NOT a plain field-wise addition (whose err would be 0).
fn kahan_merge(
  left_value : Double,
  left_err : Double,
  right_value : Double,
  right_err : Double,
) -> (Double, Double) {
  let total = left_value + right_value
  let partial = total - left_value
  let rounding = left_value - (total - partial) + (right_value - partial)
  (total, left_err + right_err - rounding)
}

///|
/// combine(left, right): one state covering both inputs.
fn combine_aggregate_state(
  left : Scalar,
  right : Scalar,
) -> Scalar raise EngineError {
  if left is Null {
    return right
  }
  if right is Null {
    return left
  }
  let left_kind = match left {
    AggregateState(kind~, ..) => kind
    _ =>
      raise EngineError::Internal(
        message="combine received a value that is not an aggregate state",
      )
  }
  let right_kind = match right {
    AggregateState(kind~, ..) => kind
    _ =>
      raise EngineError::Internal(
        message="combine received a value that is not an aggregate state",
      )
  }
  if left_kind != right_kind {
    raise EngineError::Binder(
      message="Cannot COMBINE aggregate states from different functions, " +
        left_kind.name() +
        " <> " +
        right_kind.name(),
    )
  }
  let lf = aggregate_state_fields_of(left)
  let rf = aggregate_state_fields_of(right)
  let merged : Array[(String, Scalar)] = []
  match left_kind {
    Count =>
      merged.push(
        (
          "count",
          Scalar::Int(aggregate_count_field(lf) + aggregate_count_field(rf)),
        ),
      )
    Sum =>
      merged.push(
        (
          "value",
          accumulator_add(aggregate_field(lf, 0), aggregate_field(rf, 0)),
        ),
      )
    Min | Max => {
      let a = aggregate_field(lf, 0)
      let b = aggregate_field(rf, 0)
      let ordering = compare_scalars(a, b) catch {
        _ =>
          raise EngineError::NotSupported(
            feature="combine of MIN/MAX states over this type",
            detail="the state values do not have an order this engine can compare",
          )
      }
      let chosen = if left_kind == AggregateKind::Min {
        if ordering <= 0 {
          a
        } else {
          b
        }
      } else if ordering >= 0 {
        a
      } else {
        b
      }
      merged.push(("value", chosen))
    }
    Avg => {
      merged.push(
        (
          "count",
          Scalar::Int(aggregate_count_field(lf) + aggregate_count_field(rf)),
        ),
      )
      merged.push(
        (
          "value",
          accumulator_add(aggregate_field(lf, 1), aggregate_field(rf, 1)),
        ),
      )
    }
    Fsum => {
      let (value, err) = kahan_merge(
        aggregate_double_field(lf, 0),
        aggregate_double_field(lf, 1),
        aggregate_double_field(rf, 0),
        aggregate_double_field(rf, 1),
      )
      merged.push(("value", Scalar::Double(value)))
      merged.push(("err", Scalar::Double(err)))
    }
    Favg => {
      let (value, err) = kahan_merge(
        aggregate_double_field(lf, 1),
        aggregate_double_field(lf, 2),
        aggregate_double_field(rf, 1),
        aggregate_double_field(rf, 2),
      )
      merged.push(
        (
          "count",
          Scalar::Int(aggregate_count_field(lf) + aggregate_count_field(rf)),
        ),
      )
      merged.push(("value", Scalar::Double(value)))
      merged.push(("err", Scalar::Double(err)))
    }
    // An lttb state is a point BUFFER, and DuckDB's list state combines by concatenating: the
    // left buffer's points keep their order and the right buffer's follow. finalize then runs
    // the same selection over the merged buffer, which is what makes combine(state, state)
    // agree with running the aggregate over both row sets in that order.
    Lttb(_) => {
      let points : Array[Scalar] = []
      for side in [lf, rf] {
        match aggregate_field(side, 0) {
          List(values) =>
            for point in values {
              points.push(point)
            }
          Null => ()
          _ =>
            raise EngineError::Internal(
              message="an lttb combine received a state without a point list",
            )
        }
      }
      merged.push(("points", Scalar::List(points)))
    }
  }
  aggregate_state_value(left_kind, merged)
}

///|
fn aggregate_count_field(
  fields : Array[(String, Scalar)],
) -> Int64 raise EngineError {
  match aggregate_field(fields, 0) {
    Int(value) => value
    _ =>
      raise EngineError::Internal(
        message="a state count field was not an integer",
      )
  }
}

///|
fn aggregate_double_field(
  fields : Array[(String, Scalar)],
  index : Int32,
) -> Double raise EngineError {
  match aggregate_field(fields, index) {
    Double(value) => value
    Null => 0.0
    _ => raise EngineError::Internal(message="a state field was not a double")
  }
}

///|
/// combine_aggr's per-row step: the state repeated `multiplicities` times.
///
/// Measured on 2.0.1: count multiplies its count, sum multiplies its value, avg multiplies BOTH
/// its count and its value (which is why the average is preserved), min/max are unchanged, and
/// fsum/favg multiply their value and err. A multiplicity of 0, and a NULL state, both answer the
/// NULL state; a negative multiplicity is DuckDB's Invalid Input error.
fn scale_aggregate_state(
  state : Scalar,
  multiplicities : Int64,
) -> Scalar raise EngineError {
  if state is Null {
    return Scalar::Null
  }
  if multiplicities < 0L {
    raise EngineError::InvalidInput(
      message="combine_aggr multiplicity must be non-negative",
    )
  }
  if multiplicities == 0L {
    return Scalar::Null
  }
  let kind = match state {
    AggregateState(kind~, ..) => kind
    _ =>
      raise EngineError::Internal(
        message="combine_aggr received a value that is not an aggregate state",
      )
  }
  let fields = aggregate_state_fields_of(state)
  let scaled : Array[(String, Scalar)] = []
  match kind {
    Count =>
      scaled.push(
        ("count", Scalar::Int(aggregate_count_field(fields) * multiplicities)),
      )
    Sum =>
      scaled.push(
        ("value", accumulator_scale(aggregate_field(fields, 0), multiplicities)),
      )
    Min | Max => scaled.push(("value", aggregate_field(fields, 0)))
    Avg => {
      scaled.push(
        ("count", Scalar::Int(aggregate_count_field(fields) * multiplicities)),
      )
      scaled.push(
        ("value", accumulator_scale(aggregate_field(fields, 1), multiplicities)),
      )
    }
    Fsum => {
      scaled.push(
        (
          "value",
          Scalar::Double(
            aggregate_double_field(fields, 0) * multiplicities.to_double(),
          ),
        ),
      )
      scaled.push(
        (
          "err",
          Scalar::Double(
            aggregate_double_field(fields, 1) * multiplicities.to_double(),
          ),
        ),
      )
    }
    Favg => {
      scaled.push(
        ("count", Scalar::Int(aggregate_count_field(fields) * multiplicities)),
      )
      scaled.push(
        (
          "value",
          Scalar::Double(
            aggregate_double_field(fields, 1) * multiplicities.to_double(),
          ),
        ),
      )
      scaled.push(
        (
          "err",
          Scalar::Double(
            aggregate_double_field(fields, 2) * multiplicities.to_double(),
          ),
        ),
      )
    }
    // A multiplicity is DuckDB's way of saying "this group's rows happened m times". For a
    // buffered point list that would mean duplicating points, which changes which points the
    // selection ranks equally; the oracle's own combine path is not measured here, so the
    // form is refused by name rather than invented.
    Lttb(_) =>
      raise EngineError::NotSupported(
        feature="combine_aggr over lttb",
        detail="an lttb state is the buffered point list; a multiplicity would have to duplicate points, and that changes the triangle areas rather than scaling an accumulator",
      )
  }
  aggregate_state_value(kind, scaled)
}

///|
/// A one-field state built from a DATA value: the value cast to the accumulator type, or SQL
/// NULL when the data is NULL.
fn cast_state_data(
  data : Scalar,
  data_type : LogicalType,
  target : LogicalType,
) -> Scalar raise EngineError {
  if data.is_null() {
    return Scalar::Null
  }
  cast_scalar(data, data_type, target)
}

///|
/// One field of a state-shaped DATA argument: the value and the logical type the cast starts
/// from. A struct's field types come from the struct's own type; a missing field has no type and
/// is SQL NULL, exactly as DuckDB's struct cast fills it.
fn data_field(
  data : Scalar,
  data_type : LogicalType,
  index : Int32,
) -> (Scalar, LogicalType) raise EngineError {
  match data {
    Struct(fields) => {
      let value = if index < fields.length() {
        let (_, inner) = fields[index]
        inner
      } else {
        Scalar::Null
      }
      let type_ = match data_type {
        Struct(types) =>
          if index < types.length() {
            types[index].type_
          } else {
            LogicalType::Null
          }
        _ => LogicalType::Null
      }
      (value, type_)
    }
    Null => (Scalar::Null, LogicalType::Null)
    _ =>
      raise EngineError::Conversion(
        message="Unimplemented type for cast (" +
          data_type.sql_name() +
          " -> the aggregate's state type)",
      )
  }
}

///|
/// One state field from DATA, cast to the accumulator type. A NULL stays NULL (DuckDB's struct
/// cast fills an absent field with NULL rather than zero).
fn data_field_as(
  data : Scalar,
  data_type : LogicalType,
  index : Int32,
  target : LogicalType,
) -> Scalar raise EngineError {
  let (value, from) = data_field(data, data_type, index)
  if value.is_null() {
    return Scalar::Null
  }
  cast_scalar(value, from, target)
}

///|
/// to_aggregate_state(data, name, signature): build a state value from DATA, which DuckDB casts
/// to the aggregate's own state type.
///
/// Measured on 2.0.1: for a one-field state (sum, count, min, max) DATA is the field itself, so
/// `to_aggregate_state(999..., 'sum', ['DECIMAL(38,2)'])` produces the unscaled integer that
/// finalize then scales; for a multi-field state DATA must be a STRUCT with the state's fields
/// (count/value for avg, value/err for fsum, count/value/err for favg), matched positionally.
fn aggregate_state_from_data(
  data : Scalar,
  data_type : LogicalType,
  kind : AggregateKind,
  arg : LogicalType,
) -> Scalar raise EngineError {
  let fields : Array[(String, Scalar)] = []
  let accum = aggregate_state_accum_type(arg)
  match kind {
    // A one-field state IS its value, so the DATA is that value (`to_aggregate_state(5, 'sum',
    // ['INTEGER'])` passes the integer itself); a multi-field state takes a STRUCT with the
    // state's fields.
    Count =>
      fields.push(
        ("count", cast_state_data(data, data_type, LogicalType::BigInt)),
      )
    Sum => fields.push(("value", cast_state_data(data, data_type, accum)))
    Min | Max => fields.push(("value", cast_state_data(data, data_type, arg)))
    Avg => {
      fields.push(
        ("count", data_field_as(data, data_type, 0, LogicalType::BigInt)),
      )
      fields.push(("value", data_field_as(data, data_type, 1, accum)))
    }
    Fsum => {
      fields.push(
        ("value", data_field_as(data, data_type, 0, LogicalType::Double)),
      )
      fields.push(
        ("err", data_field_as(data, data_type, 1, LogicalType::Double)),
      )
    }
    Favg => {
      fields.push(
        ("count", data_field_as(data, data_type, 0, LogicalType::BigInt)),
      )
      fields.push(
        ("value", data_field_as(data, data_type, 1, LogicalType::Double)),
      )
      fields.push(
        ("err", data_field_as(data, data_type, 2, LogicalType::Double)),
      )
    }
    // DuckDB itself cannot re-bind lttb's exported state: the constant point count lives in
    // the state type, and `to_aggregate_state(..., 'lttb', [...])` reports "Could not re-bind
    // exported aggregate lttb". There is no data-to-state conversion to model here.
    Lttb(_) =>
      raise EngineError::NotSupported(
        feature="to_aggregate_state for lttb",
        detail="DuckDB cannot re-bind an exported lttb state from a signature alone, because the constant point count is part of the state type",
      )
  }
  aggregate_state_value(kind, fields)
}

///|
/// The AggFunc an aggregate-state kind belongs to, for result-type derivation and the argument
/// check.
fn aggregate_func_of_kind(kind : AggregateKind) -> AggFunc {
  match kind {
    Count => AggFunc::Count
    Sum => AggFunc::Sum
    Avg => AggFunc::Avg
    Min => AggFunc::Min
    Max => AggFunc::Max
    Fsum => AggFunc::Fsum
    Favg => AggFunc::Favg
    Lttb(n) => AggFunc::Lttb(n)
  }
}

///|
/// Whether a state over this argument type is modelled. Refused by name rather than left to
/// fail later, so an unexecuted branch cannot hide an unimplemented state.
fn check_state_argument(
  kind : AggregateKind,
  arg_type : LogicalType,
) -> Unit raise EngineError {
  match kind {
    Count | Min | Max => ()
    Sum =>
      // DuckDB refuses this itself, with the same shape of absence:
      // 'Aggregate function "sum" does not have a state type callback defined'.
      if arg_type == Bignum {
        raise EngineError::NotSupported(
          feature="EXPORT_STATE over sum(BIGNUM)",
          detail="DuckDB has no state callback for a BIGNUM sum, so there is no state value to publish; the plain sum stays implemented",
        )
      }
    Avg =>
      match arg_type {
        // An untyped NULL argument (avg(NULL)) is DuckDB's avg over the default numeric type;
        // its state is the zero accumulator {count: 0, value: 0}.
        Null | Unknown => ()
        Interval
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
        | Float
        | Double
        | Decimal(_, _) => ()
        // avg(TIMESTAMP) is DuckDB's numeric average over the microsecond instants, and its state
        // is the same {count, value} struct with the microsecond total (measured: the state of
        // one TIMESTAMP '2000-01-01' is {'count': 1, 'value': 946684800000000}).
        Timestamp | TimeTz => ()
        other =>
          raise EngineError::NotSupported(
            feature="EXPORT_STATE over avg(" + other.sql_name() + ")",
            detail="this engine models an average state over the numeric, INTERVAL and TIMESTAMP argument types only",
          )
      }
    Fsum | Favg =>
      match arg_type {
        Null | Unknown => ()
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
        | Float
        | Double
        | Decimal(_, _) => ()
        other =>
          raise EngineError::NotSupported(
            feature="EXPORT_STATE over " +
              kind.name() +
              "(" +
              other.sql_name() +
              ")",
            detail="the compensated sum converts its input to DOUBLE; this argument type has no conversion here",
          )
      }
    // lttb's state is the buffered point list, which is a value for every x type the call has
    // an overload for. The binder has already refused every other pair before this point.
    Lttb(_) =>
      match arg_type {
        Null | Unknown => ()
        _ =>
          if !lttb_axis_type_valid(arg_type) {
            raise EngineError::NotSupported(
              feature="EXPORT_STATE over lttb(" + arg_type.sql_name() + ")",
              detail="the point buffer is modelled for the x types lttb has overloads for: FLOAT, DOUBLE and the TIMESTAMP family",
            )
          }
      }
  }
}

///|
/// Bind EXPORT_STATE: the aggregate's intermediate state as a value.
fn bind_export_state(
  schema : Schema,
  inner : Expr,
) -> BoundExpr raise EngineError {
  match inner {
    Aggregate(func~, distinct~, ..) => {
      // DuckDB's own refusal, kept word for word: a state that does not retain the distinct set
      // would silently combine rows the query excluded.
      if distinct {
        raise EngineError::NotSupported(
          feature="EXPORT_STATE with DISTINCT",
          detail="EXPORT_STATE is not supported for DISTINCT aggregates: the exported state does not retain the set of distinct values, so combining states would produce incorrect results",
        )
      }
      let kind = match aggregate_kind_of_func(func) {
        Some(kind) => kind
        None =>
          raise EngineError::NotSupported(
            feature="EXPORT_STATE over " + aggregate_sql_name(func),
            detail="this aggregate's state is a hash table, a sort buffer or a set of distinct values rather than a value this engine can publish; the aggregates with a measured state value are count, sum, min, max, avg, fsum and favg",
          )
      }
      let bound = bind_expr(schema, inner)
      match bound {
        BAggregate(_, bound_arg, _, _, _, result_type) => {
          let arg_type = match bound_arg {
            Some(argument) => argument.bound_type()
            None => LogicalType::Null
          }
          check_state_argument(kind, arg_type)
          BExportedAggregate(
            bound,
            aggregate_state_type(kind, arg_type, result_type),
          )
        }
        _ =>
          raise EngineError::Internal(
            message="an aggregate expression did not bind to an aggregate node",
          )
      }
    }
    _ =>
      raise EngineError::NotSupported(
        feature="EXPORT_STATE on a non-aggregate call",
        detail="EXPORT_STATE publishes an AGGREGATE's intermediate state; DuckDB's parser accepts the marker after any call and ignores it for a scalar, but this engine will not silently drop a marker that changes what the expression means",
      )
  }
}

///|
/// Bind finalize(state): the aggregate's answer, computed from a state value.
fn bind_finalize(
  schema : Schema,
  args : Array[Expr],
) -> BoundExpr raise EngineError {
  if args.length() != 1 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'finalize(': it takes exactly one aggregate state",
    )
  }
  let inner = bind_expr(schema, args[0])
  match inner.bound_type() {
    AggregateState(result~, ..) => BFinalize(inner, result)
    other =>
      raise EngineError::Binder(
        message="Can only finalize an AGGREGATE_STATE, not " + other.sql_name(),
      )
  }
}

///|
/// Bind combine(left, right): one state covering both.
fn bind_combine(
  schema : Schema,
  args : Array[Expr],
) -> BoundExpr raise EngineError {
  if args.length() != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'combine(': it takes exactly two aggregate states",
    )
  }
  let left = bind_expr(schema, args[0])
  let right = bind_expr(schema, args[1])
  match (left.bound_type(), right.bound_type()) {
    (AggregateState(kind=left_kind, ..), AggregateState(kind=right_kind, ..)) =>
      if left_kind != right_kind {
        raise EngineError::Binder(
          message="Cannot COMBINE aggregate states from different functions, " +
            left_kind.name() +
            " <> " +
            right_kind.name(),
        )
      } else {
        BCombine(left, right, left.bound_type())
      }
    (AggregateState(..), other) =>
      raise EngineError::Binder(
        message="Cannot COMBINE an aggregate state with " + other.sql_name(),
      )
    (other, _) =>
      raise EngineError::Binder(
        message="Can only combine an AGGREGATE_STATE, not " + other.sql_name(),
      )
  }
}

///|
/// The constant string a call argument holds, or None when it is not a literal.
fn constant_text_argument(expr : Expr) -> String? {
  match expr {
    Literal(value=String(text), ..) => Some(text)
    _ => None
  }
}

///|
/// The constant list of type names a to_aggregate_state signature is, or None when it is not
/// a literal list of strings.
fn constant_type_name_list(expr : Expr) -> Array[String]? {
  match expr {
    ListLiteral(elements~) => {
      let names : Array[String] = []
      for element in elements {
        match element {
          Literal(value=String(text), ..) => names.push(text)
          _ => return None
        }
      }
      Some(names)
    }
    _ => None
  }
}

///|
/// Bind to_aggregate_state(data, name, signature).
///
/// The aggregate's identity and its argument types are CONSTANTS (DuckDB builds the state from
/// them at bind time: a non-constant name or signature has no static result type), so both are
/// read from the written literals rather than evaluated.
fn bind_to_aggregate_state(
  schema : Schema,
  args : Array[Expr],
) -> BoundExpr raise EngineError {
  if args.length() > 3 {
    raise EngineError::NotSupported(
      feature="to_aggregate_state's constant_parameters/order_by forms",
      detail="only the (data, name, signature) form is implemented; the ordered and constant-parameter forms describe an aggregate this engine does not model",
    )
  }
  if args.length() != 3 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'to_aggregate_state(': it takes a value, an aggregate name and a list of argument types",
    )
  }
  let data = bind_expr(schema, args[0])
  let name = match constant_text_argument(args[1]) {
    Some(text) => text
    None =>
      raise EngineError::NotSupported(
        feature="to_aggregate_state with a non-constant name",
        detail="the aggregate name decides the state's type at bind time; a computed name would need a per-row type",
      )
  }
  let signature = match constant_type_name_list(args[2]) {
    Some(names) => names
    None =>
      raise EngineError::NotSupported(
        feature="to_aggregate_state with a non-constant signature",
        detail="the signature decides the state's type at bind time, so it must be a literal list of type names",
      )
  }
  let kind = match aggregate_kind_of_name(name) {
    Some(kind) => kind
    None =>
      // DuckDB splits the two: an unknown name is a Catalog error, a known aggregate without a
      // state callback is a Binder error. This engine states the second case by name.
      raise EngineError::NotSupported(
        feature="to_aggregate_state for " + name,
        detail="this engine builds a state only for the aggregates whose layout it has measured: count, sum, avg, min, max, fsum and favg",
      )
  }
  let func = aggregate_func_of_kind(kind)
  if signature.length() != 1 {
    raise EngineError::Binder(
      message="Could not re-bind exported aggregate " +
        name +
        ": this aggregate takes exactly one argument",
    )
  }
  let arg_type = parse_type_text(signature[0])
  check_aggregate_argument_type(func, arg_type)
  check_state_argument(kind, arg_type)
  let result = aggregate_result_type_from(func, Some(arg_type))
  BToAggregateState(data, aggregate_state_type(kind, arg_type, result))
}
