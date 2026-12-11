///|
/// Whether an expression contains an aggregate call.
fn contains_aggregate(expr : Expr) -> Bool {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => false
    InSubquery(..) => false
    ArraySubquery(..) => false
    // A lambda body IS part of the enclosing query's scope: DuckDB computes an aggregate inside
    // one from the enclosing GROUP (measured on 2.0.1: `list_transform([10], lambda x: sum(1) +
    // x)` over a three-row table answers [13]), so the body is walked like any other expression.
    Lambda(body~, ..) => contains_aggregate(body)
    Aggregate(..) => true
    ExportState(expr~) => contains_aggregate(expr)
    UnpackStar(..) => false
    Call(args~, named~, ..) =>
      args.iter().any(fn(a) { contains_aggregate(a) }) ||
      named
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        contains_aggregate(value)
      })
    Case(conditions~, results~, else_~) => {
      let in_else = match else_ {
        Some(value) => contains_aggregate(value)
        None => false
      }
      conditions.iter().any(fn(c) { contains_aggregate(c) }) ||
      results.iter().any(fn(r) { contains_aggregate(r) }) ||
      in_else
    }
    Unary(operand~, ..) => contains_aggregate(operand)
    Binary(left~, right~, ..) =>
      contains_aggregate(left) || contains_aggregate(right)
    Cast(expr~, ..) | TryCast(expr~, ..) => contains_aggregate(expr)
    IsNull(expr~, ..) => contains_aggregate(expr)
    IsDistinct(expr~, other~, ..) =>
      contains_aggregate(expr) || contains_aggregate(other)
    ListLiteral(elements~) =>
      elements.iter().any(fn(e) { contains_aggregate(e) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        contains_aggregate(value)
      })
    FieldAccess(expr~, ..) => contains_aggregate(expr)
    Unnest(operand~, ..) => contains_aggregate(operand)
    // A window call is not an aggregate: it does not collapse the relation into groups, and the
    // planner lifts it into its own operator before this question is asked. An aggregate inside
    // a window's argument is refused at parse time, so there is nothing to find here.
    Window(..) => false
    Literal(..) | Column(..) | SequenceCall(..) => false
  }
}

///|
/// A group under construction: its key, a representative row, and its member rows.
priv struct GroupState {
  first_row : Int32
  rows : Array[Int32]
  /// How many rows the group has. Normally `rows.length()`; a `count(*)` over a whole table
  /// knows the number without listing the indices, which is what makes it O(1).
  mut size : Int32
}

///|
/// A group's aggregate `ORDER BY`, already evaluated to whole columns.
///
/// Evaluated once per query rather than once per group, for the same reason the aggregate's
/// argument is: the key columns do not depend on the group, only the rows being ordered do.
priv struct GroupOrder {
  columns : Array[Column]
  descending : Array[Bool]
  nulls_first : Array[Bool]
}

///|
/// The frequency buckets MODE and ENTROPY share.
///
/// A bucket is one distinct NON-NULL value, keyed by the engine's canonical value text -- the
/// same equality the GROUP BY and DISTINCT paths use. That keying is the rule both aggregates
/// follow, measured on 2.0.0: every NaN is ONE bucket, `-0.0` shares 0.0's bucket, and NULL rows
/// are not counted at all (an empty or all-NULL group has `total == 0`).
///
/// `keys` keeps the buckets in first-seen order so MODE's tie report and ENTROPY's summation are
/// a function of the input rows rather than of a hash table's iteration order.
priv struct FrequencyBuckets {
  keys : Array[String]
  counts : Map[String, Int32]
  values : Map[String, Scalar]
  total : Int32
}

///|
/// Count the non-NULL values of `column` among `rows` into their frequency buckets. The counting
/// rule lives on `frequency_buckets_of_values` so the LIST-level MODE and ENTROPY
/// (`list_mode`/`list_entropy`) count one list with exactly the aggregate's equality rule.
fn frequency_buckets(column : Column, rows : Array[Int32]) -> FrequencyBuckets {
  let values : Array[Scalar] = []
  for row in rows {
    values.push(column.value_at(row))
  }
  frequency_buckets_of_values(values)
}

///|
/// Count values into their frequency buckets, keyed by the canonical text.
fn frequency_buckets_of_values(input : Array[Scalar]) -> FrequencyBuckets {
  let counts : Map[String, Int32] = Map([])
  let values : Map[String, Scalar] = Map([])
  let keys : Array[String] = []
  let mut total = 0
  for value in input {
    if value.is_null() {
      continue
    }
    let key = value.to_canonical_string()
    if !counts.contains(key) {
      keys.push(key)
      values[key] = value
    }
    let current = match counts.get(key) {
      Some(seen) => seen
      None => 0
    }
    counts[key] = current + 1
    total = total + 1
  }
  { keys, counts, values, total, }
}

///|
/// One group's rows in the aggregate's own `ORDER BY` order, or unchanged when it has none.
///
/// The clause orders the aggregate's INPUT, and for a floating-point SUM or AVG that changes
/// the answer: addition of doubles is not associative, so `sum(n ORDER BY ABS(n))` over
/// (9007199254740992, 1, 1, 0) is 9007199254740994, while the scan order gives 9007199254740992.
/// DuckDB sorts the aggregate's input and accumulates in that order -- checked against DuckDB
/// 2.0.1, which answers 9007199254740994 for that query and 9007199254740992 for `sum(n)` -- and
/// so does this. The sort is the same stable merge sort the aggregate path already used, so a
/// tie in the ORDER BY keeps input order and the answer stays a function of the rows.
fn ordered_group_rows(
  rows : Array[Int32],
  order : GroupOrder?,
) -> Array[Int32] raise EngineError {
  match order {
    None => rows
    Some(spec) => {
      let copy = rows.copy()
      sort_index_array(copy, spec.columns, spec.descending, spec.nulls_first)
      copy
    }
  }
}

///|
/// DuckDB 2.0.1's LTTB bucket index: `static_cast<idx_t>(std::floor(multiplier * width)) + 1`.
///
/// Kept as its own function so the floating-point operation order is visible: the width is a
/// DOUBLE, the product is floored, and the `+ 1` skips the fixed first point. DuckDB's
/// `LTTBFinalize` computes exactly this, and the bucket boundaries decide which points are
/// even considered, so the arithmetic is part of the answer rather than an implementation
/// detail.
fn lttb_bucket_index(multiplier : Double, width : Double) -> Int32 {
  (multiplier * width).floor().to_int() + 1
}

///|
/// One buffered lttb point as its (x, y) values.
///
/// The buffered element type is STRUCT(x, y) at the column's own types, and a state imported
/// through a cast carries the same field order (the cast requires the list's type to BE the
/// state's element type), so the position is the name.
fn lttb_point_axes(point : Scalar) -> (Scalar, Scalar) raise EngineError {
  match point {
    Struct(fields) =>
      if fields.length() >= 2 {
        let (_, x) = fields[0]
        let (_, y) = fields[1]
        (x, y)
      } else {
        raise EngineError::Internal(
          message="an lttb point was not a two-field STRUCT",
        )
      }
    _ => raise EngineError::Internal(message="an lttb point was not a STRUCT")
  }
}

///|
/// The exact int64 difference of two axis payloads, as a DOUBLE.
///
/// DuckDB's `LTTBAxis<int64_t>` subtracts an ORIGIN taken from the first point before casting
/// to DOUBLE, because absolute epoch nanoseconds do not fit a DOUBLE's 53-bit mantissa.
/// The subtraction itself is done in 128 bits for the same reason DuckDB does it in HUGEINT:
/// infinity timestamps are INT64_MIN/INT64_MAX, and their difference overflows int64_t.
fn lttb_axis_difference(value : Int64, origin : Int64) -> Double {
  @big.BigInt::from_int64(value)
  .sub(@big.BigInt::from_int64(origin))
  .to_double()
}

///|
/// An lttb X value as the DOUBLE the triangle arithmetic uses.
///
/// FLOAT and DOUBLE are their own values (DuckDB's `LTTBAxis<T>` is
/// `static_cast<double>(value)`). Every TIMESTAMP unit subtracts `origin` -- the first
/// buffered point's own x value, which `lttb_select` passes -- so the bucket geometry is
/// translation invariant, exactly as the oracle's `setseed`-free translation test records.
fn lttb_x_double(value : Scalar, origin : Scalar) -> Double raise EngineError {
  match value {
    Double(v) => v
    Float(v) => v.to_double()
    Timestamp(v) =>
      match origin {
        Timestamp(o) => lttb_axis_difference(v, o)
        _ =>
          raise EngineError::Internal(
            message="an lttb timestamp axis mixed two value kinds",
          )
      }
    Temporal(kind=value_kind, value=v, ..) =>
      match origin {
        Temporal(kind=origin_kind, value=o, ..) =>
          if value_kind == origin_kind {
            lttb_axis_difference(v, o)
          } else {
            raise EngineError::Internal(
              message="an lttb timestamp axis mixed two units",
            )
          }
        _ =>
          raise EngineError::Internal(
            message="an lttb timestamp axis mixed two value kinds",
          )
      }
    _ =>
      raise EngineError::NotSupported(
        feature="lttb over this x type",
        detail="the x axis is FLOAT, DOUBLE or a TIMESTAMP type; the binder refuses every other type, so this is an internal inconsistency",
      )
  }
}

///|
/// An lttb Y value as a DOUBLE. Only FLOAT and DOUBLE overloads exist: y is a measurement.
fn lttb_y_double(value : Scalar) -> Double raise EngineError {
  match value {
    Double(v) => v
    Float(v) => v.to_double()
    _ =>
      raise EngineError::NotSupported(
        feature="lttb over this y type",
        detail="the y axis is a measurement: only FLOAT and DOUBLE overloads exist, and the binder refuses every other type",
      )
  }
}

///|
/// DuckDB 2.0.1's LTTB selection, transcribed from `LTTBFinalize` in
/// `extension/core_functions/aggregate/holistic/lttb.cpp`.
///
/// The oracle's rules, in the order the C++ applies them:
///
/// * a group with no buffered point (or whose points all had a NULL axis) answers NULL;
/// * `v <= n` keeps EVERY point, in buffer order -- the target count is an upper bound, not a
///   request to pad;
/// * `n == 2` keeps only the first and the last point;
/// * otherwise the first and last points are fixed, `width = (v - 2) / (n - 2)` is the bucket
///   width in points, and the `n - 2` middle buckets each keep the point forming the largest
///   triangle with (A) the previously selected point and (B) the NEXT bucket's average point;
/// * each bucket spans `[floor(i * width) + 1, min(floor((i + 1) * width) + 1, v))`, so the
///   first and last buckets are single fixed points and the middle ones cover the rest;
/// * ties keep the first candidate (`area > max_area` is strict) and the initial best is the
///   bucket's first point with `max_area = -1`;
/// * the output is `n` points in buffer order (the bucket indices are non-decreasing).
///
/// A NULL point -- an imported state may carry one even though the update path drops them --
/// is dropped before any axis is read, which is the oracle's `LTTBDropNullPoints` rule.
fn lttb_select(points : Array[Scalar], n : Int64) -> Scalar raise EngineError {
  // The update path already drops NULL points, but an imported state can contain one, and
  // DuckDB compacts them out at finalize time rather than reading an axis through NULL.
  let valid : Array[Scalar] = []
  for point in points {
    if point.is_null() {
      continue
    }
    let (x, y) = lttb_point_axes(point)
    if x.is_null() || y.is_null() {
      continue
    }
    valid.push(point)
  }
  let v = valid.length()
  if v == 0 {
    return Scalar::Null
  }
  if v.to_int64() <= n {
    // Too few points to downsample: every point is kept, unchanged and in buffer order.
    return Scalar::List(valid)
  }
  if n < 3L {
    // n == 2: only the endpoints survive (n < 2 is refused by the parser).
    return Scalar::List([valid[0], valid[v - 1]])
  }
  // v > n >= 3 here, so n fits the point index and the bucket arithmetic has width > 1.
  let count = n.to_int()
  let width = (v - 2).to_double() / (count - 2).to_double()
  let selected : Array[Int32] = Array::make(count, 0)
  selected[0] = 0
  selected[count - 1] = v - 1
  let (first_x, _) = lttb_point_axes(valid[0])
  // The origin for a timestamp axis is the first buffered point's payload, exactly as
  // LTTBAxis<int64_t> takes it from vx[0].
  let origin = first_x
  let mut prev_idx = 0
  for i = 1; i < count - 1; i = i + 1 {
    let next_beg = lttb_bucket_index(i.to_double(), width)
    let next_end_raw = lttb_bucket_index((i + 1).to_double(), width)
    let next_end = if next_end_raw < v { next_end_raw } else { v }
    let curr_beg = lttb_bucket_index((i - 1).to_double(), width)
    let curr_end_raw = lttb_bucket_index(i.to_double(), width)
    let curr_end = if curr_end_raw < v { curr_end_raw } else { v }
    // The average point in the NEXT bucket. The accumulation order (ascending, from 0.0) is
    // DuckDB's, so the DOUBLE rounding matches.
    let next_len = (next_end - next_beg).to_double()
    let mut avg_x = 0.0
    let mut avg_y = 0.0
    for j = next_beg; j < next_end; j = j + 1 {
      let (x, y) = lttb_point_axes(valid[j])
      avg_x = avg_x + lttb_x_double(x, origin)
      avg_y = avg_y + lttb_y_double(y)
    }
    avg_x = avg_x / next_len
    avg_y = avg_y / next_len
    // A is the previously selected point, B the next bucket's average, C the candidate.
    let (prev_x, prev_y) = lttb_point_axes(valid[prev_idx])
    let ax = lttb_x_double(prev_x, origin)
    let ay = lttb_y_double(prev_y)
    let mut max_area = -1.0
    let mut best_idx = curr_beg
    for curr_idx = curr_beg; curr_idx < curr_end; curr_idx = curr_idx + 1 {
      let (x, y) = lttb_point_axes(valid[curr_idx])
      let cx = lttb_x_double(x, origin)
      let cy = lttb_y_double(y)
      let area = ((ax - avg_x) * (cy - ay) - (ax - cx) * (avg_y - ay)).abs() *
        0.5
      if area > max_area {
        max_area = area
        best_idx = curr_idx
      }
    }
    selected[i] = best_idx
    prev_idx = best_idx
  }
  let out : Array[Scalar] = []
  for i = 0; i < count; i = i + 1 {
    out.push(valid[selected[i]])
  }
  Scalar::List(out)
}

///|
/// Evaluate one aggregate over one group.
///
/// `key` is the aggregate's SECOND argument: the comparison key of `arg_max`/`arg_min`, and the
/// `k` of `approx_top_k`. `order` is the aggregate's own `ORDER BY`, if it has one; it orders
/// this group's input rows and has nothing to do with the query's ORDER BY.
fn eval_aggregate(
  argument : Column?,
  key : Column?,
  func : AggFunc,
  rows : Array[Int32],
  size : Int32,
  order : GroupOrder?,
) -> Scalar raise EngineError {
  check_active_cancel()
  if func != AggFunc::Count && argument is None {
    raise EngineError::Binder(message="this aggregate requires an argument")
  }
  match func {
    AggFunc::QuantileCont(percentile) =>
      match argument {
        None => Scalar::Null
        Some(column) =>
          match
            quantile_cont_values(
              column,
              rows,
              [percentile],
              order,
              call="quantile_cont",
            ) {
            None => Scalar::Null
            Some(values) => values[0]
          }
      }
    // The list form of `percentile_cont`: one interpolated percentile per fraction, in the
    // order the fractions were written. Same order rule and same exactness as the scalar form;
    // the group is sorted ONCE and every fraction interpolated from that one order.
    AggFunc::QuantileContList(percentiles) =>
      match argument {
        None => Scalar::Null
        Some(column) =>
          match
            quantile_cont_values(
              column,
              rows,
              percentiles,
              order,
              call="quantile_cont",
            ) {
            None => Scalar::Null
            Some(values) => Scalar::List(values)
          }
      }
    // `percentile_disc`: the value at the discrete rank `ceil(p * n) - 1` of the ordered group,
    // at the argument's own type. See `AggFunc::QuantileDisc` in ast.mbt for the rule and how it
    // was measured.
    AggFunc::QuantileDisc(percentile) =>
      match argument {
        None => Scalar::Null
        Some(column) =>
          match quantile_disc_values(column, rows, [percentile], order) {
            None => Scalar::Null
            Some(values) => values[0]
          }
      }
    AggFunc::QuantileDiscList(percentiles) =>
      match argument {
        None => Scalar::Null
        Some(column) =>
          match quantile_disc_values(column, rows, percentiles, order) {
            None => Scalar::Null
            Some(values) => Scalar::List(values)
          }
      }
    AggFunc::ApproxQuantile(percentile) =>
      match argument {
        None => Scalar::Null
        Some(column) => {
          // DuckDB's `approx_quantile` is a t-digest sketch. This engine has no sketch and does
          // not invent one: it computes the quantile from the sorted group with the POSITION RULE
          // measured from DuckDB's own answers -- `p * n - 0.5`, clamped, interpolating between
          // the neighbours and rounding an exact type's result with ties to even (INTEGER
          // (1),(2),(3),(4) at 0.25/0.5/0.75 answers 2/2/4, not quantile_cont's 1.75/2.5/3.25),
          // see `approx_quantile_sorted`. The argument's type is kept rather than widened to
          // DOUBLE. Above the sketch's threshold a t-digest answer drifts from this one, so a
          // caller depending on the sketch's exact output must not assume they match; the rule is
          // stated on the AST variant too.
          if !approx_quantile_orderable(column.logical_type) {
            raise EngineError::NotSupported(
              feature="approx_quantile over " + column.logical_type.sql_name(),
              detail="this engine orders the numeric family and the temporal types; any other type has no measured order here",
            )
          }
          let collected : Array[Scalar] = []
          for row in rows {
            if column.validity.is_valid(row) {
              let value = column.value_at(row)
              // DuckDB's `approx_quantile` builds its sketch from the FINITE values only. Measured
              // on 2.0.1: over (inf),(2.0) every percentile answers 2, over (-inf),(inf) it
              // answers NULL, and over (nan),(2.0),(3.0) the median is 2.5 -- the non-finite
              // values are excluded, while `quantile_cont` keeps them. See `scalar_is_finite`.
              if !value.is_null() && scalar_is_finite(value) {
                collected.push(value)
              }
            }
          }
          if collected.is_empty() {
            Scalar::Null
          } else {
            let sorted = collected.copy()
            scalar_sort(sorted)
            approx_quantile_sorted(sorted, percentile, column.logical_type)
          }
        }
      }
    AggFunc::ApproxQuantileList(percentiles) =>
      match argument {
        None => Scalar::Null
        Some(column) => {
          // Same rule and same argument-type gate as the scalar form; see
          // `AggFunc::ApproxQuantile` in ast.mbt.
          if !approx_quantile_orderable(column.logical_type) {
            raise EngineError::NotSupported(
              feature="approx_quantile over " + column.logical_type.sql_name(),
              detail="this engine orders the numeric family and the temporal types; any other type has no measured order here",
            )
          }
          let collected : Array[Scalar] = []
          for row in rows {
            if column.validity.is_valid(row) {
              let value = column.value_at(row)
              // DuckDB's `approx_quantile` builds its sketch from the FINITE values only. Measured
              // on 2.0.1: over (inf),(2.0) every percentile answers 2, over (-inf),(inf) it
              // answers NULL, and over (nan),(2.0),(3.0) the median is 2.5 -- the non-finite
              // values are excluded, while `quantile_cont` keeps them. See `scalar_is_finite`.
              if !value.is_null() && scalar_is_finite(value) {
                collected.push(value)
              }
            }
          }
          if collected.is_empty() {
            Scalar::Null
          } else {
            // Sort once and interpolate every percentile from the same order, rather than
            // re-sorting the group once per percentile.
            let sorted = collected.copy()
            scalar_sort(sorted)
            let values : Array[Scalar] = []
            for percentile in percentiles {
              values.push(
                approx_quantile_sorted(sorted, percentile, column.logical_type),
              )
            }
            Scalar::List(values)
          }
        }
      }
    AggFunc::ArgMax | AggFunc::ArgMin => {
      // `arg_max(value, key)` returns the value from the row with the greatest key; both
      // columns were evaluated once over the input relation. Rows where either side is NULL
      // are ignored, and no qualifying row yields NULL, as in DuckDB.
      let value_column = argument.unwrap()
      let key_column = match key {
        Some(column) => column
        None =>
          raise EngineError::Binder(
            message="arg_max/arg_min requires a value and a key argument",
          )
      }
      let want_max = func == AggFunc::ArgMax
      let mut found = false
      let mut best_value = Scalar::Null
      let mut best_key = Scalar::Null
      // Only a strictly better key replaces the incumbent, so equal keys keep the earliest
      // row instead of depending on which tie the scan happens to visit last.
      for row in rows {
        let candidate_key = key_column.value_at(row)
        if candidate_key.is_null() {
          continue
        }
        let candidate_value = value_column.value_at(row)
        if candidate_value.is_null() {
          continue
        }
        if !found {
          found = true
          best_key = candidate_key
          best_value = candidate_value
          continue
        }
        let ordering = compare_scalars(candidate_key, best_key) catch {
          _ =>
            raise EngineError::NotSupported(
              feature="arg_max/arg_min over this key type",
              detail="only ordered scalar key types are implemented",
            )
        }
        if (want_max && ordering > 0) || (!want_max && ordering < 0) {
          best_key = candidate_key
          best_value = candidate_value
        }
      }
      if found {
        best_value
      } else {
        Scalar::Null
      }
    }
    AggFunc::MinN(count) =>
      extreme_n_values(argument.unwrap(), true, count, rows)
    AggFunc::MaxN(count) =>
      extreme_n_values(argument.unwrap(), false, count, rows)
    AggFunc::ArgMaxN(count) =>
      arg_extreme_n_values(argument.unwrap(), key, true, count, rows)
    AggFunc::ArgMinN(count) =>
      arg_extreme_n_values(argument.unwrap(), key, false, count, rows)
    // The NULLS LAST family: NULL keys rank after every value instead of being skipped, so a
    // group with a greatest non-NULL key answers that row's value -- which may itself be NULL.
    AggFunc::ArgMaxNullsLast =>
      arg_extreme_nulls_last_value(argument.unwrap(), key, true, rows)
    AggFunc::ArgMinNullsLast =>
      arg_extreme_nulls_last_value(argument.unwrap(), key, false, rows)
    AggFunc::ArgMaxNullsLastN(count) =>
      arg_extreme_nulls_last_values(argument.unwrap(), key, true, count, rows)
    AggFunc::ArgMinNullsLastN(count) =>
      arg_extreme_nulls_last_values(argument.unwrap(), key, false, count, rows)
    AggFunc::ApproxTopK => {
      // SEMANTIC DEVIATION, stated loudly on purpose:
      //
      // DuckDB's `approx_top_k` is a SpaceSaving sketch. Its contract is an APPROXIMATE answer,
      // with an error term and a tie order that follows the sketch's internal table. This
      // implementation is EXACT: every non-NULL value in the group is counted, nothing is
      // evicted, and the k values returned really are the k most frequent. Ties are broken by
      // first occurrence in the aggregate's input -- or, when the call has its own ORDER BY, by
      // that order -- so the answer is a function of the input rows alone and never depends on a
      // hash table's layout. The name still says "approx"; the answer is better than the name,
      // and a caller depending on DuckDB's sketch values or its tie order must not assume they
      // match; the rule is stated on the AST variant.
      let column = argument.unwrap()
      let k_column = match key {
        Some(value) => value
        None =>
          raise EngineError::Binder(
            message="approx_top_k requires a k argument",
          )
      }
      // `k` was validated and bounded when the query was bound; this is the same check on the
      // evaluated column, so a direct caller of `execute_aggregate` cannot bypass it. An empty
      // relation has no cell to read, and its single implicit group aggregates to NULL below.
      let k = if k_column.length > 0 {
        approx_top_k_count(k_column.value_at(0))
      } else {
        0
      }
      // Ordering the group's rows is what makes an aggregate ORDER BY more than decoration: the
      // first occurrence of a value is what breaks a count tie, so the order decides WHICH k
      // values come back, not merely the order they are printed in.
      let ordered_rows = match order {
        Some(spec) => {
          let copy = rows.copy()
          sort_index_array(
            copy,
            spec.columns,
            spec.descending,
            spec.nulls_first,
          )
          copy
        }
        None => rows
      }
      let seen : Map[String, Int32] = Map([])
      let values : Array[Scalar] = []
      let counts : Array[Int32] = []
      for row in ordered_rows {
        let value = column.value_at(row)
        if value.is_null() {
          continue
        }
        // Grouping by the canonical text is how every other grouping in this engine works, and
        // it is what makes a LIST or STRUCT argument usable as a key without an order on it.
        let text = value.to_canonical_string()
        match seen.get(text) {
          Some(index) => counts[index] = counts[index] + 1
          None => {
            seen.set(text, values.length())
            values.push(value)
            counts.push(1)
          }
        }
      }
      if values.is_empty() || k == 0 {
        // DuckDB returns NULL rather than an empty list when the group holds no non-NULL value.
        Scalar::Null
      } else {
        let out : Array[Scalar] = []
        for index in select_top_indices(counts, k) {
          out.push(values[index])
        }
        Scalar::List(out)
      }
    }
    // `bitstring_agg(arg [, min, max])`: one bit per value, left-most is min, right-most is
    // max. `key` carries the explicit bounds as a two-element LIST when the call wrote them;
    // otherwise the group's observed min/max is the range (which is what the scan statistics
    // give DuckDB for the CREATE TABLE AS tables the corpus uses).
    AggFunc::BitstringAgg => {
      let column = argument.unwrap()
      let values : Array[Scalar] = []
      for row in rows {
        let value = column.value_at(row)
        if !value.is_null() {
          values.push(value)
        }
      }
      let explicit = match key {
        Some(bounds) =>
          if bounds.length > 0 {
            Some(bounds.value_at(0))
          } else {
            None
          }
        None => None
      }
      bitstring_agg_text(values, explicit)
    }
    AggFunc::List => {
      let column = argument.unwrap()
      // The aggregate's own ORDER BY orders its INPUT, and for `list` that order IS the answer
      // (the element order), so it is honoured here rather than accepted as a no-op.
      let ordered = ordered_group_rows(rows, order)
      let values : Array[Scalar] = []
      for row in ordered {
        // A NULL row contributes a NULL ELEMENT. DuckDB 2.0.1 answers `[1, NULL, 3]` for
        // `list(x)` over (1), (NULL), (3) -- it does not skip NULLs -- and `[NULL]` for a group
        // whose only row is NULL.
        values.push(column.value_at(row))
      }
      // An empty group answers NULL, not an empty list: oracle-checked, `SELECT list(x) ... WHERE
      // false` is NULL.
      if values.is_empty() {
        Scalar::Null
      } else {
        Scalar::List(values)
      }
    }
    // `lttb(x, y, n ORDER BY x)`: buffer every point whose two axes are non-NULL, in the
    // aggregate's own ORDER BY order, and select `n` of them. The point buffer is the state;
    // the selection is `lttb_select`, shared with finalize so an exported state and a direct
    // call cannot disagree.
    AggFunc::Lttb(n) => {
      let x_column = match argument {
        Some(column) => column
        None => raise EngineError::Binder(message="lttb requires an x argument")
      }
      let y_column = match key {
        Some(column) => column
        None =>
          raise EngineError::Internal(
            message="lttb reached the aggregate path without its y column",
          )
      }
      let ordered = ordered_group_rows(rows, order)
      let points : Array[Scalar] = []
      for row in ordered {
        let x = x_column.value_at(row)
        let y = y_column.value_at(row)
        // The update path drops a point whose x or y is NULL before it is buffered, so a NULL
        // never reaches an axis. Measured: an all-NULL y group answers NULL, and interspersed
        // NULLs are skipped without changing the buffer's other points.
        if !x.is_null() && !y.is_null() {
          points.push(Scalar::Struct([("x", x), ("y", y)]))
        }
      }
      lttb_select(points, n)
    }
    // DuckDB 2.0.1's STDDEV_SAMP, transcribed from its `STDDevSampOperation`: Welford's
    // recurrence over the non-NULL DOUBLE values, `sqrt(dsquared / (n - 1))`, and NULL for
    // fewer than two rows. The ordered form accumulates in the aggregate's ORDER BY order,
    // because the recurrence is not associative in floating point.
    AggFunc::StddevSamp => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let mut count = 0.0
      let mut mean = 0.0
      let mut dsquared = 0.0
      for row in ordered {
        match numeric_to_double(column.value_at(row)) {
          Some(input) => {
            count = count + 1.0
            let mean_differential = (input - mean) / count
            let new_mean = mean + mean_differential
            let dsquared_increment = (input - new_mean) * (input - mean)
            dsquared = dsquared + dsquared_increment
            mean = new_mean
          }
          None => ()
        }
      }
      if count <= 1.0 {
        Scalar::Null
      } else {
        // `Double::sqrt` is the platform square root, the same operation DuckDB's `sqrt`
        // compiles to.
        Scalar::Double((dsquared / (count - 1.0)).sqrt())
      }
    }
    // FIRST/LAST choose a ROW, not a value from the multiset. Without an aggregate ORDER BY,
    // DuckDB answers the first/last row in the group's input order: measured on 2.0.1,
    // `first` over (VALUES (3),(1),(2)) is 3 and `last` is 2, repeated runs agree, and neither
    // skips NULL (`first` over (NULL),(1) is NULL; ANY_VALUE is the form that skips them).
    // That order is the query's row order, not a heap's, so it is reproducible -- unlike a tie
    // the aggregate's ORDER BY does not distinguish, which is refused below.
    //
    // Caution for a later reader: DuckDB's PARALLEL aggregate over a BASE TABLE spanning more
    // than one 122880-row storage group combines the partial groups in an order that changes
    // between runs (measured: `first(i)` over a million-row table answered 0, 122880, 245760
    // and 368640 on different runs, and `last` moved with it). That is an execution artifact
    // of the reference engine's scheduler, not part of the aggregate's meaning; this engine
    // materialises its input once, so it reproduces the single-order answer, exactly as it
    // already does for ANY_VALUE and for the order-sensitive floating-point aggregates.
    AggFunc::First | AggFunc::Last => {
      let column = argument.unwrap()
      if rows.is_empty() {
        return Scalar::Null
      }
      let chosen = match order {
        // Insertion order: the group's first or last row as the scan produced it.
        None =>
          if func == AggFunc::First {
            rows[0]
          } else {
            rows[rows.length() - 1]
          }
        Some(spec) => {
          let copy = rows.copy()
          sort_index_array(
            copy,
            spec.columns,
            spec.descending,
            spec.nulls_first,
          )
          let last = copy.length() - 1
          let pick = if func == AggFunc::First { copy[0] } else { copy[last] }
          let pick_value = column.value_at(pick)
          // The clause must determine the ANSWER, not merely order the group: if another row
          // ties on every ORDER BY key and carries a DIFFERENT value, the choice between them
          // is the executor's input order again, and taking one would be a plausible wrong
          // value. Ties whose values are all identical (including all NULL) are not ambiguous.
          for row in copy {
            if row == pick {
              continue
            }
            let mut tied = true
            for key in spec.columns {
              if !values_identical(key.value_at(pick), key.value_at(row)) {
                tied = false
                break
              }
            }
            if tied && !values_identical(column.value_at(row), pick_value) {
              raise EngineError::NotSupported(
                feature="first/last with a tied ORDER BY",
                detail="the ORDER BY does not determine which of these rows is " +
                  aggregate_sql_name(func) +
                  "; add a key that makes the tied rows agree",
              )
            }
          }
          pick
        }
      }
      column.value_at(chosen)
    }
    AggFunc::Count =>
      match argument {
        None => Scalar::Int(size.to_int64())
        Some(column) => {
          let mut count = 0L
          for row in rows {
            if column.validity.is_valid(row) {
              count = count + 1L
            }
          }
          Scalar::Int(count)
        }
      }
    // BIT_AND/BIT_OR/BIT_XOR: a bitwise reduction over the group's non-NULL integer values,
    // keeping the argument's width. An empty or all-NULL group answers NULL (oracle-checked:
    // `SELECT BIT_AND(i) ... WHERE i > 100` is NULL). 128-bit payloads are refused by name
    // rather than folded through a 64-bit truncation, which would be a wrong value.
    // BOOL_AND/BOOL_OR: fold the non-NULL BOOLEAN values in the group. An empty or all-NULL
    // group answers NULL, which is what 2.0.1 does (measured with a FILTER that keeps no row).
    AggFunc::BoolAnd | AggFunc::BoolOr => {
      let column = argument.unwrap()
      let mut found = false
      let mut accumulated = func == AggFunc::BoolAnd
      for row in rows {
        match column.value_at(row) {
          Null => ()
          Bool(value) =>
            if !found {
              accumulated = value
              found = true
            } else if func == AggFunc::BoolAnd {
              accumulated = accumulated && value
            } else {
              accumulated = accumulated || value
            }
          _ =>
            raise EngineError::Internal(
              message="a boolean aggregate received a non-BOOLEAN payload",
            )
        }
      }
      if found {
        Scalar::Bool(accumulated)
      } else {
        Scalar::Null
      }
    }
    AggFunc::BitwiseAnd | AggFunc::BitwiseOr | AggFunc::BitwiseXor => {
      let column = argument.unwrap()
      // Over BIT the same three functions fold the bitstrings, which must all have the same
      // length (oracle: a mismatched OR is `Cannot OR bit strings of different sizes`).
      if column.logical_type == Bit {
        let ordered = ordered_group_rows(rows, order)
        let operator = match func {
          AggFunc::BitwiseAnd => "AND"
          AggFunc::BitwiseOr => "OR"
          _ => "XOR"
        }
        let mut accumulator : String? = None
        for row in ordered {
          match column.value_at(row) {
            Null => ()
            Scalar::String(text) => {
              let bits = bit_text_canonical(text)
              accumulator = match accumulator {
                Some(previous) =>
                  Some(bit_binary_text(operator, previous, bits))
                None => Some(bits)
              }
            }
            _ =>
              raise EngineError::Internal(
                message="a BIT bitwise aggregate received a non-bit payload",
              )
          }
        }
        return match accumulator {
          Some(bits) => Scalar::String(bits)
          None => Scalar::Null
        }
      }
      match column.logical_type {
        HugeInt | UHugeInt =>
          raise EngineError::NotSupported(
            feature="bitwise aggregate over " + column.logical_type.sql_name(),
            detail="128-bit bitwise arithmetic is not implemented; folding the value through 64 bits would be a wrong answer",
          )
        _ => ()
      }
      let rows = ordered_group_rows(rows, order)
      let mut found = false
      let mut accumulator = 0L
      for row in rows {
        match column.value_at(row) {
          Null => ()
          Int(value) =>
            if !found {
              accumulator = value
              found = true
            } else {
              accumulator = match func {
                AggFunc::BitwiseAnd => accumulator & value
                AggFunc::BitwiseOr => accumulator | value
                _ => accumulator ^ value
              }
            }
          _ =>
            raise EngineError::NotSupported(
              feature="bitwise aggregate over " + column.logical_type.sql_name(),
              detail="only the 64-bit integer widths are implemented",
            )
        }
      }
      if found {
        Scalar::Int(accumulator)
      } else {
        Scalar::Null
      }
    }
    // STDDEV_POP: the same Welford recurrence STDDEV_SAMP uses, divided by n instead of n-1.
    // A one-row group answers 0 (its deviation from its own mean is exactly zero), and an
    // empty or all-NULL group answers NULL.
    AggFunc::StddevPop => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let mut count = 0.0
      let mut mean = 0.0
      let mut dsquared = 0.0
      for row in ordered {
        match numeric_to_double(column.value_at(row)) {
          Some(input) => {
            count = count + 1.0
            let mean_differential = (input - mean) / count
            let new_mean = mean + mean_differential
            dsquared = dsquared + (input - new_mean) * (input - mean)
            mean = new_mean
          }
          None => ()
        }
      }
      if count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double((dsquared / count).sqrt())
      }
    }
    // COVAR_POP/COVAR_SAMP: Welford's online co-moment over the rows whose BOTH sides are
    // non-NULL. Population divides by n, sample by n-1; a sample of fewer than two pairs is
    // undefined and answers NULL, as does an empty or all-NULL group.
    AggFunc::CovarPop | AggFunc::CovarSamp => {
      let x_column = argument.unwrap()
      let y_column = match key {
        Some(column) => column
        None =>
          raise EngineError::Binder(
            message=aggregate_sql_name(func) + " requires two arguments",
          )
      }
      let ordered = ordered_group_rows(rows, order)
      let mut count = 0.0
      let mut mean_x = 0.0
      let mut mean_y = 0.0
      let mut co_moment = 0.0
      for row in ordered {
        let x = numeric_to_double(x_column.value_at(row))
        let y = numeric_to_double(y_column.value_at(row))
        match (x, y) {
          (Some(x_value), Some(y_value)) => {
            count = count + 1.0
            let dx = x_value - mean_x
            mean_x = mean_x + dx / count
            let dy = y_value - mean_y
            mean_y = mean_y + dy / count
            co_moment = co_moment + dx * (y_value - mean_y)
          }
          _ => ()
        }
      }
      if func == AggFunc::CovarPop {
        if count == 0.0 {
          Scalar::Null
        } else {
          Scalar::Double(co_moment / count)
        }
      } else if count < 2.0 {
        Scalar::Null
      } else {
        Scalar::Double(co_moment / (count - 1.0))
      }
    }
    // REGR_COUNT: how many rows have BOTH arguments non-NULL, declared UINTEGER in DuckDB.
    AggFunc::RegrCount => {
      let x_column = argument.unwrap()
      let y_column = match key {
        Some(column) => column
        None =>
          raise EngineError::Binder(message="regr_count requires two arguments")
      }
      let mut count = 0L
      for row in rows {
        if !x_column.value_at(row).is_null() &&
          !y_column.value_at(row).is_null() {
          count = count + 1L
        }
      }
      Scalar::Int(count)
    }
    // The statistics family: variance, standard error, the regression family, corr and the
    // sample/population moments. One pass each over the group's qualifying rows; the
    // accumulators and every finalize rule are in aggregate_statistics.mbt, transcribed from
    // DuckDB 2.0.1's algebraic/, regression/ and distributive/ aggregate sources.
    AggFunc::VarPop
    | AggFunc::VarSamp
    | AggFunc::Sem
    | AggFunc::Kurtosis
    | AggFunc::KurtosisPop
    | AggFunc::Skewness
    | AggFunc::RegrAvgX
    | AggFunc::RegrAvgY
    | AggFunc::RegrSxx
    | AggFunc::RegrSyy
    | AggFunc::RegrSxy
    | AggFunc::RegrSlope
    | AggFunc::RegrIntercept
    | AggFunc::RegrR2
    | AggFunc::Corr =>
      statistics_aggregate_value(func, argument.unwrap(), key, rows, order)
    // DECIMAL_AVERAGE: exact 128-bit sum of the unscaled integers, then one half-to-even
    // division by the count at the argument's scale. The sum is range-checked because DuckDB
    // accumulates in HUGEINT and raises rather than wrapping.
    AggFunc::DecimalAverage => {
      let column = argument.unwrap()
      match column.logical_type {
        Decimal(_, scale) => {
          let mut sum = @big.BigInt::from_int64(0L)
          let mut count = 0L
          for row in rows {
            match column.value_at(row) {
              Null => ()
              Decimal(unscaled, _) => {
                sum = sum.add(unscaled)
                count = count + 1L
              }
              _ =>
                raise EngineError::Internal(
                  message="decimal_average reached evaluation with a non-DECIMAL value",
                )
            }
          }
          if count == 0L {
            Scalar::Null
          } else {
            let minimum = integer_min_value(LogicalType::HugeInt)
            let maximum = integer_max_value(LogicalType::HugeInt)
            if sum.compare(minimum) < 0 || sum.compare(maximum) > 0 {
              raise EngineError::InvalidInput(
                message="decimal_average: intermediate sum overflowed HUGEINT range",
              )
            }
            let rounded = decimal_division_round(
              sum,
              @big.BigInt::from_int64(count),
            )
            Scalar::Decimal(rounded, scale)
          }
        }
        _ =>
          raise EngineError::Internal(
            message="decimal_average needs a DECIMAL argument column",
          )
      }
    }
    // ANY_VALUE: the first non-NULL value in the group's row order; an all-NULL group is NULL.
    AggFunc::AnyValue => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let mut found = Scalar::Null
      for row in ordered {
        let value = column.value_at(row)
        if !value.is_null() {
          found = value
          break
        }
      }
      found
    }
    // MODE: the most frequent non-NULL value. A tie between different values is DuckDB's hash
    // table order, so the group is refused by name instead of picking one of the tied values.
    AggFunc::Mode => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let buckets = frequency_buckets(column, ordered)
      if buckets.keys.is_empty() {
        Scalar::Null
      } else {
        // A tie is broken by the FIRST value to reach the maximum in the group's row order --
        // which is the aggregate's ORDER BY when one is written. Measured on 2.0.1: with a
        // complete order the first tied row wins (`mode(v ORDER BY ord ASC NULLS LAST)` over
        // ('a',NULL),('a',4),('b',3),('b',5) is 'b'), and without one the corpus states that
        // either candidate may be returned (`mode(v) IN ('y','z')`). Buckets are created in
        // first-occurrence order, so keeping the first strict maximum is that rule.
        let mut best = 0
        let mut best_count = 0
        let mut i = 0
        while i < buckets.keys.length() {
          let seen = buckets.counts.get(buckets.keys[i]).unwrap()
          if seen > best_count {
            best = i
            best_count = seen
          }
          i = i + 1
        }
        buckets.values.get(buckets.keys[best]).unwrap()
      }
    }
    // ENTROPY: the base-2 Shannon entropy of the group's value frequencies,
    // `-sum(p * log2(p))` over `p = count / total`. The buckets are the SAME frequency stage
    // MODE uses, so a value that MODE counts once (one NaN, one 0.0 for -0.0) is one bucket
    // here too. Measured on 2.0.0: counts {3,2} answer 0.9709505944546686 and two distinct
    // values answer 1.0 (base 2, not nats); an EMPTY or all-NULL group answers 0 rather than
    // NULL, which is why `total == 0` is the 0.0 branch. The group's own ORDER BY cannot change
    // the answer, so the rows are read in the order they arrived.
    //
    // The arithmetic is DuckDB's OWN arrangement of the identity, not the textbook
    // `-sum(p * log2(p))`: it sums `p * log2(count)` per bucket and subtracts that from
    // `log2(total)`. The two are equal in exact arithmetic and differ in the last bit, and the
    // measured 2.0.0 answers follow THIS arrangement -- counts {2,1} are
    // 0.91829583405448945 (the textbook arrangement gives ...56), while the textbook form only
    // agrees for {3,2} by luck. The counts {5,3,2}, {3,3,1}, {6,5,4,3,2,1} and the single-bucket
    // cases were measured too, and all follow the same rule.
    AggFunc::Entropy => {
      let column = argument.unwrap()
      let buckets = frequency_buckets(column, rows)
      if buckets.total == 0 {
        Scalar::Double(0.0)
      } else {
        let total = buckets.total.to_double()
        let mut weighted = 0.0
        for key in buckets.keys {
          let count = buckets.counts.get(key).unwrap().to_double()
          weighted = weighted + count / total * @math.log2(count)
        }
        Scalar::Double(@math.log2(total) - weighted)
      }
    }
    // FSUM/FAVG: the Kahan-Babuska-Neumaier compensated sum, which is what DuckDB's `fsum`
    // contract describes. Oracle-checked: (1e16, 1, -1e16) answers 1, the fourteen 37s added
    // to and then cancelled by 3.6686354453820154e17 answer 518, and (9007199254740992, 1)
    // answers 9007199254740992 (the correctly rounded exact sum), none of which a plain
    // left-to-right sum produces. An infinite running sum is returned as that infinity:
    // adding the compensation to it would turn DuckDB's documented infinity into NaN.
    AggFunc::Fsum | AggFunc::Favg => {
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
      if count == 0L {
        Scalar::Null
      } else {
        let value = if sum.is_inf() { sum } else { sum + compensation }
        if func == AggFunc::Favg {
          Scalar::Double(value / count.to_double())
        } else {
          Scalar::Double(value)
        }
      }
    }
    // PRODUCT: a DOUBLE product over the group's non-NULL numeric values, in the aggregate's
    // own order when one is given (multiplication is not associative in floating point). An
    // empty or all-NULL group answers NULL; an overflow is DOUBLE's own infinity.
    AggFunc::Product => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let mut product = 1.0
      let mut any = false
      for row in ordered {
        match numeric_to_double(column.value_at(row)) {
          Some(input) => {
            any = true
            product = product * input
          }
          None => ()
        }
      }
      if any {
        Scalar::Double(product)
      } else {
        Scalar::Null
      }
    }
    // GEOMEAN: exp(sum(ln(x)) / count) over the group's non-NULL numeric values. Measured on
    // 2.0.1: geomean over (1, 2) is 1.414213562373095, over generate_series(1000, 2000) it is
    // 1471.459313166229 (both exactly exp(mean(ln)) in IEEE-754), a NULL or empty group answers
    // NULL, a zero argument answers 0 (ln(0) is -inf) and a negative argument answers NaN.
    // The aggregate's own ORDER BY orders its input like every other order-sensitive aggregate.
    AggFunc::Geomean => {
      let column = argument.unwrap()
      let ordered = ordered_group_rows(rows, order)
      let mut total = 0.0
      let mut count = 0.0
      for row in ordered {
        match numeric_to_double(column.value_at(row)) {
          Some(input) => {
            total = total + @math.ln(input)
            count = count + 1.0
          }
          None => ()
        }
      }
      if count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double(@math.exp(total / count))
      }
    }
    // HISTOGRAM: one entry per distinct non-NULL value, with the keys in ASCENDING order
    // (measured on 2.0.1: over (5, 1, 3, 1) the answer is {1=2, 3=1, 5=1}, so the answer is not
    // the insertion order), and NULL for a group with no values. The counts are UBIGINT, the
    // type DuckDB declares.
    //
    // The key search is a linear scan, which is quadratic in the number of DISTINCT values: the
    // corpus's groups are tiny and the alternative -- a hash over every Scalar variant with its
    // own equality -- would be a second equality rule to keep in step with compare_scalars.
    AggFunc::Histogram => {
      let column = argument.unwrap()
      let keys : Array[Scalar] = []
      let counts : Array[Int64] = []
      for row in rows {
        let value = column.value_at(row)
        if value.is_null() {
          continue
        }
        let mut found = false
        for i = 0; i < keys.length(); i = i + 1 {
          if !found && compare_scalars(keys[i], value) == 0 {
            counts[i] = counts[i] + 1L
            found = true
          }
        }
        if !found {
          keys.push(value)
          counts.push(1L)
        }
      }
      // An empty or all-NULL group answers NULL (measured on 2.0.1: a filtered-out histogram is
      // NULL), which is why this is not an empty map.
      if keys.length() == 0 {
        return Scalar::Null
      }
      // Stable merge sort of the entry positions by key, so equal keys (which cannot occur)
      // would keep their order and the ascending rule holds for every type with an order.
      let n = keys.length()
      let order_index : Array[Int32] = Array::makei(n, fn(i) { i })
      if n > 1 {
        let buffer : Array[Int32] = Array::make(n, 0)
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
              if compare_scalars(
                  keys[order_index[left]],
                  keys[order_index[right]],
                ) <=
                0 {
                buffer[out] = order_index[left]
                left = left + 1
              } else {
                buffer[out] = order_index[right]
                right = right + 1
              }
              out = out + 1
            }
            while left < middle {
              buffer[out] = order_index[left]
              left = left + 1
              out = out + 1
            }
            while right < end {
              buffer[out] = order_index[right]
              right = right + 1
              out = out + 1
            }
            start = start + 2 * width
          }
          for i = 0; i < n; i = i + 1 {
            order_index[i] = buffer[i]
          }
          width = width * 2
        }
      }
      let entries : Array[(Scalar, Scalar)] = []
      for position in order_index {
        entries.push(
          (
            keys[position],
            Scalar::UHugeInt(@big.BigInt::from_int64(counts[position])),
          ),
        )
      }
      Scalar::Map(entries)
    }
    // combine_aggr: merge the group's STATES into one. key is the multiplicity column of the
    AggFunc::CombineAggr => {
      let column = argument.unwrap()
      let mut merged = Scalar::Null
      for row in rows {
        let multiplicity = match key {
          Some(multiplicities) =>
            match multiplicities.value_at(row) {
              Int(value) => value
              HugeInt(value) =>
                if value.compare(integer_min_value(LogicalType::BigInt)) < 0 ||
                  value.compare(integer_max_value(LogicalType::BigInt)) > 0 {
                  raise EngineError::InvalidInput(
                    message="combine_aggr multiplicity must be non-negative",
                  )
                } else {
                  value.to_int64()
                }
              Null => 0L
              _ =>
                raise EngineError::Binder(
                  message="combine_aggr multiplicity must be an integer",
                )
            }
          None => 1L
        }
        merged = combine_aggregate_state(
          merged,
          scale_aggregate_state(column.value_at(row), multiplicity),
        )
      }
      merged
    }
    AggFunc::Sum => {
      let column = argument.unwrap()
      if is_temporal_type(column.logical_type) {
        raise EngineError::NotSupported(
          feature="SUM over " + column.logical_type.sql_name(),
          detail="an instant or a time of day has no additive meaning; DuckDB's calendar SUM rule is not implemented here, and adding the stored unit would be a plausible wrong number",
        )
      }
      // The aggregate's own ORDER BY orders its INPUT, and floating-point addition is not
      // associative, so the order is part of the question. Sorting first is what makes
      // `sum(n ORDER BY ABS(n))` answer what it asks; see `ordered_group_rows`.
      let rows = ordered_group_rows(rows, order)
      // DECIMAL SUM is exact: the unscaled integers are added and the scale is unchanged.
      // DuckDB declares the result DECIMAL(38,s) and raises an overflow error when the exact sum
      // needs more than 38 digits; the corpus asks for both behaviours.
      match column.logical_type {
        Decimal(_, scale) => return sum_decimal_exact(column, rows, scale)
        // BIGNUM is exact and its sum stays BIGNUM (oracle-checked: typeof(sum(BIGNUM)) is
        // BIGNUM); it is not routed through the HUGEINT accumulator below, which would
        // overflow or report the wrong type.
        Bignum => return sum_bignum_exact(column, rows)
        _ => ()
      }
      // Typed fast path: integer sums are the common case and the generic path builds a Scalar
      // for every row only to add it up and discard it.
      match column.kind {
        Flat(ColumnData::Int32(values)) =>
          // The physical payload is Int32 for DATE as well as for the integer types, so the
          // fast path is taken only when the LOGICAL type is an integer. Without this guard a
          // SUM over a DATE column would add day counts and answer a plausible wrong number.
          if column.offset == 0 && column.logical_type.is_integer() {
            match sum_int32_exact(values, column.validity, rows) {
              Some(result) => return result
              None => return Scalar::Null
            }
          }
        Flat(ColumnData::Int64(values)) =>
          if column.offset == 0 && column.logical_type.is_integer() {
            match sum_int64_exact(values, column.validity, rows) {
              Some(result) => return result
              None => return Scalar::Null
            }
          }
        _ => ()
      }
      // Integer SUM is exact 128-bit arithmetic and yields HUGEINT, as DuckDB does. The
      // previous version accumulated into a Double and converted back, which both lost
      // precision and reported the wrong result type.
      let mut int_total = @big.BigInt::from_int64(0L)
      let mut float_total = 0.0
      let mut integral = true
      let mut saw_integer = false
      let mut any = false
      // SUM over HUGEINT is exact too, and it must be checked: DuckDB accumulates in 128 bits
      // and raises when the next addition leaves the range. A window aggregate over an
      // already-aggregated column is a common way to reach this (sum(sum(v)) OVER ()).
      let hugeint_min = integer_min_value(LogicalType::HugeInt)
      let hugeint_max = integer_max_value(LogicalType::HugeInt)
      for i = 0; i < rows.length(); i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let row = rows[i]
        match column.value_at(row) {
          Int(value) => {
            any = true
            saw_integer = true
            if !integral {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            int_total = int_total.add(@big.BigInt::from_int64(value))
          }
          HugeInt(value) => {
            any = true
            saw_integer = true
            if !integral {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            int_total = int_total.add(value)
            if int_total.compare(hugeint_min) < 0 ||
              int_total.compare(hugeint_max) > 0 {
              raise EngineError::InvalidInput(
                message="Overflow in HUGEINT addition",
              )
            }
          }
          Double(value) => {
            any = true
            if saw_integer {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            integral = false
            float_total = float_total + value
          }
          // FLOAT sums in DOUBLE, as DuckDB does: typeof(sum(FLOAT)) is DOUBLE and the
          // answer of 1.5::FLOAT + 2.5::FLOAT is 4.0.
          Float(value) => {
            any = true
            if saw_integer {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            integral = false
            float_total = float_total + value.to_double()
          }
          // UHUGEINT has no HUGEINT-sized exact sum: DuckDB declares SUM(UHUGEINT) DOUBLE
          // and accumulates in DOUBLE (measured: sum of (2^53+1, 1) is 9007199254740992,
          // i.e. each value is rounded to DOUBLE before it is added).
          UHugeInt(value) => {
            any = true
            if saw_integer {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            integral = false
            float_total = float_total + value.to_double()
          }
          // BOOLEAN is an integer source in DuckDB's SUM: TRUE counts as 1 and the answer
          // is HUGEINT (measured: sum of (true, false, true) is 2, typeof is HUGEINT).
          Bool(value) => {
            any = true
            saw_integer = true
            if !integral {
              raise EngineError::NotSupported(
                feature="SUM over mixed integer and floating values",
                detail="a column has one type; mixing them would force an approximation",
              )
            }
            int_total = int_total.add(
              @big.BigInt::from_int64(if value { 1L } else { 0L }),
            )
          }
          Null => ()
          _ =>
            raise EngineError::NotSupported(
              feature="SUM over non-numeric values",
              detail="only integer and double sums are implemented",
            )
        }
      }
      // SUM over no rows, or over only NULLs, is NULL rather than zero.
      if !any {
        Scalar::Null
      } else if integral {
        Scalar::HugeInt(int_total)
      } else {
        Scalar::Double(float_total)
      }
    }
    AggFunc::Avg => {
      let column = argument.unwrap()
      // AVG over DATE / TIMESTAMP / TIMESTAMPTZ is DuckDB's integer-exact rule, not a DOUBLE
      // average: the state is an INT128 sum of microseconds and the finalize rounds by the
      // remainder (see `avg_temporal`). DATE is included because DuckDB's AVG has no DATE
      // overload -- the argument is implicitly cast to TIMESTAMP -- so `avg(DATE)` returns
      // TIMESTAMP, which the binder declares too.
      if column.logical_type == Date ||
        column.logical_type == Timestamp ||
        column.logical_type == TimestampTz {
        return avg_temporal(column, rows)
      }
      // AVG over TIME is DuckDB's DiscreteAverageOperation over microseconds of the day, and
      // AVG over TIMETZ first normalises each WRITTEN time to UTC and averages those. Both keep
      // the argument's type (measured: `typeof(avg(TIME))` is TIME and `typeof(avg(TIMETZ))` is
      // TIME WITH TIME ZONE), so they cannot go through the DOUBLE path above. See
      // `avg_time_of_day` and `avg_time_with_zone`.
      if column.logical_type == Time {
        return avg_time_of_day(column, rows)
      }
      if column.logical_type == TimeTz {
        return avg_time_with_zone(column, rows)
      }
      if is_temporal_type(column.logical_type) {
        raise EngineError::NotSupported(
          feature="AVG over " + column.logical_type.sql_name(),
          detail="AVG over DATE, TIMESTAMP, TIMESTAMPTZ, TIME, TIME WITH TIME ZONE and INTERVAL is implemented; the other temporal units need their own conversion rule and are refused rather than computed in the wrong unit",
        )
      }
      // Same rule as SUM: an ordered AVG accumulates in the requested order. DuckDB does too
      // (checked against 2.0.1: the ordered average over (1e16, 1, 1, -1e16) is 0.5, the
      // unordered one is 0).
      let rows = ordered_group_rows(rows, order)
      // An interval average is DuckDB's fieldwise division. The rule was derived from, and
      // verified against, DuckDB 2.0.1 before it was implemented; see `avg_interval`.
      if column.logical_type == Interval {
        return avg_interval(column, rows)
      }
      match column.kind {
        Flat(ColumnData::Int32(values)) =>
          // Same rule as SUM: DATE shares the Int32 payload, and averaging day counts is a
          // plausible wrong number rather than a refusal.
          if column.offset == 0 && column.logical_type.is_integer() {
            return avg_int32(values, column.validity, rows)
          }
        Flat(ColumnData::Int64(values)) =>
          if column.offset == 0 && column.logical_type.is_integer() {
            return avg_int64(values, column.validity, rows)
          }
        Flat(ColumnData::Double(values)) =>
          if column.offset == 0 {
            return avg_double(values, column.validity, rows)
          }
        _ => ()
      }
      if column.logical_type == HugeInt {
        let hugeint_min = integer_min_value(LogicalType::HugeInt)
        let hugeint_max = integer_max_value(LogicalType::HugeInt)
        let mut sum = @big.BigInt::from_int64(0L)
        let mut count = 0L
        for i = 0; i < rows.length(); i = i + 1 {
          if (i & 2047) == 0 {
            check_active_cancel()
          }
          match column.value_at(rows[i]) {
            HugeInt(v) => {
              sum = sum.add(v)
              if sum.compare(hugeint_min) < 0 || sum.compare(hugeint_max) > 0 {
                raise EngineError::InvalidInput(
                  message="HUGEINT out of range in AVG",
                )
              }
              count = count + 1L
            }
            Null => ()
            _ => ()
          }
        }
        return if count == 0L {
          Scalar::Null
        } else {
          Scalar::Double(sum.to_double() / count.to_double())
        }
      }
      let mut total = 0.0
      let mut count = 0
      for i = 0; i < rows.length(); i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let row = rows[i]
        match numeric_value(column.value_at(row)) {
          Some(value) => {
            total = total + value
            count = count + 1
          }
          None => ()
        }
      }
      if count == 0 {
        Scalar::Null
      } else {
        Scalar::Double(total / count.to_double())
      }
    }
    AggFunc::Min | AggFunc::Max => {
      let column = argument.unwrap()
      let want_min = func == AggFunc::Min
      match column.kind {
        Flat(ColumnData::Int32(values)) =>
          // DATE shares Int32 and TIMESTAMP shares Int64; the generic path below returns the
          // properly TYPED value (Scalar::Date / Scalar::Timestamp) instead of a raw day or
          // microsecond count, so the fast path is integers only.
          if column.offset == 0 && column.logical_type.is_integer() {
            match min_max_int32(want_min, values, column.validity, rows) {
              Some(result) => return result
              None => return Scalar::Null
            }
          }
        Flat(ColumnData::Int64(values)) =>
          if column.offset == 0 && column.logical_type.is_integer() {
            match min_max_int64(want_min, values, column.validity, rows) {
              Some(result) => return result
              None => return Scalar::Null
            }
          }
        Flat(ColumnData::Double(values)) =>
          if column.offset == 0 {
            match min_max_double(want_min, values, column.validity, rows) {
              Some(result) => return result
              None => return Scalar::Null
            }
          }
        _ => ()
      }
      let mut best = Scalar::Null
      for i = 0; i < rows.length(); i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let row = rows[i]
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
                feature="MIN/MAX over this type",
                detail="only ordered scalar types are implemented",
              )
          }
          if (func == AggFunc::Min && ordering < 0) ||
            (func == AggFunc::Max && ordering > 0) {
            best = value
          }
        }
      }
      best
    }
  }
}

///|
/// `AVG(interval)`: DuckDB's fieldwise division, derived from and verified against DuckDB 2.0.1.
///
/// The sum keeps DuckDB's three independent fields, and the division is NOT a conversion to one
/// unit. A month remainder becomes 30 days and a day remainder becomes microseconds, each with its
/// own integer division, and the micros field keeps its own remainder instead of dropping it.
/// Written out, with `n` the number of non-NULL rows and all divisions truncating toward zero:
///
/// - `months_out = months / n`, `months_remainder = months % n`
/// - `days_out = days / n + (months_remainder * 30) / n`
/// - `days_remainder = days % n + (months_remainder * 30) % n`
/// - `micros_out = (days_remainder * 86400000000) / n + micros / n + micros % n`
///
/// Every term is a separate integer division, which is why a negative interval divides
/// symmetrically: DuckDB 2.0.1 answers `AVG` of (-1s, 0, 0) as `-00:00:00.333334`.
///
/// The `micros / n + micros % n` term is not a transcription error. DuckDB 2.0.1 answers `AVG` of
/// six rows summing to 1 second as `00:00:00.16667` -- 166670 microseconds, where correct
/// truncation gives 166666 and rounding gives 166667 -- and seven rows summing to 10 microseconds
/// as `00:00:00.000004`. Forty random (months, days, micros, n) combinations, including negative
/// fields, agree with the rule above field for field, and so do both interval steps of DuckDB's
/// own `test_avg.test`.
///
/// The micros field is deliberately NOT renormalised into days, because DuckDB does not
/// renormalise it either: `AVG` of 13 rows summing to 12 months 11 days 4.311985 seconds answers
/// `27 days 36:55:23.408616`, with a time part larger than a day.
fn avg_interval(
  column : Column,
  rows : Array[Int32],
) -> Scalar raise EngineError {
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
  if count == 0L {
    return Scalar::Null
  }
  let months_out = months / count
  let months_remainder = months % count
  let carried_days = interval_product(months_remainder, 30L, "month remainder")
  let days_out = days / count + carried_days / count
  let days_remainder = days % count + carried_days % count
  let carried_micros = interval_product(
    days_remainder, 86400000000L, "day remainder",
  )
  let micros_out = carried_micros / count + micros / count + micros % count
  // The output has to fit the storage fields DuckDB uses; a sum that does not is refused rather
  // than wrapped into a plausible interval.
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
  Scalar::Interval({
    months: months_out.to_int(),
    days: days_out.to_int(),
    micros: micros_out,
  })
}

///|
/// Add one interval field to a running sum, refusing rather than wrapping on overflow.
fn interval_sum_field(
  total : Int64,
  value : Int64,
  field : String,
) -> Int64 raise EngineError {
  match interval_checked_add(total, value) {
    Some(sum) => sum
    None =>
      raise EngineError::NotSupported(
        feature="AVG over INTERVAL",
        detail="the interval sum overflows the " + field + " field",
      )
  }
}

///|
/// Multiply an interval-field remainder, refusing rather than wrapping on overflow.
fn interval_product(
  value : Int64,
  factor : Int64,
  what : String,
) -> Int64 raise EngineError {
  match interval_checked_mul(value, factor) {
    Some(product) => product
    None =>
      raise EngineError::NotSupported(
        feature="AVG over INTERVAL",
        detail="the " +
          what +
          " overflows before it can be carried into the next field",
      )
  }
}

///|
/// `min(value, n)` / `max(value, n)`: the `n` smallest (or largest) non-NULL values as a
/// LIST.
///
/// The answer was checked against DuckDB 2.0.1: ascending for `min`, descending for `max`,
/// every value when the group holds fewer than `n`, and NULL (not an empty list) when the
/// group holds no non-NULL value. Equal values are indistinguishable in the output, so no tie
/// rule is needed here -- unlike `arg_max_n`/`arg_min_n`, which rank by a separate key.
fn extreme_n_values(
  column : Column,
  want_min : Bool,
  count : Int32,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let values : Array[Scalar] = []
  for row in rows {
    let value = column.value_at(row)
    if !value.is_null() {
      values.push(value)
    }
  }
  if values.is_empty() {
    return Scalar::Null
  }
  scalar_sort(values)
  let available = values.length()
  let take = if count.to_int() < available { count.to_int() } else { available }
  let out : Array[Scalar] = []
  if want_min {
    for i = 0; i < take; i = i + 1 {
      out.push(values[i])
    }
  } else {
    for i = 0; i < take; i = i + 1 {
      out.push(values[available - 1 - i])
    }
  }
  Scalar::List(out)
}

///|
/// `arg_max(value, key, n)` / `arg_min(value, key, n)`: the `n` values whose keys rank
/// highest (lowest).
///
/// The group's rows are ordered by `key` (descending for `arg_max`), rows with a NULL key or
/// value are dropped, and the first `n` values are the answer -- the same "earliest row wins"
/// rule the two-argument form documents, applied to a stable sort.
///
/// TIES ARE REFUSED, on purpose. DuckDB's output order for rows whose keys are equal is an
/// artifact of its internal heap, not a documented rule: against DuckDB 2.0.1, `arg_max(v, k,
/// 2)` over `(10, 9), (20, 9), (30, 9)` returned `[20, 10]`, the same call over four rows with
/// a key of 8 appended returned `[10, 20, 30]`, and `arg_max(v, k, 4)` over six equal-key rows
/// returned `[30, 40, 20, 10]`. No rule this engine could state reproduces that sequence, so a
/// group whose `n` selected keys are not distinct is refused by name instead of answered in a
/// guessed order.
fn arg_extreme_n_values(
  value_column : Column,
  key : Column?,
  want_max : Bool,
  count : Int32,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let key_column = match key {
    Some(column) => column
    None =>
      raise EngineError::Binder(
        message="arg_max/arg_min requires a value and a key argument",
      )
  }
  // `sort_index_array` is the stable merge sort the aggregate's own ORDER BY uses, so the
  // earliest row wins a tie exactly as it does for the two-argument form.
  let ordered = rows.copy()
  sort_index_array(ordered, [key_column], [want_max], [false])
  let out : Array[Scalar] = []
  let mut previous : Scalar = Scalar::Null
  let mut have_previous = false
  for row in ordered {
    if out.length() >= count.to_int() {
      break
    }
    let candidate_key = key_column.value_at(row)
    if candidate_key.is_null() {
      continue
    }
    let candidate_value = value_column.value_at(row)
    if candidate_value.is_null() {
      continue
    }
    if have_previous {
      let ordering = compare_scalars(candidate_key, previous) catch {
        _ =>
          raise EngineError::NotSupported(
            feature="arg_max/arg_min over this key type",
            detail="only ordered scalar key types are implemented",
          )
      }
      if ordering == 0 {
        raise EngineError::NotSupported(
          feature="arg_max/arg_min with a count over tied keys",
          detail="the output order for equal keys is an artifact of DuckDB's internal heap; only a group whose n selected keys are distinct is answered",
        )
      }
    }
    previous = candidate_key
    have_previous = true
    out.push(candidate_value)
  }
  if out.is_empty() {
    Scalar::Null
  } else {
    Scalar::List(out)
  }
}

///|
/// Whether the value is a FINITE FLOAT/DOUBLE (every other type has no infinity to exclude).
fn scalar_is_finite(value : Scalar) -> Bool {
  match value {
    Float(x) => {
      let d = Float::to_double(x)
      !(d != d) && !d.is_inf()
    }
    Double(d) => !(d != d) && !d.is_inf()
    _ => true
  }
}

///|
/// Whether a scalar is a NaN FLOAT/DOUBLE.
fn scalar_is_nan(value : Scalar) -> Bool {
  match value {
    Float(x) => {
      let d = Float::to_double(x)
      d != d
    }
    Double(d) => d != d
    _ => false
  }
}

///|
/// Order two non-NULL keys for the `*_nulls_last` aggregates.
///
/// NaN sorts after every finite value and before NULL, which the ordinary scalar comparison does
/// not express (it answers 0 for `NaN` against a finite number). Measured on 2.0.1:
/// `arg_min_nulls_last(id, val, 4)` over 0, NaN, -1, NULL returns [id(-1), id(0), id(NaN),
/// id(NULL)] and the max form returns [id(NaN), id(0), id(-1), id(NULL)].
fn nulls_last_key_compare(
  left : Scalar,
  right : Scalar,
) -> Int32 raise EngineError {
  let left_nan = scalar_is_nan(left)
  let right_nan = scalar_is_nan(right)
  if left_nan || right_nan {
    if left_nan && right_nan {
      return 0
    }
    return if left_nan { 1 } else { -1 }
  }
  compare_scalars(left, right)
}

///|
/// Raise the family's key-order refusal when a key cannot be compared at all.
fn nulls_last_key_compare_or_refuse(
  left : Scalar,
  right : Scalar,
) -> Int32 raise EngineError {
  nulls_last_key_compare(left, right) catch {
    _ =>
      raise EngineError::NotSupported(
        feature="arg_max_nulls_last/arg_min_nulls_last over this key type",
        detail="only ordered scalar key types are implemented",
      )
  }
}

///|
/// `arg_max_nulls_last(value, key)` / `arg_min_nulls_last(value, key)`.
///
/// A NULL key ranks after every non-NULL key but is still a row, unlike `arg_max`/`arg_min`
/// which skip it: a group whose greatest key is NULL answers that row's VALUE (measured:
/// `arg_max_nulls_last(arg, val)` over the test table's group 3, whose only key is NULL, is 1).
/// When every key is NULL the FIRST row's value is the answer (measured with three NULL-key
/// rows: both the min and the max form return the first row's value).
fn arg_extreme_nulls_last_value(
  value_column : Column,
  key : Column?,
  want_max : Bool,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let key_column = match key {
    Some(column) => column
    None =>
      raise EngineError::Binder(
        message="arg_max_nulls_last/arg_min_nulls_last requires a value and a key argument",
      )
  }
  let mut fallback = Scalar::Null
  let mut have_fallback = false
  let mut best_key = Scalar::Null
  let mut best_value = Scalar::Null
  let mut have_best = false
  for row in rows {
    let candidate_key = key_column.value_at(row)
    let candidate_value = value_column.value_at(row)
    if candidate_key.is_null() {
      // The first row in scan order is the answer when no key is non-NULL.
      if !have_fallback {
        fallback = candidate_value
        have_fallback = true
      }
      continue
    }
    if !have_best {
      best_key = candidate_key
      best_value = candidate_value
      have_best = true
      continue
    }
    let ordering = nulls_last_key_compare_or_refuse(candidate_key, best_key)
    // Only a strictly better key replaces the incumbent, so equal keys keep the earliest row.
    if (want_max && ordering > 0) || (!want_max && ordering < 0) {
      best_key = candidate_key
      best_value = candidate_value
    }
  }
  if have_best {
    best_value
  } else if have_fallback {
    fallback
  } else {
    Scalar::Null
  }
}

///|
/// The stable merge sort behind the LIST form, ordered by (key, NULLS LAST).
///
/// Written here rather than reused from the planner because the key order is this aggregate's
/// own: NaN after finite values, NULL after everything, and the direction flipped for the max
/// form. The sort is stable, which keeps equal keys in input order; a group whose SELECTED
/// non-NULL keys repeat is refused below because DuckDB's answer there is a heap artifact.
fn sort_nulls_last_rows(
  order : Array[Int32],
  key : Column,
  want_max : Bool,
) -> Unit {
  let n = order.length()
  if n <= 1 {
    return
  }
  let buffer : Array[Int32] = Array::make(n, 0)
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
        if compare_nulls_last_rows(key, want_max, order[left], order[right]) <=
          0 {
          buffer[out] = order[left]
          left = left + 1
        } else {
          buffer[out] = order[right]
          right = right + 1
        }
        out = out + 1
      }
      while left < middle {
        buffer[out] = order[left]
        left = left + 1
        out = out + 1
      }
      while right < end {
        buffer[out] = order[right]
        right = right + 1
        out = out + 1
      }
      start = start + 2 * width
    }
    for i = 0; i < n; i = i + 1 {
      order[i] = buffer[i]
    }
    width = width * 2
  }
}

///|
/// Compare two rows for `sort_nulls_last_rows`: NULL keys last in both directions.
fn compare_nulls_last_rows(
  key : Column,
  want_max : Bool,
  a_index : Int32,
  b_index : Int32,
) -> Int32 {
  let left = key.value_at(a_index)
  let right = key.value_at(b_index)
  let left_null = left.is_null()
  let right_null = right.is_null()
  if left_null && right_null {
    return 0
  }
  if left_null {
    return 1
  }
  if right_null {
    return -1
  }
  let ordering = nulls_last_key_compare(left, right) catch { _ => 0 }
  if want_max {
    -ordering
  } else {
    ordering
  }
}

///|
/// `arg_max_nulls_last(value, key, n)` / `arg_min_nulls_last(value, key, n)`.
///
/// The group's rows are ordered by key with NULLs last; the first `n` rows' VALUES are the
/// list. A NULL-key row still contributes its own value (measured: a NULL-key row whose value is
/// 30 appears as 30), and the list is shorter than `n` when the group has fewer rows -- it is not
/// padded with NULLs.
fn arg_extreme_nulls_last_values(
  value_column : Column,
  key : Column?,
  want_max : Bool,
  count : Int32,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let key_column = match key {
    Some(column) => column
    None =>
      raise EngineError::Binder(
        message="arg_max_nulls_last/arg_min_nulls_last requires a value and a key argument",
      )
  }
  if rows.is_empty() {
    return Scalar::Null
  }
  // Validate the key order once, before sorting, so an incomparable key type is refused by name
  // instead of being ordered by a swallowed error.
  let mut reference : Scalar = Scalar::Null
  let mut have_reference = false
  for row in rows {
    let candidate = key_column.value_at(row)
    if candidate.is_null() {
      continue
    }
    if !have_reference {
      reference = candidate
      have_reference = true
    } else {
      ignore(nulls_last_key_compare_or_refuse(candidate, reference))
    }
  }
  let ordered = rows.copy()
  sort_nulls_last_rows(ordered, key_column, want_max)
  let available = ordered.length()
  let take = if count.to_int() < available { count.to_int() } else { available }
  let out : Array[Scalar] = []
  let mut previous_key = Scalar::Null
  let mut have_previous = false
  // A single selected NULL-key row is unambiguous: there is nothing to order it against. Two or
  // more are ordered by DuckDB's heap, and the selected value then follows that order (measured:
  // four NULL-key rows inserted as 30, 10, 40, 20 come back as 40, 20, 10 -- neither insertion
  // order nor value order). That case is refused below; a NULL value is the same wherever the
  // row lands, which is why the corpus's NULL-valued rows are still answered.
  let mut selected_null_keys = 0
  let mut selected_null_key_has_value = false
  for i = 0; i < take; i = i + 1 {
    let row = ordered[i]
    let candidate_key = key_column.value_at(row)
    let candidate_value = value_column.value_at(row)
    if candidate_key.is_null() {
      selected_null_keys = selected_null_keys + 1
      if !candidate_value.is_null() {
        selected_null_key_has_value = true
      }
    } else {
      if have_previous {
        let ordering = nulls_last_key_compare_or_refuse(
          candidate_key, previous_key,
        )
        if ordering == 0 {
          raise EngineError::NotSupported(
            feature="arg_max/arg_min with a count over tied keys",
            detail="the output order for equal keys is an artifact of DuckDB's internal heap; only a group whose n selected keys are distinct is answered",
          )
        }
      }
      previous_key = candidate_key
      have_previous = true
    }
    out.push(candidate_value)
  }
  if selected_null_keys > 1 && selected_null_key_has_value {
    raise EngineError::NotSupported(
      feature="arg_max_nulls_last/arg_min_nulls_last over a NULL key with a non-NULL value",
      detail="two or more selected rows have a NULL key, and their order is an artifact of DuckDB's internal heap (measured: four NULL-key rows inserted as 30, 10, 40, 20 come back as 40, 20, 10); the value selected there is refused rather than guessed",
    )
  }
  Scalar::List(out)
}

///|
/// The indices of the `k` highest counts, with ties in first-occurrence order.
///
/// A stable merge sort of the candidate indices by count ALONE is what implements the tie rule:
/// the candidates are already in first-occurrence order, and a stable sort keeps equal counts in
/// that order. No value comparison happens anywhere here, which is what lets a LIST or STRUCT
/// argument be ranked without inventing an order on those types.
fn select_top_indices(counts : Array[Int32], k : Int32) -> Array[Int32] {
  let n = counts.length()
  let order : Array[Int32] = Array::makei(n, fn(i) { i })
  if n > 1 {
    let buffer : Array[Int32] = Array::make(n, 0)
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
          // `>` puts the larger count first; `<=` on ties would invert the stable order, so the
          // left run is kept on equal counts, which is exactly "first occurrence wins".
          if counts[order[left]] >= counts[order[right]] {
            buffer[out] = order[left]
            left = left + 1
          } else {
            buffer[out] = order[right]
            right = right + 1
          }
          out = out + 1
        }
        while left < middle {
          buffer[out] = order[left]
          left = left + 1
          out = out + 1
        }
        while right < end {
          buffer[out] = order[right]
          right = right + 1
          out = out + 1
        }
        start = start + 2 * width
      }
      for i = 0; i < n; i = i + 1 {
        order[i] = buffer[i]
      }
      width = width * 2
    }
  }
  let take = if k.to_int() < n { k.to_int() } else { n }
  let picked : Array[Int32] = []
  for i = 0; i < take; i = i + 1 {
    picked.push(order[i])
  }
  picked
}

///|
/// Group rows by the GROUP BY keys. NULL keys group together, as in SQL.
fn build_groups(
  rel : Relation,
  keys : Array[Column],
) -> Array[GroupState] raise EngineError {
  check_active_cancel()
  let groups : Array[GroupState] = []
  // Hash lookup instead of a linear scan: the previous version compared every row against every
  // existing group, which is O(rows x groups) and was the entire cost of GROUP BY.
  let index : Map[String, Int32] = Map([], capacity=64)
  for row = 0; row < rel.row_count; row = row + 1 {
    if (row & 2047) == 0 {
      check_active_cancel()
    }
    let combined = if keys.length() == 1 {
      // Single-column keys are the common case and the one the benchmark measures; render the
      // one value directly rather than building an array and joining it.
      keys[0].value_at(row).to_canonical_string()
    } else {
      let parts : Array[String] = []
      for key in keys {
        parts.push(key.value_at(row).to_canonical_string())
      }
      parts.join("|")
    }
    match index.get(combined) {
      Some(found) => {
        groups[found].rows.push(row)
        groups[found].size = groups[found].size + 1
      }
      None => {
        index.set(combined, groups.length())
        groups.push({ first_row: row, rows: [row], size: 1, })
      }
    }
  }
  groups
}

///|
/// Resolve GROUP BY expressions. P2 restricts them to plain column references.
///
/// The KEY a group is hashed and compared by is the expression's value under the collation that
/// governs it: an explicit `COLLATE` on the key, or -- when the key names none -- the session's
/// `default_collation`. Measured on 2.0.1: with `SET default_collation='nocase'`, GROUP BY over
/// ('a'),('A'),('b') answers one 'a' group with 2 rows. The second returned value says whether
/// the key was normalised, so the projection can answer the FIRST INPUT ROW's value rather than
/// the folded key (which is what the oracle does: `SELECT s, count(*) ... GROUP BY s` over
/// ('A'),('a') answers 'A', the first row's value).
fn group_key_columns(
  rel : Relation,
  group_by : Array[Expr],
) -> (Array[Column], Array[Bool]) raise EngineError {
  let keys : Array[Column] = []
  let folded : Array[Bool] = []
  let schema : Schema = {
    names: rel.names,
    types: rel.types,
    origins: None,
    collations: None,
  }
  for expr in group_by {
    let (key_expr, was_folded) = match collation_name_of(expr) {
      // An explicit COLLATE on the key decides; the session default does not apply on top of it.
      Some(name) => (apply_collation(expr, name), false)
      None =>
        match session_default_collation() {
          Some(name) => {
            let type_ = bind_expr(schema, expr).bound_type()
            if type_ == Varchar {
              (apply_collation(expr, name), true)
            } else if type_contains_varchar(type_) {
              raise nested_varchar_refusal("a GROUP BY key")
            } else {
              (expr, false)
            }
          }
          None => (expr, false)
        }
    }
    // Bound once, so an unknown grouping column is a binder error here rather than during the
    // hash build, and the name is not resolved again for every evaluation.
    keys.push(eval_bound(rel, bind_expr(schema, key_expr)))
    folded.push(was_folded)
  }
  (keys, folded)
}

///|
/// One aggregate lifted out of a larger select expression.
///
/// `lift_aggregates` records what to evaluate; the placeholder column stands in for its result
/// while the enclosing expression is evaluated over a one-row relation.
priv struct LiftedAggregate {
  func : AggFunc
  arg : Expr?
  extra : Expr?
  distinct : Bool
  order_by : Array[OrderKey]
  /// The call's FILTER clause, or `None` when it was written without one. It belongs to the
  /// aggregate, not to the enclosing expression, so it travels with the lifted call.
  filter : Expr?
  /// Whether the call was written with EXPORT_STATE, in which case the placeholder column holds
  /// the aggregate's STATE rather than its final value.
  exported : Bool
}

///|
/// The placeholder column name an aggregate is lifted into.
///
/// The leading underscores keep it out of reach of a user-written identifier: a plain
/// `approx_top_k` column cannot be named `__aggregate_0` by the SQL this engine parses.
fn aggregate_placeholder(index : Int32) -> String {
  "__aggregate_" + index.to_string()
}

///|
/// The rows of one group that a FILTER keeps: only those whose predicate is exactly TRUE.
///
/// FALSE and NULL both drop the row, which is SQL's WHERE rule and DuckDB's FILTER rule
/// (measured on 2.0.1: `count(*) FILTER (WHERE NULL)` is 0). Reading through `value_at` keeps
/// the offset handling in one place; the predicate column has one entry per INPUT row, and the
/// row indices are the relation's.
fn filtered_group_rows(keep : Column, rows : Array[Int32]) -> Array[Int32] {
  let kept : Array[Int32] = []
  for row in rows {
    match keep.value_at(row) {
      Bool(true) => kept.push(row)
      _ => ()
    }
  }
  kept
}

///|
/// Evaluate one aggregate call once per group.
///
/// Extracted from `execute_aggregate` so that an aggregate inside a larger expression is
/// evaluated by exactly the same code as a bare one: two paths that must agree are one path.
fn aggregate_values_over_groups(
  rel : Relation,
  func : AggFunc,
  arg : Expr?,
  extra : Expr?,
  distinct : Bool,
  order_by : Array[OrderKey],
  /// The call's `FILTER` clause, or `None` when it has none.
  filter : Expr?,
  groups : Array[GroupState],
  /// Whether the call was written with EXPORT_STATE: each group then produces the aggregate's
  /// STATE instead of its final value.
  exported~ : Bool = false,
) -> Array[Scalar] raise EngineError {
  // The argument column is evaluated once per query, not once per group. It used to be
  // re-evaluated inside the group loop, so 97 groups over 100 000 rows evaluated the whole
  // column 97 times -- the dominant cost of every grouped aggregate.
  let argument_column : Column? = aggregate_argument_column(rel, arg)
  // `arg_max`/`arg_min` compare a second expression, so it is evaluated once here for the same
  // reason: the key does not depend on the group, only the chosen row does. `approx_top_k`'s `k`
  // and the one-argument aggregates leave this `None` and pay nothing.
  let key_column : Column? = match extra {
    Some(inner) => Some(eval_expr(rel, inner))
    None => None
  }
  // The aggregate's own ORDER BY is evaluated once here for the same reason: the keys order the
  // group's INPUT, and the key columns do not depend on the group. Binding them here means an
  // unknown column in the clause fails before any group runs.
  let order : GroupOrder? = if order_by.length() == 0 {
    None
  } else {
    let columns : Array[Column] = []
    let descending : Array[Bool] = []
    let nulls_first : Array[Bool] = []
    for key in order_by {
      let schema : Schema = {
        names: rel.names,
        types: rel.types,
        origins: None,
        collations: None,
      }
      // An explicit COLLATE on the key decides the sort value; otherwise the session's
      // default_collation normalises a plain VARCHAR key, exactly as the query-level ORDER BY
      // does (measured on 2.0.1: `list(s ORDER BY s)` over ('a'),('A'),('b') under
      // `default_collation='nocase'` answers [a, A, b], not the binary [A, a, b]).
      let explicitly_collated = match collation_name_of(key.expr) {
        Some(_) => true
        None => false
      }
      let key_expr = if explicitly_collated {
        collation_key_expr(key.expr)
      } else {
        key.expr
      }
      let bound = bind_expr(schema, key_expr)
      let bound = if explicitly_collated {
        bound
      } else {
        default_collation_bound(Some(key_expr), bound)
      }
      columns.push(eval_bound(rel, bound))
      descending.push(key.descending)
      // DuckDB's default, oracle-checked: NULLS LAST in both directions.
      nulls_first.push(
        match key.nulls_first {
          Some(value) => value
          None => false
        },
      )
    }
    Some({ columns, descending, nulls_first, })
  }
  // The FILTER predicate is one column for the whole relation, evaluated once -- exactly like the
  // argument and the ORDER BY keys, and for the same reason: it does not depend on the group, so
  // evaluating it per group would re-run it once per group. A row is kept only when the predicate
  // is exactly TRUE: FALSE and NULL both drop it, which is SQL's WHERE rule and DuckDB's FILTER
  // rule (measured on 2.0.1: `count(*) FILTER (WHERE NULL)` is 0). The coercion to BOOLEAN is
  // the binder's `coerce_to_boolean`, so `FILTER (WHERE 1)` keeps rows exactly as `WHERE 1` does.
  let filter_column : Column? = match filter {
    Some(predicate) => {
      let bound = coerce_to_boolean(
        bind_expr(
          {
            names: rel.names,
            types: rel.types,
            origins: None,
            collations: None,
          },
          predicate,
        ),
        "FILTER condition",
      )
      Some(eval_bound(rel, bound))
    }
    None => None
  }
  let values : Array[Scalar] = []
  for g = 0; g < groups.length(); g = g + 1 {
    if (g & 2047) == 0 {
      check_active_cancel()
    }
    let group = groups[g]
    // The rows this aggregate reads: the group's own rows, minus the ones the FILTER drops. The
    // filtered list is what the DISTINCT deduplication, the aggregate's ORDER BY and the state
    // export all see, so there is one place where a row can disappear.
    let rows : Array[Int32] = match filter_column {
      Some(keep) => filtered_group_rows(keep, group.rows)
      None => group.rows
    }
    let size = if filter_column is Some(_) { rows.length() } else { group.size }
    // FIRST/LAST are order-insensitive to DISTINCT in a way the dedup below is not: the
    // boundary row is chosen from the whole group, and removing a repeated value can only
    // remove a COPY of a row that the boundary rule already ranks equally. Measured on 2.0.1:
    // `last(DISTINCT i)` over (1),(2),(1) is 1 and over (0),(1),(2),(0),(1),(2),(0) is 0 --
    // the LAST INPUT row, not the last first-occurrence (2); `first(DISTINCT i)` is likewise
    // the first input row. So the modifier is accepted and leaves the boundary alone, which
    // also lets the aggregate's own ORDER BY apply to a DISTINCT call.
    if distinct && func != AggFunc::First && func != AggFunc::Last {
      // `DISTINCT` keeps the first row of each distinct non-NULL value and aggregates those
      // rows. Every other supported aggregate is order-insensitive, so deduplicating by value
      // is the same as deduplicating by row.
      let seen : Map[String, Unit] = Map([])
      let kept : Array[Int32] = []
      match argument_column {
        Some(column) =>
          for row in rows {
            match column.value_at(row) {
              Null => ()
              value => {
                let key = value.to_canonical_string()
                if !seen.contains(key) {
                  seen[key] = ()
                  kept.push(row)
                }
              }
            }
          }
        None => ()
      }
      // The ORDER BY is passed through: the binder refuses DISTINCT with an ORDER BY for every
      // aggregate whose answer deduplication could change EXCEPT FIRST/LAST and LIST, and for
      // LIST it has already checked that the ORDER BY key IS the argument. Sorting the kept
      // rows by that key is therefore the defined order of the distinct values.
      values.push(
        group_aggregate_value(
          argument_column,
          key_column,
          func,
          kept,
          kept.length(),
          order,
          exported~,
        ),
      )
    } else {
      values.push(
        group_aggregate_value(
          argument_column,
          key_column,
          func,
          rows,
          size,
          order,
          exported~,
        ),
      )
    }
  }
  values
}

///|
/// The AGGREGATE_STATE type an EXPORT_STATE call produces.
fn exported_state_type(
  rel : Relation,
  func : AggFunc,
  arg : Expr?,
  extra : Expr?,
) -> LogicalType raise EngineError {
  let arg_type = match aggregate_argument_type(rel, arg) {
    Some(type_) => type_
    None => LogicalType::Null
  }
  let kind = match aggregate_kind_of_func(func) {
    Some(kind) => kind
    None =>
      raise EngineError::NotSupported(
        feature="EXPORT_STATE over " + aggregate_sql_name(func),
        detail="this aggregate's state is a hash table, a sort buffer or a set of distinct values rather than a value this engine can publish; the aggregates with a measured state value are count, sum, min, max, avg, fsum and favg",
      )
  }
  check_state_argument(kind, arg_type)
  aggregate_state_type(
    kind,
    arg_type,
    aggregate_result_type_from(
      func,
      Some(arg_type),
      extra_type=aggregate_argument_type(rel, extra),
    ),
  )
}

///|
/// One group's value for an aggregate: its final answer, or its exported STATE.
///
/// The two differ only in the last step (finalize vs intermediate), so routing them through one
/// function keeps the DISTINCT handling, the ordering and the argument columns identical.
fn group_aggregate_value(
  argument : Column?,
  key : Column?,
  func : AggFunc,
  rows : Array[Int32],
  size : Int32,
  order : GroupOrder?,
  exported~ : Bool,
) -> Scalar raise EngineError {
  if exported {
    aggregate_state_of_group(func, argument, key, rows, size, order)
  } else {
    eval_aggregate(argument, key, func, rows, size, order)
  }
}

///|
/// Whether an aggregate argument is the star marker `a.*`.
///
/// The parser keeps `a.*` as a column reference named `*` carried with its qualifier, because
/// `count(a.*)` is the ONE expression position where DuckDB accepts a qualified star. Every
/// other aggregate rejects the marker in the binder, before any value is read.
fn is_star_argument(expr : Expr) -> Bool {
  match expr {
    Column(name~, ..) => name == "*"
    _ => false
  }
}

///|
/// The evaluated argument column of an aggregate, or `None` when the call has no argument.
///
/// `count(a.*)` contributes NO column: DuckDB answers it exactly as `count(*)` does (measured on
/// 2.0.1: over a 1x3 cross join `count(t.*)` is 3, and over `(VALUES (1, NULL)) t(a, b)` it is 1
/// -- the row count, not a count of non-NULL columns). Evaluating the marker as a column would
/// have failed with a missing-column error instead.
fn aggregate_argument_column(
  rel : Relation,
  arg : Expr?,
) -> Column? raise EngineError {
  match arg {
    Some(inner) =>
      if is_star_argument(inner) {
        None
      } else {
        Some(eval_expr(rel, inner))
      }
    None => None
  }
}

///|
/// The TYPE of an aggregate's argument, or `None` when it has none (`COUNT(*)`, `COUNT(a.*)`).
fn aggregate_argument_type(
  rel : Relation,
  arg : Expr?,
) -> LogicalType? raise EngineError {
  match arg {
    Some(inner) =>
      if is_star_argument(inner) {
        None
      } else {
        Some(infer_expr_type(rel, inner))
      }
    None => None
  }
}

///|
/// Rewrite an expression so that every aggregate in it becomes a placeholder column reference.
///
/// `found` collects the aggregates in first-appearance order. This is the whole of "an aggregate
/// inside a scalar expression": the aggregate keeps running through `eval_aggregate`, and the
/// enclosing expression keeps running through `eval_expr`; only the interface between them is new.
fn lift_aggregates(expr : Expr, found : Array[LiftedAggregate]) -> Expr {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    // A lambda body's aggregate belongs to the enclosing group, like one anywhere else in a
    // scalar expression: its result is lifted to a placeholder column the body then reads as a
    // constant per element. The binder has already rejected an aggregate that names a lambda
    // parameter (DuckDB: "aggregate functions cannot reference lambda parameters").
    Lambda(params~, body~) => Lambda(params~, body=lift_aggregates(body, found))
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
      found.push({
        func,
        arg,
        extra,
        distinct,
        order_by,
        filter,
        exported: false,
      })
      Column(name=aggregate_placeholder(found.length() - 1), qualifier=None)
    }
    // EXPORT_STATE is consumed here: the marker's MEANING is that the placeholder holds the
    // state, which exported records, so the rewritten expression needs no marker of its own.
    ExportState(expr~) =>
      match expr {
        Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
          found.push({
            func,
            arg,
            extra,
            distinct,
            order_by,
            filter,
            exported: true,
          })
          Column(name=aggregate_placeholder(found.length() - 1), qualifier=None)
        }
        _ => ExportState(expr=lift_aggregates(expr, found))
      }
    Unary(op~, operand~) => Unary(op~, operand=lift_aggregates(operand, found))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=lift_aggregates(left, found),
        right=lift_aggregates(right, found),
      )
    Cast(expr~, target~) => Cast(expr=lift_aggregates(expr, found), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=lift_aggregates(expr, found), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=lift_aggregates(expr, found), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=lift_aggregates(expr, found),
        other=lift_aggregates(other, found),
        negated~,
      )
    Call(name~, args~, named~) =>
      Call(
        name~,
        args=args.map(fn(a) { lift_aggregates(a, found) }),
        named=named.map(fn(entry) {
          let (field_name, field_value) = entry
          (field_name, lift_aggregates(field_value, found))
        }),
      )
    Case(conditions~, results~, else_~) => {
      let lifted_else = match else_ {
        Some(value) => Some(lift_aggregates(value, found))
        None => None
      }
      Case(
        conditions=conditions.map(fn(c) { lift_aggregates(c, found) }),
        results=results.map(fn(r) { lift_aggregates(r, found) }),
        else_=lifted_else,
      )
    }
    ListLiteral(elements~) =>
      ListLiteral(elements=elements.map(fn(e) { lift_aggregates(e, found) }))
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(fn(field) {
          let (name, value) = field
          (name, lift_aggregates(value, found))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=lift_aggregates(expr, found), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(operand=lift_aggregates(operand, found), recursive~, max_depth~)
    // A window call is lifted by the planner, not here. Leaving the node in place means the
    // grouped path binds it and `bind_expr` refuses it by name, instead of this pass silently
    // rewriting it into a column reference the aggregate could not produce.
    Window(..) => expr
    Literal(..) | Column(..) | SequenceCall(..) | UnpackStar(..) => expr
  }
}

///|
/// Execute a grouped or whole-relation aggregation.
///
/// Without GROUP BY there is one implicit group, which on empty input still yields exactly
/// one row: `SELECT count(*)` over nothing is 0 and `SELECT sum(x)` over nothing is NULL.
fn execute_aggregate(
  rel : Relation,
  items : Array[SelectItem],
  group_by : Array[Expr],
) -> Relation raise EngineError {
  check_active_cancel()
  let (keys, folded_keys) = group_key_columns(rel, group_by)
  let groups = if keys.length() == 0 {
    // `count(*)` needs the size, not the indices: listing 100 000 of them only to take the
    // length was the last remaining O(n) in the plan.
    if counts_without_rows(items) {
      [{ first_row: 0, rows: [], size: rel.row_count, }]
    } else {
      let rows : Array[Int32] = []
      for row = 0; row < rel.row_count; row = row + 1 {
        if (row & 2047) == 0 {
          check_active_cancel()
        }
        rows.push(row)
      }
      [{ first_row: 0, rows, size: rel.row_count, }]
    }
  } else {
    build_groups(rel, keys)
  }
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let data : Array[Array[Scalar]] = []
  let mut position = 0
  for item in items {
    check_active_cancel()
    match item {
      Star | StarExpr(..) =>
        raise EngineError::NotSupported(
          feature="SELECT * with GROUP BY",
          detail="list the grouped columns explicitly in P2",
        )
      Item(expr~, as_name~) => {
        let name = match as_name {
          Some(value) => value
          None => default_output_name(expr, position)
        }
        match expr {
          Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
            let values = aggregate_values_over_groups(
              rel, func, arg, extra, distinct, order_by, filter, groups,
            )
            // The result type comes from the same rule the binder uses. This match used to be a
            // second copy whose catch-all took the argument's type, so QUANTILE_CONT over a
            // non-DOUBLE column was labelled with the argument's type and its interpolated value
            // was lost: 0 for an INTEGER column, NULL for a DECIMAL one.
            let type_ = aggregate_result_type_from(
              func,
              aggregate_argument_type(rel, arg),
              extra_type=aggregate_argument_type(rel, extra),
            )
            names.push(name)
            types.push(type_)
            data.push(values)
          }
          Column(name=column_name, ..) => {
            let mut matched : Int32? = None
            for i = 0; i < group_by.length(); i = i + 1 {
              match group_by[i] {
                Column(name=key_name, ..) =>
                  if key_name.to_lower() == column_name.to_lower() {
                    matched = Some(i)
                  }
                _ => ()
              }
            }
            match matched {
              Some(index) => {
                let i = index.to_int()
                // Under a session default collation the key column holds the NORMALISED value,
                // while the oracle projects the FIRST INPUT ROW's original value (measured:
                // `SELECT s, count(*) ... GROUP BY s` over ('A'),('a') answers 'A'). Evaluating
                // the written key expression over the input rows gives that original value.
                let values : Array[Scalar] = []
                if folded_keys[i] {
                  let original = eval_bound(
                    rel,
                    bind_expr(
                      {
                        names: rel.names,
                        types: rel.types,
                        origins: None,
                        collations: None,
                      },
                      group_by[i],
                    ),
                  )
                  for group in groups {
                    values.push(original.value_at(group.first_row))
                  }
                  names.push(name)
                  types.push(original.logical_type)
                  data.push(values)
                } else {
                  let column = keys[i]
                  for group in groups {
                    values.push(column.value_at(group.first_row))
                  }
                  // The item's OWN name: an alias must survive grouping, and an internal name
                  // (the grouped stage of a window query) is what the window clause refers to.
                  names.push(name)
                  types.push(column.logical_type)
                  data.push(values)
                }
              }
              None =>
                raise EngineError::Binder(
                  message="column '" +
                    column_name +
                    "' must appear in the GROUP BY clause or be used in an aggregate",
                )
            }
          }
          // A bare `sum(x) EXPORT_STATE` select item: the column holds the state, at the state's
          // own type. An EXPORT_STATE over anything but an aggregate call is refused by name.
          ExportState(expr~) =>
            match expr {
              Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
                let type_ = exported_state_type(rel, func, arg, extra)
                let values = aggregate_values_over_groups(
                  rel,
                  func,
                  arg,
                  extra,
                  distinct,
                  order_by,
                  filter,
                  groups,
                  exported=true,
                )
                names.push(name)
                types.push(type_)
                data.push(values)
              }
              _ =>
                raise EngineError::NotSupported(
                  feature="EXPORT_STATE on a non-aggregate call",
                  detail="EXPORT_STATE publishes an AGGREGATE's intermediate state; DuckDB's parser accepts the marker after any call and ignores it for a scalar, but this engine will not silently drop a marker that changes what the expression means",
                )
            }
          // A collated select item is the group key in disguise: the collation decides which
          // rows share a group, and DuckDB's VALUE for that item is the first input value of
          // the uncollated expression (measured: `s COLLATE NOCASE` over ('a'),('A') answers
          // 'a', not the folded key). It is allowed only when the matching normalised key is
          // actually one of the group keys; otherwise it is the ordinary ungrouped-column
          // rejection rather than a plausible first row.
          Call(name=call_name, args~, ..) if call_name == collate_node_name &&
            args.length() == 2 => {
            let inner = args[0]
            let collation = match args[1] {
              Literal(value=String(text), ..) => text
              _ => ""
            }
            let key_expr = apply_collation(inner, collation)
            let mut is_key = false
            for group in group_by {
              // The written group entry may still be the `COLLATE` node (this pass, not a
              // caller, is what normalises group keys), so compare against its normalised form.
              if select_exprs_equivalent(key_expr, collation_key_expr(group)) {
                is_key = true
              }
            }
            if !is_key {
              raise EngineError::Binder(
                message="collated select item is not one of the GROUP BY keys",
              )
            }
            let column = eval_bound(
              rel,
              bind_expr(
                {
                  names: rel.names,
                  types: rel.types,
                  origins: None,
                  collations: None,
                },
                inner,
              ),
            )
            let values : Array[Scalar] = []
            for group in groups {
              values.push(column.value_at(group.first_row))
            }
            names.push(name)
            types.push(column.logical_type)
            data.push(values)
          }
          other => {
            let bound = bind_expr(
              {
                names: rel.names,
                types: rel.types,
                origins: None,
                collations: None,
              },
              other,
            )
            // Binding can answer an expression without executing anything: `typeof(<aggregate>)`
            // folds to a literal from the aggregate's type, and must keep answering even where
            // running the aggregate is impossible. Only an expression that still needs its
            // aggregates evaluated is lifted.
            let already_decided = match bound {
              BLiteral(_, _) => true
              _ => false
            }
            let lifted : Array[LiftedAggregate] = []
            let rewritten = if contains_aggregate(other) && !already_decided {
              lift_aggregates(other, lifted)
            } else {
              other
            }
            if lifted.length() > 0 {
              // `list_sort(approx_top_k(x, 2))`, `abs(sum(x))`, `sum(x) + 1`: each aggregate is
              // evaluated once per group, bound to a placeholder column, and the enclosing
              // expression is then evaluated over a ONE-ROW relation holding those columns. That
              // is what makes the enclosing function run on the aggregate's RESULT rather than on
              // input rows, and it needs no second evaluator.
              let lifted_names : Array[String] = []
              let lifted_types : Array[LogicalType] = []
              let per_group : Array[Array[Scalar]] = []
              for i = 0; i < lifted.length(); i = i + 1 {
                lifted_names.push(aggregate_placeholder(i))
                lifted_types.push(
                  if lifted[i].exported {
                    exported_state_type(
                      rel,
                      lifted[i].func,
                      lifted[i].arg,
                      lifted[i].extra,
                    )
                  } else {
                    aggregate_result_type_from(
                      lifted[i].func,
                      aggregate_argument_type(rel, lifted[i].arg),
                      extra_type=aggregate_argument_type(rel, lifted[i].extra),
                    )
                  },
                )
                per_group.push(
                  aggregate_values_over_groups(
                    rel,
                    lifted[i].func,
                    lifted[i].arg,
                    lifted[i].extra,
                    lifted[i].distinct,
                    lifted[i].order_by,
                    lifted[i].filter,
                    groups,
                    exported=lifted[i].exported,
                  ),
                )
              }
              let values : Array[Scalar] = []
              let mut out_type : LogicalType = LogicalType::Null
              for g = 0; g < groups.length(); g = g + 1 {
                let columns : Array[Column] = []
                for i = 0; i < lifted.length(); i = i + 1 {
                  let one : Array[Scalar] = []
                  one.push(per_group[i][g])
                  columns.push(column_from_scalars(lifted_types[i], one))
                }
                let single : Relation = {
                  names: lifted_names,
                  types: lifted_types,
                  columns,
                  row_count: 1,
                }
                let result = eval_expr(single, rewritten)
                out_type = result.logical_type
                values.push(result.value_at(0))
              }
              // The ALIAS, not the expression text: an output column called `ordered` must be
              // named `ordered` here as well as in plan_output_names, or a derived table's
              // schema and its materialised relation disagree and the outer query cannot find
              // the column it was told exists.
              names.push(name)
              types.push(out_type)
              data.push(values)
            } else {
              let column = eval_bound(rel, bound)
              let values : Array[Scalar] = []
              for group in groups {
                let first = column.value_at(group.first_row)
                let first_text = first.to_canonical_string()
                for row in group.rows {
                  let candidate = column.value_at(row)
                  // A plain VARCHAR select expression under a session default collation is
                  // constant when its NORMALISED text is: the group's rows differ only in a
                  // way the collation calls equal, and DuckDB projects the first row's original
                  // value (measured: `s || 'x'` over ('a'),('A') grouped under nocase answers
                  // 'ax' with count 2).
                  let same = match (first, candidate) {
                    (Scalar::String(a_text), Scalar::String(b_text)) =>
                      if column.logical_type == Varchar &&
                        session_default_collation() is Some(_) {
                        session_fold_text(a_text) == session_fold_text(b_text)
                      } else {
                        candidate.to_canonical_string() == first_text
                      }
                    _ => candidate.to_canonical_string() == first_text
                  }
                  if !same {
                    // A distinct message from the old blanket refusal, so a measurement can
                    // tell "still refused" from "accepted but not constant".
                    raise EngineError::Binder(
                      message="expression is not constant within the group",
                    )
                  }
                }
                values.push(first)
              }
              names.push(name)
              types.push(column.logical_type)
              data.push(values)
            }
          }
        }
      }
    }
    position = position + 1
  }
  // `data` is column-major here: one array per output column, already in group order.
  Relation::from_columns(names, types, data)
}

///|
/// Exact HUGEINT sum over Int32 rows, without constructing a Scalar per row.
///
/// Accumulates in `Int64` and only falls back to `BigInt` on overflow. Adding to a `BigInt` per
/// row allocates per row, which cost more than the Scalar it replaced; the fallback keeps the
/// result exact while making the common case allocation-free.
///
/// Returns `None` when every row in the group is NULL, which is SQL's NULL rather than zero.
fn sum_int32_exact(
  values : FixedArray[Int32],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar? raise EngineError {
  let mut total = 0L
  let mut any = false
  let mut overflow = false
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      any = true
      let value = values[row.to_int()].to_int64()
      if (value > 0L && total > 9223372036854775807L - value) ||
        (value < 0L && total < -9223372036854775807L - 1L - value) {
        overflow = true
        break
      }
      total = total + value
    }
  }
  if !any {
    return None
  }
  if !overflow {
    return Some(Scalar::HugeInt(@big.BigInt::from_int64(total)))
  }
  // Rare: the sum genuinely exceeds 64 bits, so redo it exactly.
  let mut wide = @big.BigInt::from_int64(0L)
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      wide = wide.add(@big.BigInt::from_int64(values[row.to_int()].to_int64()))
    }
  }
  Some(Scalar::HugeInt(wide))
}

///|
/// SUM over a DECIMAL column: the unscaled integers are added exactly and the scale is carried
/// unchanged, which is DuckDB's rule (SUM(DECIMAL(p,s)) is DECIMAL(38,s)). An exact sum that
/// needs more than 38 digits is an overflow error, never a truncated or rounded value; SUM over
/// no rows, or only NULLs, is NULL.
fn sum_decimal_exact(
  column : Column,
  rows : Array[Int32],
  scale : Int32,
) -> Scalar raise EngineError {
  let mut total = @big.BigInt::from_int64(0L)
  let mut any = false
  for row in rows {
    match column.value_at(row) {
      Decimal(unscaled, _) => {
        any = true
        total = total.add(unscaled)
      }
      Null => ()
      _ =>
        raise EngineError::NotSupported(
          feature="SUM over non-numeric values",
          detail="only integer, double and decimal sums are implemented",
        )
    }
  }
  if !any {
    Scalar::Null
  } else {
    if decimal_digit_count(total) > 38 {
      raise EngineError::InvalidInput(
        message="Overflow in SUM of DECIMAL: the exact sum needs more than 38 digits",
      )
    }
    Scalar::Decimal(total, scale)
  }
}

///|
/// SUM over a BIGNUM column: exact BigInt addition, and the result stays BIGNUM.
///
/// DuckDB 2.0.1 declares SUM(BIGNUM) BIGNUM (measured: typeof(sum(x)) is BIGNUM and the
/// corpus's 100-digit sums reproduce every digit) and refuses a sum whose magnitude no longer
/// fits the type's 8 388 607 data bytes with `Out of Range Error: Overflow/Underflow in Bignum
/// Operation`. The limit is checked here on the magnitude's byte count so a sum that DuckDB
/// rejects can never come back as an arbitrarily long plausible integer.
fn sum_bignum_exact(
  column : Column,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let mut total = @big.BigInt::from_int64(0L)
  let mut any = false
  for row in rows {
    match column.value_at(row) {
      Bignum(v) => {
        any = true
        total = total.add(v)
      }
      Null => ()
      _ =>
        raise EngineError::Internal(
          message="SUM over a BIGNUM column received a non-BIGNUM value",
        )
    }
  }
  if !any {
    return Scalar::Null
  }
  bignum_bounded(total)
}

///|
/// Exact HUGEINT sum over Int64 rows, with the same 64-bit fast path.
fn sum_int64_exact(
  values : FixedArray[Int64],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar? raise EngineError {
  let mut total = 0L
  let mut any = false
  let mut overflow = false
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      any = true
      let value = values[row.to_int()]
      if (value > 0L && total > 9223372036854775807L - value) ||
        (value < 0L && total < -9223372036854775807L - 1L - value) {
        overflow = true
        break
      }
      total = total + value
    }
  }
  if !any {
    return None
  }
  if !overflow {
    return Some(Scalar::HugeInt(@big.BigInt::from_int64(total)))
  }
  let mut wide = @big.BigInt::from_int64(0L)
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      wide = wide.add(@big.BigInt::from_int64(values[row.to_int()]))
    }
  }
  Some(Scalar::HugeInt(wide))
}

///|
/// MIN or MAX over an Int32 column, without a Scalar per row.
fn min_max_int32(
  want_min : Bool,
  values : FixedArray[Int32],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar? raise EngineError {
  let mut found = false
  let mut best = 0
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      let value = values[row.to_int()]
      if !found || (if want_min { value < best } else { value > best }) {
        found = true
        best = value
      }
    }
  }
  if found {
    Some(Scalar::Int(best.to_int64()))
  } else {
    None
  }
}

///|
fn min_max_int64(
  want_min : Bool,
  values : FixedArray[Int64],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar? raise EngineError {
  let mut found = false
  let mut best = 0L
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      let value = values[row.to_int()]
      if !found || (if want_min { value < best } else { value > best }) {
        found = true
        best = value
      }
    }
  }
  if found {
    Some(Scalar::Int(best))
  } else {
    None
  }
}

///|
fn min_max_double(
  want_min : Bool,
  values : FixedArray[Double],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar? raise EngineError {
  let mut found = false
  let mut best = 0.0
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      let value = values[row.to_int()]
      if !found || (if want_min { value < best } else { value > best }) {
        found = true
        best = value
      }
    }
  }
  if found {
    Some(Scalar::Double(best))
  } else {
    None
  }
}

///|
/// AVG over a DATE, TIMESTAMP or TIMESTAMPTZ column.
///
/// DuckDB 2.0.1 has ONE implementation for these (extension/core_functions/aggregate/algebraic/
/// avg.cpp, TimestampAverageOperation over DiscreteAverageOperation), and it is reproduced here
/// step by step rather than approximated:
///
/// * the state is an exact INT128 sum of the values in MICROSECONDS (a DATE is
///   86 400 000 000 micros per day) and a count, so 400 000 timestamps around the year 2000
///   cannot overflow the way an Int64 accumulator would;
/// * a non-finite value (the unit's INT64/INT32 infinity sentinel) is not summed: the state
///   remembers which infinity it saw. A run that saw both answers NULL (DuckDB's NaN analogue);
///   one infinity alone answers that infinity;
/// * finalize is `q = trunc(sum / count)`, `r = sum % count` and
///   `result = q + (r > count / 2)`. The remainder carries the dividend's sign, so a negative
///   remainder never adds: measured on the 2.0.0 lane, whose finite arithmetic is the same code,
///   avg of (3us,0) is 1us, of (-8us,0,0) is -2us and of (2us,0,0) is 1us. That asymmetry is
///   DuckDB's own rule, not a rounding choice made here.
///
/// The result type follows the argument: DATE and TIMESTAMP answer TIMESTAMP, TIMESTAMPTZ
/// answers TIMESTAMPTZ. `avg(DATE)` is a TIMESTAMP because DuckDB's AVG function set has no DATE
/// overload, so the DATE is implicitly cast to TIMESTAMP before the aggregate runs.
fn avg_temporal(
  column : Column,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let out_type = column.logical_type
  let micros_per_day = 86400000000L
  let mut total = @big.BigInt::from_int64(0L)
  let mut count = 0L
  let mut saw_positive_infinity = false
  let mut saw_negative_infinity = false
  for row in rows {
    let value = column.value_at(row)
    let micros = match value {
      Null => continue
      Date(days) => {
        if days == date_infinity_days {
          saw_positive_infinity = true
          continue
        }
        if days == date_neg_infinity_days {
          saw_negative_infinity = true
          continue
        }
        @big.BigInt::from_int64(days.to_int64()).mul(
          @big.BigInt::from_int64(micros_per_day),
        )
      }
      Timestamp(units) =>
        if units == temporal_infinity {
          saw_positive_infinity = true
          continue
        } else if units == temporal_neg_infinity {
          saw_negative_infinity = true
          continue
        } else {
          @big.BigInt::from_int64(units)
        }
      Temporal(kind=TimestampTzMicros, value=units, ..) =>
        if units == temporal_infinity {
          saw_positive_infinity = true
          continue
        } else if units == temporal_neg_infinity {
          saw_negative_infinity = true
          continue
        } else {
          @big.BigInt::from_int64(units)
        }
      _ =>
        raise EngineError::Internal(
          message="AVG over a temporal column received a value that is not temporal",
        )
    }
    total = total.add(micros)
    count = count + 1L
  }
  // The two sentinels are NOT symmetric: +infinity is Int64's maximum and -infinity is its
  // minimum, so `-temporal_infinity` would be one microsecond short of -infinity and render as
  // a finite BC timestamp. Measured: that wrong value is exactly what a naive negation produced.
  let infinity_scalar = fn(positive : Bool) {
    let sentinel = if positive {
      temporal_infinity
    } else {
      temporal_neg_infinity
    }
    if out_type == TimestampTz {
      Scalar::Temporal(kind=TimestampTzMicros, value=sentinel, offset=0)
    } else {
      Scalar::Timestamp(sentinel)
    }
  }
  // Both infinities have no average, exactly as +inf and -inf average to NaN for DOUBLE.
  if saw_positive_infinity && saw_negative_infinity {
    return Scalar::Null
  }
  if saw_positive_infinity {
    return infinity_scalar(true)
  }
  if saw_negative_infinity {
    return infinity_scalar(false)
  }
  if count == 0L {
    return Scalar::Null
  }
  // DuckDB divides the INT128 sum by the count with C++'s truncating DivMod and then adds one
  // when the (dividend-signed) remainder exceeds count/2. Taking the absolute value here makes
  // the quotient and remainder independent of the BigInt library's negative-division convention.
  let zero = @big.BigInt::from_int64(0L)
  let negative_total = total.compare(zero) < 0
  let magnitude = if negative_total { total.neg() } else { total }
  let divisor = @big.BigInt::from_int64(count)
  let quotient = magnitude.div(divisor)
  let remainder = magnitude.mod(divisor)
  let mut result = if negative_total { quotient.neg() } else { quotient }
  if !negative_total &&
    remainder.compare(@big.BigInt::from_int64(count / 2L)) > 0 {
    result = result.add(@big.BigInt::from_int64(1L))
  }
  let micros = result.to_int64()
  if out_type == TimestampTz {
    Scalar::Temporal(kind=TimestampTzMicros, value=micros, offset=0)
  } else {
    Scalar::Timestamp(micros)
  }
}

///|
/// DuckDB's integer average finalize: `q = trunc(sum / n)`, `r = sum % n` and
/// `answer = q + (r > n / 2)`. The remainder carries the dividend's sign, so the round-up arm
/// only applies to a non-negative sum; every caller here sums time-of-day counts, which are
/// non-negative.
///
/// Shared by AVG over TIME and AVG over TIMETZ; `avg_temporal` spells the same arithmetic out
/// inline because it also has to handle the two infinity sentinels.
fn avg_count_rounded(total : @big.BigInt, count : Int64) -> Int64 {
  let zero = @big.BigInt::from_int64(0L)
  let negative_total = total.compare(zero) < 0
  let magnitude = if negative_total { total.neg() } else { total }
  let divisor = @big.BigInt::from_int64(count)
  let quotient = magnitude.div(divisor)
  let remainder = magnitude.mod(divisor)
  let mut result = if negative_total { quotient.neg() } else { quotient }
  if !negative_total &&
    remainder.compare(@big.BigInt::from_int64(count / 2L)) > 0 {
    result = result.add(@big.BigInt::from_int64(1L))
  }
  result.to_int64()
}

///|
/// `AVG(time)`: the arithmetic mean of the microseconds since midnight, rounded by DuckDB's
/// integer-average rule (see `avg_count_rounded`). The result is a TIME, not a DOUBLE.
///
/// Measured on 2.0.1: avg of (00:00:00.000000, 00:00:00.000000, 00:00:00.000002) is
/// 00:00:00.000001 (sum 2, count 3: remainder 2 > 1 rounds up), while avg of
/// (00:00:00.000001, 00:00:00.000002) is 00:00:00.000001 (sum 3, count 2: remainder 1 is not
/// greater than 1). The values do not wrap at midnight during the average: avg of
/// (23:59:59.999999, 23:59:59.999999, 00:00:00) is 15:59:59.999999.
fn avg_time_of_day(
  column : Column,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let mut total = @big.BigInt::from_int64(0L)
  let mut count = 0L
  for row in rows {
    match column.value_at(row) {
      Null => ()
      Temporal(kind=TimeMicros, value=micros, ..) => {
        total = total.add(@big.BigInt::from_int64(micros))
        count = count + 1L
      }
      _ =>
        raise EngineError::Internal(
          message="AVG over TIME read a value that is not a time",
        )
    }
  }
  if count == 0L {
    return Scalar::Null
  }
  Scalar::Temporal(
    kind=TimeMicros,
    value=avg_count_rounded(total, count),
    offset=0,
  )
}

///|
/// `AVG(timetz)`: first normalise every written (local time, offset) pair to a UTC
/// time-of-day, then average those microseconds. The answer is a TIMETZ at offset +00, which is
/// the written offset of a normalised value.
///
/// Measured: DuckDB 2.0.1's own `test_avg.test` inserts
/// `00:00:00+1559, 00:00:00+1558, 02:30:00, 02:30:00+04, 02:30:00+04:30, 02:30:00+04:30:45,
/// 16:15:03.123456, 02:30:00+1200, 02:30:00-1200, 24:00:00-1558, 24:00:00-1559` plus a NULL and
/// expects `14:44:56.193041+00`. Subtracting each written offset from its local time (and
/// wrapping into [00:00, 24:00) -- `00:00:00+1559` becomes 08:01 and `24:00:00-1559` becomes
/// 15:59) sums to 584058.123456 seconds over 11 values, and the integer average of that is
/// exactly 14:44:56.193041. The corpus value is authoritative: the local 2.0.0 binary renders
/// unqualified TIMETZ through its +09 session zone, which is why its printed answer differs.
///
/// The result type is TIMETZ because DuckDB's AVG function set has a TIMETZ overload that
/// returns TIMETZ; the offset of the answer is the normalised (UTC) offset, which is 0 here.
fn avg_time_with_zone(
  column : Column,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let micros_per_second = 1000000L
  let micros_per_day = micros_per_second * 86400L
  let mut total = @big.BigInt::from_int64(0L)
  let mut count = 0L
  for row in rows {
    match column.value_at(row) {
      Null => ()
      Temporal(kind=TimeTzMicros, value=local_value, offset~) => {
        let utc = local_value - offset.to_int64() * micros_per_second
        let remainder = utc % micros_per_day
        let normalised = if remainder < 0L {
          remainder + micros_per_day
        } else {
          remainder
        }
        total = total.add(@big.BigInt::from_int64(normalised))
        count = count + 1L
      }
      _ =>
        raise EngineError::Internal(
          message="AVG over TIME WITH TIME ZONE read a value that is not a timetz",
        )
    }
  }
  if count == 0L {
    return Scalar::Null
  }
  Scalar::Temporal(
    kind=TimeTzMicros,
    value=avg_count_rounded(total, count),
    offset=0,
  )
}

///|
/// AVG over an Int32 column: one pass, no Scalar per row.
fn avg_int32(
  values : FixedArray[Int32],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  // DuckDB accumulates the integer sum EXACTLY and converts once, at the end: its average state
  // holds an INT128 value, and finalize is value/count in DOUBLE. Adding each row as a DOUBLE
  // instead (the previous rule here) loses the low bits of a sum above 2^53, so
  // avg over (9007199254740993, 1) came back one ULP low while the exported state's finalize
  // -- and the oracle -- answer 4503599627370497.
  match sum_int32_exact(values, validity, rows) {
    Some(HugeInt(total)) => {
      let mut count = 0L
      for i = 0; i < rows.length(); i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        if validity.is_valid(rows[i]) {
          count = count + 1L
        }
      }
      if count == 0L {
        Scalar::Null
      } else {
        Scalar::Double(total.to_double() / count.to_double())
      }
    }
    _ => Scalar::Null
  }
}

///|
fn avg_int64(
  values : FixedArray[Int64],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  // Same exact accumulation as avg_int32, and for the same measured reason.
  match sum_int64_exact(values, validity, rows) {
    Some(HugeInt(total)) => {
      let mut count = 0L
      for i = 0; i < rows.length(); i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        if validity.is_valid(rows[i]) {
          count = count + 1L
        }
      }
      if count == 0L {
        Scalar::Null
      } else {
        Scalar::Double(total.to_double() / count.to_double())
      }
    }
    _ => Scalar::Null
  }
}

///|
fn avg_double(
  values : FixedArray[Double],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar raise EngineError {
  let mut total = 0.0
  let mut count = 0
  for i = 0; i < rows.length(); i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let row = rows[i]
    if validity.is_valid(row) {
      total = total + values[row.to_int()]
      count = count + 1
    }
  }
  if count == 0 {
    Scalar::Null
  } else {
    Scalar::Double(total / count.to_double())
  }
}

///|
/// Whether every item is `count(*)`, which needs a size rather than a row list.
fn counts_without_rows(items : Array[SelectItem]) -> Bool {
  if items.length() == 0 {
    return false
  }
  for item in items {
    match item {
      // A FILTER clause disqualifies the shortcut even for `count(*)`: the answer is then the
      // number of rows the predicate KEEPS, which needs the rows and not the table's size. The
      // predicate could also advance a sequence (`FILTER (nextval('s') > 0)`), so reading no
      // rows would advance it a different number of times than DuckDB.
      Item(expr=Aggregate(func=AggFunc::Count, arg=None, filter=None, ..), ..) =>
        ()
      _ => return false
    }
  }
  true
}

///|
/// In-place quicksort over Doubles, used by the exact quantile.
fn quick_sort(values : Array[Double], low : Int32, high : Int32) -> Unit {
  if low >= high {
    return
  }
  let pivot = values[(low + high) / 2]
  let mut i = low
  let mut j = high
  while i <= j {
    while values[i] < pivot {
      i = i + 1
    }
    while values[j] > pivot {
      j = j - 1
    }
    if i <= j {
      let swap = values[i]
      values[i] = values[j]
      values[j] = swap
      i = i + 1
      j = j - 1
    }
  }
  quick_sort(values, low, j)
  quick_sort(values, i, high)
}

///|
/// Whether the aggregate's own ORDER BY names a DESCENDING order.
///
/// The percentile family is measured in the direction the clause names: `quantile_cont` and
/// `percentile_disc` over 0..100 at 0.25 answer 25.0 / 25 when ascending and 75.0 / 75 when the
/// clause is DESC (measured on 2.0.1, and pinned by the corpus's "ORDER BY DESC" steps). A call
/// without the clause has no order and is measured ascending. NULLS FIRST/LAST cannot change the
/// answer: NULL values are not part of the quantile at all.
fn aggregate_order_descending(order : GroupOrder?) -> Bool {
  match order {
    Some(spec) => spec.descending.length() > 0 && spec.descending[0]
    None => false
  }
}

///|
/// The group's non-NULL values in the aggregate's own ORDER BY order, or `None` for an empty
/// (or all-NULL) group.
///
/// One sort serves every fraction, which is why the percentile LIST forms share this helper with
/// the scalar ones instead of re-sorting once per percentile.
fn ordered_quantile_values(
  column : Column,
  rows : Array[Int32],
  order : GroupOrder?,
) -> Array[Scalar]? raise EngineError {
  let collected : Array[Scalar] = []
  for row in rows {
    // A NULL cell's payload is unspecified, so its validity is checked before the value is read.
    if column.validity.is_valid(row) {
      let value = column.value_at(row)
      if !value.is_null() {
        collected.push(value)
      }
    }
  }
  if collected.is_empty() {
    return None
  }
  let sorted = collected.copy()
  scalar_sort(sorted)
  if aggregate_order_descending(order) {
    let reversed : Array[Scalar] = []
    for i = sorted.length() - 1; i >= 0; i = i - 1 {
      reversed.push(sorted[i])
    }
    Some(reversed)
  } else {
    Some(sorted)
  }
}

///|
/// The interpolating percentiles of `column` over `rows` in the aggregate's order, or `None` for
/// an empty group.
///
/// This is the body `quantile_cont` and `percentile_cont`, scalar and list, share. A DECIMAL
/// argument keeps its own exact type -- the exact-quantile path refuses a percentile the DECIMAL
/// cannot hold rather than rounding it -- and every other convertible type is averaged in DOUBLE,
/// which is what DuckDB declares for them. The types that cannot be converted exactly are refused
/// by name: collecting only the floating variants once made `quantile_cont(decimal_col, 0.5)`
/// return NULL for a non-empty group, a value no computation produced.
fn quantile_cont_values(
  column : Column,
  rows : Array[Int32],
  percentiles : Array[Double],
  order : GroupOrder?,
  call~ : String,
) -> Array[Scalar]? raise EngineError {
  let descending = aggregate_order_descending(order)
  if column.logical_type is Decimal(_, _) {
    let ordered = match ordered_quantile_values(column, rows, order) {
      Some(values) => values
      None => return None
    }
    let values : Array[Scalar] = []
    for percentile in percentiles {
      values.push(
        exact_quantile_sorted(ordered, percentile, column.logical_type, call~),
      )
    }
    return Some(values)
  }
  let convertible = match column.logical_type {
    Null | TinyInt | SmallInt | Integer | BigInt | HugeInt | Float | Double =>
      true
    _ => false
  }
  if !convertible {
    raise EngineError::NotSupported(
      feature=call + " over " + column.logical_type.sql_name(),
      detail=call +
        " returns DOUBLE and does not convert this type to one; approx_quantile keeps the argument's exact type",
    )
  }
  let collected : Array[Double] = []
  for row in rows {
    if column.validity.is_valid(row) {
      match column.value_at(row) {
        Double(v) => collected.push(v)
        Int(v) => collected.push(v.to_double())
        Float(v) => collected.push(v.to_double())
        _ => ()
      }
    }
  }
  let n = collected.length()
  if n == 0 {
    return None
  }
  // Exact: sort the group, then interpolate between the two neighbouring values.
  let sorted = collected.copy()
  quick_sort(sorted, 0, n - 1)
  let ordered = if descending {
    // Descending order is the ascending order reversed; the interpolation rule is the same,
    // applied to the order the clause names.
    let reversed : Array[Double] = []
    for i = n - 1; i >= 0; i = i - 1 {
      reversed.push(sorted[i])
    }
    reversed
  } else {
    sorted
  }
  let values : Array[Scalar] = []
  for percentile in percentiles {
    let position = percentile * (n - 1).to_double()
    let low = position.to_int()
    if low >= n - 1 {
      values.push(Scalar::Double(ordered[n - 1]))
    } else {
      let fraction = position - low.to_double()
      values.push(
        Scalar::Double(
          ordered[low] + fraction * (ordered[low + 1] - ordered[low]),
        ),
      )
    }
  }
  Some(values)
}

///|
/// The discrete rank of `percentile` in a group of `n` values: `ceil(p * n) - 1`, clamped to the
/// group's first and last positions.
///
/// Measured on DuckDB 2.0.0 for every `p` in 0.1..0.9 across n in 3..20, and pinned by the
/// corpus's DESC boundary steps. The obvious alternative `floor(p * (n - 1))` is WRONG: for six
/// values it answers 2800 at p = 0.5 where DuckDB answers 2900, and 2800 at p = 0.75 where DuckDB
/// answers 2600.
fn quantile_disc_index(percentile : Double, n : Int32) -> Int32 {
  if n <= 0 {
    return 0
  }
  let raw = (percentile * n.to_double()).ceil().to_int() - 1
  if raw < 0 {
    0
  } else if raw >= n {
    n - 1
  } else {
    raw
  }
}

///|
/// The discrete percentiles of `column` over `rows` in the aggregate's order, as the argument's
/// own values, or `None` for an empty group.
///
/// Values are returned exactly as stored, so a BIGINT argument answers BIGINTs and a VARCHAR one
/// answers strings, matching DuckDB's `percentile_disc` overloads.
fn quantile_disc_values(
  column : Column,
  rows : Array[Int32],
  percentiles : Array[Double],
  order : GroupOrder?,
) -> Array[Scalar]? raise EngineError {
  let ordered = match ordered_quantile_values(column, rows, order) {
    Some(values) => values
    None => return None
  }
  let n = ordered.length()
  let values : Array[Scalar] = []
  for percentile in percentiles {
    values.push(ordered[quantile_disc_index(percentile, n).to_int()])
  }
  Some(values)
}

///|
/// Rounds to the nearest integer with ties to EVEN, the rule `approx_quantile` uses when the
/// argument's type cannot hold the interpolation.
///
/// Measured on 2.0.1: over INTEGER (1),(2),(3),(4) the quantiles at 0.25/0.5/0.75 are 2/2/4 --
/// 1.5 rounds up to 2, 2.5 rounds down to the even 2, and 3.5 rounds up to the even 4.
fn round_half_to_even(value : Double) -> Double {
  let lower = value.floor()
  let fraction = value - lower
  if fraction > 0.5 {
    return lower + 1.0
  }
  if fraction < 0.5 {
    return lower
  }
  if lower % 2.0 == 0.0 {
    lower
  } else {
    lower + 1.0
  }
}

///|
/// The `approx_quantile` value of an already-sorted group at `percentile`.
///
/// Measured on 2.0.1, the position is `p * n - 0.5` CLAMPED into the group, not `quantile_cont`'s
/// `p * (n - 1)`: the quantiles of (1),(2),(3),(4) at 0.25/0.5/0.75 are 2/2/4 (not 1.75/2.5/3.25),
/// and (0),(1),(2),(3) at the same fractions are 0.5/1.5/2.5. FLOAT and DOUBLE keep the exact
/// interpolation; a type whose domain has no value between two neighbours rounds the
/// interpolation with ties to even (see `round_half_to_even`).
fn approx_quantile_sorted(
  sorted : Array[Scalar],
  percentile : Double,
  logical_type : LogicalType,
) -> Scalar raise EngineError {
  let n = sorted.length()
  let position = percentile * n.to_double() - 0.5
  if position <= 0.0 {
    return sorted[0]
  }
  if position >= (n - 1).to_double() {
    return sorted[n - 1]
  }
  let low = position.to_int()
  let fraction = position - low.to_double()
  let left = sorted[low]
  let right = sorted[low + 1]
  if fraction == 0.0 {
    return left
  }
  match (left, right) {
    (Double(a), Double(b)) => Scalar::Double(a + fraction * (b - a))
    (Float(a), Float(b)) =>
      Scalar::Float(
        Float::from_double(
          a.to_double() + fraction * (b.to_double() - a.to_double()),
        ),
      )
    _ =>
      match approx_quantile_rounded(left, right, fraction) {
        Some(value) => value
        None =>
          raise EngineError::NotSupported(
            feature="approx_quantile over " +
              logical_type.sql_name() +
              " between two distinct values",
            detail="the interpolated quantile has no value in this type; this engine rounds only the domains it can hold exactly (integers, DECIMAL, DATE, TIMESTAMP)",
          )
      }
  }
}

///|
/// The value's position in its own integer domain, which is what the interpolation runs over.
fn approx_quantile_domain_value(value : Scalar) -> Double? {
  match value {
    Int(v) => Some(v.to_double())
    Date(v) => Some(v.to_double())
    Timestamp(v) => Some(v.to_double())
    Temporal(value~, ..) => Some(value.to_double())
    Decimal(unscaled, _) => Some(unscaled.to_double())
    HugeInt(v) => Some(v.to_double())
    UHugeInt(v) => Some(v.to_double())
    _ => None
  }
}

///|
/// The rounded interpolation between two neighbours of an exact type, or `None` when the type
/// has no integer domain this engine can round exactly.
fn approx_quantile_rounded(
  left : Scalar,
  right : Scalar,
  fraction : Double,
) -> Scalar? {
  let a = approx_quantile_domain_value(left)
  let b = approx_quantile_domain_value(right)
  match (a, b) {
    (Some(a), Some(b)) => {
      // A temporal interpolation runs in DOUBLE, which is what DuckDB does: measured on 2.0.1,
      // `approx_quantile` at 0.5 over ('infinity'::TIMESTAMP), ('-infinity'::TIMESTAMP) answers
      // the epoch, i.e. the overflow-free midpoint of the two Int64 payloads. An EXACT integer or
      // DECIMAL interpolation past 2^53 has no measured rule (a Double cannot carry the
      // neighbours), so that one is refused rather than rounded from an inexact neighbour.
      let temporal = match left {
        Date(_) => true
        Timestamp(_) => true
        Temporal(..) => true
        _ => false
      }
      if !temporal &&
        (a.abs() > 9007199254740992.0 || b.abs() > 9007199254740992.0) {
        None
      } else {
        let rounded = round_half_to_even(a + fraction * (b - a))
        match left {
          Int(_) => Some(Scalar::Int(rounded.to_int64()))
          Date(_) => Some(Scalar::Date(rounded.to_int()))
          Timestamp(_) => Some(Scalar::Timestamp(rounded.to_int64()))
          Temporal(kind~, offset~, ..) =>
            Some(Scalar::Temporal(kind~, value=rounded.to_int64(), offset~))
          Decimal(_, scale) =>
            Some(
              Scalar::Decimal(
                @big.BigInt::from_int64(rounded.to_int64()),
                scale,
              ),
            )
          HugeInt(_) =>
            Some(Scalar::HugeInt(@big.BigInt::from_int64(rounded.to_int64())))
          UHugeInt(_) =>
            Some(Scalar::UHugeInt(@big.BigInt::from_int64(rounded.to_int64())))
          _ => None
        }
      }
    }
    _ => None
  }
}

///|
/// Whether `approx_quantile` has a measured order for this type: the numeric family and the
/// temporal types it interpolates in their own unit.
fn approx_quantile_orderable(logical_type : LogicalType) -> Bool {
  match logical_type {
    Null
    | Date
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs => true
    _ => logical_type.is_numeric()
  }
}

///|
/// The interpolation step of `exact_quantile_scalar`, over an already-sorted group.
///
/// Split out so the list form sorts a group once and interpolates every percentile from it.
fn exact_quantile_sorted(
  sorted : Array[Scalar],
  percentile : Double,
  logical_type : LogicalType,
  call~ : String,
) -> Scalar raise EngineError {
  let n = sorted.length()
  let position = percentile * (n - 1).to_double()
  let low = position.to_int()
  if low >= n - 1 {
    return sorted[n - 1]
  }
  let fraction = position - low.to_double()
  let left = sorted[low]
  let right = sorted[low + 1]
  if fraction == 0.0 {
    return left
  }
  match (left, right) {
    (Double(a), Double(b)) => Scalar::Double(a + fraction * (b - a))
    (Float(a), Float(b)) =>
      Scalar::Float(
        Float::from_double(
          a.to_double() + fraction * (b.to_double() - a.to_double()),
        ),
      )
    _ =>
      if compare_scalars(left, right) == 0 {
        // Interpolating between two equal values is exact: the result is that value.
        left
      } else {
        raise EngineError::NotSupported(
          feature=call +
            " between two distinct " +
            logical_type.sql_name() +
            " values",
          detail="the exact quantile falls between them and this type cannot hold it; only a percentile that lands on a value, or between equal neighbours, is returned",
        )
      }
  }
}

///|
/// Stable merge sort of Scalars by `compare_scalars`; raises for a type this engine cannot order.
///
/// A sort that quietly treated an incomparable pair as equal would make the quantile depend on the
/// order the rows happened to arrive in, so the error is propagated instead of swallowed. Merge
/// sort rather than insertion sort because one group can hold a whole table.
fn scalar_sort(values : Array[Scalar]) -> Unit raise EngineError {
  let n = values.length()
  if n <= 1 {
    return
  }
  let buffer : Array[Scalar] = Array::make(n, values[0])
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
        // `<= 0` keeps the left run first on ties, which is what makes this stable.
        if compare_scalars(values[left], values[right]) <= 0 {
          buffer[out] = values[left]
          left = left + 1
        } else {
          buffer[out] = values[right]
          right = right + 1
        }
        out = out + 1
      }
      while left < middle {
        buffer[out] = values[left]
        left = left + 1
        out = out + 1
      }
      while right < end {
        buffer[out] = values[right]
        right = right + 1
        out = out + 1
      }
      start = start + 2 * width
    }
    for i = 0; i < n; i = i + 1 {
      values[i] = buffer[i]
    }
    width = width * 2
  }
}
