///|
/// Whether an expression contains an aggregate call.
pub fn contains_aggregate(expr : Expr) -> Bool {
  match expr {
    Aggregate(..) => true
    Call(args~, ..) => args.iter().any(fn(a) { contains_aggregate(a) })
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
    Cast(expr~, ..) => contains_aggregate(expr)
    IsNull(expr~, ..) => contains_aggregate(expr)
    ListLiteral(elements~) =>
      elements.iter().any(fn(e) { contains_aggregate(e) })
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
/// Evaluate one aggregate over one group.
fn eval_aggregate(
  argument : Column?,
  key : Column?,
  func : AggFunc,
  rows : Array[Int32],
  size : Int32,
) -> Scalar raise EngineError {
  if func != AggFunc::Count && argument is None {
    raise EngineError::Binder(message="this aggregate requires an argument")
  }
  match func {
    AggFunc::QuantileCont(percentile) =>
      match argument {
        None => Scalar::Null
        Some(column) => {
          // `quantile_cont` is declared to return DOUBLE, which is why the argument is converted to
          // one. That is exact for FLOAT/DOUBLE and for integers up to 2^53; it cannot represent a
          // DECIMAL(38,2), and collecting only the floating variants left
          // `quantile_cont(decimal_col, 0.5)` returning NULL for a non-empty group -- a value that
          // no computation produced, reported as an answer. The types this cannot convert exactly
          // are refused by name instead; `approx_quantile` keeps the argument's exact type.
          let convertible = match column.logical_type {
            Null
            | TinyInt
            | SmallInt
            | Integer
            | BigInt
            | HugeInt
            | Float
            | Double => true
            _ => false
          }
          if !convertible {
            raise EngineError::NotSupported(
              feature="quantile_cont over " + column.logical_type.sql_name(),
              detail="quantile_cont returns DOUBLE and does not convert this type to one; approx_quantile keeps the argument's exact type",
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
            Scalar::Null
          } else {
            // Exact: sort the group, then interpolate between the two neighbouring values.
            let sorted = collected.copy()
            quick_sort(sorted, 0, n - 1)
            let position = percentile * (n - 1).to_double()
            let low = position.to_int()
            if low >= n - 1 {
              Scalar::Double(sorted[n - 1])
            } else {
              let fraction = position - low.to_double()
              Scalar::Double(
                sorted[low] + fraction * (sorted[low + 1] - sorted[low]),
              )
            }
          }
        }
      }
    AggFunc::ApproxQuantile(percentile) =>
      match argument {
        None => Scalar::Null
        Some(column) => {
          // SEMANTIC DEVIATION, stated loudly on purpose:
          //
          // DuckDB's `approx_quantile` is a t-digest sketch; its contract is an APPROXIMATE
          // quantile, and it may differ from the exact one. This implementation returns the EXACT
          // quantile -- sort the group, then interpolate at `p`, the definition `quantile_cont`
          // uses -- and keeps the argument's type instead of forcing DOUBLE, so a DECIMAL argument
          // produces the exact DECIMAL. The name still says "approx"; the answer is better than the
          // name promises, and never worse, but it is not the sketch DuckDB computes, and a caller
          // depending on DuckDB's exact sketch values or on the approximation's behaviour under
          // ties must not assume they match. Recorded in docs/HANDOFF.md.
          let ordered = match column.logical_type {
            Null => true
            type_ => type_.is_numeric()
          }
          if !ordered {
            raise EngineError::NotSupported(
              feature="approx_quantile over " + column.logical_type.sql_name(),
              detail="only numeric arguments are implemented; the exact quantile needs an order this type does not have yet",
            )
          }
          let collected : Array[Scalar] = []
          for row in rows {
            if column.validity.is_valid(row) {
              let value = column.value_at(row)
              if !value.is_null() {
                collected.push(value)
              }
            }
          }
          if collected.is_empty() {
            Scalar::Null
          } else {
            exact_quantile_scalar(collected, percentile, column.logical_type)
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
    AggFunc::Sum => {
      let column = argument.unwrap()
      // Typed fast path: integer sums are the common case and the generic path builds a Scalar
      // for every row only to add it up and discard it.
      match column.kind {
        Flat(ColumnData::Int32(values)) =>
          match sum_int32_exact(values, column.validity, rows) {
            Some(result) => return result
            None => return Scalar::Null
          }
        Flat(ColumnData::Int64(values)) =>
          match sum_int64_exact(values, column.validity, rows) {
            Some(result) => return result
            None => return Scalar::Null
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
      for row in rows {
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
      // DuckDB averages the three fields with its own remainder rules (a month remainder is
      // 30 days, a day remainder becomes microseconds). That rule has not been verified for
      // the general case, so an interval average is refused instead of approximated.
      if column.logical_type == Interval {
        raise EngineError::NotSupported(
          feature="AVG over INTERVAL",
          detail="interval averages need DuckDB's fieldwise division rules, which are not implemented",
        )
      }
      match column.kind {
        Flat(ColumnData::Int32(values)) =>
          return avg_int32(values, column.validity, rows)
        Flat(ColumnData::Int64(values)) =>
          return avg_int64(values, column.validity, rows)
        Flat(ColumnData::Double(values)) =>
          return avg_double(values, column.validity, rows)
        _ => ()
      }
      let mut total = 0.0
      let mut count = 0
      for row in rows {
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
          match min_max_int32(want_min, values, column.validity, rows) {
            Some(result) => return result
            None => return Scalar::Null
          }
        Flat(ColumnData::Int64(values)) =>
          match min_max_int64(want_min, values, column.validity, rows) {
            Some(result) => return result
            None => return Scalar::Null
          }
        Flat(ColumnData::Double(values)) =>
          match min_max_double(want_min, values, column.validity, rows) {
            Some(result) => return result
            None => return Scalar::Null
          }
        _ => ()
      }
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
/// Group rows by the GROUP BY keys. NULL keys group together, as in SQL.
fn build_groups(rel : Relation, keys : Array[Column]) -> Array[GroupState] {
  let groups : Array[GroupState] = []
  // Hash lookup instead of a linear scan: the previous version compared every row against every
  // existing group, which is O(rows x groups) and was the entire cost of GROUP BY.
  let index : Map[String, Int32] = Map([], capacity=64)
  for row = 0; row < rel.row_count; row = row + 1 {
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
fn group_key_columns(
  rel : Relation,
  group_by : Array[Expr],
) -> Array[Column] raise EngineError {
  let keys : Array[Column] = []
  let schema : Schema = { names: rel.names, types: rel.types, }
  for expr in group_by {
    match expr {
      // Bound once, so an unknown grouping column is a binder error here rather than during
      // the hash build, and the name is not resolved again for every evaluation.
      _ => keys.push(eval_bound(rel, bind_expr(schema, expr)))
    }
  }
  keys
}

///|
/// Execute a grouped or whole-relation aggregation.
///
/// Without GROUP BY there is one implicit group, which on empty input still yields exactly
/// one row: `SELECT count(*)` over nothing is 0 and `SELECT sum(x)` over nothing is NULL.
pub fn execute_aggregate(
  rel : Relation,
  items : Array[SelectItem],
  group_by : Array[Expr],
) -> Relation raise EngineError {
  let keys = group_key_columns(rel, group_by)
  let groups = if keys.length() == 0 {
    // `count(*)` needs the size, not the indices: listing 100 000 of them only to take the
    // length was the last remaining O(n) in the plan.
    if counts_without_rows(items) {
      [{ first_row: 0, rows: [], size: rel.row_count, }]
    } else {
      let rows : Array[Int32] = []
      for row = 0; row < rel.row_count; row = row + 1 {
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
    match item {
      Star =>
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
          Aggregate(func~, arg~, extra~, distinct~) => {
            // The argument column is evaluated once per query, not once per group. It used to be
            // re-evaluated inside the group loop, so 97 groups over 100 000 rows evaluated the
            // whole column 97 times -- the dominant cost of every grouped aggregate.
            let argument_column : Column? = match arg {
              Some(inner) => Some(eval_expr(rel, inner))
              None => None
            }
            // `arg_max`/`arg_min` compare a second expression, so it is evaluated once here
            // for the same reason: the key does not depend on the group, only the chosen row
            // does. One-argument aggregates leave this `None` and pay nothing.
            let key_column : Column? = match extra {
              Some(inner) => Some(eval_expr(rel, inner))
              None => None
            }
            let values : Array[Scalar] = []
            for group in groups {
              if distinct {
                // `DISTINCT` keeps the first row of each distinct non-NULL value and aggregates
                // those rows. Every supported aggregate is order-insensitive, so deduplicating
                // by value is the same as deduplicating by row.
                let seen : Map[String, Unit] = Map([])
                let kept : Array[Int32] = []
                match argument_column {
                  Some(column) =>
                    for row in group.rows {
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
                values.push(
                  eval_aggregate(
                    argument_column,
                    key_column,
                    func,
                    kept,
                    kept.length(),
                  ),
                )
              } else {
                values.push(
                  eval_aggregate(
                    argument_column,
                    key_column,
                    func,
                    group.rows,
                    group.size,
                  ),
                )
              }
            }
            // The result type comes from the same rule the binder uses. This match used to be a
            // second copy whose catch-all took the argument's type, so QUANTILE_CONT over a
            // non-DOUBLE column was labelled with the argument's type and its interpolated value
            // was lost: 0 for an INTEGER column, NULL for a DECIMAL one.
            let type_ = aggregate_result_type_from(
              func,
              match arg {
                Some(inner) => Some(infer_expr_type(rel, inner))
                None => None
              },
            )
            names.push(name)
            types.push(type_)
            data.push(values)
          }
          Column(name~, ..) => {
            let mut matched : Column? = None
            for i = 0; i < group_by.length(); i = i + 1 {
              match group_by[i] {
                Column(name=key_name, ..) =>
                  if key_name.to_lower() == name.to_lower() {
                    matched = Some(keys[i])
                  }
                _ => ()
              }
            }
            match matched {
              Some(column) => {
                let values : Array[Scalar] = []
                for group in groups {
                  values.push(column.value_at(group.first_row))
                }
                names.push(name)
                types.push(column.logical_type)
                data.push(values)
              }
              None =>
                raise EngineError::Binder(
                  message="column '" +
                    name +
                    "' must appear in the GROUP BY clause or be used in an aggregate",
                )
            }
          }
          other => {
            let bound = bind_expr(
              { names: rel.names, types: rel.types, },
              other,
            )
            let column = eval_bound(rel, bound)
            let values : Array[Scalar] = []
            for group in groups {
              let first = column.value_at(group.first_row)
              let first_text = first.to_canonical_string()
              for row in group.rows {
                if column.value_at(row).to_canonical_string() != first_text {
                  // A distinct message from the old blanket refusal, so a measurement can
                  // tell "still refused" from "accepted but not constant".
                  raise EngineError::Binder(
                    message="expression is not constant within the group",
                  )
                }
              }
              values.push(first)
            }
            names.push(default_output_name(other, position))
            types.push(column.logical_type)
            data.push(values)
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
) -> Scalar? {
  let mut total = 0L
  let mut any = false
  let mut overflow = false
  for row in rows {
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
  for row in rows {
    if validity.is_valid(row) {
      wide = wide.add(@big.BigInt::from_int64(values[row.to_int()].to_int64()))
    }
  }
  Some(Scalar::HugeInt(wide))
}

///|
/// Exact HUGEINT sum over Int64 rows, with the same 64-bit fast path.
fn sum_int64_exact(
  values : FixedArray[Int64],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar? {
  let mut total = 0L
  let mut any = false
  let mut overflow = false
  for row in rows {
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
  for row in rows {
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
) -> Scalar? {
  let mut found = false
  let mut best = 0
  for row in rows {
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
) -> Scalar? {
  let mut found = false
  let mut best = 0L
  for row in rows {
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
) -> Scalar? {
  let mut found = false
  let mut best = 0.0
  for row in rows {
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
/// AVG over an Int32 column: one pass, no Scalar per row.
fn avg_int32(
  values : FixedArray[Int32],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar {
  let mut total = 0.0
  let mut count = 0
  for row in rows {
    if validity.is_valid(row) {
      total = total + values[row.to_int()].to_double()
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
fn avg_int64(
  values : FixedArray[Int64],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar {
  let mut total = 0.0
  let mut count = 0
  for row in rows {
    if validity.is_valid(row) {
      total = total + values[row.to_int()].to_double()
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
fn avg_double(
  values : FixedArray[Double],
  validity : ValidityBitmap,
  rows : Array[Int32],
) -> Scalar {
  let mut total = 0.0
  let mut count = 0
  for row in rows {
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
      Item(expr=Aggregate(func=AggFunc::Count, arg=None, ..), ..) => ()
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
/// The exact quantile of `values` at `percentile`, returned at the values' own type.
///
/// Sort, then interpolate between the two neighbours, exactly as `quantile_cont` does. The
/// difference is the return type: this is used by `approx_quantile`, whose DuckDB contract keeps
/// the argument's type, so the interpolation is only performed when that type can hold the result.
///
/// An exact type (DECIMAL, integers) whose two neighbours differ has no value between them, so the
/// call is refused rather than rounded: `approx_quantile(x, 0.5)` over `1, 2` as DECIMAL(1,0) has
/// no DECIMAL answer at that scale, and silently returning 1 or 2 would be a quantile nobody asked
/// for. Equal neighbours are exact and are returned.
fn exact_quantile_scalar(
  values : Array[Scalar],
  percentile : Double,
  logical_type : LogicalType,
) -> Scalar raise EngineError {
  let sorted = values.copy()
  quantile_sort(sorted)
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
          feature="approx_quantile between two distinct " +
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
fn quantile_sort(values : Array[Scalar]) -> Unit raise EngineError {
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
