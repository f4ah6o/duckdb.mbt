///|
/// The statistics of a BOUND expression over a relation: the value `STATS(expr)` reports.
///
/// DuckDB replaces STATS at bind time with the statistics its planner propagated from the scan's
/// zone maps, so every row of the projection carries the same value. This module computes the
/// same shape from the relation the projection actually reads -- exact for the unfiltered scans
/// the corpus asserts -- and propagates through the expression shapes it pins:
///   * a column (`STATS(i)`);
///   * a one-element list literal (`STATS([i])`, whose child_stats are the element's);
///   * `array_extract`/`list_extract` over a list column (`STATS(l[1])`, the element statistics,
///     with a NULL list propagating has_null -- measured: list_extract always propagates a null);
///   * arithmetic with a constant (`STATS(i + 2)`, `STATS(i * -1)`).
/// A constant expression uses `stats_of_constant`, the rule the bind-time fold uses. Anything else
/// is refused BY NAME rather than answered with a guessed statistic.
priv enum ExprStats {
  /// Bounds (only when a non-NULL value exists), has_null and has_no_null.
  ScalarStats(Scalar?, Scalar?, Bool, Bool)
  /// A LIST's own has_null/has_no_null and its element statistics.
  ListStats(Bool, Bool, ExprStats)
}

///|
/// One statistics struct as DuckDB's VARIANT field list.
fn expr_stats_fields(stats : ExprStats) -> Array[(String, Scalar)] {
  match stats {
    ScalarStats(low, high, has_null, has_no_null) => {
      let fields : Array[(String, Scalar)] = [
        ("has_no_null", Scalar::Bool(has_no_null)),
        ("has_null", Scalar::Bool(has_null)),
      ]
      match (low, high) {
        (Some(min), Some(max)) => {
          fields.push(("min", min))
          fields.push(("max", max))
        }
        _ => ()
      }
      fields
    }
    ListStats(has_null, has_no_null, child) =>
      [
        ("child_stats", sorted_stats_struct(expr_stats_fields(child))),
        ("has_no_null", Scalar::Bool(has_no_null)),
        ("has_null", Scalar::Bool(has_null)),
      ]
  }
}

///|
fn expr_stats_variant(stats : ExprStats) -> Scalar {
  Variant(sorted_stats_struct(expr_stats_fields(stats)))
}

///|
/// Statistics of a set of scalar values of one type.
fn stats_of_scalars(
  values : Array[Scalar],
  type_ : LogicalType,
) -> ExprStats raise EngineError {
  if !stats_scalar_type_supported(type_) {
    raise EngineError::NotSupported(
      feature="scalar function: STATS over " + type_.sql_name(),
      detail="STATS has no verified statistics shape for this type",
    )
  }
  let mut has_null = false
  let mut has_no_null = false
  let mut low : Scalar? = None
  let mut high : Scalar? = None
  for value in values {
    if value.is_null() {
      has_null = true
    } else {
      has_no_null = true
      low = Some(
        match low {
          None => value
          Some(current) =>
            if compare_scalars(value, current) < 0 {
              value
            } else {
              current
            }
        },
      )
      high = Some(
        match high {
          None => value
          Some(current) =>
            if compare_scalars(value, current) > 0 {
              value
            } else {
              current
            }
        },
      )
    }
  }
  ScalarStats(low, high, has_null, has_no_null)
}

///|
/// Statistics of one relation column. A LIST column reports its own null flags and the element
/// statistics collected from every non-NULL list's elements (DuckDB's child zonemap).
fn stats_of_column(
  column : Column,
  type_ : LogicalType,
) -> ExprStats raise EngineError {
  match type_ {
    List(element) => {
      let elements : Array[Scalar] = []
      let mut has_null = false
      let mut has_no_null = false
      for i = 0; i < column.row_count(); i = i + 1 {
        match column.value_at(i) {
          Null => has_null = true
          List(values) => {
            has_no_null = true
            for value in values {
              elements.push(value)
            }
          }
          _ =>
            raise EngineError::Internal(
              message="a LIST column value did not carry its elements",
            )
        }
      }
      ListStats(has_null, has_no_null, stats_of_scalars(elements, element))
    }
    _ => {
      let values : Array[Scalar] = []
      for i = 0; i < column.row_count(); i = i + 1 {
        values.push(column.value_at(i))
      }
      stats_of_scalars(values, type_)
    }
  }
}

///|
/// Whether a bound expression reads no column of the relation.
fn bound_expression_is_constant(expr : BoundExpr, width : Int32) -> Bool {
  let used = Array::make(width + 1, false)
  collect_bound_columns(expr, used)
  let mut found = false
  for flag in used {
    if flag {
      found = true
    }
  }
  !found
}

///|
fn stats_propagation_refused() -> EngineError {
  EngineError::NotSupported(
    feature="scalar function: STATS over a non-constant expression",
    detail="this engine propagates statistics for a column, a one-element list of an expression, list_extract over a list column, and arithmetic with a constant, from the relation the projection reads; this expression needs DuckDB's zonemap propagation, which is not modelled",
  )
}

///|
/// Statistics after `expr op constant` (or `constant op expr`). Bounds move with the arithmetic;
/// the null flags are the value's, because a NULL operand makes every result NULL.
fn stats_after_arithmetic(
  op : BinaryOp,
  stats : ExprStats,
  constant : Scalar,
  constant_on_left : Bool,
  result_type : LogicalType,
) -> ExprStats raise EngineError {
  match stats {
    ScalarStats(low, high, has_null, has_no_null) =>
      match (low, high) {
        (Some(min), Some(max)) =>
          match op {
            Add | Multiply => {
              let first = eval_binary_scalar(op, min, constant, result_type)
              let second = eval_binary_scalar(op, max, constant, result_type)
              let (new_low, new_high) = if compare_scalars(first, second) <= 0 {
                (first, second)
              } else {
                (second, first)
              }
              ScalarStats(Some(new_low), Some(new_high), has_null, has_no_null)
            }
            Subtract => {
              let new_low = if constant_on_left {
                eval_binary_scalar(op, constant, max, result_type)
              } else {
                eval_binary_scalar(op, min, constant, result_type)
              }
              let new_high = if constant_on_left {
                eval_binary_scalar(op, constant, min, result_type)
              } else {
                eval_binary_scalar(op, max, constant, result_type)
              }
              ScalarStats(Some(new_low), Some(new_high), has_null, has_no_null)
            }
            _ => raise stats_propagation_refused()
          }
        _ => ScalarStats(None, None, has_null, has_no_null)
      }
    ListStats(_, _, _) => raise stats_propagation_refused()
  }
}

///|
fn stats_of_bound_propagation(
  rel : Relation,
  expr : BoundExpr,
) -> ExprStats raise EngineError {
  match expr {
    BColumn(index, _) => {
      let position = index.to_int()
      if position < 0 || position >= rel.columns.length() {
        raise stats_propagation_refused()
      }
      stats_of_column(rel.columns[position], rel.types[position])
    }
    BList(elements, type_) =>
      match type_ {
        List(_) =>
          if elements.length() == 1 {
            let child = stats_of_bound_propagation(rel, elements[0])
            ListStats(false, true, child)
          } else {
            raise stats_propagation_refused()
          }
        _ => raise stats_propagation_refused()
      }
    BCall(name, args, _) =>
      if (name == "array_extract" || name == "list_extract") &&
        args.length() == 2 {
        match stats_of_bound_propagation(rel, args[0]) {
          // list_extract PROPAGATES a null: the result is NULL for a NULL list, an empty list and
          // an out-of-range index, so its statistics always report has_null = true even when the
          // elements have no nulls (measured on 2.0.1: STATS(l[1]) over the list [3, 4] reports
          // min 3, max 4, has_null true).
          ListStats(_, _, ScalarStats(low, high, _, _)) =>
            ScalarStats(low, high, true, false)
          _ => raise stats_propagation_refused()
        }
      } else {
        raise stats_propagation_refused()
      }
    BBinary(op, left, right, result_type) =>
      if bound_expression_is_constant(left, rel.names.length()) {
        let constant = eval_bound(rel, left).value_at(0)
        stats_after_arithmetic(
          op,
          stats_of_bound_propagation(rel, right),
          constant,
          true,
          result_type,
        )
      } else if bound_expression_is_constant(right, rel.names.length()) {
        let constant = eval_bound(rel, right).value_at(0)
        stats_after_arithmetic(
          op,
          stats_of_bound_propagation(rel, left),
          constant,
          false,
          result_type,
        )
      } else {
        raise stats_propagation_refused()
      }
    _ => raise stats_propagation_refused()
  }
}

///|
/// The VARIANT value `STATS(expr)` answers over `rel`'s rows.
pub fn stats_of_bound_expression(
  rel : Relation,
  expr : BoundExpr,
) -> Scalar raise EngineError {
  if bound_expression_is_constant(expr, rel.names.length()) {
    if rel.row_count == 0 {
      return Scalar::Null
    }
    let column = eval_bound(rel, expr)
    return stats_of_constant(column.value_at(0), expr.bound_type())
  }
  expr_stats_variant(stats_of_bound_propagation(rel, expr))
}
