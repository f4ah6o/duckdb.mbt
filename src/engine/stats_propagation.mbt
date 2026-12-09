///|
/// The statistics of a BOUND expression over a relation: the value `STATS(expr)` reports.
///
/// DuckDB replaces STATS at bind time with the statistics its planner propagated from the scan's
/// zone maps, so every row of the projection carries the same value. This module computes the
/// same shape from the relation the projection actually reads -- exact for the unfiltered scans
/// the corpus asserts -- and propagates through the expression shapes it pins:
///   * a column, a one-element list literal and arithmetic with a constant (`STATS(i + 2)`);
///   * `array_extract`/`list_extract` over a list column (the element statistics, with a NULL
///     list propagating has_null);
///   * a cast to VARIANT, which the planner fully SHREDS into a typed bucket, and the variant
///     field / element extract that reads those buckets back (`(o::VARIANT).a`); a MAP cast is
///     INCONSISTENT because a map has no single typed bucket (measured).
/// A constant expression uses `stats_of_constant`, the rule the bind-time fold uses. Anything else
/// is refused BY NAME rather than answered with a guessed statistic.
priv enum ExprStats {
  /// Bounds (only when a non-NULL value exists), has_null and has_no_null.
  ScalarStats(Scalar?, Scalar?, Bool, Bool)
  /// A LIST's own has_null/has_no_null and its element statistics.
  ListStats(Bool, Bool, ExprStats)
  /// A STRUCT column: its row-level null flags and (field, variant type name, field stats).
  StructStats(Bool, Bool, Array[(String, String, ExprStats)])
  /// A precomputed statistics field list (VARCHAR's pinned string statistics).
  FieldsStats(Array[(String, Scalar)])
  /// A typed shredding bucket: the VARIANT type name and the statistics inside it.
  BucketStats(String, ExprStats)
  /// A VARIANT's shredding statistics: state, has_null, has_no_null and the typed bucket.
  VariantStats(String, Bool, Bool, ExprStats?)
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
    FieldsStats(fields) => fields
    BucketStats(type_name, inner) =>
      [
        ("stats", sorted_stats_struct(expr_stats_fields(inner))),
        ("type", Scalar::String(type_name)),
      ]
    // A STRUCT's shredding bucket is a field per column, each with its own typed bucket
    // (measured: fully_shredded is {'a': {'stats': ..., 'type': BIGINT}, 'b': ...}).
    StructStats(_, _, entries) =>
      entries.map(fn(entry) {
        let (name, type_name, field_stats) = entry
        (name, variant_bucket_value(BucketStats(type_name, field_stats)))
      })
    VariantStats(state, has_null, has_no_null, bucket) => {
      let fields : Array[(String, Scalar)] = [
        ("has_no_null", Scalar::Bool(has_no_null)),
        ("has_null", Scalar::Bool(has_null)),
        ("shredding_state", Scalar::String(state)),
      ]
      match bucket {
        Some(inner) =>
          fields.push(("fully_shredded", variant_bucket_value(inner)))
        None => ()
      }
      fields
    }
  }
}

///|
/// A shredding bucket as the VALUE of the `fully_shredded` field: a typed bucket is
/// `{'stats': ..., 'type': ...}`, a struct bucket is one such entry per field.
fn variant_bucket_value(bucket : ExprStats) -> Scalar {
  match bucket {
    StructStats(_, _, entries) =>
      sorted_stats_struct(expr_stats_fields(StructStats(true, true, entries)))
    _ => sorted_stats_struct(expr_stats_fields(bucket))
  }
}

///|
fn expr_stats_variant(stats : ExprStats) -> Scalar {
  Variant(sorted_stats_struct(expr_stats_fields(stats)))
}

///|
/// Whether a statistics value records at least one NULL, or at least one non-NULL value.
fn stats_has_null(stats : ExprStats) -> Bool {
  match stats {
    ScalarStats(_, _, has_null, _) => has_null
    ListStats(has_null, _, _) => has_null
    StructStats(has_null, _, _) => has_null
    BucketStats(_, inner) => stats_has_null(inner)
    VariantStats(_, has_null, _, _) => has_null
    FieldsStats(fields) =>
      fields.any(fn(field) {
        let (name, value) = field
        name == "has_null" &&
        (match value {
          Bool(flag) => flag
          _ => false
        })
      })
  }
}

///|
fn stats_has_no_null(stats : ExprStats) -> Bool {
  match stats {
    ScalarStats(_, _, _, has_no_null) => has_no_null
    ListStats(_, has_no_null, _) => has_no_null
    StructStats(_, has_no_null, _) => has_no_null
    BucketStats(_, inner) => stats_has_no_null(inner)
    VariantStats(_, _, has_no_null, _) => has_no_null
    FieldsStats(fields) =>
      fields.any(fn(field) {
        let (name, value) = field
        name == "has_no_null" &&
        (match value {
          Bool(flag) => flag
          _ => false
        })
      })
  }
}

///|
/// The type name a VARIANT's typed bucket reports. DuckDB stores every integer width in the
/// variant's 64-bit integer bucket (measured: a BIGINT column's bucket is BIGINT, a VARCHAR
/// column's is VARCHAR).
fn variant_type_name(type_ : LogicalType) -> String {
  match type_ {
    Boolean => "BOOLEAN"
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
    | Bignum => "BIGINT"
    Float | Double => "DOUBLE"
    Varchar => "VARCHAR"
    Blob => "BLOB"
    Decimal(width, scale) =>
      "DECIMAL(" + width.to_string() + "," + scale.to_string() + ")"
    Date => "DATE"
    Time => "TIME"
    Timestamp => "TIMESTAMP"
    Interval => "INTERVAL"
    _ => type_.sql_name()
  }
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
/// statistics collected from every non-NULL list's elements; a STRUCT column reports one typed
/// bucket per field (DuckDB's shredded variant statistics read them back).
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
    Struct(fields) => {
      let per_field : Array[Array[Scalar]] = Array::makei(fields.length(), fn(
        _,
      ) {
        []
      })
      let mut has_null = false
      let mut has_no_null = false
      for r = 0; r < column.row_count(); r = r + 1 {
        match column.value_at(r) {
          Null => has_null = true
          Struct(entries) => {
            has_no_null = true
            for i = 0; i < fields.length(); i = i + 1 {
              let value = if i < entries.length() {
                entries[i].1
              } else {
                Scalar::Null
              }
              per_field[i].push(value)
            }
          }
          _ =>
            raise EngineError::Internal(
              message="a STRUCT column value did not carry its fields",
            )
        }
      }
      let entries : Array[(String, String, ExprStats)] = []
      for i = 0; i < fields.length(); i = i + 1 {
        let field = fields[i]
        entries.push(
          (
            field.name,
            variant_type_name(field.type_),
            stats_of_scalars(per_field[i], field.type_),
          ),
        )
      }
      StructStats(has_null, has_no_null, entries)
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
    detail="this engine propagates statistics for a column, a one-element list of an expression, list_extract over a list column, arithmetic with a constant, and a VARIANT cast's shredded buckets, from the relation the projection reads; this expression needs DuckDB's zonemap propagation, which is not modelled",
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
    _ => raise stats_propagation_refused()
  }
}

///|
/// The typed shredding bucket a cast to VARIANT produces: a primitive keeps its statistics under
/// its variant bucket type, a STRUCT keeps one bucket per field, and a LIST keeps its element
/// bucket (which is what an element extract reads back). VARCHAR uses its pinned string
/// statistics (has_unicode and the two string lengths), computed from the relation's values.
fn variant_bucket_of(
  rel : Relation,
  expr : BoundExpr,
  stats : ExprStats,
) -> ExprStats raise EngineError {
  let type_ = expr.bound_type()
  match stats {
    ScalarStats(_, _, _, _) =>
      if type_ == Varchar {
        let column = eval_bound(rel, expr)
        let strings : Array[String] = []
        let mut has_null = false
        for i = 0; i < column.row_count(); i = i + 1 {
          match column.value_at(i) {
            Null => has_null = true
            String(text) => strings.push(text)
            _ =>
              raise EngineError::Internal(
                message="a VARCHAR statistics bucket read a non-string value",
              )
          }
        }
        BucketStats(
          "VARCHAR",
          FieldsStats(string_stats_fields(strings, has_null)),
        )
      } else {
        BucketStats(variant_type_name(type_), stats)
      }
    StructStats(_, _, _) => stats
    ListStats(_, _, _) => {
      let element = match type_ {
        List(inner) => inner
        _ => type_
      }
      BucketStats(variant_type_name(element), stats)
    }
    _ => BucketStats(variant_type_name(type_), stats)
  }
}

///|
/// The statistics of `inner::VARIANT` (or `TRY_CAST(inner AS VARIANT)`). A MAP cast is
/// INCONSISTENT: it has no single typed bucket (measured). A TRY_CAST can always introduce a
/// NULL at the top level even over a non-NULLable source (measured: has_null true, the typed
/// bucket's has_null false).
fn variant_stats_of_cast(
  rel : Relation,
  inner : BoundExpr,
  try_cast : Bool,
) -> ExprStats raise EngineError {
  match inner.bound_type() {
    Map(_, _) => VariantStats("INCONSISTENT", true, true, None)
    _ => {
      let stats = stats_of_bound_propagation(rel, inner)
      let bucket = variant_bucket_of(rel, inner, stats)
      let has_null = if try_cast { true } else { stats_has_null(stats) }
      VariantStats("SHREDDED", has_null, stats_has_no_null(stats), Some(bucket))
    }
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
    // A cast to VARIANT is the planner's shredding step: the typed bucket carries the source
    // expression's statistics, which the field/element extracts below read back.
    BCast(inner, Variant) => variant_stats_of_cast(rel, inner, false)
    BTryCast(inner, Variant) => variant_stats_of_cast(rel, inner, true)
    // `(v::VARIANT).field` reads that field's typed bucket out of the shredded STRUCT.
    BVariantField(base, name, _) =>
      match stats_of_bound_propagation(rel, base) {
        VariantStats(_, _, _, Some(StructStats(_, _, entries))) => {
          let mut found : ExprStats? = None
          for entry in entries {
            let (field_name, type_name, field_stats) = entry
            if field_name == name {
              found = Some(
                VariantStats(
                  "SHREDDED",
                  stats_has_null(field_stats),
                  stats_has_no_null(field_stats),
                  Some(BucketStats(type_name, field_stats)),
                ),
              )
            }
          }
          match found {
            Some(stats) => stats
            None => raise stats_propagation_refused()
          }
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
          // The same extract over a VARIANT list reads the element bucket and propagates a null
          // at the top level (measured: has_null true, bucket has_null false, min/max 0/149).
          VariantStats(
            _,
            _,
            _,
            Some(BucketStats(element_name, ListStats(_, _, child))),
          ) =>
            match child {
              ScalarStats(low, high, child_has_null, child_has_no_null) =>
                VariantStats(
                  "SHREDDED",
                  true,
                  child_has_no_null,
                  Some(
                    BucketStats(
                      element_name,
                      ScalarStats(low, high, child_has_null, child_has_no_null),
                    ),
                  ),
                )
              _ => raise stats_propagation_refused()
            }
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
  match stats_of_bound_propagation(rel, expr) {
    // A STRUCT column's own statistics have a different shape in DuckDB; only its SHREDDED
    // variant form is implemented (through a VARIANT cast).
    StructStats(_, _, _) =>
      raise EngineError::NotSupported(
        feature="scalar function: STATS over a STRUCT",
        detail="this engine reports a STRUCT column's statistics through its VARIANT shredding buckets (STATS(s::VARIANT)); the bare STRUCT statistics shape is not pinned",
      )
    stats => expr_stats_variant(stats)
  }
}
