///|
/// `list_has_any` and `list_has_all`, plus DuckDB's `array_has_*` aliases.
///
/// DuckDB binds both through one template, `(T[], T[]) -> BOOLEAN`: the element type is
/// deduced from both lists and must be the same or a numeric promotion of it, so
/// `list_has_any([1], ['a'])` is a binder error rather than a false answer.
///
/// The NULL rules are the ones the oracle shows, and they are not `=`'s rules: a NULL
/// element never matches anything (so `list_has_any([NULL], [NULL])` is `false`), a NULL
/// list makes the result NULL, and `list_has_all` ignores NULL elements of the right-hand
/// list because a missing value cannot be required to be present.

///|
/// Whether two element types can be deduced to one template type.
fn list_has_element_types_ok(left : LogicalType, right : LogicalType) -> Bool {
  if left == right {
    return true
  }
  // An untyped NULL element (`[NULL]`) takes the other list's element type.
  if left == LogicalType::Null || right == LogicalType::Null {
    return true
  }
  // Numeric element types are promoted, which is what makes INT[] against DECIMAL[] bind.
  // A nested list is left to the exact-type rule above: promoting inside a list would need a
  // structural comparison the engine does not have, so it is refused instead of guessed.
  // Numeric element types are promoted, which is what makes INT[] against DECIMAL[] bind.
  // A BOOLEAN pairs with a numeric element type through DuckDB's own implicit cast (measured:
  // list_intersect([true, false], [1, 0]) is [0, 1]), taking the numeric side's type.
  (left.is_numeric() && right.is_numeric()) ||
  (left == LogicalType::Boolean && right.is_numeric()) ||
  (right == LogicalType::Boolean && left.is_numeric())
}

///|
/// Whether two non-NULL elements are the same value.
///
/// Lists are compared structurally, and the remaining scalars go through `compare_scalars`,
/// which is exact for integers, DECIMAL and HUGEINT and handles the cross-family numeric
/// pairs a promoted element type produces.
fn list_has_element_equal(
  left : Scalar,
  right : Scalar,
) -> Bool raise EngineError {
  if left.is_null() || right.is_null() {
    return false
  }
  match (left, right) {
    (List(_), List(_)) => values_identical(left, right)
    (Blob(_), Blob(_)) => values_identical(left, right)
    (Date(_), Date(_)) => values_identical(left, right)
    (Timestamp(_), Timestamp(_)) => values_identical(left, right)
    // INTERVAL equality is DuckDB's NORMALISED comparison (a month is 30 days), not fieldwise
    // identity: measured on 2.0.1, `list_contains([INTERVAL 1 MONTH], INTERVAL 30 DAY)` agrees
    // with `INTERVAL 1 MONTH = INTERVAL 30 DAY`, which is true.
    (Interval(a), Interval(b)) => compare_intervals(a, b) == 0
    _ => compare_scalars(left, right) == 0
  }
}

///|
/// `list_has_any` (`require_all = false`) and `list_has_all` (`require_all = true`).
fn list_has_apply(
  require_all : Bool,
  left : Array[Scalar],
  right : Array[Scalar],
) -> Bool raise EngineError {
  if require_all {
    for wanted in right {
      // A NULL element cannot be required to be present, so it is skipped rather than
      // making the answer false.
      if !wanted.is_null() {
        let mut found = false
        for candidate in left {
          if list_has_element_equal(candidate, wanted) {
            found = true
            break
          }
        }
        if !found {
          return false
        }
      }
    }
    true
  } else {
    for candidate in left {
      for wanted in right {
        if list_has_element_equal(candidate, wanted) {
          return true
        }
      }
    }
    false
  }
}

///|
/// `list_intersect`/`array_intersect`: the non-NULL elements of the SECOND list that also
/// occur in the first, in the second list's order and without repeating an element.
///
/// Oracle-checked against 2.0.1, which is where the surprising rules come from:
///   * the ORDER is the second list's, not a sort: [3,1,2] against [1,2,3] is [3,1,2];
///   * a NULL element never matches anything and is never emitted
///     ([NULL,1] against [1,NULL] is [1]);
///   * a NULL FIRST list makes the answer NULL, while a NULL SECOND list is the empty list
///     (list_intersect([1,2], NULL) is [] and list_intersect(NULL, [1,2]) is NULL).
///
/// The two lists are cast to the BOUND element type first, which is DuckDB's rule: a BOOLEAN
/// list against an INTEGER list intersects at INTEGER (measured: list_intersect([1, 0],
/// [true, false]) is [1, 0] once sorted), so the output carries the common type rather than the
/// right list's raw values.
fn list_intersect_apply(
  args : Array[Scalar],
  arg_types : Array[LogicalType],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  let element_type = match result_type {
    List(inner) => inner
    _ => Varchar
  }
  let left_element_type = if arg_types.length() >= 1 {
    match arg_types[0] {
      List(inner) => inner
      _ => element_type
    }
  } else {
    element_type
  }
  let right_element_type = if arg_types.length() >= 2 {
    match arg_types[1] {
      List(inner) => inner
      _ => element_type
    }
  } else {
    element_type
  }
  match args[0] {
    Null => Scalar::Null
    List(left_raw) =>
      match args[1] {
        Null => Scalar::List([])
        List(right_raw) => {
          let left : Array[Scalar] = []
          for value in left_raw {
            left.push(cast_scalar(value, left_element_type, element_type))
          }
          let right : Array[Scalar] = []
          for wanted in right_raw {
            if wanted.is_null() {
              continue
            }
            right.push(cast_scalar(wanted, right_element_type, element_type))
          }
          let out : Array[Scalar] = []
          for wanted in right {
            let mut present = false
            for candidate in left {
              if list_has_element_equal(candidate, wanted) {
                present = true
                break
              }
            }
            if present {
              let mut already_out = false
              for existing in out {
                if list_has_element_equal(existing, wanted) {
                  already_out = true
                  break
                }
              }
              if !already_out {
                out.push(wanted)
              }
            }
          }
          Scalar::List(out)
        }
        _ =>
          raise EngineError::Internal(
            message="list_intersect reached evaluation without a LIST argument",
          )
      }
    _ =>
      raise EngineError::Internal(
        message="list_intersect reached evaluation without a LIST argument",
      )
  }
}
