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
  left.is_numeric() && right.is_numeric()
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
    (Interval(_), Interval(_)) => values_identical(left, right)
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
