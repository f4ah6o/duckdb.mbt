///|
/// `list_contains`/`list_position` and their aliases, the list-membership family.
///
/// DuckDB binds both through one template, `(T[], T) -> BOOLEAN | INTEGER`: the needle is
/// compared against every element as a VALUE, with NULLs equal to NULLs inside nested
/// values (measured on 2.0.1: `list_position([[1, NULL]],[1, NULL])` is 1) and exact numeric
/// promotion between the needle and the element type (measured: `list_contains([1,2,3], 1.0)`
/// is true while `list_contains([1,2,3], 1.5)` is false -- the needle is NOT rounded to an
/// integer, so `1.5` finds nothing).
///
/// The NULL rules were measured one by one, and they are not symmetric:
///   * a NULL LIST answers NULL;
///   * `list_contains` with a NULL needle is FALSE for an EMPTY list and NULL otherwise: a NULL
///     needle never matches, even against a NULL element;
///   * `list_position` with a NULL needle answers the 1-based position of the first NULL
///     ELEMENT (issue #25355), NULL when there is none and NULL for an empty list;
///   * a NULL element never equals a non-NULL needle.

///|
/// Whether a value is SQL NULL, including a VARIANT wrapping NULL
/// (measured: `list_position([1::TINYINT::VARIANT, NULL], NULL::VARIANT)` is 2, so the variant
/// NULL needle takes the NULL-needle rule).
fn list_search_null_like(value : Scalar) -> Bool {
  match value {
    Null => true
    Variant(inner) => list_search_null_like(inner)
    _ => false
  }
}

///|
/// Whether a needle type can be the template's element type `T` for the LIST argument's element
/// type. Two container types bind when they unify recursively, which is what lets an untyped
/// `[NULL]` needle (LIST(NULL)) match a LIST(INTEGER) element type: measured on 2.0.1,
/// `list_contains([[NULL],[1],[1,2,3]], [NULL])` is 1 and `list_position([NULL, [1]], [NULL])`
/// is NULL. Scalar pairs keep the exact/promoted rule the caller already applies.
fn list_search_nested_type_ok(
  element : LogicalType,
  needle : LogicalType,
) -> Bool {
  if element == needle {
    return true
  }
  if element == LogicalType::Null || needle == LogicalType::Null {
    return true
  }
  if element.is_numeric() && needle.is_numeric() {
    return true
  }
  match (element, needle) {
    (List(left), List(right)) => list_search_nested_type_ok(left, right)
    (Array(left, left_size), Array(right, right_size)) =>
      left_size == right_size && list_search_nested_type_ok(left, right)
    (Tuple(left), Tuple(right)) =>
      if left.length() == right.length() {
        let mut ok = true
        for i = 0; i < left.length(); i = i + 1 {
          if !list_search_nested_type_ok(left[i], right[i]) {
            ok = false
            break
          }
        }
        ok
      } else {
        false
      }
    (Struct(left), Struct(right)) =>
      if left.length() == right.length() {
        let mut ok = true
        for i = 0; i < left.length(); i = i + 1 {
          if left[i].name != right[i].name ||
            !list_search_nested_type_ok(left[i].type_, right[i].type_) {
            ok = false
            break
          }
        }
        ok
      } else {
        false
      }
    _ => false
  }
}

///|
/// The result type of `list_contains`/`array_contains`/`list_has`/`contains(LIST, x)`
/// (BOOLEAN, `contains = true`) or `list_position`/`array_position` (INTEGER).
///
/// A non-LIST first argument is a Binder error, which is what the oracle answers for
/// `list_contains('a', 'a')`. A numeric needle is never rejected: DuckDB promotes the pair to
/// the wider numeric type, so nothing is rounded. The one rejected direction is a numeric
/// needle against a VARCHAR element type (`list_contains(['1','2'], 1)` is a Binder Error
/// "Cannot deduce template type 'T'"), because there is no implicit numeric-to-VARCHAR cast.
fn list_search_result_type(
  name : String,
  arg_types : Array[LogicalType],
  contains : Bool,
) -> LogicalType raise EngineError {
  let result = if contains { Boolean } else { Integer }
  if arg_types.length() != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types '" +
        name +
        "'. You might need to add explicit type casts.",
    )
  }
  match arg_types[0] {
    // A fixed-size ARRAY binds the same template as a LIST: measured on 2.0.1,
    // list_contains([1::TINYINT::VARIANT]::VARIANT[1], 1::BIGINT::VARIANT) is true.
    List(element) | Array(element, _) =>
      match arg_types[1] {
        // An untyped NULL needle binds against any element type.
        Null | Unknown => result
        Varchar => result
        needle =>
          match (element, needle) {
            (Varchar, _) =>
              if needle.is_numeric() {
                raise EngineError::Binder(
                  message="Cannot deduce template type 'T' in function: '" +
                    name +
                    "(T[], T)' -- a numeric needle has no implicit cast to a VARCHAR element type",
                )
              } else {
                result
              }
            (Null, _) => result
            (Variant, _) => result
            _ =>
              if list_search_nested_type_ok(element, needle) {
                result
              } else {
                raise EngineError::Binder(
                  message="No function matches the given name and argument types '" +
                    name +
                    "'. You might need to add explicit type casts.",
                )
              }
          }
      }
    Null | Unknown => result
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types '" +
          name +
          "'. You might need to add explicit type casts.",
      )
  }
}

///|
/// Whether one LIST element matches the needle.
///
/// A NULL element never matches a non-NULL needle. A VARCHAR needle against a numeric element
/// type is CAST to that element type first, which is why `list_contains([1,2,3], '1')` is true
/// and `list_contains([1.0,2.0,3.0], 'a')` is a Conversion Error (the oracle's own message is
/// "Could not convert string"). Every other pair goes through the shared element equality,
/// which promotes numerics exactly and compares nested values with NULLs equal.
fn list_search_element_equal(
  element : Scalar,
  needle : Scalar,
  element_type : LogicalType,
) -> Bool raise EngineError {
  if list_search_null_like(element) {
    return false
  }
  match needle {
    String(text) =>
      if element_type.is_numeric() {
        let converted = cast_scalar(needle, Varchar, element_type)
        compare_scalars(element, converted) == 0
      } else if element_type == Varchar {
        text == element.to_canonical_string()
      } else {
        false
      }
    _ => list_has_element_equal(element, needle)
  }
}

///|
/// `list_contains` (contains = true) and `list_position` (contains = false), plus the aliases
/// `array_contains`, `list_has`, `array_has`, `contains(LIST, x)`, `array_position`.
fn list_search_apply(
  contains : Bool,
  args : Array[Scalar],
  arg_types : Array[LogicalType],
) -> Scalar raise EngineError {
  let needle = args[1]
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let element_type = if arg_types.length() == 2 {
        match arg_types[0] {
          List(inner) | Array(inner, _) => inner
          _ => LogicalType::Unknown
        }
      } else {
        LogicalType::Unknown
      }
      if list_search_null_like(needle) {
        if contains {
          // A NULL needle never matches; only the empty list decides without comparing.
          if values.length() == 0 {
            Scalar::Bool(false)
          } else {
            Scalar::Null
          }
        } else {
          let mut found : Scalar = Scalar::Null
          let mut i = 0
          while i < values.length() {
            if list_search_null_like(values[i]) {
              found = Scalar::Int((i + 1).to_int64())
              break
            }
            i = i + 1
          }
          found
        }
      } else {
        let mut index : Int32 = -1
        let mut i = 0
        while i < values.length() {
          if list_search_element_equal(values[i], needle, element_type) {
            index = i
            break
          }
          i = i + 1
        }
        if contains {
          Scalar::Bool(index >= 0)
        } else if index >= 0 {
          Scalar::Int((index + 1).to_int64())
        } else {
          Scalar::Null
        }
      }
    }
    _ =>
      raise EngineError::Internal(
        message="a list-membership call reached evaluation with a non-LIST argument",
      )
  }
}

///|
/// `map_contains(map, key)`: whether the map has that key, BOOLEAN.
///
/// Measured on 2.0.1, and the NULL rules are the list-membership ones (a map is a key list
/// beside a value list):
///   * a NULL map answers NULL;
///   * a NULL key is FALSE for an EMPTY map and NULL otherwise, whether or not the map itself
///     contains a NULL key (measured: `map_contains(map([NULL],[1]), NULL)` is NULL);
///   * a numeric key promotes exactly, so `map_contains(map([1],[10]), 1.0)` is true;
///   * a VARCHAR key is compared exactly unless the key type carries a collation.
fn map_contains_result_type(
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  if arg_types.length() != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'map_contains'. You might need to add explicit type casts.",
    )
  }
  match arg_types[0] {
    Null | Unknown => Boolean
    Map(key_type, _) =>
      match arg_types[1] {
        // An untyped NULL key binds against any key type.
        Null | Unknown => Boolean
        // A VARCHAR key is CAST to the key type at evaluation, as in list_contains, so the
        // binder accepts it and an unconvertible value fails with the cast's own error.
        Varchar => Boolean
        needle =>
          if list_search_nested_type_ok(key_type, needle) {
            Boolean
          } else {
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'map_contains(" +
                arg_types[0].sql_name() +
                ", " +
                needle.sql_name() +
                ")'. You might need to add explicit type casts.",
            )
          }
      }
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types 'map_contains(" +
          arg_types[0].sql_name() +
          ", ...)'. You might need to add explicit type casts.",
      )
  }
}

///|
fn map_contains_apply(
  args : Array[Scalar],
  arg_types : Array[LogicalType],
) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    Map(entries) => {
      let needle = args[1]
      if list_search_null_like(needle) {
        // The empty/non-empty rule is about the MAP, not about its keys: a NULL key never
        // matches, exactly as a NULL needle never matches in list_contains.
        if entries.length() == 0 {
          Scalar::Bool(false)
        } else {
          Scalar::Null
        }
      } else {
        let key_type = if arg_types.length() == 2 {
          match arg_types[0] {
            Map(key, _) => key
            _ => LogicalType::Unknown
          }
        } else {
          LogicalType::Unknown
        }
        let mut found = false
        for entry in entries {
          if list_search_element_equal(entry.0, needle, key_type) {
            found = true
            break
          }
        }
        Scalar::Bool(found)
      }
    }
    _ =>
      raise EngineError::Internal(
        message="map_contains was bound with a non-MAP argument",
      )
  }
}
