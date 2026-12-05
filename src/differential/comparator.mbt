///|
/// A single difference found between two observations.
pub(all) struct Mismatch {
  /// Short machine-readable reason ("row count", "value", "schema", ...).
  reason : String
  /// Zero-based column index when the difference is column-local.
  column : Int32?
  /// Zero-based row index when the difference is row-local.
  row : Int32?
  /// What the oracle produced, rendered canonically.
  expected : String
  /// What the candidate produced, rendered canonically.
  actual : String
}

///|
/// The outcome of a comparison.
pub(all) enum Verdict {
  /// Observations agree under the policy.
  Match
  /// Observations differ.
  Mismatch(Mismatch)
  /// The corpus case demands a feature the candidate does not implement.
  Unsupported(feature~ : String)
}

///|
/// Render one cell for a report.
fn render(value : @engine.Scalar) -> String {
  match value {
    @engine.Scalar::Null => "NULL"
    _ => value.to_canonical_string()
  }
}

///|
/// A human-readable one-line report with enough context to reproduce the difference.
pub fn Mismatch::report(self : Mismatch, case_id : String) -> String {
  let location = match (self.row, self.column) {
    (Some(r), Some(c)) =>
      " at row " + r.to_string() + ", column " + c.to_string()
    (Some(r), None) => " at row " + r.to_string()
    (None, Some(c)) => " at column " + c.to_string()
    (None, None) => ""
  }
  "case '" +
  case_id +
  "': " +
  self.reason +
  location +
  " (expected " +
  self.expected +
  ", actual " +
  self.actual +
  ")"
}

///|
/// Compare two observations under a policy.
///
/// The comparator is intentionally narrow: it understands NULL, numeric width, text,
/// booleans, and row multiplicities. It does not apply tolerances, and it does not
/// normalise anything that could hide a bug.
pub fn compare(
  expected : Observation,
  actual : Observation,
  policy : ComparisonPolicy,
) -> Verdict {
  match (expected.error, actual.error) {
    (None, None) => ()
    (Some(left), Some(right)) =>
      if left != right {
        return Verdict::Mismatch({
          reason: "error category",
          column: None,
          row: None,
          expected: left.name(),
          actual: right.name(),
        })
      } else {
        return Verdict::Match
      }
    (Some(_), None) =>
      return Verdict::Mismatch({
        reason: "error vs result",
        column: None,
        row: None,
        expected: expected.error.unwrap().name(),
        actual: "a result set",
      })
    (None, Some(_)) =>
      return Verdict::Mismatch({
        reason: "result vs error",
        column: None,
        row: None,
        expected: "a result set",
        actual: actual.error.unwrap().name(),
      })
  }
  if policy.compare_names && expected.names.length() != actual.names.length() {
    return Verdict::Mismatch({
      reason: "column count",
      column: None,
      row: None,
      expected: expected.names.length().to_string(),
      actual: actual.names.length().to_string(),
    })
  }
  if policy.compare_names {
    for c = 0; c < expected.names.length(); c = c + 1 {
      if expected.names[c].to_lower() != actual.names[c].to_lower() {
        return Verdict::Mismatch({
          reason: "column name",
          column: Some(c),
          row: None,
          expected: expected.names[c],
          actual: actual.names[c],
        })
      }
    }
  }
  if policy.compare_types {
    let width = if expected.types.length() < actual.types.length() {
      expected.types.length()
    } else {
      actual.types.length()
    }
    for c = 0; c < width; c = c + 1 {
      if expected.types[c] != actual.types[c] {
        return Verdict::Mismatch({
          reason: "column type",
          column: Some(c),
          row: None,
          expected: expected.types[c].sql_name(),
          actual: actual.types[c].sql_name(),
        })
      }
    }
  }
  if policy.compare_types {
    // The oracle's own type names are authoritative: DECIMAL(2,1) and DOUBLE can hold the
    // same value while meaning different things. If either observer could not report types,
    // that is reported as UNSUPPORTED rather than silently treated as agreement -- a
    // comparison that did not happen must never look like one that passed.
    if expected.type_names.length() > 0 || actual.type_names.length() > 0 {
      if expected.type_names.length() == 0 || actual.type_names.length() == 0 {
        return Verdict::Unsupported(
          feature="one observer reported no column types",
        )
      }
      let names_width = if expected.type_names.length() <
        actual.type_names.length() {
        expected.type_names.length()
      } else {
        actual.type_names.length()
      }
      if expected.type_names.length() != actual.type_names.length() {
        return Verdict::Mismatch({
          reason: "column count",
          column: None,
          row: None,
          expected: expected.type_names.length().to_string(),
          actual: actual.type_names.length().to_string(),
        })
      }
      for c = 0; c < names_width; c = c + 1 {
        if expected.type_names[c].to_upper() != actual.type_names[c].to_upper() {
          return Verdict::Mismatch({
            reason: "column type",
            column: Some(c),
            row: None,
            expected: expected.type_names[c],
            actual: actual.type_names[c],
          })
        }
      }
    }
  }
  if policy.ordering is Ordered {
    compare_ordered(expected, actual)
  } else {
    compare_unordered(expected, actual, "rows")
  }
}

///|
/// Row-by-row comparison.
fn compare_ordered(expected : Observation, actual : Observation) -> Verdict {
  let rows = if expected.rows.length() < actual.rows.length() {
    expected.rows.length()
  } else {
    actual.rows.length()
  }
  for r = 0; r < rows; r = r + 1 {
    let left = expected.rows[r]
    let right = actual.rows[r]
    let width = if left.length() < right.length() {
      left.length()
    } else {
      right.length()
    }
    for c = 0; c < width; c = c + 1 {
      if scalar_key(left[c]) != scalar_key(right[c]) {
        return Verdict::Mismatch({
          reason: "value",
          column: Some(c),
          row: Some(r),
          expected: render(left[c]),
          actual: render(right[c]),
        })
      }
    }
    if left.length() != right.length() {
      return Verdict::Mismatch({
        reason: "row width",
        column: None,
        row: Some(r),
        expected: left.length().to_string(),
        actual: right.length().to_string(),
      })
    }
  }
  if expected.rows.length() != actual.rows.length() {
    return Verdict::Mismatch({
      reason: "row count",
      column: None,
      row: None,
      expected: expected.rows.length().to_string(),
      actual: actual.rows.length().to_string(),
    })
  }
  Verdict::Match
}

///|
/// Multiset comparison: duplicates matter, order does not.
fn compare_unordered(
  expected : Observation,
  actual : Observation,
  what : String,
) -> Verdict {
  if expected.rows.length() != actual.rows.length() {
    return Verdict::Mismatch({
      reason: what + " count",
      column: None,
      row: None,
      expected: expected.rows.length().to_string(),
      actual: actual.rows.length().to_string(),
    })
  }
  // Small corpora only: an O(n^2) matcher keeps the algorithm obvious and the failure
  // report precise. A counting map arrives if a corpus ever makes this hot.
  let claimed : Array[Bool] = Array::make(actual.rows.length(), false)
  for r = 0; r < expected.rows.length(); r = r + 1 {
    let wanted = row_key(expected.rows[r])
    let mut found = -1
    for a = 0; a < actual.rows.length(); a = a + 1 {
      if !claimed[a] && row_key(actual.rows[a]) == wanted {
        found = a
        break
      }
    }
    if found < 0 {
      return Verdict::Mismatch({
        reason: "missing " + what,
        column: None,
        row: Some(r),
        expected: row_key(expected.rows[r]),
        actual: "<absent>",
      })
    }
    claimed[found] = true
  }
  Verdict::Match
}
