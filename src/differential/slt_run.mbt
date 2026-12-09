///|
/// Outcome of one SQLLogicTest step.
pub(all) enum SltOutcome {
  Passed
  /// The engine produced an answer, but not the recorded one.
  Mismatched(String)
  /// The engine refused: a feature it does not implement. Carries the SQL so the refusal can
  /// become a concrete task rather than a bare count.
  Unsupported(String, String)
  /// The step or its file could not be judged by this harness.
  Skipped(String)
}

///|
/// One refused step, with the root-cause feature and the file it came from, as data rather than
/// prose. The report groups these by feature, so an implementation target carries all the cases
/// it would unlock and the ranking can be recomputed from the corpus.
pub(all) struct SltRefusal {
  feature : String
  file : String
  sql : String
}

///|
/// Totals across every ingested file, plus a feature histogram.
pub(all) struct SltReport {
  mut passed : Int32
  mut mismatched : Int32
  mut unsupported : Int32
  mut skipped : Int32
  /// Feature name -> how many steps were refused for it. Sorted when reported.
  mut features : Map[String, Int32]
  /// The first few mismatches, kept for diagnosis rather than counting.
  mut samples : Array[String]
  /// One representative SQL per refused feature, so a count can become a task.
  mut feature_samples : Map[String, String]
  /// Every refused step, in corpus order: the machine-readable backlog.
  mut refusals : Array[SltRefusal]
  /// Why steps were skipped: reason -> how many. A bare skip count hides its contents; the
  /// parse bucket did exactly that until it turned out to be one missing AST node.
  mut skip_reasons : Map[String, Int32]
}

///|
pub fn SltReport::new() -> SltReport {
  {
    passed: 0,
    mismatched: 0,
    unsupported: 0,
    skipped: 0,
    features: Map([], capacity=16),
    samples: [],
    feature_samples: Map([], capacity=16),
    refusals: [],
    skip_reasons: Map([], capacity=16),
  }
}

///|
/// Record a refusal and keep the case attached to its feature.
pub fn SltReport::refuse(
  self : SltReport,
  file : String,
  feature : String,
  sql : String,
) -> Unit {
  self.refusals.push({ feature, file, sql, })
  self.record(Unsupported(feature, sql))
}

///|
/// Record one outcome, attributing an unsupported step to the feature that was refused.
pub fn SltReport::record(self : SltReport, outcome : SltOutcome) -> Unit {
  match outcome {
    Passed => self.passed = self.passed + 1
    Mismatched(detail) => {
      self.mismatched = self.mismatched + 1
      if self.samples.length() < 20 {
        self.samples.push(detail)
      }
    }
    Unsupported(feature, sql) => {
      let _ = sql
      if !self.feature_samples.contains(feature) {
        self.feature_samples.set(feature, sql)
      }
      self.unsupported = self.unsupported + 1
      let current = match self.features.get(feature) {
        Some(value) => value
        None => 0
      }
      self.features.set(feature, current + 1)
    }
    Skipped(reason) => {
      self.skipped = self.skipped + 1
      let seen = self.skip_reasons.get(reason).unwrap_or(0)
      self.skip_reasons[reason] = seen + 1
    }
  }
}

///|
/// The compatibility ratio this project is willing to state: passes over every step that was
/// actually judged. SKIP is excluded from the denominator and reported separately, because a
/// step nobody ran is not evidence of compatibility in either direction.
pub fn SltReport::judged(self : SltReport) -> Int32 {
  self.passed + self.mismatched + self.unsupported
}

///|
/// Render a value the way one SQLLogicTest column type expects.
///
/// `R` columns hold floating point values written to three decimal places; comparing them as
/// canonical text would fail on formatting alone and say nothing about the engine. `I` and `T`
/// are exact and use the canonical form.
fn slt_render_typed(value : @engine.Scalar, type_char : String) -> String {
  match value {
    @engine.Scalar::Null => "NULL"
    // DuckDB's SQLLogicTest result writer prints a VARCHAR cell whose text is NULL as "NULL"
    // (quoted) so it stays distinguishable from a SQL NULL cell, which is printed as NULL.
    // DuckDB's own expected files use that spelling: null_constant_return_type.test expects a
    // quoted NULL from typeof() of an untyped NULL, so a correct string NULL must render the
    // same way here, or the convention would turn a right answer into a mismatch.
    @engine.Scalar::String(text) =>
      if text == "NULL" {
        "\"NULL\""
      } else {
        text
      }
    @engine.Scalar::Double(d) =>
      if type_char == "R" {
        format_three_decimals(d)
      } else {
        // DuckDB's own display text, so an exact-text `I` column says what DuckDB says. The
        // scalar canonical form prints `9` for an integral DOUBLE; DuckDB prints `9.0`.
        value.to_duckdb_string()
      }
    @engine.Scalar::Bool(b) => if b { "true" } else { "false" }
    other => other.to_canonical_string()
  }
}

///|
/// Normalise a SQLLogicTest `R` expectation to three decimal places, textually.
///
/// The files write `3` where the value is 3.000, and rounding only our side would manufacture a
/// mismatch out of formatting. Parsing is avoided on purpose: the differential package has no
/// floating point parser and does not need one for padding and truncation.
fn normalise_float_text(cell : String) -> String {
  if cell == "NULL" {
    return cell
  }
  // Only a NUMBER is rewritten. An R column can still hold a BOOLEAN ("True") or an infinity
  // spelling ("inf"), and appending ".000" to those turned a correct answer into a mismatch:
  // the expected cell became "True.000" while the actual boolean renders "true". The guard is
  // symmetric (the actual side runs through the same function), so numeric cells behave exactly
  // as before.
  if !is_float_text(cell) {
    return cell
  }
  let dot = cell.find(".")
  let (whole, fraction) = match dot {
    Some(index) => (cell[:index].to_owned(), cell[index + 1:].to_owned())
    None => (cell, "")
  }
  let padded = if fraction.length() >= 3 {
    fraction[:3].to_owned()
  } else {
    let mut padded_fraction = fraction
    while padded_fraction.length() < 3 {
      padded_fraction = padded_fraction + "0"
    }
    padded_fraction
  }
  whole + "." + padded
}

///|
/// Whether a cell is written as a floating-point number, so that padding it to three decimals
/// is meaningful. "inf", "NaN", "True" and "(empty)" are not.
fn is_float_text(cell : String) -> Bool {
  let chars = cell.to_array()
  if chars.length() == 0 {
    return false
  }
  let mut seen_digit = false
  for ch in chars {
    let code = ch.to_int()
    let digit = code >= 48 && code <= 57
    if digit {
      seen_digit = true
    } else if ch == '.' || ch == '-' || ch == '+' || ch == 'e' || ch == 'E' {
      ()
    } else {
      return false
    }
  }
  seen_digit
}

///|
/// Whether an actual VARCHAR cell whose text is `NULL` matches an expected bare `NULL` cell.
///
/// DuckDB's runner compares a cell by CASTING the expected text to the result's type, so for a
/// VARCHAR result the expected token `NULL` is the four-character text, not a null marker; a
/// real NULL and the text 'NULL' are indistinguishable once rendered. test_avg_timestamp_infinity
/// is the witness: its `query IIII` step expects a bare `NULL` from a CASE that returns the TEXT
/// 'NULL'. The harness otherwise renders a text `NULL` quoted (so null_constant_return_type's
/// `"NULL"` stays distinct), which is why this pairing needs the rule.
fn slt_text_null_matches(actual : @engine.Scalar, expected : String) -> Bool {
  if expected != "NULL" {
    return false
  }
  match actual {
    @engine.Scalar::String(text) => text == "NULL"
    _ => false
  }
}

///|
/// Whether an actual BOOLEAN cell matches an expected SQLLogicTest cell.
///
/// DuckDB's own runner does not compare a BOOLEAN result as text: it converts the value to
/// "1"/"0", lowercases the expected cell, and accepts "true"/"1" for true and "false"/"0" for
/// false (test/sqlite/result_helper.cpp). Comparing the spelling exactly made a correct
/// boolean answer a mismatch. The rule is restricted to cells whose actual value IS a boolean,
/// so a VARCHAR '1' is still compared as text.
fn slt_boolean_cell_matches(actual : String, expected : String) -> Bool {
  let want = expected.to_lower()
  if actual == "true" {
    want == "true" || want == "1"
  } else if actual == "false" {
    want == "false" || want == "0"
  } else {
    false
  }
}

///|
/// Whether a NUMERIC cell equals the expected text by value rather than by spelling.
///
/// DuckDB's runner compares text first and, when that fails, casts both sides to the column's
/// type and uses Value::ValuesAreEqual (test/sqlite/result_helper.cpp, CompareValues). Without
/// that rule a correct DOUBLE 1.0 is a mismatch against the expected cell "1", which is how the
/// jaccard steps write their integral and three-decimal results.
///
/// Only the actual value's own type decides: a VARCHAR cell is still compared as text. FLOAT is
/// compared after rounding the parsed text to FLOAT, because DuckDB casts the expected text to
/// the column type, not to DOUBLE.
fn slt_numeric_cell_matches(actual : @engine.Scalar, expected : String) -> Bool {
  if expected == "NULL" {
    return false
  }
  let parsed : Double? = Some(@str.parse_double(expected)) catch { _ => None }
  match (actual, parsed) {
    // DuckDB's own runner does not compare these cells exactly: CompareValues casts both the
    // result text and the expected text to the column's type and calls Value::ValuesAreEqual,
    // whose FLOAT/DOUBLE arm is ApproxEqual (test/sqlite/result_helper.cpp, src/common/types/
    // value.cpp, src/common/types.cpp). The oracle's tolerance is what lets the corpus's
    // six-decimal expectations (0.831409, 0.733333, 0.99999994) judge a correct answer as
    // PASS, so it is transcribed here rather than left as exact equality.
    (@engine.Scalar::Double(value), Some(number)) =>
      slt_approx_equal_double(number, value)
    // DuckDB casts the expected text to the column's FLOAT type, not to DOUBLE, so the parsed
    // value is rounded to FLOAT before the comparison and the oracle's float epsilon applies.
    (@engine.Scalar::Float(value), Some(number)) =>
      slt_approx_equal_float(Float::from_double(number), value)
    // DECIMAL is exact, and its canonical text is plain decimal notation (no exponent), so it
    // is compared as a normalized decimal string rather than through Double.
    (@engine.Scalar::Decimal(_, _), _) =>
      slt_decimal_text_equal(actual.to_canonical_string(), expected)
    (_, _) => false
  }
}

///|
/// DuckDB 2.0.1's `ApproxEqual(double, double)` (src/common/types.cpp), reached from its
/// SQLLogicTest runner through `Value::ValuesAreEqual` when a numeric cell's text does not
/// match (test/sqlite/result_helper.cpp, `CompareValues`).
///
/// Two NaN values are EQUAL: a NaN answer is a value the oracle accepts, not a wrong answer.
/// Any other non-finite pair needs plain equality, so `inf` equals `inf` and nothing else.
/// Finite pairs use the oracle's tolerance, one percent of the answer's magnitude plus 1e-8
/// absolute: `|expected - actual| <= |actual| * 0.01 + 1e-8`.
///
/// The argument order is the oracle's. `CompareValues` calls
/// `ValuesAreEqual(context, actual, expected)`, so `expected` is that function's `value` and
/// `actual` is its `result_value`; `ApproxEqual(l=expected, r=actual)` therefore scales the
/// tolerance by the ACTUAL value's magnitude.
fn slt_approx_equal_double(expected : Double, actual : Double) -> Bool {
  if expected.is_nan() || actual.is_nan() {
    return expected.is_nan() && actual.is_nan()
  }
  if !expected.is_finite() || !actual.is_finite() {
    return expected == actual
  }
  (expected - actual).abs() <= actual.abs() * 0.01 + 1.0e-8
}

///|
/// DuckDB 2.0.1's `ApproxEqual(float, float)` (src/common/types.cpp). The epsilon is computed
/// in DOUBLE and rounded to FLOAT once (`static_cast<float>(std::fabs(r) * 0.01 + 0.00000001)`),
/// while the difference is a FLOAT subtraction. This matters for a FLOAT column: the expected
/// text is rounded to FLOAT first and the oracle's tolerance is then about one percent of the
/// answer, not of the wider text.
fn slt_approx_equal_float(expected : Float, actual : Float) -> Bool {
  if expected.is_nan() || actual.is_nan() {
    return expected.is_nan() && actual.is_nan()
  }
  if !expected.is_finite() || !actual.is_finite() {
    return expected == actual
  }
  let epsilon = Float::from_double(actual.abs().to_double() * 0.01 + 1.0e-8)
  (expected - actual).abs() <= epsilon
}

///|
/// Whether two plain decimal texts denote the same exact number.
///
/// Used for a DECIMAL cell, whose canonical text is plain decimal notation: "1.0" and "1" are
/// the same value, as are "1.230" and "1.23". The comparison is textual and exact, so it stays
/// away from Double (which is why DECIMAL exists in this project at all).
fn slt_decimal_text_equal(left : String, right : String) -> Bool {
  let (left_negative, left_integer, left_fraction) = split_decimal_text(left)
  let (right_negative, right_integer, right_fraction) = split_decimal_text(
    right,
  )
  let left_zero = left_integer == "0" && left_fraction == ""
  let right_zero = right_integer == "0" && right_fraction == ""
  if left_zero && right_zero {
    return true
  }
  if left_negative != right_negative {
    return false
  }
  left_integer == right_integer && left_fraction == right_fraction
}

///|
/// Split plain decimal text into (negative, integer digits without leading zeros, fraction
/// digits without trailing zeros). A missing integer part is "0"; a missing fraction is "".
fn split_decimal_text(text : String) -> (Bool, String, String) {
  let mut body = text
  let negative = body.has_prefix("-")
  if negative {
    body = body[1:].to_owned()
  } else if body.has_prefix("+") {
    body = body[1:].to_owned()
  }
  let (integer_part, fraction_part) = match body.find(".") {
    Some(index) => (body[:index].to_owned(), body[index + 1:].to_owned())
    None => (body, "")
  }
  let mut integer = integer_part
  while integer.length() > 1 && integer.has_prefix("0") {
    integer = integer[1:].to_owned()
  }
  if integer == "" {
    integer = "0"
  }
  let mut fraction = fraction_part
  while fraction.length() > 0 && fraction.has_suffix("0") {
    fraction = fraction[:fraction.length() - 1].to_owned()
  }
  (negative, integer, fraction)
}

///|
/// A double to exactly three decimal places, half away from zero, matching SQLLogicTest's `R`.
fn format_three_decimals(value : Double) -> String {
  // A non-finite value has no three-decimal spelling. DuckDB's own `R` rendering writes `nan`,
  // `inf` and `-inf` (measured), which is what the corpus cells say, so the value keeps that
  // spelling instead of being forced through `to_int64` (which answered `0.000` for NaN and made
  // a correct NaN result a mismatch).
  if value != value {
    return "nan"
  }
  if value == 1.0 / 0.0 {
    return "inf"
  }
  if value == -1.0 / 0.0 {
    return "-inf"
  }
  let negative = value < 0.0
  let magnitude = if negative { -value } else { value }
  let scaled = magnitude * 1000.0 + 0.5
  let whole = scaled.to_int64()
  let integer_part = whole / 1000L
  let fraction = whole % 1000L
  let sign = if negative { "-" } else { "" }
  let frac_text = fraction.to_string()
  let padded = if fraction < 100L {
    if fraction < 10L {
      "00" + frac_text
    } else {
      "0" + frac_text
    }
  } else {
    frac_text
  }
  sign + integer_part.to_string() + "." + padded
}

///|
/// Indices of `rows` ordered by their rendered text. Only `rowsort` queries use it: the
/// directive says the row order is not part of the expected answer.
fn row_order_by_text(rows : Array[Array[String]]) -> Array[Int32] {
  let order = Array::makei(rows.length(), fn(i) { i })
  order.sort_by(fn(a, b) { compare_rows_by_text(rows[a], rows[b]) })
  order
}

///|
/// Lexicographic comparison of two rendered rows: cell by cell, then by cell count.
fn compare_rows_by_text(left : Array[String], right : Array[String]) -> Int32 {
  let shared = if left.length() < right.length() {
    left.length()
  } else {
    right.length()
  }
  let mut i = 0
  while i < shared {
    let ordering = compare_text_lexicographic(left[i], right[i])
    if ordering != 0 {
      return ordering
    }
    i = i + 1
  }
  left.length().compare(right.length())
}

///|
/// Byte-wise lexicographic order, which is what DuckDB's own row sort uses.
///
/// `String::compare` is MoonBit's SHORTLEX order (it compares lengths first), so under it
/// "NULL" sorts before "20.000000" while DuckDB's `std::sort` over the rendered strings puts
/// "20.000000" first. The difference is not cosmetic: `rowsort` aligns actual and expected rows
/// by this order, so a shortlex sort could pair a NULL row with a value row and report a
/// correct answer as a mismatch. DuckDB's runner sorts the RESULT strings with `std::string`'s
/// operator<, and this is that order: compare code units, then length.
fn compare_text_lexicographic(left : String, right : String) -> Int32 {
  let left_chars = left.to_array()
  let right_chars = right.to_array()
  let shared = if left_chars.length() < right_chars.length() {
    left_chars.length()
  } else {
    right_chars.length()
  }
  let mut i = 0
  while i < shared {
    let left_code = left_chars[i].to_int()
    let right_code = right_chars[i].to_int()
    if left_code != right_code {
      return if left_code < right_code { -1 } else { 1 }
    }
    i = i + 1
  }
  left_chars.length().compare(right_chars.length())
}

///|
/// Whether an error means "not implemented" rather than "wrong answer".
fn slt_is_unsupported(error : @engine.EngineError) -> String? {
  match error {
    @engine.EngineError::NotSupported(feature~, ..) => Some(feature)
    // A single "parser" bucket hid ninety refusals behind one word. The message carries the
    // token the grammar did not expect, which is the thing a task can act on.
    @engine.EngineError::Parse(message~, ..) => Some("parse: " + message)
    _ => None
  }
}

///|
/// Whether a failure is the rejection a `statement error` step asks for, rather than the engine
/// declining to try.
///
/// `statement error` means "this statement is invalid and must be rejected". A `NotSupported`
/// failure says the engine never got far enough to judge validity, so scoring it as the expected
/// rejection would turn a refusal into a pass -- the exact defect this harness exists to prevent.
/// `Internal` is a bug in this engine, never a rejection, so it stays a mismatch.
///
/// `Parser` stays a rejection because the refusal/rejection split now happens in the parser
/// itself. A construct this engine does not implement is raised as `NotSupported` where it is
/// recognised -- including an unknown DuckDB type name, which is a type the oracle has and this
/// engine does not (`type: UUID`) -- so a remaining `Parser` failure is SQL DuckDB rejects
/// too: `expected an expression`, `unknown type name 'NOT_A_TYPE'`, a malformed type. A new
/// unimplemented construct must be refused by name in the parser; leaving it as a parse error
/// would make the next `statement error` step a hidden pass, which is the defect this harness
/// exists to prevent.
fn slt_error_is_rejection(error : @engine.EngineError) -> Bool {
  match error.category() {
    @engine.ErrorCategory::NotSupported => false
    @engine.ErrorCategory::Internal => false
    @engine.ErrorCategory::Interrupted => false
    @engine.ErrorCategory::Parser => true
    @engine.ErrorCategory::Binder => true
    @engine.ErrorCategory::Catalog => true
    @engine.ErrorCategory::Conversion => true
    @engine.ErrorCategory::InvalidInput => true
    @engine.ErrorCategory::Constraint => true
    @engine.ErrorCategory::Transaction => true
  }
}

///|
/// Run one ingested file against a fresh database.
pub fn run_slt_file(file : SltFile, report : SltReport) -> Unit {
  let db = @engine.Database::new()
  // Once a setup step fails, the rest of the file runs against different state than the file
  // assumed, so its later queries are not evidence about the engine. Counting those as
  // mismatches would inflate the failure count with steps that never had a fair chance.
  let mut diverged : String? = None
  for step in file.steps {
    match diverged {
      Some(reason) => {
        report.record(Skipped("state diverged: " + reason))
        continue
      }
      None => ()
    }
    match step {
      Skipped(reason) => report.record(Skipped(reason))
      StatementOk(sql) =>
        match db.execute(sql) {
          Ok(_) => report.record(Passed)
          Err(error) =>
            match slt_is_unsupported(error) {
              Some(feature) => {
                report.refuse(file.name, feature, sql)
                diverged = Some(sql)
              }
              None => {
                report.record(Mismatched(sql + ": " + error.message()))
                diverged = Some(sql)
              }
            }
        }
      StatementError(sql) =>
        match db.execute(sql) {
          Ok(_) =>
            report.record(
              Mismatched(sql + ": expected an error, statement succeeded"),
            )
          Err(error) =>
            // The step asks for a rejection, not for any failure at all. Recording every error
            // as a pass made an unimplemented statement look like a correctly refused one, and
            // that inflated the pass count of every file with error steps.
            if slt_error_is_rejection(error) {
              report.record(Passed)
            } else {
              match error {
                @engine.EngineError::NotSupported(feature~, ..) =>
                  // A refusal, recorded by name so the missing feature stays a task instead of a
                  // pass. The step is not marked diverged: the file expected this statement to
                  // fail and it did, so the next step sees the state the file assumes.
                  report.refuse(file.name, feature, sql)
                _ =>
                  // Internal: an invariant was violated, which is never the error a file asks
                  // for. A mismatch keeps it visible; a pass would hide a bug.
                  report.record(
                    Mismatched(
                      sql +
                      ": expected an error, engine failed internally: " +
                      error.message(),
                    ),
                  )
              }
            }
        }
      Query(sql, types, expected) =>
        // Float formatting is a separate problem from query semantics; comparing it as text
        // would produce mismatches that say nothing about the engine.
        if types.contains("?") {
          report.record(Skipped("query type " + types))
        } else {
          match db.execute(sql) {
            Err(error) =>
              match slt_is_unsupported(error) {
                Some(feature) => report.refuse(file.name, feature, sql)
                None => report.record(Mismatched(sql + ": " + error.message()))
              }
            Ok(output) => {
              let actual : Array[Array[String]] = []
              // The raw scalars, kept for the numeric fallback below: DuckDB compares a
              // numeric cell by value when its text does not match.
              let actual_values : Array[Array[@engine.Scalar]] = []
              // One flag per actual cell: TRUE when the engine produced a BOOLEAN value. The
              // comparator needs the type because SQLLogicTest compares BOOLEAN cells
              // differently from text cells (see slt_boolean_cell_matches).
              let actual_bool : Array[Array[Bool]] = []
              for chunk in output.chunks {
                for r = 0; r < chunk.row_count; r = r + 1 {
                  let row : Array[String] = []
                  let bool_row : Array[Bool] = []
                  let value_row : Array[@engine.Scalar] = []
                  for c = 0; c < chunk.columns.length(); c = c + 1 {
                    // One character per column in the type string.
                    let type_char = if c < types.length() {
                      let chars = types.to_array()
                      chars[c].to_string()
                    } else {
                      "I"
                    }
                    let value = chunk.value_at(r, c)
                    value_row.push(value)
                    bool_row.push(
                      match value {
                        @engine.Scalar::Bool(_) => true
                        _ => false
                      },
                    )
                    let rendered = slt_render_typed(value, type_char)
                    // `R` means "compare as a float rounded to three decimals", and it has to
                    // apply to THIS side too. Normalising only the expected text made `24` and
                    // `24.000` disagree for the same value.
                    row.push(
                      if (type_char == "R" || type_char == "?") &&
                        rendered != "NULL" {
                        normalise_float_text(rendered)
                      } else {
                        rendered
                      },
                    )
                  }
                  actual.push(row)
                  actual_bool.push(bool_row)
                  actual_values.push(value_row)
                }
              }
              // SQLLogicTest's `R` means "compare as floats rounded to three decimals", applied
              // to BOTH sides. The files often write `3` where the value is 3.000, so normalising
              // only our side would manufacture a mismatch out of formatting.
              let normalised : Array[Array[String]] = []
              let type_chars = types.to_array()
              for i = 0; i < expected.length(); i = i + 1 {
                let row : Array[String] = []
                for c = 0; c < expected[i].length(); c = c + 1 {
                  // The expected cell is already the VALUE: DuckDB spells an empty string
                  // "(empty)" on the result side, and scripts/generate_slt_corpus.py translates
                  // that spelling to the empty string once, at intake. The comparator therefore
                  // carries no "(empty)" rule at all -- one translation, one place, and a
                  // literal "(empty)" in a file stays distinguishable from the empty string.
                  let cell = expected[i][c]
                  let is_float = c < type_chars.length() &&
                    type_chars[c].to_string() == "R"
                  // An empty cell is the empty string, not a float: normalising it would turn
                  // "" into ".000".
                  if is_float && cell != "NULL" && cell != "" {
                    row.push(normalise_float_text(cell))
                  } else {
                    row.push(cell)
                  }
                }
                normalised.push(row)
              }
              // SQLLogicTest's `rowsort` directive says the row ORDER is not significant.
              // The comparator used to ignore the directive and compare row by row, so a
              // correct answer returned in a different order was counted as a mismatch
              // (`query I rowsort` in overlay.test is exactly that shape). Sorting both sides
              // is what the directive asks for; it cannot hide an ordering defect, because the
              // file itself declares the order meaningless.
              let rowsort = types.contains("rowsort")
              let actual_order = if rowsort {
                row_order_by_text(actual)
              } else {
                Array::makei(actual.length(), fn(i) { i })
              }
              let expected_order = if rowsort {
                row_order_by_text(normalised)
              } else {
                Array::makei(normalised.length(), fn(i) { i })
              }
              if actual.length() != normalised.length() {
                report.record(
                  Mismatched(
                    sql +
                    ": " +
                    normalised.length().to_string() +
                    " rows expected, " +
                    actual.length().to_string() +
                    " returned",
                  ),
                )
              } else {
                let mut same = true
                for k = 0; k < normalised.length(); k = k + 1 {
                  let i = actual_order[k]
                  let j = expected_order[k]
                  if actual[i].length() != normalised[j].length() {
                    same = false
                  } else {
                    for c = 0; c < normalised[j].length(); c = c + 1 {
                      if actual[i][c] != normalised[j][c] {
                        // A BOOLEAN cell is compared by value, not by spelling: DuckDB's own
                        // SQLLogicTest runner renders it as 1/0 and accepts true/false/1/0 on
                        // the expected side (test/sqlite/result_helper.cpp). Comparing the
                        // text exactly made a correct boolean answer a mismatch.
                        if !(actual_bool[i][c] &&
                          slt_boolean_cell_matches(
                            actual[i][c],
                            normalised[j][c],
                          )) &&
                          !slt_numeric_cell_matches(
                            actual_values[i][c],
                            normalised[j][c],
                          ) &&
                          !slt_text_null_matches(
                            actual_values[i][c],
                            normalised[j][c],
                          ) {
                          same = false
                        }
                      }
                    }
                  }
                }
                if same {
                  report.record(Passed)
                } else {
                  // Name the first differing cell: "rows differ" is a symptom, not a diagnosis.
                  let mut detail = sql + ": rows differ"
                  let mut reported = false
                  for k = 0; k < normalised.length() && !reported; k = k + 1 {
                    let i = actual_order[k]
                    let j = expected_order[k]
                    if actual[i].length() == normalised[j].length() {
                      for c = 0; c < normalised[j].length(); c = c + 1 {
                        if !reported &&
                          actual[i][c] != normalised[j][c] &&
                          !(actual_bool[i][c] &&
                          slt_boolean_cell_matches(
                            actual[i][c],
                            normalised[j][c],
                          )) &&
                          // The same value rules the pass/fail decision used. Without the
                          // numeric fallback a row that failed on a later cell could be
                          // reported against a cell that actually agrees by value, which is a
                          // diagnosis that points at the wrong column.
                          !slt_numeric_cell_matches(
                            actual_values[i][c],
                            normalised[j][c],
                          ) &&
                          !slt_text_null_matches(
                            actual_values[i][c],
                            normalised[j][c],
                          ) {
                          detail = sql +
                            ": row " +
                            (k + 1).to_string() +
                            " column " +
                            (c + 1).to_string() +
                            " expected " +
                            normalised[j][c] +
                            ", got " +
                            actual[i][c]
                          reported = true
                        }
                      }
                    }
                  }
                  report.record(Mismatched(detail))
                }
              }
            }
          }
        }
    }
  }
}
