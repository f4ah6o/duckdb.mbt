///|
/// A single SQL value with its MoonBit representation, independent of the logical
/// type that gives it meaning.
///
/// `Scalar` is the boundary type: it appears in literals, in comparison results, and
/// when a column cell is materialized for observation. Execution hot paths work on
/// `Column` arrays instead, never on boxed `Scalar` cells.
pub(all) enum Scalar {
  /// SQL NULL. Distinct from every non-NULL value, including empty text and zero.
  Null
  /// BOOLEAN.
  Bool(Bool)
  /// Any integer logical type, widened to 64 bits for uniform arithmetic.
  Int(Int64)
  /// FLOAT.
  Float(Float)
  /// DOUBLE.
  Double(Double)
  /// VARCHAR.
  String(String)
  /// BLOB.
  Blob(Bytes)
  /// DATE, as days since 1970-01-01.
  Date(Int32)
  /// TIMESTAMP, as microseconds since 1970-01-01 00:00:00.
  Timestamp(Int64)
  /// HUGEINT, exact. Never widened to Double.
  HugeInt(@big.BigInt)
  /// DECIMAL, as an exact unscaled integer plus the scale that interprets it. `2.50` at
  /// scale 2 is the integer 250; the value is never approximated through Double.
  Decimal(@big.BigInt, Int32)
}

///|
/// Whether this is SQL NULL.
pub fn Scalar::is_null(self : Scalar) -> Bool {
  match self {
    Null => true
    _ => false
  }
}

///|
/// Canonical text form, used for observation reports and snapshot files.
///
/// This is not DuckDB's display formatting; it is a stable, unambiguous encoding for
/// comparison. `NULL` is spelled `NULL` so it can never collide with the empty string
/// or with the text `""`.
pub fn Scalar::to_canonical_string(self : Scalar) -> String {
  match self {
    Null => "NULL"
    Bool(b) => if b { "true" } else { "false" }
    Int(i) => i.to_string()
    Float(f) => f.to_string()
    Double(d) => d.to_string()
    String(s) => s
    Blob(b) => b.to_string()
    Date(d) => d.to_string()
    Timestamp(t) => t.to_string()
    HugeInt(h) => h.to_string()
    Decimal(u, scale) => decimal_canonical_string(u, scale)
  }
}

///|
/// Canonical text for an exact DECIMAL: the unscaled digits with the decimal point
/// inserted at `scale` places from the right.
///
/// The value never passes through Double, so no digit is lost or invented; `2.50` at scale 2
/// and `2.5` at scale 1 render differently because they are different values to the binder.
fn decimal_canonical_string(unscaled : @big.BigInt, scale : Int32) -> String {
  let negative = unscaled.compare_int(0) < 0
  let magnitude = if negative { unscaled.abs() } else { unscaled }
  let digits = magnitude.to_string()
  let scale_int = scale.to_int()
  let mut padded = digits
  while padded.length() < scale_int + 1 {
    padded = "0" + padded
  }
  let cut = padded.length() - scale_int
  let mut body = if negative { "-" } else { "" }
  let mut index = 0
  for ch in padded {
    if index == cut && scale_int > 0 {
      body = body + "."
    }
    body = body + ch.to_string()
    index = index + 1
  }
  body
}
