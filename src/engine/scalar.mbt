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
  }
}
