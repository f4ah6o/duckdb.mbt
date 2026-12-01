///|
/// Map a SQL type keyword to a logical type.
///
/// Returns `None` when the word is not a type name, which lets callers distinguish
/// "not a type" from "a type this engine does not implement yet". DATE and TIMESTAMP
/// are recognised so the parser can report them as explicitly unsupported instead of
/// emitting a confusing syntax error.
pub fn logical_type_from_keyword(word : String) -> LogicalType? {
  match word.to_lower() {
    "boolean" | "bool" => Some(Boolean)
    "tinyint" | "int1" => Some(TinyInt)
    "smallint" | "int2" => Some(SmallInt)
    "integer" | "int" | "int4" | "signed" => Some(Integer)
    "bigint" | "int8" | "long" => Some(BigInt)
    "float" | "float4" | "real" => Some(Float)
    "double" | "float8" => Some(Double)
    "varchar" | "text" | "string" | "char" | "bpchar" => Some(Varchar)
    "blob" | "bytea" | "binary" | "varbinary" => Some(Blob)
    "date" => Some(Date)
    "timestamp" | "datetime" => Some(Timestamp)
    _ => None
  }
}

///|
/// Whether a recognised type is executable in this increment.
///
/// Kept as a separate predicate so the parser can emit `NotSupported` with a precise
/// feature name, and so the support manifest has a single place to consult.
pub fn logical_type_is_supported(t : LogicalType) -> Bool {
  match t {
    Date | Timestamp => false
    _ => true
  }
}

///|
/// Convert a numeric literal's text into a typed scalar.
///
/// DuckDB types an integer literal that fits in 32 bits as INTEGER and wider ones as
/// BIGINT. A literal with a decimal point or an exponent is typed DOUBLE here; DuckDB
/// would use DECIMAL for a plain decimal literal, so this is a documented P1 deviation
/// that the differential corpus records rather than hides.
pub fn parse_numeric_literal(
  text : String,
) -> Result[(Scalar, LogicalType), EngineError] {
  if text.contains(".") || text.contains("e") || text.contains("E") {
    let value : Double = @str.parse_double(text) catch {
      _ =>
        return Err(
          EngineError::Conversion(
            message="could not parse numeric literal '" + text + "'",
          ),
        )
    }
    Ok((Scalar::Double(value), Double))
  } else {
    let value : Int64 = @str.parse_int64(text) catch {
      _ =>
        return Err(
          EngineError::Conversion(
            message="integer literal out of range: '" + text + "'",
          ),
        )
    }
    if value >= -2147483648L && value <= 2147483647L {
      Ok((Scalar::Int(value), Integer))
    } else {
      Ok((Scalar::Int(value), BigInt))
    }
  }
}
