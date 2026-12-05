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
    // Unsigned widths. DuckDB's uint8/uint16/uint32/uint64 aliases are the same types; the
    // parser lowercases the word, so the lowercase spellings in the corpus match here too.
    "utinyint" | "uint8" => Some(UTinyInt)
    "smallint" | "int2" => Some(SmallInt)
    "usmallint" | "uint16" => Some(USmallInt)
    // The width-numbered aliases DuckDB ships: INT32 is INTEGER and INT64 is BIGINT, while
    // INT8/INT16/INT128 keep their own rows below (INT8 is BIGINT, not TINYINT -- that is
    // INT1). Measured on 2.0.1: typeof(NULL::INT32) is INTEGER, typeof(NULL::INT64) is BIGINT.
    "integer" | "int" | "int4" | "int32" | "signed" => Some(Integer)
    "uinteger" | "uint32" => Some(UInteger)
    "bigint" | "int8" | "int64" | "long" => Some(BigInt)
    "ubigint" | "uint64" => Some(UBigInt)
    "hugeint" | "int16" | "int128" => Some(HugeInt)
    // UHUGEINT is a real unsigned 128-bit type in DuckDB (as is UBIGINT at 64 bits). Only
    // the 128-bit one is implemented here; its aliases are DuckDB's own.
    "uhugeint" | "uint128" => Some(UHugeInt)
    // UUID is a 128-bit identifier with its own display form and its own cast rules; the
    // GUID alias is DuckDB's own and types the same way.
    "uuid" | "guid" => Some(Uuid)
    // DuckDB's arbitrary-precision integer type. VARINT is its backwards-compatible alias and
    // the ORACLE agrees: typeof('0'::VARINT) is BIGNUM.
    "bignum" | "varint" => Some(Bignum)
    "float" | "float4" | "real" => Some(Float)
    "double" | "float8" => Some(Double)
    "varchar" | "text" | "string" | "char" | "bpchar" => Some(Varchar)
    "blob" | "bytea" | "binary" | "varbinary" => Some(Blob)
    "date" => Some(Date)
    "timestamp" | "datetime" => Some(Timestamp)
    // The unit-specific timestamp types and the time-of-day family. TIMESTAMPTZ/TIMETZ are also
    // spelled as the multi-word `TIMESTAMP WITH TIME ZONE` / `TIME WITH TIME ZONE`, which
    // `parse_base_type` folds onto the same logical types.
    "timestamp_s" => Some(TimestampS)
    "timestamp_ms" => Some(TimestampMs)
    "timestamp_ns" => Some(TimestampNs)
    "timestamptz" => Some(TimestampTz)
    "timestamptz_ns" => Some(TimestampTzNs)
    "time" => Some(Time)
    "time_ns" => Some(TimeNs)
    "timetz" => Some(TimeTz)
    "interval" => Some(Interval)
    // BIT and its DuckDB synonym BITSTRING: a bitstring value type.
    "bit" | "bitstring" => Some(Bit)
    // VARIANT is DuckDB's dynamically typed value. The TYPE is now parsed because the value
    // rules exist (cast in and out, typed comparison, field access, STATS); see
    // variant_value.mbt. It was previously refused as a type name this engine did not have.
    "variant" => Some(Variant)
    _ => None
  }
}

///|
/// Whether a recognised type is executable in this increment.
///
/// Kept as a separate predicate so the parser can emit `NotSupported` with a precise
/// feature name, and so the support manifest has a single place to consult.
pub fn logical_type_is_supported(t : LogicalType) -> Bool {
  // Every recognised logical type is now executable: the temporal family's casts landed with
  // this increment, so there is no parsed-but-unimplemented type left. The predicate is kept as
  // the single gate the parser and CREATE TABLE consult, and it stays separate from
  // `unimplemented_duckdb_type_name`, which names types this engine does not parse at all.
  match t {
    _ => true
  }
}

///|
/// The canonical name of a DuckDB type that this engine parses but does not implement, or
/// `None` when the word is not one of DuckDB's types at all.
///
/// Every spelling below is a cast target the pinned oracle (DuckDB 2.0.1) accepts, taken from
/// its own `duckdb_types()` catalogue. The parser reports one of these as `NotSupported` rather
/// than as a syntax error because the SQL is valid DuckDB: the engine lacks the type, and a
/// `statement error` step that happened to use one would otherwise be scored as a correct
/// rejection -- a refusal counted as a pass.
///
/// A word DuckDB does NOT accept as a type stays a parse error. `POINTER`, `HASH` and `ANY`
/// appear in the corpus (`hash_func.test` casts NULL to each of them), but DuckDB rejects those
/// casts itself: a catalog error for POINTER and HASH and a syntax error for ANY. Calling them
/// "not supported" would claim a capability the oracle does not have, so they are deliberately
/// absent here.
fn unimplemented_duckdb_type_name(word : String) -> String? {
  match word.to_lower() {
    // JSON is backed by VARCHAR in 2.0.1 but is still a separate logical type there
    // (typeof(NULL::JSON) is JSON), so it is unimplemented rather than silently VARCHAR.
    "json" => Some("JSON")
    "geometry" => Some("GEOMETRY")
    _ => None
  }
}

///|
/// Whether `word` names a type DuckDB already has, so `CREATE TYPE <word> ...` is DuckDB's
/// Catalog error "Type with name <word> already exists".
///
/// The list must cover every spelling the TYPE grammar resolves BEFORE a user type name: the
/// keyword table above, the multi-word/composite forms (`DECIMAL`, `STRUCT`, `LIST`, ...), and
/// the types this engine refuses by name. An alias created under one of them would be recorded in
/// the catalog and then never resolvable, because the built-in spelling wins on every later parse
/// -- a silent inconsistency rather than an error.
fn is_duckdb_builtin_type_name(word : String) -> Bool {
  if logical_type_from_keyword(word) is Some(_) {
    return true
  }
  if unimplemented_duckdb_type_name(word) is Some(_) {
    return true
  }
  match word.to_lower() {
    "varchar"
    | "char"
    | "character"
    | "national"
    | "timestamp"
    | "decimal"
    | "numeric"
    | "struct"
    | "row"
    | "map"
    | "enum"
    | "list"
    | "array"
    | "union" => true
    _ => false
  }
}

///|
/// The largest magnitude a signed 128-bit integer can hold, per sign. HUGEINT is
/// -2^127 .. 2^127-1, so the negative side has one more value than the positive side.
let hugeint_max_magnitude : String = "170141183460469231731687303715884105727"

///|
let hugeint_min_magnitude : String = "170141183460469231731687303715884105728"

///|
/// UHUGEINT's maximum, 2^128-1, as its decimal spelling. A positive integer literal above
/// HUGEINT's maximum and at most this value is typed UHUGEINT by DuckDB; above it, DuckDB 2.0.1
/// types the literal BIGNUM, which this engine does not implement.
let uhugeint_max_text : String = "340282366920938463463374607431768211455"

///|
/// Whether a positive integer literal fits UHUGEINT (and so must not be HUGEINT's error).
fn fits_uhugeint_literal(text : String) -> Bool {
  decimal_magnitude_at_most(text, uhugeint_max_text)
}

///|
/// Whether an unsigned decimal magnitude is at most `limit`, without converting it first.
///
/// Comparing the digit strings keeps an out-of-range literal out of the BigInt parser and
/// makes the boundary explicit: exactly 2^127 is a valid NEGATIVE literal and not a valid
/// positive one.
fn decimal_magnitude_at_most(digits : String, limit : String) -> Bool {
  let mut start = 0
  while start < digits.length() && digits[start] == '0' {
    start = start + 1
  }
  let trimmed = digits[start:].to_owned()
  if trimmed.length() != limit.length() {
    return trimmed.length() < limit.length()
  }
  trimmed <= limit
}

///|
/// Parse an integer literal whose sign the lexer separated, when it does not fit in 64 bits.
///
/// Returns `None` when the value is outside HUGEINT's range. That is a refusal, not a wrap:
/// DuckDB 2.0.1 would type a wider literal as UHUGEINT or BIGNUM, which this engine does not
/// implement, and silently wrapping it would turn a missing feature into a wrong answer.
pub fn parse_hugeint_literal(text : String, negative : Bool) -> Scalar? {
  let limit = if negative {
    hugeint_min_magnitude
  } else {
    hugeint_max_magnitude
  }
  if !decimal_magnitude_at_most(text, limit) {
    return None
  }
  let signed = if negative { "-" + text } else { text }
  match (Some(@str.parse_bigint(signed, radix=10)) catch { _ => None }) {
    Some(value) => Some(Scalar::HugeInt(value))
    None => None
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
  if text.contains("e") || text.contains("E") {
    // An exponent literal is a floating-point literal in DuckDB too (1e3 is DOUBLE).
    //
    // A magnitude above DOUBLE's range is INFINITY, not an error: DuckDB answers `Infinity` for
    // `1e309` and for `1e1000`, and `typeof(1e1000)` is DOUBLE. `parse_double_text` applies that
    // rule; MoonBit's own parser raises, which used to turn a valid literal into a refusal.
    // A leading-dot exponent literal (`.5e2`) is spelled with the zero DuckDB does not require;
    // the numeric-value parser wants the zero even though the DECIMAL width must not count it.
    let exponent_text = if text.has_prefix(".") { "0" + text } else { text }
    match parse_double_text(exponent_text) {
      Some(value) => Ok((Scalar::Double(value), Double))
      None =>
        return Err(
          EngineError::Conversion(
            message="could not parse numeric literal '" + text + "'",
          ),
        )
    }
  } else if text.contains(".") {
    // Oracle-checked: DuckDB types a plain decimal literal as DECIMAL(width, scale), where
    // width counts every digit written -- leading and trailing zeros included -- and scale
    // counts the digits after the point. `100.00` is DECIMAL(5,2); `0.5` is DECIMAL(2,1).
    let negative = text.has_prefix("-")
    let mut digits = ""
    let mut scale = 0
    let mut seen_dot = false
    for ch in text {
      if ch == '-' || ch == '+' {
        continue
      }
      if ch == '.' {
        seen_dot = true
        continue
      }
      digits = digits + ch.to_string()
      if seen_dot {
        scale = scale + 1
      }
    }
    if digits.length() == 0 || digits.length() > 38 {
      // Outside DuckDB's DECIMAL precision, or not a number at all: refuse rather than
      // invent a width.
      return Err(
        EngineError::NotSupported(
          feature="DECIMAL literal wider than 38 digits",
          detail="literal '" + text + "'",
        ),
      )
    }
    let signed = if negative { "-" + digits } else { digits }
    Ok(
      (Scalar::decimal_of_text(signed, scale), Decimal(digits.length(), scale)),
    )
  } else {
    match (Some(@str.parse_int64(text)) catch { _ => None }) {
      Some(value) =>
        if value >= -2147483648L && value <= 2147483647L {
          Ok((Scalar::Int(value), Integer))
        } else {
          Ok((Scalar::Int(value), BigInt))
        }
      None =>
        // Out of Int64 but inside HUGEINT: DuckDB types an integer literal by the smallest
        // type that holds it, so this one is HUGEINT rather than an error.
        match parse_hugeint_literal(text, false) {
          Some(value) => Ok((value, HugeInt))
          None =>
            // Past HUGEINT's maximum, DuckDB's next type is UHUGEINT (oracle-checked:
            // typeof(170141183460469231731687303715884105728) is UHUGEINT). Only a positive
            // literal can get here, because the lexer separates the sign.
            if fits_uhugeint_literal(text) {
              match
                (Some(@str.parse_bigint(text, radix=10)) catch { _ => None }) {
                Some(value) => Ok((Scalar::UHugeInt(value), UHugeInt))
                None =>
                  return Err(
                    EngineError::Conversion(
                      message="integer literal out of range: '" + text + "'",
                    ),
                  )
              }
            } else {
              // Wider than UHUGEINT: DuckDB types the literal BIGNUM (oracle-checked:
              // typeof(340282366920938463463374607431768211456) is BIGNUM) and prints every
              // digit exactly. The value is exact here too; arithmetic over it is refused by
              // name rather than wrapped, so a wide literal can never become a wrong number.
              match
                (Some(@str.parse_bigint(text, radix=10)) catch { _ => None }) {
                Some(value) => Ok((Scalar::Bignum(value), Bignum))
                None =>
                  return Err(
                    EngineError::NotSupported(
                      feature="integer literal wider than UHUGEINT (BIGNUM)",
                      detail="integer literal '" +
                        text +
                        "' could not be parsed as an arbitrary-precision integer",
                    ),
                  )
              }
            }
        }
    }
  }
}
