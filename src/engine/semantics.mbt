///|
/// True for the floating types, which absorb every other numeric.
pub fn LogicalType::is_floating(self : LogicalType) -> Bool {
  match self {
    Float => true
    Double => true
    _ => false
  }
}

///|
/// Numeric promotion for two types, following DuckDB's widening order.
///
/// The wide and scaled types are resolved first. Leaving them to `numeric_rank` was a real
/// defect: `promote_numeric(HugeInt, Integer)` returned `Integer`, so `SUM(BIGINT) + 1` was
/// typed 32-bit, and a decimal met an integer and lost its scale.
fn promote_numeric(left : LogicalType, right : LogicalType) -> LogicalType {
  if left.is_floating() || right.is_floating() {
    let a = left.numeric_rank()
    let b = right.numeric_rank()
    return if a >= b { left } else { right }
  }
  match (left, right) {
    (Decimal(_, s1), Decimal(_, s2)) => if s1 >= s2 { left } else { right }
    (Decimal(_, _), _) => left
    (_, Decimal(_, _)) => right
    // Every integer pair is decided by promote_unsigned_integer, which includes the UHUGEINT
    // case: UHUGEINT beside a signed width has no common integer type (its 128 unsigned bits
    // would need a 129-bit signed holder), so DuckDB promotes the pair to DOUBLE. Measured on
    // 2.0.1: typeof(HUGEINT + UHUGEINT), typeof(BIGINT + UHUGEINT) and typeof(INTEGER + UHUGEINT)
    // are all DOUBLE, and `-2^127 % 2^127` is a DOUBLE modulo (-0.0). A UHUGEINT beside an
    // untyped integer LITERAL is a different case: the binder coerces the literal to UHUGEINT,
    // which is why `'340...'::UHUGEINT + 1` stays exact.
    _ =>
      match promote_unsigned_integer(left, right) {
        Some(promoted) => promoted
        None =>
          match (left, right) {
            // A 128-bit SIGNED value absorbs every narrower integer; numeric_rank has no entry
            // for HUGEINT, so without this arm the fallback below would resolve HUGEINT against
            // INTEGER to INTEGER and then fail to fit the value.
            (HugeInt, _) | (_, HugeInt) => HugeInt
            (UHugeInt, _) | (_, UHugeInt) => Double
            _ => {
              let a = left.numeric_rank()
              let b = right.numeric_rank()
              let rank = if a > b { a } else { b }
              if rank <= 0 {
                TinyInt
              } else if rank == 1 {
                SmallInt
              } else if rank == 2 {
                Integer
              } else if rank == 3 {
                BigInt
              } else if rank == 4 {
                Float
              } else {
                Double
              }
            }
          }
      }
  }
}

///|
/// The width in bits of an unsigned integer logical type, or `None`.
fn unsigned_width(type_ : LogicalType) -> Int32? {
  match type_ {
    UTinyInt => Some(8)
    USmallInt => Some(16)
    UInteger => Some(32)
    UBigInt => Some(64)
    // UHUGEINT is an unsigned width like the other four. Leaving it out sent its pairs to the
    // signed fallback, where HUGEINT's arm won and `HUGEINT % UHUGEINT` resolved to HUGEINT
    // instead of DOUBLE.
    UHugeInt => Some(128)
    _ => None
  }
}

///|
/// The width in bits of a signed integer logical type, or `None`.
fn signed_int_width(type_ : LogicalType) -> Int32? {
  match type_ {
    TinyInt => Some(8)
    SmallInt => Some(16)
    Integer => Some(32)
    BigInt => Some(64)
    // HUGEINT is the 128-bit signed width; its pair with UHUGEINT needs the 129-bit signed
    // holder that does not exist and so promotes to DOUBLE (see promote_unsigned_with_signed).
    HugeInt => Some(128)
    _ => None
  }
}

///|
/// The unsigned logical type of a width in bits.
fn unsigned_type_of_width(width : Int32) -> LogicalType {
  if width <= 8 {
    UTinyInt
  } else if width <= 16 {
    USmallInt
  } else if width <= 32 {
    UInteger
  } else if width <= 64 {
    UBigInt
  } else {
    UHugeInt
  }
}

///|
/// The signed logical type of a width in bits.
fn signed_type_of_width(width : Int32) -> LogicalType {
  if width <= 8 {
    TinyInt
  } else if width <= 16 {
    SmallInt
  } else if width <= 32 {
    Integer
  } else if width <= 64 {
    BigInt
  } else {
    HugeInt
  }
}

///|
/// DuckDB's arithmetic promotion when at least one operand is an unsigned width.
///
/// Oracle-checked pair by pair against 2.0.1:
/// - two unsigned operands keep the wider unsigned type (`UTINYINT + USMALLINT` is USMALLINT),
///   and the arithmetic is range-checked against it rather than wrapped;
/// - a signed type strictly wider than the unsigned one is the result
///   (`UTINYINT + SMALLINT` is SMALLINT, `UTINYINT + BIGINT` is BIGINT);
/// - otherwise the pair widens to BIGINT, and to HUGEINT once UBIGINT is involved
///   (`UTINYINT + TINYINT` and `UINTEGER + INTEGER` are BIGINT, `UBIGINT + INTEGER` is
///   HUGEINT). These are the engine's own answers, not a guess: a same-width signed result
///   could not hold the unsigned range, so DuckDB widens further than a minimal fit.
fn promote_unsigned_integer(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType? {
  let left_unsigned = unsigned_width(left)
  let right_unsigned = unsigned_width(right)
  match (left_unsigned, right_unsigned) {
    (Some(a), Some(b)) =>
      Some(unsigned_type_of_width(if a >= b { a } else { b }))
    (Some(uw), None) =>
      match signed_int_width(right) {
        Some(sw) => Some(promote_unsigned_with_signed(uw, sw))
        None => None
      }
    (None, Some(uw)) =>
      match signed_int_width(left) {
        Some(sw) => Some(promote_unsigned_with_signed(uw, sw))
        None => None
      }
    (None, None) => None
  }
}

///|
fn promote_unsigned_with_signed(
  unsigned_bits : Int32,
  signed_bits : Int32,
) -> LogicalType {
  if signed_bits > unsigned_bits {
    signed_type_of_width(signed_bits)
  } else if unsigned_bits >= 128 {
    // UHUGEINT holds 0..2^128-1, whose signed holder would need 129 bits. No signed type holds
    // both ranges, so DuckDB promotes the pair to DOUBLE -- measured on 2.0.1: typeof(HUGEINT +
    // UHUGEINT), typeof(BIGINT + UHUGEINT) and typeof(INTEGER + UHUGEINT) are all DOUBLE, and
    // `-2^127 % 2^127` really is a DOUBLE modulo (-0.0), not a 128-bit one. Resolving the pair
    // to HUGEINT (the previous rule) both mislabelled the result and then rejected the value.
    Double
  } else if unsigned_bits >= 64 {
    HugeInt
  } else {
    BigInt
  }
}

///|
/// Parse an Int64, returning `None` instead of raising so callers can attach their own
/// error category.
fn try_parse_int64(text : String) -> Int64? {
  Some(@str.parse_int64(text)) catch {
    _ => None
  }
}

///|
/// Parse a Double, returning `None` on malformed input.
fn try_parse_double(text : String) -> Double? {
  // DuckDB's string-to-number cast ignores surrounding whitespace
  // (`CAST('   1e1' AS DOUBLE)` is 10.0), so the same text is trimmed here rather than
  // only in the integer path.
  //
  // `parse_double_text` rather than `parse_double`: DuckDB answers infinity for a literal above
  // DOUBLE's range (`'1e1000'::DOUBLE` is `Infinity`) where MoonBit's parser raises.
  parse_double_text(text.trim().to_owned())
}

///|
/// Overflow-checked 64-bit addition.
fn checked_add(a : Int64, b : Int64) -> Int64 raise EngineError {
  let r = a + b
  if (b > 0L && r < a) || (b < 0L && r > a) {
    raise EngineError::InvalidInput(message="BIGINT out of range")
  }
  r
}

///|
/// Overflow-checked 64-bit subtraction.
fn checked_sub(a : Int64, b : Int64) -> Int64 raise EngineError {
  let r = a - b
  if (b < 0L && r < a) || (b > 0L && r > a) {
    raise EngineError::InvalidInput(message="BIGINT out of range")
  }
  r
}

///|
/// Overflow-checked 64-bit multiplication.
fn checked_mul(a : Int64, b : Int64) -> Int64 raise EngineError {
  if a == 0L || b == 0L {
    return 0L
  }
  // Refuse the one product that overflows before the r / b check below divides: when
  // a == INT64_MIN and b == -1, r wraps to INT64_MIN and r / b raises SIGFPE on x86-64
  // (arm64 wraps and would silently return INT64_MIN). DuckDB reports the overflowing
  // product as an out-of-range error, which is what this raises.
  if a == -9223372036854775808L && b == -1L {
    raise EngineError::InvalidInput(message="BIGINT out of range")
  }
  let r = a * b
  if r / b != a {
    raise EngineError::InvalidInput(message="BIGINT out of range")
  }
  r
}

///|
/// Check an integer arithmetic result against the DESTINATION type's range.
///
/// DuckDB's arithmetic is typed: TINYINT + TINYINT is a TINYINT and 127 + 1 is an out-of-range
/// error, not a widened 128. The 64-bit helpers above catch the BIGINT boundary; this catches
/// the narrower ones. It is InvalidInput (an arithmetic range error), not Conversion.
fn integer_range_checked(
  value : Int64,
  target : LogicalType,
) -> Int64 raise EngineError {
  let (minimum, maximum) = match target {
    TinyInt => (-128L, 127L)
    SmallInt => (-32768L, 32767L)
    Integer => (-2147483648L, 2147483647L)
    _ => (-9223372036854775808L, 9223372036854775807L)
  }
  if value < minimum || value > maximum {
    raise EngineError::InvalidInput(
      message="out of range: integer arithmetic on " + target.sql_name(),
    )
  }
  value
}

///|
/// Round half away from zero, used by the numeric-STRING to integer path
/// (oracle-checked: 2.9 -> 3, -2.9 -> -3, 2.5 -> 3, -2.5 -> -3, 2.4 -> 2).
///
/// A DOUBLE/FLOAT source does NOT use this rule: it rounds half to even
/// (2.5 -> 2, 3.5 -> 4, -2.5 -> -2), pinned by "cast: double to integer rounds half to even".
///
/// Truncation would be wrong here, so the behaviour is implemented explicitly rather
/// than relying on any library tie-breaking rule.
fn round_half_away_from_zero(value : Double) -> Double {
  if value >= 0.0 {
    (value + 0.5).floor()
  } else {
    (value - 0.5).ceil()
  }
}

///|
/// Reject temporal casts until P3 rather than silently producing wrong values.
fn reject_temporal(target : LogicalType) -> Scalar raise EngineError {
  raise EngineError::NotSupported(
    feature="temporal cast",
    detail="CAST to " + target.sql_name() + " is scheduled for P3",
  )
}

///|
/// DuckDB's text-to-BOOLEAN rule, measured on 2.0.1.
///
/// The accepted spellings are case-insensitive `true`/`t`, `yes`/`y`, `false`/`f`, `no`/`n`, plus
/// the digits `1` and `0`. Everything else is a conversion error -- `'2'`, `'tr'` and `'1.5'` are
/// all refused, so the rule is a spelling table rather than "parse a number and test for
/// zero". Accepting only `true`/`false` (the previous rule) turned `CAST('yes' AS BOOLEAN)` into
/// an error the oracle does not raise.
fn bool_of_text(text : String) -> Bool raise EngineError {
  match text.to_lower() {
    "true" | "t" | "yes" | "y" | "1" => true
    "false" | "f" | "no" | "n" | "0" => false
    _ =>
      raise EngineError::Conversion(
        message="Could not convert string '" + text + "' to BOOL",
      )
  }
}

///|
/// CAST to BOOLEAN.
fn cast_to_bool(value : Scalar) -> Scalar raise EngineError {
  match value {
    Bool(b) => Bool(b)
    // Every integer width, DECIMAL and BIGNUM is a numeric cast: zero is false and every other
    // value is true (`CAST(2::DECIMAL(2,0) AS BOOLEAN)` is true on 2.0.1).
    Int(i) => Bool(i != 0L)
    UHugeInt(v) => Bool(!v.is_zero())
    HugeInt(v) => Bool(!v.is_zero())
    Bignum(v) => Bool(!v.is_zero())
    Float(f) => Bool(f != 0.0F)
    Double(d) => Bool(d != 0.0)
    // A DECIMAL is true exactly when its exact unscaled value is not zero; routing it through
    // Double would make a value that is zero at its own scale depend on the conversion.
    Decimal(unscaled, _) => Bool(!unscaled.is_zero())
    String(s) => Bool(bool_of_text(s))
    Null => Null
    _ =>
      raise EngineError::Conversion(message="cannot cast this value to BOOLEAN")
  }
}

///|
/// CAST to one of the signed integer types.
///
/// The target matters: DuckDB range-checks a floating or unsigned-128-bit source against the
/// DESTINATION width, so `1e19::DOUBLE::BIGINT` and `2147483648::UHUGEINT::INTEGER` are
/// conversion errors rather than wrapped values. Range checks for the narrower targets from an
/// integer source are a separate, still open gap (P3's integer-width work) and are not widened
/// here, because changing them would silently alter existing answers.
fn cast_to_int(
  value : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  match value {
    Bool(b) => Int(if b { 1L } else { 0L })
    // An integer source is range-checked against the destination. Every integer width is stored
    // in this engine's one 64-bit payload, so without the check a narrow target kept an
    // out-of-range value: 300::TINYINT answered 300 where DuckDB raises a conversion error. The
    // check is here, in the single CAST rule, rather than in any caller that noticed it.
    Int(i) =>
      if target == BigInt {
        Int(i)
      } else {
        Int(checked_int_of_bigint(@big.BigInt::from_int64(i), target))
      }
    // A floating source rounds half to EVEN and is then checked against the destination range
    // (oracle-checked: 2.5 -> 2, 3.5 -> 4, 1e19 -> error).
    Float(f) =>
      Int(
        checked_int_of_bigint(
          bigint_of_double_rounded(Float::to_double(f)),
          target,
        ),
      )
    Double(d) => Int(checked_int_of_bigint(bigint_of_double_rounded(d), target))
    // A DECIMAL source is exact, so it rounds half away from zero on the digits and is then
    // checked against the DESTINATION width. Without that check `128::DECIMAL(3,0)::TINYINT`
    // answered 128 where DuckDB raises a conversion error, and the same hole accepted every
    // DECIMAL-to-integer value that the destination type cannot hold.
    Decimal(unscaled, scale) =>
      Int(
        checked_int_of_bigint(bigint_of_scaled_rounded(unscaled, scale), target),
      )
    // A 128-bit source is exact, so it converts exactly or not at all: the destination width is
    // checked and an out-of-range value is a conversion error rather than a wrapped integer.
    UHugeInt(v) => Int(checked_int_of_bigint(v, target))
    HugeInt(v) => Int(checked_int_of_bigint(v, target))
    String(s) =>
      // DuckDB parses the whole numeric-string grammar here, not only a plain integer:
      // exponent notation, a fractional part and surrounding whitespace are all accepted,
      // and the value is rounded half away from zero.
      //
      // The grammar is DuckDB's, not MoonBit's `parse_int64`: a base prefix may not carry a
      // sign and `0o` is not a prefix at all, so `'-0b1'::INT` is a conversion error while
      // `'0b1'::INT` is 1. The result is then range-checked against the destination, which is
      // what makes `'300'::TINYINT` an error instead of the wrapped value it used to answer.
      match integer_from_prefixed_text(s) {
        Some(v) => Int(checked_int_of_bigint(v, target))
        None =>
          match integer_from_decimal_text(s, 39) {
            Some(v) => Int(checked_int_of_bigint(v, target))
            None =>
              raise EngineError::Conversion(
                message="could not cast '" + s + "' to BIGINT",
              )
          }
      }
    Null => Null
    _ =>
      raise EngineError::Conversion(
        message="cannot cast this value to an integer",
      )
  }
}

///|
/// The exact integer an Int64 can hold for `target`, or an out-of-range conversion error.
fn checked_int_of_bigint(
  value : @big.BigInt,
  target : LogicalType,
) -> Int64 raise EngineError {
  if value.compare(int_type_min(target)) < 0 ||
    value.compare(int_type_max(target)) > 0 {
    raise EngineError::Conversion(
      message="value " +
        value.to_string() +
        " is out of range for the destination type " +
        target.sql_name(),
    )
  }
  match (Some(@str.parse_int64(value.to_string())) catch { _ => None }) {
    Some(v) => v
    None =>
      raise EngineError::Conversion(
        message="value is out of range for the destination type " +
          target.sql_name(),
      )
  }
}

///|
/// The smallest value an integer logical type can hold, exactly.
fn int_type_min(target : LogicalType) -> @big.BigInt {
  match target {
    TinyInt => @big.BigInt::from_int64(-128L)
    SmallInt => @big.BigInt::from_int64(-32768L)
    Integer => @big.BigInt::from_int64(-2147483648L)
    _ => @big.BigInt::from_int64(-9223372036854775808L)
  }
}

///|
/// The largest value an integer logical type can hold, exactly.
fn int_type_max(target : LogicalType) -> @big.BigInt {
  match target {
    TinyInt => @big.BigInt::from_int64(127L)
    SmallInt => @big.BigInt::from_int64(32767L)
    Integer => @big.BigInt::from_int64(2147483647L)
    _ => @big.BigInt::from_int64(9223372036854775807L)
  }
}

///|
/// CAST to FLOAT.
fn cast_to_float(value : Scalar) -> Scalar raise EngineError {
  match value {
    Bool(b) => Float(if b { 1.0F } else { 0.0F })
    Int(i) => Float(Float::from_double(i.to_double()))
    // A 128-bit source goes through its correctly rounded DOUBLE projection, which is exactly
    // what DuckDB does: UHUGEINT's maximum casts to `inf` as FLOAT because 2^128-1 is beyond
    // FLOAT's largest finite value (oracle-checked).
    UHugeInt(v) => Float(Float::from_double(v.to_double()))
    HugeInt(v) => Float(Float::from_double(v.to_double()))
    Float(x) => Float(x)
    Double(d) => Float(Float::from_double(d))
    // DECIMAL to FLOAT is DECIMAL to DOUBLE followed by the narrowing, which is the same path
    // the DOUBLE cast already takes. Without this arm `10.0::FLOAT` was an error, and a
    // printf case that formats one could never be judged.
    //
    // The intermediate DOUBLE must be the correctly rounded one: scaling a doubled unscaled
    // integer by a doubled power of ten rounds twice, so the value routed to FLOAT could be a
    // neighbouring double before the narrowing even started.
    Decimal(unscaled, scale) =>
      match parse_double_text(decimal_canonical_string(unscaled, scale)) {
        Some(value) => Float(Float::from_double(value))
        None =>
          raise EngineError::Conversion(
            message="could not cast DECIMAL to FLOAT",
          )
      }
    String(s) =>
      match try_parse_double(s) {
        Some(v) => Float(Float::from_double(v))
        None =>
          raise EngineError::Conversion(
            message="could not cast '" + s + "' to FLOAT",
          )
      }
    Null => Null
    _ =>
      raise EngineError::Conversion(message="cannot cast this value to FLOAT")
  }
}

///|
/// CAST to DOUBLE.
fn cast_to_double(value : Scalar) -> Scalar raise EngineError {
  match value {
    Bool(b) => Double(if b { 1.0 } else { 0.0 })
    Int(i) => Double(i.to_double())
    UHugeInt(v) => Double(v.to_double())
    HugeInt(v) => Double(v.to_double())
    Float(x) => Double(Float::to_double(x))
    Double(d) => Double(d)
    // A DECIMAL cast to DOUBLE is lossy by definition, but it must be the CORRECTLY ROUNDED
    // double: 25 at scale 1 is 2.5, and `99999999999999999999.99999` is 1e20, not the next
    // representable value above it. Scaling a doubled unscaled integer by a doubled power of ten
    // is two roundings, and that is exactly how it landed one ulp high or low (the DECIMAL text
    // and the `0.41` literal both did). The canonical decimal text is exact, so parsing it once
    // applies the single rounding DuckDB applies.
    Decimal(unscaled, scale) =>
      match parse_double_text(decimal_canonical_string(unscaled, scale)) {
        Some(value) => Double(value)
        None =>
          raise EngineError::Conversion(
            message="could not cast DECIMAL to DOUBLE",
          )
      }
    // BIGNUM may exceed DOUBLE's range. DuckDB raises a conversion error instead of answering
    // infinity, so the finite check is the observable rule: the max-double literal converts and
    // the next integer up does not.
    Bignum(v) => {
      let d = v.to_double()
      if d == 1.0 / 0.0 || d == -1.0 / 0.0 {
        raise EngineError::Conversion(
          message="Could not convert bignum " + v.to_string() + " to Double",
        )
      }
      Double(d)
    }
    String(s) =>
      match try_parse_double(s) {
        Some(v) => Double(v)
        None =>
          raise EngineError::Conversion(
            message="could not cast '" + s + "' to DOUBLE",
          )
      }
    Null => Null
    _ =>
      raise EngineError::Conversion(message="cannot cast this value to DOUBLE")
  }
}

///|
/// CAST to VARCHAR.
fn cast_to_varchar(value : Scalar) -> Scalar raise EngineError {
  match value {
    // A state's text is exactly what the state cell displays: the accumulator, bare when it is
    // one field and as a struct when it is several (measured on 2.0.1; see
    // aggregate_state_text). It is NOT serialized bytes, and the pinned oracle prints the same
    // text on every run.
    AggregateState(fields~, ..) => String(aggregate_state_text(fields))
    String(s) => String(s)
    Bool(b) => String(if b { "true" } else { "false" })
    Int(i) => String(i.to_string())
    // A FLOAT renders through DuckDB's own display rule, like a DOUBLE below: MoonBit's
    // `Float::to_string` writes `NaN` and `9` where DuckDB writes `nan` and `9.0`, and a
    // TEXT cast is compared as text (measured on 2.0.0: `'nan'::FLOAT::VARCHAR` is `nan`).
    Float(f) => String(duckdb_float_string(f))
    // A DOUBLE renders through DuckDB's own display rule, not `Double::to_string`: the two
    // differ in notation threshold and in the always-present fractional digit, so
    // `CAST(-1.8014398509481988e16 AS VARCHAR)` is `-1.8014398509481988e+16` and not the plain
    // digit string MoonBit writes. `to_duckdb_string` is that rule, and the renderer already
    // uses it for a DOUBLE cell -- a CAST is the same conversion.
    Double(d) => String(duckdb_double_string(d))
    // The exact types render their own digits; routing them through Double would lose them.
    HugeInt(v) => String(v.to_string())
    UHugeInt(v) => String(v.to_string())
    Bignum(v) => String(v.to_string())
    Decimal(unscaled, scale) =>
      String(decimal_canonical_string(unscaled, scale))
    // A BLOB becomes the escaped text DuckDB's own `CAST(blob AS VARCHAR)` produces, which
    // is also the text a BLOB cell, a format('{}', ...) argument and printf's %s write.
    Blob(b) => String(blob_text(b))
    // A STRUCT becomes exactly the text a struct column displays, which is what DuckDB's
    // CAST to VARCHAR produces for a nested value: {'a': 1, 'b': x}. A TUPLE renders
    // positionally the same way ((1, 2)), including the one-field trailing comma.
    Struct(_) | Tuple(_) => String(value.to_duckdb_string())
    // A LIST becomes exactly the text a list column displays: [1, 2, 3], with the element
    // quoting rules of the renderer. DuckDB's ListToVarcharCast renders the child vector with
    // the CHILD type's own VARCHAR rule and puts ", " between the elements, which is what the
    // renderer does; a nested child is written bare, which the recursion also does because each
    // level writes its own brackets. Measured: [[1, 2], [3]]::VARCHAR is [[1, 2], [3]].
    List(_) => String(value.to_duckdb_string())
    // A MAP becomes its display text, which is exactly what MapToVarcharCast produces:
    // {key=value, ...} with the map quoting rule per key and value.
    Map(_) => String(value.to_duckdb_string())
    // DATE, TIMESTAMP and every unit-specific or zone-aware temporal value render through their
    // own display rule, which is exactly what CAST(value AS VARCHAR) means in DuckDB.
    Date(_) | Timestamp(_) | Temporal(..) => String(value.to_duckdb_string())
    Null => Null
    _ =>
      raise EngineError::Conversion(message="cannot cast this value to VARCHAR")
  }
}

///|
/// Convert one scalar to `target`, mirroring DuckDB's CAST for the supported subset.
///
/// NULL casts to NULL of the target type without consulting the value, which is what
/// makes `CAST(NULL AS INTEGER)` well defined.
pub fn cast_scalar(
  value : Scalar,
  from : LogicalType,
  target : LogicalType,
) -> Scalar raise EngineError {
  // An untyped NULL casts to any target. It is handled before the LIST rules so that inserting a
  // SQL NULL into a list column stores NULL instead of being read as a CAST to LIST.
  // Every other target keeps its previous rule, including the temporal refusal.
  if from == Null && target is List(_) {
    return value
  }
  // An untyped NULL into a MAP column stores SQL NULL, exactly as it does for a LIST. The rule is
  // stated separately because `target is Map(_, _)` is not a one-payload `is` test.
  match target {
    Map(_, _) | Array(_, _) => if from == Null { return value }
    _ => ()
  }
  // An untyped NULL into a STRUCT column stores SQL NULL. The temporal refusal below stays for
  // every other target, so this is a named widening of exactly one rule, not a general one.
  if from == Null && target is Struct(_) {
    return value
  }
  // An untyped NULL into a TUPLE column stores SQL NULL. A VALUES list can hold `(1, 'x')` in one
  // row and a bare NULL in another; DuckDB unifies the column as a TUPLE and stores NULL for the
  // bare row, which is the same rule the LIST, MAP and STRUCT targets already follow.
  if from == Null && target is Tuple(_) {
    return value
  }
  // ENUM casts. An enum value IS its label: a VARCHAR converts by finding the label (exact and
  // case-sensitive -- measured on 2.0.1: 'SAD' does not match 'sad'), an enum converts to VARCHAR
  // as the label, and a cast between two DIFFERENT enum types is refused rather than re-indexed
  // (measured: 'sad'::mood::ab is a Conversion error). A cast from an enum to any other target
  // goes through the label text, which is what DuckDB does: `('ok'::e)::INTEGER` reports
  // "Could not convert string 'ok' to INT32".
  match target {
    Enum(labels~) => return cast_to_enum(value, from, labels)
    // A cast INTO a UNION picks a member: an existing union keeps its active tag when the
    // target has that member, and any other value takes the first member its type implicitly
    // casts to (rules and messages measured on 2.0.1 in cast_to_union).
    UnionType(tags) => return cast_to_union(value, from, tags)
    _ => ()
  }
  // A union value cast to any other target is its ACTIVE MEMBER's cast: the union carries the
  // member type with its tag, so the member's own rules apply unchanged.
  match from {
    UnionType(tags) =>
      match value {
        UnionValue(tag~, value~) => {
          let mut member_type = from
          for entry in tags {
            let (candidate, type_) = entry
            if candidate == tag {
              member_type = type_
            }
          }
          return cast_scalar(value, member_type, target)
        }
        _ => ()
      }
    _ => ()
  }
  match from {
    Enum(..) =>
      match value {
        Null => return Null
        Enum(labels~, index~) =>
          return cast_scalar(String(labels[index.to_int()]), Varchar, target)
        _ => ()
      }
    _ => ()
  }
  // The one cast INTO an aggregate state that DuckDB accepts: a value of the state's own DATA
  // type, which is what `INSERT INTO lttb_states VALUES ([{...}, NULL])` performs. lttb's
  // state IS its buffered point list, so importing that list is the whole conversion. Every
  // other AGGREGATE_STATE target keeps the refusal in the target dispatch below.
  match target {
    AggregateState(kind~, result~, ..) =>
      match kind {
        Lttb(_) => {
          if from == Null {
            return value
          }
          // The IMPORT is a LIST-to-LIST conversion: the state's point list is the value, and
          // each element goes through the ordinary scalar cast. Measured on 2.0.1 through the
          // corpus, the list a VALUES row holds is typed from its literals (DECIMAL, say) while
          // the state's result type is the aggregate's DOUBLE points, and DuckDB converts the
          // elements. A NULL of the state's type stays NULL, and the identity case is returned
          // as it stands rather than rebuilt.
          match (value, from, result) {
            (Null, _, _) => return value
            (List(values), List(from_inner), List(to_inner)) => {
              if from == result {
                return aggregate_state_value(kind, [("points", value)])
              }
              let converted : Array[Scalar] = []
              for element in values {
                converted.push(cast_scalar(element, from_inner, to_inner))
              }
              return aggregate_state_value(kind, [
                ("points", Scalar::List(converted)),
              ])
            }
            _ =>
              // Not the state's data type at all: the oracle's own TryVectorNullCast reports the
              // conversion error `Unimplemented type for cast (INTEGER -> AGGREGATE_STATE)`
              // (measured on 2.0.1 with `INSERT INTO lttb_states VALUES (5)`), so this is a
              // Conversion error rather than a missing feature here.
              raise EngineError::Conversion(
                message="Unimplemented type for cast (" +
                  from.sql_name() +
                  " -> AGGREGATE_STATE)",
              )
          }
        }
        _ => ()
      }
    _ => ()
  }
  // Casting TO BIGNUM. DuckDB 2.0.1's NumericToBignumCastSwitch
  // (src/function/cast/bignum_casts.cpp) implements exactly the integer widths, FLOAT, DOUBLE
  // and VARCHAR, and routes everything else -- BOOLEAN, DECIMAL, every temporal type, INTERVAL,
  // BLOB, BIT, UUID, LIST, ARRAY, STRUCT, MAP -- to its default `TryVectorNullCast`, which for a
  // non-NULL value is the CONVERSION error `Unimplemented type for cast (<src> -> BIGNUM)`.
  // That is the oracle's own rejection, not a missing feature here, so it is raised as
  // Conversion (a `statement error` step asking for it is then a pass for the right reason).
  // VARIANT is implemented by the variant rule below: a variant carries a concrete value and
  // `(1.5::DOUBLE::VARIANT)::BIGNUM` is a real 2.0.1 conversion.
  if target == Bignum && from != Bignum {
    if value is Scalar::Null {
      return value
    }
    match from {
      TinyInt
      | SmallInt
      | Integer
      | BigInt
      | UTinyInt
      | USmallInt
      | UInteger
      | UBigInt
      | HugeInt
      | UHugeInt
      | Float
      | Double
      | Varchar
      | Variant => ()
      _ =>
        raise EngineError::Conversion(
          message="Unimplemented type for cast (" +
            from.sql_name() +
            " -> BIGNUM)",
        )
    }
  }

  // BIT conversions. The payload is bit TEXT, so every direction here PARSES or PRINTS the bits
  // rather than treating the value as VARCHAR; an unimplemented target is refused by name.
  if from == Bit || target == Bit {
    if value is Scalar::Null {
      return value
    }
    if from == Bit {
      if target == Bit {
        return value
      }
      if target == Varchar {
        return value
      }
      if target == Blob {
        return bit_to_blob(value)
      }
      if bit_integer_width(target) > 0 {
        return bit_to_integer(value, target)
      }
      raise EngineError::NotSupported(
        feature="CAST from BIT to " + target.sql_name(),
        detail="BIT converts exactly to VARCHAR, BLOB and the 64-bit-and-narrower integer types; other targets are not implemented",
      )
    }
    if from == Varchar {
      return cast_varchar_to_bit(value)
    }
    if from == Blob {
      return cast_blob_to_bit(value)
    }
    if bit_integer_width(from) > 0 {
      return integer_to_bit(value, from)
    }
    raise EngineError::NotSupported(
      feature="CAST to BIT from " + from.sql_name(),
      detail="only VARCHAR, BLOB and the 64-bit-and-narrower integer types are converted to BIT",
    )
  }
  // VARIANT: both directions are implemented, and both are pinned against 2.0.1. Into a variant
  // every representable value wraps itself; out of one, a concrete target converts the CARRIED
  // value (measured: ('1'::VARIANT)::BIGINT is 1) while VARCHAR takes the variant's display text
  // (measured: (1::VARIANT)::VARCHAR is '1'). The rules live in variant_value.mbt next to the
  // comparator, so a variant value and its order cannot drift apart.
  if target == LogicalType::Variant {
    // A MAP cannot be encoded as a VARIANT here: DuckDB encodes it as an OBJECT and this
    // engine's variant value does not model a map's key/value types, so wrapping it would make
    // the display and the order a guess. Refused by name.
    match value {
      Map(_) =>
        raise EngineError::NotSupported(
          feature="CAST from MAP to VARIANT",
          detail="a VARIANT of a MAP would need the map's entry rule in the variant encoder and renderer; wrapping the value would display and order it by a rule this engine has not verified",
        )
      _ => ()
    }
    return cast_to_variant(value)
  }
  if from == LogicalType::Variant {
    return cast_from_variant(value, target)
  }
  // A LIST-to-LIST cast converts every element through the same scalar cast, which is what
  // DuckDB does: the element rule is the scalar rule, applied position by position. A cast the
  // element path refuses stays refused, so nothing is approximated. DuckDB renders a list to
  // VARCHAR as `[a, b]`, but that is a display conversion whose exact rules (quotes around
  // TIMESTAMP elements, NULL spelling) live in the renderer, not in the cast path, so it is
  // refused here rather than half-implemented.
  match (from, target) {
    // The empty list and a list of only NULLs have element type NULL. Casting one to a list of a
    // concrete element type adds no values and cannot change any value, so it is exact even
    // though the two types differ.
    (List(Null), List(_)) => return value
    (List(from_inner), List(to_inner)) =>
      if from == target {
        return value
      } else {
        match value {
          List(values) => {
            let out : Array[Scalar] = []
            for element in values {
              out.push(cast_scalar(element, from_inner, to_inner))
            }
            return Scalar::List(out)
          }
          // A NULL list of a declared type stays NULL; there is nothing to convert.
          Null => return value
          _ =>
            raise EngineError::Internal(
              message="a LIST cast received a non-LIST value",
            )
        }
      }
    // A LIST to an ARRAY of size n is the same elementwise conversion plus the SIZE CHECK that
    // makes the ARRAY type meaningful. Measured on 2.0.1, the mismatch is a Conversion error
    // ("Cannot cast list with length 2 to array with length 3"), never a padded or truncated
    // value.
    (List(from_inner), Array(to_inner, size)) =>
      match value {
        List(values) => {
          if values.length() != size.to_int() {
            raise EngineError::Conversion(
              message="Cannot cast list with length " +
                values.length().to_string() +
                " to array with length " +
                size.to_string(),
            )
          }
          let out : Array[Scalar] = []
          for element in values {
            out.push(cast_scalar(element, from_inner, to_inner))
          }
          return Scalar::List(out)
        }
        Null => return value
        _ =>
          raise EngineError::Internal(
            message="a LIST to ARRAY cast received a non-LIST value",
          )
      }
    // An ARRAY to an ARRAY keeps its size: the sizes are part of both types, and a mismatch is a
    // Conversion error ("Cannot cast array of size 2 to array of size 3"). Only the elements are
    // converted, position by position.
    (Array(from_inner, from_size), Array(to_inner, to_size)) =>
      if from == target {
        return value
      } else {
        match value {
          List(values) => {
            if from_size != to_size {
              raise EngineError::Conversion(
                message="Cannot cast array of size " +
                  from_size.to_string() +
                  " to array of size " +
                  to_size.to_string(),
              )
            }
            let out : Array[Scalar] = []
            for element in values {
              out.push(cast_scalar(element, from_inner, to_inner))
            }
            return Scalar::List(out)
          }
          Null => return value
          _ =>
            raise EngineError::Internal(
              message="an ARRAY cast received a non-list value",
            )
        }
      }
    // An ARRAY becomes a LIST of its element type; the size is dropped, no value changes.
    (Array(from_inner, _), List(to_inner)) =>
      match value {
        List(values) => {
          let out : Array[Scalar] = []
          for element in values {
            out.push(cast_scalar(element, from_inner, to_inner))
          }
          return Scalar::List(out)
        }
        Null => return value
        _ =>
          raise EngineError::Internal(
            message="an ARRAY to LIST cast received a non-list value",
          )
      }
    // An ARRAY to VARCHAR is the display conversion, the same text a list produces.
    (Array(_, _), Varchar) => ()
    // A VARCHAR holds DuckDB's list TEXT: '[12, 13, 14]', nested, with quotes and backslash
    // escapes. The split rules are DuckDB's own (string_to_list.mbt); each element then goes
    // through the SAME scalar cast, so an element conversion this engine refuses -- VARCHAR to
    // STRUCT, say -- stays refused instead of being approximated. A text that is not a list is
    // DuckDB's Conversion error, never a refusal.
    (Varchar, List(to_inner)) =>
      match value {
        String(text) =>
          match split_list_text(text) {
            None => raise string_to_list_conversion_error(text, target)
            Some(parts) => {
              let out : Array[Scalar] = []
              for part in parts {
                match part {
                  ListTextNull => out.push(Scalar::Null)
                  ListTextText(element) =>
                    out.push(
                      cast_scalar(Scalar::String(element), Varchar, to_inner),
                    )
                }
              }
              return Scalar::List(out)
            }
          }
        // A NULL VARCHAR casts to a NULL list: there is no text to split.
        Null => return value
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to LIST cast received a non-VARCHAR value",
          )
      }
    // A VARCHAR to an ARRAY is the list-text split plus the size check: the text must name
    // exactly n elements, and each element goes through the same scalar cast. Measured on 2.0.1:
    // the mismatch is a Conversion error whose message ends "the size of the array must match the
    // destination type".
    (Varchar, Array(to_inner, size)) =>
      match value {
        String(text) =>
          match split_list_text(text) {
            None => raise string_to_array_conversion_error(text, target)
            Some(parts) => {
              if parts.length() != size.to_int() {
                raise EngineError::Conversion(
                  message="Type VARCHAR with value '" +
                    text +
                    "' can't be cast to the destination type " +
                    target.sql_name() +
                    ", the size of the array must match the destination type",
                )
              }
              let out : Array[Scalar] = []
              for part in parts {
                match part {
                  ListTextNull => out.push(Scalar::Null)
                  ListTextText(element) =>
                    out.push(
                      cast_scalar(Scalar::String(element), Varchar, to_inner),
                    )
                }
              }
              return Scalar::List(out)
            }
          }
        Null => return value
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to ARRAY cast received a non-VARCHAR value",
          )
      }
    // A VARCHAR holds DuckDB's struct TEXT: {name: value, ...}, with quoted and escaped
    // names and nested values. The split rules are DuckDB's own (string_to_struct.mbt): a key
    // is matched against the DECLARED field names, an omitted field is NULL, and an unknown
    // key or a malformed text is the oracle's Conversion error. Every field then goes through
    // the same scalar cast, so a field conversion this engine refuses stays refused.
    (Varchar, Struct(fields)) =>
      match value {
        String(text) =>
          match
            split_struct_or_tuple_text(
              text,
              fields.map(fn(field) { field.name }),
            ) {
            None => raise string_to_struct_conversion_error(text, target)
            Some(parts) =>
              return Scalar::Struct(
                Array::makei(fields.length(), fn(i) raise EngineError {
                  let field = fields[i]
                  match parts[i] {
                    StructTextFieldNull => (field.name, Scalar::Null)
                    StructTextFieldText(field_text) =>
                      (
                        field.name,
                        cast_scalar(
                          Scalar::String(field_text),
                          Varchar,
                          field.type_,
                        ),
                      )
                  }
                }),
              )
          }
        // A NULL VARCHAR casts to a NULL struct: there is no text to split.
        Null => return value
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to STRUCT cast received a non-VARCHAR value",
          )
      }
    // A VARCHAR holds DuckDB's MAP TEXT: `{key=value, ...}` with quoted and escaped keys and
    // values. The split rules are the oracle's own (map_value.mbt), and each key and value then
    // goes through the SAME scalar cast, so `{x=1}::MAP(INTEGER, INTEGER)` is a CONVERSION error
    // and `{1=x}` stores a NULL value. A duplicate or NULL key makes the map invalid.
    (Varchar, Map(key_type, value_type)) =>
      match value {
        String(text) =>
          match split_map_text(text) {
            None => raise string_to_map_conversion_error(text, target)
            Some(parts) => {
              let out : Array[(Scalar, Scalar)] = []
              for part in parts {
                let (key_text, value_part) = part
                let key = cast_scalar(
                  Scalar::String(key_text),
                  Varchar,
                  key_type,
                )
                let value = match value_part {
                  MapTextNull => Scalar::Null
                  MapTextText(element) =>
                    cast_scalar(Scalar::String(element), Varchar, value_type)
                }
                out.push((key, value))
              }
              return Scalar::Map(check_map_entries(out))
            }
          }
        // A NULL VARCHAR casts to a NULL map: there is no text to split.
        Null => return value
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to MAP cast received a non-VARCHAR value",
          )
      }
    // A MAP-to-MAP cast converts every key and value through the same scalar cast, then applies
    // the same key validity rule: a key that becomes NULL (or collides with another) is invalid.
    (Map(from_key, from_value), Map(to_key, to_value)) =>
      if from == target {
        return value
      } else {
        match value {
          Map(entries) => {
            let out : Array[(Scalar, Scalar)] = []
            for entry in entries {
              let (key, element) = entry
              out.push(
                (
                  cast_scalar(key, from_key, to_key),
                  cast_scalar(element, from_value, to_value),
                ),
              )
            }
            return Scalar::Map(check_map_entries(out))
          }
          Null => return value
          _ =>
            raise EngineError::Internal(
              message="a MAP cast received a non-MAP value",
            )
        }
      }
    // A STRUCT becomes a MAP by taking each field NAME as a key and each field VALUE as the
    // value, positionally: measured on 2.0.1, `{'a': 1, 'b': 2}::MAP(VARCHAR, INTEGER)` is
    // {a=1, b=2} and `{'1': 10}::MAP(INTEGER, INTEGER)` casts the name '1' to 1. A NULL struct
    // stays a NULL map WITHOUT forcing the key cast, which is why the NULL check comes first:
    // DuckDB's executor short-circuits it (struct_to_map_null_cast.test exists for that).
    (Struct(fields), Map(key_type, value_type)) =>
      match value {
        Null => return value
        Struct(entries) => {
          let out : Array[(Scalar, Scalar)] = []
          for i = 0; i < entries.length() && i < fields.length(); i = i + 1 {
            let (_, field_value) = entries[i]
            out.push(
              (
                cast_scalar(Scalar::String(fields[i].name), Varchar, key_type),
                cast_scalar(field_value, fields[i].type_, value_type),
              ),
            )
          }
          return Scalar::Map(check_map_entries(out))
        }
        _ =>
          raise EngineError::Internal(
            message="a STRUCT to MAP cast received a non-STRUCT value",
          )
      }
    // A LIST to VARCHAR is the display conversion, and the renderer's rules for it are pinned
    // (cast_to_varchar), so it falls through to the target dispatch below instead of being
    // refused.
    (List(_), Varchar) => ()
    // A MAP to VARCHAR is the display conversion, pinned by map_display_string, so it falls
    // through to the target dispatch below instead of being refused.
    (Map(_, _), Varchar) => ()
    (List(_), _) | (_, List(_)) =>
      raise EngineError::NotSupported(
        feature="CAST to or from LIST",
        detail="only the identity cast, LIST to LIST, VARCHAR to LIST, and LIST to VARCHAR are implemented",
      )
    (Map(_, _), _) | (_, Map(_, _)) =>
      raise EngineError::NotSupported(
        feature="CAST to or from MAP",
        detail="only the identity cast, MAP to MAP, VARCHAR to MAP and MAP to VARCHAR are implemented",
      )
    (Array(_, _), _) | (_, Array(_, _)) =>
      raise EngineError::NotSupported(
        feature="CAST to or from ARRAY",
        detail="only LIST to ARRAY, ARRAY to ARRAY, ARRAY to LIST, VARCHAR to ARRAY and ARRAY to VARCHAR are implemented",
      )
    // A STRUCT keeps its own field values; the identity cast is exact, and anything else would
    // have to align fields by name or convert every field, which this engine does not implement.
    (Struct(from_fields), Struct(to_fields)) =>
      // A struct cast is exact when it only RELABELS the value: the same fields in the same
      // order, and every field either already the target type or NULL. That is the case VALUES
      // unification produces -- ({'i': 2, 's': NULL}) in a column of STRUCT(i INTEGER,
      // s VARCHAR) -- so no value is converted and the value is returned as it stands. A field
      // that would need a real conversion (INTEGER to BIGINT, say) is refused by name rather
      // than converted field by field.
      if type_cast_is_exact(from, target) {
        return value
      } else {
        // DuckDB aligns struct fields BY NAME: the TARGET declares the result's field order, a
        // source field the target does not name is DROPPED, and a target field the source does
        // not have is NULL (measured on 2.0.1: {'a': 1, 'b': 2}::STRUCT(b INTEGER, a INTEGER)
        // is {'b': 2, 'a': 1}, {'a': 1, 'b': 2}::STRUCT(a INTEGER) drops b, and
        // {'a': 1}::STRUCT(a INTEGER, b INTEGER) is {'a': 1, 'b': NULL}). Every aligned field
        // goes through the ordinary scalar cast, so an out-of-range field is the Conversion
        // error the oracle raises (measured: {'a': 100000}::STRUCT(a SMALLINT)).
        // DuckDB pairs the fields BY NAME and requires at least ONE pair: a target field set
        // that shares no name with the source is the Binder error "STRUCT to STRUCT cast must
        // have at least one matching member" (measured on 2.0.1), not an all-NULL struct.
        let mut matched = false
        for field in to_fields {
          if struct_field_index(from_fields, field.name) is Some(_) {
            matched = true
            break
          }
        }
        if !matched && to_fields.length() > 0 {
          raise EngineError::Binder(
            message="STRUCT to STRUCT cast must have at least one matching member, inputs are (" +
              from.sql_name() +
              ") and (" +
              target.sql_name() +
              ")",
          )
        }
        match value {
          Null => return value
          Struct(entries) => {
            let out : Array[(String, Scalar)] = []
            for i = 0; i < to_fields.length(); i = i + 1 {
              let to_field = to_fields[i]
              let converted = match
                struct_field_index(from_fields, to_field.name) {
                Some(index) =>
                  if index.to_int() < entries.length() &&
                    index.to_int() < from_fields.length() {
                    cast_scalar(
                      entries[index.to_int()].1,
                      from_fields[index.to_int()].type_,
                      to_field.type_,
                    )
                  } else {
                    Scalar::Null
                  }
                None => Scalar::Null
              }
              out.push((to_field.name, converted))
            }
            return Scalar::Struct(out)
          }
          _ =>
            raise EngineError::Internal(
              message="a STRUCT cast received a non-STRUCT value",
            )
        }
      }
    // A struct to VARCHAR is a display conversion, and the renderer's rules for it are pinned
    // (cast_to_varchar), so it falls through to the target dispatch below instead of being
    // refused.
    (Struct(_), Varchar) => ()
    // A TUPLE casts POSITIONALLY: to another tuple of the same width, or to a STRUCT of the
    // same width (DuckDB: ROW(1, 2)::STRUCT(a INTEGER, b INTEGER) answers {'a': 1, 'b': 2}).
    // Every element goes through the scalar cast, so an element conversion this engine refuses
    // stays refused instead of being approximated.
    (Tuple(from_types), Tuple(to_types)) =>
      if from == target {
        // The identity cast: every element already has the target type, so there is nothing to
        // convert. Without this the call fell through to the TUPLE target dispatch and raised
        // Internal -- which is what LIST_VALUE over three equal TUPLEs of ARRAYs did -- because
        // the LIST rule returns its identity case but this one only negated the unequal case.
        return value
      } else {
        // A NULL tuple stays NULL: a list of ROW(...) may hold NULL elements, and turning one
        // into an empty value would be a wrong answer.
        if value is Null {
          return Null
        }
        let values = tuple_cast_values(
          value,
          from_types.length(),
          to_types.length(),
        )
        return Scalar::Tuple(
          Array::makei(values.length(), fn(i) raise EngineError {
            cast_scalar(values[i], from_types[i], to_types[i])
          }),
        )
      }
    (Tuple(from_types), Struct(fields)) => {
      if value is Null {
        return Null
      }
      let values = tuple_cast_values(
        value,
        from_types.length(),
        fields.length(),
      )
      return Scalar::Struct(
        Array::makei(values.length(), fn(i) raise EngineError {
          let field = fields[i]
          (field.name, cast_scalar(values[i], from_types[i], field.type_))
        }),
      )
    }
    (Struct(fields), Tuple(to_types)) => {
      let values = value.struct_values()
      if values.length() != to_types.length() {
        raise tuple_size_mismatch(values.length(), to_types.length())
      }
      return Scalar::Tuple(
        Array::makei(values.length(), fn(i) raise EngineError {
          cast_scalar(values[i], fields[i].type_, to_types[i])
        }),
      )
    }
    // A TUPLE to VARCHAR is the display conversion, so it falls through to cast_to_varchar like
    // a STRUCT does; every other pair is refused by name.
    (Tuple(_), Varchar) => ()
    (Tuple(_), _) | (_, Tuple(_)) =>
      raise EngineError::NotSupported(
        feature="CAST to or from TUPLE",
        detail="a tuple casts positionally to another tuple or to a STRUCT of the same width; every other target is not implemented",
      )
    (Struct(_), _) | (_, Struct(_)) =>
      raise EngineError::NotSupported(
        feature="CAST to or from STRUCT",
        detail="only the identity cast (and NULL) is implemented",
      )
    _ => ()
  }
  // An INTERVAL converts to VARCHAR by its own display rule (that is what `i::VARCHAR` is, and
  // what the ten-digit-hour round trip depends on). Every other target would need calendar
  // rules or a hidden unit decision, so it is refused instead of being guessed.
  if from == Interval {
    if target == Interval {
      return value
    }
    if target == Varchar {
      match value {
        Interval(iv) => return String(iv.to_text())
        _ => return value
      }
    }
    raise EngineError::NotSupported(
      feature="CAST from INTERVAL",
      detail="VARCHAR to INTERVAL and INTERVAL to VARCHAR are implemented; other conversions need calendar rules",
    )
  }
  // FROM BIGNUM. DuckDB 2.0.1's BignumCastSwitch implements the integer widths (exact, range
  // checked), VARCHAR and DOUBLE; every other target is its default `TryVectorNullCast`, i.e.
  // the conversion error `Unimplemented type for cast (BIGNUM -> <target>)`. The integer path is
  // `cast_bignum_to_integer`; VARCHAR and DOUBLE fall through to the target dispatch below,
  // which already implements both exactly.
  if from == Bignum {
    if target == Bignum {
      return value
    }
    if value is Scalar::Null {
      return value
    }
    match target {
      TinyInt
      | SmallInt
      | Integer
      | BigInt
      | UTinyInt
      | USmallInt
      | UInteger
      | UBigInt
      | HugeInt
      | UHugeInt => return cast_bignum_to_integer(value, target)
      Varchar | Double => ()
      _ =>
        raise EngineError::Conversion(
          message="Unimplemented type for cast (BIGNUM -> " +
            target.sql_name() +
            ")",
        )
    }
  }
  // UUID is a 128-bit identifier, not a number. Exactly two conversions exist, both measured
  // on the pinned 2.0.1 oracle: the BIT CAST to and from UHUGEINT (the natural 128-bit value,
  // identity in both directions), and the conversion to and from the canonical text. Every
  // other conversion -- HUGEINT, UBIGINT, the narrower integers, DOUBLE, DECIMAL, BIGNUM --
  // is DuckDB's own CONVERSION error `Unimplemented type for cast (UUID -> HUGEINT)`. It is
  // raised as Conversion rather than NotSupported on purpose: the SQL is valid and DuckDB
  // rejects it, so a refusal here would turn a `statement error` step into a refusal-as-pass.
  if from == Uuid || target == Uuid {
    if value is Null {
      return Null
    }
    if from == target {
      return value
    }
    if from == Uuid && target == UHugeInt {
      match value {
        Uuid(bits) => return UHugeInt(bits)
        _ =>
          raise EngineError::Internal(
            message="a UUID-to-UHUGEINT cast received a non-UUID value",
          )
      }
    }
    if from == UHugeInt && target == Uuid {
      match value {
        UHugeInt(bits) => return Uuid(bits)
        _ =>
          raise EngineError::Internal(
            message="a UHUGEINT-to-UUID cast received a non-UHUGEINT value",
          )
      }
    }
    if from == Uuid && target == Varchar {
      match value {
        Uuid(bits) => return String(uuid_text(bits))
        _ =>
          raise EngineError::Internal(
            message="a UUID-to-VARCHAR cast received a non-UUID value",
          )
      }
    }
    if from == Varchar && target == Uuid {
      match value {
        String(text) =>
          match uuid_parse(text) {
            Some(bits) => return Uuid(bits)
            None =>
              raise EngineError::Conversion(
                message="Could not convert string '" + text + "' to UUID",
              )
          }
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR-to-UUID cast received a non-VARCHAR value",
          )
      }
    }
    // UUID to BLOB is a REAL DuckDB conversion (the 16 big-endian bytes of the identifier),
    // so it is not one of the "Unimplemented type for cast" refusals. BLOB construction from a
    // 128-bit value is not implemented here, and answering the bytes without DuckDB's blob
    // display rules would be a plausible wrong rendering, so the missing feature is named.
    if from == Uuid && target == Blob {
      raise EngineError::NotSupported(
        feature="CAST from UUID to BLOB",
        detail="DuckDB returns the 16 bytes of the identifier; BLOB construction from a 128-bit value is not implemented",
      )
    }
    raise EngineError::Conversion(
      message="Unimplemented type for cast (" +
        from.sql_name() +
        " -> " +
        target.sql_name() +
        ")",
    )
  }
  // An unsigned source is range-checked against the destination, never relabelled: its values
  // are stored non-negative in a signed physical payload, so routing 255::UTINYINT through the
  // plain Int arm would answer a TINYINT 255 instead of DuckDB's conversion error.
  if is_unsigned_type(from) {
    if target == from {
      return value
    }
    return cast_from_unsigned(value, from, target)
  }
  // A temporal value converts to VARCHAR (its own display text), to its own type (identity), and
  // from VARCHAR through the one text parser in `temporal.mbt`. Every other destination -- a
  // calendar conversion to another temporal type, or a numeric projection of an instant -- is
  // refused BY NAME: DuckDB's calendar rules are not implemented here, and answering an integer
  // for a TIMESTAMP would be a plausible wrong number.
  if is_temporal_type(from) && target != Varchar && !is_temporal_type(target) {
    raise EngineError::NotSupported(
      feature="CAST from " + from.sql_name() + " to " + target.sql_name(),
      detail="temporal values convert to VARCHAR and to an implemented temporal type; calendar and numeric conversions are not implemented",
    )
  }
  if !logical_type_is_supported(target) || !logical_type_is_supported(from) {
    reject_temporal(target)
  } else if logical_type_is_supported(target) {
    match target {
      Boolean => cast_to_bool(value)
      TinyInt | SmallInt | Integer | BigInt => cast_to_int(value, target)
      Float => cast_to_float(value)
      Double => cast_to_double(value)
      // GEOMETRY and UNION are modelled for the columns `test_all_types()` produces; casting
      // INTO them (WKB parsing, member selection) is not implemented, so it is refused by name.
      Geometry | UnionType(_) =>
        raise EngineError::NotSupported(
          feature="CAST to " + target.sql_name(),
          detail="the GEOMETRY and UNION types are modelled so test_all_types()'s columns exist; the cast rules into them are not implemented",
        )
      HugeInt => cast_to_hugeint(value)
      UHugeInt => cast_to_uhugeint(value)
      // Unreachable: every `target == Uuid` case is decided by the UUID rule above, before this
      // dispatch. The arm keeps the dispatch total and fails loudly if that invariant breaks,
      // rather than answering a value that was never converted.
      Uuid =>
        raise EngineError::Internal(
          message="a CAST to UUID bypassed the UUID cast rule",
        )
      // Unreachable: a CAST to ENUM is decided by the enum rule above, before this dispatch.
      // The arm keeps the dispatch total and fails loudly if that invariant breaks.
      Enum(_) =>
        raise EngineError::Internal(
          message="a CAST to ENUM bypassed the enum cast rule",
        )
      // AGGREGATE_STATE is an internal type: it is produced by EXPORT_STATE and consumed by
      // finalize/combine, and DuckDB does not even let the name be written in a CAST.
      AggregateState(..) =>
        raise EngineError::NotSupported(
          feature="CAST to AGGREGATE_STATE",
          detail="AGGREGATE_STATE is produced by EXPORT_STATE and consumed by finalize/combine; it has no cast target form",
        )
      UTinyInt | USmallInt | UInteger | UBigInt =>
        cast_to_unsigned(value, target)
      Bignum => cast_to_bignum(value)
      Decimal(width, scale) => cast_to_decimal(value, width, scale)
      Varchar => cast_to_varchar(value)
      Interval => cast_to_interval(value)
      // Unreachable: every BIT target is decided by the BIT cast rule before this dispatch. The
      // arm keeps the dispatch total and fails loudly if that invariant breaks.
      Bit =>
        raise EngineError::Internal(
          message="a CAST to BIT bypassed the BIT cast rule",
        )
      // Unreachable through the list check above; kept explicit so adding a LIST target can never
      // fall into the temporal refusal and report the wrong missing feature.
      List(_) =>
        raise EngineError::NotSupported(
          feature="CAST to LIST",
          detail="only the identity cast is implemented",
        )
      // Unreachable through the ARRAY rules above; kept explicit so an ARRAY target reports the
      // array cast family rather than the temporal refusal.
      Array(_, _) =>
        raise EngineError::NotSupported(
          feature="CAST to ARRAY",
          detail="only LIST to ARRAY, ARRAY to ARRAY, VARCHAR to ARRAY and ARRAY to LIST are implemented",
        )
      // Unreachable through the MAP rules above; kept explicit so a MAP target can never fall
      // into the temporal refusal and report the wrong missing feature.
      Map(_, _) =>
        raise EngineError::NotSupported(
          feature="CAST to MAP",
          detail="only the identity cast, MAP to MAP, VARCHAR to MAP and MAP to VARCHAR are implemented",
        )
      Struct(_) =>
        raise EngineError::NotSupported(
          feature="CAST to STRUCT",
          detail="only the identity cast is implemented; a struct cast would have to align fields by name, which is not implemented",
        )
      // Unreachable: the VARIANT target is decided at the top of cast_scalar, before the
      // LIST/STRUCT rules, and every TUPLE target by the positional cast rules there. These
      // arms keep the dispatch total and fail loudly if that invariant breaks, rather than
      // answering a value that was never converted.
      Tuple(_) =>
        raise EngineError::Internal(
          message="a CAST to TUPLE bypassed the positional cast rule",
        )
      Variant =>
        raise EngineError::Internal(
          message="a CAST to VARIANT bypassed the variant cast rule",
        )
      Blob =>
        match value {
          Blob(b) => Blob(b)
          Null => Null
          // VARCHAR is the ONE implemented source: DuckDB decodes its escape syntax
          // (`\xHH`) into bytes. Every other source is a CONVERSION error in the oracle
          // ("Unimplemented type for cast (INTEGER -> BLOB)"), which is also what the generic
          // fallthrough below answers.
          String(text) => Blob(blob_from_varchar(text))
          _ =>
            raise EngineError::Conversion(
              message="Unimplemented type for cast (" +
                from.sql_name() +
                " -> " +
                target.sql_name() +
                ")",
            )
        }
      Null | Unknown => reject_temporal(target)
      Date
      | Timestamp
      | TimestampS
      | TimestampMs
      | TimestampNs
      | TimestampTz
      | TimestampTzNs
      | Time
      | TimeNs
      | TimeTz => cast_to_temporal(value, target)
    }
  } else {
    reject_temporal(target)
  }
}

///|
/// TRY_CAST's rule for one value: a CONVERSION failure becomes NULL at the level where it
/// happened.
///
/// For a LIST that level is the ELEMENT, not the list: DuckDB answers
/// TRY_CAST('[1,2,X,2]' AS INT[]) with [1, 2, NULL, 2] and
/// TRY_CAST('[[1,2],[3,X],Y]' AS INT[][]) with [[1, 2], [3, NULL], NULL] (measured on 2.0.1).
/// A list text that cannot be SPLIT at all nulls the value it belongs to, which is why
/// TRY_CAST('Hello World' AS INT[]) is NULL. Catching the error around the whole cast would
/// answer NULL for both and silently disagree with the oracle.
///
/// A construct the engine does not implement is still refused: TRY_CAST suppresses a conversion
/// failure, never a missing feature, so a refusal cannot be dressed as a value.
fn try_cast_scalar(
  value : Scalar,
  from : LogicalType,
  target : LogicalType,
) -> Scalar raise EngineError {
  match (from, target) {
    (Varchar, List(to_inner)) =>
      match value {
        String(text) =>
          match split_list_text(text) {
            // The text is not a list at all, so this value is the one that fails.
            None => Scalar::Null
            Some(parts) => {
              let out : Array[Scalar] = []
              for part in parts {
                match part {
                  ListTextNull => out.push(Scalar::Null)
                  ListTextText(element) =>
                    out.push(
                      try_cast_scalar(
                        Scalar::String(element),
                        Varchar,
                        to_inner,
                      ),
                    )
                }
              }
              Scalar::List(out)
            }
          }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to LIST try-cast received a non-VARCHAR value",
          )
      }
    (List(from_inner), List(to_inner)) =>
      match value {
        List(elements) => {
          let out : Array[Scalar] = []
          for element in elements {
            out.push(try_cast_scalar(element, from_inner, to_inner))
          }
          Scalar::List(out)
        }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a LIST try-cast received a non-LIST value",
          )
      }
    // A STRUCT-to-STRUCT try-cast nulls the FIELD whose conversion failed, not the whole
    // struct: measured on 2.0.1, TRY_CAST(s AS STRUCT(b BIGINT, a SMALLINT)) over
    // {'a': 100000, 'b': 1} is {'b': 1, 'a': NULL}. The no-matching-member check is a BINDER
    // error in DuckDB and is not suppressed by TRY_CAST, so it is raised here too.
    (Struct(from_fields), Struct(to_fields)) =>
      match value {
        Null => Scalar::Null
        Struct(entries) => {
          let mut matched = false
          for field in to_fields {
            if struct_field_index(from_fields, field.name) is Some(_) {
              matched = true
              break
            }
          }
          if !matched && to_fields.length() > 0 {
            raise EngineError::Binder(
              message="STRUCT to STRUCT cast must have at least one matching member, inputs are (" +
                from.sql_name() +
                ") and (" +
                target.sql_name() +
                ")",
            )
          }
          let out : Array[(String, Scalar)] = []
          for i = 0; i < to_fields.length(); i = i + 1 {
            let to_field = to_fields[i]
            let converted = match
              struct_field_index(from_fields, to_field.name) {
              Some(index) =>
                if index.to_int() < entries.length() &&
                  index.to_int() < from_fields.length() {
                  try_cast_scalar(
                    entries[index.to_int()].1,
                    from_fields[index.to_int()].type_,
                    to_field.type_,
                  )
                } else {
                  Scalar::Null
                }
              None => Scalar::Null
            }
            out.push((to_field.name, converted))
          }
          Scalar::Struct(out)
        }
        _ =>
          raise EngineError::Internal(
            message="a STRUCT try-cast received a non-STRUCT value",
          )
      }
    // A struct try-cast nulls the FIELD that failed, not the struct: measured on 2.0.1,
    // TRY_CAST('{a: X}' AS STRUCT(a INTEGER)) is {'a': NULL}, and a text that cannot be split
    // at all is NULL.
    (Varchar, Struct(fields)) =>
      match value {
        String(text) =>
          match
            split_struct_or_tuple_text(
              text,
              fields.map(fn(field) { field.name }),
            ) {
            None => Scalar::Null
            Some(parts) =>
              Scalar::Struct(
                Array::makei(fields.length(), fn(i) raise EngineError {
                  let field = fields[i]
                  match parts[i] {
                    StructTextFieldNull => (field.name, Scalar::Null)
                    StructTextFieldText(field_text) =>
                      (
                        field.name,
                        try_cast_scalar(
                          Scalar::String(field_text),
                          Varchar,
                          field.type_,
                        ),
                      )
                  }
                }),
              )
          }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to STRUCT try-cast received a non-VARCHAR value",
          )
      }
    // A VARCHAR-to-MAP try-cast mirrors the CAST rules but answers NULL for the ROW when the
    // text cannot be split, a key cast fails (a NULL key invalidates the map) or two keys
    // collide. A failed VALUE cast nulls only that value, which is the oracle's rule:
    // TRY_CAST('{1=x}' AS MAP(INTEGER, INTEGER)) is {1=NULL}, measured on 2.0.1.
    (Varchar, Map(key_type, value_type)) =>
      match value {
        String(text) =>
          match split_map_text(text) {
            None => Scalar::Null
            Some(parts) => {
              let out : Array[(Scalar, Scalar)] = []
              for part in parts {
                let (key_text, value_part) = part
                let key = try_cast_scalar(
                  Scalar::String(key_text),
                  Varchar,
                  key_type,
                )
                let element = match value_part {
                  MapTextNull => Scalar::Null
                  MapTextText(element_text) =>
                    try_cast_scalar(
                      Scalar::String(element_text),
                      Varchar,
                      value_type,
                    )
                }
                out.push((key, element))
              }
              match map_entries_invalid_reason(out) {
                Some(_) => Scalar::Null
                None => Scalar::Map(out)
              }
            }
          }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to MAP try-cast received a non-VARCHAR value",
          )
      }
    // A MAP-to-MAP try-cast nulls the ROW when a key cast fails or two cast keys collide, while
    // a value cast failure nulls only the value.
    (Map(from_key, from_value), Map(to_key, to_value)) =>
      match value {
        Map(entries) => {
          let out : Array[(Scalar, Scalar)] = []
          for entry in entries {
            let (key, element) = entry
            out.push(
              (
                try_cast_scalar(key, from_key, to_key),
                try_cast_scalar(element, from_value, to_value),
              ),
            )
          }
          match map_entries_invalid_reason(out) {
            Some(_) => Scalar::Null
            None => Scalar::Map(out)
          }
        }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a MAP try-cast received a non-MAP value",
          )
      }
    // A STRUCT to MAP try-cast follows the CAST rule for the values, but a KEY that cannot be
    // cast (or two names that cast to the same key) is DuckDB's `{invalid}` state, which this
    // representation cannot hold. Answering NULL there would be a different value, so the row
    // is refused by name instead. Valid names produce the ordinary map.
    (Struct(fields), Map(key_type, value_type)) =>
      match value {
        Null => Scalar::Null
        Struct(entries) => {
          let out : Array[(Scalar, Scalar)] = []
          for i = 0; i < entries.length() && i < fields.length(); i = i + 1 {
            let (_, field_value) = entries[i]
            let key = try_cast_scalar(
              Scalar::String(fields[i].name),
              Varchar,
              key_type,
            )
            if key.is_null() {
              raise EngineError::NotSupported(
                feature="TRY_CAST of a STRUCT to MAP with an uncastable field name",
                detail="DuckDB represents the failed key as an invalid map, which displays as {invalid}; this engine cannot represent that state, and NULL would be a different value",
              )
            }
            out.push(
              (key, try_cast_scalar(field_value, fields[i].type_, value_type)),
            )
          }
          match map_entries_invalid_reason(out) {
            Some(_) =>
              raise EngineError::NotSupported(
                feature="TRY_CAST of a STRUCT to MAP with colliding field names",
                detail="DuckDB represents the collision as an invalid map, which displays as {invalid}; this engine cannot represent that state",
              )
            None => Scalar::Map(out)
          }
        }
        _ =>
          raise EngineError::Internal(
            message="a STRUCT to MAP try-cast received a non-STRUCT value",
          )
      }
    // An ARRAY try-cast confines a conversion failure to the ELEMENT it came from (measured on
    // 2.0.1: TRY_CAST('[1,X,3]' AS INT[3]) is [1, NULL, 3]) and only a SIZE mismatch nulls the
    // whole value. The same applies from a LIST and from a VARCHAR text.
    (Varchar, Array(to_inner, size)) =>
      match value {
        String(text) =>
          match split_list_text(text) {
            None => Scalar::Null
            Some(parts) =>
              if parts.length() != size.to_int() {
                Scalar::Null
              } else {
                let out : Array[Scalar] = []
                for part in parts {
                  match part {
                    ListTextNull => out.push(Scalar::Null)
                    ListTextText(element) =>
                      out.push(
                        try_cast_scalar(
                          Scalar::String(element),
                          Varchar,
                          to_inner,
                        ),
                      )
                  }
                }
                Scalar::List(out)
              }
          }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a VARCHAR to ARRAY try-cast received a non-VARCHAR value",
          )
      }
    (List(from_inner), Array(to_inner, size)) =>
      match value {
        List(values) =>
          if values.length() != size.to_int() {
            Scalar::Null
          } else {
            let out : Array[Scalar] = []
            for element in values {
              out.push(try_cast_scalar(element, from_inner, to_inner))
            }
            Scalar::List(out)
          }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="a LIST to ARRAY try-cast received a non-LIST value",
          )
      }
    (Array(from_inner, from_size), Array(to_inner, to_size)) =>
      match value {
        List(values) =>
          if from_size != to_size {
            Scalar::Null
          } else {
            let out : Array[Scalar] = []
            for element in values {
              out.push(try_cast_scalar(element, from_inner, to_inner))
            }
            Scalar::List(out)
          }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="an ARRAY try-cast received a non-list value",
          )
      }
    (Array(from_inner, _), List(to_inner)) =>
      match value {
        List(values) => {
          let out : Array[Scalar] = []
          for element in values {
            out.push(try_cast_scalar(element, from_inner, to_inner))
          }
          Scalar::List(out)
        }
        Null => Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="an ARRAY to LIST try-cast received a non-list value",
          )
      }
    _ =>
      cast_scalar(value, from, target) catch {
        EngineError::Conversion(_) => Scalar::Null
        error => raise error
      }
  }
}

///|
/// The Conversion error DuckDB raises when a VARCHAR is not a well-formed struct of the target.
fn string_to_struct_conversion_error(
  text : String,
  target : LogicalType,
) -> EngineError {
  EngineError::Conversion(
    message="Type VARCHAR with value '" +
      text +
      "' can't be cast to the destination type " +
      target.sql_name(),
  )
}

///|
/// The Conversion error DuckDB raises when a VARCHAR is not a well-formed map of the target.
fn string_to_map_conversion_error(
  text : String,
  target : LogicalType,
) -> EngineError {
  EngineError::Conversion(
    message="Type VARCHAR with value '" +
      text +
      "' can't be cast to the destination type " +
      target.sql_name(),
  )
}

///|
/// The first reason a MAP's entries are invalid, or `None` when they are valid.
///
/// DuckDB checks exactly these two things after a map cast: a key can never be NULL and two
/// keys can never be equal. The CAST path raises the reason as an Invalid Input error (which is
/// the oracle's category for both); the TRY_CAST path answers NULL for the whole map.
fn map_entries_invalid_reason(
  entries : Array[(Scalar, Scalar)],
) -> String? raise EngineError {
  let keys : Array[Scalar] = []
  for entry in entries {
    let (key, _) = entry
    if key.is_null() {
      return Some("Map keys can not be NULL.")
    }
    for existing in keys {
      if values_identical(existing, key) {
        return Some("Map keys must be unique.")
      }
    }
    keys.push(key)
  }
  None
}

///|
/// The entries, or the Invalid Input error DuckDB raises for a NULL or duplicate key.
fn check_map_entries(
  entries : Array[(Scalar, Scalar)],
) -> Array[(Scalar, Scalar)] raise EngineError {
  match map_entries_invalid_reason(entries) {
    Some(reason) => raise EngineError::InvalidInput(message=reason)
    None => entries
  }
}

///|
/// The Conversion error DuckDB raises when a VARCHAR is not a well-formed list of the target.
///
/// The message is DuckDB's own wording, which the harness does not compare (errors are compared
/// by category, never by text); it is spelled out because the human reading a failure is the one
/// who needs to know which value and which type disagreed.
fn string_to_list_conversion_error(
  text : String,
  target : LogicalType,
) -> EngineError {
  EngineError::Conversion(
    message="Type VARCHAR with value '" +
      text +
      "' can't be cast to the destination type " +
      target.sql_name(),
  )
}

///|
/// The Conversion error DuckDB raises when a VARCHAR is not a well-formed array of the target.
fn string_to_array_conversion_error(
  text : String,
  target : LogicalType,
) -> EngineError {
  EngineError::Conversion(
    message="Type VARCHAR with value '" +
      text +
      "' can't be cast to the destination type " +
      target.sql_name() +
      ", the size of the array must match the destination type",
  )
}

///|
/// CAST to INTERVAL: only the DuckDB text form is parsed. Anything else is refused, because an
/// interval cannot be derived from a number without choosing units.
fn cast_to_interval(value : Scalar) -> Scalar raise EngineError {
  match value {
    Null => Null
    Interval(iv) => Interval(iv)
    String(text) =>
      match parse_interval_literal(text) {
        Some(iv) => Interval(iv)
        None =>
          raise EngineError::Conversion(
            message="could not cast '" + text + "' to INTERVAL",
          )
      }
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to INTERVAL from this type",
        detail="only VARCHAR sources are parsed as an interval",
      )
  }
}

///|
/// Refuse a temporal cast whose source this engine does not convert, naming the type.
fn temporal_cast_refused(
  value : Scalar,
  type_name : String,
) -> Scalar raise EngineError {
  raise EngineError::NotSupported(
    feature="CAST to " + type_name + " from this value",
    detail="only a VARCHAR source (parsed with DuckDB's text rules) and the identity cast are implemented; the source here renders as '" +
      value.to_duckdb_string() +
      "' and would need a calendar or unit-conversion rule this engine has not verified",
  )
}

///|
/// The raw count, storage units per second, and instant/time-of-day family of a temporal value,
/// or `None` for a non-temporal value.
///
/// DATE is reduced to SECONDS so it shares the instant scale with the timestamps (a date is
/// midnight at the epoch day boundary). TIMESTAMP is microseconds. A `Temporal` carries its own
/// unit, which is why the unit travels beside the count: TIMESTAMP_NS at 10^9/s and TIMESTAMP at
/// 10^6/s hold the same instant with different payloads.
fn temporal_cast_storage(value : Scalar) -> (Int64, Int64, Bool)? {
  match value {
    Date(days) => Some((days.to_int64() * 86400L, 1L, true))
    Timestamp(micros) => Some((micros, 1000000L, true))
    Temporal(kind~, value~, ..) =>
      Some((value, temporal_per_second(kind), temporal_is_timestamp(kind)))
    _ => None
  }
}

///|
/// Convert a temporal raw count between two storage units, rounding HALF AWAY FROM ZERO.
///
/// Measured on the pinned 2.0.1 oracle: TIMESTAMP '...00.5'::TIMESTAMP_S is the NEXT second and
/// '...00.499999' is the same second, while the pre-epoch '-0.5 s' becomes -1 second and
/// '-0.499999 s' becomes 0 -- so the rule is not a floor and not a truncation. Microseconds to
/// milliseconds behaves the same at 500 us. Scaling UP is exact (and range-checked, because a
/// microsecond timestamp near the Int64 limit cannot be a nanosecond one).
fn temporal_scale(
  raw : Int64,
  from_per_second : Int64,
  to_per_second : Int64,
) -> Int64 raise EngineError {
  if from_per_second == to_per_second {
    return raw
  }
  if to_per_second > from_per_second {
    let factor = to_per_second / from_per_second
    // A multiply that would not fit is DuckDB's own out-of-range Conversion error rather than a
    // wrapped timestamp that prints a plausible wrong instant.
    if raw > 9223372036854775807L / factor ||
      raw < -9223372036854775807L / factor {
      raise EngineError::Conversion(message="timestamp out of range")
    }
    raw * factor
  } else {
    let factor = from_per_second / to_per_second
    let half = factor / 2
    if raw >= 0L {
      (raw + half) / factor
    } else {
      (raw - half) / factor
    }
  }
}

///|
/// `TIMESTAMP::TIME`: the time of day of the instant, as microseconds since midnight.
///
/// The rule is a FLOOR modulo one day, not a truncation: measured on 2.0.1,
/// `'1969-12-31 23:59:59.5'::TIMESTAMP::TIME` is `23:59:59.5` (a truncating modulo would answer
/// 00:00:00 because the value is negative) and `'1969-12-31 00:00:00'` is `00:00:00`. The
/// sub-second part is carried, not rounded: `'9999-12-31 23:59:59.999999'` answers
/// `23:59:59.999999`. An infinite TIMESTAMP has no time of day, and DuckDB raises
/// "Can't get TIME of infinite TIMESTAMP"; there is no infinity sentinel in TIME at all.
///
/// Only the TIMESTAMP (microsecond) source is converted. DuckDB leaves DATE -> TIME and
/// TIMESTAMPTZ -> TIME unimplemented ("Unimplemented type for cast"), so those sources keep the
/// named refusal below.
fn timestamp_to_time_of_day(micros : Int64) -> Scalar raise EngineError {
  if micros == temporal_infinity || micros == temporal_neg_infinity {
    raise EngineError::Conversion(
      message="Can't get TIME of infinite TIMESTAMP",
    )
  }
  let micros_per_day = 86400000000L
  let remainder = micros % micros_per_day
  let time_of_day = if remainder < 0L {
    remainder + micros_per_day
  } else {
    remainder
  }
  Scalar::Temporal(kind=TimeMicros, value=time_of_day, offset=0)
}

///|
/// CAST one unit-specific or zone-aware temporal type from a parsed string, the same type, or
/// another member of the SAME family (an instant stays an instant, a time of day stays a time of
/// day). The one measured CROSS-family cast is TIMESTAMP -> TIME, which is routed through
/// `timestamp_to_time_of_day` before this helper is called; every other cross-family cast is
/// refused by name.
///
/// A TIMETZ keeps its written offset only when the target is TIMETZ itself; a TIME carries no
/// offset and adopts the session zone (UTC, fixed here), which is the +00 suffix the corpus
/// recorded. A zone-aware instant is stored as UTC micros/nanos, so TIMESTAMPTZ -> TIMESTAMP in
/// this fixed UTC session is the identity (measured under a +09 session it subtracts the zone,
/// which is the same rule with this engine's zone).
fn cast_unit_temporal(
  value : Scalar,
  kind : TemporalKind,
  type_name : String,
) -> Scalar raise EngineError {
  match value {
    Null => Null
    String(text) =>
      match parse_temporal_text(text, kind) {
        Some(parts) => Temporal(kind~, value=parts.0, offset=parts.1)
        None =>
          raise EngineError::Conversion(
            message="could not cast '" + text + "' to " + type_name,
          )
      }
    _ =>
      match temporal_cast_storage(value) {
        None => temporal_cast_refused(value, type_name)
        Some((raw, from_per_second, is_instant)) =>
          if is_instant != temporal_is_timestamp(kind) {
            temporal_cast_refused(value, type_name)
          } else {
            // Only TIMETZ carries a meaningful written offset here; every other target stores
            // the session/UTC offset 0.
            let offset = match (value, kind) {
              (Temporal(kind=TimeTzMicros, offset~, ..), TimeTzMicros) => offset
              _ => 0
            }
            Temporal(
              kind~,
              value=temporal_scale(
                raw,
                from_per_second,
                temporal_per_second(kind),
              ),
              offset~,
            )
          }
      }
  }
}

///|
/// The calendar date of a microsecond instant (UTC): a FLOOR division by one day, not a
/// truncation, so a pre-epoch evening belongs to the previous date (measured on 2.0.1:
/// `'1969-12-31 23:00:00'::TIMESTAMP::DATE` is 1969-12-31). The infinite TIMESTAMP sentinels
/// clamp to DATE's own bounds, which is the oracle's answer too: `'infinity'::TIMESTAMP::DATE`
/// is 5881580-07-11 and `'-infinity'::TIMESTAMP::DATE` is 5877642-06-24 (BC).
fn timestamp_micros_to_date(micros : Int64) -> Int32 {
  if micros == temporal_infinity {
    return 2147483647
  }
  if micros == temporal_neg_infinity {
    return -2147483647 - 1
  }
  let micros_per_day = 86400000000L
  let quotient = micros / micros_per_day
  let remainder = micros % micros_per_day
  let days = if remainder < 0L { quotient - 1L } else { quotient }
  days.to_int()
}

///|
/// CAST to any temporal type this engine implements.
///
/// A VARCHAR source is parsed by the type's own text rule; a temporal source is converted within
/// its family by `cast_unit_temporal`; the identity is a copy. DATE and TIMESTAMP are the two
/// storages that are not `Temporal` variants, so they have their own arms here.
fn cast_to_temporal(
  value : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  match target {
    Date =>
      match value {
        Null => Null
        Date(days) => Date(days)
        String(text) =>
          match parse_date_literal(text) {
            Some(days) => Date(days)
            None =>
              raise EngineError::Conversion(
                message="could not cast '" + text + "' to DATE",
              )
          }
        // TIMESTAMP and the unit-specific/TZ kinds convert through their instant: the date is
        // the floor day of the UTC instant, which is the session zone this engine fixes.
        _ =>
          match temporal_cast_storage(value) {
            Some((raw, from_per_second, true)) =>
              Date(
                timestamp_micros_to_date(
                  temporal_scale(raw, from_per_second, 1000000L),
                ),
              )
            _ => temporal_cast_refused(value, "DATE")
          }
      }
    Timestamp =>
      match value {
        Null => Null
        Timestamp(micros) => Timestamp(micros)
        String(text) =>
          match parse_timestamp_literal(text) {
            Some(micros) => Timestamp(micros)
            None =>
              raise EngineError::Conversion(
                message="could not cast '" + text + "' to TIMESTAMP",
              )
          }
        // DATE is midnight, and the unit-specific/tz kinds scale to microseconds.
        _ =>
          match temporal_cast_storage(value) {
            Some((raw, from_per_second, true)) =>
              Timestamp(temporal_scale(raw, from_per_second, 1000000L))
            _ => temporal_cast_refused(value, "TIMESTAMP")
          }
      }
    TimestampS => cast_unit_temporal(value, TimestampSeconds, "TIMESTAMP_S")
    TimestampMs =>
      cast_unit_temporal(value, TimestampMilliseconds, "TIMESTAMP_MS")
    TimestampNs =>
      cast_unit_temporal(value, TimestampNanoseconds, "TIMESTAMP_NS")
    TimestampTz =>
      cast_unit_temporal(value, TimestampTzMicros, "TIMESTAMP WITH TIME ZONE")
    TimestampTzNs =>
      cast_unit_temporal(value, TimestampTzNanos, "TIMESTAMPTZ_NS")
    Time =>
      // TIMESTAMP -> TIME is DuckDB's time-of-day extraction, measured on 2.0.1. Every other
      // source keeps the family rule (and the named refusal for a cross-family one).
      match value {
        Timestamp(micros) => timestamp_to_time_of_day(micros)
        _ => cast_unit_temporal(value, TimeMicros, "TIME")
      }
    TimeNs => cast_unit_temporal(value, TimeNanos, "TIME_NS")
    TimeTz => cast_unit_temporal(value, TimeTzMicros, "TIME WITH TIME ZONE")
    _ => temporal_cast_refused(value, target.sql_name())
  }
}

///|
/// Compare two VARCHARs the way DuckDB does: by Unicode code point, with the shorter string
/// first only when it is a prefix of the longer.
///
/// Why not the built-in String comparison: MoonBit orders strings SHORTLEX (length first), so
/// there 'z' < 'aa', while DuckDB answers 'z' > 'aa'. The difference is observable in ORDER BY,
/// MIN/MAX and any comparison of two VARCHARs of different lengths: sorting
/// 'aloha','ducks','fello','fellow','hallo','hello' put 'fellow' last here and between 'fello'
/// and 'hallo' in DuckDB. That was a latent wrong answer; it became reachable when a scalar
/// function query that had been refused started reaching the sort.
fn compare_strings(left : String, right : String) -> Int32 {
  let a = left.to_array()
  let b = right.to_array()
  let n = a.length()
  let m = b.length()
  let common = if n < m { n } else { m }
  for i = 0; i < common; i = i + 1 {
    if a[i] != b[i] {
      return if a[i] < b[i] { -1 } else { 1 }
    }
  }
  if n == m {
    0
  } else if n < m {
    -1
  } else {
    1
  }
}

///|
/// Compare two non-NULL scalars numerically, as text, or as booleans.
fn compare_scalars(left : Scalar, right : Scalar) -> Int32 raise EngineError {
  match (left, right) {
    // Two VARIANTs compare through DuckDB's own variant order: type rank first, value second
    // (see variant_value.mbt). A variant beside a NON-variant operand is a binder problem, not a
    // comparison rule: the binder coerces the other side to VARIANT, so a mixed pair here would
    // mean that coercion was skipped. It fails loudly instead of inventing an order.
    (Variant(_), Variant(_)) => compare_variant_values(left, right)
    (Variant(_), _) | (_, Variant(_)) =>
      raise EngineError::Internal(
        message="a VARIANT operand reached the comparison uncoerced",
      )
    // Two lists compare lexicographically, with the SAME nested rule STRUCT uses: a NULL element
    // is equal to another NULL element and sorts after every non-NULL value, and a list that is a
    // prefix of the other is smaller. Measured on 2.0.1: `[NULL] = [NULL]` is true,
    // `[NULL] < [1]` is false, `[1] < [NULL]` is true, `[1,2] < [1,2,3]` is true and
    // `[] < [1]` is true. The comparison of two ELEMENT values is the ordinary scalar rule, so
    // numeric element types compare exactly across widths.
    (List(a), List(b)) => compare_list_values(a, b)
    // Two maps compare as their entry sequences: entry by entry, key before value, with the
    // nested NULL rule (a NULL value equals a NULL value and sorts after every non-NULL one),
    // and a map that is a prefix of the other is smaller. Measured on 2.0.1:
    // MAP {'a':1} < MAP {'a':2} is true, MAP {'a':1} < MAP {'a':1,'b':2} is true, and
    // MAP {'b':1} < MAP {'a':2} is false, so the order is the stored one.
    (Map(a), Map(b)) => compare_map_values(a, b)
    // A TUPLE compares positionally with the same nested rule: a NULL element equals another
    // NULL element and sorts after every non-NULL one, and the shorter tuple is smaller
    // (oracle: ROW(1, 2) < ROW(1, NULL) is true, ROW(1, NULL) = ROW(1, NULL) is true).
    (Tuple(a), Tuple(b)) => compare_positional_values(a, b)
    // DuckDB compares a STRUCT with a TUPLE positionally (oracle: {'a': 1} = ROW(1) is true),
    // which is the same rule with the struct's field values in declaration order.
    (Struct(_), Tuple(b)) => compare_positional_values(left.struct_values(), b)
    (Tuple(a), Struct(_)) => compare_positional_values(a, right.struct_values())
    // A LIST beside a non-LIST value is refused at bind time, so reaching here is a bug rather
    // than a value this engine could not decide.
    (List(_), _) | (_, List(_)) =>
      raise EngineError::Internal(
        message="a list comparison reached evaluation with a non-list operand",
      )
    (Map(_), _) | (_, Map(_)) =>
      raise EngineError::Internal(
        message="a map comparison reached evaluation with a non-map operand",
      )
    // A struct is compared field by field, in declaration order. Measured against 2.0.1: a NULL
    // field is EQUAL to another NULL field and sorts AFTER every non-NULL value, which is why
    // {'a': NULL} = {'a': NULL} is true and {'a': 1} < {'a': NULL} is true. That nested rule is
    // not SQL's three-valued comparison: it applies to the fields INSIDE the struct, while a
    // NULL struct value still makes the whole comparison NULL (the caller checks that first).
    (Struct(a), Struct(b)) => compare_struct_values(a, b)
    // BIGNUM's floating partners compare as DuckDB's implicit cast does, and that cast is
    // DIRECTIONAL: a FLOAT partner becomes a BIGNUM (measured: 2::BIGNUM = 1.5::FLOAT is true,
    // 3::BIGNUM = 2.5::FLOAT is false and 0::BIGNUM = 0.5::FLOAT is true, which is the FLOAT to
    // BIGNUM half-to-even rule), while a DOUBLE partner makes the BIGNUM a DOUBLE (measured:
    // 9007199254740993::BIGNUM = 9007199254740992.0::DOUBLE is true, and a BIGNUM beyond
    // DOUBLE's range is the conversion error). `coerce_pair` inserts that cast for the infix
    // operators; the quoted-function spelling evaluates the two argument values directly, so the
    // rule is stated here too and both spellings agree.
    (Bignum(_), Float(_)) =>
      compare_scalars(left, cast_scalar(right, Float, Bignum))
    (Float(_), Bignum(_)) =>
      compare_scalars(cast_scalar(left, Float, Bignum), right)
    (Bignum(_), Double(_)) =>
      compare_scalars(cast_scalar(left, Bignum, Double), right)
    (Double(_), Bignum(_)) =>
      compare_scalars(left, cast_scalar(right, Bignum, Double))
    (Bool(a), Bool(b)) => if a == b { 0 } else if a { 1 } else { -1 }
    // A BOOLEAN beside a VARCHAR compares by casting the TEXT to BOOLEAN, which is the
    // direction DuckDB uses: `true = 'yes'` is true and `true = 'x'` is a conversion error
    // rather than false. The reverse direction (casting the BOOLEAN to text) would answer
    // `'1'` and `true` as different values, which the oracle does not do.
    (Bool(a), String(b)) => {
      let other = bool_of_text(b)
      if a == other {
        0
      } else if a {
        1
      } else {
        -1
      }
    }
    (String(a), Bool(b)) => {
      let other = bool_of_text(a)
      if b == other {
        0
      } else if b {
        1
      } else {
        -1
      }
    }
    (String(a), String(b)) => compare_strings(a, b)
    // An ENUM beside a VARCHAR compares as TEXT. The binder's coercion inserts that cast for the
    // infix spelling, but the quoted-function spelling (`"="(enum, 'b')`) evaluates the two
    // argument VALUES directly, so the rule is stated here too; both spellings must agree.
    (Enum(labels~, index~), String(b)) =>
      compare_strings(labels[index.to_int()], b)
    (String(a), Enum(labels~, index~)) =>
      compare_strings(a, labels[index.to_int()])
    // Two ENUM values order by LABEL INDEX, never by label text: ENUM('sad','ok','happy') sorts
    // sad < ok < happy. The binder only admits two enums with the SAME label list, so the index is
    // the value's position in the one order both sides share; a mixed pair here is a binder bug.
    (
      Enum(labels=left_labels, index=left_index),
      Enum(labels=right_labels, index=right_index),
    ) =>
      if left_labels == right_labels {
        left_index.compare(right_index)
      } else {
        raise EngineError::Internal(
          message="two different ENUM types reached a comparison",
        )
      }
    // BLOBs order bytewise, which is DuckDB's memcmp order: order by payload, never by the
    // rendered text. The element rule is measured on 2.0.1 (see blob_compare).
    (Blob(a), Blob(b)) => blob_compare(a, b)
    // DATE is days since 1970-01-01 and TIMESTAMP is microseconds since the same epoch, so the
    // stored integer IS the chronological order. Ordering these exactly is what LEAST/GREATEST
    // and ORDER BY need; routing them through the numeric projection would have answered a
    // binder error instead.
    (Date(a), Date(b)) => if a < b { -1 } else if a > b { 1 } else { 0 }
    (Timestamp(a), Timestamp(b)) =>
      if a < b {
        -1
      } else if a > b {
        1
      } else {
        0
      }
    // INTERVAL order normalises a month to 30 days and folds days plus microseconds into one
    // key; `compare_intervals` carries the oracle-measured rule (30 days = 1 month, but
    // `1 day - 1 hour` = `23 hours`).
    (Interval(a), Interval(b)) => compare_intervals(a, b)
    // UUIDs order by the NATURAL unsigned 128-bit value: measured on 2.0.1, the uuid
    // '80000000-...' sorts after '7fffffff-...', which is the natural order and NOT the order
    // of the stored bits DuckDB flips its top bit for. Comparing the payload exactly also
    // keeps MIN/MAX, ORDER BY and DISTINCT exact instead of routing 128 bits through Double.
    (Uuid(a), Uuid(b)) => a.compare(b)
    // A TIMESTAMPTZ holds a UTC instant, so the stored micros/nanos ARE the order. A TIMETZ is
    // ordered by (local time, offset), NOT by the normalised instant: DuckDB 2.0.1 answers false
    // for `'14:59:37+02'::TIMETZ = '13:59:37+01'::TIMETZ`, so the two written values are
    // different even though they name the same instant, and 24:00:00 is not 00:00:00.
    (
      Temporal(kind=left_kind, value=left_value, offset=left_offset),
      Temporal(kind=right_kind, value=right_value, offset=right_offset),
    ) =>
      if left_kind != right_kind {
        raise EngineError::Binder(
          message="cannot compare two different temporal types",
        )
      } else if left_value != right_value {
        if left_value < right_value {
          -1
        } else {
          1
        }
      } else if left_offset != right_offset {
        if left_offset < right_offset {
          -1
        } else {
          1
        }
      } else {
        0
      }
    _ =>
      // DECIMAL participates in comparisons exactly: the values are aligned at a common
      // scale as integers, so 1 = 1.0 is decided without floating point.
      match (exact_decimal_parts(left), exact_decimal_parts(right)) {
        (Some((a, sa)), Some((b, sb))) => {
          let scale = if sa > sb { sa } else { sb }
          let ca = a.mul(pow10_decimal(scale - sa))
          let cb = b.mul(pow10_decimal(scale - sb))
          ca.compare(cb)
        }
        _ =>
          match (numeric_value(left), numeric_value(right)) {
            (Some(x), Some(y)) => if x < y { -1 } else if x > y { 1 } else { 0 }
            _ =>
              raise EngineError::Binder(
                message="cannot compare these two values",
              )
          }
      }
  }
}

///|
/// Order two nested VALUES positionally, with the nested rule STRUCT and LIST share: a NULL
/// field is equal to another NULL field and sorts after every non-NULL value, and the shorter
/// sequence is smaller. This is the TUPLE and STRUCT-vs-TUPLE comparison.
fn compare_positional_values(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Int32 raise EngineError {
  let n = if left.length() < right.length() {
    left.length()
  } else {
    right.length()
  }
  for i = 0; i < n; i = i + 1 {
    let ordering = match (left[i], right[i]) {
      (Null, Null) => 0
      (Null, _) => 1
      (_, Null) => -1
      _ => compare_scalars(left[i], right[i])
    }
    if ordering != 0 {
      return ordering
    }
  }
  if left.length() == right.length() {
    0
  } else if left.length() < right.length() {
    -1
  } else {
    1
  }
}

///|
/// Order two LIST values element by element.
///
/// The rule is the nested one measured on DuckDB 2.0.1 and shared with STRUCT: a NULL element is
/// EQUAL to another NULL element and sorts after every non-NULL value; a list that is a prefix of
/// the other is smaller. The element comparison is the ordinary scalar comparison, so numeric
/// element types decide exactly across widths (`[1::INTEGER] < [1::BIGINT]` is false).
fn compare_list_values(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Int32 raise EngineError {
  // A list is an ordered sequence of VALUES, so the nested positional rule is the whole rule.
  compare_positional_values(left, right)
}

///|
/// Order two struct values field by field, in declaration order.
///
/// The ordering and equality rules are the ones measured on DuckDB 2.0.1: a NULL field equals
/// another NULL field and sorts after every non-NULL value; otherwise the field values use the
/// ordinary comparison. Two structs whose arities differ are ordered shorter-first, which is a
/// total order for the unreachable case -- the binder only lets two structs of the SAME type
/// reach here, so no query depends on that arm.
fn compare_struct_values(
  left : Array[(String, Scalar)],
  right : Array[(String, Scalar)],
) -> Int32 raise EngineError {
  let n = if left.length() < right.length() {
    left.length()
  } else {
    right.length()
  }
  for i = 0; i < n; i = i + 1 {
    let (_, left_value) = left[i]
    let (_, right_value) = right[i]
    let ordering = match (left_value, right_value) {
      (Null, Null) => 0
      (Null, _) => 1
      (_, Null) => -1
      _ => compare_scalars(left_value, right_value)
    }
    if ordering != 0 {
      return ordering
    }
  }
  if left.length() == right.length() {
    0
  } else if left.length() < right.length() {
    -1
  } else {
    1
  }
}

///|
/// Order two map values by their entry sequences: key, then value, with the nested NULL rule.
///
/// This is DuckDB's LIST(STRUCT(key, value)) order, which is what a MAP is physically. Measured
/// on 2.0.1: MAP {'a':1} < MAP {'a':2}, MAP {'a':1} < MAP {'a':1,'b':2}, and
/// MAP {'b':1} < MAP {'a':2} is false.
fn compare_map_values(
  left : Array[(Scalar, Scalar)],
  right : Array[(Scalar, Scalar)],
) -> Int32 raise EngineError {
  let n = if left.length() < right.length() {
    left.length()
  } else {
    right.length()
  }
  for i = 0; i < n; i = i + 1 {
    let (left_key, left_value) = left[i]
    let (right_key, right_value) = right[i]
    let key_order = compare_nested_scalars(left_key, right_key)
    if key_order != 0 {
      return key_order
    }
    let value_order = compare_nested_scalars(left_value, right_value)
    if value_order != 0 {
      return value_order
    }
  }
  if left.length() == right.length() {
    0
  } else if left.length() < right.length() {
    -1
  } else {
    1
  }
}

///|
/// Compare two entry components with the nested rule: NULL equals NULL and sorts last.
fn compare_nested_scalars(
  left : Scalar,
  right : Scalar,
) -> Int32 raise EngineError {
  match (left, right) {
    (Null, Null) => 0
    (Null, _) => 1
    (_, Null) => -1
    _ => compare_scalars(left, right)
  }
}

///|
/// Numeric projection of a scalar for cross-family comparison.
fn numeric_value(value : Scalar) -> Double? {
  match value {
    Int(i) => Some(i.to_double())
    HugeInt(v) => Some(v.to_double())
    UHugeInt(v) => Some(v.to_double())
    Decimal(unscaled, scale) =>
      Some(unscaled.to_double() / pow10_decimal(scale).to_double())
    Float(x) => Some(Float::to_double(x))
    Double(d) => Some(d)
    // BIGNUM participates in a floating or DECIMAL comparison as the DOUBLE cast DuckDB
    // performs implicitly (measured: 9007199254740993::BIGNUM = 9007199254740992.0::DOUBLE is
    // true), and as the DOUBLE operand of `*`, `/`, `//` and `%`.
    Bignum(v) => Some(v.to_double())
    Bool(b) => Some(if b { 1.0 } else { 0.0 })
    _ => None
  }
}

///|
/// Whether two values are the same value, with NULL equal to NULL and LISTs compared
/// structurally.
///
/// This is the equality SQL uses in two places where the ordinary comparison operators cannot
/// be reused: duplicate elimination for UNION (where two NULL rows ARE duplicates) and
/// IS DISTINCT FROM (which must never answer NULL). It is exact for every pair it accepts --
/// integers and DECIMALs are never routed through Double -- and it raises for a pair it has no
/// rule for rather than returning a plausible false.
fn values_identical(left : Scalar, right : Scalar) -> Bool raise EngineError {
  match (left, right) {
    (Null, Null) => true
    (Null, _) | (_, Null) => false
    (List(a), List(b)) =>
      if a.length() != b.length() {
        false
      } else {
        let mut same = true
        for i = 0; i < a.length(); i = i + 1 {
          if !values_identical(a[i], b[i]) {
            same = false
            break
          }
        }
        same
      }
    // A map's identity is its ordered entry sequence: same length, and every key and value
    // identical. Keys cannot be NULL in a valid map, but a nested NULL value compares equal to
    // another NULL value here, exactly as it does inside a LIST.
    (Map(a), Map(b)) =>
      if a.length() != b.length() {
        false
      } else {
        let mut same = true
        for i = 0; i < a.length(); i = i + 1 {
          let (left_key, left_value) = a[i]
          let (right_key, right_value) = b[i]
          if !values_identical(left_key, right_key) ||
            !values_identical(left_value, right_value) {
            same = false
            break
          }
        }
        same
      }
    // A NULL field is equal to a NULL field here: measured on 2.0.1, {'a': NULL} IS NOT DISTINCT
    // FROM {'a': NULL} is true, and struct equality agrees. This is the nested rule, not the
    // three-valued one that a NULL struct VALUE still follows.
    (Struct(a), Struct(b)) =>
      if a.length() != b.length() {
        false
      } else {
        let mut same = true
        for i = 0; i < a.length(); i = i + 1 {
          let (_, left_value) = a[i]
          let (_, right_value) = b[i]
          if !values_identical(left_value, right_value) {
            same = false
            break
          }
        }
        same
      }
    // A TUPLE is positional with no field names, so its identity is the same nested rule a
    // STRUCT's field values follow: equal arity and every position identical. DuckDB compares a
    // STRUCT with a TUPLE the same way, position by position (measured on the pinned 2.0.1
    // oracle: {'a': 1} IS NOT DISTINCT FROM ROW(1) is true), so the two cross pairs take the
    // positional rule instead of falling into the named refusal. The corpus witnesses this with
    // hash_comparison_keys.test's nested TUPLE(VARIANT, VARCHAR) column, where every row's
    // tuple reaches here as a runtime Tuple and used to raise.
    (Tuple(a), Tuple(b)) => positional_values_identical(a, b)
    (Struct(_), Tuple(b)) =>
      positional_values_identical(left.struct_values(), b)
    (Tuple(a), Struct(_)) =>
      positional_values_identical(a, right.struct_values())
    (Int(a), Int(b)) => a == b
    // An ENUM's label compared with text, for the quoted-function `IS [NOT] DISTINCT FROM`
    // spelling, which evaluates the argument values without the binder's infix cast.
    (Enum(labels~, index~), String(b)) => labels[index.to_int()] == b
    (String(a), Enum(labels~, index~)) => a == labels[index.to_int()]
    // Two ENUM values are the same value exactly when their label lists and indices agree; the
    // index is the value, so two enums with the same label text but different orders are NOT
    // identical (the binder keeps them apart before this point, and comparing the indices here
    // would otherwise be a plausible wrong answer).
    (
      Enum(labels=left_labels, index=left_index),
      Enum(labels=right_labels, index=right_index),
    ) => left_labels == right_labels && left_index == right_index
    (Bool(a), Bool(b)) => a == b
    (String(a), String(b)) => a == b
    (Blob(a), Blob(b)) => a == b
    (Date(a), Date(b)) => a == b
    (Timestamp(a), Timestamp(b)) => a == b
    (Interval(a), Interval(b)) => a == b
    (HugeInt(a), HugeInt(b)) => a.compare(b) == 0
    (UHugeInt(a), UHugeInt(b)) => a.compare(b) == 0
    (Uuid(a), Uuid(b)) => a.compare(b) == 0
    (Bignum(a), Bignum(b)) => a.compare(b) == 0
    (Decimal(a, sa), Decimal(b, sb)) => {
      // Compare at a common scale as integers, so 2.50 and 2.5 are one value without any
      // floating point in the path.
      let scale = if sa > sb { sa } else { sb }
      let ca = a.mul(pow10_decimal(scale - sa))
      let cb = b.mul(pow10_decimal(scale - sb))
      ca.compare(cb) == 0
    }
    // Two variants are the same value exactly when the variant order puts them at the same
    // place, which is how DuckDB answers IS NOT DISTINCT FROM over one (measured:
    // (1::VARIANT) IS DISTINCT FROM (2::VARIANT) is true and 1::VARIANT IS NOT DISTINCT FROM
    // 1.0::VARIANT is true).
    (Variant(a), Variant(b)) => compare_variant_values(a, b) == 0
    // DuckDB treats NaN as equal to itself for both comparison and sorting; IEEE `==` does
    // not, so NaN is handled by name instead of by falling through to a false.
    (Float(a), Float(b)) => a == b || (a != a && b != b)
    (Double(a), Double(b)) => a == b || (a != a && b != b)
    _ =>
      raise EngineError::NotSupported(
        feature="value equality between different types",
        detail="no exact equality rule for these two runtime values",
      )
  }
}

///|
/// Whether two positional value sequences are identical: a TUPLE's elements, or a STRUCT's field
/// values in declaration order.
///
/// This is the rule `values_identical` already applies to a STRUCT's fields, stated once so a
/// TUPLE and a STRUCT cannot drift apart: equal arity, then every position identical with the
/// same nested NULL rule.
fn positional_values_identical(
  left : Array[Scalar],
  right : Array[Scalar],
) -> Bool raise EngineError {
  if left.length() != right.length() {
    return false
  }
  let mut same = true
  for i = 0; i < left.length(); i = i + 1 {
    if !values_identical(left[i], right[i]) {
      same = false
      break
    }
  }
  same
}

///|
/// 10^scale as an exact integer, for DECIMAL alignment. Scale is bounded by DuckDB's 38-digit
/// precision, so the loop is short.
fn pow10_decimal(scale : Int32) -> @big.BigInt {
  let mut result = @big.BigInt::from_int64(1L)
  let ten = @big.BigInt::from_int64(10L)
  let count = scale.to_int()
  for i = 0; i < count; i = i + 1 {
    result = result.mul(ten)
  }
  result
}

///|
/// The exact scaled form of a value, when one exists.
fn exact_decimal_parts(value : Scalar) -> (@big.BigInt, Int32)? {
  match value {
    Decimal(unscaled, scale) => Some((unscaled, scale))
    // A HUGEINT is an exact integer, not a floating value that happens to be wide. Without
    // this arm it fell through to the Double projection, which has no HUGEINT case and
    // raised; the sort swallowed that as "equal", so ORDER BY on a hugeint column silently
    // returned the input order in both directions.
    HugeInt(value) => Some((value, 0))
    UHugeInt(value) => Some((value, 0))
    // BIGNUM participates in comparisons as the exact integer it is, so BIGNUM = BIGNUM and
    // BIGNUM vs any integer type are decided without floating point or truncation.
    Bignum(value) => Some((value, 0))
    Int(i) => Some((@big.BigInt::from_int64(i), 0))
    _ => None
  }
}

///|
/// Cast to HUGEINT, exactly.
///
/// Only the integral sources are converted. A decimal or floating source would need a scale or
/// rounding decision that DuckDB documents and this engine has not implemented, so it is refused
/// rather than approximated -- the point of the 128-bit type is that no value is quietly lost.
fn cast_to_hugeint(value : Scalar) -> Scalar raise EngineError {
  match value {
    Null => Null
    Bool(b) => HugeInt(@big.BigInt::from_int64(if b { 1L } else { 0L }))
    Int(i) => HugeInt(@big.BigInt::from_int64(i))
    HugeInt(b) => HugeInt(b)
    // An unsigned 128-bit value converts only when it also fits the signed range: anything above
    // 2^127-1 is a conversion error, not a wrap.
    UHugeInt(v) =>
      if v.compare(hugeint_max_value()) > 0 {
        raise EngineError::Conversion(
          message="value " +
            v.to_string() +
            " is out of range for the destination type HUGEINT",
        )
      } else {
        HugeInt(v)
      }
    // A floating source rounds half to EVEN and is range-checked against [-2^127, 2^127-1]:
    // 2^127 itself is one above HUGEINT's maximum and is a conversion error, while the largest
    // DOUBLE below it converts exactly (oracle-checked, test_hugeint_cast_from_floating_bounds).
    Float(f) => HugeInt(checked_hugeint_of_double(Float::to_double(f)))
    Double(d) => HugeInt(checked_hugeint_of_double(d))
    Decimal(unscaled, scale) =>
      HugeInt(checked_hugeint_size(bigint_of_scaled_rounded(unscaled, scale)))
    String(text) =>
      match integer_from_prefixed_text(text) {
        Some(v) => HugeInt(checked_hugeint_size(v))
        None =>
          match integer_from_decimal_text(text, 39) {
            Some(v) => HugeInt(checked_hugeint_size(v))
            None =>
              raise EngineError::Conversion(
                message="Could not convert string '" + text + "' to HUGEINT",
              )
          }
      }
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to HUGEINT from this type",
        detail="only numeric, text and decimal sources are converted exactly",
      )
  }
}

///|
/// Check a value against HUGEINT's range, -2^127 .. 2^127-1, and return it.
fn checked_hugeint_size(value : @big.BigInt) -> @big.BigInt raise EngineError {
  if value.compare(hugeint_min_value()) < 0 ||
    value.compare(hugeint_max_value()) > 0 {
    raise EngineError::Conversion(
      message="value " +
        value.to_string() +
        " is out of range for the destination type HUGEINT",
    )
  }
  value
}

///|
/// The exact integer a DOUBLE denotes, rounded half to even, checked against HUGEINT's range.
fn checked_hugeint_of_double(value : Double) -> @big.BigInt raise EngineError {
  checked_hugeint_size(bigint_of_double_rounded(value))
}

///|
/// Whether a first fractional digit makes the BIGNUM text cast round away from zero.
///
/// A first digit of 5 or more is at least one half, and DuckDB rounds the half AWAY from zero
/// for a string source ('0.5' is 1 and '-0.5' is -1), unlike a DOUBLE source, which rounds half
/// to even.
fn fraction_rounds_away(ch : Char) -> Bool {
  ch == '5' || ch == '6' || ch == '7' || ch == '8' || ch == '9'
}

///|
/// Parse DuckDB's BIGNUM text form: an optional sign, then digits with at most one decimal
/// point, and an optional fractional part that rounds half AWAY from zero.
///
/// Oracle-checked against 2.0.1: '0010.4999' is 10, '0.5' is 1, '-0.5' is -1, '.5' is 1,
/// '0.' is 0, '-0010' is -10, and '', '-', '.', '+-0', '-+0', '00-0010', '1000.0.0',
/// '1000.bla' and 'bla' are conversion errors. A string outside this grammar is refused whole,
/// never partially consumed, so junk can never become a number.
fn bignum_unscaled_from_text(text : String) -> @big.BigInt? {
  let chars = text.to_array()
  let n = chars.length()
  if n == 0 {
    return None
  }
  let mut index = 0
  let mut negative = false
  if chars[0] == '-' || chars[0] == '+' {
    negative = chars[0] == '-'
    index = 1
    if index >= n {
      return None
    }
  }
  let integer_digits = StringBuilder()
  let fraction_digits = StringBuilder()
  let mut seen_dot = false
  let mut digit_count = 0
  while index < n {
    let ch = chars[index]
    if ch == '.' {
      if seen_dot {
        return None
      }
      seen_dot = true
    } else if ch.is_ascii_digit() {
      digit_count = digit_count + 1
      if seen_dot {
        fraction_digits.write_char(ch)
      } else {
        integer_digits.write_char(ch)
      }
    } else {
      return None
    }
    index = index + 1
  }
  if digit_count == 0 {
    return None
  }
  let integer_text = integer_digits.to_string()
  let magnitude = match
    (Some(
      @str.parse_bigint(
        if integer_text == "" {
          "0"
        } else {
          integer_text
        },
        radix=10,
      ),
    ) catch {
      _ => None
    }) {
    Some(value) => value
    None => return None
  }
  let fraction = fraction_digits.to_string().to_array()
  let rounded = if fraction.length() > 0 && fraction_rounds_away(fraction[0]) {
    magnitude.add(@big.BigInt::from_int64(1L))
  } else {
    magnitude
  }
  Some(if negative { rounded.neg() } else { rounded })
}

///|
/// CAST to BIGNUM, exact.
///
/// Oracle-checked against 2.0.1:
/// - a string is parsed by bignum_unscaled_from_text, which rounds half away from zero;
/// - an integer source is exact; DECIMAL is NOT a source (DuckDB 2.0.1 answers
///   `Unimplemented type for cast (DECIMAL(p,s) -> BIGNUM)`), and that gate is in cast_scalar;
/// - a FLOAT or DOUBLE source is the exact binary value of the floating number, rounded half to
///   EVEN at the integer, exactly as the BIGINT and HUGEINT casts round (1.5 is 2, 2.5 is 2,
///   -2.5 is -2). Every digit of a magnitude beyond 128 bits is kept -- 1e300 becomes the
///   301-digit integer its double actually denotes -- because the decomposition is from the
///   IEEE-754 bits, not from the shortest decimal spelling. A non-finite source (NaN, +inf,
///   -inf) is a Conversion error, which is also what makes TRY_CAST answer NULL; -0.0 and any
///   magnitude below 0.5 (including every subnormal) round to the one BIGNUM zero.
fn cast_to_bignum(value : Scalar) -> Scalar raise EngineError {
  match value {
    Null => Null
    Bignum(v) => Bignum(v)
    Int(i) => Bignum(@big.BigInt::from_int64(i))
    HugeInt(v) => Bignum(v)
    UHugeInt(v) => Bignum(v)
    // DECIMAL is NOT a source: DuckDB 2.0.1's NumericToBignumCastSwitch leaves the DECIMAL
    // case to its default and answers `Unimplemented type for cast (DECIMAL(p,s) -> BIGNUM)`.
    // Accepting it here would turn the corpus's `statement error` steps into passes for a
    // conversion the oracle rejects.
    String(text) =>
      match bignum_unscaled_from_text(text) {
        Some(v) => Bignum(v)
        None =>
          raise EngineError::Conversion(
            message="Could not convert string '" + text + "' to BIGNUM",
          )
      }
    Float(f) => Bignum(bigint_of_double_rounded(Float::to_double(f)))
    Double(d) => Bignum(bigint_of_double_rounded(d))
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to BIGNUM from this type",
        detail="only strings, integers, DECIMALs and floating values are converted, and a floating value is exact",
      )
  }
}

///|
/// Cast a value INTO `UNION(tag TYPE, ...)`. The measured rules on 2.0.1:
///   * NULL stays NULL (of the union type);
///   * an existing UNION keeps its ACTIVE tag when the target has that member
///     (`CAST(union_value(a := 1) AS UNION(a INT, b VARCHAR))` is 1); a tag the target does not
///     have is the Conversion error naming the missing member;
///   * any other value takes the FIRST member its type implicitly casts to
///     (`CAST(1 AS UNION(b INT))` is 1, and with two members the INTEGER member wins); when no
///     member accepts it, the Conversion error lists the member types, which is DuckDB's own
///     "INTEGER can't be implicitly cast to any of the union member types: VARCHAR".
fn cast_to_union(
  value : Scalar,
  from : LogicalType,
  tags : Array[(String, LogicalType)],
) -> Scalar raise EngineError {
  let target_type = LogicalType::UnionType(tags)
  match value {
    Null => return Null
    UnionValue(tag~, value~) =>
      match from {
        UnionType(source_tags) => {
          let mut target_member : LogicalType? = None
          for entry in tags {
            let (candidate, type_) = entry
            if candidate == tag {
              target_member = Some(type_)
            }
          }
          match target_member {
            Some(member_type) => {
              let mut source_member = member_type
              for entry in source_tags {
                let (candidate, type_) = entry
                if candidate == tag {
                  source_member = type_
                }
              }
              return UnionValue(
                tag~,
                value=cast_scalar(value, source_member, member_type),
              )
            }
            None =>
              raise EngineError::Conversion(
                message="Type " +
                  from.sql_name() +
                  " can't be cast as " +
                  target_type.sql_name() +
                  ". The member \"" +
                  tag +
                  "\" is not present in target union",
              )
          }
        }
        _ => ()
      }
    _ => ()
  }
  // A plain value: the first member its type implicitly casts to.
  for entry in tags {
    let (tag, member_type) = entry
    if implicit_cast_allowed(from, member_type) {
      return UnionValue(tag~, value=cast_scalar(value, from, member_type))
    }
  }
  raise EngineError::Conversion(
    message="Type " +
      from.sql_name() +
      " can't be cast as " +
      target_type.sql_name() +
      ". " +
      from.sql_name() +
      " can't be implicitly cast to any of the union member types: " +
      tags.map(fn(entry) { entry.1.sql_name() }).join(", "),
  )
}

///|
/// Cast a value to ENUM(labels): the label is the value.
///
/// The three accepted sources are the null, the same label list (identity) and a VARCHAR whose
/// text is EXACTLY one of the labels. Everything else is DuckDB's own rejection: a cast between
/// two different enum types, and a cast from a non-text type, are conversion errors there too
/// (measured: (1::INTEGER)::ENUM('a','b') is "Unimplemented type for cast").
fn cast_to_enum(
  value : Scalar,
  from : LogicalType,
  labels : Array[String],
) -> Scalar raise EngineError {
  match value {
    Null => Null
    Enum(labels=value_labels, index~) =>
      if value_labels == labels {
        Enum(labels~, index~)
      } else {
        raise EngineError::Conversion(
          message="Type " +
            LogicalType::Enum(labels=value_labels).sql_name() +
            " with value " +
            value_labels[index.to_int()] +
            " can't be cast to the destination type " +
            LogicalType::Enum(labels~).sql_name(),
        )
      }
    String(text) =>
      match enum_label_index(labels, text) {
        Some(index) => Enum(labels~, index~)
        None =>
          raise EngineError::Conversion(
            message="Could not convert string '" +
              text +
              "' to " +
              LogicalType::Enum(labels~).sql_name(),
          )
      }
    _ =>
      raise EngineError::Conversion(
        message="Unimplemented type for cast (" +
          from.sql_name() +
          " -> " +
          LogicalType::Enum(labels~).sql_name() +
          ")",
      )
  }
}

///|
/// The index of `label` in an enum's label list, or None.
fn enum_label_index(labels : Array[String], label : String) -> Int32? {
  for i = 0; i < labels.length(); i = i + 1 {
    if labels[i] == label {
      return Some(i)
    }
  }
  None
}

///|
/// Cast to DECIMAL(width, scale), exactly.
///
/// An integer becomes `value * 10^scale`, which is exact by construction. A decimal is rescaled:
/// multiplying is always exact, while an excess scale is dropped by DuckDB's own rule -- round
/// half away from zero, then range-check (9.49::DECIMAL(1,0) is 9, 0.25::DECIMAL(2,1) is 0.3,
/// 9.5::DECIMAL(1,0) is out of range). The rounding is the oracle's, not a convenience: the
/// destination type has fewer fractional digits, so some value has to be chosen.
fn cast_to_decimal(
  value : Scalar,
  width : Int32,
  scale : Int32,
) -> Scalar raise EngineError {
  match value {
    Null => Null
    // An integer source is scaled exactly, then RANGE-CHECKED against the destination:
    // `42::DECIMAL(1,0)` is a conversion error in DuckDB, not a DECIMAL(1,0) holding 42.
    // The width check was missing here for Int and HugeInt (it existed only for UHugeInt),
    // which let the engine return a value no DECIMAL(w,s) can hold.
    Int(i) => {
      let unscaled = @big.BigInt::from_int64(i).mul(pow10_decimal(scale))
      Decimal(
        checked_integer_decimal(unscaled, width, scale, i.to_string()),
        scale,
      )
    }
    HugeInt(unscaled) => {
      let scaled = unscaled.mul(pow10_decimal(scale))
      Decimal(
        checked_integer_decimal(scaled, width, scale, unscaled.to_string()),
        scale,
      )
    }
    UHugeInt(unscaled) => {
      let scaled = unscaled.mul(pow10_decimal(scale))
      Decimal(
        checked_integer_decimal(scaled, width, scale, unscaled.to_string()),
        scale,
      )
    }
    // A decimal source is rescaled exactly. Reducing the scale is accepted only when nothing
    // is dropped (9.90000000 at scale 8 to scale 7 keeps 9.9000000), and the result is then
    // width-checked: narrowing 99.9::DECIMAL(3,1) to DECIMAL(2,1) is out of range in DuckDB.
    // Both failures carry the decimal source's own text, which is how the oracle names it:
    // `Casting value "99.9" to type DECIMAL(2,1) failed: value is out of range!`.
    Decimal(unscaled, from_scale) => {
      let text = decimal_canonical_string(unscaled, from_scale)
      if from_scale == scale {
        Decimal(checked_decimal_rescale(unscaled, width, scale, text), scale)
      } else if from_scale < scale {
        let scaled = unscaled.mul(pow10_decimal(scale - from_scale))
        Decimal(checked_decimal_rescale(scaled, width, scale, text), scale)
      } else {
        // DuckDB ROUNDS the digits an excess scale drops, half AWAY FROM ZERO, and only then
        // range-checks: 9.49::DECIMAL(1,0) is 9, 0.25::DECIMAL(2,1) is 0.3, -0.15::DECIMAL(2,1)
        // is -0.2, and 9.5::DECIMAL(1,0) is out of range rather than 9 (measured on 2.0.1).
        // The magnitude is rounded so the sign cannot change the carry direction; the source
        // text is what the out-of-range message quotes.
        let divisor = pow10_decimal(from_scale - scale)
        let zero = @big.BigInt::from_int64(0L)
        let negative = unscaled.compare(zero) < 0
        let magnitude = unscaled.abs()
        let mut rounded = magnitude.div(divisor)
        let remainder = magnitude.mod(divisor)
        if !remainder.is_zero() &&
          remainder.mul(@big.BigInt::from_int64(2L)).compare(divisor) >= 0 {
          rounded = rounded.add(@big.BigInt::from_int64(1L))
        }
        let signed = if negative { rounded.neg() } else { rounded }
        Decimal(checked_decimal_rescale(signed, width, scale, text), scale)
      }
    }
    // A text source parses DuckDB's numeric grammar and rounds half away from zero at the
    // destination scale, exactly: 2.345 at scale 2 is 2.35, not 2.34 and not a floating
    // approximation of either. A value that needs more integer digits than the width allows, or
    // that is not a number at all, is a conversion error rather than a truncated answer.
    String(text) =>
      match decimal_unscaled_from_text(text, width, scale) {
        Some(unscaled) => Decimal(unscaled, scale)
        None =>
          raise EngineError::Conversion(
            message="Could not convert string '" +
              text +
              "' to DECIMAL(" +
              width.to_string() +
              "," +
              scale.to_string() +
              ")",
          )
      }
    // A floating source is SCALED IN DOUBLE ARITHMETIC and then rounded half away from zero.
    // That is what 2.0.1 measures, and both halves of it are load bearing:
    //   - `2.675::DOUBLE::DECIMAL(38,2)` is 2.68 even though the binary value of 2.675 is
    //     BELOW the tie, because `2.675 * 100.0` rounds up to exactly 267.5 as a double;
    //   - `1.005::DOUBLE::DECIMAL(38,2)` is 1.00 even though the decimal spelling says 1.005,
    //     because `1.005 * 100.0` is 100.49999999999998;
    //   - `1e23::DOUBLE::DECIMAL(38,0)` is 99999999999999991611392, the binary value itself.
    // An exact-decimal reading of the source would answer 2.67 for the first and the plain
    // 1e23 for the third, so the multiplication is part of the rule, not a shortcut.
    Float(f) => decimal_from_scaled_double(f.to_double(), width, scale)
    Double(d) => decimal_from_scaled_double(d, width, scale)
    // BOOLEAN is DuckDB's 1/0 numeric source, and the destination range still applies:
    // `true` is 1, so DECIMAL(w,s) with no integer digit (w == s, range -1 < x < 1) is an
    // out-of-range conversion whose exact error names the value and the type
    // (`Could not cast value true to DECIMAL(4,4)`), not a truncated 0.9. `false` is 0 and
    // fits every DECIMAL, including DECIMAL(w,w). Both measurements are from 2.0.1; the
    // corpus file `boolean_to_decimal_cast.test` is the same matrix.
    Bool(b) =>
      if !b {
        Decimal(@big.BigInt::from_int64(0L), scale)
      } else if width <= scale {
        raise EngineError::Conversion(
          message="Could not cast value true to DECIMAL(" +
            width.to_string() +
            "," +
            scale.to_string() +
            ")",
        )
      } else {
        Decimal(pow10_decimal(scale), scale)
      }
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to DECIMAL from this type",
        detail="only integral, decimal, text and floating sources are converted exactly",
      )
  }
}

///|
/// Range-check an INTEGER source's scaled value against DECIMAL(width, scale).
///
/// The message is DuckDB's own for this source: `Could not cast value 42 to DECIMAL(1,0)`
/// (measured on 2.0.1). The count is the unscaled digit count, so 42 at scale 0 has two
/// digits and does not fit width 1, while 0 always fits.
fn checked_integer_decimal(
  unscaled : @big.BigInt,
  width : Int32,
  scale : Int32,
  text : String,
) -> @big.BigInt raise EngineError {
  if decimal_digit_count(unscaled) > width {
    raise EngineError::Conversion(
      message="Could not cast value " +
        text +
        " to DECIMAL(" +
        width.to_string() +
        "," +
        scale.to_string() +
        ")",
    )
  }
  unscaled
}

///|
/// Range-check a DECIMAL source's rescaled value against DECIMAL(width, scale).
///
/// A DECIMAL source that does not fit is DuckDB's
/// `Casting value "99.9" to type DECIMAL(2,1) failed: value is out of range!` (measured on
/// 2.0.1), which names the source text rather than the destination integer.
fn checked_decimal_rescale(
  unscaled : @big.BigInt,
  width : Int32,
  scale : Int32,
  text : String,
) -> @big.BigInt raise EngineError {
  if decimal_digit_count(unscaled) > width {
    raise EngineError::Conversion(
      message=decimal_rescale_error(width, scale, text),
    )
  }
  unscaled
}

///|
/// The measured 2.0.1 message for a DECIMAL source that does not fit its destination.
fn decimal_rescale_error(width : Int32, scale : Int32, text : String) -> String {
  "Casting value \"" +
  text +
  "\" to type DECIMAL(" +
  width.to_string() +
  "," +
  scale.to_string() +
  ") failed: value is out of range!"
}

///|
/// Cast a DOUBLE to DECIMAL(width, scale) the way DuckDB does: multiply by 10^scale as a
/// double, then round that product half away from zero to the unscaled integer.
///
/// The multiplication is deliberately a DOUBLE operation. Doing it exactly would answer 2.67
/// for `2.675::DOUBLE::DECIMAL(38,2)`, which the oracle reports as 2.68.
fn decimal_from_scaled_double(
  value : Double,
  width : Int32,
  scale : Int32,
) -> Scalar raise EngineError {
  let scaled = value * pow10_double(scale)
  let unscaled = bigint_of_double_rounded_away(scaled)
  Decimal(checked_decimal_size(unscaled, width, scale), scale)
}

///|
/// 10^scale as a DOUBLE.
///
/// 10^0 through 10^19 are exactly representable (5^19 < 2^53), so a scale above 19 is split into
/// two exact factors and rounded exactly once. That keeps the scaling factor from being a
/// second, undocumented source of error: a loop of multiplications past 10^19 would round twice.
fn pow10_double(scale : Int32) -> Double {
  let n = if scale < 0 { 0 } else { scale.to_int() }
  if n <= 19 {
    let mut value = 1.0
    for i = 0; i < n; i = i + 1 {
      value = value * 10.0
    }
    return value
  }
  let mut low = 1.0
  for i = 0; i < 19; i = i + 1 {
    low = low * 10.0
  }
  let mut high = 1.0
  for i = 0; i < n - 19; i = i + 1 {
    high = high * 10.0
  }
  low * high
}

///|
/// The unscaled integer of a DECIMAL(width, scale), or a conversion error when the value needs
/// more than `width` digits. DuckDB checks the destination width here too (`2^128-1 as
/// DECIMAL(38,0)` is a conversion error because it has 39 digits).
fn checked_decimal_size(
  unscaled : @big.BigInt,
  width : Int32,
  scale : Int32,
) -> @big.BigInt raise EngineError {
  let digits = if unscaled.is_zero() {
    0
  } else {
    unscaled.abs().to_string().length().to_int()
  }
  if digits > width {
    raise EngineError::Conversion(
      message="cannot cast DECIMAL(" +
        width.to_string() +
        "," +
        scale.to_string() +
        ") without dropping digits",
    )
  }
  unscaled
}

///|
/// Cast to UHUGEINT (128-bit unsigned), exactly.
///
/// The range is 0 .. 2^128-1. Every source is converted exactly and then range-checked; nothing
/// wraps. Oracle-checked details:
/// - a negative signed source is a conversion error, including `-1.5` from a DECIMAL source
///   (rounded half away from zero to -2) and `'-1'` from a string;
/// - a floating source rounds half to EVEN before the check, so `-0.5` casts to 0 while
///   `-0.5000000000000001` is a conversion error;
/// - a string source uses DuckDB's numeric grammar (spaces, sign, decimal point, exponent) or
///   the `0x`/`0b` integer notation, rounded half away from zero.
fn cast_to_uhugeint(value : Scalar) -> Scalar raise EngineError {
  match value {
    Null => Null
    UHugeInt(v) => UHugeInt(v)
    Bool(b) => UHugeInt(@big.BigInt::from_int64(if b { 1L } else { 0L }))
    Int(i) => UHugeInt(uhugeint_range_checked(@big.BigInt::from_int64(i)))
    HugeInt(v) => UHugeInt(uhugeint_range_checked(v))
    Float(f) =>
      UHugeInt(
        uhugeint_range_checked(bigint_of_double_rounded(Float::to_double(f))),
      )
    Double(d) => UHugeInt(uhugeint_range_checked(bigint_of_double_rounded(d)))
    Decimal(unscaled, scale) =>
      UHugeInt(
        uhugeint_range_checked(bigint_of_scaled_rounded(unscaled, scale)),
      )
    String(text) =>
      match integer_from_prefixed_text(text) {
        Some(v) => UHugeInt(uhugeint_range_checked(v))
        None =>
          match integer_from_decimal_text(text, 39) {
            Some(v) => UHugeInt(uhugeint_range_checked(v))
            None =>
              raise EngineError::Conversion(
                message="Could not convert string '" + text + "' to UHUGEINT",
              )
          }
      }
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to UHUGEINT from this type",
        detail="lists, intervals and blobs have no implemented unsigned conversion",
      )
  }
}

///|
/// Check a value against UHUGEINT's range, 0 .. 2^128-1, and return it.
fn uhugeint_range_checked(value : @big.BigInt) -> @big.BigInt raise EngineError {
  if value.compare_int(0) < 0 || value.compare(uhugeint_max_value()) > 0 {
    raise EngineError::Conversion(
      message="value " +
        value.to_string() +
        " is out of range for the destination type UHUGEINT",
    )
  }
  value
}

///|
/// Whether a logical type is one of the unsigned widths.
fn is_unsigned_type(type_ : LogicalType) -> Bool {
  match type_ {
    UTinyInt | USmallInt | UInteger | UBigInt => true
    _ => false
  }
}

///|
/// The largest value an unsigned logical type can hold, exactly.
fn unsigned_type_max(target : LogicalType) -> @big.BigInt {
  match target {
    UTinyInt => @big.BigInt::from_int64(255L)
    USmallInt => @big.BigInt::from_int64(65535L)
    UInteger => @big.BigInt::from_int64(4294967295L)
    // 2^64-1, the largest UBIGINT.
    _ => ubigint_max_value()
  }
}

///|
/// CAST from BIGNUM to one of the integer widths, exactly and range checked.
///
/// DuckDB 2.0.1 (src/function/cast/bignum_casts.cpp, BignumToIntErrorCast) converts with
/// `Bignum::BignumToInt` and, when the value does not fit, answers
/// `BIGNUM value %s is out of range for type %s`. Nothing wraps: a value one above the
/// destination maximum is a conversion error, and a negative value never becomes unsigned.
fn cast_bignum_to_integer(
  value : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  let exact = match value {
    Null => return Null
    Bignum(v) => v
    _ =>
      raise EngineError::Internal(
        message="a BIGNUM-to-integer cast received a non-BIGNUM value",
      )
  }
  let zero = @big.BigInt::from_int64(0L)
  let (low, high) = match target {
    TinyInt => (@big.BigInt::from_int64(-128L), @big.BigInt::from_int64(127L))
    SmallInt =>
      (@big.BigInt::from_int64(-32768L), @big.BigInt::from_int64(32767L))
    Integer =>
      (
        @big.BigInt::from_int64(-2147483648L),
        @big.BigInt::from_int64(2147483647L),
      )
    BigInt =>
      (
        @big.BigInt::from_int64(-9223372036854775807L - 1L),
        @big.BigInt::from_int64(9223372036854775807L),
      )
    // HUGEINT is [-2^127, 2^127-1]; the minimum is `-(2^127)`, written through `neg` because
    // that magnitude has no positive Int64 literal.
    HugeInt => (@big.BigInt::from_int64(1L).shl(127).neg(), hugeint_max_value())
    UTinyInt => (zero, @big.BigInt::from_int64(255L))
    USmallInt => (zero, @big.BigInt::from_int64(65535L))
    UInteger => (zero, @big.BigInt::from_int64(4294967295L))
    UBigInt => (zero, ubigint_max_value())
    UHugeInt => (zero, uhugeint_max_value())
    _ =>
      raise EngineError::Internal(
        message="a BIGNUM-to-integer cast reached a non-integer target",
      )
  }
  if exact.compare(low) < 0 || exact.compare(high) > 0 {
    raise EngineError::Conversion(
      message="BIGNUM value " +
        exact.to_string() +
        " is out of range for type " +
        target.sql_name(),
    )
  }
  match target {
    HugeInt => HugeInt(exact)
    UHugeInt | UBigInt => UHugeInt(exact)
    _ => Int(exact.to_int64())
  }
}

///|
/// CAST to one of the unsigned widths, exactly and range-checked.
///
/// Every source first goes through the UHUGEINT conversion, which already implements DuckDB's
/// rules for text, decimal, floating (half to even), boolean and signed sources, and then is
/// checked against the DESTINATION width. Nothing wraps: 256::INTEGER::UTINYINT is a
/// conversion error, as is -1::INTEGER::UBIGINT.
fn cast_to_unsigned(
  value : Scalar,
  target : LogicalType,
) -> Scalar raise EngineError {
  let exact = match cast_to_uhugeint(value) {
    Null => return Null
    UHugeInt(v) => v
    _ =>
      raise EngineError::Internal(
        message="cast to UHUGEINT did not produce an unsigned value",
      )
  }
  let limit = unsigned_type_max(target)
  if exact.compare(limit) > 0 {
    raise EngineError::Conversion(
      message="value " +
        exact.to_string() +
        " is out of range for the destination type " +
        target.sql_name(),
    )
  }
  if target == UBigInt {
    UHugeInt(exact)
  } else {
    match (Some(@str.parse_int64(exact.to_string())) catch { _ => None }) {
      Some(v) => Int(v)
      None =>
        raise EngineError::Conversion(
          message="value is out of range for the destination type " +
            target.sql_name(),
        )
    }
  }
}

///|
/// CAST from an unsigned width to any other target, exact and range-checked.
///
/// The identity cast is handled by the caller. Every arm converts from the exact integer value,
/// so `18446744073709551615::UBIGINT::BIGINT` is a conversion error rather than -1, and
/// `18446744073709551615::UBIGINT::VARCHAR` keeps all twenty digits.
fn cast_from_unsigned(
  value : Scalar,
  from : LogicalType,
  target : LogicalType,
) -> Scalar raise EngineError {
  let exact = match value {
    Null => return Null
    Int(v) =>
      if v < 0L {
        raise EngineError::Internal(
          message="an unsigned value was stored negative",
        )
      } else {
        @big.BigInt::from_int64(v)
      }
    UHugeInt(v) => v
    _ =>
      raise EngineError::Internal(
        message="an unsigned value used an unexpected physical representation",
      )
  }
  match target {
    Boolean => cast_to_bool(value)
    Geometry | UnionType(_) =>
      raise EngineError::NotSupported(
        feature="CAST to " + target.sql_name(),
        detail="the GEOMETRY and UNION types are modelled so test_all_types()'s columns exist; the cast rules into them are not implemented",
      )
    TinyInt | SmallInt | Integer | BigInt =>
      Int(checked_int_of_bigint(exact, target))
    HugeInt => HugeInt(checked_hugeint_size(exact))
    UHugeInt => UHugeInt(exact)
    Bignum => Bignum(exact)
    AggregateState(..) =>
      raise EngineError::NotSupported(
        feature="CAST to AGGREGATE_STATE",
        detail="AGGREGATE_STATE is produced by EXPORT_STATE and consumed by finalize/combine; it has no cast target form",
      )
    // Unreachable: the enum target rule returns before an unsigned value reaches this dispatch.
    Enum(_) =>
      raise EngineError::Internal(
        message="an unsigned value reached the enum target dispatch",
      )
    UTinyInt | USmallInt | UInteger | UBigInt => cast_to_unsigned(value, target)
    Decimal(width, scale) =>
      Decimal(
        checked_integer_decimal(
          exact.mul(pow10_decimal(scale)),
          width,
          scale,
          exact.to_string(),
        ),
        scale,
      )
    Float => Float(Float::from_double(exact.to_double()))
    Double => Double(exact.to_double())
    Varchar => String(exact.to_string())
    // Unreachable: a BIT target is decided by the BIT cast rule before this range-checked path.
    Bit =>
      raise EngineError::NotSupported(
        feature="CAST from an unsigned integer to BIT",
        detail="an unsigned value converts to BIT through the BIT cast rule, not here",
      )
    // Unreachable: the unsigned-source check runs after the MAP cast rules in cast_scalar, so a
    // MAP target never reaches this range-checked path. Kept explicit rather than falling into
    // the temporal refusal.
    Map(_, _) =>
      raise EngineError::NotSupported(
        feature="CAST from an unsigned integer to MAP",
        detail="a MAP target is not convertible from an integer value",
      )
    // The UUID rule in cast_scalar decides every UUID target before an unsigned source reaches
    // this range-checked path (and DuckDB refuses UBIGINT -> UUID anyway), so this arm is
    // unreachable; it stays explicit instead of falling into the temporal refusal or inventing
    // a value.
    Uuid =>
      raise EngineError::Internal(
        message="an unsigned integer bypassed the UUID cast rule",
      )
    Date
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs
    | Time
    | TimeNs
    | TimeTz => temporal_cast_refused(value, target.sql_name())
    Blob =>
      // An unsigned integer is not a text value: DuckDB answers "Unimplemented type for cast
      // (UBIGINT -> BLOB)" here, and so does this arm. A refusal by name would claim the
      // conversion exists but is unported, which is not what the oracle says.
      raise EngineError::Conversion(
        message="Unimplemented type for cast (" +
          from.sql_name() +
          " -> " +
          target.sql_name() +
          ")",
      )
    Interval =>
      raise EngineError::NotSupported(
        feature="CAST to INTERVAL",
        detail="an interval cannot be derived from an integer without choosing units",
      )
    List(_) =>
      raise EngineError::NotSupported(
        feature="CAST to LIST",
        detail="only the identity cast is implemented",
      )
    Array(_, _) =>
      raise EngineError::NotSupported(
        feature="CAST to ARRAY",
        detail="only LIST to ARRAY, ARRAY to ARRAY, VARCHAR to ARRAY and ARRAY to LIST are implemented",
      )
    // Added by the feat/struct-type merge: this match lives in the unsigned cast path, which
    // runs before the main target dispatch, so it needs the STRUCT arm that dispatch has.
    Struct(_) =>
      raise EngineError::NotSupported(
        feature="CAST to STRUCT",
        detail="only the identity cast is implemented; a struct cast would have to align fields by name, which is not implemented",
      )
    // The TUPLE target is reached only through this path's earlier dispatch; a non-positional
    // cast between a tuple and another type stays refused by name.
    Tuple(_) =>
      raise EngineError::NotSupported(
        feature="CAST to TUPLE",
        detail="only the positional cast between a tuple and another tuple or struct is implemented",
      )
    // Unreachable: the variant rules run before the unsigned cast path. Kept explicit so a later
    // entry point cannot fall into a temporal refusal and report the wrong missing feature.
    Variant =>
      raise EngineError::Internal(
        message="a CAST to VARIANT bypassed the variant cast rule",
      )
    Null | Unknown => reject_temporal(target)
  }
}

///|
/// The field values of a TUPLE being cast, after checking the widths agree.
///
/// DuckDB's own wording for a width mismatch is "Cannot cast STRUCTs of different size", because
/// a tuple and a struct share one cast implementation there; the message is kept so a caller
/// cannot mistake it for a different kind of rejection.
fn tuple_cast_values(
  value : Scalar,
  from_width : Int32,
  to_width : Int32,
) -> Array[Scalar] raise EngineError {
  if from_width != to_width {
    raise tuple_size_mismatch(from_width, to_width)
  }
  match value {
    Tuple(values) => values
    _ =>
      // A NULL tuple element stays NULL. Reaching here with anything but a tuple or a NULL is a
      // bug in the cast rule, and answering `{}` (the empty struct) would be a plausible wrong
      // value, so it fails loudly instead.
      raise EngineError::Internal(
        message="a TUPLE cast received a value that is not a TUPLE",
      )
  }
}

///|
/// The conversion error DuckDB reports when two nested types of different arity are cast.
fn tuple_size_mismatch(from_width : Int32, to_width : Int32) -> EngineError {
  EngineError::Binder(
    message="Type of " +
      from_width.to_string() +
      " fields does not match with " +
      to_width.to_string() +
      " fields. Cannot cast STRUCTs of different size",
  )
}

///|
/// Whether casting from one STRUCT type to another changes no value.
///
/// It does not when the two have the same fields in the same order and every field is either
/// already the target's type or NULL: a NULL field stays NULL under any field type, and an
/// identical field needs no conversion. Names are compared case-insensitively because a struct
/// field name is an identifier. Anything else -- a different arity, a reordered field, a field
/// that would need a real value conversion -- answers false and the caller refuses by name.
fn struct_cast_is_exact(
  from_fields : Array[StructField],
  to_fields : Array[StructField],
) -> Bool {
  if from_fields.length() != to_fields.length() {
    return false
  }
  for i = 0; i < from_fields.length(); i = i + 1 {
    if from_fields[i].name.to_lower() != to_fields[i].name.to_lower() {
      return false
    }
    if !type_cast_is_exact(from_fields[i].type_, to_fields[i].type_) {
      return false
    }
  }
  true
}

///|
/// Whether a cast from `from` to `to` can only RELABEL a value, never change one.
///
/// Two cases are exact without inspecting data: the untyped NULL type becomes anything (a NULL
/// value stays NULL), and the empty list's NULL element type becomes any element type (there are
/// no elements to convert). A struct is exact when every field is, recursively. Nothing else is,
/// which is why a real conversion -- INTEGER to BIGINT inside a struct, say -- is refused by name
/// rather than implemented field by field.
fn type_cast_is_exact(from : LogicalType, to : LogicalType) -> Bool {
  if from == to {
    return true
  }
  if from == LogicalType::Null {
    return true
  }
  match (from, to) {
    (List(inner), List(_)) => inner == LogicalType::Null
    (Struct(a), Struct(b)) => struct_cast_is_exact(a, b)
    _ => false
  }
}
