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
    (HugeInt, _) => HugeInt
    (_, HugeInt) => HugeInt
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
  Some(@str.parse_double(text.trim())) catch {
    _ => None
  }
}

///|
/// Parse the text form of a decimal number exactly: optional sign, digits, an optional
/// fraction, and an optional exponent. Returns the unscaled integer and its scale.
///
/// The cast to an integer must not route this through `Double`: `'9223372036854775807.4'`
/// becomes 9223372036854775808.0 as a Double, which either overflows or loses the only digit
/// that decides the rounding. Keeping the digits and the scale as integers means the rounding
/// below is decided on the value the user wrote.
fn parse_decimal_text(text : String) -> (@big.BigInt, Int32)? {
  let chars : Array[Char] = []
  for c in text.trim() {
    chars.push(c)
  }
  let n = chars.length()
  if n == 0 {
    return None
  }
  let mut i = 0
  let mut negative = false
  if chars[i] == '+' || chars[i] == '-' {
    negative = chars[i] == '-'
    i = i + 1
  }
  let integer_start = i
  while i < n && chars[i].is_ascii_digit() {
    i = i + 1
  }
  let integer_digits = slice_chars(chars, integer_start, i)
  let mut fraction_digits = ""
  if i < n && chars[i] == '.' {
    i = i + 1
    let fraction_start = i
    while i < n && chars[i].is_ascii_digit() {
      i = i + 1
    }
    fraction_digits = slice_chars(chars, fraction_start, i)
  }
  let digits = integer_digits + fraction_digits
  if digits.length() == 0 {
    return None
  }
  let mut exponent = 0
  if i < n && (chars[i] == 'e' || chars[i] == 'E') {
    i = i + 1
    let mut exponent_negative = false
    if i < n && (chars[i] == '+' || chars[i] == '-') {
      exponent_negative = chars[i] == '-'
      i = i + 1
    }
    let exponent_start = i
    while i < n && chars[i].is_ascii_digit() {
      i = i + 1
    }
    if i == exponent_start {
      return None
    }
    let exponent_text = slice_chars(chars, exponent_start, i)
    let magnitude = match
      (Some(@str.parse_int(exponent_text, radix=10)) catch { _ => None }) {
      Some(value) => value
      None => return None
    }
    exponent = if exponent_negative { -magnitude } else { magnitude }
  }
  // Anything after the number (including a second sign) is not a number.
  if i != n {
    return None
  }
  let unprefixed = if negative { "-" + digits } else { digits }
  let unscaled = match
    (Some(@str.parse_bigint(unprefixed, radix=10)) catch { _ => None }) {
    Some(value) => value
    None => return None
  }
  if unscaled.is_zero() {
    return Some((unscaled, 0))
  }
  // The scale is the number of fraction digits minus the exponent. A positive exponent
  // multiplies the value, so it is folded into the unscaled integer instead of staying a
  // negative scale. Both extremes are bounded before any power of ten is built, so a
  // pathological string cannot allocate an enormous BigInt.
  let scale = fraction_digits.length().to_int() - exponent.to_int()
  if scale <= 0 {
    let shift = -scale
    if shift > 20 {
      // More than twenty extra decimal digits cannot fit in an Int64; refuse rather than
      // build the number only to reject it.
      return None
    }
    return Some((unscaled.mul(pow10_decimal(shift)), 0))
  }
  if scale > digits.length() + 1 {
    // |value| < 0.1, so half-away-from-zero rounding gives zero.
    return Some((@big.BigInt::from_int64(0L), 0))
  }
  Some((unscaled, scale))
}

///|
/// CAST a string to a BIGINT exactly, using DuckDB's numeric-string grammar.
///
/// `CAST('1e1' AS INTEGER)` is 10: the exponent and a fractional part are accepted, and the
/// value is rounded half away from zero, the same rule the DOUBLE source uses.
fn string_to_int64(text : String) -> Int64? {
  match try_parse_int64(text.trim().to_owned()) {
    Some(value) => Some(value)
    None =>
      match parse_decimal_text(text) {
        Some((unscaled, scale)) =>
          Some(decimal_to_int64(unscaled, scale)) catch {
            _ => None
          }
        None => None
      }
  }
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
/// Round half away from zero, which is what DuckDB's DOUBLE/FLOAT to integer CAST does
/// (oracle-checked: 2.9 -> 3, -2.9 -> -3, 2.5 -> 3, -2.5 -> -3, 2.4 -> 2).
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
/// CAST to BOOLEAN.
fn cast_to_bool(value : Scalar) -> Scalar raise EngineError {
  match value {
    Bool(b) => Bool(b)
    Int(i) => Bool(i != 0L)
    Float(f) => Bool(f != 0.0F)
    Double(d) => Bool(d != 0.0)
    String(s) =>
      if s.to_lower() == "true" {
        Bool(true)
      } else if s.to_lower() == "false" {
        Bool(false)
      } else {
        raise EngineError::Conversion(
          message="could not cast '" + s + "' to BOOLEAN",
        )
      }
    Null => Null
    _ =>
      raise EngineError::Conversion(message="cannot cast this value to BOOLEAN")
  }
}

///|
/// CAST to any integer type. Values are stored widened to 64 bits; range checks for the
/// narrower target types arrive with the integer-width work in P3.
fn cast_to_int(value : Scalar) -> Scalar raise EngineError {
  match value {
    Bool(b) => Int(if b { 1L } else { 0L })
    Int(i) => Int(i)
    Float(f) => Int(round_half_away_from_zero(Float::to_double(f)).to_int64())
    Decimal(unscaled, scale) => Int(decimal_to_int64(unscaled, scale))
    Double(d) =>
      if d != d || d > 9.2233720368547758e18 || d < -9.2233720368547758e18 {
        raise EngineError::Conversion(message="could not cast DOUBLE to BIGINT")
      } else {
        Int(round_half_away_from_zero(d).to_int64())
      }
    String(s) =>
      // DuckDB parses the whole numeric-string grammar here, not only a plain integer:
      // exponent notation, a fractional part and surrounding whitespace are all accepted,
      // and the value is rounded half away from zero.
      match string_to_int64(s) {
        Some(v) => Int(v)
        None =>
          raise EngineError::Conversion(
            message="could not cast '" + s + "' to BIGINT",
          )
      }
    Null => Null
    _ =>
      raise EngineError::Conversion(
        message="cannot cast this value to an integer",
      )
  }
}

///|
/// CAST to FLOAT.
fn cast_to_float(value : Scalar) -> Scalar raise EngineError {
  match value {
    Bool(b) => Float(if b { 1.0F } else { 0.0F })
    Int(i) => Float(Float::from_double(i.to_double()))
    Float(x) => Float(x)
    Double(d) => Float(Float::from_double(d))
    // DECIMAL to FLOAT is DECIMAL to DOUBLE followed by the narrowing, which is the same path
    // the DOUBLE cast already takes. Without this arm `10.0::FLOAT` was an error, and a
    // printf case that formats one could never be judged.
    Decimal(unscaled, scale) =>
      Float(
        Float::from_double(
          unscaled.to_double() / pow10_decimal(scale).to_double(),
        ),
      )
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
    Float(x) => Double(Float::to_double(x))
    Double(d) => Double(d)
    // A DECIMAL cast to DOUBLE is lossy by definition, but it must at least apply the scale:
    // 25 at scale 1 is 2.5, not 25.
    Decimal(unscaled, scale) =>
      Double(unscaled.to_double() / pow10_decimal(scale).to_double())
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
    String(s) => String(s)
    Bool(b) => String(if b { "true" } else { "false" })
    Int(i) => String(i.to_string())
    Float(f) => String(f.to_string())
    Double(d) => String(d.to_string())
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
  // A LIST keeps its own values; the only cast this engine can perform exactly is the identity
  // one. DuckDB renders a list to VARCHAR as `[a, b]`, but that is a display conversion whose
  // exact rules (quotes around TIMESTAMP elements, NULL spelling) live in the renderer, not in
  // the cast path, so it is refused here rather than half-implemented.
  match (from, target) {
    // The empty list and a list of only NULLs have element type NULL. Casting one to a list of a
    // concrete element type adds no values and cannot change any value, so it is exact even
    // though the two types differ.
    (List(Null), List(_)) => return value
    (List(_), List(_)) =>
      if from == target {
        return value
      } else {
        raise EngineError::NotSupported(
          feature="CAST between LIST types",
          detail="only a cast to the same list type is implemented",
        )
      }
    (List(_), _) | (_, List(_)) =>
      raise EngineError::NotSupported(
        feature="CAST to or from LIST",
        detail="only the identity cast is implemented",
      )
    _ => ()
  }
  // An INTERVAL is not a number with a hidden scale: converting it to anything but itself
  // needs calendar rules and a field-by-field decision this engine has not implemented, so it
  // is refused instead of being rendered into some other type by guesswork.
  if from == Interval && target != Interval {
    raise EngineError::NotSupported(
      feature="CAST from INTERVAL",
      detail="only VARCHAR to INTERVAL is implemented; other conversions need calendar rules",
    )
  }
  if !logical_type_is_supported(target) || !logical_type_is_supported(from) {
    reject_temporal(target)
  } else if logical_type_is_supported(target) {
    match target {
      Boolean => cast_to_bool(value)
      TinyInt | SmallInt | Integer | BigInt => cast_to_int(value)
      Float => cast_to_float(value)
      Double => cast_to_double(value)
      HugeInt => cast_to_hugeint(value)
      Decimal(width, scale) => cast_to_decimal(value, width, scale)
      Varchar => cast_to_varchar(value)
      Interval => cast_to_interval(value)
      // Unreachable through the list check above; kept explicit so adding a LIST target can never
      // fall into the temporal refusal and report the wrong missing feature.
      List(_) =>
        raise EngineError::NotSupported(
          feature="CAST to LIST",
          detail="only the identity cast is implemented",
        )
      Blob =>
        match value {
          Blob(b) => Blob(b)
          Null => Null
          _ =>
            raise EngineError::NotSupported(
              feature="CAST to BLOB",
              detail="string-to-blob encoding arrives with the BLOB work in P3",
            )
        }
      Null | Unknown | Date | Timestamp => reject_temporal(target)
    }
  } else {
    reject_temporal(target)
  }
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
    // DuckDB orders lists lexicographically. That rule is not implemented, and sorting or MIN/MAX
    // must not fall back to comparing text, so a list operand is refused by name.
    (List(_), _) | (_, List(_)) =>
      raise EngineError::NotSupported(
        feature="comparison over LIST",
        detail="list ordering is not implemented",
      )
    (Bool(a), Bool(b)) => if a == b { 0 } else if a { 1 } else { -1 }
    (String(a), String(b)) => compare_strings(a, b)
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
/// Numeric projection of a scalar for cross-family comparison.
fn numeric_value(value : Scalar) -> Double? {
  match value {
    Int(i) => Some(i.to_double())
    Float(x) => Some(Float::to_double(x))
    Double(d) => Some(d)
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
    (Int(a), Int(b)) => a == b
    (Bool(a), Bool(b)) => a == b
    (String(a), String(b)) => a == b
    (Blob(a), Blob(b)) => a == b
    (Date(a), Date(b)) => a == b
    (Timestamp(a), Timestamp(b)) => a == b
    (Interval(a), Interval(b)) => a == b
    (HugeInt(a), HugeInt(b)) => a.compare(b) == 0
    (Decimal(a, sa), Decimal(b, sb)) => {
      // Compare at a common scale as integers, so 2.50 and 2.5 are one value without any
      // floating point in the path.
      let scale = if sa > sb { sa } else { sb }
      let ca = a.mul(pow10_decimal(scale - sa))
      let cb = b.mul(pow10_decimal(scale - sb))
      ca.compare(cb) == 0
    }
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
/// Exact DECIMAL -> BIGINT with DuckDB's half-away-from-zero rounding.
///
/// Never routes through Double: rounding a value that was never exactly representable is how
/// `CAST(2.9 AS INTEGER)` silently becomes 2.
fn decimal_to_int64(
  unscaled : @big.BigInt,
  scale : Int32,
) -> Int64 raise EngineError {
  let divisor = pow10_decimal(scale)
  let quotient = unscaled.div(divisor)
  let remainder = unscaled.sub(quotient.mul(divisor))
  let twice = remainder.abs().mul(@big.BigInt::from_int64(2L))
  let rounded = if twice.compare(divisor) >= 0 {
    if unscaled.compare_int(0) < 0 {
      quotient.add(@big.BigInt::from_int64(-1L))
    } else {
      quotient.add(@big.BigInt::from_int64(1L))
    }
  } else {
    quotient
  }
  match (Some(@str.parse_int64(rounded.to_string())) catch { _ => None }) {
    Some(value) => value
    None => raise EngineError::Conversion(message="DECIMAL out of BIGINT range")
  }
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
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to HUGEINT from this type",
        detail="only integral sources are converted exactly; scale and rounding rules are pending",
      )
  }
}

///|
/// Cast to DECIMAL(width, scale), exactly.
///
/// An integer becomes `value * 10^scale`, which is exact by construction. A decimal is rescaled:
/// multiplying is always exact, dividing is only accepted when nothing is dropped, because a
/// silent rounding here would undo the reason decimal exists.
fn cast_to_decimal(
  value : Scalar,
  width : Int32,
  scale : Int32,
) -> Scalar raise EngineError {
  match value {
    Null => Null
    Int(i) =>
      Decimal(@big.BigInt::from_int64(i).mul(pow10_decimal(scale)), scale)
    HugeInt(unscaled) => Decimal(unscaled.mul(pow10_decimal(scale)), scale)
    Decimal(unscaled, from_scale) =>
      if from_scale == scale {
        Decimal(unscaled, scale)
      } else if from_scale < scale {
        Decimal(unscaled.mul(pow10_decimal(scale - from_scale)), scale)
      } else {
        let divisor = pow10_decimal(from_scale - scale)
        let quotient = unscaled.div(divisor)
        let remainder = unscaled.mod(divisor)
        if remainder.is_zero() {
          Decimal(quotient, scale)
        } else {
          raise EngineError::Conversion(
            message="cannot cast DECIMAL(" +
              width.to_string() +
              "," +
              scale.to_string() +
              ") without dropping digits",
          )
        }
      }
    _ =>
      raise EngineError::NotSupported(
        feature="CAST to DECIMAL from this type",
        detail="only integral and decimal sources are converted exactly",
      )
  }
}
