///|
/// The `printf`/`format` formatting engine.
///
/// DuckDB implements both functions by resolving every argument to one of BOOLEAN, BIGINT,
/// UBIGINT, HUGEINT, UHUGEINT, DOUBLE or VARCHAR (`PrintfResolveTypes`) and then handing the
/// format string and the arguments to `duckdb_fmt`, a vendored fmtlib. This module reproduces
/// that pipeline for the subset the engine can state exactly and refuses the rest by name.
///
/// Nothing here is remembered from another implementation: the grammar, the rounding rule and
/// the layout were re-derived from the pinned oracle (libduckdb 2.0.1) and from the vendored
/// `fmt` sources at the pinned commit, then checked against the library. The quirks that matter
/// and are easy to get wrong:
///
/// * `printf('%08,d')` is an error: once a nonzero width is parsed, the flag loop is not run,
///   so the `,` becomes the conversion character.
/// * `printf('%.d')` means precision 0 *and* grouping with '.', because an empty precision is
///   what enables DuckDB's dot separator.
/// * A grouping flag makes an integer argument ignore the conversion character entirely
///   (`printf('%,.0a', -5::BIGINT)` is `-5`), because `handle_int_type_spec` checks the
///   separator first.
/// * A `%` conversion for an integer argument is `uint`, not `int`, so `printf('%x', -1)` is
///   sixteen `f`s while `printf('%d', -1)` is `-1`.
/// * `format('{:.3}', 0.0)` is `0.00` but `format('{:.2}', 0.0)` is `0.0`: the general format
///   writes `precision - 1` decimals for zero, with at least one decimal digit.
/// * Float rounding is half-to-even on the exact binary value (`%.0f` of 2.5 is `2`, of 3.5 is
///   `4`), and the digits themselves are the exact decimal expansion of the double rounded to
///   the requested number of significant digits or decimals.
/// * The precision a specifier asks for is capped at 1,000,000 as an Invalid Input, and the cap
///   is applied to the SPEC precision, before an exponent layout adds its own leading digit
///   (`printf('%.1000000e', 1.5)` is accepted, `%.1000001e` is the error). The cap is float-only:
///   an integer precision only zero-pads and a string precision only truncates.
/// * A dynamic precision (`format('{:.{}f}', 1.5, 3)`, `printf('%.*f', 3, 1.5)`) resolves the
///   value argument first and the precision argument second, because both parsers take the
///   value before they parse its specifier.

///|
/// One `printf`/`format` argument after DuckDB's `PrintfResolveTypes` coercion.
///
/// INTEGER widths collapse to BIGINT, and every DECIMAL and FLOAT becomes DOUBLE, so `FmtArgInt`
/// covering all signed integers is not a simplification: it is what the oracle binds.
priv enum FmtArg {
  FmtArgBool(Bool)
  FmtArgInt(Int64)
  FmtArgHuge(@big.BigInt)
  FmtArgDouble(Double)
  FmtArgString(String)
}

///|
/// The argument category the error messages name (`... value of type int`).
fn FmtArg::kind_name(self : FmtArg) -> String {
  match self {
    FmtArgBool(_) | FmtArgInt(_) | FmtArgHuge(_) => "int"
    FmtArgDouble(_) => "float"
    FmtArgString(_) => "string"
  }
}

///|
/// Whether the argument is arithmetic, which is what makes the `0` flag mean zero padding.
/// BOOLEAN counts: `printf('%05d', TRUE)` is `00001`.
fn FmtArg::is_arithmetic(self : FmtArg) -> Bool {
  match self {
    FmtArgString(_) => false
    _ => true
  }
}

///|
/// Whether the argument is an integer whose value is zero, which clears the `#` alternate form.
fn FmtArg::is_zero_int(self : FmtArg) -> Bool {
  match self {
    FmtArgBool(b) => !b
    FmtArgInt(v) => v == 0L
    FmtArgHuge(v) => v.is_zero()
    _ => false
  }
}

///|
/// Alignment, spelled the way fmt spells it.
#derive(Eq)
priv enum FmtAlign {
  FmtAlignNone
  FmtAlignLeft
  FmtAlignRight
  FmtAlignCenter
  FmtAlignNumeric
}

///|
/// One parsed format specifier.
///
/// `precision` is -1 when absent, and `type_char` is NUL when absent, both exactly as in
/// fmt's `basic_format_specs`.
priv struct FmtSpecs {
  width : Int32
  precision : Int32
  type_char : Char
  align : FmtAlign
  sign : Char
  alt : Bool
  fill : Char
  thousands : Char
}

///|
/// The NUL character, used for "absent".
let fmt_nul : Char = '\u{0}'

///|
/// A fresh specifier: no width, no precision, no type, no flags.
fn fmt_specs_new() -> FmtSpecs {
  {
    width: 0,
    precision: -1,
    type_char: fmt_nul,
    align: FmtAlignNone,
    sign: fmt_nul,
    alt: false,
    fill: ' ',
    thousands: fmt_nul,
  }
}

///|
/// One `ch` repeated `count` times.
fn fmt_repeat(ch : Char, count : Int32) -> String {
  // A StringBuilder keeps this linear: on the wasm targets every `String` concatenation copies
  // the whole accumulator, and a one-million-digit precision would otherwise become quadratic.
  if count <= 0 {
    return ""
  }
  let out = StringBuilder()
  let mut i = 0
  while i < count {
    out.write_char(ch)
    i = i + 1
  }
  out.to_string()
}

///|
/// `chars[start:end]` as a String.
fn fmt_slice(chars : Array[Char], start : Int32, end : Int32) -> String {
  // See fmt_repeat: the slices here can be a million characters long.
  let out = StringBuilder()
  let mut i = start
  while i < end && i < chars.length() {
    out.write_char(chars[i])
    i = i + 1
  }
  out.to_string()
}

///|
/// Parse a run of ASCII digits, as fmt's `parse_nonnegative_int` does.
///
/// The overflow guard is fmt's: a value that would overflow a 32-bit int is an error rather
/// than a wrap-around width.
fn fmt_parse_uint(
  chars : Array[Char],
  start : Int32,
  limit : Int32,
) -> (Int32, Int32) raise EngineError {
  let mut i = start
  let mut value = 0
  while i < limit && chars[i].is_ascii_digit() {
    value = value * 10 + chars[i].to_int() - '0'.to_int()
    if value < 0 || value > 100000000 {
      raise EngineError::InvalidInput(message="number is too big")
    }
    i = i + 1
  }
  (value, i)
}

///|
/// The alignment a character names, if any.
fn fmt_align_of(ch : Char) -> FmtAlign? {
  match ch {
    '<' => Some(FmtAlignLeft)
    '>' => Some(FmtAlignRight)
    '^' => Some(FmtAlignCenter)
    '=' => Some(FmtAlignNumeric)
    _ => None
  }
}

///|
/// Parse a `format`-style specification: everything from `:` up to the closing `}`.
///
/// This is fmt's `parse_format_specs` in order: `[fill]align`, one separator/sign flag, `#`,
/// `0`, width, precision, type. The scan limit is the whole format string, not the closing
/// brace, because fmt only treats `}` as a terminator at specific points. The `t` separator
/// deliberately consumes the next character even when that character is `}`, which is why
/// `format('{:t}', 1)` is "missing '}'" rather than a plain number.
///
/// `args` and `cursor` are the format call's arguments: a dynamic precision names its value
/// with the same automatic/manual grammar as the replacement field itself, so parsing the
/// specifier has to advance the shared cursor.
fn fmt_parse_specs(
  chars : Array[Char],
  start : Int32,
  args : Array[FmtArg],
  cursor : FmtCursor,
) -> (FmtSpecs, Int32) raise EngineError {
  let limit = chars.length()
  let mut specs = fmt_specs_new()
  let mut i = start
  if i >= limit || chars[i] == '}' {
    return (specs, i)
  }
  // Fill and alignment: an alignment character at index 1 makes index 0 the fill character.
  // fmt tries index 1 first and index 0 second, which is why `{:<<5}` means fill `<`.
  let mut aligned = false
  let mut probe = if i + 1 < limit { i + 1 } else { i }
  while !aligned {
    match fmt_align_of(chars[probe]) {
      Some(alignment) => {
        if probe > i {
          if chars[i] == '{' {
            raise EngineError::InvalidInput(
              message="invalid fill character '{'",
            )
          }
          specs = { ..specs, fill: chars[i], }
          i = i + 2
        } else {
          i = i + 1
        }
        specs = { ..specs, align: alignment, }
        aligned = true
      }
      None => {
        if probe == i {
          break
        }
        probe = i
      }
    }
  }
  if i >= limit {
    return (specs, i)
  }
  // One of the sign / separator flags. fmt allows exactly one here; a second one is parsed
  // later as part of the type.
  match chars[i] {
    '+' => {
      specs = { ..specs, sign: '+', }
      i = i + 1
    }
    '-' => {
      specs = { ..specs, sign: '-', }
      i = i + 1
    }
    ' ' => {
      specs = { ..specs, sign: ' ', }
      i = i + 1
    }
    ',' => {
      specs = { ..specs, thousands: ',', }
      i = i + 1
    }
    '_' => {
      specs = { ..specs, thousands: '_', }
      i = i + 1
    }
    '\'' => {
      specs = { ..specs, thousands: '\'', }
      i = i + 1
    }
    't' => {
      i = i + 1
      if i >= limit {
        return (specs, i)
      }
      specs = { ..specs, thousands: chars[i], }
      i = i + 1
    }
    _ => ()
  }
  if i >= limit {
    return (specs, i)
  }
  if chars[i] == '#' {
    specs = { ..specs, alt: true, }
    i = i + 1
    if i >= limit {
      return (specs, i)
    }
  }
  if chars[i] == '0' {
    // The zero flag is numeric alignment plus a zero fill, which is why it overrides an
    // explicit `<` alignment.
    specs = { ..specs, align: FmtAlignNumeric, fill: '0', }
    i = i + 1
    if i >= limit {
      return (specs, i)
    }
  }
  if chars[i].is_ascii_digit() {
    let (width, next) = fmt_parse_nonneg_int(chars, i, limit)
    specs = { ..specs, width, }
    i = next
    if i >= limit {
      return (specs, i)
    }
  } else if chars[i] == '{' {
    // A dynamic width names another argument. Reproducing it needs the argument list inside
    // the parser; until that exists this is refused by name rather than guessed.
    raise EngineError::NotSupported(
      feature="dynamic format width",
      detail="a width taken from an argument is not implemented",
    )
  }
  if chars[i] == '.' {
    i = i + 1
    let next = if i < limit { chars[i] } else { fmt_nul }
    if next.is_ascii_digit() {
      let (precision, after) = fmt_parse_nonneg_int(chars, i, limit)
      specs = { ..specs, precision, }
      i = after
    } else if next == '{' {
      // A dynamic precision: `{:.{}}` names the next argument, `{:.{2}}` argument 2. fmt's
      // `parse_precision` consumes the inner braces including their closing `}`, so the type
      // character (and the field's own closing `}`) that follow are parsed by this function
      // again. `{:.{}}f` is therefore precision 3 with a literal `f`, not a fixed conversion.
      i = i + 1
      let mut inner_close = i
      while inner_close < limit && chars[inner_close] != '}' {
        inner_close = inner_close + 1
      }
      if inner_close >= limit {
        raise EngineError::InvalidInput(message="missing '}' in format string")
      }
      let manual = if inner_close == i {
        -1
      } else if chars[i].is_ascii_digit() {
        // The same leading-zero rule as a replacement field's id: `{:.{01}f}` leaves a digit
        // behind and is an invalid format string rather than "precision 1".
        let (value, after) = fmt_parse_nonneg_int(chars, i, inner_close)
        if after != inner_close {
          raise EngineError::InvalidInput(message="invalid format string")
        }
        value
      } else {
        let name = fmt_slice(chars, i, inner_close)
        raise EngineError::InvalidInput(
          message="Argument with name \"" +
            name +
            "\" not found, did you mean to use it as a format specifier (e.g. {:" +
            name +
            "})",
        )
      }
      let precision_arg = fmt_take_arg(args, cursor, manual)
      specs = { ..specs, precision: fmt_arg_as_precision(precision_arg), }
      i = inner_close + 1
    } else {
      raise EngineError::InvalidInput(message="missing precision specifier")
    }
  }
  if i < limit && chars[i] != '}' {
    specs = { ..specs, type_char: chars[i], }
    i = i + 1
  }
  (specs, i)
}

///|
/// The three float layouts fmt distinguishes.
#derive(Eq)
priv enum FmtFloatKind {
  FmtFloatGeneral
  FmtFloatExp
  FmtFloatFixed
}

///|
/// The exact decimal expansion of a positive, finite double.
///
/// A double is `m * 2^e`, so its decimal expansion is finite: `m * 5^k / 10^k` when `e` is
/// negative. Both cases are computed with exact integer arithmetic, which is what lets the
/// fixed/significant rounding below be correctly rounded instead of approximately rounded.
/// Returns `(digits, exp)` with `value == digits * 10^exp` and no leading zero.
fn fmt_exact_decimal(value : Double) -> (String, Int32) {
  let bits = value.reinterpret_as_uint64()
  let exponent_bits = ((bits >> 52) & 0x7FFUL).to_int()
  let fraction = bits & 0xFFFFFFFFFFFFFUL
  let (mantissa, e2) = if exponent_bits == 0 {
    (fraction, -1074)
  } else {
    (fraction | 0x10000000000000UL, exponent_bits - 1075)
  }
  let m = @big.BigInt::from_uint64(mantissa)
  if e2 >= 0 {
    let n = m.shl(e2)
    (n.to_string(), 0)
  } else {
    let k = -e2
    let n = m * @big.BigInt::from_int(5).pow(@big.BigInt::from_int(k))
    (n.to_string(), -k)
  }
}

///|
/// Add one to a decimal digit string, e.g. `99` becomes `100`.
fn fmt_increment_decimal(text : String) -> String {
  let chars = text.to_array()
  let out : Array[Char] = Array::make(chars.length(), '0')
  let mut i = chars.length() - 1
  let mut carry = true
  while i >= 0 {
    if carry {
      if chars[i] == '9' {
        out[i] = '0'
      } else {
        out[i] = (chars[i].to_int() + 1).unsafe_to_char()
        carry = false
      }
    } else {
      out[i] = chars[i]
    }
    i = i - 1
  }
  let body = fmt_slice(out, 0, out.length())
  if carry {
    "1" + body
  } else {
    body
  }
}

///|
/// Round a `(digits, exp)` pair to `sig` significant digits, half to even, then strip the
/// trailing zeros the way fmt does for the non-fixed layouts.
fn fmt_round_significant(
  digits : String,
  exp : Int32,
  sig : Int32,
) -> (String, Int32) {
  let n = digits.length()
  if sig <= 0 {
    return (digits, exp)
  }
  if n <= sig {
    return (digits, exp)
  }
  let chars = digits.to_array()
  let kept = fmt_slice(chars, 0, sig)
  let next = chars[sig]
  let mut rest_nonzero = false
  let mut j = sig + 1
  while j < n {
    if chars[j] != '0' {
      rest_nonzero = true
    }
    j = j + 1
  }
  let round_up = if next > '5' {
    true
  } else if next < '5' {
    false
  } else if rest_nonzero {
    true
  } else {
    // An exact tie rounds to the even digit, which is fmt's `fallback_format` rule and what
    // makes `%.0f` of 2.5 `2` and of 3.5 `4`.
    (chars[sig - 1].to_int() - '0'.to_int()) % 2 == 1
  }
  let rounded = if round_up { fmt_increment_decimal(kept) } else { kept }
  let mut new_exp = exp + (n - sig)
  let rounded_chars = rounded.to_array()
  let mut end = rounded_chars.length()
  while end > 1 && rounded_chars[end - 1] == '0' {
    end = end - 1
  }
  new_exp = new_exp + (rounded_chars.length() - end)
  (fmt_slice(rounded_chars, 0, end), new_exp)
}

///|
/// Round `(digits, exp)` to `places` decimal places, half to even.
///
/// The result is the integer `round(value * 10^places)` paired with `-places`, which is the
/// representation fmt's fixed layout consumes (trailing zeros are kept on purpose: `%f` of
/// 10.0 carries six of them).
fn fmt_round_fixed(
  digits : String,
  exp : Int32,
  places : Int32,
) -> (String, Int32) {
  let shift = exp + places
  if shift >= 0 {
    // Appending a million zeros one at a time is quadratic on the wasm targets; the whole run
    // is one concatenation of a string that fmt_repeat builds linearly.
    return (digits + fmt_repeat('0', shift), -places)
  }
  let divisor_exp = -shift
  let numerator = Some(@str.parse_bigint(digits)) catch { _ => None }
  let value = match numerator {
    Some(v) => v
    None => @big.BigInt::from_int(0)
  }
  let divisor = fmt_pow10(divisor_exp)
  let quotient = value / divisor
  let remainder = value % divisor
  let twice = remainder * @big.BigInt::from_int(2)
  let cmp = twice.compare(divisor)
  let rounded = if cmp > 0 {
    quotient + @big.BigInt::from_int(1)
  } else if cmp < 0 {
    quotient
    // Exact tie: round to the even neighbour.
  } else if (quotient % @big.BigInt::from_int(2)).is_zero() {
    quotient
  } else {
    quotient + @big.BigInt::from_int(1)
  }
  (rounded.to_string(), -places)
}

///|
/// Ten to the `exp`, exactly.
fn fmt_pow10(exp : Int32) -> @big.BigInt {
  @big.BigInt::from_int(10).pow(@big.BigInt::from_int(exp))
}

///|
/// `[+-]dd` (or three/four digits), the way fmt writes an exponent.
fn fmt_exponent(exp0 : Int32) -> String {
  let negative = exp0 < 0
  let mut e = if negative { -exp0 } else { exp0 }
  let mut out = if negative { "-" } else { "+" }
  if e >= 100 {
    let top = e / 100
    if e >= 1000 {
      out = out + (top / 10).to_string()
    }
    out = out + (top % 10).to_string()
    e = e % 100
  }
  out = out + (e / 10).to_string()
  out = out + (e % 10).to_string()
  out
}

///|
/// The integer part of a float, written in groups of three with `sep`.
///
/// Used when the significand has no fractional digits yet (`1234e7` -> `12340000000`).
fn fmt_float_group_zeros(
  d : Array[Char],
  n : Int32,
  full_exp : Int32,
  sep : Char,
) -> String {
  let mut out = ""
  let mut digit_count = if full_exp % 3 == 0 { 3 } else { full_exp % 3 }
  let mut i = 0
  while i < full_exp {
    if i > 0 {
      out = out + sep.to_string()
    }
    if i < n {
      let available = n - i
      let write_count = if available < digit_count {
        available
      } else {
        digit_count
      }
      out = out + fmt_slice(d, i, i + write_count)
      if write_count < digit_count {
        out = out + fmt_repeat('0', digit_count - write_count)
      }
    } else {
      out = out + fmt_repeat('0', digit_count)
    }
    i = i + digit_count
    digit_count = 3
  }
  out
}

///|
/// The leading `full_exp` digits of a float, grouped by three, with a fractional tail.
fn fmt_float_group_existing(
  d : Array[Char],
  full_exp : Int32,
  sep : Char,
) -> String {
  let mut out = ""
  let mut digit_count = if full_exp % 3 == 0 { 3 } else { full_exp % 3 }
  let mut i = 0
  while i < full_exp {
    if i > 0 {
      out = out + sep.to_string()
    }
    out = out + fmt_slice(d, i, i + digit_count)
    i = i + digit_count
    digit_count = 3
  }
  out
}

///|
/// fmt's `float_writer::prettify`: lay out significant digits plus a decimal exponent.
///
/// `digits * 10^exp` is the number; `full_exp = len(digits) + exp` is the decimal exponent of
/// the most significant digit plus one, which is what selects the layout.
fn fmt_float_prettify(
  digits : String,
  exp : Int32,
  fspec_precision : Int32,
  trailing_zeros : Bool,
  kind : FmtFloatKind,
  upper : Bool,
  thousands : Char,
  point : Char,
) -> String {
  let d = digits.to_array()
  let n = d.length()
  let full_exp = n + exp
  let mut out = ""
  match kind {
    FmtFloatExp => {
      out = out + d[0].to_string()
      let num_zeros = fspec_precision - n
      let with_zeros = num_zeros > 0 && trailing_zeros
      if n > 1 || with_zeros {
        out = out + point.to_string()
      }
      if n > 1 {
        out = out + fmt_slice(d, 1, n)
      }
      if with_zeros {
        out = out + fmt_repeat('0', num_zeros)
      }
      out = out + (if upper { "E" } else { "e" })
      out = out + fmt_exponent(full_exp - 1)
    }
    _ =>
      if n <= full_exp {
        if thousands != fmt_nul && full_exp > 3 {
          out = out + fmt_float_group_zeros(d, n, full_exp, thousands)
        } else {
          out = out + fmt_slice(d, 0, n)
          out = out + fmt_repeat('0', full_exp - n)
        }
        if trailing_zeros {
          out = out + point.to_string()
          let num_zeros = fspec_precision - full_exp
          if num_zeros <= 0 {
            // A float always keeps one fractional digit in decimal notation, but only the
            // general/no-type layout forces that; fixed already has its own precision.
            if kind != FmtFloatFixed {
              out = out + "0"
            }
          } else {
            out = out + fmt_repeat('0', num_zeros)
          }
        }
      } else if full_exp > 0 {
        if thousands != fmt_nul && full_exp > 3 {
          out = out + fmt_float_group_existing(d, full_exp, thousands)
        } else {
          out = out + fmt_slice(d, 0, full_exp)
        }
        if !trailing_zeros {
          let mut nd = n
          while nd > full_exp && d[nd - 1] == '0' {
            nd = nd - 1
          }
          if nd != full_exp {
            out = out + point.to_string()
          }
          out = out + fmt_slice(d, full_exp, nd)
        } else {
          out = out + point.to_string()
          out = out + fmt_slice(d, full_exp, n)
          if fspec_precision > n {
            out = out + fmt_repeat('0', fspec_precision - n)
          }
        }
      } else {
        out = out + "0"
        let num_zeros = -full_exp
        let mut nd = n
        if !trailing_zeros {
          while nd > 0 && d[nd - 1] == '0' {
            nd = nd - 1
          }
        }
        if num_zeros != 0 || nd != 0 {
          out = out + point.to_string()
          out = out + fmt_repeat('0', num_zeros)
          out = out + fmt_slice(d, 0, nd)
        }
      }
  }
  out
}

///|
/// The digits and exponent of the shortest round-trip decimal for a positive double.
///
/// MoonBit's `Double::to_string` already produces the shortest round-trip digits; only the
/// notation is discarded here, exactly as `duckdb_double_string` does for display text.
fn fmt_shortest_digits(value : Double) -> (String, Int32) {
  let raw = value.to_string()
  let body = raw
  let mut explicit : Int32? = None
  let chars = body.to_array()
  let mut mantissa_end = chars.length()
  let mut k = 0
  while k < chars.length() {
    if chars[k] == 'e' || chars[k] == 'E' {
      mantissa_end = k
      let negative = k + 1 < chars.length() && chars[k + 1] == '-'
      let mut start = k + 1
      if start < chars.length() && (chars[start] == '+' || chars[start] == '-') {
        start = start + 1
      }
      let (magnitude, _) = fmt_parse_uint(chars, start, chars.length()) catch {
        _ => (0, start)
      }
      explicit = Some(if negative { -magnitude } else { magnitude })
      break
    }
    k = k + 1
  }
  let mantissa = fmt_slice(chars, 0, mantissa_end)
  let mchars = mantissa.to_array()
  let mut dot = mchars.length()
  let mut j = 0
  while j < mchars.length() {
    if mchars[j] == '.' {
      dot = j
      break
    }
    j = j + 1
  }
  // Collect every digit, then drop the leading and trailing zeros, tracking the exponent.
  let all : Array[Char] = []
  for i = 0; i < mchars.length(); i = i + 1 {
    if mchars[i] != '.' {
      all.push(mchars[i])
    }
  }
  let mut first = 0
  while first < all.length() && all[first] == '0' {
    first = first + 1
  }
  if first == all.length() {
    return ("0", 0)
  }
  let mut last = all.length()
  while last > first + 1 && all[last - 1] == '0' {
    last = last - 1
  }
  let digits = fmt_slice(all, first, last)
  // Decimal exponent of the most significant digit: digits before the point, minus the
  // leading zeros, minus one.
  let mut full_exp = dot - first - 1
  match explicit {
    Some(e) => full_exp = full_exp + e
    None => ()
  }
  let exp = full_exp - (digits.length() - 1)
  (digits, exp)
}

///|
/// Whether a double carries a negative sign bit, which is how `-0.0` keeps its sign.
fn fmt_sign_bit(value : Double) -> Bool {
  (value.reinterpret_as_uint64() & 0x8000000000000000UL) != 0UL
}

///|
/// The digits of a float, laid out for its format.
///
/// `value` is the magnitude (the sign is handled by the caller). The precision rules are
/// fmt's: a conversion with no precision is 6 except for a bare `{}`/`{:g}`, which asks for the
/// shortest round-trip digits, and exponent notation consumes one extra significant digit.
fn fmt_float_body(
  value : Double,
  specs : FmtSpecs,
  kind_in : FmtFloatKind,
) -> String raise EngineError {
  let requested = if specs.precision >= 0 || specs.type_char == fmt_nul {
    specs.precision
  } else {
    6
  }
  // DuckDB's cap is on the precision the specifier names, checked before the exponent layouts
  // consume their extra leading digit: `printf('%.1000000e', 1.5)` is accepted (and produces
  // 1000006 characters) while `%.1000001e` is the error naming 1000001. The cap is float-only,
  // because an integer precision only zero-pads and a string precision only truncates.
  if requested > 1000000 {
    raise EngineError::InvalidInput(
      message="Precision of " +
        requested.to_string() +
        " is too large, the maximum is 1000000",
    )
  }
  let mut precision = requested
  if kind_in == FmtFloatExp {
    precision = precision + 1
  }
  let trailing_zeros = if kind_in == FmtFloatGeneral {
    if specs.type_char == fmt_nul {
      specs.alt || specs.precision != 0
    } else {
      specs.alt
    }
  } else {
    specs.alt || specs.precision != 0
  }
  let mut digits = ""
  let mut exp = 0
  if value == 0.0 {
    // fmt's zero branch: fixed keeps `precision` zero digits so the layout can print them,
    // every other layout starts from a single zero.
    if kind_in == FmtFloatFixed && precision > 0 {
      digits = fmt_repeat('0', precision)
      exp = -precision
    } else {
      digits = "0"
      exp = 0
    }
  } else {
    let (exact_digits, exact_exp) = fmt_exact_decimal(value)
    if kind_in == FmtFloatFixed {
      let (d, e) = fmt_round_fixed(exact_digits, exact_exp, precision)
      digits = d
      exp = e
    } else if precision < 0 {
      let (d, e) = fmt_shortest_digits(value)
      digits = d
      exp = e
    } else {
      let sig = if precision < 1 { 1 } else { precision }
      let (d, e) = fmt_round_significant(exact_digits, exact_exp, sig)
      digits = d
      exp = e
    }
  }
  // The layout switch: general notation turns into exponent notation outside fmt's window.
  let mut kind = kind_in
  if kind == FmtFloatGeneral {
    let window = if precision > 0 { precision } else { 16 }
    let exponent = digits.length() + exp - 1
    if !(exponent >= -4 && exponent < window) {
      kind = FmtFloatExp
    }
  }
  let point = if specs.thousands == '.' { ',' } else { '.' }
  fmt_float_prettify(
    digits,
    exp,
    precision,
    trailing_zeros,
    kind,
    specs.type_char == 'E' ||
    specs.type_char == 'F' ||
    specs.type_char == 'G' ||
    specs.type_char == 'A',
    specs.thousands,
    point,
  )
}

///|
/// Pad `text` to the specifier's width, counting Unicode code points.
///
/// `numeric` alignment is fmt's `write_padded` fallthrough: it pads on the right, because the
/// numeric padding for a float or an integer is applied before the width is measured.
fn fmt_pad_text(
  specs : FmtSpecs,
  text : String,
  default_align : FmtAlign,
) -> String {
  let cells = text.to_array().length()
  let extra = specs.width - cells
  if extra <= 0 {
    return text
  }
  let mut align = specs.align
  if align == FmtAlignNone {
    align = default_align
  }
  match align {
    FmtAlignRight => fmt_repeat(specs.fill, extra) + text
    FmtAlignCenter => {
      let left = extra / 2
      fmt_repeat(specs.fill, left) + text + fmt_repeat(specs.fill, extra - left)
    }
    _ => text + fmt_repeat(specs.fill, extra)
  }
}

///|
/// fmt's `write_int`: sign/prefix, then precision or numeric padding, then the width.
fn fmt_pad_int(specs : FmtSpecs, prefix : String, digits : String) -> String {
  let n = digits.length()
  let mut size = prefix.length() + n
  let mut inside_fill = specs.fill
  let mut inside_pad = 0
  if specs.align == FmtAlignNumeric {
    if specs.width > size {
      inside_pad = specs.width - size
      size = specs.width
    }
  } else if specs.precision > n {
    size = prefix.length() + specs.precision
    inside_pad = specs.precision - n
    inside_fill = '0'
  }
  let content = prefix + fmt_repeat(inside_fill, inside_pad) + digits
  let mut align = specs.align
  if align == FmtAlignNone || align == FmtAlignNumeric {
    align = FmtAlignRight
  }
  let extra = specs.width - content.length()
  if extra <= 0 {
    return content
  }
  match align {
    FmtAlignLeft => content + fmt_repeat(specs.fill, extra)
    FmtAlignCenter => {
      let left = extra / 2
      fmt_repeat(specs.fill, left) +
      content +
      fmt_repeat(specs.fill, extra - left)
    }
    _ => fmt_repeat(specs.fill, extra) + content
  }
}

///|
/// An integer argument after printf's conversion: fmt turns a `%x` argument into an unsigned
/// value of the same width and a `%d` argument into a signed one, which is why the width and
/// signedness have to be carried together.
priv enum FmtIntCore {
  FmtIntS64(Int64)
  FmtIntU64(UInt64)
  FmtIntS128(@big.BigInt)
  FmtIntU128(@big.BigInt)
}

///|
/// Sign-extend the low `bits` bits of an integer.
fn fmt_sign_extend(value : Int64, bits : Int32) -> Int64 {
  let mask = (1UL << bits) - 1UL
  let low = value.reinterpret_as_uint64() & mask
  let sign_bit = 1UL << (bits - 1)
  if (low & sign_bit) != 0UL {
    low.reinterpret_as_int64() - (1L << bits)
  } else {
    low.reinterpret_as_int64()
  }
}

///|
/// The 128-bit two's complement of a HUGEINT, which is what an unsigned specifier prints.
fn fmt_huge_unsigned(value : @big.BigInt) -> @big.BigInt {
  if value.compare_int(0) < 0 {
    value + @big.BigInt::from_int(2).pow(@big.BigInt::from_int(128))
  } else {
    value
  }
}

///|
/// Whether a conversion character means "signed" for argument conversion.
fn fmt_type_is_signed(type_char : Char) -> Bool {
  match type_char {
    'd' | 'i' | 'a' | 'A' | 'e' | 'E' | 'f' | 'F' | 'g' | 'G' => true
    _ => false
  }
}

///|
/// Convert an integer argument to the core its conversion character selects.
fn fmt_int_core(
  arg : FmtArg,
  len_mod : String,
  type_char : Char,
) -> FmtIntCore raise EngineError {
  let signed = fmt_type_is_signed(type_char)
  match arg {
    FmtArgHuge(v) =>
      if len_mod != "" && len_mod != "L" {
        // hh/h/l/ll/j/z/t cast a HUGEINT to a narrower C type, which truncates the value.
        // The engine can compute the truncation, but claiming it without having checked the
        // boundary cases against the oracle would be a guess, so it is refused by name.
        raise EngineError::NotSupported(
          feature="printf length modifier on HUGEINT",
          detail=len_mod + " truncates a 128-bit argument",
        )
      } else if signed {
        FmtIntS128(v)
      } else {
        FmtIntU128(fmt_huge_unsigned(v))
      }
    FmtArgInt(v) =>
      if len_mod == "hh" {
        if signed {
          FmtIntS64(fmt_sign_extend(v, 8))
        } else {
          FmtIntU64(v.reinterpret_as_uint64() & 0xFFUL)
        }
      } else if len_mod == "h" {
        if signed {
          FmtIntS64(fmt_sign_extend(v, 16))
        } else {
          FmtIntU64(v.reinterpret_as_uint64() & 0xFFFFUL)
        }
      } else if signed {
        FmtIntS64(v)
      } else {
        FmtIntU64(v.reinterpret_as_uint64())
      }
    FmtArgBool(b) =>
      // A BOOLEAN reaches the integer path as 1 or 0 (`printf('%d', TRUE)` is `1`).
      fmt_int_core(FmtArgInt(if b { 1L } else { 0L }), len_mod, type_char)
    _ =>
      raise EngineError::InvalidInput(
        message="Invalid type specifier \"" +
          type_char.to_string() +
          "\" for formatting a value of type " +
          arg.kind_name(),
      )
  }
}

///|
/// Split a core into (is_negative, magnitude digits in base 10).
fn fmt_int_abs_digits(core : FmtIntCore) -> (Bool, String) {
  match core {
    FmtIntS64(v) =>
      if v < 0L {
        (true, @big.BigInt::from_int64(v).abs().to_string())
      } else {
        (false, v.to_string())
      }
    FmtIntU64(v) => (false, @big.BigInt::from_uint64(v).to_string())
    FmtIntS128(v) =>
      if v.compare_int(0) < 0 {
        (true, v.abs().to_string())
      } else {
        (false, v.to_string())
      }
    FmtIntU128(v) => (false, v.to_string())
  }
}

///|
/// The magnitude of a core as a non-negative integer, for base conversion.
fn fmt_int_bits(core : FmtIntCore) -> @big.BigInt {
  match core {
    FmtIntS64(v) => @big.BigInt::from_uint64(v.reinterpret_as_uint64())
    FmtIntU64(v) => @big.BigInt::from_uint64(v)
    FmtIntS128(v) => fmt_huge_unsigned(v)
    FmtIntU128(v) => v
  }
}

///|
/// Insert a separator every three digits.
fn fmt_group_decimal(digits : String, sep : Char) -> String {
  let n = digits.length()
  if n <= 3 {
    return digits
  }
  let separators = (n - 1) / 3
  let first = n - separators * 3
  let d = digits.to_array()
  let mut out = fmt_slice(d, 0, first)
  let mut i = first
  while i < n {
    out = out + sep.to_string() + fmt_slice(d, i, i + 3)
    i = i + 3
  }
  out
}

///|
/// Render an integer argument.
fn fmt_render_int(
  specs : FmtSpecs,
  core : FmtIntCore,
  from_printf : Bool,
) -> String raise EngineError {
  let grouped = specs.thousands != fmt_nul
  let mut type_char = specs.type_char
  if from_printf {
    // printf normalizes `i` and `u` to `d` after deciding the signedness.
    if type_char == 'i' || type_char == 'u' {
      type_char = 'd'
    }
  }
  if !grouped {
    let allowed = match type_char {
      'd' | 'x' | 'X' | 'o' | 'b' | 'B' | 'n' | 'l' | 'L' => true
      _ => !from_printf && type_char == fmt_nul
    }
    if !allowed {
      raise EngineError::InvalidInput(
        message="Invalid type specifier \"" +
          specs.type_char.to_string() +
          "\" for formatting a value of type int",
      )
    }
  }
  // The sign belongs to the value, not to the conversion: fmt's `int_writer` adds `-` for a
  // negative value and `+`/` ` for a non-negative one regardless of the base.
  let (negative, magnitude) = fmt_int_abs_digits(core)
  let mut prefix = ""
  if negative {
    prefix = "-"
  } else if specs.sign == '+' {
    prefix = "+"
  } else if specs.sign == ' ' {
    prefix = " "
  }
  let mut digits = ""
  if grouped {
    // `handle_int_type_spec` checks the separator first and then ignores the conversion
    // character, so `printf('%,.0a', -5::BIGINT)` is `-5` rather than an error.
    digits = fmt_group_decimal(magnitude, specs.thousands)
  } else {
    match type_char {
      'x' | 'X' | 'o' | 'b' | 'B' => {
        let radix = if type_char == 'o' {
          8
        } else if type_char == 'b' || type_char == 'B' {
          2
        } else {
          16
        }
        let value = fmt_int_bits(core)
        digits = value.to_string(radix~)
        if type_char == 'X' {
          digits = digits.to_upper()
        }
        if specs.alt {
          match type_char {
            'x' => prefix = prefix + "0x"
            'X' => prefix = prefix + "0X"
            'b' => prefix = prefix + "0b"
            'B' => prefix = prefix + "0B"
            _ => ()
          }
          if type_char == 'o' &&
            specs.precision <= digits.length() &&
            !value.is_zero() {
            prefix = prefix + "0"
          }
        }
      }
      _ =>
        // `d`, an absent type, and the grouping conversions `n`/`l`/`L` without a separator
        // are all plain decimal.
        digits = magnitude
    }
  }
  fmt_pad_int(specs, prefix, digits)
}

///|
/// fmt's `parse_nonnegative_int`: a leading `0` is a complete number, because the zero flag and
/// the argument-index grammar both consume it on their own.
fn fmt_parse_nonneg_int(
  chars : Array[Char],
  start : Int32,
  limit : Int32,
) -> (Int32, Int32) raise EngineError {
  if start >= limit {
    return (0, start)
  }
  if chars[start] == '0' {
    return (0, start + 1)
  }
  fmt_parse_uint(chars, start, limit)
}

///|
/// Render a string argument: precision truncates by code point, then width pads.
fn fmt_render_string(
  specs : FmtSpecs,
  text : String,
  default_align : FmtAlign,
) -> String {
  let mut body = text
  if specs.precision >= 0 {
    let chars = text.to_array()
    if chars.length() > specs.precision {
      body = fmt_slice(chars, 0, specs.precision)
    }
  }
  fmt_pad_text(specs, body, default_align)
}

///|
/// Coerce one scalar the way `PrintfResolveTypes` does.
///
/// DECIMAL and FLOAT become DOUBLE through the engine's own cast, so a DECIMAL is formatted as
/// the double DuckDB would also see; DATE, TIMESTAMP and INTERVAL become VARCHAR through the
/// same renderers the rest of the engine uses for display.
fn fmt_coerce(value : Scalar) -> FmtArg raise EngineError {
  match value {
    // A UNION formats as its active member (DuckDB renders and formats the member value).
    UnionValue(value~, ..) => fmt_coerce(value)
    Bool(b) => FmtArgBool(b)
    Int(v) => FmtArgInt(v)
    HugeInt(v) => FmtArgHuge(v)
    // UHUGEINT is a real type since the cast work landed, and DuckDB formats it on the
    // same 128-bit path: `{}` and `{:d}` print the exact unsigned value, `{:x}` its 128
    // bits, and a sign flag is refused because the argument is unsigned. FmtArgHuge already
    // has exactly those properties (it refuses a sign, and its signed and unsigned
    // conversions agree for a non-negative value), so it is the shared representation.
    UHugeInt(v) => FmtArgHuge(v)
    // UUID formats as the CANONICAL TEXT, not as a 128-bit number: measured on 2.0.1,
    // format('{}', uuid) and printf('%s', uuid) both print the 8-4-4-4-12 spelling, and
    // format('{:d}', uuid) is refused as an "Invalid type specifier for ... type string". That
    // is exactly the VARCHAR argument's behaviour, so the argument is the rendered text.
    Uuid(bits) => FmtArgString(uuid_text(bits))
    // BIGNUM's exact value has no printf argument here: FmtArgHuge is the 128-bit argument, and
    // formatting a wider value through it would silently truncate. Refused by name instead.
    Bignum(_) =>
      raise EngineError::NotSupported(
        feature="formatting a BIGNUM value",
        detail="BIGNUM is stored and printed exactly; printf and format over it are not implemented",
      )
    // The printf argument kind for a MAP is not pinned here: DuckDB formats a nested value by
    // its display text, but the specifier rules for each nested type are a separate table that
    // this engine has not measured. Refused by name rather than guessed.
    Map(_) =>
      raise EngineError::NotSupported(
        feature="formatting a MAP value",
        detail="printf/format over a MAP are not implemented",
      )
    // A state's printf argument kind is not pinned: DuckDB's formatting path has a rule per
    // type, and the state type is internal. Refused by name rather than guessed.
    AggregateState(..) =>
      raise EngineError::NotSupported(
        feature="formatting an AGGREGATE_STATE value",
        detail="printf/format over an aggregate state are not implemented; the state's own text form is CAST(state AS VARCHAR)",
      )
    Float(f) => FmtArgDouble(Float::to_double(f))
    Double(d) => FmtArgDouble(d)
    Decimal(_, _) =>
      match cast_to_double(value) {
        Double(d) => FmtArgDouble(d)
        _ => FmtArgDouble(0.0)
      }
    String(s) => FmtArgString(s)
    // An ENUM formats as its LABEL text (measured on 2.0.1: format('{}', 'ok'::e) is ok), which
    // is the same text CAST(value AS VARCHAR) produces.
    Enum(labels~, index~) => FmtArgString(labels[index.to_int()])
    Date(d) => FmtArgString(date_string(d.to_int64()))
    Timestamp(t) => FmtArgString(timestamp_string(t))
    // Every unit-specific and zone-aware temporal kind formats as its own display text, the
    // same text `CAST(value AS VARCHAR)` produces.
    Temporal(kind~, value~, offset~) =>
      FmtArgString(temporal_display(kind, value, offset))
    Interval(iv) => FmtArgString(iv.to_text())
    // A BLOB formats as its own display text, which is what DuckDB 2.0.1 does for both
    // `format('{}', b)` and `printf('%s', b)`: the escaped bytes, never a quoted form.
    Blob(b) => FmtArgString(blob_text(b))
    // A LIST also becomes VARCHAR in DuckDB, but through a display renderer this engine has
    // not pinned for that path. Refusing names the gap instead of printing a guessed spelling.
    List(_) =>
      raise EngineError::NotSupported(
        feature="printf over LIST",
        detail="the LIST display text is not pinned for the formatting path",
      )
    // A STRUCT has a display form (the engine renders it as a column value), but printf's
    // argument coercion is a separate contract and DuckDB formats a struct argument by the
    // same display rule only because both use its ToString. Rather than assume that the two
    // agree for every field type, the formatting path refuses by name.
    Struct(_) =>
      raise EngineError::NotSupported(
        feature="printf over STRUCT",
        detail="a struct argument's formatting text is not pinned for the printf path",
      )
    // A TUPLE is refused for the same reason as a STRUCT: its display form exists, but the
    // printf argument rule was not pinned separately from it.
    Tuple(_) =>
      raise EngineError::NotSupported(
        feature="printf over TUPLE",
        detail="a tuple argument's formatting text is not pinned for the printf path",
      )
    // A VARIANT has a display form for its wrapped value, but printf's argument coercion is a
    // separate contract and DuckDB resolves the variant's run-time type there. The two are not
    // assumed to agree, so the formatting path refuses by name.
    Variant(_) =>
      raise EngineError::NotSupported(
        feature="printf over VARIANT",
        detail="a variant argument's formatting text is not pinned for the printf path",
      )
    Null =>
      raise EngineError::Internal(message="NULL reached the formatting engine")
  }
}

///|
/// Render one argument with one parsed specifier, in `format` mode.
fn fmt_format_value(specs : FmtSpecs, arg : FmtArg) -> String raise EngineError {
  // fmt checks the specifier against the argument type before formatting; the checks are
  // ordered like its parse callbacks so the first violation is the one reported.
  let numeric = arg.is_arithmetic()
  if specs.align == FmtAlignNumeric && !numeric {
    raise EngineError::InvalidInput(
      message="format specifier requires numeric argument",
    )
  }
  if specs.sign != fmt_nul {
    if !numeric {
      raise EngineError::InvalidInput(
        message="format specifier requires numeric argument",
      )
    }
    // Only BIGINT and doubles may carry a sign: fmt rejects a sign on BOOLEAN and HUGEINT.
    match arg {
      FmtArgBool(_) | FmtArgHuge(_) =>
        raise EngineError::InvalidInput(
          message="format specifier requires signed argument",
        )
      _ => ()
    }
  }
  if specs.alt && !numeric {
    raise EngineError::InvalidInput(
      message="format specifier requires numeric argument",
    )
  }
  if specs.precision >= 0 {
    match arg {
      FmtArgBool(_) | FmtArgInt(_) | FmtArgHuge(_) =>
        raise EngineError::InvalidInput(
          message="precision not allowed for this argument type",
        )
      _ => ()
    }
  }
  match arg {
    FmtArgString(s) => {
      if specs.type_char != fmt_nul && specs.type_char != 's' {
        raise EngineError::InvalidInput(
          message="Invalid type specifier \"" +
            specs.type_char.to_string() +
            "\" for formatting a value of type string",
        )
      }
      fmt_render_string(specs, s, FmtAlignLeft)
    }
    FmtArgBool(b) =>
      if specs.type_char == fmt_nul {
        // A bare `{}` writes the word, not the number: this is the one place BOOLEAN is not
        // routed through the integer path.
        fmt_render_string(specs, if b { "true" } else { "false" }, FmtAlignLeft)
      } else {
        let core = fmt_int_core(arg, "", specs.type_char)
        fmt_render_int(specs, core, false)
      }
    FmtArgInt(_) | FmtArgHuge(_) => {
      let core = fmt_int_core(arg, "", specs.type_char)
      fmt_render_int(specs, core, false)
    }
    FmtArgDouble(d) => fmt_render_float(specs, d)
  }
}

///|
/// Render a double argument: sign, non-finite words, and the layout.
fn fmt_render_float(
  specs : FmtSpecs,
  value : Double,
) -> String raise EngineError {
  let kind = match specs.type_char {
    _ if specs.type_char == fmt_nul => FmtFloatGeneral
    'g' | 'G' => FmtFloatGeneral
    'e' | 'E' => FmtFloatExp
    'f' | 'F' => FmtFloatFixed
    // The locale conversions keep the general layout; the only difference a locale makes is
    // which character is the decimal point, and the default locale is '.'.
    'n' | 'l' | 'L' => FmtFloatGeneral
    'a' | 'A' =>
      raise EngineError::NotSupported(
        feature="hex-float format specifier",
        detail="%a is not implemented",
      )
    other =>
      raise EngineError::InvalidInput(
        message="Invalid type specifier \"" +
          other.to_string() +
          "\" for formatting a value of type float",
      )
  }
  let upper = specs.type_char == 'E' ||
    specs.type_char == 'F' ||
    specs.type_char == 'G' ||
    specs.type_char == 'A'
  let negative = fmt_sign_bit(value)
  let magnitude = if negative { -value } else { value }
  let mut sign_text = ""
  if negative {
    sign_text = "-"
  } else if specs.sign == '+' {
    sign_text = "+"
  } else if specs.sign == ' ' {
    sign_text = " "
  }
  if !magnitude.is_finite() {
    let word = if magnitude.is_nan() {
      if upper {
        "NAN"
      } else {
        "nan"
      }
    } else if upper {
      "INF"
    } else {
      "inf"
    }
    // fmt pads a non-finite value before it adjusts the alignment, so an unset alignment pads
    // on the right (and a numeric one, from a `0` flag, does too).
    return fmt_pad_text(specs, sign_text + word, FmtAlignLeft)
  }
  let body = fmt_float_body(magnitude, specs, kind)
  if specs.align == FmtAlignNumeric {
    // Numeric alignment writes the sign first and then zero-pads the number to the width.
    if sign_text == "" {
      let pad = specs.width - body.length()
      if pad > 0 {
        return fmt_repeat(specs.fill, pad) + body
      }
      return body
    }
    let pad = specs.width - 1 - body.length()
    if pad > 0 {
      return sign_text + fmt_repeat(specs.fill, pad) + body
    }
    return sign_text + body
  }
  fmt_pad_text(specs, sign_text + body, FmtAlignRight)
}

///|
/// The mutable argument cursor shared by the two format-string parsers.
///
/// fmt rejects mixing automatic (`{}`, `{}`) and manual (`{0}` / `%1$d`) indexing, so the
/// parser has to remember which style it has seen.
priv struct FmtCursor {
  mut next_auto : Int32
  mut auto_used : Bool
  mut manual_used : Bool
}

///|
/// A fresh cursor.
fn fmt_cursor_new() -> FmtCursor {
  { next_auto: 0, auto_used: false, manual_used: false, }
}

///|
/// Take the next argument, either automatically or by index.
fn fmt_take_arg(
  args : Array[FmtArg],
  cursor : FmtCursor,
  manual : Int32,
) -> FmtArg raise EngineError {
  let index = if manual < 0 {
    if cursor.manual_used {
      raise EngineError::InvalidInput(
        message="cannot switch from manual to automatic argument indexing",
      )
    }
    cursor.auto_used = true
    let value = cursor.next_auto
    cursor.next_auto = value + 1
    value
  } else {
    if cursor.auto_used {
      raise EngineError::InvalidInput(
        message="cannot switch from automatic to manual argument indexing",
      )
    }
    cursor.manual_used = true
    manual
  }
  if index < 0 || index >= args.length() {
    raise EngineError::InvalidInput(
      message="Argument index \"" + index.to_string() + "\" out of range",
    )
  }
  args[index]
}

///|
/// The integer a dynamic `format` precision names.
///
/// Unlike printf's `*`, which accepts a BOOLEAN argument (`printf('%*d', TRUE, 5)` is `5`),
/// fmt's brace grammar reads the dynamic precision as an integer only: a BOOLEAN, DOUBLE or
/// VARCHAR is "precision is not integer", including DECIMAL, which is a DOUBLE argument here.
/// The value is an `int`, so one that does not fit is "number is too big" and a negative one is
/// "negative precision" -- both Invalid Inputs, which is why the corpus's `statement error`
/// step counts them as rejections. Measured on the local CLI (DuckDB v2.0.0).
fn fmt_arg_as_precision(arg : FmtArg) -> Int32 raise EngineError {
  let value = match arg {
    FmtArgInt(v) => {
      if v > 2147483647L || v < -2147483648L {
        raise EngineError::InvalidInput(message="number is too big")
      }
      v.to_int()
    }
    FmtArgHuge(v) => {
      if v.compare_int(2147483647) > 0 || v.compare_int(-2147483648) < 0 {
        raise EngineError::InvalidInput(message="number is too big")
      }
      v.to_int()
    }
    _ => raise EngineError::InvalidInput(message="precision is not integer")
  }
  if value < 0 {
    raise EngineError::InvalidInput(message="negative precision")
  }
  value
}
