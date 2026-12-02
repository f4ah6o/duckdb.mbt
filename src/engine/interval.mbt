///|
/// A SQL INTERVAL with DuckDB's three independent fields.
///
/// DuckDB stores an interval as `months`, `days` and `micros` and does not fold them into one
/// unit: a month is not always 30 days and a day is not always 24 hours across a calendar, and
/// DuckDB prints `1 day -25:00:00` rather than normalising the time into days. Keeping the same
/// three fields is therefore the only representation whose rendering and future arithmetic can
/// match the oracle instead of approximating it.
///
/// This increment parses, stores and renders intervals, and refuses every operator, cast and
/// aggregate over them that is not implemented. A guessed value would be worse than a refusal.
#derive(Eq, Debug)
pub(all) struct Interval {
  months : Int32
  days : Int32
  micros : Int64
}

///|
/// The zero interval, which renders as `00:00:00` as DuckDB does.
pub fn Interval::zero() -> Interval {
  Interval::{ months: 0, days: 0, micros: 0, }
}

///|
/// Whether every field is zero.
pub fn Interval::is_zero(self : Interval) -> Bool {
  self.months == 0 && self.days == 0 && self.micros == 0
}

///|
/// Render an interval the way DuckDB 2.0.1 renders it.
///
/// Oracle-checked against the installed CLI: `1 year 2 months`, `24 days 04:48:00`,
/// `-1 day 02:00:00`, `1 day -02:00:00`, `-00:00:00.5`, and `00:00:00` for zero. The fields are
/// never renormalised into each other, and a fractional second keeps up to six digits with
/// trailing zeros trimmed (DuckDB prints `00:00:00.5`, not `00:00:00.500000`).
pub fn Interval::to_text(self : Interval) -> String {
  let parts : Array[String] = []
  if self.months != 0 {
    let years = self.months / 12
    let months = self.months % 12
    if years != 0 {
      parts.push(
        years.to_string() + (if years.abs() == 1 { " year" } else { " years" }),
      )
    }
    if months != 0 {
      parts.push(
        months.to_string() +
        (if months.abs() == 1 { " month" } else { " months" }),
      )
    }
  }
  if self.days != 0 {
    parts.push(
      self.days.to_string() +
      (if self.days.abs() == 1 { " day" } else { " days" }),
    )
  }
  if self.micros != 0 {
    // `abs` is avoided: the most negative Int64 has no positive counterpart. A parse that could
    // produce it is rejected, and this subtraction keeps the renderer total.
    let negative = self.micros < 0L
    let magnitude = if negative { 0L - self.micros } else { self.micros }
    let hours = magnitude / 3600000000L
    let minutes = magnitude % 3600000000L / 60000000L
    let seconds = magnitude % 60000000L / 1000000L
    let fraction = magnitude % 1000000L
    // Hours are formatted as Int64: an interval may hold more hours than an Int32 can express,
    // and converting first would wrap rather than print them.
    let mut time = (if negative { "-" } else { "" }) +
      interval_two_digits(hours) +
      ":" +
      interval_two_digits(minutes) +
      ":" +
      interval_two_digits(seconds)
    if fraction != 0L {
      time = time + "." + interval_fraction_text(fraction)
    }
    parts.push(time)
  }
  if parts.length() == 0 {
    "00:00:00"
  } else {
    parts.join(" ")
  }
}

///|
/// A non-negative Int64 with at least two digits, for the time fields.
fn interval_two_digits(value : Int64) -> String {
  let text = value.to_string()
  if text.length() < 2 {
    "0" + text
  } else {
    text
  }
}

///|
/// One Int64 as an exact BigInt, for a unit conversion factor.
fn int64_bigint(value : Int64) -> @big.BigInt {
  @big.BigInt::from_int64(value)
}

///|
/// Convert an exact integer to Int64, or `None` when it does not fit.
fn interval_bigint_to_int64(value : @big.BigInt) -> Int64? {
  match (Some(@str.parse_int64(value.to_string())) catch { _ => None }) {
    Some(parsed) => Some(parsed)
    None => None
  }
}

///|
/// `quantity / 10^scale` truncated toward zero, or `None` when it does not fit an Int64.
///
/// Truncation toward zero is what makes the whole and the fractional part of a negative
/// component share a sign, which is why `-1.5 DAY` is `-1 day -12:00:00`.
fn interval_truncated(quantity : @big.BigInt, scale : Int32) -> Int64? {
  let whole = if scale <= 0 {
    quantity.mul(pow10_decimal(-scale))
  } else {
    quantity.div(pow10_decimal(scale))
  }
  interval_bigint_to_int64(whole)
}

///|
/// The signed remainder `quantity - whole * 10^scale`: the component's fraction of its unit.
fn interval_remainder(
  quantity : @big.BigInt,
  whole : Int64,
  scale : Int32,
) -> @big.BigInt {
  if scale <= 0 {
    @big.BigInt::from_int64(0L)
  } else {
    quantity.sub(int64_bigint(whole).mul(pow10_decimal(scale)))
  }
}

///|
/// `quantity * factor / 10^scale` rounded half away from zero, or `None` on overflow.
///
/// The rounding is exact on the digits the user wrote, and nearest-with-half-away-from-zero is
/// measured, not assumed: `'1.9999999 SECOND'` is 2 seconds, `'0.0000000009 DAY'` is 78
/// microseconds (77.76 rounds up) and `'-0.0000006 SECOND'` is -1 microsecond.
fn interval_scaled_rounded(
  quantity : @big.BigInt,
  factor : Int64,
  scale : Int32,
) -> Int64? {
  let scaled = quantity.mul(int64_bigint(factor))
  let rounded = if scale <= 0 {
    scaled.mul(pow10_decimal(-scale))
  } else {
    bigint_of_scaled_rounded(scaled, scale)
  }
  interval_bigint_to_int64(rounded)
}

///|
/// A day quantity split into whole days and the microsecond value of its fraction.
fn interval_split_days(
  days_quantity : @big.BigInt,
  scale : Int32,
) -> (Int64, Int64)? {
  let whole = match interval_truncated(days_quantity, scale) {
    Some(value) => value
    None => return None
  }
  let remainder = if scale <= 0 {
    @big.BigInt::from_int64(0L)
  } else {
    days_quantity.sub(int64_bigint(whole).mul(pow10_decimal(scale)))
  }
  match interval_scaled_rounded(remainder, 86400000000L, scale) {
    Some(micros) => Some((whole, micros))
    None => None
  }
}

///|
/// The fractional-second digits with trailing zeros removed, so `.500000` prints as `.5`.
fn interval_fraction_text(fraction : Int64) -> String {
  let mut text = fraction.to_string()
  while text.length() < 6 {
    text = "0" + text
  }
  let mut end = text.length()
  while end > 0 && text[end - 1] == '0' {
    end = end - 1
  }
  text[:end].to_owned()
}

///|
/// Parse one interval text form, or return `None`.
///
/// The accepted grammar is deliberately narrower than DuckDB's:
///
/// - an optional leading `@` (the PostgreSQL form DuckDB also accepts),
/// - one or more `<quantity> <unit>` components, where the unit is a year, month, week, day,
///   hour, minute or second and its common aliases, and the quantity may carry a decimal
///   fraction that is applied to the NEXT SMALLER field (see `interval_split_days`),
/// - one optional `HH:MM[:SS]` time component, either alone or after the units,
/// - an optional trailing `ago`, which negates every field.
///
/// The SQL-standard `1-2` form and units this engine does not know are refused rather than
/// approximated. DuckDB 2.0.1 itself rejects `1-2` when cast from a string, so accepting it
/// here would be a deviation, not compatibility.
pub fn parse_interval_literal(text : String) -> Interval? {
  let n = text.length()
  let mut i = 0
  while i < n && is_interval_space(text[i]) {
    i = i + 1
  }
  if i < n && text[i] == '@' {
    i = i + 1
    while i < n && is_interval_space(text[i]) {
      i = i + 1
    }
  }
  let mut months = 0L
  let mut days = 0L
  let mut micros = 0L
  let mut components = 0
  let mut ago = false
  while i < n {
    while i < n && is_interval_space(text[i]) {
      i = i + 1
    }
    if i >= n {
      break
    }
    if interval_word_at(text, i, "ago") {
      let mut rest = i + 3
      while rest < n && is_interval_space(text[rest]) {
        rest = rest + 1
      }
      // `ago` is a suffix for the whole interval, never a component of its own.
      if rest != n {
        return None
      }
      ago = true
      i = n
      break
    }
    let mut sign = 1L
    if text[i] == '-' {
      sign = -1L
      i = i + 1
    } else if text[i] == '+' {
      // DuckDB refuses `+1 day`; accepting it would be a deviation.
      return None
    }
    let digits_start = i
    while i < n && is_interval_digit(text[i]) {
      i = i + 1
    }
    if i == digits_start {
      return None
    }
    // A fractional quantity is a fraction of that UNIT, and DuckDB applies the fraction to the
    // next smaller field: `1.5 DAY` is 12 hours, `1.5 MONTH` is 15 days, `1.5 YEAR` is 6 months.
    // The digits and the scale are kept exactly and only the conversion to a field rounds.
    let mut decimals = text[digits_start:i].to_owned()
    let mut scale = 0
    if i < n && text[i] == '.' {
      i = i + 1
      let fraction_start = i
      while i < n && is_interval_digit(text[i]) {
        i = i + 1
      }
      let fraction = text[fraction_start:i].to_owned()
      decimals = decimals + fraction
      scale = fraction.length().to_int()
    }
    let number = match interval_try_parse_int64(decimals) {
      Some(parsed) => parsed
      None => return None
    }
    if i < n && text[i] == ':' {
      if scale > 0 {
        // `H:MM` with a fractional hour has no unit for its remainder; refused rather than
        // guessed at.
        return None
      }
      // `HH:MM[:SS]`, with the hour already parsed and the sign not yet applied.
      i = i + 1
      let minute_start = i
      while i < n && is_interval_digit(text[i]) {
        i = i + 1
      }
      let minute = match
        interval_try_parse_int64(text[minute_start:i].to_owned()) {
        Some(parsed) => parsed
        None => return None
      }
      let mut second = 0L
      if i < n && text[i] == ':' {
        i = i + 1
        let second_start = i
        while i < n && is_interval_digit(text[i]) {
          i = i + 1
        }
        second = match
          interval_try_parse_int64(text[second_start:i].to_owned()) {
          Some(parsed) => parsed
          None => return None
        }
        if i < n && text[i] == '.' {
          // Fractional seconds are refused rather than truncated.
          return None
        }
      }
      if minute < 0L || minute > 59L || second < 0L || second > 59L {
        return None
      }
      // The sign belongs to the whole time, not only to the hour: `-02:03:04` is minus two
      // hours, three minutes and four seconds, not -2h + 3m + 4s.
      let hour_seconds = match interval_checked_mul(number, 3600L) {
        Some(total) => total
        None => return None
      }
      let tail_seconds = match interval_checked_mul(minute, 60L) {
        Some(total) => total
        None => return None
      }
      let whole_seconds = match
        interval_checked_add(hour_seconds, tail_seconds) {
        Some(total) => total
        None => return None
      }
      let with_seconds = match interval_checked_add(whole_seconds, second) {
        Some(total) => total
        None => return None
      }
      let positive_micros = match interval_checked_mul(with_seconds, 1000000L) {
        Some(total) => total
        None => return None
      }
      let time_micros = if sign < 0L {
        0L - positive_micros
      } else {
        positive_micros
      }

      micros = match interval_checked_add(micros, time_micros) {
        Some(total) => total
        None => return None
      }
      components = components + 1
      continue
    }
    // The exact quantity the component wrote: `quantity / 10^scale`. Keeping the digits means
    // the fraction is applied to the value the user wrote, not to a re-parsed Double.
    let magnitude = match
      (Some(@str.parse_bigint(decimals, radix=10)) catch { _ => None }) {
      Some(parsed) => parsed
      None => return None
    }
    let quantity = if sign < 0L { magnitude.neg() } else { magnitude }
    while i < n && is_interval_space(text[i]) {
      i = i + 1
    }
    let word_start = i
    while i < n && is_interval_letter(text[i]) {
      i = i + 1
    }
    if i == word_start {
      // A bare number has no unambiguous unit here; DuckDB reads it as seconds, which this
      // parser does not, so it is refused instead of guessed.
      return None
    }
    let unit = match
      interval_unit_of(text[word_start:i].to_lower().to_owned()) {
      Some(found) => found
      None => return None
    }
    // Years and weeks are folded into the storage fields DuckDB uses: 12 months and 7 days.
    // Each arm adds one field delta in exact arithmetic and then in the checked Int64 domain.
    match unit {
      YearUnit =>
        // A fraction of a year becomes MONTHS, rounded to the nearest month; the residual
        // fraction of that month is dropped (oracle: '1.1 YEAR' is 1 year 1 month with no
        // days, and '1.9 YEAR' is 1 year 11 months).
        match interval_scaled_rounded(quantity, 12L, scale) {
          Some(delta) =>
            months = match interval_checked_add(months, delta) {
              Some(total) => total
              None => return None
            }
          None => return None
        }
      MonthUnit => {
        // Whole months stay months; only the FRACTION becomes days, at 30 days per month
        // (oracle: '1.5 MONTH' is 1 month 15 days, '1.99 MONTH' is 1 month 29 days 16:48:00).
        let whole = match interval_truncated(quantity, scale) {
          Some(value) => value
          None => return None
        }
        let remainder = interval_remainder(quantity, whole, scale)
        months = match interval_checked_add(months, whole) {
          Some(total) => total
          None => return None
        }
        match interval_split_days(remainder.mul(int64_bigint(30L)), scale) {
          Some(pair) => {
            let (day_part, micros_part) = pair
            days = match interval_checked_add(days, day_part) {
              Some(total) => total
              None => return None
            }
            micros = match interval_checked_add(micros, micros_part) {
              Some(total) => total
              None => return None
            }
          }
          None => return None
        }
      }
      WeekUnit =>
        // A week is seven days, fraction included: '1.5 WEEK' is 10 days 12:00:00.
        match interval_split_days(quantity.mul(int64_bigint(7L)), scale) {
          Some(pair) => {
            let (day_part, micros_part) = pair
            days = match interval_checked_add(days, day_part) {
              Some(total) => total
              None => return None
            }
            micros = match interval_checked_add(micros, micros_part) {
              Some(total) => total
              None => return None
            }
          }
          None => return None
        }
      DayUnit =>
        // The fraction of a day is time: '0.999 DAY' is 23:58:33.6.
        match interval_split_days(quantity, scale) {
          Some(pair) => {
            let (day_part, micros_part) = pair
            days = match interval_checked_add(days, day_part) {
              Some(total) => total
              None => return None
            }
            micros = match interval_checked_add(micros, micros_part) {
              Some(total) => total
              None => return None
            }
          }
          None => return None
        }
      HourUnit =>
        match interval_scaled_rounded(quantity, 3600000000L, scale) {
          Some(delta) =>
            micros = match interval_checked_add(micros, delta) {
              Some(total) => total
              None => return None
            }
          None => return None
        }
      MinuteUnit =>
        match interval_scaled_rounded(quantity, 60000000L, scale) {
          Some(delta) =>
            micros = match interval_checked_add(micros, delta) {
              Some(total) => total
              None => return None
            }
          None => return None
        }
      SecondUnit =>
        match interval_scaled_rounded(quantity, 1000000L, scale) {
          Some(delta) =>
            micros = match interval_checked_add(micros, delta) {
              Some(total) => total
              None => return None
            }
          None => return None
        }
    }
    components = components + 1
  }
  if components == 0 {
    return None
  }
  // `ago` negates the entire interval, including a time component.
  if ago {
    months = 0L - months
    days = 0L - days
    micros = 0L - micros
  }
  if months < -2147483648L ||
    months > 2147483647L ||
    days < -2147483648L ||
    days > 2147483647L ||
    micros == -9223372036854775808L {
    return None
  }
  Some(Interval::{ months: months.to_int(), days: days.to_int(), micros, })
}

///|
/// Which storage field a unit contributes to. Years are folded into months and weeks into days,
/// because that is how DuckDB stores them; the renderer splits them back out.
priv enum IntervalUnit {
  YearUnit
  MonthUnit
  WeekUnit
  DayUnit
  HourUnit
  MinuteUnit
  SecondUnit
}

///|
/// The unit word, or `None` for a unit this engine does not implement.
///
/// Only units that DuckDB accepts and that this parser can apply exactly are listed. `msec`
/// and `usec` are accepted by DuckDB but would need sub-microsecond rounding rules, so they are
/// refused rather than approximated.
fn interval_unit_of(word : String) -> IntervalUnit? {
  match word {
    "year" | "years" | "y" => Some(YearUnit)
    "month" | "months" | "mon" | "mons" => Some(MonthUnit)
    "week" | "weeks" | "w" => Some(WeekUnit)
    "day" | "days" | "d" => Some(DayUnit)
    "hour" | "hours" | "hr" | "hrs" | "h" => Some(HourUnit)
    "minute" | "minutes" | "min" | "mins" => Some(MinuteUnit)
    "second" | "seconds" | "sec" | "secs" | "s" => Some(SecondUnit)
    _ => None
  }
}

///|
/// Whether `word` appears at `start`, case-insensitively, within `text`.
fn interval_word_at(text : String, start : Int32, word : String) -> Bool {
  if start + word.length() > text.length() {
    return false
  }
  text[start:start + word.length()].to_lower().to_owned() == word
}

///|
/// Whether a UTF-16 unit from the text is ASCII whitespace. String indexing yields the code
/// unit, so this takes `UInt16` rather than `Char`.
fn is_interval_space(c : UInt16) -> Bool {
  c == ' ' || c == '\t'
}

///|
/// Whether a UTF-16 unit is an ASCII decimal digit.
fn is_interval_digit(c : UInt16) -> Bool {
  c >= '0' && c <= '9'
}

///|
/// Whether a UTF-16 unit is an ASCII letter.
fn is_interval_letter(c : UInt16) -> Bool {
  (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

///|
/// Overflow-checked Int64 multiplication for interval field accumulation.
fn interval_checked_mul(left : Int64, right : Int64) -> Int64? {
  if left == 0L || right == 0L {
    return Some(0L)
  }
  // Both orders overflow; the first would also divide INT64_MIN by -1 below, which raises
  // SIGFPE on x86-64 (see the note in semantics.mbt).
  if (left == -9223372036854775808L && right == -1L) ||
    (right == -9223372036854775808L && left == -1L) {
    return None
  }
  let result = left * right
  if result / right != left {
    None
  } else {
    Some(result)
  }
}

///|
/// Overflow-checked Int64 addition for interval field accumulation.
fn interval_checked_add(left : Int64, right : Int64) -> Int64? {
  let result = left + right
  if (right > 0L && result < left) || (right < 0L && result > left) {
    None
  } else {
    Some(result)
  }
}

///|
/// Parse an integer, returning `None` instead of raising so the interval parser can refuse.
fn interval_try_parse_int64(text : String) -> Int64? {
  Some(@str.parse_int64(text)) catch {
    _ => None
  }
}
