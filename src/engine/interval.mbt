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
    // The magnitude is computed in exact BigInt because INT64_MIN has no Int64 counterpart:
    // DuckDB stores `INTERVAL '-2562047788:00:54.775808'` as INT64_MIN microseconds and prints
    // it back, so the renderer must not overflow on it.
    let negative = self.micros < 0L
    let raw = @big.BigInt::from_int64(self.micros)
    let magnitude = if negative { raw.neg() } else { raw }
    let micros_per_hour = @big.BigInt::from_int64(3600000000L)
    let micros_per_minute = @big.BigInt::from_int64(60000000L)
    let micros_per_second = @big.BigInt::from_int64(1000000L)
    let hours = magnitude.div(micros_per_hour)
    let after_hours = magnitude.mod(micros_per_hour)
    let minutes = after_hours.div(micros_per_minute)
    let after_minutes = after_hours.mod(micros_per_minute)
    let seconds = after_minutes.div(micros_per_second)
    let fraction = interval_bigint_to_int64(
      after_minutes.mod(micros_per_second),
    ).unwrap_or(0L)
    // Hours are formatted from the BigInt: an interval may hold more hours than an Int32 can
    // express, and converting first would wrap rather than print them.
    let hours_text = hours.to_string()
    let padded_hours = if hours_text.length() < 2 {
      "0" + hours_text
    } else {
      hours_text
    }
    let mut time = (if negative { "-" } else { "" }) +
      padded_hours +
      ":" +
      interval_two_digits(interval_bigint_to_int64(minutes).unwrap_or(0L)) +
      ":" +
      interval_two_digits(interval_bigint_to_int64(seconds).unwrap_or(0L))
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
fn parse_interval_literal(text : String) -> Interval? {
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
      let mut fraction_micros = 0L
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
        // Fractional seconds: DuckDB keeps microseconds and TRUNCATES the rest (oracle:
        // '00:00:00.1234567' renders .123456). The digits are padded to six so the value is the
        // written fraction, not a re-parsed Double.
        if i < n && text[i] == '.' {
          i = i + 1
          let fraction_start = i
          while i < n && is_interval_digit(text[i]) {
            i = i + 1
          }
          let digits = text[fraction_start:i].to_owned()
          if digits.length() == 0 {
            return None
          }
          let mut padded = digits
          while padded.length() < 6 {
            padded = padded + "0"
          }
          fraction_micros = match
            interval_try_parse_int64(padded[:6].to_owned()) {
            Some(parsed) => parsed
            None => return None
          }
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
      // The whole time term is accumulated in exact BigInt, because its magnitude may be
      // exactly 2^63: '-2562047788:00:54.775808' is INT64_MIN and is representable only
      // AFTER the sign is applied, so a positive Int64 accumulator would overflow first and
      // reject a value DuckDB accepts.
      let seconds_big = int64_bigint(with_seconds)
      let micros_big = seconds_big
        .mul(int64_bigint(1000000L))
        .add(int64_bigint(fraction_micros))
      let signed_big = if sign < 0L { micros_big.neg() } else { micros_big }
      let time_micros = match interval_bigint_to_int64(signed_big) {
        Some(value) => value
        None => return None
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
      // A bare number in DuckDB INTERVAL text (e.g. '47.210') is interpreted as seconds.
      if i != n {
        return None
      }
      match interval_scaled_rounded(quantity, 1000000L, scale) {
        Some(delta) => {
          micros = match interval_checked_add(micros, delta) {
            Some(total) => total
            None => return None
          }
          components = components + 1
          continue
        }
        None => return None
      }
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
      MicrosecondUnit =>
        match interval_scaled_rounded(quantity, 1L, scale) {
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
    months = match interval_checked_neg(months) {
      Some(negated) => negated
      None => return None
    }
    days = match interval_checked_neg(days) {
      Some(negated) => negated
      None => return None
    }
    micros = match interval_checked_neg(micros) {
      Some(negated) => negated
      None => return None
    }
  }
  if months < -2147483648L ||
    months > 2147483647L ||
    days < -2147483648L ||
    days > 2147483647L {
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
  /// A literal microsecond amount: the one unit that maps onto the stored field exactly.
  MicrosecondUnit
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
    "microsecond" | "microseconds" => Some(MicrosecondUnit)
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
/// Overflow-checked Int64 negation. INT64_MIN has no positive counterpart, and DuckDB treats
/// negating an interval that holds it as an out-of-range error rather than wrapping.
fn interval_checked_neg(value : Int64) -> Int64? {
  if value == -9223372036854775808L {
    None
  } else {
    Some(0L - value)
  }
}

///|
/// Parse an integer, returning `None` instead of raising so the interval parser can refuse.
fn interval_try_parse_int64(text : String) -> Int64? {
  Some(@str.parse_int64(text)) catch {
    _ => None
  }
}

///|
/// One interval field multiplied by +1 or -1, refusing instead of wrapping.
fn interval_signed_field(
  value : Int64,
  sign : Int64,
  what : String,
) -> Int64 raise EngineError {
  match interval_checked_mul(value, sign) {
    Some(scaled) => scaled
    None =>
      raise EngineError::Conversion(
        message="Overflow in negation of the interval " + what + " field",
      )
  }
}

///|
/// Fieldwise interval addition. DuckDB adds months, days and microseconds INDEPENDENTLY and does
/// not renormalise them: `INTERVAL '1 month' + INTERVAL '2 days'` is `1 month 2 days`, and
/// subtraction can leave a negative field (`1 month - 4 days` is `1 month -4 days`).
fn interval_add(
  left : Interval,
  right : Interval,
) -> Interval raise EngineError {
  {
    months: interval_int32_field_sum(left.months, right.months, "month"),
    days: interval_int32_field_sum(left.days, right.days, "day"),
    micros: interval_int64_field_sum(left.micros, right.micros, "microsecond"),
  }
}

///|
/// Fieldwise interval subtraction; see `interval_add` for the no-renormalisation rule.
fn interval_subtract(
  left : Interval,
  right : Interval,
) -> Interval raise EngineError {
  interval_add(left, interval_negate(right))
}

///|
/// Negate every interval field, refusing when a field cannot be negated (INT64_MIN micros).
fn interval_negate(value : Interval) -> Interval raise EngineError {
  {
    months: interval_negate_field(value.months.to_int64()),
    days: interval_negate_field(value.days.to_int64()),
    micros: interval_negate_micros(value.micros),
  }
}

///|
/// Negate one Int32-stored field, refusing when the result does not fit.
fn interval_negate_field(value : Int64) -> Int32 raise EngineError {
  match interval_checked_neg(value) {
    Some(negated) =>
      if negated < -2147483648L || negated > 2147483647L {
        raise EngineError::Conversion(
          message="Out of Range Error: interval field is out of range after negation",
        )
      } else {
        negated.to_int()
      }
    None =>
      raise EngineError::Conversion(
        message="Out of Range Error: Overflow in negation of INT64",
      )
  }
}

///|
/// Negate the microsecond field; INT64_MIN has no positive counterpart, so it is refused.
fn interval_negate_micros(value : Int64) -> Int64 raise EngineError {
  match interval_checked_neg(value) {
    Some(negated) => negated
    None =>
      raise EngineError::Conversion(
        message="Out of Range Error: Overflow in negation of INT64",
      )
  }
}

///|
/// Add two Int32-stored interval fields, refusing on overflow.
fn interval_int32_field_sum(
  left : Int32,
  right : Int32,
  what : String,
) -> Int32 raise EngineError {
  let sum = left.to_int64() + right.to_int64()
  if sum < -2147483648L || sum > 2147483647L {
    raise EngineError::Conversion(
      message="Out of Range Error: Overflow in addition of the interval " +
        what +
        " field",
    )
  }
  sum.to_int()
}

///|
/// Add two Int64-stored interval fields, refusing on overflow.
fn interval_int64_field_sum(
  left : Int64,
  right : Int64,
  what : String,
) -> Int64 raise EngineError {
  match interval_checked_add(left, right) {
    Some(sum) => sum
    None =>
      raise EngineError::Conversion(
        message="Out of Range Error: Overflow in addition of INT64 (" +
          left.to_string() +
          " + " +
          right.to_string() +
          ")! (interval " +
          what +
          " field)",
      )
  }
}

///|
/// DuckDB's INTERVAL comparison key: a month counts as 30 days, and days plus microseconds are
/// normalised into one (days, microsecond-of-day) pair so INT64_MIN microseconds compares without
/// overflow. Measured on 2.0.1: `INTERVAL '30' DAY = INTERVAL '1' MONTH` is true,
/// `INTERVAL '1 month' < INTERVAL '31 days'` is true, and
/// `INTERVAL '1 day' - INTERVAL '1 hour' = INTERVAL '23 hours'` is true (the fields are
/// normalised for COMPARISON but not for storage).
fn compare_intervals(left : Interval, right : Interval) -> Int32 {
  let micros_per_day = 86400000000L
  let left_days = left.months.to_int64() * 30L + left.days.to_int64()
  let right_days = right.months.to_int64() * 30L + right.days.to_int64()
  let left_carry = floor_div_int64(left.micros, micros_per_day)
  let right_carry = floor_div_int64(right.micros, micros_per_day)
  let left_normalised_days = left_days + left_carry
  let right_normalised_days = right_days + right_carry
  if left_normalised_days != right_normalised_days {
    return if left_normalised_days < right_normalised_days { -1 } else { 1 }
  }
  let left_micros = left.micros - left_carry * micros_per_day
  let right_micros = right.micros - right_carry * micros_per_day
  if left_micros < right_micros {
    -1
  } else if left_micros > right_micros {
    1
  } else {
    0
  }
}

///|
/// Add (or subtract) an interval to a TIMESTAMP, in DuckDB's field order: months step the
/// calendar with the day CLAMPED to the target month's length (`2024-01-31 + 1 month` is
/// `2024-02-29`, measured on 2.0.1), then days, then microseconds.
fn interval_add_to_timestamp(
  timestamp : Int64,
  value : Interval,
  sign : Int64,
) -> Int64 raise EngineError {
  let micros_per_day = 86400000000L
  let months = interval_signed_field(value.months.to_int64(), sign, "month")
  let days = interval_signed_field(value.days.to_int64(), sign, "day")
  let micros = interval_signed_field(value.micros, sign, "microsecond")
  let mut result = timestamp
  if months != 0L {
    let whole_days = floor_div_int64(result, micros_per_day)
    let time_of_day = result - whole_days * micros_per_day
    let (year, month, day) = civil_from_days(whole_days)
    let total_months = year.to_int64() * 12L + (month - 1).to_int64() + months
    let new_year = floor_div_int64(total_months, 12L)
    let new_month = (total_months - new_year * 12L).to_int() + 1
    if new_year < -2147483648L || new_year > 2147483647L {
      raise EngineError::Conversion(
        message="Out of Range Error: timestamp year is out of range",
      )
    }
    let limit = days_in_month(new_year.to_int(), new_month)
    let clamped_day = if day > limit { limit } else { day }
    let stepped_days = days_from_civil(
      new_year.to_int(),
      new_month,
      clamped_day,
    )
    let stepped_micros = match
      interval_checked_mul(stepped_days, micros_per_day) {
      Some(total) => total
      None =>
        raise EngineError::Conversion(
          message="Out of Range Error: timestamp is out of range",
        )
    }
    result = interval_int64_field_sum(stepped_micros, time_of_day, "timestamp")
  }
  if days != 0L {
    let day_micros = match interval_checked_mul(days, micros_per_day) {
      Some(total) => total
      None =>
        raise EngineError::Conversion(
          message="Out of Range Error: timestamp is out of range",
        )
    }
    result = interval_int64_field_sum(result, day_micros, "timestamp")
  }
  result = interval_int64_field_sum(result, micros, "timestamp")
  result
}

///|
/// Add (or subtract) an interval to a TIME, in microseconds since midnight.
///
/// DuckDB uses the interval's TIME part only, ignoring its months and days (measured:
/// `TIME '12:00:00' - INTERVAL '1 day'` is `12:00:00`), and wraps modulo one day
/// (`TIME '00:30:00' - INTERVAL '1 hour'` is `23:30:00`).
fn interval_add_to_time(
  time_micros : Int64,
  value : Interval,
  sign : Int64,
) -> Int64 raise EngineError {
  let micros_per_day = 86400000000L
  let delta = interval_signed_field(value.micros, sign, "microsecond")
  let mut result = (time_micros + delta) % micros_per_day
  if result < 0L {
    result = result + micros_per_day
  }
  result
}

///|
/// DuckDB's `normalized_interval`: carry microseconds into days, then days into 30-day months.
///
/// Measured on 2.0.1: `INTERVAL '1 day 25 hours'` is `2 days 01:00:00`, and
/// `INTERVAL '2147483647 days'` is `5965232 years 4 months 7 days` (the day field itself becomes
/// months). When the carried month count does not fit the 32-bit field, DuckDB SATURATES all
/// three fields at the sign's storage limit instead of wrapping -- the corpus pins both extremes:
/// `-2147483648 months -2147483648 days -9223372036854775807 microseconds` becomes
/// `-178956970 years -8 months -2147483648 days -2562047788:00:54.775808`.
fn interval_normalized(value : Interval) -> Interval {
  let micros_per_day = 86400000000L
  let carry_days = floor_div_int64(value.micros, micros_per_day)
  let micros = value.micros - carry_days * micros_per_day
  let days = value.days.to_int64() + carry_days
  let carry_months = floor_div_int64(days, 30L)
  let normalised_days = days - carry_months * 30L
  let months = value.months.to_int64() + carry_months
  if months > 2147483647L {
    return Interval::{
      months: 2147483647,
      days: 2147483647,
      micros: 9223372036854775807L,
    }
  }
  if months < -2147483648L {
    return Interval::{
      months: -2147483648,
      days: -2147483648,
      micros: -9223372036854775808L,
    }
  }
  { months: months.to_int(), days: normalised_days.to_int(), micros, }
}

///|
/// The internal call the parser emits for `INTERVAL (expr) unit`.
///
/// The name starts with NUL, which no SQL identifier can contain, so a user-written call can
/// never reach it: the ONLY way to bind this function is the parser's desugaring. DuckDB has
/// real `to_years`/`to_months`/... functions behind the same transform, but exposing those
/// would be wrong here: their parameter is DOUBLE, so `to_hours(DECIMAL)` is a binder error in
/// DuckDB while `INTERVAL (DECIMAL) HOUR` is accepted, and one function cannot be both.
fn interval_amount_call() -> String {
  "\u{0}interval_amount"
}

///|
/// The unit of an INTERVAL built from a COMPUTED amount: `INTERVAL (expr) unit`.
///
/// A separate type from `IntervalUnit` because the two forms do not follow the same rules. The
/// LITERAL form rounds a fraction into the next smaller field (`INTERVAL '1.9 year'` is 1 year
/// 11 months); the computed form TRUNCATES the amount before multiplying (`INTERVAL (1.9) YEAR`
/// is exactly 12 months) and rounds only the microsecond field. One enum for both would invite
/// one rule to quietly stand in for the other.
priv enum IntervalAmountUnit {
  AmountYear
  AmountQuarter
  AmountMonth
  AmountDecade
  AmountCentury
  AmountMillennium
  AmountWeek
  AmountDay
  AmountHour
  AmountMinute
  AmountSecond
  AmountMillisecond
  AmountMicrosecond
}

///|
/// The amount unit of a written unit word, or `None` for a word the computed form does not take.
///
/// Measured on 2.0.1: the computed form accepts the FULL unit names only (`year`/`years`,
/// `quarter`, `month`, `decade`, `century`/`centuries`, `millennium`/`millennia`, `week`, `day`,
/// `hour`, `minute`, `second`, `millisecond`, `microsecond`, each with its plural). The short
/// aliases the LITERAL form accepts (`y`, `mon`, `w`, `h`, `min`, `s`, `ms`, `us`) are parser
/// errors in `INTERVAL (expr) unit`, so they are absent here.
fn interval_amount_unit_of(word : String) -> IntervalAmountUnit? {
  match word {
    "year" | "years" => Some(AmountYear)
    "quarter" | "quarters" => Some(AmountQuarter)
    "month" | "months" => Some(AmountMonth)
    "decade" | "decades" => Some(AmountDecade)
    "century" | "centuries" => Some(AmountCentury)
    "millennium" | "millennia" => Some(AmountMillennium)
    "week" | "weeks" => Some(AmountWeek)
    "day" | "days" => Some(AmountDay)
    "hour" | "hours" => Some(AmountHour)
    "minute" | "minutes" => Some(AmountMinute)
    "second" | "seconds" => Some(AmountSecond)
    "millisecond" | "milliseconds" => Some(AmountMillisecond)
    "microsecond" | "microseconds" => Some(AmountMicrosecond)
    _ => None
  }
}

///|
/// The unit name DuckDB uses in its out-of-range message for this unit.
fn interval_amount_unit_text(unit : IntervalAmountUnit) -> String {
  match unit {
    AmountYear => "years"
    AmountQuarter => "quarters"
    AmountMonth => "months"
    AmountDecade => "decades"
    AmountCentury => "centuries"
    AmountMillennium => "millennia"
    AmountWeek => "weeks"
    AmountDay => "days"
    AmountHour => "hours"
    AmountMinute => "minutes"
    AmountSecond => "seconds"
    AmountMillisecond => "milliseconds"
    AmountMicrosecond => "microseconds"
  }
}

///|
/// A DOUBLE as error-message text, in the engine's own DuckDB rendering.
fn interval_amount_double_text(value : Double) -> String {
  Scalar::Double(value).to_duckdb_string()
}

///|
/// The amount truncated toward zero, as an Int32, refusing exactly the values DuckDB refuses.
///
/// DuckDB checks the TRUNCATED amount against the destination field: `INTERVAL (2147483647.9)
/// MONTH` is 2147483647 months and `INTERVAL (2147483648) MONTH` is the DOUBLE-to-INT32
/// conversion error (both measured on 2.0.1).
fn interval_amount_truncated_int32(amount : Double) -> Int32 raise EngineError {
  let truncated = if amount >= 0.0 { amount.floor() } else { amount.ceil() }
  if truncated < -2147483648.0 || truncated > 2147483647.0 {
    raise EngineError::Conversion(
      message="Type DOUBLE with value " +
        interval_amount_double_text(amount) +
        " can't be cast because the value is out of range for the destination type INT32",
    )
  }
  truncated.to_int()
}

///|
/// The amount truncated toward zero, as an Int64, refusing exactly the values DuckDB refuses.
fn interval_amount_truncated_int64(amount : Double) -> Int64 raise EngineError {
  let truncated = if amount >= 0.0 { amount.floor() } else { amount.ceil() }
  if truncated >= 9223372036854775808.0 || truncated < -9223372036854775808.0 {
    raise EngineError::Conversion(
      message="Type DOUBLE with value " +
        interval_amount_double_text(amount) +
        " can't be cast because the value is out of range for the destination type INT64",
    )
  }
  truncated.to_int64()
}

///|
/// The nearest integer to `value`, with an exact half going to the EVEN neighbour.
///
/// DuckDB converts the microsecond field of to_seconds/to_milliseconds with a half-to-even
/// rounding, which is observable: `INTERVAL (0.0000025) SECOND` is 2 microseconds and
/// `INTERVAL (0.0000045) SECOND` is 4, while `INTERVAL (2.9999999) SECOND` is 3000000
/// (measured on 2.0.1). Truncation would answer 2999999 for the last one; half-away-from-zero
/// would answer 3 and 5 for the first two.
fn interval_round_half_even(value : Double) -> Double {
  let lower = value.floor()
  let fraction = value - lower
  if fraction > 0.5 {
    lower + 1.0
  } else if fraction < 0.5 {
    lower
  } else if (lower / 2.0).floor() == lower / 2.0 {
    // Exactly halfway: `lower` is integral, so its parity decides. An even neighbour keeps the
    // double's own value, which is what IEEE's default rounding mode does.
    lower
  } else {
    lower + 1.0
  }
}

///|
/// One field multiplied by a positive factor, refusing instead of wrapping.
fn interval_amount_field(
  value : Int64,
  factor : Int64,
  unit : IntervalAmountUnit,
) -> Int64 raise EngineError {
  match interval_checked_mul(value, factor) {
    Some(product) => product
    None =>
      raise EngineError::InvalidInput(
        message="Interval value " +
          value.to_string() +
          " " +
          interval_amount_unit_text(unit) +
          " out of range",
      )
  }
}

///|
/// An INTERVAL from a computed amount in a month-folded unit (year, quarter, month, decade,
/// century, millennium).
fn interval_from_month_amount(
  amount : Double,
  factor : Int64,
  unit : IntervalAmountUnit,
) -> Interval raise EngineError {
  let truncated = interval_amount_truncated_int32(amount).to_int64()
  let months = interval_amount_field(truncated, factor, unit)
  if months < -2147483648L || months > 2147483647L {
    raise EngineError::InvalidInput(
      message="Interval value " +
        truncated.to_string() +
        " " +
        interval_amount_unit_text(unit) +
        " out of range",
    )
  }
  { months: months.to_int(), days: 0, micros: 0L, }
}

///|
/// An INTERVAL from a computed amount in a day-folded unit (week, day).
fn interval_from_day_amount(
  amount : Double,
  factor : Int64,
  unit : IntervalAmountUnit,
) -> Interval raise EngineError {
  let truncated = interval_amount_truncated_int32(amount).to_int64()
  let days = interval_amount_field(truncated, factor, unit)
  if days < -2147483648L || days > 2147483647L {
    raise EngineError::InvalidInput(
      message="Interval value " +
        truncated.to_string() +
        " " +
        interval_amount_unit_text(unit) +
        " out of range",
    )
  }
  { months: 0, days: days.to_int(), micros: 0L, }
}

///|
/// An INTERVAL from a computed amount in hour or minute: the amount is truncated to whole units
/// and the microsecond field is the exact product, so no double rounding can move it.
fn interval_from_micro_amount(
  amount : Double,
  factor : Int64,
  unit : IntervalAmountUnit,
) -> Interval raise EngineError {
  let truncated = interval_amount_truncated_int64(amount)
  let micros = interval_amount_field(truncated, factor, unit)
  { months: 0, days: 0, micros, }
}

///|
/// An INTERVAL from a computed amount whose microsecond field keeps the fraction (second,
/// millisecond): the scaled value is rounded half to even and must fit the Int64 field.
fn interval_from_scaled_amount(
  amount : Double,
  factor : Int64,
  unit : IntervalAmountUnit,
) -> Interval raise EngineError {
  let scaled = interval_round_half_even(amount * factor.to_double())
  if scaled >= 9223372036854775808.0 || scaled < -9223372036854775808.0 {
    raise EngineError::InvalidInput(
      message="Interval value " +
        interval_amount_double_text(amount) +
        " " +
        interval_amount_unit_text(unit) +
        " out of range",
    )
  }
  { months: 0, days: 0, micros: scaled.to_int64(), }
}

///|
/// `INTERVAL (amount) unit`, with DuckDB 2.0.1's field-carrying rules.
///
/// Measured on the oracle, in the order the rules apply:
///
/// - the amount is a DOUBLE; a DECIMAL or VARCHAR amount takes the ordinary cast to one;
/// - a month/day unit TRUNCATES it toward zero first, then multiplies: `(1.9) YEAR` is 12
///   months, `(1.9) HOUR` is 1 hour, `(2.5) DAY` is 2 days;
/// - second and millisecond multiply FIRST and round the microsecond field half to even:
///   `(1.9) SECOND` is 1900000, `(0.1234567) SECOND` is 123457;
/// - microsecond truncates the amount directly: `(1.5) MICROSECOND` is 1;
/// - the month and day fields are INT32 and the microsecond field is INT64. A truncated amount
///   that does not fit is the DOUBLE conversion error; a product that does not fit is DuckDB's
///   "Interval value N <unit> out of range" rejection. Both keep a wrong value from being
///   answered.
fn interval_from_amount(
  amount : Double,
  unit : IntervalAmountUnit,
) -> Interval raise EngineError {
  match unit {
    AmountYear => interval_from_month_amount(amount, 12L, unit)
    AmountQuarter => interval_from_month_amount(amount, 3L, unit)
    AmountMonth => interval_from_month_amount(amount, 1L, unit)
    AmountDecade => interval_from_month_amount(amount, 120L, unit)
    AmountCentury => interval_from_month_amount(amount, 1200L, unit)
    AmountMillennium => interval_from_month_amount(amount, 12000L, unit)
    AmountWeek => interval_from_day_amount(amount, 7L, unit)
    AmountDay => interval_from_day_amount(amount, 1L, unit)
    AmountHour => interval_from_micro_amount(amount, 3600000000L, unit)
    AmountMinute => interval_from_micro_amount(amount, 60000000L, unit)
    AmountSecond => interval_from_scaled_amount(amount, 1000000L, unit)
    AmountMillisecond => interval_from_scaled_amount(amount, 1000L, unit)
    AmountMicrosecond => {
      let micros = interval_amount_truncated_int64(amount)
      { months: 0, days: 0, micros, }
    }
  }
}

///|
/// The integer multiplier of interval * integer, as an Int64, refusing a value outside INT32.
///
/// DuckDB's overload takes INT32 and casts the argument to it, so a BIGINT multiplier beyond the
/// 32-bit range is that conversion error (measured on 2.0.1: INTERVAL 1 MICROSECOND *
/// 9223372036854775807 is "Type INT64 with value ... cannot be cast ... INT32"), never a wrap.
fn interval_multiplier(value : Scalar) -> Int64 raise EngineError {
  let exact = match value {
    Int(v) => @big.BigInt::from_int64(v)
    HugeInt(v) => v
    UHugeInt(v) => v
    _ =>
      raise EngineError::Internal(
        message="interval multiplication received a non-integer multiplier",
      )
  }
  let fits = match interval_bigint_to_int64(exact) {
    Some(v) => v >= -2147483648L && v <= 2147483647L
    None => false
  }
  if !fits {
    raise EngineError::InvalidInput(
      message="Type BIGINT with value " +
        exact.to_string() +
        " cannot be cast because the value is out of range for the destination type INT32",
    )
  }
  interval_bigint_to_int64(exact).unwrap()
}

///|
/// interval * integer: each of the three fields is multiplied INDEPENDENTLY.
///
/// Measured on 2.0.1: INTERVAL '1 day 12:00:00' * 2 is 2 days 48:00:00 (the microseconds
/// field doubles and does not carry into days), INTERVAL 1 MONTH * 13 is 13 months, and
/// INTERVAL 1 DAY * 2147483647 is the largest day field. A product that does not fit its
/// field is DuckDB's "Interval value ... out of range" rejection, so a wrap can never be
/// answered.
fn interval_multiply(
  value : Interval,
  multiplier : Int64,
) -> Interval raise EngineError {
  let months = match interval_checked_mul(value.months.to_int64(), multiplier) {
    Some(product) => product
    None =>
      raise EngineError::InvalidInput(
        message="Interval value " +
          value.months.to_string() +
          " months out of range",
      )
  }
  let days = match interval_checked_mul(value.days.to_int64(), multiplier) {
    Some(product) => product
    None =>
      raise EngineError::InvalidInput(
        message="Interval value " +
          value.days.to_string() +
          " days out of range",
      )
  }
  let micros = match interval_checked_mul(value.micros, multiplier) {
    Some(product) => product
    None =>
      raise EngineError::InvalidInput(
        message="Interval value " +
          value.micros.to_string() +
          " microseconds out of range",
      )
  }
  if months < -2147483648L || months > 2147483647L {
    raise EngineError::InvalidInput(
      message="Interval value " + months.to_string() + " months out of range",
    )
  }
  if days < -2147483648L || days > 2147483647L {
    raise EngineError::InvalidInput(
      message="Interval value " + days.to_string() + " days out of range",
    )
  }
  { months: months.to_int(), days: days.to_int(), micros, }
}

///|
/// One TSROUND step: round `value` to a whole microsecond, an exact half going to the even
/// neighbour.
///
/// PostgreSQL's `interval_mul` (which DuckDB copies) rounds the carried seconds to the
/// microsecond before adding them to the microsecond field, and that rounding is observable:
/// `INTERVAL '1 month' / 7` is 4 days 06:51:25.6896, not the mathematically exact
/// 06:51:25.714285.
fn interval_timestamp_round(value : Double) -> Double {
  interval_round_half_even(value * 1000000.0) / 1000000.0
}

///|
/// The whole-number part of a fractional interval field, truncated toward zero (C++'s
/// `static_cast<int32_t>`), refusing a value that does not fit the field.
///
/// DuckDB raises "Overflow in INTERVAL division" for the `/` call site instead of wrapping the
/// field, which is why a value outside INT32 is an error here.
fn interval_fractional_field(value : Double) -> Int64 raise EngineError {
  if !(value >= -2147483648.0 && value <= 2147483647.0) {
    raise EngineError::InvalidInput(message="Overflow in INTERVAL division")
  }
  if value >= 0.0 {
    value.floor().to_int64()
  } else {
    value.ceil().to_int64()
  }
}

///|
/// The PostgreSQL `interval_mul` cascade DuckDB runs for `INTERVAL / DOUBLE`, given the
/// reciprocal factor.
///
/// A fractional month cascades into days at DuckDB's 30-day month, a fractional day cascades
/// into microseconds at 86400 seconds, and each cascade is TSROUNDed to the microsecond. The
/// resulting fields do NOT carry back up: `INTERVAL '1 month' / 2` is 15 days only because the
/// fraction of a month was carried DOWN, and the month field is exact. This is a different
/// computation from `AVG` over intervals, which divides each field as an integer.
fn interval_fractional_multiply(
  left : Interval,
  right : Double,
) -> Interval raise EngineError {
  let months_product = left.months.to_double() * right
  let months = interval_fractional_field(months_product)
  let days_product = left.days.to_double() * right
  let days = interval_fractional_field(days_product)
  // Fractional months become days, rounded to the microsecond first so the leftover seconds are
  // the value PostgreSQL would carry (`month_remainder - day_remainder` is exact there).
  let month_remainder = interval_timestamp_round(
    (months_product - months.to_double()) * 30.0,
  )
  let day_remainder = if month_remainder >= 0.0 {
    month_remainder.floor().to_int64()
  } else {
    month_remainder.ceil().to_int64()
  }
  let mut seconds_remainder = interval_timestamp_round(
    (
      days_product -
      days.to_double() +
      month_remainder -
      day_remainder.to_double()
    ) *
    86400.0,
  )
  let mut days_total = days
  // A cascade can produce a whole extra day (or more); PostgreSQL folds it into the day field
  // before the microsecond field is computed.
  if seconds_remainder.abs() >= 86400.0 {
    let whole_days = if seconds_remainder >= 0.0 {
      (seconds_remainder / 86400.0).floor()
    } else {
      (seconds_remainder / 86400.0).ceil()
    }
    seconds_remainder = seconds_remainder - whole_days * 86400.0
    days_total = days_total + whole_days.to_int64()
  }
  days_total = days_total + day_remainder
  if days_total < -2147483648L || days_total > 2147483647L {
    raise EngineError::InvalidInput(message="Overflow in INTERVAL division")
  }
  let micros = interval_timestamp_round(
    left.micros.to_double() * right + seconds_remainder * 1000000.0,
  )
  // DuckDB's `TryCast<double, int64_t>` rejects a non-finite value and anything outside
  // [-2^63, 2^63); the field is INT64, so a value that does not fit is an overflow instead of a
  // wrap.
  if !(micros >= -9223372036854775808.0 && micros < 9223372036854775808.0) {
    raise EngineError::InvalidInput(message="Overflow in INTERVAL division")
  }
  {
    months: months.to_int(),
    days: days_total.to_int(),
    micros: micros.to_int64(),
  }
}

///|
/// INTERVAL / DOUBLE, measured on 2.0.1.
///
/// DuckDB implements the division as `interval * (1 / divisor)` through the PostgreSQL
/// `interval_mul` cascade, so the reciprocal is what is observable: `INTERVAL '1 day' / 2` is
/// 12:00:00, `INTERVAL '1 month' / 2` is 15 days and `INTERVAL '1 month' / 7` is
/// 4 days 06:51:25.6896. A zero divisor never reaches this function: the evaluator answers
/// DuckDB's division-by-zero rule first (an error, or NULL under
/// `error_on_division_by_zero=false`).
fn interval_divide(
  value : Interval,
  divisor : Double,
) -> Interval raise EngineError {
  interval_fractional_multiply(value, 1.0 / divisor)
}

///|
/// The DOUBLE divisor of `INTERVAL / <numeric>`, i.e. DuckDB's implicit cast of the right operand
/// to DOUBLE.
///
/// The result-type rule admits only numeric types (plus the untyped NULL, which never reaches
/// here), so a non-numeric value is a binder/evaluator disagreement and an internal bug.
fn interval_division_divisor_value(value : Scalar) -> Double raise EngineError {
  match value {
    Int(v) => v.to_double()
    HugeInt(v) => v.to_double()
    UHugeInt(v) => v.to_double()
    Bignum(v) => v.to_double()
    Float(v) => Float::to_double(v)
    Double(v) => v
    Decimal(unscaled, scale) =>
      unscaled.to_double() / pow10_decimal(scale).to_double()
    _ =>
      raise EngineError::Internal(
        message="interval division received a non-numeric divisor",
      )
  }
}
