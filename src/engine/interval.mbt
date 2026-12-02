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
/// - one or more `<integer> <unit>` components, where the unit is a year, month, week, day,
///   hour, minute or second and its common aliases,
/// - one optional `HH:MM[:SS]` time component, either alone or after the units,
/// - an optional trailing `ago`, which negates every field.
///
/// Fractional quantities (`1.5 days`), the SQL-standard `1-2` form, and units this engine does
/// not know are all refused rather than approximated. DuckDB 2.0.1 itself rejects `1-2` when
/// cast from a string, so accepting it here would be a deviation, not compatibility.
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
    if i < n && text[i] == '.' {
      // A fractional quantity changes which field receives the remainder; not implemented.
      return None
    }
    let number = match
      interval_try_parse_int64(text[digits_start:i].to_owned()) {
      Some(parsed) => parsed
      None => return None
    }
    if i < n && text[i] == ':' {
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
    let value = number * sign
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
    match unit {
      YearUnit => {
        let scaled = match interval_checked_mul(value, 12L) {
          Some(total) => total
          None => return None
        }
        months = match interval_checked_add(months, scaled) {
          Some(total) => total
          None => return None
        }
      }
      MonthUnit =>
        months = match interval_checked_add(months, value) {
          Some(total) => total
          None => return None
        }
      WeekUnit => {
        let scaled = match interval_checked_mul(value, 7L) {
          Some(total) => total
          None => return None
        }
        days = match interval_checked_add(days, scaled) {
          Some(total) => total
          None => return None
        }
      }
      DayUnit =>
        days = match interval_checked_add(days, value) {
          Some(total) => total
          None => return None
        }
      HourUnit => {
        let scaled = match interval_checked_mul(value, 3600000000L) {
          Some(total) => total
          None => return None
        }
        micros = match interval_checked_add(micros, scaled) {
          Some(total) => total
          None => return None
        }
      }
      MinuteUnit => {
        let scaled = match interval_checked_mul(value, 60000000L) {
          Some(total) => total
          None => return None
        }
        micros = match interval_checked_add(micros, scaled) {
          Some(total) => total
          None => return None
        }
      }
      SecondUnit => {
        let scaled = match interval_checked_mul(value, 1000000L) {
          Some(total) => total
          None => return None
        }
        micros = match interval_checked_add(micros, scaled) {
          Some(total) => total
          None => return None
        }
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
