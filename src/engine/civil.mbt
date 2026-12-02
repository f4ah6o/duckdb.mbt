///|
/// Calendar arithmetic for DATE and TIMESTAMP.
///
/// The engine stores a DATE as a day count since 1970-01-01 and a TIMESTAMP as a microsecond
/// count, but `canonical_string` used to print those integers directly -- a date rendered as
/// `8035` instead of `1992-01-01`. These are Howard Hinnant's civil algorithms, which are exact
/// for every day since the epoch and for days before it.

///|
/// Days since 1970-01-01 for a proleptic Gregorian date.
pub fn days_from_civil(year : Int32, month : Int32, day : Int32) -> Int64 {
  let y = if month <= 2 { year - 1 } else { year }
  let shifted = if y >= 0 { y } else { y - 399 }
  let era = shifted / 400
  let yoe = y - era * 400
  let mp = if month > 2 { month - 3 } else { month + 9 }
  let doy = (153 * mp + 2) / 5 + day - 1
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy
  (era * 146097 + doe - 719468).to_int64()
}

///|
/// The proleptic Gregorian (year, month, day) for a day count since 1970-01-01.
pub fn civil_from_days(days : Int64) -> (Int32, Int32, Int32) {
  let z = days.to_int() + 719468
  let shifted = if z >= 0 { z } else { z - 146096 }
  let era = shifted / 146097
  let doe = z - era * 146097
  let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365
  let y = yoe + era * 400
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100)
  let mp = (5 * doy + 2) / 153
  let d = doy - (153 * mp + 2) / 5 + 1
  let m = if mp < 10 { mp + 3 } else { mp - 9 }
  (if m <= 2 { y + 1 } else { y }, m, d)
}

///|
/// Zero-padded decimal with a fixed width.
fn pad(value : Int32, width : Int32) -> String {
  let text = value.to_string()
  let mut out = ""
  let mut i = text.length()
  while i < width {
    out = out + "0"
    i = i + 1
  }
  out + text
}

///|
/// `YYYY-MM-DD` for a day count.
pub fn date_string(days : Int64) -> String {
  let (year, month, day) = civil_from_days(days)
  pad(year, 4) + "-" + pad(month, 2) + "-" + pad(day, 2)
}

///|
/// `YYYY-MM-DD HH:MM:SS[.ffffff]` for a microsecond count since the epoch.
///
/// The fractional part is printed only when it is non-zero, with trailing zeros trimmed, which
/// is exactly how DuckDB renders a TIMESTAMP: `...:37.999`, `...:37.3`, `...:37.000001`, and
/// plain `...:37` when there is no fraction.
pub fn timestamp_string(micros : Int64) -> String {
  let per_day : Int64 = 86400000000L
  let mut days = micros / per_day
  let mut rem = micros % per_day
  // Truncating division rounds toward zero, so a negative remainder belongs to the previous day.
  if rem < 0L {
    rem = rem + per_day
    days = days - 1L
  }
  let seconds = (rem / 1000000L).to_int()
  let fraction = (rem % 1000000L).to_int()
  let hours = seconds / 3600
  let minutes = seconds % 3600 / 60
  let secs = seconds % 60
  let text = date_string(days) +
    " " +
    pad(hours, 2) +
    ":" +
    pad(minutes, 2) +
    ":" +
    pad(secs, 2)
  if fraction == 0 {
    text
  } else {
    text + "." + fraction_digits(fraction)
  }
}

///|
/// A microsecond fraction as up to six digits with trailing zeros removed, matching DuckDB:
/// 100000 prints as `1`, 385750 prints as `38575`, and 1 prints as `000001`.
fn fraction_digits(fraction : Int32) -> String {
  let padded = pad(fraction, 6)
  let mut stop = padded.length()
  while stop > 1 && padded[stop - 1] == '0' {
    stop = stop - 1
  }
  padded[:stop].to_owned()
}

///|
/// Parse `DATE 'YYYY-MM-DD'` text into a day count. Malformed text is a parse error, never a
/// silently wrong date.
pub fn parse_date_literal(text : String) -> Int32? {
  if text.length() != 10 || text[4] != '-' || text[7] != '-' {
    return None
  }
  let year = literal_field(text, 0, 4)
  let month = literal_field(text, 5, 7)
  let day = literal_field(text, 8, 10)
  match (year, month, day) {
    (Some(y), Some(m), Some(d)) =>
      if m < 1 || m > 12 || d < 1 || d > 31 {
        None
      } else {
        Some(days_from_civil(y, m, d).to_int())
      }
    _ => None
  }
}

///|
/// Parse `TIMESTAMP 'YYYY-MM-DD HH:MM:SS[.ffffff]'` text into microseconds.
///
/// A date-only timestamp is midnight and the hour may be written with one digit, both of which
/// DuckDB accepts. The fraction is optional and carries one to six digits, DuckDB's microsecond
/// resolution. Seven or more digits is refused rather than truncated: a silently rounded value
/// would disagree with the recorded answer for a reason the caller cannot see.
pub fn parse_timestamp_literal(text : String) -> Int64? {
  let length = text.length()
  // A date-only timestamp is midnight.
  if length == 10 {
    return match parse_date_literal(text) {
      Some(days) => Some(days.to_int64() * 86400000000L)
      None => None
    }
  }
  if length < 18 || text[10] != ' ' {
    return None
  }
  match parse_date_literal(text[0:10].to_owned()) {
    Some(days) =>
      match parse_time_of_day(text, 11) {
        Some(within_day) => Some(days.to_int64() * 86400000000L + within_day)
        None => None
      }
    None => None
  }
}

///|
/// Parse the `H[H]:MM:SS[.ffffff]` time of day at `start` into microseconds since midnight.
///
/// The hour may be one or two digits because DuckDB accepts `9:00:00`; the minute and second are
/// always two. A fractional part must have one to six digits -- no empty fraction after the dot,
/// and nothing finer than a microsecond.
fn parse_time_of_day(text : String, start : Int32) -> Int64? {
  let length = text.length()
  let hour_stop = if start + 1 < length && text[start + 1] == ':' {
    start + 1
  } else if start + 2 < length && text[start + 2] == ':' {
    start + 2
  } else {
    return None
  }
  let minute_start = hour_stop + 1
  let second_start = minute_start + 3
  if second_start + 2 > length || text[minute_start + 2] != ':' {
    return None
  }
  // The fraction, when present, is the only thing allowed after the seconds.
  let fraction_start = second_start + 2
  let mut fraction = 0L
  if fraction_start < length {
    if text[fraction_start] != '.' {
      return None
    }
    let digits = length - fraction_start - 1
    if digits < 1 || digits > 6 {
      return None
    }
    let mut i = fraction_start + 1
    while i < length {
      if !is_timestamp_digit(text[i]) {
        return None
      }
      i = i + 1
    }
    let value = match literal_field(text, fraction_start + 1, length) {
      Some(parsed) => parsed
      None => return None
    }
    let mut scale : Int64 = 1L
    let mut filled = digits
    while filled < 6 {
      scale = scale * 10L
      filled = filled + 1
    }
    fraction = value.to_int64() * scale
  }
  match
    (
      literal_field(text, start, hour_stop),
      literal_field(text, minute_start, minute_start + 2),
      literal_field(text, second_start, second_start + 2),
    ) {
    (Some(h), Some(mi), Some(se)) =>
      if h > 23 || mi > 59 || se > 59 {
        None
      } else {
        Some((h * 3600 + mi * 60 + se).to_int64() * 1000000L + fraction)
      }
    _ => None
  }
}

///|
/// Whether a UTF-16 unit from the text is an ASCII decimal digit.
fn is_timestamp_digit(c : UInt16) -> Bool {
  c >= '0' && c <= '9'
}

///|
fn literal_field(text : String, start : Int32, stop : Int32) -> Int32? {
  try_parse_int64(text[start:stop].to_owned()).map(fn(v) { v.to_int() })
}
