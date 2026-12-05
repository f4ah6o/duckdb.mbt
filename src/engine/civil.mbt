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
  // The intermediate values are 64-bit on purpose. A DATE is an int32 day count, so the extreme
  // dates are plus or minus about 5.8 million years: `z` itself (days + 719468) exceeds INT32_MAX
  // for the largest ones, and `era * 146097` exceeds it for everything past year ~2.4M. Computed
  // in 32 bits, 2147483646 days wrapped and printed the nonsense date -5877641-06-21; DuckDB
  // prints 5881580-07-10 (measured on 2.0.1), which is what the 64-bit arithmetic here gives.
  let z = days + 719468L
  // Hinnant's civil_from_days: `shifted` is z shifted so a truncating division floors the era.
  let shifted = if z >= 0L { z } else { z - 146096L }
  let era = shifted / 146097L
  let doe = z - era * 146097L
  let yoe = (doe - doe / 1460L + doe / 36524L - doe / 146096L) / 365L
  let y = yoe + era * 400L
  let doy = doe - (365L * yoe + yoe / 4L - yoe / 100L)
  let mp = (5L * doy + 2L) / 153L
  let d = doy - (153L * mp + 2L) / 5L + 1L
  let m = if mp < 10L { mp + 3L } else { mp - 9L }
  let year = if m <= 2L { y + 1L } else { y }
  (year.to_int(), m.to_int(), d.to_int())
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
///
/// A year at or below zero renders as a BC year: measured on 2.0.1, DATE '0000-01-01' (the
/// astronomical year zero) prints `0001-01-01 (BC)`, and the astronomical year -1 prints
/// `0002-01-01 (BC)`, so the BC year is `1 - astronomical_year`. The BC year is zero-padded to
/// four digits like an AD year and is never given a sign.
pub fn date_string(days : Int64) -> String {
  // DuckDB's date_t sentinels are the INT32 extremes and render as the words, not as dates.
  if days == date_infinity_days.to_int64() {
    return "infinity"
  }
  if days == date_neg_infinity_days.to_int64() {
    return "-infinity"
  }
  let (year, month, day) = civil_from_days(days)
  if year <= 0 {
    pad(1 - year, 4) + "-" + pad(month, 2) + "-" + pad(day, 2) + " (BC)"
  } else {
    pad(year, 4) + "-" + pad(month, 2) + "-" + pad(day, 2)
  }
}

///|
/// `YYYY-MM-DD HH:MM:SS[.ffffff]` for a microsecond count since the epoch.
///
/// The fractional part is printed only when it is non-zero, with trailing zeros trimmed, which
/// is exactly how DuckDB renders a TIMESTAMP: `...:37.999`, `...:37.3`, `...:37.000001`, and
/// plain `...:37` when there is no fraction.
pub fn timestamp_string(micros : Int64) -> String {
  if micros == temporal_infinity {
    return "infinity"
  }
  if micros == temporal_neg_infinity {
    return "-infinity"
  }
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
///
/// `infinity` and `-infinity` (also the `inf` spelling, case-insensitively) are DATE's two
/// sentinel values, which DuckDB stores as INT32_MAX and INT32_MIN. The remainder of the text is
/// the same parser the CAST path uses, so a DATE literal and `'...'::DATE` can never disagree;
/// it also rejects a day the month does not have (`2021-02-30`), which the previous
/// four-digit-only parser accepted as March 2nd.
pub fn parse_date_literal(text : String) -> Int32? {
  let trimmed = text.trim()
  let lower = trimmed.to_lower().to_owned()
  if lower == "infinity" || lower == "inf" {
    return Some(date_infinity_days)
  }
  if lower == "-infinity" || lower == "-inf" {
    return Some(date_neg_infinity_days)
  }
  let (date_text, bc) = split_bc_suffix(trimmed)
  match parse_date_part(date_text, bc) {
    Some(days) => Some(days.to_int())
    None => None
  }
}

///|
/// Parse `TIMESTAMP 'YYYY-MM-DD HH:MM:SS[.ffffff]'` text into microseconds.
///
/// A date-only timestamp is midnight, the hour/minute/second may be written with one digit, and
/// the separator may be `T`, all of which DuckDB accepts. The text goes through the same parser
/// the CAST path uses, so a TIMESTAMP literal and `'...'::TIMESTAMP` cannot disagree; that
/// parser also truncates digits finer than a microsecond, which is what the oracle does
/// (`'...12345678'` is `...123456`).
pub fn parse_timestamp_literal(text : String) -> Int64? {
  match parse_timestamp_parts(text, 1000000L, 6) {
    Some(parts) => Some(parts.0)
    None => None
  }
}

///|
/// Whether a UTF-16 unit from the text is an ASCII decimal digit.
fn is_timestamp_digit(c : UInt16) -> Bool {
  c >= '0' && c <= '9'
}
