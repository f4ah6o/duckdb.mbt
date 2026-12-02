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
/// `YYYY-MM-DD HH:MM:SS` for a microsecond count since the epoch.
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
  let hours = seconds / 3600
  let minutes = seconds % 3600 / 60
  let secs = seconds % 60
  date_string(days) +
  " " +
  pad(hours, 2) +
  ":" +
  pad(minutes, 2) +
  ":" +
  pad(secs, 2)
}
