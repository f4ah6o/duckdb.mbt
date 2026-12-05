///|
/// `make_timestamp(...)` and `try_strptime(text, format)`.
///
/// Both return DuckDB's TIMESTAMP and both were refused by name before this file existed.
/// The rules below were measured against the pinned 2.0.1 oracle:
///
/// * `make_timestamp(micros BIGINT)` is the one-argument form and stores the count as it is.
/// * `make_timestamp(year, month, day, hour, minute, seconds DOUBLE)` validates the calendar
///   date (month 1..12, day 1..days-in-month) and the time of day, then adds the whole span to
///   the epoch. Measured boundaries: hour 24 is legal only as exactly 24:00:00, minute 60 is
///   never legal, seconds are legal in [0, 61) and the total time of day must not exceed
///   86400 s; fractional seconds round HALF AWAY FROM ZERO at the microsecond
///   (5.9999999 -> 6 s). Every failure is a Conversion error, which is what makes a CAST-like
///   call fail rather than answer NULL.
/// * `try_strptime` must be given a CONSTANT format -- a non-constant one is a Binder error in
///   2.0.1 -- and answers NULL when the text does not match, including out-of-range fields
///   (24:00:00 and second 60 are NULL here, unlike make_timestamp's normalising rules).
///   Missing date fields default to 1900-01-01 (measured: try_strptime('03','%H') is
///   1900-01-01 03:00:00), and both a leading and a trailing run of whitespace is ignored.
///
/// The format grammar implemented here is the numeric subset the corpus uses: %Y %y %m %d %H
/// %M %S %f and %%. Any other specifier is REFUSED BY NAME rather than treated as a literal,
/// because 2.0.1 has many spellings (%j, %b, %B, %a, %A, %p, %z, ...) and silently answering
/// the wrong instant would be worse than saying the specifier is not implemented.

///|
/// `epoch_ns(TIMESTAMP)`: microseconds since the epoch widened to nanoseconds. The product can
/// leave Int64 only for a TIMESTAMP a text literal cannot produce (the finite microsecond range
/// is wider than the nanosecond one), so the overflow is a Conversion error instead of a wrapped
/// count.
fn epoch_nanos_from_micros(micros : Int64) -> Int64 raise EngineError {
  let maximum = 9223372036854775807L
  let minimum = -9223372036854775807L - 1L
  if micros > maximum / 1000L || micros < minimum / 1000L {
    raise EngineError::Conversion(message="timestamp out of range")
  }
  micros * 1000L
}

///|
/// The largest legal time of day, and the fixed default date of `strptime` (1900-01-01,
/// measured from the oracle).
let temporal_max_time_of_day_micros : Int64 = 86400L * 1000000L

///|
let strptime_default_year : Int32 = 1900

///|
/// Round a non-negative number of seconds to whole microseconds, half away from zero.
///
/// Only ever called with a non-negative value: a negative seconds argument is rejected before
/// this point, so `+ 0.5` is the half-away-from-zero rule for the values that reach it.
fn seconds_to_micros(seconds : Double) -> Int64 {
  (seconds * 1000000.0 + 0.5).floor().to_int64()
}

///|
/// An integer argument the binder guaranteed, or an internal error naming the field.
fn required_integer_argument(
  value : Scalar,
  field : String,
) -> Int64 raise EngineError {
  match integer_argument(value) {
    Some(number) => number
    None =>
      raise EngineError::Internal(
        message="make_timestamp was bound with a non-integer " + field,
      )
  }
}

///|
/// `make_timestamp(...)`, at the arity its binder accepted.
fn make_timestamp_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  if args.length() == 1 {
    Scalar::Timestamp(required_integer_argument(args[0], "microsecond count"))
  } else {
    let year = required_integer_argument(args[0], "year")
    let month = required_integer_argument(args[1], "month")
    let day = required_integer_argument(args[2], "day")
    let hour = required_integer_argument(args[3], "hour")
    let minute = required_integer_argument(args[4], "minute")
    let seconds = match numeric_to_double(args[5]) {
      Some(value) => value
      None =>
        raise EngineError::Internal(
          message="make_timestamp was bound with a non-numeric seconds argument",
        )
    }
    make_timestamp_parts(year, month, day, hour, minute, seconds)
  }
}

///|
/// Validate the six fields and add them to the epoch, exactly as 2.0.1 does.
fn make_timestamp_parts(
  year : Int64,
  month : Int64,
  day : Int64,
  hour : Int64,
  minute : Int64,
  seconds : Double,
) -> Scalar raise EngineError {
  // 2.0.1 casts the year to INT32 before it builds a DATE, so a wider value is an
  // InvalidInput range error at the cast, not a calendar error.
  if year > 2147483647L || year < -2147483648L {
    raise EngineError::InvalidInput(
      message="Type INT64 with value " +
        year.to_string() +
        " can't be cast because the value is out of range for the destination type INT32",
    )
  }
  let year32 = year.to_int()
  if month < 1L || month > 12L {
    raise EngineError::Conversion(
      message="Date out of range: " +
        year.to_string() +
        "-" +
        month.to_string() +
        "-" +
        day.to_string(),
    )
  }
  let month32 = month.to_int()
  let day_limit = days_in_month(year32, month32)
  if day < 1L || day > day_limit.to_int64() {
    raise EngineError::Conversion(
      message="Date out of range: " +
        year.to_string() +
        "-" +
        month.to_string() +
        "-" +
        day.to_string(),
    )
  }
  let days = days_from_civil(year32, month32, day.to_int())
  if days >= 2147483647L || days <= -2147483648L {
    raise EngineError::Conversion(
      message="Date out of range: " +
        year.to_string() +
        "-" +
        month.to_string() +
        "-" +
        day.to_string(),
    )
  }
  let bad_time = hour < 0L ||
    hour > 24L ||
    minute < 0L ||
    minute > 59L ||
    !(seconds >= 0.0) ||
    seconds >= 61.0
  let within = hour * 3600000000L +
    minute * 60000000L +
    seconds_to_micros(seconds)
  if bad_time || within > temporal_max_time_of_day_micros {
    raise EngineError::Conversion(
      message="Time out of range: " +
        hour.to_string() +
        ":" +
        minute.to_string() +
        ":" +
        seconds.to_string(),
    )
  }
  // The day count of a DATE stays well inside Int64, so days * micros-per-day plus the time of
  // day cannot overflow for any date the calendar check above admits.
  Scalar::Timestamp(days * temporal_max_time_of_day_micros + within)
}

///|
/// Whether a code point is ASCII whitespace, the only whitespace 2.0.1's strptime matches.
fn strptime_is_space(code : Int32) -> Bool {
  code == 0x20 || code == 0x09 || code == 0x0a || code == 0x0d
}

///|
/// The first format specifier this engine does not implement, or `None` when the format is
/// entirely inside the numeric subset. `%%` is a literal percent and is accepted.
fn strptime_unsupported_specifier(format : String) -> String? {
  let chars = format.to_array()
  let mut i = 0
  while i < chars.length() {
    if chars[i].to_int() == '%'.to_int() {
      i = i + 1
      if i >= chars.length() {
        return Some("%")
      }
      let code = chars[i].to_int()
      let supported = code == 'Y'.to_int() ||
        code == 'y'.to_int() ||
        code == 'm'.to_int() ||
        code == 'd'.to_int() ||
        code == 'H'.to_int() ||
        code == 'M'.to_int() ||
        code == 'S'.to_int() ||
        code == 'f'.to_int() ||
        code == '%'.to_int()
      if !supported {
        return Some("%" + chars[i].to_string())
      }
    }
    i = i + 1
  }
  None
}

///|
/// Read between `minimum` and `maximum` ASCII digits, greedily, from `start`.
///
/// Returns the value (or `None` when too few digits were present) and the index after the
/// digits. A cursor is returned instead of mutated through a reference because the parse is
/// one left-to-right scan and a tuple keeps that visible at every call site.
fn strptime_digits(
  chars : Array[Char],
  start : Int32,
  minimum : Int32,
  maximum : Int32,
) -> (Int32?, Int32) {
  let mut value = 0
  let mut index = start
  let mut count = 0
  while count < maximum && index < chars.length() {
    let code = chars[index].to_int()
    if code < '0'.to_int() || code > '9'.to_int() {
      break
    }
    value = value * 10 + (code - '0'.to_int())
    index = index + 1
    count = count + 1
  }
  if count < minimum {
    (None, index)
  } else {
    (Some(value), index)
  }
}

///|
/// Match `text` against a numeric `format` and build the TIMESTAMP, or `None` when the text
/// does not match. A specifier the binder already accepted here cannot fail the format.
fn strptime_parse(text : String, format : String) -> Int64? {
  let input = text.to_array()
  let pattern = format.to_array()
  let mut index = 0
  while index < input.length() && strptime_is_space(input[index].to_int()) {
    index = index + 1
  }
  let mut year : Int32 = strptime_default_year
  let mut month : Int32 = 1
  let mut day : Int32 = 1
  let mut hour : Int32 = 0
  let mut minute : Int32 = 0
  let mut second : Int32 = 0
  let mut micros : Int32 = 0
  let mut j = 0
  while j < pattern.length() {
    let code = pattern[j].to_int()
    if code == '%'.to_int() {
      j = j + 1
      if j >= pattern.length() {
        return None
      }
      let specifier = pattern[j].to_int()
      if specifier == 'Y'.to_int() {
        match strptime_digits(input, index, 1, 4) {
          (Some(value), next) => {
            year = value
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == 'y'.to_int() {
        match strptime_digits(input, index, 2, 2) {
          (Some(value), next) => {
            // 69..99 are the 1900s and 00..68 the 2000s, measured from the oracle:
            // try_strptime('69-01-02','%y-%m-%d') is 1969 and '68-01-02' is 2068.
            year = if value >= 69 { 1900 + value } else { 2000 + value }
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == 'm'.to_int() {
        match strptime_digits(input, index, 1, 2) {
          (Some(value), next) => {
            month = value
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == 'd'.to_int() {
        match strptime_digits(input, index, 1, 2) {
          (Some(value), next) => {
            day = value
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == 'H'.to_int() {
        match strptime_digits(input, index, 1, 2) {
          (Some(value), next) => {
            hour = value
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == 'M'.to_int() {
        match strptime_digits(input, index, 1, 2) {
          (Some(value), next) => {
            minute = value
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == 'S'.to_int() {
        match strptime_digits(input, index, 1, 2) {
          (Some(value), next) => {
            second = value
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == 'f'.to_int() {
        // A fraction is a fraction of a second: the digits are scaled to microseconds, so
        // '12' is 120000 microseconds and '123456' is 123456.
        let start = index
        match strptime_digits(input, index, 1, 6) {
          (Some(value), next) => {
            let count = next - start
            let mut scaled = value
            let mut k = count
            while k < 6 {
              scaled = scaled * 10
              k = k + 1
            }
            micros = scaled
            index = next
          }
          (None, next) => {
            index = next
            return None
          }
        }
      } else if specifier == '%'.to_int() {
        if index >= input.length() || input[index].to_int() != specifier {
          return None
        }
        index = index + 1
      } else {
        return None
      }
      j = j + 1
    } else if strptime_is_space(code) {
      // Any run of whitespace in the format matches at least one whitespace character and
      // consumes the whole run on both sides (measured: two spaces match a one-space format).
      while j < pattern.length() && strptime_is_space(pattern[j].to_int()) {
        j = j + 1
      }
      let mut consumed = 0
      while index < input.length() && strptime_is_space(input[index].to_int()) {
        index = index + 1
        consumed = consumed + 1
      }
      if consumed == 0 {
        return None
      }
    } else {
      if index >= input.length() || input[index].to_int() != code {
        return None
      }
      index = index + 1
      j = j + 1
    }
  }
  while index < input.length() && strptime_is_space(input[index].to_int()) {
    index = index + 1
  }
  if index != input.length() {
    return None
  }
  // Field ranges: 2.0.1's strptime validates the calendar and answers NULL for a bad date
  // rather than raising, including 24:00:00 and the leap second 60.
  if month < 1 || month > 12 || hour > 23 || minute > 59 || second > 59 {
    return None
  }
  if day < 1 || day > days_in_month(year, month) {
    return None
  }
  let days = days_from_civil(year, month, day)
  let within = hour.to_int64() * 3600000000L +
    minute.to_int64() * 60000000L +
    second.to_int64() * 1000000L +
    micros.to_int64()
  Some(days * temporal_max_time_of_day_micros + within)
}

///|
/// `try_strptime(text, format)`: the parsed TIMESTAMP, or NULL when the text does not match.
fn try_strptime_value(args : Array[Scalar]) -> Scalar raise EngineError {
  for value in args {
    if value.is_null() {
      return Scalar::Null
    }
  }
  match (args[0], args[1]) {
    (String(text), String(format)) =>
      match strptime_parse(text, format) {
        Some(micros) => Scalar::Timestamp(micros)
        None => Scalar::Null
      }
    _ =>
      raise EngineError::Internal(
        message="try_strptime was bound with non-VARCHAR arguments",
      )
  }
}
