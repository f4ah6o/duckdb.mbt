///|
/// The engine's SESSION TIME ZONE is FIXED TO UTC.
///
/// Why fixed: the posix subset this engine targets has no time zone database, and the wasm
/// targets have neither a system clock nor a zone, so resolving `America/New_York` -- or
/// following a daylight-saving transition -- is not implemented and is not pretended. A
/// zone-aware value still needs a DISPLAY rule, though, and the alternative to a rule is a
/// plausible wrong time.
///
/// Why UTC rather than the host's zone: the pinned SQLLogicTest corpus was recorded by DuckDB,
/// whose own test runner sets its session zone to UTC, so the corpus's TIMESTAMPTZ and TIMETZ
/// expectations are written with `+00` (`test_avg.test` expects `2024-11-15 12:00:00+00` and
/// `14:44:56.193041+00`). UTC is therefore both deterministic across platforms and the zone
/// the recorded answers are graded against. The oracle this rule is verified on is DuckDB
/// 2.0.1 with `SET TimeZone='UTC'`.
///
/// `SET TimeZone` is REFUSED BY NAME rather than accepted and ignored (see the `Set` arm in
/// `database.mbt`): silently ignoring a setting that changes output is exactly the defect
/// class this project refuses.
pub let session_time_zone_name : String = "UTC"

///|
/// The UTC offset this engine's fixed session zone applies to a zone-aware DISPLAY: zero.
///
/// Parsing a TIMESTAMPTZ text with no written offset also uses this zone, exactly as DuckDB
/// does: `'2021-08-20'` becomes midnight UTC, not midnight in the host's zone.
pub let session_time_zone_offset_seconds : Int32 = 0

///|
/// The TIMESTAMP 'infinity' sentinel. DuckDB stores the largest representable value of the
/// unit and renders it `infinity`; no finite value can collide with it because the finite
/// range stops one step short (see `parse_date_part`).
let temporal_infinity : Int64 = 9223372036854775807L

///|
/// The TIMESTAMP '-infinity' sentinel, the smallest representable value of the unit.
let temporal_neg_infinity : Int64 = -9223372036854775807L - 1L

///|
/// The DATE 'infinity' sentinel, in days. DuckDB's date_t uses INT32_MAX for infinity and
/// INT32_MIN for -infinity, which is why the finite day range excludes both ends.
let date_infinity_days : Int32 = 2147483647

///|
/// The DATE '-infinity' sentinel, in days.
let date_neg_infinity_days : Int32 = -2147483647 - 1

///|
/// The `TemporalKind` a logical type stores, or `None` when it is not one of the unit-specific
/// or zone-aware temporal types.
fn temporal_kind_of_type(t : LogicalType) -> TemporalKind? {
  match t {
    TimestampS => Some(TimestampSeconds)
    TimestampMs => Some(TimestampMilliseconds)
    TimestampNs => Some(TimestampNanoseconds)
    TimestampTz => Some(TimestampTzMicros)
    TimestampTzNs => Some(TimestampTzNanos)
    Time => Some(TimeMicros)
    TimeNs => Some(TimeNanos)
    TimeTz => Some(TimeTzMicros)
    _ => None
  }
}

///|
/// Whether a logical type belongs to the temporal family this module implements.
///
/// DATE and TIMESTAMP are included: they were already stored and rendered, and this increment
/// makes their casts executable too, so every family member answers `true` here.
fn is_temporal_type(t : LogicalType) -> Bool {
  match t {
    Date
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs
    | Time
    | TimeNs
    | TimeTz => true
    _ => false
  }
}

///|
/// The comparison resolution of a temporal type: 0 for DATE, then one step per timestamp unit,
/// coarsest to finest.
///
/// Comparing two DIFFERENT temporal types is a cast to their common type in DuckDB, and for
/// this family the common type is the FINER resolution (measured on 2.0.1: comparing
/// `TIMESTAMP '2000-01-01 00:00:00'` with `TIMESTAMP_NS '...00.000000001'` keeps the
/// nanosecond, so the microsecond side is the one that widens). `None` means the type is not in
/// the comparable family this engine implements.
fn temporal_comparison_rank(t : LogicalType) -> Int32? {
  match t {
    Date => Some(0)
    TimestampS => Some(1)
    TimestampMs => Some(2)
    Timestamp => Some(3)
    TimestampNs => Some(4)
    _ => None
  }
}

///|
/// The type a DATE / TIMESTAMP / TIMESTAMP_S / TIMESTAMP_MS / TIMESTAMP_NS pair is compared AS:
/// the finer of the two.
///
/// The family is deliberately the UTC-free one. A zone-aware type (TIMESTAMPTZ, TIMETZ) or a
/// time of day (TIME) beside a DATE or a TIMESTAMP is NOT compared here: DuckDB has a rule for
/// some of those pairs and none for others (`TIME < DATE` is a Binder error there, measured on
/// 2.0.1), so the pairs this engine has not measured stay named refusals rather than guesses.
fn temporal_comparison_type(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType? {
  let left_rank = temporal_comparison_rank(left)
  let right_rank = temporal_comparison_rank(right)
  match (left_rank, right_rank) {
    (Some(a), Some(b)) => if a >= b { Some(left) } else { Some(right) }
    _ => None
  }
}

///|
/// Storage units per second for a temporal kind.
fn temporal_per_second(kind : TemporalKind) -> Int64 {
  match kind {
    TimestampSeconds => 1L
    TimestampMilliseconds => 1000L
    TimestampNanoseconds | TimestampTzNanos | TimeNanos => 1000000000L
    TimestampTzMicros | TimeMicros | TimeTzMicros => 1000000L
  }
}

///|
/// Fractional digits DuckDB prints for a temporal kind before trimming trailing zeros.
fn temporal_fraction_digits(kind : TemporalKind) -> Int32 {
  match kind {
    TimestampSeconds => 0
    TimestampMilliseconds => 3
    TimestampNanoseconds | TimestampTzNanos | TimeNanos => 9
    TimestampTzMicros | TimeMicros | TimeTzMicros => 6
  }
}

///|
/// Whether the kind is an instant (a date plus a time of day) rather than a time of day.
fn temporal_is_timestamp(kind : TemporalKind) -> Bool {
  match kind {
    TimestampSeconds
    | TimestampMilliseconds
    | TimestampNanoseconds
    | TimestampTzMicros
    | TimestampTzNanos => true
    TimeMicros | TimeNanos | TimeTzMicros => false
  }
}

///|
/// Whether the kind carries a zone and therefore renders through the session time zone.
fn temporal_is_zone_aware(kind : TemporalKind) -> Bool {
  match kind {
    TimestampTzMicros | TimestampTzNanos => true
    _ => false
  }
}

///|
/// Floor division, so a negative instant belongs to the day before the epoch rather than
/// truncating toward zero and printing a time of day from the wrong date.
fn floor_div_int64(value : Int64, divisor : Int64) -> Int64 {
  let quotient = value / divisor
  let remainder = value % divisor
  if remainder != 0L && (remainder < 0L) != (divisor < 0L) {
    quotient - 1L
  } else {
    quotient
  }
}

///|
/// Round a value to a unit, ties away from zero.
///
/// Oracle-checked against DuckDB 2.0.1: `...00.5` casts to TIMESTAMP_S as the next second and
/// `1969-12-31 23:59:59.5` (a negative epoch value) casts to `1969-12-31 23:59:59`, i.e. away
/// from zero in both directions. Truncation and ties-to-even both disagree with the oracle.
fn round_half_away(value : Int64, divisor : Int64) -> Int64 {
  let quotient = value / divisor
  let remainder = value % divisor
  let magnitude = if remainder < 0L { -remainder } else { remainder }
  if magnitude * 2L >= divisor {
    if value >= 0L {
      quotient + 1L
    } else {
      quotient - 1L
    }
  } else {
    quotient
  }
}

///|
/// A fraction as up to `digits` decimal digits with trailing zeros removed.
///
/// DuckDB prints `00:00:00.120`-style values as `00:00:00.12`, and never prints a bare dot.
fn fixed_fraction(fraction : Int64, digits : Int32) -> String {
  let mut text = fraction.to_string()
  while text.length() < digits {
    text = "0" + text
  }
  let mut stop = text.length()
  while stop > 1 && text[stop - 1] == '0' {
    stop = stop - 1
  }
  text[:stop].to_owned()
}

///|
/// `HH:MM:SS[.fraction]` for a within-day count in the kind's unit.
fn render_time_of_day(
  within : Int64,
  per_second : Int64,
  digits : Int32,
) -> String {
  let seconds = within / per_second
  let fraction = within % per_second
  let hours = (seconds / 3600L).to_int()
  let minutes = (seconds % 3600L / 60L).to_int()
  let secs = (seconds % 60L).to_int()
  let mut text = pad(hours, 2) + ":" + pad(minutes, 2) + ":" + pad(secs, 2)
  if digits > 0 && fraction != 0L {
    text = text + "." + fixed_fraction(fraction, digits)
  }
  text
}

///|
/// A UTC offset as DuckDB prints it on a TIMETZ or TIMESTAMPTZ value.
///
/// Oracle-checked against 2.0.1: `+00`, `+02`, `-05:30`, `+02:30:45` -- hours first, and a
/// minute or second field only when it is non-zero.
fn temporal_offset_string(offset : Int32) -> String {
  let negative = offset < 0
  let magnitude = if negative { -offset } else { offset }
  let hours = magnitude / 3600
  let minutes = magnitude % 3600 / 60
  let seconds = magnitude % 60
  let mut text = if negative { "-" } else { "+" }
  text = text + pad(hours, 2)
  if minutes != 0 || seconds != 0 {
    text = text + ":" + pad(minutes, 2)
  }
  if seconds != 0 {
    text = text + ":" + pad(seconds, 2)
  }
  text
}

///|
/// DuckDB's display text for one temporal value.
///
/// `value` is in the kind's own unit; `offset` is the written UTC offset in seconds and is
/// used only by TIMETZ. A zone-aware instant is rendered in the engine's fixed session zone
/// (UTC), so its suffix is the session offset.
fn temporal_display(
  kind : TemporalKind,
  value : Int64,
  offset : Int32,
) -> String {
  if temporal_is_timestamp(kind) {
    if value == temporal_infinity {
      return "infinity"
    }
    if value == temporal_neg_infinity {
      return "-infinity"
    }
    let per_second = temporal_per_second(kind)
    let per_day = per_second * 86400L
    let days = floor_div_int64(value, per_day)
    let within = value - days * per_day
    let mut text = date_string(days) +
      " " +
      render_time_of_day(within, per_second, temporal_fraction_digits(kind))
    if temporal_is_zone_aware(kind) {
      text = text + temporal_offset_string(session_time_zone_offset_seconds)
    }
    text
  } else {
    let per_second = temporal_per_second(kind)
    let mut text = render_time_of_day(
      value,
      per_second,
      temporal_fraction_digits(kind),
    )
    if kind == TimeTzMicros {
      text = text + temporal_offset_string(offset)
    }
    text
  }
}

///|
/// Convert an exact `BigInt` to `Int64`, or `None` when it is out of range.
///
/// Parsing a large year is where the multiplication days x units-per-day overflows `Int64`
/// for a value DuckDB itself refuses (TIMESTAMP_NS beyond 2262, TIMESTAMP micros beyond
/// 294247-01-10). Widening the product first makes the refusal exact instead of wrapped.
fn big_int64_checked(value : @big.BigInt) -> Int64? {
  let maximum = @big.BigInt::from_int64(9223372036854775807L)
  let minimum = @big.BigInt::from_int64(-9223372036854775807L - 1L)
  if value.compare(maximum) > 0 || value.compare(minimum) < 0 {
    None
  } else {
    Some(value.to_int64())
  }
}

///|
/// Parse a non-empty run of ASCII digits.
fn parse_temporal_digits(text : StringView) -> Int64? {
  if text.length() == 0 {
    return None
  }
  let mut i = 0
  while i < text.length() {
    if !is_timestamp_digit(text[i]) {
      return None
    }
    i = i + 1
  }
  try_parse_int64(text.to_owned())
}

///|
/// Days in a proleptic Gregorian month. Used to reject `2021-02-30`.
fn days_in_month(year : Int32, month : Int32) -> Int32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31
    4 | 6 | 9 | 11 => 30
    2 =>
      if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
        29
      } else {
        28
      }
    _ => 0
  }
}

///|
/// Days since 1970-01-01 for a `YYYY-MM-DD` text whose year has at least four digits.
///
/// A year wider than four digits is accepted because DuckDB accepts it and because the
/// corpus's TIMESTAMPTZ range test is written as `294247-01-10`; the day count is still checked
/// to fit DATE's INT32 payload, excluding both infinity sentinels.
///
/// `bc` is the ` (BC)` suffix the caller stripped: DuckDB maps the written year N to the
/// astronomical year `1 - N` (measured on 2.0.1: DATE '0001-01-01 (BC)' is the day count of
/// 0000-01-01 and DATE '0002-01-01 (BC)' of -0001-01-01).
fn parse_date_part(text : StringView, bc : Bool) -> Int64? {
  let first = match text.find("-") {
    Some(index) => index
    None => return None
  }
  if first < 4 {
    return None
  }
  let second = first + 3
  if second + 3 != text.length() || text[second] != '-' {
    return None
  }
  let written_year = match parse_temporal_digits(text[:first]) {
    Some(value) => value
    None => return None
  }
  let year = if bc { 1L - written_year } else { written_year }
  let month = match parse_temporal_digits(text[first + 1:second]) {
    Some(value) => value
    None => return None
  }
  let day = match parse_temporal_digits(text[second + 1:text.length()]) {
    Some(value) => value
    None => return None
  }
  if year > 2147483647L || year < -2147483648L || month < 1L || month > 12L {
    return None
  }
  let year32 = year.to_int()
  let month32 = month.to_int()
  let day32 = day.to_int()
  if day < 1L || day > days_in_month(year32, month32).to_int64() {
    return None
  }
  let days = days_from_civil(year32, month32, day32)
  if days >= 2147483647L || days <= -2147483648L {
    return None
  }
  Some(days)
}

///|
/// Whether the five-character DuckDB ` (BC)` date suffix starts at byte `index`, ignoring case.
///
/// Measured on 2.0.1: the space, both parentheses and the two letters are all required, so
/// `'0001-01-01(BC)'`, `'0001-01-01 BC'` and `'0001-01-01 (B.C.)'` are conversion errors.
fn bc_suffix_at(text : StringView, index : Int32) -> Bool {
  if index + 5 > text.length() {
    return false
  }
  text[index] == ' ' &&
  text[index + 1] == '(' &&
  (text[index + 2].to_int() | 0x20) == 'b'.to_int() &&
  (text[index + 3].to_int() | 0x20) == 'c'.to_int() &&
  text[index + 4] == ')'
}

///|
/// Split DuckDB's optional ` (BC)` suffix off a DATE text: `(date text, is_bc)`.
///
/// The suffix is what makes `TIMESTAMP '290309-12-22 (BC) 00:00:00'` a finite timestamp near the
/// bottom of INT64's microsecond range rather than a malformed literal: measured on 2.0.1 its
/// epoch microseconds are -9223372022400000000, i.e. day -106751991 at midnight, which is the
/// day count of -290308-12-22 in the proleptic calendar.
fn split_bc_suffix(text : StringView) -> (StringView, Bool) {
  let length = text.length()
  if length >= 5 && bc_suffix_at(text, length - 5) {
    (text[:length - 5], true)
  } else {
    (text, false)
  }
}

///|
/// Split a text view on a separator, keeping empty fields.
fn split_on(text : StringView, separator : UInt16) -> Array[StringView] {
  let parts : Array[StringView] = []
  let mut start = 0
  let mut i = 0
  while i < text.length() {
    if text[i] == separator {
      parts.push(text[start:i])
      start = i + 1
    }
    i = i + 1
  }
  parts.push(text[start:text.length()])
  parts
}

///|
/// The fractional seconds after a dot, in the kind's unit.
///
/// Digits beyond the kind's precision are DROPPED, which is what DuckDB's string parser does:
/// `'...1234567899'::TIMESTAMP_NS` is `.123456789`, not `.123456790`. `None` for an empty
/// fraction or a non-digit.
fn parse_fraction(text : StringView, digits : Int32) -> Int64? {
  if text.length() == 0 {
    return None
  }
  let mut value = 0L
  let mut taken = 0
  let mut i = 0
  while i < text.length() {
    if !is_timestamp_digit(text[i]) {
      return None
    }
    if taken < digits {
      value = value * 10L + (text[i].to_int() - '0'.to_int()).to_int64()
      taken = taken + 1
    }
    i = i + 1
  }
  while taken < digits {
    value = value * 10L
    taken = taken + 1
  }
  Some(value)
}

///|
/// `H[H]:MM[:SS[.fraction]]` into the kind's within-day unit.
///
/// DuckDB accepts one-digit hours, minutes and seconds (`1:2:3` is `01:02:03`), an omitted
/// seconds field (`14:59` is `14:59:00`), and exactly `24:00:00` as the inclusive end of a
/// TIME. `24:00:00.000001` is out of range, which is what the corpus's `TIME_NS` TRY_CAST
/// expects to become NULL.
fn parse_clock(core : StringView, per_second : Int64, digits : Int32) -> Int64? {
  let parts = split_on(core, ':')
  if parts.length() < 2 || parts.length() > 3 {
    return None
  }
  if parts[0].length() < 1 || parts[0].length() > 2 {
    return None
  }
  if parts[1].length() < 1 || parts[1].length() > 2 {
    return None
  }
  let hour = match parse_temporal_digits(parts[0]) {
    Some(value) => value
    None => return None
  }
  let minute = match parse_temporal_digits(parts[1]) {
    Some(value) => value
    None => return None
  }
  let mut second = 0L
  let mut fraction = 0L
  if parts.length() == 3 {
    match parts[2].find(".") {
      Some(index) => {
        let second_text = parts[2][:index]
        if second_text.length() < 1 || second_text.length() > 2 {
          return None
        }
        second = match parse_temporal_digits(second_text) {
          Some(value) => value
          None => return None
        }
        fraction = match
          parse_fraction(parts[2][index + 1:parts[2].length()], digits) {
          Some(value) => value
          None => return None
        }
      }
      None => {
        if parts[2].length() < 1 || parts[2].length() > 2 {
          return None
        }
        second = match parse_temporal_digits(parts[2]) {
          Some(value) => value
          None => return None
        }
      }
    }
  }
  if hour > 24L || minute > 59L || second > 59L {
    return None
  }
  if hour == 24L && (minute != 0L || second != 0L || fraction != 0L) {
    return None
  }
  let per_day = per_second * 86400L
  let within = (hour * 3600L + minute * 60L + second) * per_second + fraction
  if within > per_day {
    return None
  }
  Some(within)
}

///|
/// A UTC offset written as `[+-]HH[:MM[:SS]]` or `[+-]HHMM`, in seconds.
///
/// Oracle-checked against 2.0.1: `+15:59` is accepted, `+16:00` is refused, and a fractional
/// offset second is refused. The stored offset is int32 seconds, so the bound is explicit.
///
/// The colonless spelling writes the same HH:MM without separators, and DuckDB reads it the way
/// its time parser reads a compact zone: the first two digits are the hours, the next two (when
/// present) the minutes, and any digits after that are ignored. Measured on 2.0.1:
/// `'02:30:00+1559'` is `+15:59`, `'02:30:00+1030'` is `+10:30`, `'02:30:00+100'` is `+10`,
/// `'02:30:00+00159'` is `+00:15`, `'02:30:00+12345'` and `'02:30:00+123456'` are `+12:34`, while
/// `+1600` (hours 16), `+1560` (minutes 60), `+9999` and a one-digit `+5` are refused. The
/// corpus's TIMETZ insert uses `+1559`, `+1558`, `+1200` and their negatives.
fn parse_zone(zone : StringView) -> Int32? {
  if zone.length() < 3 {
    return None
  }
  let first = zone[0]
  if first != '+' && first != '-' {
    return None
  }
  let negative = first == '-'
  let body = zone[1:zone.length()]
  let has_colon = body.find(":") is Some(_)
  let parts = if has_colon { split_on(body, ':') } else { [body] }
  if parts.length() < 1 || parts.length() > 3 {
    return None
  }
  let mut hours = 0L
  let mut minutes = 0L
  let mut seconds = 0L
  if has_colon {
    if parts[0].length() < 1 || parts[0].length() > 2 {
      return None
    }
    hours = match parse_temporal_digits(parts[0]) {
      Some(value) => value
      None => return None
    }
    if parts.length() >= 2 {
      if parts[1].length() != 2 {
        return None
      }
      minutes = match parse_temporal_digits(parts[1]) {
        Some(value) => value
        None => return None
      }
    }
    if parts.length() == 3 {
      if parts[2].length() != 2 {
        return None
      }
      seconds = match parse_temporal_digits(parts[2]) {
        Some(value) => value
        None => return None
      }
    }
  } else {
    // The compact spelling needs at least HH and ignores everything after HHMM.
    if body.length() < 2 {
      return None
    }
    hours = match parse_temporal_digits(body[:2]) {
      Some(value) => value
      None => return None
    }
    if body.length() >= 4 {
      minutes = match parse_temporal_digits(body[2:4]) {
        Some(value) => value
        None => return None
      }
    }
  }
  if hours > 15L || minutes > 59L || seconds > 59L {
    return None
  }
  let magnitude = (hours * 3600L + minutes * 60L + seconds).to_int()
  Some(if negative { -magnitude } else { magnitude })
}

///|
/// Split a time text into its clock part and the written UTC offset (zero when absent).
///
/// `Z` means UTC. A trailing `+HH`/`-HH` form is the offset. A zone on a NON-zone-aware type
/// is accepted and ignored, which is DuckDB's own behaviour: `'2021-08-20 00:00:00+09'::TIMESTAMP`
/// is `2021-08-20 00:00:00`, the wall time as written.
fn split_zone_suffix(text : StringView) -> (StringView, Int32)? {
  let mut sign_at = -1
  let mut i = 1
  while i < text.length() {
    if text[i] == '+' || text[i] == '-' {
      sign_at = i
      break
    }
    i = i + 1
  }
  if sign_at >= 0 {
    let offset = match parse_zone(text[sign_at:text.length()]) {
      Some(value) => value
      None => return None
    }
    Some((text[:sign_at], offset))
  } else if text.length() > 0 &&
    (text[text.length() - 1] == 'Z' || text[text.length() - 1] == 'z') {
    Some((text[:text.length() - 1], 0))
  } else {
    Some((text, 0))
  }
}

///|
/// A clock text with its zone suffix: `(within-day units, written offset)`.
fn parse_clock_with_zone(
  text : StringView,
  per_second : Int64,
  digits : Int32,
) -> (Int64, Int32)? {
  match split_zone_suffix(text) {
    Some(parts) => {
      let (core, offset) = parts
      match parse_clock(core, per_second, digits) {
        Some(within) => Some((within, offset))
        None => None
      }
    }
    None => None
  }
}

///|
/// `[YYYY-MM-DD ][H[H]:MM[:SS[.fraction]]][zone]` into the requested unit.
///
/// The unit is passed explicitly because DuckDB's string parser is unit-aware: TIMESTAMP_NS
/// keeps nine fractional digits, while TIMESTAMP, TIMESTAMP_S and TIMESTAMP_MS parse at
/// microsecond resolution and then ROUND to their unit (oracle: `...00.999999999` becomes
/// `...00:00:01` for TIMESTAMP_S and TIMESTAMP_MS).
fn parse_timestamp_parts(
  text : String,
  per_second : Int64,
  digits : Int32,
) -> (Int64, Int32)? {
  let trimmed = text.trim()
  if trimmed.length() == 0 {
    return None
  }
  let lower = trimmed.to_lower().to_owned()
  if lower == "infinity" || lower == "inf" {
    return Some((temporal_infinity, 0))
  }
  if lower == "-infinity" || lower == "-inf" {
    return Some((temporal_neg_infinity, 0))
  }
  let mut split = -1
  let mut i = 0
  while i < trimmed.length() {
    if trimmed[i] == ' ' || trimmed[i] == 'T' || trimmed[i] == 't' {
      split = i
      break
    }
    i = i + 1
  }
  // The first space is not always the date/time separator: DuckDB's ` (BC)` suffix belongs to
  // the DATE text, so `290309-12-22 (BC) 00:00:00` splits before the marker, not after the day.
  let bc = split >= 0 && bc_suffix_at(trimmed, split)
  let date_text = if split >= 0 { trimmed[:split] } else { trimmed }
  let days = match parse_date_part(date_text, bc) {
    Some(value) => value
    None => return None
  }
  let mut within = 0L
  let mut offset = 0
  let clock_start = if bc {
    if split + 5 == trimmed.length() {
      -1
    } else if trimmed[split + 5] != ' ' {
      // Measured on 2.0.1: `'... (BC)12:00:00'` is a conversion error, so the marker must be
      // followed by a space before a time.
      return None
    } else {
      split + 6
    }
  } else if split >= 0 {
    split + 1
  } else {
    -1
  }
  if clock_start >= 0 {
    match
      parse_clock_with_zone(
        trimmed[clock_start:trimmed.length()],
        per_second,
        digits,
      ) {
      Some(parts) => {
        within = parts.0
        offset = parts.1
      }
      None => return None
    }
  }
  let per_day = @big.BigInt::from_int64(per_second * 86400L)
  let total = @big.BigInt::from_int64(days)
    .mul(per_day)
    .add(@big.BigInt::from_int64(within))
  match big_int64_checked(total) {
    Some(value) => Some((value, offset))
    None => None
  }
}

///|
/// `[H[H]:MM[:SS[.fraction]]][zone]` into the requested within-day unit.
fn parse_time_parts(
  text : String,
  per_second : Int64,
  digits : Int32,
) -> (Int64, Int32)? {
  let trimmed = text.trim()
  if trimmed.length() == 0 {
    return None
  }
  parse_clock_with_zone(trimmed, per_second, digits)
}

///|
/// `[YYYY-MM-DD ][H[H]:MM[:SS[.fraction]]][zone]` read as a time-of-day.
///
/// DuckDB's TIME and TIMETZ string parsers also accept a full date or timestamp and keep its
/// time part (measured on 2.0.1: `CAST('2026-01-01' AS TIME)` is 00:00:00 and
/// `CAST('1969-12-31 12:00:00' AS TIME)` is 12:00:00). The within-day part is the WRITTEN
/// clock -- a written zone is returned separately for TIMETZ's rebasing -- and infinity is not
/// a time: the oracle rejects `CAST('infinity' AS TIME)`, so it answers `None`.
fn parse_time_from_datetime_parts(
  text : String,
  per_second : Int64,
  digits : Int32,
) -> (Int64, Int32)? {
  match parse_timestamp_parts(text, per_second, digits) {
    Some(parts) => {
      let (total, offset) = parts
      if total == temporal_infinity || total == temporal_neg_infinity {
        return None
      }
      let per_day = per_second * 86400L
      let mut within = total % per_day
      if within < 0 {
        within = within + per_day
      }
      Some((within, offset))
    }
    None => None
  }
}

///|
/// Parse a temporal text into the kind's storage value plus, for TIMETZ, the written offset.
///
/// This is the single string-to-temporal rule the CAST path uses. A zone-aware instant is
/// converted from the written offset to UTC; with no written offset it is read in the fixed
/// session zone (UTC), so `'2021-08-20'::TIMESTAMPTZ` is midnight UTC.
fn parse_temporal_text(text : String, kind : TemporalKind) -> (Int64, Int32)? {
  match kind {
    TimestampSeconds =>
      match parse_timestamp_parts(text, 1000000L, 6) {
        Some(parts) => {
          let (micros, _) = parts
          if micros == temporal_infinity || micros == temporal_neg_infinity {
            Some((micros, 0))
          } else {
            let seconds = round_half_away(micros, 1000000L)
            if seconds >= 9223372036855L || seconds <= -9223372036855L {
              None
            } else {
              Some((seconds, 0))
            }
          }
        }
        None => None
      }
    TimestampMilliseconds =>
      match parse_timestamp_parts(text, 1000000L, 6) {
        Some(parts) => {
          let (micros, _) = parts
          if micros == temporal_infinity || micros == temporal_neg_infinity {
            Some((micros, 0))
          } else {
            let millis = round_half_away(micros, 1000L)
            if millis >= 9223372036854776L || millis <= -9223372036854776L {
              None
            } else {
              Some((millis, 0))
            }
          }
        }
        None => None
      }
    TimestampNanoseconds =>
      match parse_timestamp_parts(text, 1000000000L, 9) {
        Some(parts) => Some((parts.0, 0))
        None => None
      }
    TimestampTzMicros =>
      match parse_timestamp_parts(text, 1000000L, 6) {
        Some(parts) => {
          let (micros, offset) = parts
          if micros == temporal_infinity || micros == temporal_neg_infinity {
            Some((micros, 0))
          } else {
            let total = @big.BigInt::from_int64(micros).sub(
              @big.BigInt::from_int64(offset.to_int64()).mul(
                @big.BigInt::from_int64(1000000L),
              ),
            )
            match big_int64_checked(total) {
              Some(value) => Some((value, 0))
              None => None
            }
          }
        }
        None => None
      }
    TimestampTzNanos =>
      match parse_timestamp_parts(text, 1000000000L, 9) {
        Some(parts) => {
          let (nanos, offset) = parts
          if nanos == temporal_infinity || nanos == temporal_neg_infinity {
            Some((nanos, 0))
          } else {
            let total = @big.BigInt::from_int64(nanos).sub(
              @big.BigInt::from_int64(offset.to_int64()).mul(
                @big.BigInt::from_int64(1000000000L),
              ),
            )
            match big_int64_checked(total) {
              Some(value) => Some((value, 0))
              None => None
            }
          }
        }
        None => None
      }
    TimeMicros =>
      match parse_time_parts(text, 1000000L, 6) {
        Some(parts) => Some((parts.0, 0))
        None =>
          match parse_time_from_datetime_parts(text, 1000000L, 6) {
            Some(parts) => Some((parts.0, 0))
            None => None
          }
      }
    TimeNanos =>
      match parse_time_parts(text, 1000000000L, 9) {
        Some(parts) => Some((parts.0, 0))
        None =>
          match parse_time_from_datetime_parts(text, 1000000000L, 9) {
            Some(parts) => Some((parts.0, 0))
            None => None
          }
      }
    TimeTzMicros =>
      match parse_time_parts(text, 1000000L, 6) {
        Some(parts) => Some(parts)
        None =>
          match parse_time_from_datetime_parts(text, 1000000L, 6) {
            Some(parts) => {
              let (within, offset) = parts
              // The input names an instant. Rebase the written clock onto the session zone
              // (fixed UTC here), which is what the oracle answers under
              // `SET TimeZone='UTC'`: '2026-01-01 12:34:56+05' is 07:34:56+00.
              let per_day = 1000000L * 86400L
              let mut utc = within - offset.to_int64() * 1000000L
              if utc < 0 {
                utc = utc + per_day
              }
              if utc >= per_day {
                utc = utc - per_day
              }
              Some((utc, session_time_zone_offset_seconds))
            }
            None => None
          }
      }
  }
}
