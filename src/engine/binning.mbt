///|
/// `equi_width_bins(min, max, bin_count, nice_rounding)`, returning a LIST.
///
/// This is a faithful port of DuckDB 2.0.1's implementation (extension/core_functions/scalar/
/// generic/binning.cpp), not an approximation: the integer path scales by 1000 and works in
/// 128-bit integers specifically so the boundaries truncate the way DuckDB's do, and the double
/// path reproduces its power-of-ten rounding, its overflow guard, and its de-duplication rule,
/// and the DATE/TIMESTAMP path reproduces its calendar arithmetic. The FLOAT overload is refused
/// by name because its element rounding and rendering differ from DOUBLE's.

///|
/// The BIGINT scaling factor: boundaries are computed in thousandths so integer division does
/// not lose the sub-unit boundary.
fn binning_factor() -> @big.BigInt {
  @big.BigInt::from_int64(1000L)
}

///|
fn binning_big(value : Int64) -> @big.BigInt {
  @big.BigInt::from_int64(value)
}

///|
/// DuckDB's hugeint `GetPreviousPowerOfTen`: the highest power of ten strictly below `input`,
/// or zero when `input <= 1` because the final integer division rounds it away.
fn binning_previous_power_of_ten_int(input : @big.BigInt) -> @big.BigInt {
  let mut power = binning_big(1L)
  while power.compare(input) < 0 {
    power = power.mul(binning_big(10L))
  }
  power.div(binning_big(10L))
}

///|
fn binning_round_to_number_int(
  input : @big.BigInt,
  number : @big.BigInt,
  ceiling : Bool,
) -> @big.BigInt {
  if number.is_zero() {
    return input
  }
  if ceiling {
    // (input + number - 1) / number * number
    input.add(number).sub(binning_big(1L)).div(number).mul(number)
  } else {
    // (input + number / 2) / number * number
    input.add(number.div(binning_big(2L))).div(number).mul(number)
  }
}

///|
/// DuckDB's `MakeNumberNice` for HUGEINT: round the boundary to a multiple of 2 or 5 times the
/// power of ten below the step, whichever is closer.
fn binning_make_number_nice_int(
  input : @big.BigInt,
  step : @big.BigInt,
  ceiling : Bool,
) -> @big.BigInt {
  let power = binning_previous_power_of_ten_int(step)
  let mut two = power.mul(binning_big(2L))
  let mut five = power
  if power.mul(binning_big(3L)).compare(step) <= 0 {
    two = two.mul(binning_big(5L))
  }
  if power.mul(binning_big(2L)).compare(step) <= 0 {
    five = five.mul(binning_big(5L))
  }
  let round_to_two = binning_round_to_number_int(input, two, ceiling)
  let round_to_five = binning_round_to_number_int(input, five, ceiling)
  if input.sub(round_to_two).abs().compare(input.sub(round_to_five).abs()) < 0 {
    round_to_two
  } else {
    round_to_five
  }
}

///|
/// DuckDB's `Hugeint::Cast<int64_t>` ignores the failed range check and leaves the result at
/// zero, and the binning loop relies on that: a nice-rounded maximum one power of ten past
/// BIGINT therefore becomes boundary 0 rather than an error. Reproducing the quirk is the only
/// way the BIGINT-extreme cases agree with the oracle.
fn binning_big_to_int64(value : @big.BigInt) -> Int64 {
  match (Some(@str.parse_int64(value.to_string())) catch { _ => None }) {
    Some(parsed) => parsed
    None => 0L
  }
}

///|
/// The integer path, exactly DuckDB's `EquiWidthBinsInteger::Operation`.
fn binning_integer(
  input_min : Int64,
  input_max : Int64,
  bin_count : Int64,
  nice_rounding : Bool,
) -> Array[Int64] {
  let factor = binning_factor()
  let min = binning_big(input_min).mul(factor)
  let mut max = binning_big(input_max).mul(factor)
  let span = max.sub(min)
  let mut step = span.div(binning_big(bin_count))
  if step.is_zero() {
    step = binning_big(1L)
  }
  let mut bins = bin_count
  if nice_rounding {
    let new_step = binning_make_number_nice_int(step, step, false)
    let new_max = binning_round_to_number_int(max, new_step, true)
    if new_max.compare(min) != 0 && !new_step.is_zero() {
      max = new_max
      step = new_step
    }
    bins = bins * 2L
  }
  let descending : Array[Int64] = []
  let mut boundary = max
  while boundary.compare(min) > 0 {
    let real = binning_big_to_int64(boundary.div(factor))
    if descending.length() > 0 {
      if real < input_min || descending.length().to_int64() >= bins {
        break
      }
      if real == descending[descending.length() - 1] {
        boundary = boundary.sub(step)
        continue
      }
    }
    descending.push(real)
    boundary = boundary.sub(step)
  }
  // DuckDB replaces the first generated boundary with the input maximum when nice rounding left
  // it short. The list is still descending at this point; reversing comes after.
  descending
}

///|
/// DuckDB's final fix-up, shared by all overloads: if nice rounding produced no boundary at or
/// above the input maximum, the first (highest, still descending) boundary is replaced by it;
/// then the list is reversed into ascending order.
fn binning_finish_int(
  descending : Array[Int64],
  input_max : Int64,
) -> Array[Int64] {
  if descending.length() > 0 && descending[0] < input_max {
    descending[0] = input_max
  }
  let ascending : Array[Int64] = []
  for i = descending.length() - 1; i >= 0; i = i - 1 {
    ascending.push(descending[i])
  }
  ascending
}

///|
fn binning_finish_double(
  descending : Array[Double],
  input_max : Double,
) -> Array[Double] {
  if descending.length() > 0 && descending[0] < input_max {
    descending[0] = input_max
  }
  let ascending : Array[Double] = []
  for i = descending.length() - 1; i >= 0; i = i - 1 {
    ascending.push(descending[i])
  }
  ascending
}

///|
fn binning_is_finite(value : Double) -> Bool {
  !value.is_nan() && !value.is_inf()
}

///|
/// DuckDB's double `GetPreviousPowerOfTen`: unlike the integer version it returns a fraction
/// for inputs at or below one, because the division is floating point.
fn binning_previous_power_of_ten_double(input : Double) -> Double {
  if input <= 0.0 {
    return 0.0
  }
  let mut power = 1.0
  if input < 1.0 {
    while power > input {
      power = power / 10.0
    }
    return power
  }
  while power < input {
    power = power * 10.0
  }
  power / 10.0
}

///|
fn binning_round_to_number_double(
  input : Double,
  number : Double,
  ceiling : Bool,
) -> Double {
  let quotient = input / number
  let result = if ceiling {
    @math.ceil(quotient) * number
  } else {
    round_half_away_from_zero(quotient) * number
  }
  if !binning_is_finite(result) {
    input
  } else {
    result
  }
}

///|
fn binning_make_number_nice_double(
  input : Double,
  step : Double,
  ceiling : Bool,
) -> Double {
  if input == 0.0 {
    return 0.0
  }
  let power = binning_previous_power_of_ten_double(step)
  let mut two = power * 2.0
  let mut five = power
  if power * 3.0 <= step {
    two = two * 5.0
  }
  if power * 2.0 <= step {
    five = five * 5.0
  }
  let round_to_two = binning_round_to_number_double(input, two, ceiling)
  let round_to_five = binning_round_to_number_double(input, five, ceiling)
  let distance_two = (input - round_to_two).abs()
  let distance_five = (input - round_to_five).abs()
  if distance_two < distance_five {
    round_to_two
  } else {
    round_to_five
  }
}

///|
/// The DOUBLE path, exactly DuckDB's `EquiWidthBinsDouble::Operation`.
fn binning_double(
  input_min : Double,
  input_max : Double,
  bin_count : Int64,
  nice_rounding : Bool,
) -> Array[Double] raise EngineError {
  if !binning_is_finite(input_min) || !binning_is_finite(input_max) {
    raise EngineError::InvalidInput(
      message="equi_width_bucket does not support infinite or nan as min/max value",
    )
  }
  let span = input_max - input_min
  let count_double = bin_count.to_double()
  let mut step = if !binning_is_finite(span) {
    input_max / count_double - input_min / count_double
  } else {
    span / count_double
  }
  let step_power_of_ten = binning_previous_power_of_ten_double(step)
  let mut max = input_max
  let mut bins = bin_count
  if nice_rounding {
    step = binning_make_number_nice_double(step, step, false)
    max = binning_round_to_number_double(input_max, step, true)
    bins = bins * 2L
  }
  let round_multiplication = 10.0 / step_power_of_ten
  if max - step >= max ||
    (nice_rounding && !binning_is_finite(round_multiplication)) {
    // The span is too small to compute a step: DuckDB returns only the maximum boundary.
    return [max]
  }
  let descending : Array[Double] = []
  let mut boundary = max
  while boundary > input_min {
    let mut real = boundary
    if nice_rounding {
      real = round_half_away_from_zero(boundary * round_multiplication) /
        round_multiplication
    }
    if descending.length() > 0 && descending[descending.length() - 1] == real {
      boundary = boundary - step
      continue
    }
    if real <= input_min || descending.length().to_int64() >= bins {
      break
    }
    descending.push(real)
    boundary = boundary - step
  }
  descending
}

///|

///|
/// DuckDB's calendar constants, kept as Int64 because they are compared with microsecond
/// timestamps.
let binning_micros_per_day : Int64 = 86400000000L

///|
let binning_micros_per_hour : Int64 = 3600000000L

///|
let binning_micros_per_minute : Int64 = 60000000L

///|
let binning_micros_per_second : Int64 = 1000000L

///|
fn binning_is_leap_year(year : Int32) -> Bool {
  year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

///|
fn binning_days_in_month(year : Int32, month : Int32) -> Int32 {
  match month {
    1 => 31
    2 => if binning_is_leap_year(year) { 29 } else { 28 }
    3 => 31
    4 => 30
    5 => 31
    6 => 30
    7 => 31
    8 => 31
    9 => 30
    10 => 31
    11 => 30
    12 => 31
    _ => 30
  }
}

///|
/// Split a microsecond timestamp into calendar fields, flooring so that a negative timestamp
/// belongs to the day its value names rather than to the next one.
fn binning_timestamp_parts(
  micros : Int64,
) -> (Int32, Int32, Int32, Int32, Int32, Int32, Int32) {
  let mut days = micros / binning_micros_per_day
  let mut rem = micros % binning_micros_per_day
  if rem < 0L {
    rem = rem + binning_micros_per_day
    days = days - 1L
  }
  let (year, month, day) = civil_from_days(days)
  let seconds = (rem / binning_micros_per_second).to_int()
  let fraction = (rem % binning_micros_per_second).to_int()
  (
    year,
    month,
    day,
    seconds / 3600,
    seconds % 3600 / 60,
    seconds % 60,
    fraction,
  )
}

///|
fn binning_timestamp_from_parts(
  year : Int32,
  month : Int32,
  day : Int32,
  hour : Int32,
  minute : Int32,
  second : Int32,
  micros : Int32,
) -> Int64 {
  days_from_civil(year, month, day) * binning_micros_per_day +
  (hour * 3600 + minute * 60 + second).to_int64() * binning_micros_per_second +
  micros.to_int64()
}

///|
fn binning_next_month(year : Int32, month : Int32) -> (Int32, Int32) {
  if month == 12 {
    (year + 1, 1)
  } else {
    (year, month + 1)
  }
}

///|
fn binning_next_day(
  year : Int32,
  month : Int32,
  day : Int32,
) -> (Int32, Int32, Int32) {
  if day >= binning_days_in_month(year, month) {
    let (next_year, next_month) = binning_next_month(year, month)
    (next_year, next_month, 1)
  } else {
    (year, month, day + 1)
  }
}

///|
/// DuckDB's MakeTimestampNice: ceil the maximum timestamp to a boundary whose precision matches
/// the step's own precision.
fn binning_make_timestamp_nice(
  year : Int32,
  month : Int32,
  day : Int32,
  hour : Int32,
  minute : Int32,
  second : Int32,
  micros : Int32,
  step : Interval,
) -> Int64 {
  let mut y = year
  let mut m = month
  let mut d = day
  let mut h = hour
  let mut mi = minute
  let mut s = second
  let mut us = micros
  if step.months >= 12 {
    if d > 1 || h > 0 || mi > 0 || s > 0 || us > 0 {
      let (next_year, next_month) = binning_next_month(y, m)
      y = next_year
      m = next_month
      d = 1
      h = 0
      mi = 0
      s = 0
      us = 0
    }
  } else if step.months > 0 || step.days >= 1 {
    if h > 0 || mi > 0 || s > 0 || us > 0 {
      let (next_year, next_month, next_day) = binning_next_day(y, m, d)
      y = next_year
      m = next_month
      d = next_day
      h = 0
      mi = 0
      s = 0
      us = 0
    }
  } else if step.days > 0 || step.micros >= binning_micros_per_hour {
    if mi > 0 || s > 0 || us > 0 {
      h = h + 1
      if h >= 24 {
        let (next_year, next_month, next_day) = binning_next_day(y, m, d)
        y = next_year
        m = next_month
        d = next_day
        h = 0
      }
      mi = 0
      s = 0
      us = 0
    }
  } else if step.micros >= binning_micros_per_minute {
    if s > 0 || us > 0 {
      mi = mi + 1
      if mi >= 60 {
        mi = 0
        h = h + 1
        if h >= 24 {
          let (next_year, next_month, next_day) = binning_next_day(y, m, d)
          y = next_year
          m = next_month
          d = next_day
          h = 0
        }
      }
      s = 0
      us = 0
    }
  } else if step.micros >= binning_micros_per_second {
    if us > 0 {
      s = s + 1
      if s >= 60 {
        s = 0
        mi = mi + 1
        if mi >= 60 {
          mi = 0
          h = h + 1
          if h >= 24 {
            let (next_year, next_month, next_day) = binning_next_day(y, m, d)
            y = next_year
            m = next_month
            d = next_day
            h = 0
          }
        }
      }
      us = 0
    }
  }
  binning_timestamp_from_parts(y, m, d, h, mi, s, us)
}

///|
fn binning_round_number_to_divisor(number : Int64, divisor : Int64) -> Int64 {
  (number + divisor / 2L) / divisor * divisor
}

///|
/// DuckDB's MakeIntervalNice: drop or round the step's fields to the precision its magnitude
/// justifies.
fn binning_make_interval_nice(interval : Interval) -> Interval {
  let mut days = interval.days
  let mut micros = interval.micros
  if interval.months >= 6 {
    days = 0
    micros = 0
  } else if interval.months > 0 || interval.days >= 5 {
    micros = 0
  } else if interval.days > 0 || micros >= 6L * binning_micros_per_hour {
    micros = binning_round_number_to_divisor(micros, binning_micros_per_hour)
  } else if micros >= binning_micros_per_hour {
    micros = binning_round_number_to_divisor(
      micros,
      15L * binning_micros_per_minute,
    )
  } else if micros >= 10L * binning_micros_per_minute {
    micros = binning_round_number_to_divisor(micros, binning_micros_per_minute)
  } else if micros >= binning_micros_per_minute {
    micros = binning_round_number_to_divisor(
      micros,
      15L * binning_micros_per_second,
    )
  } else if micros >= 10L * binning_micros_per_second {
    micros = binning_round_number_to_divisor(micros, binning_micros_per_second)
  }
  Interval::{ months: interval.months, days, micros, }
}

///|
/// Add one interval to a timestamp, following DuckDB's calendar rules: months move whole months
/// and clamp the day, days move whole days, and the microsecond remainder moves the time of day,
/// carrying into the date. Subtraction is addition of the negated interval, as in DuckDB.
fn binning_timestamp_add_interval(
  timestamp : Int64,
  interval : Interval,
) -> Int64 {
  let mut days = timestamp / binning_micros_per_day
  let mut time = timestamp % binning_micros_per_day
  if time < 0L {
    time = time + binning_micros_per_day
    days = days - 1L
  }
  if interval.months != 0 {
    let (year, month, day) = civil_from_days(days)
    let year_diff = interval.months / 12
    let mut new_year = year + year_diff
    let mut new_month = month + (interval.months - year_diff * 12)
    if new_month > 12 {
      new_year = new_year + 1
      new_month = new_month - 12
    } else if new_month <= 0 {
      new_year = new_year - 1
      new_month = new_month + 12
    }
    let month_days = binning_days_in_month(new_year, new_month)
    let new_day = if day > month_days { month_days } else { day }
    days = days_from_civil(new_year, new_month, new_day)
  }
  days = days + interval.days.to_int64()
  days = days + interval.micros / binning_micros_per_day
  time = time +
    interval.micros -
    interval.micros / binning_micros_per_day * binning_micros_per_day
  if time >= binning_micros_per_day {
    time = time - binning_micros_per_day
    days = days + 1L
  } else if time < 0L {
    time = time + binning_micros_per_day
    days = days - 1L
  }
  days * binning_micros_per_day + time
}

///|
/// The TIMESTAMP path, exactly DuckDB's EquiWidthBinsTimestamp::Operation. DATE arguments use the
/// same operation after conversion to midnight timestamps; the result is cast back to DATE.
fn binning_timestamp(
  input_min : Int64,
  input_max : Int64,
  bin_count : Int64,
  nice_rounding : Bool,
) -> Array[Int64] {
  if !nice_rounding {
    return binning_integer(input_min, input_max, bin_count, false)
  }
  let (min_year, min_month, min_day, min_hour, min_minute, min_sec, min_micros) = binning_timestamp_parts(
    input_min,
  )
  let (max_year, max_month, max_day, max_hour, max_minute, max_sec, max_micros) = binning_timestamp_parts(
    input_max,
  )
  let month_diff = (max_year - min_year) * 12 + (max_month - min_month)
  let day_diff = max_day - min_day
  let micros_diff = (max_hour - min_hour).to_int64() * binning_micros_per_hour +
    (max_minute - min_minute).to_int64() * binning_micros_per_minute +
    (max_sec - min_sec).to_int64() * binning_micros_per_second +
    (max_micros - min_micros).to_int64()
  let count_double = bin_count.to_double()
  let step_months = month_diff.to_double() / count_double
  let mut step_days = day_diff.to_double() / count_double
  let mut step_micros = micros_diff.to_double() / count_double
  if step_months > 0.0 {
    let overflow = step_months - @math.floor(step_months)
    step_days = step_days + overflow * 30.0
  }
  if step_days > 0.0 {
    let overflow = step_days - @math.floor(step_days)
    step_micros = step_micros + overflow * binning_micros_per_day.to_double()
  }
  let raw_step = Interval::{
    months: step_months.to_int(),
    days: step_days.to_int(),
    micros: step_micros.to_int64(),
  }
  let nice_step = binning_make_interval_nice(raw_step)
  let mut timestamp = binning_make_timestamp_nice(
    max_year, max_month, max_day, max_hour, max_minute, max_sec, max_micros, nice_step,
  )
  // A step of zero would never terminate; DuckDB clamps it to one microsecond after making the
  // maximum nice, so the maximum itself is unaffected.
  let step = if nice_step.months <= 0 &&
    nice_step.days <= 0 &&
    nice_step.micros <= 0 {
    Interval::{ months: 0, days: 0, micros: 1L, }
  } else {
    nice_step
  }
  let descending : Array[Int64] = []
  while timestamp >= input_min && descending.length().to_int64() < bin_count {
    descending.push(timestamp)
    timestamp = binning_timestamp_add_interval(timestamp, Interval::{
      months: -step.months,
      days: -step.days,
      micros: -step.micros,
    })
  }
  descending
}

///|
/// The result type of `equi_width_bins`, or an explicit refusal.
///
/// DuckDB returns `LIST(type of the maximum argument)`, except that DECIMAL is promoted to
/// DOUBLE. That is why `equi_width_bins(0, 10, 2, true)` is `INTEGER[]` while
/// `equi_width_bins(0.0, 9.0, 5, true)` is `DOUBLE[]`.
fn equi_width_bins_type(
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  if arg_types.length() != 4 {
    raise EngineError::NotSupported(
      feature="scalar function",
      detail="equi_width_bins takes exactly four arguments: min, max, bin_count, nice_rounding",
    )
  }
  let min_type = arg_types[0]
  let max_type = arg_types[1]
  let count_type = arg_types[2]
  let nice_type = arg_types[3]
  if min_type == LogicalType::Null ||
    max_type == LogicalType::Null ||
    count_type == LogicalType::Null ||
    nice_type == LogicalType::Null {
    raise EngineError::NotSupported(
      feature="equi_width_bins with NULL arguments",
      detail="NULL propagation for a LIST result is not implemented",
    )
  }
  if !count_type.is_integer() {
    raise EngineError::NotSupported(
      feature="scalar function",
      detail="equi_width_bins takes an integer bin_count",
    )
  }
  if nice_type != Boolean {
    raise EngineError::NotSupported(
      feature="scalar function",
      detail="equi_width_bins takes a BOOLEAN nice_rounding flag",
    )
  }
  LogicalType::List(equi_width_bins_element_type(min_type, max_type))
}

///|
fn equi_width_bins_element_type(
  min_type : LogicalType,
  max_type : LogicalType,
) -> LogicalType raise EngineError {
  if min_type.is_integer() && max_type.is_integer() {
    if min_type == HugeInt || max_type == HugeInt {
      raise EngineError::NotSupported(
        feature="equi_width_bins over HUGEINT",
        detail="the 128-bit overload is not ported",
      )
    }
    let rank = if min_type.numeric_rank() > max_type.numeric_rank() {
      min_type.numeric_rank()
    } else {
      max_type.numeric_rank()
    }
    return if rank == 0 {
      TinyInt
    } else if rank == 1 {
      SmallInt
    } else if rank == 2 {
      Integer
    } else {
      BigInt
    }
  }
  // DATE and TIMESTAMP use the calendar overload. A mixed DATE/TIMESTAMP call would return the
  // maximum argument's type, which DuckDB handles by casting; that shape is not in the corpus
  // and stays refused rather than half-implemented.
  if min_type == Date && max_type == Date {
    return Date
  }
  if min_type == Timestamp && max_type == Timestamp {
    return Timestamp
  }
  // FLOAT has its own DuckDB overload returning FLOAT[], whose element rounding is different
  // from DOUBLE's; it is refused rather than returned under the wrong type.
  if min_type == Float || max_type == Float {
    raise EngineError::NotSupported(
      feature="equi_width_bins over FLOAT",
      detail="only the INTEGER, BIGINT and DOUBLE overloads are ported",
    )
  }
  let double_like = fn(t : LogicalType) -> Bool {
    match t {
      Double | Decimal(_, _) => true
      _ => false
    }
  }
  if (min_type.is_integer() || double_like(min_type)) &&
    (max_type.is_integer() || double_like(max_type)) {
    Double
  } else {
    // VARCHAR has no overload in DuckDB at all and is rejected as a BINDER error there:
    // measured on 2.0.1, `equi_width_bins('a'::VARCHAR, 'z'::VARCHAR, 2, true)` answers
    // "Binder Error: Unsupported type "VARCHAR" for equi_width_bins". That is a rejection of
    // invalid SQL rather than a missing overload, so a `statement error` step is a pass.
    if min_type == Varchar || max_type == Varchar {
      raise EngineError::Binder(
        message="Unsupported type \"VARCHAR\" for equi_width_bins",
      )
    }
    raise EngineError::NotSupported(
      feature="equi_width_bins over " +
        min_type.sql_name() +
        " and " +
        max_type.sql_name(),
      detail="only the INTEGER, BIGINT and DOUBLE overloads are ported; DATE, TIMESTAMP, FLOAT " +
        "and the remaining types are refused",
    )
  }
}

///|
fn equi_width_bins_scalar_to_double(value : Scalar) -> Double raise EngineError {
  match value {
    Int(v) => v.to_double()
    Double(d) => d
    Decimal(unscaled, scale) =>
      unscaled.to_double() / pow10_decimal(scale).to_double()
    _ =>
      raise EngineError::NotSupported(
        feature="equi_width_bins argument",
        detail="only INTEGER, BIGINT and DECIMAL/DOUBLE values are converted",
      )
  }
}

///|
/// A DATE or TIMESTAMP argument as microseconds. A DATE is midnight, which is exactly how DuckDB
/// feeds it to its TIMESTAMP overload.
fn equi_width_bins_scalar_to_timestamp(
  value : Scalar,
) -> Int64 raise EngineError {
  match value {
    Timestamp(t) => t
    Date(d) => d.to_int64() * binning_micros_per_day
    _ =>
      raise EngineError::NotSupported(
        feature="equi_width_bins argument",
        detail="expected a DATE or TIMESTAMP value",
      )
  }
}

///|
fn equi_width_bins_check_fit(
  inner : LogicalType,
  value : Int64,
) -> Unit raise EngineError {
  let fits = match inner {
    TinyInt => value >= -128L && value <= 127L
    SmallInt => value >= -32768L && value <= 32767L
    Integer => value >= -2147483648L && value <= 2147483647L
    _ => true
  }
  if !fits {
    raise EngineError::Conversion(
      message="equi_width_bins boundary " +
        value.to_string() +
        " does not fit in " +
        inner.sql_name(),
    )
  }
}

///|
/// Apply `equi_width_bins` to one row's arguments.
fn equi_width_bins_apply(
  inner : LogicalType,
  args : Array[Scalar],
) -> Scalar raise EngineError {
  if args.length() != 4 {
    raise EngineError::NotSupported(
      feature="scalar function",
      detail="equi_width_bins takes exactly four arguments",
    )
  }
  let bin_count = match args[2] {
    Int(v) => v
    _ =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail="equi_width_bins bin_count must be an integer",
      )
  }
  let nice_rounding = match args[3] {
    Bool(b) => b
    _ =>
      raise EngineError::NotSupported(
        feature="scalar function",
        detail="equi_width_bins nice_rounding must be BOOLEAN",
      )
  }
  if bin_count <= 0L {
    raise EngineError::InvalidInput(
      message="Invalid input for bin function - there must be > 0 bins",
    )
  }
  if bin_count > 1000000L {
    raise EngineError::InvalidInput(
      message="Invalid input for bin function - max bin count of 1000000 exceeded",
    )
  }
  let values : Array[Scalar] = []
  match inner {
    // DATE arguments are fed to the TIMESTAMP operation at midnight (DuckDB's implicit cast) and
    // the boundaries are cast back to whole days. TIMESTAMP keeps the microsecond boundaries.
    Date | Timestamp => {
      let min = equi_width_bins_scalar_to_timestamp(args[0])
      let max = equi_width_bins_scalar_to_timestamp(args[1])
      if max < min {
        raise EngineError::InvalidInput(
          message="Invalid input for bin function - max value is smaller than min value",
        )
      }
      let boundaries = if max == min {
        [max]
      } else {
        binning_finish_int(
          binning_timestamp(min, max, bin_count, nice_rounding),
          max,
        )
      }
      for boundary in boundaries {
        match inner {
          Date =>
            values.push(
              Scalar::Date((boundary / binning_micros_per_day).to_int()),
            )
          _ => values.push(Scalar::Timestamp(boundary))
        }
      }
    }
    Double => {
      let min = equi_width_bins_scalar_to_double(args[0])
      let max = equi_width_bins_scalar_to_double(args[1])
      if max < min {
        raise EngineError::InvalidInput(
          message="Invalid input for bin function - max value is smaller than min value",
        )
      }
      let boundaries = if max == min {
        [max]
      } else {
        binning_finish_double(
          binning_double(min, max, bin_count, nice_rounding),
          max,
        )
      }
      for boundary in boundaries {
        values.push(Scalar::Double(boundary))
      }
    }
    _ => {
      let min = match args[0] {
        Int(v) => v
        _ => 0L
      }
      let max = match args[1] {
        Int(v) => v
        _ => 0L
      }
      if max < min {
        raise EngineError::InvalidInput(
          message="Invalid input for bin function - max value is smaller than min value",
        )
      }
      let boundaries = if max == min {
        [max]
      } else {
        binning_finish_int(
          binning_integer(min, max, bin_count, nice_rounding),
          max,
        )
      }
      for boundary in boundaries {
        equi_width_bins_check_fit(inner, boundary)
        values.push(Scalar::Int(boundary))
      }
    }
  }
  Scalar::List(values)
}
