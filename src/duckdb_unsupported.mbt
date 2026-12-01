///|
/// The all-false capability set every stub on this target reports.
fn unsupported_target_error() -> DuckDBError {
  Backend::Unsupported.capabilities().unsupported("duckdb bindings")
}

///|
/// The backend this connection runs on — always `Backend::Unsupported` here.
pub fn Connection::backend(self : Connection) -> Backend {
  let _ = self
  Backend::Unsupported
}

///|
/// The backend this statement was prepared on.
pub fn PreparedStatement::backend(self : PreparedStatement) -> Backend {
  let _ = self
  Backend::Unsupported
}

///|
/// The backend this appender writes to.
pub fn Appender::backend(self : Appender) -> Backend {
  let _ = self
  Backend::Unsupported
}

///|
/// `shared_worker_url` is browser-only and is ignored on this target.
pub fn connect(
  on_ready~ : (Result[Connection, DuckDBError]) -> Unit,
  path~ : String = ":memory:",
  backend~ : JsBackend = JsBackend::Auto,
  shared_worker_url~ : String? = None,
) -> Unit {
  let _ = shared_worker_url
  let _ = path
  touch_public_types(backend)
  on_ready(Err(unsupported_target_error()))
}

///|
pub fn Connection::close(
  self : Connection,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

///|
pub fn Connection::query(
  self : Connection,
  sql : String,
  on_done~ : (Result[QueryResult, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  let _ = sql
  on_done(Err(unsupported_target_error()))
}

///|
pub fn Connection::query_stream(
  self : Connection,
  sql : String,
  on_done~ : (Result[ResultStream, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  let _ = sql
  on_done(Err(unsupported_target_error()))
}

///|
pub fn ResultStream::columns(self : ResultStream) -> Array[String] {
  let _ = self
  []
}

///|
pub fn ResultStream::column_count(self : ResultStream) -> Int32 {
  let _ = self
  0
}

///|
pub fn ResultStream::next(
  self : ResultStream,
  on_done~ : (Result[DataChunk?, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

///|
pub fn ResultStream::next_chunk(
  self : ResultStream,
  on_done~ : (Result[VectorChunk?, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

///|
pub fn Connection::query_chunks(
  self : Connection,
  sql : String,
  on_done~ : (Result[Array[VectorChunk], DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  let _ = sql
  on_done(Err(unsupported_target_error()))
}

///|
pub fn PreparedStatement::execute_chunks(
  self : PreparedStatement,
  on_done~ : (Result[Array[VectorChunk], DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

///|
pub fn ResultStream::close(
  self : ResultStream,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

// ============================================================================
// Prepared Statement Stubs
// ============================================================================

///|
pub fn Connection::prepare(
  self : Connection,
  sql : String,
  on_done~ : (Result[PreparedStatement, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  let _ = sql
  on_done(Err(unsupported_target_error()))
}

///|
pub fn PreparedStatement::bind_int(
  self : PreparedStatement,
  index : Int32,
  value : Int32,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::bind_bigint(
  self : PreparedStatement,
  index : Int32,
  value : Int64,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::bind_double(
  self : PreparedStatement,
  index : Int32,
  value : Double,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::bind_varchar(
  self : PreparedStatement,
  index : Int32,
  value : String,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::bind_bool(
  self : PreparedStatement,
  index : Int32,
  value : Bool,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::bind_null(
  self : PreparedStatement,
  index : Int32,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::clear_bindings(
  self : PreparedStatement,
) -> Result[Unit, DuckDBError] {
  let _ = self
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::execute(
  self : PreparedStatement,
  on_done~ : (Result[QueryResult, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

///|
pub fn PreparedStatement::execute_stream(
  self : PreparedStatement,
  on_done~ : (Result[ResultStream, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

///|
pub fn PreparedStatement::close(
  self : PreparedStatement,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

// ============================================================================
// Configuration Stubs
// ============================================================================

///|
pub fn Config::create() -> Config {
  abort("duckdb Config::create is not supported on this target")
}

///|
pub fn Config::set(
  self : Config,
  key : String,
  value : String,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = key
  let _ = value
  Err(unsupported_target_error())
}

///|
/// `shared_worker_url` is browser-only and is ignored on this target.
pub fn connect_with_config(
  on_ready~ : (Result[Connection, DuckDBError]) -> Unit,
  config : Config?,
  path~ : String = ":memory:",
  backend~ : JsBackend = JsBackend::Auto,
  shared_worker_url~ : String? = None,
) -> Unit {
  let _ = shared_worker_url
  let _ = config
  let _ = path
  touch_public_types(backend)
  on_ready(Err(unsupported_target_error()))
}

// ============================================================================
// Appender Stubs
// ============================================================================

///|
pub fn Connection::create_appender(
  self : Connection,
  schema : String,
  table : String,
  on_done~ : (Result[Appender, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  let _ = schema
  let _ = table
  on_done(Err(unsupported_target_error()))
}

///|
pub fn Appender::begin_row(self : Appender) -> Result[Unit, DuckDBError] {
  let _ = self
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_int(
  self : Appender,
  value : Int32,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_bigint(
  self : Appender,
  value : Int64,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_double(
  self : Appender,
  value : Double,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_varchar(
  self : Appender,
  value : String,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_bool(
  self : Appender,
  value : Bool,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_null(self : Appender) -> Result[Unit, DuckDBError] {
  let _ = self
  Err(unsupported_target_error())
}

///|
pub fn Appender::end_row(self : Appender) -> Result[Unit, DuckDBError] {
  let _ = self
  Err(unsupported_target_error())
}

///|
pub fn Appender::flush(self : Appender) -> Result[Unit, DuckDBError] {
  let _ = self
  Err(unsupported_target_error())
}

///|
/// Vectorized chunk ingestion is unavailable on targets with no working
/// binding — `unsupported_target_error` covers both the missing appender and
/// the missing DataChunk writer.
pub fn Appender::append_chunk(
  self : Appender,
  chunk : VectorChunk,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = chunk
  Err(unsupported_target_error())
}

///|
pub fn Appender::close(
  self : Appender,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  let _ = self
  on_done(Err(unsupported_target_error()))
}

// ============================================================================
// Date/Timestamp Stubs
// ============================================================================

///|
pub fn PreparedStatement::bind_date(
  self : PreparedStatement,
  index : Int32,
  days : Int32,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = days
  Err(unsupported_target_error())
}

///|
pub fn PreparedStatement::bind_timestamp(
  self : PreparedStatement,
  index : Int32,
  micros : Int64,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = micros
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_date(
  self : Appender,
  days : Int32,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = days
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_timestamp(
  self : Appender,
  micros : Int64,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = micros
  Err(unsupported_target_error())
}

///|
fn _is_leap_year(year : Int32) -> Bool {
  year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

///|
fn days_before_month(month : Int32) -> Int32 {
  match month {
    1 => 0
    2 => 31
    3 => 59
    4 => 90
    5 => 120
    6 => 151
    7 => 181
    8 => 212
    9 => 243
    10 => 273
    11 => 304
    12 => 334
    _ => 0
  }
}

///|
fn count_leap_years_before(year : Int32) -> Int32 {
  let y = year - 1
  y / 4 - y / 100 + y / 400
}

///|
pub fn date_from_ymd(year : Int32, month : Int32, day : Int32) -> Int32 {
  let year_delta = year - 1970
  let leap_years = count_leap_years_before(year) - count_leap_years_before(1970)
  let year_days = year_delta * 365 + leap_years
  let month_days = days_before_month(month)
  let leap_day = if month > 2 && _is_leap_year(year) { 1 } else { 0 }
  let day_days = day - 1
  year_days + month_days + leap_day + day_days
}

///|
pub fn date_to_ymd(days : Int32) -> (Int32, Int32, Int32) {
  let mut remaining_days = days
  let mut year = 1970
  while remaining_days >= 365 {
    let leap = if _is_leap_year(year) { 1 } else { 0 }
    let days_in_year = 365 + leap
    if remaining_days >= days_in_year {
      remaining_days = remaining_days - days_in_year
      year = year + 1
    } else {
      break
    }
  }
  let is_leap = _is_leap_year(year)
  let mut month = 1
  let mut remaining = remaining_days
  while month <= 12 {
    let dim = match month {
      2 => if is_leap { 29 } else { 28 }
      4 | 6 | 9 | 11 => 30
      _ => 31
    }
    if remaining < dim {
      break
    }
    remaining = remaining - dim
    month = month + 1
  }
  let day = remaining + 1
  (year, month, day)
}

///|
pub fn timestamp_from_ymd_hms(
  year : Int32,
  month : Int32,
  day : Int32,
  hour : Int32,
  minute : Int32,
  second : Int32,
) -> Int64 {
  let date_days = date_from_ymd(year, month, day)
  let date_days_64 = date_days.to_int64()
  let hour_64 = hour.to_int64()
  let minute_64 = minute.to_int64()
  let second_64 = second.to_int64()
  let day_micros = date_days_64 * 86400L * 1000000L
  let time_micros = (hour_64 * 3600L + minute_64 * 60L + second_64) * 1000000L
  day_micros + time_micros
}

///|
pub fn timestamp_to_ymd_hms(
  micros : Int64,
) -> (Int32, Int32, Int32, Int32, Int32, Int32) {
  let total_seconds = micros / 1000000L
  let mut days = total_seconds / 86400L
  let mut seconds_in_day = total_seconds % 86400L
  if seconds_in_day < 0L {
    days = days - 1L
    seconds_in_day = seconds_in_day + 86400L
  }
  let hour = (seconds_in_day / 3600L).to_int()
  let remaining_seconds = seconds_in_day % 3600L
  let minute = (remaining_seconds / 60L).to_int()
  let second = (remaining_seconds % 60L).to_int()
  let (year, month, day) = date_to_ymd(days.to_int())
  (year, month, day, hour, minute, second)
}

// ============================================================================
// Advanced Data Types Stubs
// ============================================================================

// ----------------------------------------------------------------------------
// Blob Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_blob(
  self : PreparedStatement,
  index : Int32,
  value : Bytes,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_blob(
  self : Appender,
  value : Bytes,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

// ----------------------------------------------------------------------------
// Decimal Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_decimal(
  self : PreparedStatement,
  index : Int32,
  value : Decimal,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_decimal(
  self : Appender,
  value : Decimal,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn decimal_from_double(
  value : Double,
  width : Int32,
  scale : Int32,
) -> Decimal {
  let scaled = (value * @math.pow(10.0, scale.to_double())).to_int64()
  { width, scale, lower: scaled.reinterpret_as_uint64(), upper: scaled >> 63, }
}

///|
pub fn decimal_to_double(decimal : Decimal) -> Double {
  let two64 = 18446744073709551616.0
  let value = decimal.upper.to_double() * two64 + decimal.lower.to_double()
  value / @math.pow(10.0, decimal.scale.to_double())
}

///|
/// Create a decimal from whole and fractional parts. See the native backend's
/// `decimal_from_parts` for the parts contract.
pub fn decimal_from_parts(
  whole : Int64,
  fractional : Int64,
  scale : Int32,
) -> Decimal {
  let negative = whole < 0L || fractional < 0L
  let magnitude = bigint_abs(BigInt::from_int64(whole)) * pow10_bigint(scale) +
    bigint_abs(BigInt::from_int64(fractional))
  let value = if negative { -magnitude } else { magnitude }
  let width = if whole == 0L {
    String::length(bigint_abs(BigInt::from_int64(fractional)).to_string())
  } else {
    String::length(bigint_abs(BigInt::from_int64(whole)).to_string()) + scale
  }
  decimal_from_scaled_bigint(value, width.max(1), scale)
}

///|
pub fn decimal_to_parts(decimal : Decimal) -> (BigInt, BigInt) {
  let divisor = pow10_bigint(decimal.scale)
  let value = decimal_scaled_bigint(decimal)
  (value / divisor, value % divisor)
}

///|
/// Create a decimal from 128-bit parts.
/// `lower` is the unsigned low 64 bits and `upper` the signed high 64 bits of
/// the scaled 128-bit value, matching `duckdb_hugeint` exactly.
pub fn decimal_from_hugeint(
  lower : UInt64,
  upper : Int64,
  width : Int32,
  scale : Int32,
) -> Decimal {
  { width, scale, lower, upper, }
}

// ----------------------------------------------------------------------------
// Interval Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_interval(
  self : PreparedStatement,
  index : Int32,
  value : Interval,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn Appender::append_interval(
  self : Appender,
  value : Interval,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn interval_from_parts(
  months : Int32,
  days : Int32,
  micros : Int64,
) -> Interval {
  { months, days, micros, }
}

///|
pub fn interval_from_days(days : Int32) -> Interval {
  { months: 0, days, micros: 0, }
}

///|
pub fn interval_from_hours(hours : Int32) -> Interval {
  let micros = hours.to_int64() * 3600L * 1000000L
  { months: 0, days: 0, micros, }
}

///|
pub fn interval_from_minutes(minutes : Int32) -> Interval {
  let micros = minutes.to_int64() * 60L * 1000000L
  { months: 0, days: 0, micros, }
}

///|
pub fn interval_from_seconds(seconds : Int32) -> Interval {
  let micros = seconds.to_int64() * 1000000L
  { months: 0, days: 0, micros, }
}

///|
pub fn interval_from_months(months : Int32) -> Interval {
  { months, days: 0, micros: 0, }
}

///|
pub fn interval_to_micros(interval : Interval) -> Int64 {
  let days_micros = interval.days.to_int64() * 86400L * 1000000L
  interval.micros + days_micros
}

// ----------------------------------------------------------------------------
// List Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_list_varchar(
  self : PreparedStatement,
  index : Int32,
  values : Array[String],
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = values
  Err(unsupported_target_error())
}

///|
pub fn list_from_strings(elements : Array[String]) -> List {
  { elements, }
}

///|
pub fn list_length(list : List) -> Int32 {
  list.elements.length()
}

///|
pub fn list_get(list : List, index : Int32) -> String? {
  if index >= 0 && index < list.elements.length() {
    Some(list.elements[index])
  } else {
    None
  }
}

// ----------------------------------------------------------------------------
// Struct Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_struct(
  self : PreparedStatement,
  index : Int32,
  value : Struct,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = value
  Err(unsupported_target_error())
}

///|
pub fn struct_from_arrays(
  fields : Array[String],
  values : Array[String],
) -> Struct {
  { fields, values, }
}

///|
pub fn struct_from_pairs(pairs : Array[(String, String)]) -> Struct {
  let fields = pairs.map(fn(p) { p.0 })
  let values = pairs.map(fn(p) { p.1 })
  { fields, values, }
}

///|
fn array_index_of(arr : Array[String], val : String) -> Int32? {
  let mut i = 0
  while i < arr.length() {
    if arr[i] == val {
      return Some(i)
    }
    i = i + 1
  }
  None
}

///|
pub fn struct_get(s : Struct, field_name : String) -> String? {
  let idx = array_index_of(s.fields, field_name)
  match idx {
    Some(i) => if i < s.values.length() { Some(s.values[i]) } else { None }
    None => None
  }
}

///|
pub fn struct_field_count(s : Struct) -> Int32 {
  s.fields.length()
}

// ----------------------------------------------------------------------------
// Map Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_map(
  self : PreparedStatement,
  index : Int32,
  map : Map,
) -> Result[Unit, DuckDBError] {
  let _ = self
  let _ = index
  let _ = map
  Err(unsupported_target_error())
}

///|
pub fn map_from_arrays(keys : Array[String], values : Array[String]) -> Map {
  { keys, values, }
}

///|
pub fn map_from_pairs(pairs : Array[(String, String)]) -> Map {
  let keys = pairs.map(fn(p) { p.0 })
  let values = pairs.map(fn(p) { p.1 })
  { keys, values, }
}

///|
pub fn map_get(m : Map, key : String) -> String? {
  let idx = array_index_of(m.keys, key)
  match idx {
    Some(i) => if i < m.values.length() { Some(m.values[i]) } else { None }
    None => None
  }
}

///|
pub fn map_size(m : Map) -> Int32 {
  m.keys.length()
}
