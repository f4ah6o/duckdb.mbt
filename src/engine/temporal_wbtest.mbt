///|
/// The temporal type family: TIMESTAMP_S/MS/NS, TIMESTAMP WITH TIME ZONE, TIMESTAMPTZ_NS,
/// TIME, TIME_NS and TIME WITH TIME ZONE, plus DATE/TIMESTAMP infinity.
///
/// Every expected string and boolean below was measured on libduckdb 2.0.1 through its C API
/// with `SET TimeZone='UTC'`, because this engine's session time zone is fixed to UTC
/// (see `temporal.mbt`). The corpus was recorded under the same zone, which is why its own
/// TIMESTAMPTZ expectations are written `+00`. The tests deliberately state the SESSION rule
/// as well as the values: a formatter that silently used the host zone would still pass the
/// corpus and would be wrong everywhere else.

///|
test "temporal: unit-exact display text matches DuckDB 2.0.1" {
  let db = Database::new()
  // TIMESTAMP_S never prints a fraction, and a cast from a finer text rounds half away from
  // zero (oracle: ...00.999999999 and ...59.5 both round AWAY, including the negative).
  inspect(
    list_run(db, "select '2021-08-20'::TIMESTAMP_S"),
    content="2021-08-20 00:00:00",
  )
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.999999999'::TIMESTAMP_S"),
    content="2021-08-20 00:00:01",
  )
  inspect(
    list_run(db, "select '1969-12-31 23:59:59.5'::TIMESTAMP_S"),
    content="1969-12-31 23:59:59",
  )
  // TIMESTAMP_MS prints up to three digits with trailing zeros trimmed.
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.123'::TIMESTAMP_MS"),
    content="2021-08-20 00:00:00.123",
  )
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.0005'::TIMESTAMP_MS"),
    content="2021-08-20 00:00:00.001",
  )
  inspect(
    list_run(db, "select '1969-12-31 23:59:59.9995'::TIMESTAMP_MS"),
    content="1969-12-31 23:59:59.999",
  )
  // TIMESTAMP_NS keeps up to nine digits and DROPS digits beyond nine (no rounding).
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.123456789'::TIMESTAMP_NS"),
    content="2021-08-20 00:00:00.123456789",
  )
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.120000000'::TIMESTAMP_NS"),
    content="2021-08-20 00:00:00.12",
  )
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.9999999999'::TIMESTAMP_NS"),
    content="2021-08-20 00:00:00.999999999",
  )
  // TIME and TIME_NS: one-digit fields are accepted, 24:00:00 is the inclusive end.
  inspect(list_run(db, "select '14:59:37'::TIME"), content="14:59:37")
  inspect(list_run(db, "select '14:59:37.12'::TIME"), content="14:59:37.12")
  inspect(
    list_run(db, "select '14:59:37.123456789'::TIME_NS"),
    content="14:59:37.123456789",
  )
  inspect(list_run(db, "select '24:00:00'::TIME"), content="24:00:00")
  inspect(list_run(db, "select '1:2:3'::TIME"), content="01:02:03")
  // TIMETZ stores the LOCAL time plus the written offset, so both are printed; a value with no
  // written offset takes the session offset (+00).
  inspect(list_run(db, "select '14:59:37+02'::TIMETZ"), content="14:59:37+02")
  inspect(
    list_run(db, "select '14:59:37-05:30'::TIMETZ"),
    content="14:59:37-05:30",
  )
  inspect(
    list_run(db, "select '14:59:37+02:30:45'::TIMETZ"),
    content="14:59:37+02:30:45",
  )
  inspect(list_run(db, "select '14:59:37'::TIMETZ"), content="14:59:37+00")
  // TIMESTAMPTZ is a UTC instant displayed through the fixed UTC session zone; a written
  // offset is converted to the instant it names.
  inspect(
    list_run(db, "select '2021-08-20'::TIMESTAMPTZ"),
    content="2021-08-20 00:00:00+00",
  )
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.123456'::TIMESTAMPTZ"),
    content="2021-08-20 00:00:00.123456+00",
  )
  inspect(
    list_run(db, "select '2021-08-20 00:00:00.123456789'::TIMESTAMPTZ_NS"),
    content="2021-08-20 00:00:00.123456789+00",
  )
  inspect(
    list_run(db, "select '2021-08-20 05:00:00+05'::TIMESTAMPTZ"),
    content="2021-08-20 00:00:00+00",
  )
  // Typed literals use the same parser, including the multi-word zone spellings.
  inspect(
    list_run(db, "select timestamp with time zone '2021-08-20'"),
    content="2021-08-20 00:00:00+00",
  )
  inspect(
    list_run(db, "select time with time zone '14:59:37+02'"),
    content="14:59:37+02",
  )
  inspect(
    list_run(db, "select timestamp_ns '2021-08-20 00:00:00.123456789'"),
    content="2021-08-20 00:00:00.123456789",
  )
  inspect(
    list_run(db, "select time_ns '14:59:37.123456789'"),
    content="14:59:37.123456789",
  )
  // The same value through CAST to VARCHAR, so the display rule and the cast rule agree.
  inspect(
    list_run(db, "select cast('2021-08-20' as timestamp_s)::VARCHAR"),
    content="2021-08-20 00:00:00",
  )
}

///|
test "temporal: infinity literals and the least/greatest fold" {
  let db = Database::new()
  // Oracle-measured: DATE and every TIMESTAMP unit use the type's extreme sentinel and print
  // the words, so ordering falls out of the stored value.
  inspect(list_run(db, "select date 'infinity'"), content="infinity")
  inspect(list_run(db, "select date '-infinity'"), content="-infinity")
  inspect(list_run(db, "select timestamp 'infinity'"), content="infinity")
  inspect(list_run(db, "select timestamp_s 'infinity'"), content="infinity")
  inspect(
    list_run(db, "select timestamptz_ns '-infinity'"),
    content="-infinity",
  )
  inspect(list_run(db, "select 'inf'::DATE"), content="infinity")
  inspect(list_run(db, "select 'Infinity'::TIMESTAMP"), content="infinity")
  inspect(
    list_run(
      db, "select least(date '1992-01-01', date '1994-02-02', date '1991-01-01', date 'infinity', date '-infinity')",
    ),
    content="-infinity",
  )
  inspect(
    list_run(
      db, "select greatest(timestamp '1992-01-01 13:45:21.890123', timestamp '1994-02-02 05:43:21', timestamp '1991-01-01 01:23:45', timestamp 'infinity', timestamp '-infinity')",
    ),
    content="infinity",
  )
  // infinity is not a NUMBER, and the cast path must not turn it into one.
  inspect(
    list_run(db, "select cast(timestamp 'infinity' as varchar)"),
    content="infinity",
  )
}

///|
test "temporal: TRY_CAST nulls, out-of-range refusals and multi-word types" {
  let db = Database::new()
  // Oracle-measured: a malformed text is NULL; a value outside the unit's range is NULL too.
  inspect(
    list_run(
      db, "select try_cast('not-a-temporal-value' as timestamp_s) is null",
    ),
    content="true",
  )
  inspect(
    list_run(
      db, "select try_cast('not-a-temporal-value' as timestamptz_ns) is null",
    ),
    content="true",
  )
  inspect(
    list_run(db, "select try_cast('24:00:00.000001' as time_ns) is null"),
    content="true",
  )
  inspect(
    list_run(
      db, "select try_cast('294247-01-10 04:00:54.775806' as timestamptz_ns) is null",
    ),
    content="true",
  )
  // The same value IS representable as a microsecond TIMESTAMPTZ; the ns range is the tight one.
  inspect(
    list_run(
      db, "select try_cast('294247-01-10 04:00:54.775806' as timestamptz)",
    ),
    content="294247-01-10 04:00:54.775806+00",
  )
  // Multi-word spellings are the SAME logical types as TIMESTAMPTZ/TIMETZ, not parser errors.
  inspect(
    list_run(
      db, "select typeof(cast('2021-08-20' as timestamp with time zone))",
    ),
    content="TIMESTAMP WITH TIME ZONE",
  )
  inspect(
    list_run(db, "select typeof(cast('14:59:37' as time with time zone))"),
    content="TIME WITH TIME ZONE",
  )
  inspect(
    list_run(
      db, "select typeof(cast('2021-08-20' as timestamp without time zone))",
    ),
    content="TIMESTAMP",
  )
  inspect(
    list_run(db, "select cast('2021-08-20' as timestamp with time zone)"),
    content="2021-08-20 00:00:00+00",
  )
  inspect(
    list_run(db, "select cast('14:59:37+02' as time with time zone)"),
    content="14:59:37+02",
  )
  // The colonless zone spelling is the same HH:MM without separators, and everything after the
  // minutes is ignored. Measured on 2.0.1: +1559 is +15:59, +1030 is +10:30, +100 is +10,
  // +00159 is +00:15, and both +12345 and +123456 are +12:34. The corpus's TIMETZ insert uses
  // +1559/+1558/+1200 and their negatives, so refusing the compact spelling lost its rows.
  inspect(
    list_run(db, "select '00:00:00+1559'::TIMETZ, '02:30:00+1030'::TIMETZ"),
    content="00:00:00+15:59 | 02:30:00+10:30",
  )
  inspect(
    list_run(db, "select '02:30:00+100'::TIMETZ, '02:30:00+00159'::TIMETZ"),
    content="02:30:00+10 | 02:30:00+00:15",
  )
  inspect(
    list_run(db, "select '02:30:00+12345'::TIMETZ, '02:30:00+123456'::TIMETZ"),
    content="02:30:00+12:34 | 02:30:00+12:34",
  )
  inspect(
    list_run(db, "select '24:00:00-1559'::TIMETZ"),
    content="24:00:00-15:59",
  )
  // The bound is the same as the colon form: 16 hours, 60 minutes and a one-digit body are
  // still Conversion errors, not a plausible offset.
  inspect(
    list_run(db, "select '02:30:00+1600'::TIMETZ"),
    content="ERROR[conversion]",
  )
  inspect(
    list_run(db, "select '02:30:00+5'::TIMETZ"),
    content="ERROR[conversion]",
  )
  // A malformed text is a CONVERSION error (never a value); a cross-type temporal cast is
  // refused BY NAME rather than approximated.
  inspect(
    list_run(db, "select '2021-02-30'::DATE"),
    content="ERROR[conversion]",
  )
  // TIMESTAMP -> DATE is implemented now (the floor day of the instant); the remaining
  // cross-type refusals are the temporal-to-NUMERIC projections.
  inspect(
    list_run(db, "select '2021-08-20 00:00:00'::TIMESTAMP::DATE"),
    content="2021-08-20",
  )
  // S -> MS is a unit conversion inside the instant family, so it answers the instant rather
  // than refusing; only a cross-FAMILY cast or a temporal-to-numeric projection refuses.
  inspect(
    list_run(db, "select '2021-08-20'::TIMESTAMP_S::TIMESTAMP_MS"),
    content="2021-08-20 00:00:00",
  )
  inspect(
    list_run(db, "select '2021-08-20'::DATE::INTEGER"),
    content="ERROR[not_supported]",
  )
}

///|
test "temporal: the session time zone is fixed to UTC and SET TimeZone is refused by name" {
  let db = Database::new()
  // A zone-aware value with no written offset is read in the session zone, so it is midnight
  // UTC, and it is displayed with the session offset. Both halves of the rule are asserted.
  inspect(
    list_run(db, "select '2021-08-20'::TIMESTAMP WITH TIME ZONE"),
    content="2021-08-20 00:00:00+00",
  )
  inspect(
    list_run(db, "select '14:59:37'::TIME WITH TIME ZONE"),
    content="14:59:37+00",
  )
  // Accepting another zone and ignoring it would answer a question the user did not ask, so
  // SET TimeZone is a named refusal rather than a silent no-op.
  inspect(
    list_run(db, "set TimeZone='Asia/Tokyo'"),
    content="ERROR[not_supported]",
  )
  inspect(list_run(db, "set timezone='UTC'"), content="ERROR[not_supported]")
}

///|
test "temporal: list elements are quoted like TIMESTAMP, and only DATE is bare" {
  let db = Database::new()
  // Oracle-measured: inside a list DuckDB quotes every time-like temporal element (including
  // TIMETZ and TIMESTAMPTZ) and leaves DATE unquoted.
  inspect(list_run(db, "select ['2021-08-20'::DATE]"), content="[2021-08-20]")
  inspect(
    list_run(db, "select ['2021-08-20'::TIMESTAMP_S]"),
    content="['2021-08-20 00:00:00']",
  )
  inspect(list_run(db, "select ['14:59:37'::TIME]"), content="['14:59:37']")
  inspect(
    list_run(db, "select ['14:59:37+02'::TIMETZ]"),
    content="['14:59:37+02']",
  )
  inspect(
    list_run(db, "select ['2021-08-20'::TIMESTAMPTZ]"),
    content="['2021-08-20 00:00:00+00']",
  )
}

///|
/// Temporal values are not numbers: the aggregate paths must not add day or microsecond counts.
///
/// MIN/MAX ARE defined for the family (they are the type's order), so they must return the typed
/// value -- a DATE, not a day number -- while SUM is refused by name. SUM over DATE is the case
/// a payload-only fast path would have answered as a bare integer. AVG is implemented for the
/// units it can compute exactly (DATE, TIMESTAMP, TIMESTAMPTZ; see avg_temporal), so it answers
/// the typed value -- including avg(DATE), whose type is TIMESTAMP because DuckDB has no DATE
/// AVG overload -- and the units it cannot compute exactly are still refused BY NAME.
test "temporal: aggregates either return the typed value or refuse by name" {
  let db = Database::new()
  inspect(
    list_run(
      db, "select min(d) from (values (date '2021-01-01'), (date '2020-05-05')) t(d)",
    ),
    content="2020-05-05",
  )
  inspect(
    list_run(
      db, "select max(t) from (values (timestamp_s '2021-01-01'), (timestamp_s '2020-05-05')) t(t)",
    ),
    content="2021-01-01 00:00:00",
  )
  inspect(
    list_run(db, "select sum(d) from (values (date '2021-01-01')) t(d)"),
    content="ERROR[not_supported]",
  )
  // AVG over the implemented units answers the typed value, not a day/microsecond count.
  inspect(
    list_run(db, "select avg(t) from (values (timestamp '2021-01-01')) t(t)"),
    content="2021-01-01 00:00:00",
  )
  inspect(
    list_run(
      db, "select avg(d) from (values (date '2021-01-01'), (date '2021-01-03')) t(d)",
    ),
    content="2021-01-02 00:00:00",
  )
  // The infinities follow DOUBLE's rule: one infinity is that infinity, both are NULL.
  inspect(
    list_run(
      db, "select avg(t) from (values ('-infinity'::timestamp), (timestamp '2021-01-01')) t(t)",
    ),
    content="-infinity",
  )
  inspect(
    list_run(
      db, "select avg(t) from (values ('infinity'::timestamp), ('-infinity'::timestamp)) t(t)",
    ),
    content="NULL",
  )
  // A unit whose AVG is not implemented still says so instead of guessing a unit.
  inspect(
    list_run(db, "select avg(t) from (values (timestamp_s '2021-01-01')) t(t)"),
    content="ERROR[not_supported]",
  )
}

///|
/// Cross-unit and zone casts between temporal VALUES (not text), measured on 2.0.1 with the
/// session zone fixed to UTC.
///
/// The unit rule is round-half-away-from-zero in BOTH directions, which the pre-epoch values
/// pin: -0.5 s becomes -1 second while -0.499999 s becomes 0. TIMESTAMPTZ is stored as UTC
/// micros, so in this engine's fixed UTC session its cast to TIMESTAMP is the identity.
test "temporal: cross-unit and zone casts" {
  let db = Database::new()
  // TIMESTAMP -> TIMESTAMP_S rounds half away from zero, positive and negative.
  inspect(
    list_run(db, "select TIMESTAMP '2020-01-01 00:00:00.5'::TIMESTAMP_S"),
    content="2020-01-01 00:00:01",
  )
  inspect(
    list_run(db, "select TIMESTAMP '2020-01-01 00:00:00.499999'::TIMESTAMP_S"),
    content="2020-01-01 00:00:00",
  )
  inspect(
    list_run(db, "select TIMESTAMP '1969-12-31 23:59:59.5'::TIMESTAMP_S"),
    content="1969-12-31 23:59:59",
  )
  inspect(
    list_run(db, "select TIMESTAMP '1969-12-31 23:59:59.500001'::TIMESTAMP_S"),
    content="1970-01-01 00:00:00",
  )
  // The same rule at the millisecond boundary.
  inspect(
    list_run(db, "select TIMESTAMP '2020-01-01 00:00:00.0005'::TIMESTAMP_MS"),
    content="2020-01-01 00:00:00.001",
  )
  inspect(
    list_run(db, "select TIMESTAMP '2020-01-01 00:00:00.000499'::TIMESTAMP_MS"),
    content="2020-01-01 00:00:00",
  )
  // TIMESTAMP -> TIMESTAMP_NS scales exactly, and TIMESTAMP_NS -> TIMESTAMP rounds at micros.
  inspect(
    list_run(db, "select TIMESTAMP '2020-01-01'::TIMESTAMP_NS"),
    content="2020-01-01 00:00:00",
  )
  inspect(
    list_run(
      db, "select TIMESTAMP_NS '1969-12-31 23:59:59.999999500'::TIMESTAMP",
    ),
    content="1969-12-31 23:59:59.999999",
  )
  inspect(
    list_run(
      db, "select TIMESTAMP_NS '1970-01-01 00:00:00.000000500'::TIMESTAMP",
    ),
    content="1970-01-01 00:00:00.000001",
  )
  // The other storage units convert to TIMESTAMP by scaling up.
  inspect(
    list_run(db, "select TIMESTAMP_S '2020-01-01 00:00:01'::TIMESTAMP"),
    content="2020-01-01 00:00:01",
  )
  inspect(
    list_run(db, "select TIMESTAMP_MS '2020-01-01 00:00:00.123'::TIMESTAMP"),
    content="2020-01-01 00:00:00.123",
  )
  // A DATE is midnight, and a zone-aware type keeps the written offset only when the target is
  // the SAME zone-aware type; a TIME adopts the session zone (UTC here).
  inspect(
    list_run(db, "select DATE '2020-01-01'::TIMESTAMP"),
    content="2020-01-01 00:00:00",
  )
  inspect(
    list_run(db, "select TIMESTAMP '2020-01-01'::TIMESTAMPTZ"),
    content="2020-01-01 00:00:00+00",
  )
  inspect(
    list_run(db, "select TIMESTAMPTZ '2021-08-20 01:00:00+00'::TIMESTAMP"),
    content="2021-08-20 01:00:00",
  )
  inspect(list_run(db, "select TIME '15:00:37'::TIMETZ"), content="15:00:37+00")
  inspect(list_run(db, "select TIMETZ '15:00:37+05'::TIME"), content="15:00:37")
  inspect(
    list_run(db, "select TIME '15:00:37.123456'::TIME_NS"),
    content="15:00:37.123456",
  )
  // TIMESTAMP -> TIME is the one measured cross-FAMILY cast: the time of day, floor modulo the
  // day (see the dedicated test below). The other cross-family sources stay refused.
  inspect(
    list_run(db, "select TIMESTAMP '2020-01-01'::TIME"),
    content="00:00:00",
  )
  inspect(
    list_run(db, "select DATE '2020-01-01'::TIME"),
    content="ERROR[not_supported]",
  )
}

///|
/// DuckDB's ` (BC)` date suffix.
///
/// Oracle-measured on 2.0.1: the written year N is the astronomical year `1 - N`, so
/// `0001-01-01 (BC)` is astronomical year 0 -- the same day as a plain `0000-01-01` -- and
/// `0002-01-01 (BC)` is year -1. The suffix needs its leading space and both parentheses, and
/// its letters are case-insensitive. `TIMESTAMP '290309-12-22 (BC) 00:00:00'` is a FINITE
/// timestamp near the bottom of the microsecond range (epoch micros -9223372022400000000), so
/// it is not a stand-in for `-infinity`; its average with `-infinity` is `-infinity` only
/// because one infinite operand dominates.
test "temporal: the (BC) suffix parses and renders as a finite BC instant" {
  let db = Database::new()
  inspect(
    list_run(db, "select DATE '0001-01-01 (BC)'"),
    content="0001-01-01 (BC)",
  )
  inspect(
    list_run(db, "select DATE '0001-01-01 (bc)'"),
    content="0001-01-01 (BC)",
  )
  inspect(
    list_run(db, "select DATE '0002-01-01 (BC)'"),
    content="0002-01-01 (BC)",
  )
  // A plain year 0 is the same day and renders as 1 BC.
  inspect(list_run(db, "select DATE '0000-01-01'"), content="0001-01-01 (BC)")
  // The suffix survives the CAST path as well as the literal path.
  inspect(
    list_run(db, "select '0001-01-01 (BC)'::DATE"),
    content="0001-01-01 (BC)",
  )
  inspect(
    list_run(db, "select TIMESTAMP '0001-01-01 (BC) 12:00:00'"),
    content="0001-01-01 (BC) 12:00:00",
  )
  inspect(
    list_run(db, "select '0001-01-01 (BC) 12:00:00'::TIMESTAMP"),
    content="0001-01-01 (BC) 12:00:00",
  )
  // Crossing year zero forward leaves the BC era.
  inspect(
    list_run(db, "select DATE '0001-12-31 (BC)' + INTERVAL '1 day'"),
    content="0001-01-01 00:00:00",
  )
  inspect(
    list_run(db, "select DATE '0001-01-01 (BC)' + INTERVAL '365 days'"),
    content="0001-12-31 (BC) 00:00:00",
  )
  // The corpus case: the finite BC extreme is NOT the -infinity sentinel, yet averaging it with
  // -infinity answers -infinity.
  inspect(
    list_run(
      db, "select TIMESTAMP '290309-12-22 (BC) 00:00:00' = '-infinity'::TIMESTAMP",
    ),
    content="false",
  )
  inspect(
    list_run(
      db, "select avg(ts)::VARCHAR from (values ('-infinity'::TIMESTAMP), (TIMESTAMP '290309-12-22 (BC) 00:00:00')) t(ts)",
    ),
    content="-infinity",
  )
  // Malformed spellings and out-of-range BC instants are conversion errors, so TRY_CAST nulls.
  inspect(
    list_run(db, "select try_cast('0001-01-01(BC)' as date) is null"),
    content="true",
  )
  inspect(
    list_run(db, "select try_cast('0001-01-01 BC' as date) is null"),
    content="true",
  )
  inspect(
    list_run(
      db, "select try_cast('0001-01-01 (BC)12:00:00' as timestamp) is null",
    ),
    content="true",
  )
  inspect(
    list_run(
      db, "select try_cast('294247-01-10 (BC) 00:00:00' as timestamp) is null",
    ),
    content="true",
  )
}

///|
/// `TIMESTAMP::TIME` is the time of day, FLOOR modulo one day, with the sub-second part kept.
///
/// Measured on 2.0.1: a value one microsecond before the epoch is 23:59:59.999999 (a truncating
/// modulo would answer 00:00:00), a value at 1969-12-31 23:59:59.5 is 23:59:59.5, and the largest
/// finite TIMESTAMP keeps its .999999. An infinite TIMESTAMP is a Conversion error because TIME
/// has no infinity at all. DATE and TIMESTAMPTZ sources are DuckDB's own
/// "Unimplemented type for cast", kept here as the named refusal.
test "temporal: TIMESTAMP to TIME is floor modulo the day" {
  let db = Database::new()
  inspect(
    list_run(db, "select '2024-11-01 12:34:56.789012'::TIMESTAMP::TIME"),
    content="12:34:56.789012",
  )
  inspect(
    list_run(db, "select typeof('2024-11-01 12:34:56'::TIMESTAMP::TIME)"),
    content="TIME",
  )
  inspect(
    list_run(db, "select '1969-12-31 23:59:59.999999'::TIMESTAMP::TIME"),
    content="23:59:59.999999",
  )
  inspect(
    list_run(db, "select '1969-12-31 23:59:59.5'::TIMESTAMP::TIME"),
    content="23:59:59.5",
  )
  inspect(
    list_run(db, "select '1969-12-31 00:00:00'::TIMESTAMP::TIME"),
    content="00:00:00",
  )
  inspect(
    list_run(db, "select '9999-12-31 23:59:59.999999'::TIMESTAMP::TIME"),
    content="23:59:59.999999",
  )
  inspect(
    list_run(db, "select 'infinity'::TIMESTAMP::TIME"),
    content="ERROR[conversion]",
  )
  inspect(
    list_run(db, "select '-infinity'::TIMESTAMP::TIME"),
    content="ERROR[conversion]",
  )
  inspect(
    list_run(db, "select DATE '2024-11-01'::TIME"),
    content="ERROR[not_supported]",
  )
  inspect(
    list_run(db, "select TIMESTAMPTZ '2024-11-01 12:34:56+05'::TIME"),
    content="ERROR[not_supported]",
  )
}

///|
/// `AVG(TIME)` and `AVG(TIMETZ)` keep the argument's type and use DuckDB's integer average:
/// `q = trunc(sum / n)`, `r = sum % n`, `answer = q + (r > n / 2)`.
///
/// The TIME values are microseconds of the day, measured on 2.0.1 (sum 2 over 3 rounds up to
/// 1 us; sum 3 over 2 does not). TIMETZ normalises each written (local time, offset) pair to
/// UTC before averaging: the corpus' own test_avg case inserts eleven values plus a NULL and
/// expects `14:44:56.193041+00`, and the answer's offset is the normalised +00.
test "temporal: AVG keeps TIME and TIMETZ and rounds like DuckDB" {
  let db = Database::new()
  inspect(
    list_run(db, "select typeof(avg(t)) from (values (time '00:00:00')) t(t)"),
    content="TIME",
  )
  inspect(
    list_run(
      db, "select avg(t) from (values (time '00:00:00'), (time '00:00:00'), (time '00:00:00.000002')) t(t)",
    ),
    content="00:00:00.000001",
  )
  inspect(
    list_run(
      db, "select avg(t) from (values (time '00:00:00.000001'), (time '00:00:00.000002')) t(t)",
    ),
    content="00:00:00.000001",
  )
  inspect(
    list_run(
      db, "select avg(t) from (values (time '23:59:59.999999'), (time '23:59:59.999999'), (time '00:00:00')) t(t)",
    ),
    content="15:59:59.999999",
  )
  inspect(
    list_run(db, "select avg(t) from (values (null::time)) t(t)"),
    content="NULL",
  )
  inspect(
    list_run(db, "create table timetzs (ttz timetz)"),
    content="(no rows)",
  )
  inspect(
    list_run(
      db, "insert into timetzs values (null), ('00:00:00+1559'), ('00:00:00+1558'), ('02:30:00'), ('02:30:00+04'), ('02:30:00+04:30'), ('02:30:00+04:30:45'), ('16:15:03.123456'), ('02:30:00+1200'), ('02:30:00-1200'), ('24:00:00-1558'), ('24:00:00-1559')",
    ),
    content="(no rows)",
  )
  inspect(
    list_run(db, "select avg(ttz) from timetzs"),
    content="14:44:56.193041+00",
  )
  inspect(
    list_run(db, "select typeof(avg(ttz)) from timetzs"),
    content="TIME WITH TIME ZONE",
  )
  // A single normalised value wraps into [00:00, 24:00): 00:00:00+15:59 is 08:01 UTC and
  // 24:00:00-15:59 is 15:59 UTC.
  inspect(
    list_run(
      db, "select avg(t) from (values ('00:00:00+1559'::timetz), ('24:00:00-1559'::timetz)) t(t)",
    ),
    content="12:00:00+00",
  )
}

///|
/// `make_timestamp_ns(BIGINT) -> TIMESTAMP_NS` and `epoch_ns(TIMESTAMP | TIMESTAMP_NS) ->
/// BIGINT`, measured on 2.0.1 (the lttb corpus step needs both).
///
/// The nanosecond round trip is exact, a TIMESTAMP widens by 1000, an infinite value of either
/// family has no count and answers NULL, and the argument types outside the measured overloads
/// are the binder error DuckDB raises (HUGEINT) or a named refusal in the wrong unit (DATE).
test "temporal: make_timestamp_ns and epoch_ns" {
  let db = Database::new()
  inspect(
    list_run(db, "select typeof(make_timestamp_ns(0))"),
    content="TIMESTAMP_NS",
  )
  inspect(
    list_run(db, "select make_timestamp_ns(1577836800000000123)"),
    content="2020-01-01 00:00:00.000000123",
  )
  inspect(
    list_run(db, "select epoch_ns(make_timestamp_ns(1577836800000000123))"),
    content="1577836800000000123",
  )
  inspect(
    list_run(db, "select epoch_ns(TIMESTAMP '2020-01-01')"),
    content="1577836800000000000",
  )
  inspect(
    list_run(
      db, "select epoch_ns('infinity'::TIMESTAMP), epoch_ns('infinity'::TIMESTAMP_NS)",
    ),
    content="NULL | NULL",
  )
  inspect(list_run(db, "select make_timestamp_ns(null)"), content="NULL")
  inspect(
    list_run(db, "select make_timestamp_ns(1::HUGEINT)"),
    content="ERROR[binder]",
  )
  inspect(
    list_run(db, "select epoch_ns(DATE '2020-01-01')"),
    content="ERROR[not_supported]",
  )
  inspect(
    list_run(db, "select epoch_ns('2020-01-01')"),
    content="ERROR[binder]",
  )
}

///|
/// TIMESTAMP -> DATE is the FLOOR day of the UTC instant (the engine's fixed session zone), so
/// a pre-epoch evening belongs to the previous date; TIMESTAMPTZ and the unit-specific kinds
/// convert through the same instant. Measured on 2.0.1.
test "temporal: TIMESTAMP to DATE is the floor day of the instant" {
  let db = Database::new()
  inspect(
    list_run(
      db, "select '1969-12-31 23:00:00'::TIMESTAMP::DATE, '1970-01-01 00:00:00'::TIMESTAMP::DATE, '2020-01-01 12:00:00'::TIMESTAMP::DATE",
    ),
    content="1969-12-31 | 1970-01-01 | 2020-01-01",
  )
  inspect(
    list_run(
      db, "select '1969-12-31 23:00:00'::TIMESTAMPTZ::DATE, '2020-01-01 23:59:59'::TIMESTAMP::TIMESTAMP_NS::DATE, '2020-01-01 00:00:01'::TIMESTAMP::TIMESTAMP_S::DATE",
    ),
    content="1969-12-31 | 2020-01-01 | 2020-01-01",
  )
  // The corpus's two shapes: a DATE column inserted from DATE + INTERVAL (a TIMESTAMP), and
  // AVG over a TIMESTAMP cast to DATE (DuckDB averages dates as timestamps at midnight).
  inspect(list_run(db, "create table date_ins (d date)"), content="(no rows)")
  inspect(
    list_run(
      db, "insert into date_ins select date '2020-01-01' + interval (r*7) day from range(3) t(r)",
    ),
    content="(no rows)",
  )
  inspect(
    list_run(db, "select d from date_ins order by d"),
    content="2020-01-01\n2020-01-08\n2020-01-15",
  )
  inspect(
    list_run(
      db, "select avg(d::DATE) from (values ('2020-01-01'::timestamp), ('2020-01-03'::timestamp)) t(d)",
    ),
    content="2020-01-02 00:00:00",
  )
}
