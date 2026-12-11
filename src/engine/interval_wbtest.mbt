///|
/// Parse an interval text and render the result, so a refusal is visible as a word.
fn parsed_interval_text(text : String) -> String {
  match parse_interval_literal(text) {
    Some(value) => value.to_text()
    None => "REFUSED"
  }
}

///|
/// The interval text forms DuckDB accepts that this parser implements.
///
/// Every expectation here was checked against the installed DuckDB 2.0.1 CLI, including the
/// PostgreSQL `@` and `ago` forms the upstream corpus inserts.
test "interval text parser matches duckdb for the implemented forms" {
  inspect(parsed_interval_text("1 day"), content="1 day")
  inspect(parsed_interval_text("30 days"), content="30 days")
  inspect(parsed_interval_text("2 hours"), content="02:00:00")
  inspect(
    parsed_interval_text("1 day 2 hours 3 minutes 4 seconds"),
    content="1 day 02:03:04",
  )
  inspect(parsed_interval_text("@ 1 minute"), content="00:01:00")
  inspect(parsed_interval_text("@ 5 hour"), content="05:00:00")
  inspect(parsed_interval_text("@ 10 day"), content="10 days")
  inspect(parsed_interval_text("@ 34 year"), content="34 years")
  inspect(parsed_interval_text("@ 3 months"), content="3 months")
  inspect(parsed_interval_text("@ 14 seconds ago"), content="-00:00:14")
  inspect(parsed_interval_text("6 years"), content="6 years")
  inspect(parsed_interval_text("5 months"), content="5 months")
  inspect(
    parsed_interval_text("5 months 12 hours"),
    content="5 months 12:00:00",
  )
  inspect(parsed_interval_text("1 week"), content="7 days")
  inspect(parsed_interval_text("14 months"), content="1 year 2 months")
  inspect(parsed_interval_text("-14 months"), content="-1 year -2 months")
  inspect(parsed_interval_text("-1 day"), content="-1 day")
  inspect(parsed_interval_text("1 day -2 hours"), content="1 day -02:00:00")
  inspect(parsed_interval_text("1 day 1 hour ago"), content="-1 day -01:00:00")
  // The sign belongs to the whole time: -02:03:04 is not -2h + 3m + 4s.
  inspect(parsed_interval_text("-02:03:04"), content="-02:03:04")
  inspect(parsed_interval_text("1 day -02:03:04"), content="1 day -02:03:04")
  inspect(parsed_interval_text("02:03"), content="02:03:00")
  inspect(parsed_interval_text("1:2:3"), content="01:02:03")
  inspect(parsed_interval_text("1 day 02:03:04"), content="1 day 02:03:04")
  inspect(parsed_interval_text("  1   day  "), content="1 day")
  inspect(parsed_interval_text("1 DAY"), content="1 day")
  inspect(parsed_interval_text("0 seconds"), content="00:00:00")
  inspect(parsed_interval_text("1 second"), content="00:00:01")
  inspect(parsed_interval_text("1"), content="00:00:01")
  // DuckDB 2.0.1 rejects this SQL-standard spelling when casting from a string, so accepting
  // it would be a deviation rather than compatibility.
  inspect(parsed_interval_text("1-2"), content="REFUSED")
  // A fraction of a unit is applied to the NEXT SMALLER field, in exact decimal arithmetic:
  // 1.5 days is 12 hours, 1.5 months is 15 days and 1.5 years is 6 months. Every expectation
  // here was checked against DuckDB 2.0.1, including the rounding direction.
  inspect(parsed_interval_text("1.5 days"), content="1 day 12:00:00")
  inspect(parsed_interval_text("1.5 months"), content="1 month 15 days")
  inspect(parsed_interval_text("1.5 years"), content="1 year 6 months")
  inspect(parsed_interval_text("1.5 seconds"), content="00:00:01.5")
  inspect(parsed_interval_text("1.5 weeks"), content="10 days 12:00:00")
  inspect(parsed_interval_text("1.5 hours"), content="01:30:00")
  // The whole and the fraction of a negative quantity share a sign.
  inspect(parsed_interval_text("-1.5 days"), content="-1 day -12:00:00")
  inspect(parsed_interval_text("-1.5 seconds"), content="-00:00:01.5")
  // The conversion rounds to the microsecond, half away from zero: 77.76 us becomes 78 us.
  inspect(parsed_interval_text("0.0000000009 days"), content="00:00:00.000078")
  inspect(parsed_interval_text("1.9999999 seconds"), content="00:00:02")
  // Fractional seconds are accepted and TRUNCATED to microseconds (oracle: .1234567 keeps
  // .123456); the ten-digit-hour round trip depends on this form.
  inspect(parsed_interval_text("00:00:00.5"), content="00:00:00.5")
  inspect(parsed_interval_text("00:00:00.1234567"), content="00:00:00.123456")
  inspect(
    parsed_interval_text("2562047788:00:54.775807"),
    content="2562047788:00:54.775807",
  )
  // INT64_MIN is representable and renders without overflowing the magnitude.
  inspect(
    parsed_interval_text("-2562047788:00:54.775808"),
    content="-2562047788:00:54.775808",
  )
  // One microsecond past INT64 (either direction) is out of range, not wrapped.
  inspect(parsed_interval_text("2562047788:00:54.775808"), content="REFUSED")
  inspect(parsed_interval_text("-2562047788:00:54.775809"), content="REFUSED")
  // The microsecond unit maps onto the stored field exactly.
  inspect(parsed_interval_text("1 microseconds"), content="00:00:00.000001")
  inspect(parsed_interval_text("1500 microseconds"), content="00:00:00.0015")
  inspect(parsed_interval_text("+1 day"), content="REFUSED")
  inspect(parsed_interval_text("1 fortnight"), content="REFUSED")
  inspect(parsed_interval_text("ago"), content="REFUSED")
  inspect(parsed_interval_text(""), content="REFUSED")
}

///|
/// Rendering follows DuckDB 2.0.1: fields are not renormalised, signs stay per field, a
/// fractional second keeps six digits with trailing zeros trimmed, and zero is `00:00:00`.
test "interval rendering matches duckdb" {
  inspect(Interval::zero().to_text(), content="00:00:00")
  inspect(
    Interval::{ months: 13, days: 0, micros: 0, }.to_text(),
    content="1 year 1 month",
  )
  inspect(
    Interval::{ months: -13, days: 0, micros: 0, }.to_text(),
    content="-1 year -1 month",
  )
  inspect(
    Interval::{ months: 0, days: -1, micros: 7200000000L, }.to_text(),
    content="-1 day 02:00:00",
  )
  inspect(
    Interval::{ months: 0, days: 1, micros: -7200000000L, }.to_text(),
    content="1 day -02:00:00",
  )
  inspect(
    Interval::{ months: 0, days: 0, micros: -500000L, }.to_text(),
    content="-00:00:00.5",
  )
  inspect(
    Interval::{ months: 0, days: 0, micros: 1000001L, }.to_text(),
    content="00:00:01.000001",
  )
  inspect(
    Interval::{ months: 0, days: 0, micros: 1100000L, }.to_text(),
    content="00:00:01.1",
  )
  // Hours are not folded into days: DuckDB prints `25:00:00`, not `1 day 01:00:00`.
  inspect(
    Interval::{ months: 0, days: 0, micros: 90000000000L, }.to_text(),
    content="25:00:00",
  )
}

///|
/// INTERVAL order normalises a month to 30 days and folds days with microseconds, while storage
/// and rendering never normalise. Arithmetic is fieldwise, and DATE/TIME/TIMESTAMP/TIMETZ
/// combinations follow DuckDB's field order. Every value is oracle-checked on 2.0.1.
test "interval comparison, arithmetic, casts and normalisation match duckdb" {
  let db = Database::new()
  let cases : Array[(String, String)] = [
    ("SELECT INTERVAL '30' DAY = INTERVAL '1' MONTH", "true"),
    ("SELECT INTERVAL '30' DAY > INTERVAL '1' MONTH", "false"),
    ("SELECT INTERVAL '31' DAY > INTERVAL '1' MONTH", "true"),
    ("SELECT INTERVAL '1' HOUR < INTERVAL '1' DAY", "true"),
    (
      "SELECT INTERVAL '1' DAY - INTERVAL '1' HOUR = INTERVAL '23' HOURS", "true",
    ),
    (
      "SELECT (INTERVAL '1 month' - INTERVAL '4 days')::VARCHAR", "1 month -4 days",
    ),
    ("SELECT (INTERVAL '1 day' + INTERVAL '2 days')::VARCHAR", "3 days"),
    (
      "SELECT (INTERVAL '2 months' - INTERVAL '40 days')::VARCHAR", "2 months -40 days",
    ),
    // A VARCHAR beside an INTERVAL is cast to INTERVAL for the comparison.
    ("SELECT INTERVAL '30' DAY = '30 days'", "true"),
    // Days and months are only normalised by the explicit function.
    ("SELECT (INTERVAL '1 day 25 hours')::VARCHAR", "1 day 25:00:00"),
    (
      "SELECT normalized_interval(INTERVAL '1 day 25 hours')::VARCHAR", "2 days 01:00:00",
    ),
    (
      "SELECT normalized_interval(INTERVAL '2147483647 days')::VARCHAR", "5965232 years 4 months 7 days",
    ),
    (
      "SELECT normalized_interval(INTERVAL '-2147483648 months -2147483648 days -9223372036854775807 microseconds')::VARCHAR",
      "-178956970 years -8 months -2147483648 days -2562047788:00:54.775808",
    ),
    // DATE becomes TIMESTAMP; the month step clamps the day to the target month's length.
    (
      "SELECT (DATE '2024-01-31' + INTERVAL 1 MONTH)::VARCHAR", "2024-02-29 00:00:00",
    ),
    (
      "SELECT (TIMESTAMP '2024-03-31 00:00:00' - INTERVAL 1 MONTH)::VARCHAR", "2024-02-29 00:00:00",
    ),
    (
      "SELECT (TIMESTAMP '2024-01-31 12:00:00' + INTERVAL '1 month 2 days 3 hours')::VARCHAR",
      "2024-03-02 15:00:00",
    ),
    // TIME arithmetic uses only the interval's time part and wraps modulo one day.
    ("SELECT (TIME '00:30:00' - INTERVAL '1 hour')::VARCHAR", "23:30:00"),
    ("SELECT (TIME '12:00:00' + INTERVAL '25 hours')::VARCHAR", "13:00:00"),
    ("SELECT (TIME '12:00:00' - INTERVAL '1 day')::VARCHAR", "12:00:00"),
    // The ten-digit-hour round trip, including INT64_MIN microseconds.
    (
      "SELECT to_microseconds(9223372036854775807)::VARCHAR", "2562047788:00:54.775807",
    ),
    (
      "SELECT to_microseconds(-9223372036854775807 - 1)::VARCHAR", "-2562047788:00:54.775808",
    ),
    // DISTINCT keeps the RAW fields: 30 days and 1 month are different stored intervals even
    // though they compare equal for ordering.
    (
      "SELECT DISTINCT i::VARCHAR FROM (VALUES (INTERVAL '30 days'), (INTERVAL '1 month')) t(i) ORDER BY 1",
      "1 month ; 30 days",
    ),
  ]
  for entry in cases {
    let (sql, expected) = entry
    inspect(text_of(run(db, sql)), content=expected)
  }
}

///|
test "interval: parses bare fractional seconds and extended hours" {
  let db = Database::new()
  inspect(
    text_of(
      db
      .execute("SELECT '876:54:32.101234'::INTERVAL, '47.210'::INTERVAL")
      .unwrap(),
    ),
    content="876:54:32.101234|00:00:47.21",
  )
}
