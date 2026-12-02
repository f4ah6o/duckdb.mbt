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
  inspect(parsed_interval_text("1"), content="REFUSED")
  // DuckDB 2.0.1 rejects this SQL-standard spelling when casting from a string, so accepting
  // it would be a deviation rather than compatibility.
  inspect(parsed_interval_text("1-2"), content="REFUSED")
  // Fractional quantities need a remainder rule per field; refused rather than truncated.
  inspect(parsed_interval_text("1.5 days"), content="REFUSED")
  inspect(parsed_interval_text("00:00:00.5"), content="REFUSED")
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
