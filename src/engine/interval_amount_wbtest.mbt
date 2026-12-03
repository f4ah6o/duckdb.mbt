///|
/// Run one statement and render its result as canonical text, or its error category.
fn interval_amount_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_canonical_string())
          }
          rows.push(cells.join(" | "))
        }
      }
      if rows.length() == 0 {
        "(no rows)"
      } else {
        rows.join(" / ")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `INTERVAL (expr) unit`: an interval whose amount is computed per row.
///
/// Every expectation was measured on libduckdb 2.0.1. The rules are the storage fields':
/// a month/day/hour field is an integer, so the amount is TRUNCATED toward zero before it is
/// multiplied (`(1.9) YEAR` is 12 months, `(1.9) HOUR` is 1 hour); the microsecond field keeps
/// a fraction (`(1.9) SECOND` is 1.9 s) and rounds half to even. Years fold into months and
/// weeks into days, as DuckDB stores them.
test "interval from a computed amount: units and truncation" {
  let db = Database::new()
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (i) HOUR, INTERVAL (i) DAY, INTERVAL (i) MONTH, INTERVAL (i) YEAR, INTERVAL (i) MINUTE, INTERVAL (i) SECOND, INTERVAL (i) MILLISECOND, INTERVAL (i) MICROSECOND, INTERVAL (i) WEEK, INTERVAL (i) QUARTER FROM (VALUES (1),(-1),(2)) t(i)",
    ),
    content="01:00:00 | 1 day | 1 month | 1 year | 00:01:00 | 00:00:01 | 00:00:00.001 | 00:00:00.000001 | 7 days | 3 months / -01:00:00 | -1 day | -1 month | -1 year | -00:01:00 | -00:00:01 | -00:00:00.001 | -00:00:00.000001 | -7 days | -3 months / 02:00:00 | 2 days | 2 months | 2 years | 00:02:00 | 00:00:02 | 00:00:00.002 | 00:00:00.000002 | 14 days | 6 months",
  )
  // The truncated amount is what multiplies: 1.9 years is 12 months, not 22 or 23.
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (1.9) YEAR, INTERVAL (1.9) MONTH, INTERVAL (1.9) WEEK, INTERVAL (1.9) DAY, INTERVAL (1.9) HOUR, INTERVAL (1.9) MINUTE, INTERVAL (1.9) QUARTER",
    ),
    content="1 year | 1 month | 7 days | 1 day | 01:00:00 | 00:01:00 | 3 months",
  )
  // A negative amount truncates toward zero, so -1.9 hours is -1 hour.
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (-1.9) HOUR, INTERVAL (-2.5) DAY"),
    content="-01:00:00 | -2 days",
  )
  // DECADE, CENTURY and MILLENNIUM fold into months at 120, 1200 and 12000.
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (1.9) DECADE, INTERVAL (1.9) CENTURY, INTERVAL (1.9) MILLENNIUM",
    ),
    content="10 years | 100 years | 1000 years",
  )
  // The amount is a per-row expression, not a literal: a column, a negation and arithmetic all
  // work, and so does a timestamp plus the result.
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (-i) HOUR FROM range(3) t(i)"),
    content="00:00:00 / -01:00:00 / -02:00:00",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (i * i) DAY FROM range(3) t(i)"),
    content="00:00:00 / 1 day / 4 days",
  )
  inspect(
    interval_amount_run(
      db, "SELECT TIMESTAMP '2020-01-01' + INTERVAL (i) HOUR FROM range(3) t(i)",
    ),
    content="2020-01-01 00:00:00 / 2020-01-01 01:00:00 / 2020-01-01 02:00:00",
  )
  // A NULL amount is a NULL interval, and the type is INTERVAL whichever row it came from.
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (i) HOUR FROM (VALUES (NULL)) t(i)",
    ),
    content="NULL",
  )
  inspect(
    interval_amount_run(
      db, "SELECT typeof(INTERVAL (i) HOUR) FROM range(1) t(i)",
    ),
    content="INTERVAL",
  )
}

///|
/// The microsecond field keeps the fraction and rounds HALF TO EVEN.
///
/// Measured on 2.0.1: 0.0000025 s is 2 microseconds and 0.0000045 s is 4, which is what rules
/// out half-away-from-zero; 2.9999999 s is 3000000, which rules out truncation. MICROSECOND is
/// the exception: its amount is truncated (`(1.5) MICROSECOND` is 1).
test "interval from a computed amount: the microsecond field rounds half to even" {
  let db = Database::new()
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (0.0000025) SECOND, INTERVAL (0.0000045) SECOND, INTERVAL (2.9999999) SECOND, INTERVAL (0.1234567) SECOND, INTERVAL (1.0000005) SECOND",
    ),
    content="00:00:00.000002 | 00:00:00.000004 | 00:00:03 | 00:00:00.123457 | 00:00:01.000001",
  )
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (0.0025) MILLISECOND, INTERVAL (0.0045) MILLISECOND",
    ),
    content="00:00:00.000002 | 00:00:00.000004",
  )
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (1.5) MICROSECOND, INTERVAL (2.5) MICROSECOND, INTERVAL (-1.5) MICROSECOND",
    ),
    content="00:00:00.000001 | 00:00:00.000002 | -00:00:00.000001",
  )
}

///|
/// A field that does not fit is an ERROR, never a wrapped value.
///
/// The truncated amount is checked against INT32 first for the month/day fields (that is the
/// DOUBLE conversion error), and a product that leaves the field is DuckDB's out-of-range
/// rejection. The microsecond field is INT64 and is checked the same way.
test "interval from a computed amount: overflow is refused" {
  let db = Database::new()
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (2147483648) MONTH"),
    content="ERROR[conversion]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (2147483648) DAY"),
    content="ERROR[conversion]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (9223372036854775807) MICROSECOND"),
    content="ERROR[conversion]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (200000000) YEAR"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (400000000) WEEK"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (2562047789) HOUR"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (9223372036854775) SECOND"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL (1e19) HOUR"),
    content="ERROR[conversion]",
  )
  // The boundaries themselves are answered: 2147483647 months, 2562047788 hours and 306783378
  // weeks all fit.
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL (2147483647) MONTH, INTERVAL (2562047788) HOUR, INTERVAL (306783378) WEEK",
    ),
    content="178956970 years 7 months | 2562047788:00:00 | 2147483646 days",
  )
}

///|
/// `INTERVAL * INTEGER` is fieldwise and refuses an out-of-range multiplier or product.
///
/// Measured on 2.0.1: the multiplier is cast to INT32, each field scales on its own (1 day 12
/// hours doubled is 2 days 24 hours, NOT 3 days), and a product leaving the field is the
/// interval out-of-range rejection.
test "interval times an integer is fieldwise" {
  let db = Database::new()
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL 1 DAY * 3, 3 * INTERVAL 1 DAY, INTERVAL 1 DAY * -2, INTERVAL 1 MONTH * 13",
    ),
    content="3 days | 3 days | -2 days | 1 year 1 month",
  )
  // The fields do not renormalise: 12 hours doubled does not become another day.
  inspect(
    interval_amount_run(db, "SELECT INTERVAL '1 day 12:00:00' * 2"),
    content="2 days 24:00:00",
  )
  inspect(
    interval_amount_run(db, "SELECT typeof(INTERVAL 1 DAY * 3)"),
    content="INTERVAL",
  )
  inspect(
    interval_amount_run(
      db, "SELECT INTERVAL 1 DAY * (2::BIGINT), INTERVAL 1 DAY * (2::HUGEINT), INTERVAL 1 DAY * NULL",
    ),
    content="2 days | 2 days | NULL",
  )
  // A multiplier outside INT32 is DuckDB's conversion error, not a wrap.
  inspect(
    interval_amount_run(db, "SELECT INTERVAL 1 DAY * 2147483648"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_amount_run(db, "SELECT INTERVAL 2 DAY * 2147483647"),
    content="ERROR[invalid_input]",
  )
  // The DOUBLE multiplier is a different rule in DuckDB (it carries a field's fraction into the
  // next field), so it is refused by name rather than approximated with the integer rule.
  inspect(
    interval_amount_run(db, "SELECT INTERVAL 1 MONTH * 2.5"),
    content="ERROR[not_supported]",
  )
}
