///|
/// Run one statement and render its result as canonical text, or its error category.
fn interval_division_run(db : Database, sql : String) -> String {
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
/// INTERVAL division by a whole number keeps the INTERVAL type and the ordinary field order.
///
/// DuckDB has exactly one division overload for an interval -- `INTERVAL / DOUBLE` -- and casts
/// the right operand to DOUBLE, so an INTEGER divisor is the same computation. Every expectation
/// was checked against the pinned libduckdb 2.0.1 (and the installed 2.0.0 CLI agrees): a
/// fractional month cascades DOWN into days at DuckDB's 30-day month, and a fractional day
/// cascades into microseconds, so `INTERVAL '1 month' / 2` is 15 days rather than a truncated 0
/// months.
test "interval division by an integer matches duckdb" {
  let db = Database::new()
  let cases : Array[(String, String)] = [
    ("SELECT INTERVAL '1 day' / 2", "12:00:00"),
    ("SELECT INTERVAL '1 day' / 3", "08:00:00"),
    ("SELECT INTERVAL '1 day 12:00:00' / 2", "18:00:00"),
    ("SELECT INTERVAL '1 month' / 2", "15 days"),
    ("SELECT INTERVAL '1 month' / 3", "10 days"),
    ("SELECT INTERVAL '2 months' / 3", "20 days"),
    ("SELECT INTERVAL '1 year' / 3", "4 months"),
    ("SELECT INTERVAL '1 month 1 day' / 2", "15 days 12:00:00"),
    ("SELECT INTERVAL '-1 month' / 2", "-15 days"),
    ("SELECT INTERVAL '1 day' / -3", "-08:00:00"),
    ("SELECT INTERVAL '-1 day' / 3", "-08:00:00"),
    ("SELECT INTERVAL '1 microsecond' / 3", "00:00:00"),
    ("SELECT INTERVAL '1 day' / 1e300", "00:00:00"),
    ("SELECT typeof(INTERVAL '1 day' / 2)", "INTERVAL"),
    ("SELECT INTERVAL '1 day' / NULL", "NULL"),
  ]
  for entry in cases {
    let (sql, expected) = entry
    inspect(interval_division_run(db, sql), content=expected)
  }
}

///|
/// The fractional cascade is PostgreSQL's `interval_mul`, which DuckDB runs as
/// `interval * (1 / divisor)`.
///
/// The observable part is TSROUND: the carried seconds are rounded to the MICROSECOND (half to
/// even) before they are added, so `INTERVAL '1 month' / 7` is 4 days 06:51:25.6896 and not the
/// mathematically exact 06:51:25.714285. A non-integer divisor is the same overload. Every
/// expectation was checked against the pinned libduckdb 2.0.1, value field for field.
test "interval division cascades fractional fields exactly" {
  let db = Database::new()
  let cases : Array[(String, String)] = [
    ("SELECT INTERVAL '1 month' / 7", "4 days 06:51:25.6896"),
    ("SELECT INTERVAL '1 month' / 9", "3 days 07:59:59.9712"),
    ("SELECT INTERVAL '1 month' / 11", "2 days 17:27:16.3872"),
    ("SELECT INTERVAL '1 day' / 7", "03:25:42.857143"),
    ("SELECT INTERVAL '1 day' / 2.5", "09:36:00"),
    // The DOUBLE reciprocal of 3 loses the extra 4e-16, so this is exactly a third.
    ("SELECT INTERVAL '1 day' / 3.0000000000000004", "08:00:00"),
    // Microseconds are truncated by the final nearbyint when they are below one.
    ("SELECT INTERVAL '1 day 1 microsecond' / 3", "08:00:00"),
    // The divisor is cast to DOUBLE, so a DECIMAL and a HUGEINT follow the same path.
    ("SELECT INTERVAL '1 day' / 2.0::DECIMAL(4,1)", "12:00:00"),
    ("SELECT INTERVAL '1 day' / 2::HUGEINT", "12:00:00"),
    ("SELECT INTERVAL '1 day' / 2::BIGNUM", "12:00:00"),
  ]
  for entry in cases {
    let (sql, expected) = entry
    inspect(interval_division_run(db, sql), content=expected)
  }
}

///|
/// A zero divisor is the session's decision, exactly as it is for every other division:
/// an invalid-input error by default and NULL when `error_on_division_by_zero=false`.
///
/// The rule is applied per ROW, not per expression: with the setting off, the zero row of a
/// column becomes NULL while the other rows keep their value. `TRY` sees the default error as
/// NULL.
test "interval division by zero follows error_on_division_by_zero" {
  let db = Database::new()
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / 0"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / 0.0"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_division_run(
      db, "SELECT INTERVAL '1 day' / i FROM (VALUES (2),(0)) t(i)",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_division_run(db, "SELECT TRY(INTERVAL '1 day' / 0)"),
    content="NULL",
  )
  ignore(db.execute("SET error_on_division_by_zero=false"))
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / 0"),
    content="NULL",
  )
  inspect(
    interval_division_run(
      db, "SELECT INTERVAL '1 day' / i FROM (VALUES (7),(0),(NULL),(2)) t(i) ORDER BY i NULLS LAST",
    ),
    content="NULL / 12:00:00 / 03:25:42.857143 / NULL",
  )
  ignore(db.execute("RESET error_on_division_by_zero"))
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / 0"),
    content="ERROR[invalid_input]",
  )
}

///|
/// Operand pairs and values DuckDB does not answer, kept refused instead of invented.
///
/// `INTERVAL / INTERVAL` and `INTERVAL / BOOLEAN` have no overload in DuckDB and are binder
/// errors. A VARCHAR divisor is a REAL DuckDB feature (the binder casts a string to DOUBLE), but
/// this engine does not implicitly cast VARCHAR to a number in arithmetic, so it stays a named
/// refusal rather than a wrong value. A product that leaves DuckDB's 32-bit day field or 64-bit
/// microsecond field is DuckDB's "Overflow in INTERVAL division", never a wrapped interval.
test "interval division refuses what duckdb refuses" {
  let db = Database::new()
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / INTERVAL '2 days'"),
    content="ERROR[binder]",
  )
  inspect(
    interval_division_run(db, "SELECT 2 / INTERVAL '1 day'"),
    content="ERROR[binder]",
  )
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / TRUE"),
    content="ERROR[binder]",
  )
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' // 2"),
    content="ERROR[binder]",
  )
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' % 2"),
    content="ERROR[binder]",
  )
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / '2'"),
    content="ERROR[not_supported]",
  )
  inspect(
    interval_division_run(db, "SELECT INTERVAL '2147483647 days' / 0.5"),
    content="ERROR[invalid_input]",
  )
  inspect(
    interval_division_run(db, "SELECT INTERVAL '1 day' / 1e-300"),
    content="ERROR[invalid_input]",
  )
}
