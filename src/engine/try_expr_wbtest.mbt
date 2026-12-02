///|
/// Run one statement and render its result as canonical text, or its error category.
fn try_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_duckdb_string())
          }
          rows.push(cells.join(" | "))
        }
      }
      if rows.length() == 0 {
        "(no rows)"
      } else {
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `TRY(expr)` answers NULL for a runtime VALUE error and keeps the value otherwise. Every
/// expected line is DuckDB 2.0.1's.
test "try: value errors become NULL" {
  let db = Database::new()
  inspect(
    try_run(
      db, "select try(1 // 0), try(1 % 0), try('abc'::integer), try(null)",
    ),
    content="NULL | NULL | NULL | NULL",
  )
  inspect(
    try_run(db, "select try(9223372036854775807::bigint + 1::bigint)"),
    content="NULL",
  )
  // Narrow arithmetic is typed: 2147483647 + 1 overflows INTEGER and is caught.
  inspect(
    try_run(db, "select try(2147483647::integer + 1::integer)"),
    content="NULL",
  )
  inspect(
    try_run(db, "select try(2147483646::integer + 1::integer)"),
    content="2147483647",
  )
  inspect(
    try_run(
      db, "select try(127::tinyint + 1::tinyint), try(126::tinyint + 1::tinyint)",
    ),
    content="NULL | 127",
  )
  // The result keeps the argument's type; TRY is not a cast.
  inspect(try_run(db, "select typeof(try(1)), try(1)"), content="INTEGER | 1")
  // Decimal modulo by zero is a VALUE error (Invalid Input: division by zero), so TRY answers
  // NULL; it is no longer an unimplemented feature. Oracle-checked: decimal_mod.test records
  // TRY(10.0 % 0.0) as NULL.
  inspect(try_run(db, "select try(10.0 % 0.0)"), content="NULL")
  // A missing feature is still NOT turned into NULL: that would dress an unimplemented
  // construct as a value. DECIMAL modulo whose exact result needs more than 38 digits falls
  // back to DOUBLE in DuckDB; this engine refuses that by name, and the refusal propagates.
  inspect(
    try_run(
      db, "select try(10000000000000000000000000000000000001::DECIMAL(38,0) % 0.00000000000000000000000000000000004)",
    ),
    content="ERROR[not_supported]",
  )
}

///|
/// An error on one row must NULL only that row: the error is caught per row, not by abandoning
/// the whole column.
test "try: an error nulls only its own row" {
  let db = Database::new()
  let _ = try_run(db, "create table tt(a integer, b integer)")
  let _ = try_run(db, "insert into tt values (1, 2), (2147483647, -5), (3, 4)")
  inspect(
    try_run(db, "select a, try(b - a) from tt order by a"),
    content="1 | 1\n3 | 1\n2147483647 | NULL",
  )
}

///|
/// The typed integer arithmetic paths are range-checked against the RESULT type, which is what
/// makes TRY see an overflow instead of a wrapped value. Each rule is oracle-checked.
test "integer arithmetic: typed range checks" {
  let db = Database::new()
  inspect(
    try_run(db, "select 1819832341 - (-2039202523)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    try_run(db, "select 127::tinyint + 1::tinyint"),
    content="ERROR[invalid_input]",
  )
  inspect(try_run(db, "select 1::tinyint + 1::tinyint"), content="2")
  // The minimum modulo -1 is 0; the quotient is never formed, so no overflow occurs.
  inspect(
    try_run(db, "select (-9223372036854775808)::bigint % (-1)::bigint"),
    content="0",
  )
  inspect(
    try_run(
      db, "select (-170141183460469231731687303715884105728)::hugeint % (-1)::hugeint",
    ),
    content="0",
  )
  // HUGEINT arithmetic is exact and checked, not refused.
  inspect(
    try_run(
      db, "select typeof(1::hugeint + 1::hugeint), 1::hugeint + 1::hugeint",
    ),
    content="HUGEINT | 2",
  )
  inspect(
    try_run(
      db, "select (170141183460469231731687303715884105727)::hugeint + 1::hugeint",
    ),
    content="ERROR[invalid_input]",
  )
  // DECIMAL division is DOUBLE division, including by zero, exactly as DuckDB answers.
  inspect(try_run(db, "select 5.00 / 2.00, 1.00 / 0.00"), content="2.5 | inf")
}
