///|
/// Run one statement and render its result as canonical text, or its error category.
fn sum_decimal_run(db : Database, sql : String) -> String {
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
        rows.join("\n")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// SUM over DECIMAL is exact, declares DECIMAL(38,s), and refuses to overflow. Every expected
/// value is DuckDB 2.0.1's.
test "sum: decimal is exact and width-checked" {
  let db = Database::new()
  let _ = sum_decimal_run(db, "create table decs(d decimal(10,2))")
  // No rows and only NULLs both answer NULL, not zero.
  inspect(sum_decimal_run(db, "select sum(d) from decs"), content="NULL")
  let _ = sum_decimal_run(db, "insert into decs values (null)")
  inspect(sum_decimal_run(db, "select sum(d) from decs"), content="NULL")
  let _ = sum_decimal_run(db, "insert into decs values (1.25), (2.50)")
  inspect(sum_decimal_run(db, "select sum(d) from decs"), content="3.75")
  inspect(
    sum_decimal_run(db, "select typeof(sum(d)) from decs"),
    content="DECIMAL(38,2)",
  )
  // A DECIMAL(38,0) sum that needs 39 digits is an overflow error, never a truncation.
  inspect(
    sum_decimal_run(
      db, "select sum(x) from (values (99999999999999999999999999999999999999::DECIMAL(38,0)), (1::DECIMAL(38,0))) t(x)",
    ),
    content="ERROR[invalid_input]",
  )
  // The same shape with room left keeps every digit, including a negative addend.
  inspect(
    sum_decimal_run(
      db, "select sum(x) from (values (99999999999999999999999999999999999999::DECIMAL(38,0)), (-1::DECIMAL(38,0))) t(x)",
    ),
    content="99999999999999999999999999999999999998",
  )
  // A wide scale is carried through unchanged.
  inspect(
    sum_decimal_run(
      db, "select sum(x) from (values (9999999999999999999999999999999999.9999::DECIMAL(38,4))) t(x)",
    ),
    content="9999999999999999999999999999999999.9999",
  )
}
