///|
/// Run one statement and render its result as canonical text, or its error category.
fn histogram_bin_run(db : Database, sql : String) -> String {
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
      rows.join("\n")
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `is_histogram_other_bin(x)`: whether x is the sentinel histogram() uses for its "other"
/// bucket.
///
/// Every expectation here was recorded from libduckdb 2.0.1. The sentinel is the type's MAXIMUM
/// for integral types and for DECIMAL(p,s) (p nines at the scale); FLOAT/DOUBLE, VARCHAR,
/// BOOLEAN, DATE, TIMESTAMP, INTERVAL, BLOB and LIST have no sentinel, so no value of theirs is
/// the other bin -- but a NULL value still answers NULL.
test "is_histogram_other_bin: the sentinel is the type maximum" {
  let db = Database::new()
  // The ingested corpus step: a BIGINT column with a NULL in it.
  inspect(
    histogram_bin_run(
      db, "select is_histogram_other_bin(x::BIGINT) from (values (1), (null)) t(x)",
    ),
    content="false\nNULL",
  )
  inspect(
    histogram_bin_run(
      db, "select is_histogram_other_bin(1::INTEGER), is_histogram_other_bin(2147483647::INTEGER), is_histogram_other_bin(127::TINYINT), is_histogram_other_bin(32767::SMALLINT)",
    ),
    content="false | true | true | true",
  )
  inspect(
    histogram_bin_run(
      db, "select is_histogram_other_bin(9223372036854775807::BIGINT), is_histogram_other_bin(9223372036854775806::BIGINT)",
    ),
    content="true | false",
  )
  // DECIMAL(4,1) holds four digits at scale one, so its maximum is 999.9.
  inspect(
    histogram_bin_run(
      db, "select is_histogram_other_bin(999.9::DECIMAL(4,1)), is_histogram_other_bin(998.9::DECIMAL(4,1))",
    ),
    content="true | false",
  )
  // Floating point has no sentinel: even the maximum DOUBLE is not the other bin.
  inspect(
    histogram_bin_run(
      db, "select is_histogram_other_bin(1.7976931348623157e308::DOUBLE), is_histogram_other_bin(1::DOUBLE)",
    ),
    content="false | false",
  )
  // Types with no sentinel answer false for a value and NULL for NULL.
  inspect(
    histogram_bin_run(
      db, "select is_histogram_other_bin('a'), is_histogram_other_bin(true), is_histogram_other_bin(null::VARCHAR), is_histogram_other_bin(null)",
    ),
    content="false | false | NULL | NULL",
  )
  inspect(
    histogram_bin_run(db, "select typeof(is_histogram_other_bin(1::BIGINT))"),
    content="BOOLEAN",
  )
}
