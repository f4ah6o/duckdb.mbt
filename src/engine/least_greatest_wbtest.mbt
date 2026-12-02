///|
/// Run one statement and render its result as canonical text, or its error category.
fn least_greatest_run(db : Database, sql : String) -> String {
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
/// LEAST/GREATEST, pinned against the DuckDB 2.0.1 node-api oracle.
///
/// The rule that is easy to get wrong is NULL: a NULL argument is IGNORED, it does not make
/// the answer NULL. The result type is the common type of the non-NULL arguments, with
/// DECIMALs combined to the wider one.
test "least and greatest match DuckDB 2.0.1" {
  let db = Database::new()
  inspect(least_greatest_run(db, "select least(1)"), content="1")
  inspect(
    least_greatest_run(db, "select least('hello world')"),
    content="hello world",
  )
  inspect(least_greatest_run(db, "select least(1, 3)"), content="1")
  inspect(least_greatest_run(db, "select least(1, 3, 0)"), content="0")
  inspect(
    least_greatest_run(db, "select least(1, 3, 0, 2, 7, 8, 10, 11, -100, 30)"),
    content="-100",
  )
  // A NULL argument contributes nothing, whether it is first or last.
  inspect(
    least_greatest_run(
      db, "select least(1, 3, 0, 2, 7, 8, 10, 11, -100, 30, NULL)",
    ),
    content="-100",
  )
  inspect(
    least_greatest_run(
      db, "select least(NULL, 3, 0, 2, 7, 8, 10, 11, -100, 30, 1)",
    ),
    content="-100",
  )
  inspect(
    least_greatest_run(db, "select greatest(NULL, 1.0::FLOAT)"),
    content="1",
  )
  inspect(least_greatest_run(db, "select least(1.0, 10.0)"), content="1.0")
  inspect(
    least_greatest_run(db, "select typeof(least(1.0, 10.0))"),
    content="DECIMAL(3,1)",
  )
  inspect(
    least_greatest_run(db, "select typeof(least(1, 2::BIGINT))"),
    content="BIGINT",
  )
  inspect(
    least_greatest_run(db, "select typeof(least(1::FLOAT, 2::DOUBLE))"),
    content="DOUBLE",
  )
  inspect(
    least_greatest_run(db, "select least('hello', 'world', 'blabla', 'tree')"),
    content="blabla",
  )
  inspect(
    least_greatest_run(
      db, "select least(DATE '1992-01-01', DATE '1994-02-02', DATE '1991-01-01')",
    ),
    content="1991-01-01",
  )
  inspect(
    least_greatest_run(
      db, "select greatest(DATE '1992-01-01', DATE '1994-02-02', DATE '1991-01-01')",
    ),
    content="1994-02-02",
  )
  inspect(
    least_greatest_run(
      db, "select least(TIMESTAMP '1992-01-01 13:45:21.890123', TIMESTAMP '1991-01-01 01:23:45')",
    ),
    content="1991-01-01 01:23:45",
  )
  // Types that cannot be combined are a binder error, not a guessed comparison.
  inspect(
    least_greatest_run(db, "select least(DATE '1992-01-01', 'hello', 123)"),
    content="ERROR[binder]",
  )
  // A row-wise NULL is skipped too, and the DECIMAL value stays exact.
  inspect(
    least_greatest_run(db, "create table lg (i integer, j integer)"),
    content="(no rows)",
  )
  inspect(
    least_greatest_run(db, "insert into lg values (1, NULL), (2, 1), (3, 7)"),
    content="(no rows)",
  )
  inspect(
    least_greatest_run(
      db, "select least(i, j), greatest(i, j) from lg order by i",
    ),
    content="1 | 1\n1 | 2\n3 | 7",
  )
  inspect(
    least_greatest_run(
      db, "select greatest(CAST(52392441565678.308 AS DECIMAL(17,3)), CAST(52392441565678.308 AS DECIMAL(17,3)))",
    ),
    content="52392441565678.308",
  )
}
