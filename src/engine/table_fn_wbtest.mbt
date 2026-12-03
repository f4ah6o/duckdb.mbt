///|
/// The FROM-clause table functions this engine implements as row producers.
///
/// Every expected value, result type, column name and error category below was measured on the
/// pinned DuckDB 2.0.1 oracle (`/tmp/ddlib/2.0.1/libduckdb.dylib`) before it was written here.
/// The row SHAPES are the point: `generate_series` INCLUDES its stop, `UNNEST` renames a
/// single-column output after the table alias, and `histogram_values` bins are exactly
/// `equi_width_bins(min, max, n, true)` with each bin counting values in (previous, boundary].

///|
/// Run one statement and render either its rows or its refusal.
///
/// `ERROR <category>` keeps an error-category assertion readable; a NotSupported answers its
/// feature name, so a refusal by name can be pinned as precisely as a value.
fn table_fn_case(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => text_of(output)
    Err(error) =>
      match error {
        NotSupported(feature~, ..) => "NOT SUPPORTED " + feature
        _ =>
          match error.category() {
            Parser => "ERROR parser"
            Binder => "ERROR binder"
            Catalog => "ERROR catalog"
            Conversion => "ERROR conversion"
            InvalidInput => "ERROR invalid input"
            NotSupported => "ERROR not supported"
            Internal => "ERROR internal"
          }
      }
  }
}

///|
test "generate_series: the integer forms INCLUDE the stop" {
  let db = Database::new()
  // Three arguments, explicit step.
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(0, 10, 1)"),
    content="0 ; 1 ; 2 ; 3 ; 4 ; 5 ; 6 ; 7 ; 8 ; 9 ; 10",
  )
  // Two arguments default the step to 1; the one-argument form is (0, stop).
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(0, 3)"),
    content="0 ; 1 ; 2 ; 3",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(1)"),
    content="0 ; 1",
  )
  // A step that does not divide the distance stops at the last value not past the stop.
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(0, 10, 3)"),
    content="0 ; 3 ; 6 ; 9",
  )
  // Start equal to stop is ONE row, unlike an empty range.
  inspect(table_fn_case(db, "SELECT * FROM generate_series(5, 5)"), content="5")
  // A negative step counts down, including the stop when it lands on it.
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(5, 1, -2)"),
    content="5 ; 3 ; 1",
  )
  // A step pointing away from the stop produces no rows.
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(1, 5, -2)"),
    content="",
  )
}

///|
test "generate_series: BIGINT output and the single-column naming rule" {
  let db = Database::new()
  inspect(
    table_fn_case(
      db, "SELECT typeof(generate_series) FROM generate_series(0, 0)",
    ),
    content="BIGINT",
  )
  inspect(
    run(db, "SELECT * FROM generate_series(0, 1)").names.join(","),
    content="generate_series",
  )
  // A table alias renames the one column; a column alias wins over it; extras are ignored, as
  // with range().
  inspect(
    run(db, "SELECT * FROM generate_series(0, 1) t").names.join(","),
    content="t",
  )
  inspect(
    run(db, "SELECT * FROM generate_series(0, 1) t(i)").names.join(","),
    content="i",
  )
  inspect(
    run(db, "SELECT * FROM generate_series(0, 1) t(i, j)").names.join(","),
    content="i",
  )
}

///|
test "generate_series: count(*) and a LIMIT stream any representable size" {
  let db = Database::new()
  // A million rows are never generated: count(*) reads the count and a LIMIT a prefix.
  inspect(
    table_fn_case(db, "SELECT count(*) FROM generate_series(0, 1000000)"),
    content="1000001",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(0, 1000000) LIMIT 3"),
    content="0 ; 1 ; 2",
  )
  inspect(
    table_fn_case(
      db, "SELECT * FROM generate_series(0, 10, 1) LIMIT 1 OFFSET 5",
    ),
    content="5",
  )
  // A blocking operator still materialises, and the shared bound names the function that made
  // the rows rather than `range()`.
  let refusal = table_fn_case(
    db, "SELECT sum(i) FROM generate_series(0, 1000000) t(i)",
  )
  inspect(refusal, content="NOT SUPPORTED generate_series() materialisation")
}

///|
test "generate_series: step zero is a Binder rejection, four arguments a parse rejection" {
  let db = Database::new()
  // Measured on 2.0.1: Binder Error "interval cannot be 0!" -- a rejection, not a gap.
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(0, 4, 0)"),
    content="ERROR binder",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM generate_series(0, 10, 1, 2)"),
    content="ERROR parser",
  )
  // The integer overloads take constants; the TIMESTAMP forms need a calendar increment this
  // engine does not implement, so they are refused by name.
  inspect(
    table_fn_case(
      db, "SELECT * FROM generate_series(t, t, i) FROM (VALUES (1)) v(t, i)",
    ),
    content="NOT SUPPORTED table function in FROM: generate_series()",
  )
}

///|
test "unnest: one row per element, NULL and empty lists keep the schema" {
  let db = Database::new()
  inspect(
    table_fn_case(db, "SELECT * FROM UNNEST(ARRAY[1, 2, 3])"),
    content="1 ; 2 ; 3",
  )
  // A fixed-size ARRAY and the INT ARRAY spelling yield the same rows.
  inspect(
    table_fn_case(db, "SELECT * FROM UNNEST([1, 2, 3]::INT ARRAY)"),
    content="1 ; 2 ; 3",
  )
  // A list of lists unnests ONE level: the rows are lists and keep their brackets.
  inspect(
    table_fn_case(
      db, "SELECT i FROM UNNEST([[1, 2], [3, 4], NULL, [4, 5, 6, 7]]) AS tbl(i)",
    ),
    content="[1, 2] ; [3, 4] ; NULL ; [4, 5, 6, 7]",
  )
  // NULL and empty lists produce no rows but still have an element type.
  inspect(table_fn_case(db, "SELECT * FROM UNNEST(NULL::INT[])"), content="")
  inspect(
    table_fn_case(db, "SELECT typeof(unnest) FROM UNNEST(NULL::INT[])"),
    content="",
  )
  inspect(
    run(db, "SELECT * FROM UNNEST([]::INT[])").types[0].sql_name(),
    content="INTEGER",
  )
}

///|
test "unnest: the single-column naming rule and the Binder rejections" {
  let db = Database::new()
  inspect(
    run(db, "SELECT * FROM UNNEST([1, 2, 3])").names.join(","),
    content="unnest",
  )
  inspect(
    run(db, "SELECT * FROM UNNEST([1, 2, 3]) AS tbl(i)").names.join(","),
    content="i",
  )
  inspect(
    run(db, "SELECT * FROM UNNEST([1, 2, 3]) t").names.join(","),
    content="t",
  )
  // The default name is reachable as a column: the corpus depends on `SELECT unnest FROM ...`.
  inspect(
    table_fn_case(db, "SELECT unnest FROM UNNEST(ARRAY[1, 2, 3])"),
    content="1 ; 2 ; 3",
  )
  // Measured on 2.0.1: each of these is a Binder error, so a `statement error` step is right.
  inspect(table_fn_case(db, "SELECT * FROM UNNEST(1)"), content="ERROR binder")
  inspect(
    table_fn_case(db, "SELECT * FROM UNNEST(NULL)"),
    content="ERROR binder",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM UNNEST([1, 2], [3, 4])"),
    content="ERROR binder",
  )
}

///|
/// A table-function argument that reads a column of another FROM item is DuckDB's LATERAL form,
/// which this engine refuses BY NAME instead of reporting an unknown column.
///
/// Measured on 2.0.1: `FROM lists, UNNEST(l)` reads the sibling row once per row -- over the five
/// lists `[1,2,3]`, `[4,5]`, `[]`, `[NULL]` and `[7,8]` it answers the nine elements, ordered by
/// `l, u` as 1, 2, 3, 4, 5, 7, 8, NULL. Every FROM item is built against an empty scope here, so
/// there is no row to read and the binder's "column does not exist" would blame the name. The
/// refusal is narrow: a non-column operand keeps its ordinary Binder rejection (pinned in the
/// test above), so a `statement error` step in the corpus still sees the same category.
test "unnest: a column of another FROM item is refused as the LATERAL form" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE lists(l INTEGER[])"))
  ignore(run(db, "INSERT INTO lists VALUES ([1, 2, 3]), ([4, 5])"))
  let lateral = "NOT SUPPORTED unnest() over a column of another FROM item (the LATERAL form)"
  inspect(
    table_fn_case(db, "SELECT u FROM lists, UNNEST(l) AS unnest(u)"),
    content=lateral,
  )
  // A QUALIFIED reference and a column nested in a larger expression reach the same refusal: the
  // scope is empty for every column, wherever it is written.
  inspect(
    table_fn_case(db, "SELECT u FROM lists, UNNEST(lists.l) AS unnest(u)"),
    content=lateral,
  )
  inspect(
    table_fn_case(db, "SELECT u FROM lists, UNNEST(l || [1]) AS unnest(u)"),
    content=lateral,
  )
}

///|
test "histogram_values: equi-width bins with upper-inclusive counts" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (42)"))
  ignore(run(db, "INSERT INTO integers VALUES (84)"))
  // equi_width_bins(42, 84, 2, true) is [60, 80, 100]; 42 falls in the first bin, 84 the last.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(integers, i, bin_count := 2)",
    ),
    content="60|1 ; 80|0 ; 100|1",
  )
  // The default is 10 bins; nice rounding collapses them to the 9 boundaries below.
  inspect(
    table_fn_case(db, "SELECT * FROM histogram_values(integers, i)"),
    content="45|1 ; 50|0 ; 55|0 ; 60|0 ; 65|0 ; 70|0 ; 75|0 ; 80|0 ; 85|1",
  )
  inspect(
    run(db, "SELECT * FROM histogram_values(integers, i, bin_count := 2)").names.join(
      ",",
    ),
    content="bin,count",
  )
  // Column aliases rename BOTH columns; a table alias alone does not.
  inspect(
    run(
      db, "SELECT * FROM histogram_values(integers, i, bin_count := 2) t(x, y)",
    ).names.join(","),
    content="x,y",
  )
  inspect(
    run(db, "SELECT * FROM histogram_values(integers, i) t").names.join(","),
    content="bin,count",
  )
}

///|
test "histogram_values: NULLs are ignored and a single value is one bin" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE three(i INT)"))
  ignore(run(db, "INSERT INTO three VALUES (NULL), (3), (NULL), (7)"))
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(three, i, bin_count := 2)",
    ),
    content="4|1 ; 6|0 ; 8|1",
  )
  ignore(run(db, "CREATE TABLE empty(i INT)"))
  // No non-NULL value: no rows, but the schema is still bin INTEGER, count BIGINT.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(empty, i, bin_count := 2)",
    ),
    content="",
  )
  ignore(run(db, "CREATE TABLE same(i INT)"))
  ignore(run(db, "INSERT INTO same VALUES (3), (3), (3)"))
  // min == max: equi_width_bins answers one boundary, and every value lands in it.
  inspect(
    table_fn_case(db, "SELECT * FROM histogram_values(same, i, bin_count := 2)"),
    content="3|3",
  )
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(empty, i, bin_count := 0)",
    ),
    content="",
  )
}

///|
test "histogram_values: a missing column is a Binder rejection, other techniques refused" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  // `histogram_values(integers, k)` expects a Binder error in the corpus file.
  inspect(
    table_fn_case(db, "SELECT * FROM histogram_values(integers, k)"),
    content="ERROR binder",
  )
  // An unknown named argument is a Binder error too (DuckDB: the macro does not support it).
  inspect(
    table_fn_case(db, "SELECT * FROM histogram_values(integers, i, bogus := 1)"),
    content="ERROR binder",
  )
  // The other techniques are real DuckDB features this engine does not port: refused by name
  // rather than answered with equi-width bins, which would be a wrong row set.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(integers, i, technique := 'equi-height')",
    ),
    content="NOT SUPPORTED table function in FROM: histogram_values() with technique 'equi-height'",
  )
  // A non-constant bin_count is refused rather than evaluated per row.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(integers, i, bin_count := i)",
    ),
    content="ERROR binder",
  )
}

///|
test "table functions with no exact row set are refused by name" {
  let db = Database::new()
  inspect(
    table_fn_case(db, "SELECT * FROM test_all_types()"),
    content="NOT SUPPORTED table function in FROM: test_all_types()",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM test_vector_types(NULL::INT)"),
    content="NOT SUPPORTED table function in FROM: test_vector_types()",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM duckdb_sequences()"),
    content="NOT SUPPORTED table function in FROM: duckdb_sequences()",
  )
}

///|
/// `FROM repeat(value, count)`: `count` rows of `value`, measured against 2.0.1.
///
/// The output column is the first argument's VALUE with its own type, its NAME is that value's
/// text unless an explicit column alias renames it, and a negative or NULL count is a Binder
/// rejection rather than a refusal.
test "repeat: rows, column name and rejections" {
  let db = Database::new()
  // One row per copy; the alias list renames the single output column.
  inspect(
    table_fn_case(db, "SELECT * FROM repeat(',', 3)"),
    content=", ; , ; ,",
  )
  // The alias list renames the column, and the rows are the separator value.
  inspect(
    table_fn_case(db, "SELECT k FROM repeat(',', 2) t(k)"),
    content=", ; ,",
  )
  // The corpus step over this table function is a `statement error`: array_to_string's
  // separator must be a constant, so a column in that position is a Binder rejection.
  inspect(
    table_fn_case(
      db, "SELECT array_to_string([1, 2, 3], k) FROM repeat(',', 2) t(k)",
    ),
    content="ERROR binder",
  )
  inspect(table_fn_case(db, "SELECT count(*) FROM repeat(',', 0)"), content="0")
  // The column keeps the argument's type: an integer separator makes an INTEGER column.
  inspect(
    table_fn_case(db, "SELECT typeof(\"1\") FROM repeat(1, 2)"),
    content="INTEGER ; INTEGER",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM repeat(',', -1)"),
    content="ERROR binder",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM repeat(',', NULL)"),
    content="ERROR binder",
  )
}
