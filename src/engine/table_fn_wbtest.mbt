///|
/// The FROM-clause table functions this engine implements as row producers.
///
/// Every expected value, result type, column name and error category below was measured on the
/// pinned DuckDB 2.0.1 oracle (`/tmp/ddlib/2.0.1/libduckdb.dylib`) before it was written here.
/// The row SHAPES are the point: `generate_series` INCLUDES its stop, `UNNEST` renames a
/// single-column output after the table alias, `histogram_values` equi-width bins are exactly
/// `equi_width_bins(min, max, n, true)` with each bin counting values in (previous, boundary],
/// and equi-height bins are the nearest-rank quantiles at 1/n .. 1 with the same
/// upper-inclusive count rule.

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
            Constraint => "ERROR constraint"
            NotSupported => "ERROR not supported"
            Internal => "ERROR internal"
            Interrupted => "ERROR interrupted"
            Transaction => "ERROR transaction"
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
    db, "SELECT sum(i) FROM generate_series(0, 1700000) t(i)",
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
/// DuckDB's implicit LATERAL: an UNNEST argument that reads a column of an earlier FROM item is
/// evaluated once per row of that item.
///
/// Measured on 2.0.1: `FROM lists, UNNEST(l)` over the five lists `[1,2,3]`, `[4,5]`, `[]`,
/// `[NULL]` and `[7,8]` answers the eight elements `1, 2, 3, 4, 5, NULL, 7, 8` in FROM-major
/// order -- the empty list contributes no row, the NULL list contributes one NULL row. Ordered
/// by `l, u` the corpus step answers 1, 2, 3, 4, 5, 7, 8, NULL: the empty list drops out and
/// `[NULL]` sorts after every non-NULL list.
test "unnest: the LATERAL form reads the earlier item once per row" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE lists(l INTEGER[])"))
  ignore(
    run(
      db, "INSERT INTO lists VALUES ([1, 2, 3]), ([4, 5]), ([]), ([NULL]), ([7, 8])",
    ),
  )
  // FROM-major order, with the elements in list order.
  inspect(
    text_of(run(db, "SELECT u FROM lists, UNNEST(l) AS unnest(u)")),
    content="1 ; 2 ; 3 ; 4 ; 5 ; NULL ; 7 ; 8",
  )
  // The corpus step sorts by a column the projection does not output.
  inspect(
    text_of(
      run(db, "SELECT u FROM lists, UNNEST(l) AS unnest(u) ORDER BY l, u"),
    ),
    content="1 ; 2 ; 3 ; 4 ; 5 ; 7 ; 8 ; NULL",
  )
  // A QUALIFIED reference resolves inside the source it names.
  inspect(
    text_of(
      run(db, "SELECT u FROM lists, UNNEST(lists.l) AS unnest(u) ORDER BY l, u"),
    ),
    content="1 ; 2 ; 3 ; 4 ; 5 ; 7 ; 8 ; NULL",
  )
  // A larger expression over the earlier row is evaluated once per row as well.
  inspect(
    text_of(
      run(
        db, "SELECT u FROM lists, UNNEST(l || [1]) AS unnest(u) ORDER BY l, u",
      ),
    ),
    content="1 ; 1 ; 1 ; 2 ; 3 ; 1 ; 4 ; 5 ; 1 ; 7 ; 8 ; 1 ; NULL",
  )
  inspect(
    text_of(run(db, "SELECT count(*) FROM lists, UNNEST(l) AS unnest(u)")),
    content="8",
  )
}

///|
/// Multiple laterals are a CARTESIAN product, not a zip, and a later one may read the earlier
/// one's output.
///
/// Measured on 2.0.1: with `a = [1,2,3]` and `b = [10,20]` on one row,
/// `FROM t, UNNEST(a) x, UNNEST(b) y` answers the six pairs, and a row whose list is empty drops
/// out of the product. `FROM t, UNNEST(a) x, UNNEST([x, x * 10]) y` answers (x, x) and
/// (x, 10x) per element of `a`.
test "unnest: two laterals are a cartesian product and chain" {
  let db = Database::new()
  ignore(
    run(
      db, "CREATE TABLE t AS SELECT * FROM (VALUES ('a', [1, 2, 3], [10, 20]), ('b', [4, 5], [30]), ('c', [], [40]), ('d', [NULL], [50])) v(k, a, b)",
    ),
  )
  inspect(
    text_of(
      run(
        db, "SELECT k, x, y FROM t, UNNEST(a) x, UNNEST(b) y ORDER BY k, x, y",
      ),
    ),
    content="a|1|10 ; a|1|20 ; a|2|10 ; a|2|20 ; a|3|10 ; a|3|20 ; b|4|30 ; b|5|30 ; d|NULL|50",
  )
  inspect(
    text_of(
      run(
        db, "SELECT k, x, y FROM t, UNNEST(a) x, UNNEST([x, x * 10]) y ORDER BY k, x, y",
      ),
    ),
    content="a|1|1 ; a|1|10 ; a|2|2 ; a|2|20 ; a|3|3 ; a|3|30 ; b|4|4 ; b|4|40 ; b|5|5 ; b|5|50 ; d|NULL|NULL ; d|NULL|NULL",
  )
}

///|
/// The lateral form's edges: an empty earlier source keeps the output schema with no rows, an
/// operand that reads no earlier column stays an ordinary cross product, and every rejection
/// keeps its Binder category (or, for a LONE unnest, the named refusal).
test "unnest: LATERAL edges -- empty source, uncorrelated operand, rejections" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE lists(l INTEGER[])"))
  ignore(run(db, "INSERT INTO lists VALUES ([1, 2, 3]), ([4, 5])"))
  // An empty earlier source still types the output; it produces no rows.
  let empty = run(
    db, "SELECT * FROM (SELECT * FROM lists WHERE false) e, UNNEST(e.l) u(x)",
  )
  inspect(empty.names.join(","), content="l,x")
  // The element type comes from the earlier column's DECLARED type, so an empty source still
  // types the unnested column.
  inspect(empty.types[1].sql_name(), content="INTEGER")
  inspect(text_of(empty), content="")
  inspect(
    text_of(
      run(
        db, "SELECT * FROM (SELECT * FROM lists WHERE false) e, UNNEST([1, 2]) u(x)",
      ),
    ),
    content="",
  )
  // An operand with no column reference is uncorrelated: the FROM-major cross-product order.
  inspect(
    text_of(
      run(db, "SELECT i, x FROM (VALUES (1), (2)) t(i), UNNEST([7, 8]) u(x)"),
    ),
    content="1|7 ; 1|8 ; 2|7 ; 2|8",
  )
  // The fold continues AFTER the lateral: a later ordinary item is crossed with its rows.
  inspect(
    text_of(
      run(
        db, "SELECT i, x, s FROM (VALUES (1, [10, 20]), (2, [30])) t(i, l), UNNEST(l) u(x), (VALUES ('p'), ('q')) v(s) ORDER BY i, x, s",
      ),
    ),
    content="1|10|p ; 1|10|q ; 1|20|p ; 1|20|q ; 2|30|p ; 2|30|q",
  )
  // A non-list argument and an unknown column are Binder rejections, exactly as before.
  inspect(
    table_fn_case(db, "SELECT * FROM lists, UNNEST(1) u(x)"),
    content="ERROR binder",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM lists, UNNEST(nope) u(x)"),
    content="ERROR binder",
  )
  // TWO earlier sources that both supply the name are DuckDB's ambiguous-reference rejection.
  ignore(run(db, "CREATE TABLE lists2(l INTEGER[])"))
  ignore(run(db, "INSERT INTO lists2 VALUES ([9])"))
  inspect(
    table_fn_case(db, "SELECT * FROM lists, lists2, UNNEST(l) u(x)"),
    content="ERROR binder",
  )
  // A LONE unnest has no earlier item to read from and keeps the named refusal.
  inspect(
    table_fn_case(db, "SELECT * FROM UNNEST(l)"),
    content="NOT SUPPORTED unnest() over a column of another FROM item (the LATERAL form)",
  )
}

///|
/// The plan path and the AST-walking reference path build the lateral form from the same
/// `CrossRef` node through different executors, so they must answer the same rows.
test "unnest: both execution routes agree on the LATERAL form" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE lists(l INTEGER[])"))
  ignore(
    run(
      db, "INSERT INTO lists VALUES ([1, 2, 3]), ([4, 5]), ([]), ([NULL]), ([7, 8])",
    ),
  )
  // No ORDER BY here: the reference route sorts after the projection, so a key over a source
  // column the projection drops (`ORDER BY l` in the corpus step) is its own limitation. The
  // fold's FROM-major order is what both routes share, and it is compared directly.
  let queries : Array[String] = [
    "SELECT u FROM lists, UNNEST(l) AS unnest(u)", "SELECT u FROM lists, UNNEST(l || [1]) AS unnest(u)",
    "SELECT i, x FROM (VALUES (1), (2)) t(i), UNNEST([7, 8]) u(x)", "SELECT * FROM (SELECT * FROM lists WHERE false) e, UNNEST(e.l) u(x)",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => text_of(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => text_of(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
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
/// Equi-height bins are the nearest-rank quantiles at 1/n, 2/n, ..., 1 over the SORTED non-NULL
/// values, with duplicate boundaries dropped and each bin counting values in
/// (previous, boundary].
///
/// Every cell below was measured on the 2.0.1 oracle (and reproduced by the local v2.0.0 CLI):
/// the corpus table (0..126 plus 42, 84 and 99999999) answers ten boundaries each with 13
/// values; 1..7 with 3 bins answers 3, 5, 7 with counts 3, 2, 2; 1..10 with 3 bins answers 4, 7,
/// 10 with counts 4, 3, 3; ten copies of 7 collapse to one bin; and three values with ten
/// requested bins answer three bins.
test "histogram_values: equi-height bins are nearest-rank quantiles" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (42), (84)"))
  ignore(run(db, "INSERT INTO integers FROM range(127)"))
  ignore(run(db, "INSERT INTO integers VALUES (99999999)"))
  // The corpus's own equi-height step: 130 values, 13 per quantile, no duplicate boundary.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(integers, i, technique := 'equi-height')",
    ),
    content="12|13 ; 25|13 ; 38|13 ; 50|13 ; 63|13 ; 76|13 ; 88|13 ; 101|13 ; 114|13 ; 99999999|13",
  )
  // The bin keeps the column's own type, not equi_width_bins's widened element type.
  inspect(
    table_fn_case(
      db, "SELECT typeof(bin), typeof(count) FROM histogram_values(integers, i, technique := 'equi-height') LIMIT 1",
    ),
    content="INTEGER|BIGINT",
  )
  // The VARCHAR path sorts lexicographically. The duplicated '42' and '84' straddle their
  // boundaries, which the upper-inclusive count rule puts in the bin ENDING at that text:
  // 14 values for the 42 bin and 12 for the next one.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(integers, i::VARCHAR, technique := 'equi-height')",
    ),
    content="109|13 ; 120|13 ; 19|13 ; 30|13 ; 42|14 ; 53|12 ; 65|13 ; 77|13 ; 88|13 ; 99999999|13",
  )
  // The corpus aggregate cells: ten bins averaging 13 values each.
  inspect(
    table_fn_case(
      db, "SELECT COUNT(*), AVG(count) FROM histogram_values(integers, i, technique := 'equi-height')",
    ),
    content="10|13",
  )
  ignore(run(db, "CREATE TABLE t7(i INT)"))
  ignore(run(db, "INSERT INTO t7 FROM range(1, 8)"))
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(t7, i, bin_count := 3, technique := 'equi-height')",
    ),
    content="3|3 ; 5|2 ; 7|2",
  )
  ignore(run(db, "CREATE TABLE t10(i INT)"))
  ignore(run(db, "INSERT INTO t10 FROM range(1, 11)"))
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(t10, i, bin_count := 3, technique := 'equi-height')",
    ),
    content="4|4 ; 7|3 ; 10|3",
  )
  ignore(run(db, "CREATE TABLE same(i INT)"))
  ignore(
    run(db, "INSERT INTO same VALUES (7),(7),(7),(7),(7),(7),(7),(7),(7),(7)"),
  )
  // Every quantile is the same value, so the duplicate boundaries are DROPPED: one bin, all 10.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(same, i, bin_count := 10, technique := 'equi-height')",
    ),
    content="7|10",
  )
  ignore(run(db, "CREATE TABLE three(i INT)"))
  ignore(run(db, "INSERT INTO three VALUES (1), (2), (3)"))
  // Fewer values than requested bins: one bin per value.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(three, i, bin_count := 10, technique := 'equi-height')",
    ),
    content="1|1 ; 2|1 ; 3|1",
  )
  // DuckDB's Invalid Input Error for bin_count below 1, not a division by zero.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(three, i, bin_count := 0, technique := 'equi-height')",
    ),
    content="ERROR invalid input",
  )
}

///|
test "histogram_values: a missing column is a Binder rejection, other techniques refused" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (1), (2)"))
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
  // The sample technique is a real DuckDB feature this engine does not port: refused by name
  // rather than answered with another rule's bins, which would be a wrong row set.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram_values(integers, i, technique := 'sample')",
    ),
    content="NOT SUPPORTED table function in FROM: histogram_values() with technique 'sample'",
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
  // test_all_types() and its use_large_bignum form are both implemented (the fixture's own 59
  // columns and three rows). The widened form's BIGNUM cells are 8 388 607-byte magnitudes, so
  // the assertion counts rows rather than rendering one.
  inspect(
    table_fn_case(db, "SELECT count(*) FROM test_all_types()"),
    content="3",
  )
  inspect(
    table_fn_case(
      db, "SELECT count(*) FROM test_all_types(use_large_bignum := true)",
    ),
    content="3",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM test_vector_types(NULL::INT)"),
    content="NOT SUPPORTED table function in FROM: test_vector_types()",
  )
  // The rows of test_vector_types are DuckDB's internal vector-layout data, not a defined
  // table: measured on 2.0.1, two BIGNUM arguments produce ELEVEN fixed rows (the type's
  // minimum, its maximum, NULL, and the constant/dictionary/sequence encodings), which is an
  // artifact of its execution engine. pragma_storage_info() and read_json() are likewise
  // refused: the first reports storage segments this engine has no layout for, the second
  // needs a JSON reader. Both stay refused BY NAME rather than answered with a plausible row.
  inspect(
    table_fn_case(db, "SELECT * FROM pragma_storage_info('t')"),
    content="NOT SUPPORTED table function in FROM: pragma_storage_info()",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM read_json('x.json')"),
    content="NOT SUPPORTED table function in FROM: read_json()",
  )
  // duckdb_sequences() and duckdb_columns() are implemented (the measured shapes are in their
  // code comments); these rows pin the parts the corpus reads.
  ignore(run(db, "create sequence seq start 5"))
  inspect(
    table_fn_case(
      db, "select sequence_name, start_value, min_value, max_value, increment_by, cycle, last_value from duckdb_sequences() where sequence_name = 'seq'",
    ),
    content="seq|5|1|9223372036854775807|1|false|NULL",
  )
  inspect(
    table_fn_case(
      db, "select sql from duckdb_sequences() where sequence_name = 'seq'",
    ),
    content="CREATE SEQUENCE seq INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START 5 NO CYCLE;",
  )
  // `sql` shows the NEXT value after the sequence has been used; `start_value` keeps the
  // declared one (measured on 2.0.1).
  ignore(run(db, "select nextval('seq')"))
  inspect(
    table_fn_case(
      db, "select start_value, last_value, sql from duckdb_sequences() where sequence_name = 'seq'",
    ),
    content="5|5|CREATE SEQUENCE seq INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START 6 NO CYCLE;",
  )
  // duckdb_columns(): a column's declared type and the numeric metadata the oracle reports.
  ignore(run(db, "create table coltt(i integer not null, s varchar)"))
  inspect(
    table_fn_case(
      db, "select column_name, data_type, data_type_id, numeric_precision, numeric_precision_radix, numeric_scale, is_nullable from duckdb_columns() where table_name = 'coltt' order by column_index",
    ),
    content="i|INTEGER|13|32|2|0|false ; s|VARCHAR|25|NULL|NULL|NULL|true",
  )
  // A view's columns are described too, with the view's alias applied.
  ignore(run(db, "create view colv as select repeat('x', 2) as s"))
  inspect(
    table_fn_case(
      db, "select column_name, data_type from duckdb_columns() where table_name = 'colv'",
    ),
    content="s|VARCHAR",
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

///|
/// `FROM query('<sql>')`: the relation the text's single query produces, measured on 2.0.1.
///
/// The text is executed when the FROM item is built, and the relation IS that query's result:
/// its column names are the inner query's output names, its types the inner types. A table alias
/// does not rename those columns, an explicit column list does, and a text that is not exactly one
/// query statement is the Parser error "Expected a single SELECT statement".
test "query(): executes its text and exposes the result" {
  let db = Database::new()
  // Names and values come from the inner query.
  inspect(
    table_fn_case(db, "SELECT * FROM query('SELECT 1 AS a, 2 AS b')"),
    content="1|2",
  )
  inspect(
    table_fn_case(db, "SELECT a, typeof(a) FROM query('SELECT 1 AS a')"),
    content="1|INTEGER",
  )
  // Row order and row count are the inner query's.
  inspect(
    table_fn_case(db, "SELECT * FROM query('SELECT i FROM range(3) t(i)')"),
    content="0 ; 1 ; 2",
  )
  // A bare table alias keeps the inner names; an explicit column list renames positionally.
  inspect(
    table_fn_case(db, "SELECT * FROM query('SELECT 1 AS a') t"),
    content="1",
  )
  inspect(
    table_fn_case(db, "SELECT x FROM query('SELECT 1') t(x)"),
    content="1",
  )
  // A column list of the wrong width is the Binder error the oracle reports.
  inspect(
    table_fn_case(db, "SELECT * FROM query('SELECT 1') t(x, y)"),
    content="ERROR binder",
  )
  // The text may itself contain a `query()`, and it may be a VALUES list.
  inspect(
    table_fn_case(db, "SELECT * FROM query('FROM query(''SELECT 42 AS x'')')"),
    content="42",
  )
  inspect(table_fn_case(db, "SELECT * FROM query('VALUES (1)')"), content="1")
  // Not exactly one query statement: blank, two statements, and a non-query statement.
  inspect(table_fn_case(db, "FROM query('')"), content="ERROR parser")
  inspect(
    table_fn_case(db, "FROM query('SELECT 1; SELECT 2')"),
    content="ERROR parser",
  )
  inspect(
    table_fn_case(db, "FROM query('CREATE TABLE x(i INT)')"),
    content="ERROR parser",
  )
  // The argument rules: NULL has DuckDB's dedicated message, a non-VARCHAR has no overload.
  inspect(table_fn_case(db, "FROM query(NULL)"), content="ERROR binder")
  inspect(table_fn_case(db, "FROM query(42)"), content="ERROR binder")
}

///|
/// `query()` runs on the calling route: the plan path executes the text through the plan and the
/// reference path through the AST walker, so both must produce the same relation.
test "query(): both execution routes agree" {
  let db = Database::new()
  ignore(run(db, "create table q (i integer)"))
  ignore(run(db, "insert into q values (1), (2)"))
  for
    sql in [
      "SELECT * FROM query('SELECT 1 AS a')", "SELECT * FROM query('SELECT i FROM q ORDER BY i DESC')",
      "SELECT * FROM query('SELECT count(*) FROM q')", "SELECT x FROM query('SELECT 1 AS a') t(x)",
    ] {
    let planned = table_fn_case(db, sql)
    let reference = match db.execute_reference(sql) {
      Ok(output) => text_of(output)
      Err(error) =>
        fail("reference path refused '" + sql + "': " + error.message())
    }
    inspect(reference == planned, content="true")
  }
}

///|
/// The corpus line from `test_hugeint_conversion.test`: the text is built by the query itself, so
/// the 275- and 295-digit constants never appear in the test source, and the comparison it asks
/// for is BIGNUM against DOUBLE.
test "query(): the hugeint corpus line answers BIGNUM and true" {
  let db = Database::new()
  inspect(
    table_fn_case(
      db, "FROM query('SELECT typeof(1' || repeat('0', 274) || '), typeof(1' || repeat('0', 294) || '), typeof(2' || repeat('0', 294) || '), (1' || repeat('0', 274) || ') = 1e274')",
    ),
    content="BIGNUM|BIGNUM|BIGNUM|true",
  )
}

///|
/// `duckdb_types()` as the corpus uses it: the three DISTINCT queries from
/// `type_constructors.test` answer DuckDB's own constructor signatures. `parameters` and
/// `parameter_types` are `VARCHAR[]` columns, which is why an empty list renders `[]` and a
/// two-element one renders `[width, scale]`.
test "duckdb_types(): the corpus's three constructor queries" {
  let db = Database::new()
  inspect(
    table_fn_case(
      db, "SELECT DISTINCT parameters, parameter_types, varargs FROM duckdb_types() WHERE type_name = 'decimal' ORDER BY 1;",
    ),
    content="[]|[]|NULL ; [width, scale]|[UTINYINT, UTINYINT]|NULL",
  )
  inspect(
    table_fn_case(
      db, "SELECT DISTINCT parameters, parameter_types, varargs FROM duckdb_types() WHERE type_name = 'struct';",
    ),
    content="[]|[]|TYPE",
  )
  inspect(
    table_fn_case(
      db, "SELECT DISTINCT parameters, parameter_types, varargs FROM duckdb_types() WHERE type_name = 'integer';",
    ),
    content="[]|[]|NULL",
  )
}

///|
/// The view's shape: DuckDB's 17 columns in DuckDB's order, with DuckDB's own SQL types. The
/// nested types are the part a query can see without reading a row (`typeof(tags)` is
/// `MAP(VARCHAR, VARCHAR)`, `labels`/`parameters`/`parameter_types` are `VARCHAR[]`).
test "duckdb_types(): DuckDB's 17 columns and their types" {
  let db = Database::new()
  inspect(
    run(db, "SELECT * FROM duckdb_types() LIMIT 1").names.join(","),
    content="database_name,database_oid,schema_name,schema_oid,type_oid,type_name,type_size,logical_type,type_category,comment,tags,internal,extension_name,labels,parameters,parameter_types,varargs",
  )
  inspect(
    table_fn_case(
      db, "SELECT typeof(database_name), typeof(database_oid), typeof(schema_name), typeof(schema_oid), typeof(type_oid), typeof(type_name), typeof(type_size), typeof(logical_type), typeof(type_category), typeof(comment), typeof(tags), typeof(internal), typeof(extension_name), typeof(labels), typeof(parameters), typeof(parameter_types), typeof(varargs) FROM duckdb_types() LIMIT 1",
    ),
    content="VARCHAR|BIGINT|VARCHAR|BIGINT|BIGINT|VARCHAR|BIGINT|VARCHAR|VARCHAR|VARCHAR|MAP(VARCHAR, VARCHAR)|BOOLEAN|VARCHAR|VARCHAR[]|VARCHAR[]|VARCHAR[]|VARCHAR",
  )
}

///|
/// The pinned row set: one row per type NAME and constructor SIGNATURE of the engine's
/// `LogicalType` set, in the order this implementation emits it (alphabetical, so a `SELECT *`
/// without `ORDER BY` is stable). Measured on the pinned 2.0.1 oracle's `memory` catalogue; the
/// engine has one in-memory catalogue, so the oracle's `system`/`temp` duplicates are not rows
/// here.
test "duckdb_types(): the pinned row set" {
  let db = Database::new()
  inspect(
    table_fn_case(db, "SELECT count(*) FROM duckdb_types()"),
    content="45",
  )
  inspect(
    table_fn_case(
      db, "SELECT type_name, parameters, parameter_types, varargs FROM duckdb_types() ORDER BY type_name, parameters",
    ),
    content="array|[child, size]|[TYPE, BIGINT]|NULL ; bigint|[]|[]|NULL ; bignum|[]|[]|NULL ; bit|[]|[]|NULL ; bit|[length]|[BIGINT]|NULL ; blob|[]|[]|NULL ; boolean|[]|[]|NULL ; date|[]|[]|NULL ; decimal|[]|[]|NULL ; decimal|[width, scale]|[UTINYINT, UTINYINT]|NULL ; double|[]|[]|NULL ; enum|[]|[]|VARCHAR ; float|[]|[]|NULL ; float|[precision]|[BIGINT]|NULL ; hugeint|[]|[]|NULL ; integer|[]|[]|NULL ; interval|[]|[]|NULL ; interval|[precision]|[UTINYINT]|NULL ; list|[child]|[TYPE]|NULL ; map|[key, value]|[TYPE, TYPE]|NULL ; null|[]|[]|NULL ; smallint|[]|[]|NULL ; struct|[]|[]|TYPE ; time|[]|[]|NULL ; time with time zone|[]|[]|NULL ; time_ns|[]|[]|NULL ; timestamp|[]|[]|NULL ; timestamp|[precision]|[UTINYINT]|NULL ; timestamp with time zone|[]|[]|NULL ; timestamp_ms|[]|[]|NULL ; timestamp_ns|[]|[]|NULL ; timestamp_s|[]|[]|NULL ; timestamptz_ns|[]|[]|NULL ; tinyint|[]|[]|NULL ; tuple|[]|[]|TYPE ; ubigint|[]|[]|NULL ; uhugeint|[]|[]|NULL ; uinteger|[]|[]|NULL ; usmallint|[]|[]|NULL ; utinyint|[]|[]|NULL ; uuid|[]|[]|NULL ; varchar|[]|[]|NULL ; varchar|[collation]|[VARCHAR]|NULL ; varchar|[length]|[BIGINT]|NULL ; variant|[]|[]|NULL",
  )
}

///|
/// What the catalogue deliberately does NOT contain. Alias spellings name the same engine type
/// and are left out rather than claiming DuckDB's alias catalogue; the types the engine does
/// not model are left out rather than claiming a type it cannot name in a cast. The corpus asks
/// about none of them, and the omission is reported instead of approximated with a row.
test "duckdb_types(): alias spellings and unmodelled types are absent" {
  let db = Database::new()
  for
    name in [
      "int", "int4", "text", "dec", "numeric", "geometry", "json", "union", "type",
    ] {
    inspect(
      table_fn_case(
        db,
        "SELECT count(*) FROM duckdb_types() WHERE type_name = '" + name + "'",
      ),
      content="0",
    )
  }
  // The three names the corpus asks about are present, so the filter above is not vacuous.
  inspect(
    table_fn_case(
      db, "SELECT count(*) FROM duckdb_types() WHERE type_name IN ('decimal', 'struct', 'integer')",
    ),
    content="4",
  )
}

///|
/// The catalogue-identity columns, stated as a limit: this engine's catalogue hands out no
/// allocation ids, so the three oid columns are NULL rather than the oracle's numbers (which
/// move between 2.0.0 and 2.0.1). The engine's single in-memory catalogue is `memory`/`main`.
test "duckdb_types(): catalog identity columns are NULL, names are memory/main" {
  let db = Database::new()
  inspect(
    table_fn_case(
      db, "SELECT DISTINCT database_name, database_oid, schema_name, schema_oid, type_oid FROM duckdb_types()",
    ),
    content="memory|NULL|main|NULL|NULL",
  )
  // Every built-in row is internal, has no comment, no labels, no extension and empty tags.
  inspect(
    table_fn_case(
      db, "SELECT DISTINCT comment, tags, internal, extension_name, labels FROM duckdb_types()",
    ),
    content="NULL|{}|true|NULL|NULL",
  )
}

///|
/// A column alias list renames a table function's output POSITIONALLY, and may be shorter or
/// longer than the output width (measured on 2.0.1); a bare table alias does not rename a
/// multi-column output at all.
test "duckdb_types(): the multi-column naming rules" {
  let db = Database::new()
  let base = run(db, "SELECT * FROM duckdb_types() LIMIT 1").names
  inspect(
    run(db, "SELECT * FROM duckdb_types() t LIMIT 1").names == base,
    content="true",
  )
  inspect(
    run(db, "SELECT * FROM duckdb_types() t(a) LIMIT 1").names[0],
    content="a",
  )
  // The SECOND name is still DuckDB's own: a short list renames a prefix, not the whole width.
  inspect(
    run(db, "SELECT * FROM duckdb_types() t(a) LIMIT 1").names[1],
    content="database_oid",
  )
  inspect(
    run(db, "SELECT * FROM duckdb_types() t(x, y) LIMIT 1").names[1],
    content="y",
  )
  // A longer list is accepted and its extra names are ignored.
  inspect(
    run(
      db, "SELECT * FROM duckdb_types() t(a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p,q,r) LIMIT 1",
    ).names[16],
    content="q",
  )
}

///|
/// `duckdb_types()` takes no arguments. A positional one is DuckDB's no-overload Binder error,
/// naming the literal's parse-time kind, and a named one is its "does not accept any named
/// parameters" Binder error (both measured on 2.0.1).
test "duckdb_types(): arguments are Binder rejections" {
  let db = Database::new()
  inspect(
    table_fn_case(db, "SELECT * FROM duckdb_types(1)"),
    content="ERROR binder",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM duckdb_types('x')"),
    content="ERROR binder",
  )
  inspect(
    table_fn_case(db, "SELECT * FROM duckdb_types(x := 1)"),
    content="ERROR binder",
  )
  inspect(
    table_fn_case(
      db, "SELECT * FROM duckdb_types(1, 'x') WHERE type_name = 'integer'",
    ),
    content="ERROR binder",
  )
}

///|
/// Both execution routes build the same relation: the plan path and the AST-walking reference
/// path each construct the catalogue independently, so the rows must not depend on the route.
test "duckdb_types(): both execution routes agree" {
  let db = Database::new()
  for
    sql in [
      "SELECT DISTINCT parameters, parameter_types, varargs FROM duckdb_types() WHERE type_name = 'decimal' ORDER BY 1",
      "SELECT type_name, type_size, logical_type, type_category, parameters, parameter_types, varargs FROM duckdb_types() ORDER BY type_name, parameters",
      "SELECT database_name, schema_name, internal, tags FROM duckdb_types() WHERE type_name = 'struct'",
    ] {
    let planned = table_fn_case(db, sql)
    let reference = match db.execute_reference(sql) {
      Ok(output) => text_of(output)
      Err(error) =>
        fail("reference path refused '" + sql + "': " + error.message())
    }
    inspect(reference == planned, content="true")
  }
}

///|
/// `FROM histogram(tbl, expr [, bin_count := n] [, technique := 'equi-width'])`: DuckDB's
/// DISPLAYED histogram, the `bin` / `count` / `bar` relation.
///
/// Measured on the local CLI (v2.0.0; the corpus's histogram_table_function.test pins the
/// `bin`/`count` cells against the 2.0.1 recording): `bin` is the range ending at the same
/// equi-width boundary `histogram_values` reports, `count` is UBIGINT, and `bar` is DuckDB's
/// `bar()` rendering at width 80 scaled to the largest count -- 80 CHARACTERS padded with
/// spaces, with one of the eight block characters for a partial cell.
test "histogram(): ranges, counts, bar, and the declared column types" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (42), (84)"))
  let full = "█".repeat(80)
  let blank = " ".repeat(80)
  inspect(
    table_fn_case(db, "SELECT * FROM histogram(integers, i, bin_count := 2)"),
    content="x <= 60|1|" +
      full +
      " ; 60 < x <= 80|0|" +
      blank +
      " ; 80 < x <= 100|1|" +
      full,
  )
  // The declared types are DuckDB's describe: bin VARCHAR, count UBIGINT, bar VARCHAR.
  inspect(
    table_fn_case(
      db, "SELECT typeof(bin), typeof(count), typeof(bar) FROM histogram(integers, i, bin_count := 2) LIMIT 1",
    ),
    content="VARCHAR|UBIGINT|VARCHAR",
  )
  // The implicit technique rounds the boundaries (10 bins over 42..84 answer 45, 50, ..., 85),
  // which is the same `nice_rounding = !technique_named` rule histogram_values has.
  inspect(
    table_fn_case(db, "SELECT bin, count FROM histogram(integers, i)"),
    content="x <= 45|1 ; 45 < x <= 50|0 ; 50 < x <= 55|0 ; 55 < x <= 60|0 ; 60 < x <= 65|0 ; 65 < x <= 70|0 ; 70 < x <= 75|0 ; 75 < x <= 80|0 ; 80 < x <= 85|1",
  )
  // A bare table alias does not rename the three columns; an explicit list does, positionally.
  inspect(
    table_fn_case(
      db, "SELECT a, b FROM histogram(integers, i, bin_count := 2) t(a, b, c) LIMIT 1",
    ),
    content="x <= 60|1",
  )
  // An empty table produces no bins, exactly like histogram_values.
  ignore(run(db, "CREATE TABLE empty(i INT)"))
  inspect(
    table_fn_case(db, "SELECT * FROM histogram(empty, i, bin_count := 2)"),
    content="",
  )
}

///|
/// The corpus's own histogram() cells: 42, 84 and range(127) with an EXPLICIT
/// `technique := 'equi-width'`, where the boundaries are NOT nice-rounded.
test "histogram(): the corpus equi-width ranges are exact" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (42), (84)"))
  ignore(run(db, "INSERT INTO integers FROM range(127)"))
  inspect(
    table_fn_case(
      db, "SELECT bin, count FROM histogram(integers, i, bin_count := 10, technique := 'equi-width')",
    ),
    content="x <= 12|13 ; 12 < x <= 25|13 ; 25 < x <= 37|12 ; 37 < x <= 50|14 ; 50 < x <= 63|13 ; 63 < x <= 75|12 ; 75 < x <= 88|14 ; 88 < x <= 100|12 ; 100 < x <= 113|13 ; 113 < x <= 126|13",
  )
  // The bar column scales to the largest count: the first bin's 13 out of 14 is 74 full
  // blocks and a half block (13 * 640 / 14 = 594 eighths = 74 * 8 + 2).
  inspect(
    table_fn_case(
      db, "SELECT bar FROM histogram(integers, i, bin_count := 10, technique := 'equi-width') LIMIT 1",
    ),
    content="█".repeat(74) + "▎" + " ".repeat(5),
  )
}

///|
/// `histogram()` over the same equi-height boundaries: the `bin` text is the two boundary texts
/// joined, so the VARCHAR path prints ranges that are NOT in the string order the bins were
/// computed in (`120 < x <= 19`).
///
/// Measured on 2.0.1 (and reproduced by the local v2.0.0 CLI) over the corpus table after the
/// 99999999 insert.
test "histogram(): equi-height ranges and counts" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (42), (84)"))
  ignore(run(db, "INSERT INTO integers FROM range(127)"))
  ignore(run(db, "INSERT INTO integers VALUES (99999999)"))
  inspect(
    table_fn_case(
      db, "SELECT bin, count FROM histogram(integers, i, technique := 'equi-height')",
    ),
    content="x <= 12|13 ; 12 < x <= 25|13 ; 25 < x <= 38|13 ; 38 < x <= 50|13 ; 50 < x <= 63|13 ; 63 < x <= 76|13 ; 76 < x <= 88|13 ; 88 < x <= 101|13 ; 101 < x <= 114|13 ; 114 < x <= 99999999|13",
  )
  // The corpus's histogram() equi-height step selects COUNT(bin), AVG(count) only.
  inspect(
    table_fn_case(
      db, "SELECT COUNT(bin), AVG(count) FROM histogram(integers, i::VARCHAR, technique := 'equi-height')",
    ),
    content="10|13",
  )
  // The VARCHAR boundaries are printed as text, so their ranges read in the TEXT order.
  inspect(
    table_fn_case(
      db, "SELECT bin FROM histogram(integers, i::VARCHAR, technique := 'equi-height')",
    ),
    content="x <= 109 ; 109 < x <= 120 ; 120 < x <= 19 ; 19 < x <= 30 ; 30 < x <= 42 ; 42 < x <= 53 ; 53 < x <= 65 ; 65 < x <= 77 ; 77 < x <= 88 ; 88 < x <= 99999999",
  )
}

///|
/// The `bin` text is DuckDB's value text, so a DECIMAL histogram labels with the decimal's own
/// scale (measured on the local CLI v2.0.0: DECIMAL(4,1) bins read `x <= 2.0` and so on).
test "histogram(): the range text follows the boundary value's type" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE dec(x DECIMAL(4,1))"))
  ignore(run(db, "INSERT INTO dec VALUES (1.0), (2.5), (4.1), (9.9)"))
  inspect(
    table_fn_case(
      db, "SELECT bin, count FROM histogram(dec, x, bin_count := 3)",
    ),
    content="x <= 2.0|1 ; 2.0 < x <= 4.0|1 ; 4.0 < x <= 6.0|1 ; 6.0 < x <= 8.0|0 ; 8.0 < x <= 10.0|1",
  )
}

///|
/// The techniques this engine does not port, and the explicit-equi-width rejection over a type
/// the bin rule cannot take, keep their answers.
test "histogram(): unimplemented techniques are refused by name" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (1), (2)"))
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram(integers, i%2, technique := 'sample')",
    ),
    content="NOT SUPPORTED table function in FROM: histogram() with technique 'sample'",
  )
  // No technique named: the implicit one resolves per type. For VARCHAR DuckDB keeps the values
  // as bins and labels each with the VALUE itself (measured on 2.0.1: '0' and '1' labels here).
  inspect(
    table_fn_case(db, "SELECT * FROM histogram(integers, (i%2)::VARCHAR)"),
    content="0|1|████████████████████████████████████████████████████████████████████████████████ ; 1|1|████████████████████████████████████████████████████████████████████████████████",
  )
  // Explicit equi-width over VARCHAR IS DuckDB's Binder rejection.
  inspect(
    table_fn_case(
      db, "SELECT * FROM histogram(integers, (i%2)::VARCHAR, technique := 'equi-width')",
    ),
    content="ERROR binder",
  )
  // The first argument must be a table name, like histogram_values.
  inspect(
    table_fn_case(db, "SELECT * FROM histogram(1, 2)"),
    content="NOT SUPPORTED table function in FROM: histogram()",
  )
}

///|
/// Both execution routes build the same histogram relation.
test "histogram(): both execution routes agree" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE integers(i INT)"))
  ignore(run(db, "INSERT INTO integers VALUES (42), (84)"))
  ignore(run(db, "INSERT INTO integers FROM range(127)"))
  for
    sql in [
      "SELECT bin, count, bar FROM histogram(integers, i, bin_count := 4)", "SELECT bin, count FROM histogram(integers, i, bin_count := 10, technique := 'equi-width')",
      "SELECT count(*) FROM histogram(integers, i, technique := 'equi-height')",
    ] {
    let planned = table_fn_case(db, sql)
    let reference = match db.execute_reference(sql) {
      Ok(output) => text_of(output)
      Err(error) =>
        match error {
          NotSupported(feature~, ..) => "NOT SUPPORTED " + feature
          _ => fail("reference path refused '" + sql + "': " + error.message())
        }
    }
    inspect(reference == planned, content="true")
  }
}
