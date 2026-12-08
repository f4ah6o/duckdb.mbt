///|
/// Architecture contract tests: the architecture claims that can be executed.
///
/// Each test names the prose claim it enforces and records where a claim is already covered,
/// so this file only adds assertions that were previously prose. Nothing here changes the
/// engine; a failure means a documented architectural claim is false or has regressed.

///|
/// A database with rows `0 .. n-1` in table `t(a integer)`, emitted at `vector_size`.
fn arch_fixture(vector_size : Int32, n : Int32) -> Database {
  let db = Database::with_vector_size(vector_size)
  ignore(db.execute("create table t (a integer)"))
  let values : Array[String] = []
  for i = 0; i < n; i = i + 1 {
    values.push("(" + i.to_string() + ")")
  }
  ignore(db.execute("insert into t values " + values.join(", ")))
  db
}

///|
/// The row_count of every chunk, comma-separated, so a partition is one unambiguous string.
fn arch_chunk_sizes(chunks : Array[Chunk]) -> String {
  chunks.map(fn(chunk) { chunk.row_count.to_string() }).join(",")
}

///|
/// Drain a stream into its chunk sizes and first-column values, for exact-sequence checks.
fn arch_drain(stream : ChunkStream) -> (Array[Int32], Array[String]) raise {
  let sizes : Array[Int32] = []
  let values : Array[String] = []
  while true {
    match stream.next_chunk() {
      Some(chunk) => {
        sizes.push(chunk.row_count)
        for r = 0; r < chunk.row_count; r = r + 1 {
          values.push(chunk.value_at(r, 0).to_canonical_string())
        }
      }
      None => break
    }
  }
  (sizes, values)
}

///|
/// Data model contract: "Default vector size is 2048 (DuckDB's convention),
/// configurable through EngineConfig."
///
/// The default value and EngineConfig validation are covered by chunk_wbtest.mbt:53-57.
/// What was prose only is that a configured size actually partitions a result: this pins the
/// emitted chunk boundaries, not just the config field.
test "architecture: vector size 2048 is the default and is configurable" {
  assert_eq(engine_default_vector_size, 2048)
  assert_eq(Database::new().vector_size, 2048)
  // Seven rows at vector size three must arrive as 3 + 3 + 1, not as one 7-row chunk.
  let small = arch_fixture(3, 7)
  inspect(
    arch_chunk_sizes(run(small, "select a from t").chunks),
    content="3,3,1",
  )
  // The default is not just a field: 2049 rows must cross exactly one 2048-row boundary.
  inspect(
    arch_chunk_sizes(
      run(Database::new(), "select i from range(2049) t(i)").chunks,
    ),
    content="2048,1",
  )
  // A non-positive size falls back to the default instead of producing empty chunks
  // (database.mbt:230-237).
  assert_eq(Database::with_vector_size(0).vector_size, 2048)
}

///|
/// Data model contract: "A cleared bit means SQL NULL. NULL is never conflated with
/// '', 0, or NaN."
///
/// Storage-level distinctness is covered by column_wbtest.mbt:2-25. This enforces the SQL
/// surface the prose claims: comparison, DISTINCT / GROUP BY keys, and text casting.
test "architecture: NULL stays distinct from empty string, zero and NaN" {
  let db = Database::new()
  // Comparison stays three-valued: NULL is never coerced into true or false.
  inspect(
    text_of(run(db, "select null = '', null = 0, null = 'nan'::double")),
    content="NULL|NULL|NULL",
  )
  // The total test distinguishes them: none of the three values IS NULL.
  inspect(
    text_of(run(db, "select '' is null, 0 is null, 'nan'::double is null")),
    content="false|false|false",
  )
  // Casting NULL to VARCHAR keeps NULL; if it became '', this would be true.
  inspect(
    text_of(run(db, "select cast(null as varchar) is null")),
    content="true",
  )
  inspect(text_of(run(db, "select cast(null as varchar) = ''")), content="NULL")
  // A non-NULL zero cast to text is the text "0", not NULL and not the empty string.
  inspect(
    text_of(
      run(
        db, "select cast(0 as varchar) = '0', cast(0 as varchar) is null, cast(0 as varchar) = ''",
      ),
    ),
    content="true|false|false",
  )
  // GROUP BY keeps the NULL group beside 0, and beside the empty string.
  inspect(
    text_of(
      run(
        db, "select x, count(*) from (values (0), (null), (0), (null)) t(x) group by x order by x",
      ),
    ),
    content=(
      #|0|2 ; NULL|2
    ),
  )
  inspect(
    text_of(
      run(
        db, "select x = '', count(*) from (values ('x'), (null), (''), (null)) t(x) group by x order by x",
      ),
    ),
    content="true|1 ; false|1 ; NULL|2",
  )
  // DISTINCT has the same key rule: a NULL row is never merged with 0, '' or NaN.
  inspect(
    text_of(
      run(
        db, "select distinct x from (values (0), (null), (0), (null)) t(x) order by x",
      ),
    ),
    content=(
      #|0 ; NULL
    ),
  )
  inspect(
    text_of(
      run(
        db, "select count(*) from (select distinct x from (values ('x'), (null), (''), (null)) t(x)) d",
      ),
    ),
    content="3",
  )
  inspect(
    text_of(
      run(
        db, "select x, count(*) from (values ('nan'::double), (null), ('nan'::double), (null)) t(x) group by x order by x",
      ),
    ),
    content=(
      #|NaN|2 ; NULL|2
    ),
  )
}

///|
/// Execution contract: "Operators are pull-based ... they compose into a pipeline
/// and stop at the first chunk boundary, so LIMIT never materializes more than it needs."
///
/// stream_wbtest.mbt:19-37 covers a bare LIMIT scan. This adds the predicate case and pins
/// the cursor exactly instead of only asserting it is below the table size.
test "architecture: a limited pull stops after its limit even with a predicate" {
  let db = arch_fixture(4, 100)
  let stream = match db.stream("select a from t where a % 2 = 0 limit 3") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let mut rows = 0
  let mut chunks = 0
  while true {
    match stream.next_chunk() {
      Some(chunk) => {
        rows = rows + chunk.row_count
        chunks = chunks + 1
      }
      None => break
    }
  }
  assert_eq(rows, 3)
  assert_eq(chunks, 2)
  // The first vector (rows 0..3) held two even rows, so one more pull (row 4) completed the
  // limit. The stream never touched rows 5..99, and a pure scan holds no cells.
  assert_eq(stream.cursor, 5)
  assert_eq(stream.peak_cells(), 0L)
}

///|
/// Execution contract: pull-based operators "compose into a pipeline", and
/// "operators ... are deterministic for a fixed input."
///
/// stream_wbtest.mbt:40-71 compares drained totals with execute; this adds the per-chunk
/// partition (each chunk respects the vector bound) and repeats the run to show determinism.
test "architecture: pull chunks respect the vector bound and are deterministic" {
  let db = arch_fixture(5, 13)
  let first = match db.stream("select a from t where a % 2 = 0") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let (sizes, values) = arch_drain(first)
  // Rows 0..12 filtered to 0,2,4,6,8,10,12, pulled in vectors of five.
  inspect(sizes.map(fn(n) { n.to_string() }).join(","), content="3,2,2")
  inspect(values.join(","), content="0,2,4,6,8,10,12")
  let mut bounded = true
  for size in sizes {
    if size > 5 {
      bounded = false
    }
  }
  assert_true(bounded)
  // The same fixed input produces the same chunk sequence and values on a second run.
  let second = match db.stream("select a from t where a % 2 = 0") {
    Ok(value) => value
    Err(error) => fail("stream refused on the second run: " + error.message())
  }
  let (sizes2, values2) = arch_drain(second)
  assert_true(
    sizes2.map(fn(n) { n.to_string() }).join(",") ==
    sizes.map(fn(n) { n.to_string() }).join(",") &&
    values2.join(",") == values.join(","),
  )
  // The materialising path is deterministic too.
  let sql = "select a from t where a % 2 = 1 order by a"
  assert_true(text_of(run(db, sql)) == text_of(run(db, sql)))
}

///|
/// Measured behaviour contract: "Blocking operators (sort, aggregate, offset)
/// compute once through the bound plan path and emit in chunks."
///
/// stream_wbtest.mbt:73-95 covers that they are accepted, and :97-154 that grouped and
/// ordered streams match execute. This adds the chunk partition and the single group-table
/// materialisation that peak_cells exposes.
test "architecture: blocking operators compute once and emit in chunks" {
  let db = arch_fixture(4, 10)
  // Sort: ten rows sorted once, emitted 4 + 4 + 2 in order across the boundaries.
  let sorted = match db.stream("select a from t order by a desc") {
    Ok(value) => value
    Err(error) => fail("ORDER BY stream refused: " + error.message())
  }
  let (sizes, values) = arch_drain(sorted)
  inspect(sizes.map(fn(n) { n.to_string() }).join(","), content="4,4,2")
  inspect(values.join(","), content="9,8,7,6,5,4,3,2,1,0")
  // GROUP BY is the blocking operator computed inside the stream: the first pull builds the
  // whole group table once and peak_cells records it (10 groups x 2 columns = 20 cells).
  let grouped = match db.stream("select a, count(*) as n from t group by a") {
    Ok(value) => value
    Err(error) => fail("GROUP BY stream refused: " + error.message())
  }
  assert_eq(grouped.peak_cells(), 0L)
  let (group_sizes, _) = arch_drain(grouped)
  inspect(group_sizes.map(fn(n) { n.to_string() }).join(","), content="4,4,2")
  assert_eq(grouped.peak_cells(), 20L)
}

///|
/// Measured behaviour contract: "relations hold typed contiguous columns
/// (Column), not Array[Array[Scalar]]", "integer SUM returns HUGEINT in 128-bit arithmetic",
/// and "no path routes either through Double."
///
/// Bind-time SUM type is covered by binder_wbtest.mbt:82-95; DECIMAL exactness by
/// sum_decimal_wbtest.mbt:29-63. This checks the RESULT storage and the 128-bit values that
/// those tests do not observe (and adds a 0.1 + 0.2 DECIMAL case a Double path would fail).
test "architecture: results are typed columns and integer SUM is exact HUGEINT" {
  let db = Database::new()
  let output = run(
    db, "select a, b, c from (values (1, 'x', 1.5::double)) t(a, b, c)",
  )
  // The schema and every chunk expose typed columns, not one boxed scalar array per row.
  inspect(
    output.types.map(fn(logical_type) { logical_type.sql_name() }).join(","),
    content="INTEGER,VARCHAR,DOUBLE",
  )
  let chunk = output.chunks[0]
  assert_eq(chunk.row_count, 1)
  match chunk.columns[0].kind {
    Flat(Int32(_)) => ()
    _ => fail("INTEGER must be stored as Int32, not boxed per row")
  }
  match chunk.columns[1].kind {
    Flat(Varchar(_)) => ()
    _ => fail("VARCHAR must be stored as Varchar, not boxed per row")
  }
  match chunk.columns[2].kind {
    Flat(Double(_)) => ()
    _ => fail("DOUBLE must be stored as Double, not boxed per row")
  }
  // 2 x 9007199254740993 = 18014398509481986. That is 2^54 + 2, which a Double cannot hold
  // (spacing is 4 there), so an exact answer proves the 128-bit path.
  let summed = run(
    db, "select typeof(sum(x)), sum(x) from (values (9007199254740993), (9007199254740993)) t(x)",
  )
  inspect(text_of(summed), content="HUGEINT|18014398509481986")
  match summed.chunks[0].columns[1].kind {
    Flat(HugeInt(_)) => ()
    _ => fail("SUM over an integer must be stored as HugeInt")
  }
  // 0.1 + 0.2 is exactly 0.3 in decimal arithmetic; a Double path answers
  // 0.30000000000000004.
  let decimals = run(
    db, "select typeof(sum(x)), sum(x) from (values (0.1::DECIMAL(10,1)), (0.2::DECIMAL(10,1))) t(x)",
  )
  inspect(text_of(decimals), content="DECIMAL(38,1)|0.3")
  match decimals.chunks[0].columns[1].kind {
    Flat(Decimal(_)) => ()
    _ => fail("SUM over DECIMAL must be stored as Decimal")
  }
}
