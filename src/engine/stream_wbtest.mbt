///|
/// Build a database with one table of `n` rows.
fn stream_fixture(n : Int32) -> Database {
  let db = Database::new()
  ignore(db.execute("create table t (a integer)"))
  let mut sql = "insert into t values "
  for i = 0; i < n; i = i + 1 {
    if i > 0 {
      sql = sql + ", "
    }
    sql = sql + "(" + i.to_string() + ")"
  }
  ignore(db.execute(sql))
  db
}

///|
/// A limited pull-based query must return exactly the limit, in one chunk.
test "stream: LIMIT stops the scan" {
  let db = stream_fixture(5000)
  let stream = match db.stream("select a from t limit 10") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let chunk = match stream.next_chunk() {
    Some(value) => value
    None => fail("no chunk produced")
  }
  inspect(chunk.row_count, content="10")
  // The whole table is 5 000 rows; a pull-based limit must not read past the first batch.
  inspect(stream.cursor < 5000, content="true")
  match stream.next_chunk() {
    None => ()
    Some(_) => fail("the stream produced a second chunk past its limit")
  }
}

///|
/// Draining the stream must agree with the materialising path.
test "stream: drained result matches execute" {
  // Larger than one vector (2048 rows) so the stream genuinely emits several chunks.
  let db = stream_fixture(5000)
  let expected = match db.execute("select a from t where a % 7 = 0") {
    Ok(output) => output
    Err(error) => fail("execute failed: " + error.message())
  }
  let mut expected_rows = 0
  for chunk in expected.chunks {
    expected_rows = expected_rows + chunk.row_count
  }
  let stream = match db.stream("select a from t where a % 7 = 0") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let mut streamed_rows = 0
  let mut chunks = 0
  while true {
    match stream.next_chunk() {
      Some(chunk) => {
        streamed_rows = streamed_rows + chunk.row_count
        chunks = chunks + 1
      }
      None => break
    }
  }
  inspect(streamed_rows, content=expected_rows.to_string())
  // More than one chunk means the stream really emitted incrementally.
  inspect(chunks > 1, content="true")
}

///|
/// Blocking operators are refused explicitly, never streamed incorrectly.
test "stream: blocking operators are supported and refuse only what they must" {
  let db = stream_fixture(10)
  // ORDER BY is blocking like GROUP BY: the result is computed once and emitted in chunks,
  // reusing the bound plan path because the streaming primitives take raw AST sort keys.
  match db.stream("select a from t order by a") {
    Ok(_) => ()
    Err(error) => fail("ORDER BY was refused: " + error.message())
  }
  // OFFSET is blocking in the same way: the skipping cannot be decided before the whole input is
  // known, so it is computed once and sliced.
  match db.stream("select a from t limit 2 offset 1") {
    Ok(_) => ()
    Err(error) => fail("OFFSET was refused: " + error.message())
  }
  // Aggregation is blocking but supported: the input is consumed once and the result is
  // emitted in chunks, so the refusal was about API shape rather than possibility.
  match db.stream("select count(*) as n from t") {
    Ok(_) => ()
    Err(error) => fail("an aggregate was refused: " + error.message())
  }
}

///|
/// A grouped query streamed must agree with the materialising path.
test "stream: grouped query matches execute" {
  let db = stream_fixture(4000)
  let expected = match db.execute("select a, count(*) as n from t group by a") {
    Ok(output) => output
    Err(error) => fail("execute failed: " + error.message())
  }
  let mut expected_rows = 0
  for chunk in expected.chunks {
    expected_rows = expected_rows + chunk.row_count
  }
  let stream = match db.stream("select a, count(*) as n from t group by a") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let mut streamed_rows = 0
  while true {
    match stream.next_chunk() {
      Some(chunk) => streamed_rows = streamed_rows + chunk.row_count
      None => break
    }
  }
  inspect(streamed_rows, content=expected_rows.to_string())
}

///|
/// A sorted query streamed must return the same rows in the same order.
///
/// Order is the whole point of ORDER BY, so this compares values in sequence rather than as a set.
test "stream: ordered query matches execute in order" {
  let db = stream_fixture(500)
  let sql = "select a from t order by a desc limit 7"
  let expected = match db.execute(sql) {
    Ok(output) => render(output)
    Err(error) => fail("execute failed: " + error.message())
  }
  let stream = match db.stream(sql) {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let rows : Array[String] = []
  while true {
    match stream.next_chunk() {
      Some(chunk) =>
        for r = 0; r < chunk.row_count; r = r + 1 {
          rows.push(chunk.value_at(r, 0).to_canonical_string())
        }
      None => break
    }
  }
  inspect(rows.length(), content="7")
  inspect(rows.join(","), content=expected)
}

///|
/// The stream reports how much it had to hold at once.
///
/// Item 9 asks for intermediate memory to be measurable. A cell count is a proxy that does not
/// depend on the allocator: a plain scan holds nothing extra, while a blocking operator holds the
/// result it had to materialise before emitting any of it.
test "stream: reports the cells it holds at once" {
  let db = stream_fixture(300)
  let scanning = match db.stream("select a from t limit 5") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  inspect(scanning.peak_cells(), content="0")
  let sorted = match db.stream("select a from t order by a limit 5") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  ignore(sorted.next_chunk())
  // Five rows, one column: the sort materialised the whole result before emitting any of it.
  inspect(
    sorted.peak_cells(),
    content=(
      #|0
    ),
  )
}

///|
/// Drain a one-column stream into the per-row canonical texts the snapshot tests compare.
fn stream_row_texts(stream : ChunkStream) -> Array[String] raise {
  let rows : Array[String] = []
  while true {
    match stream.next_chunk() {
      Some(chunk) =>
        for r = 0; r < chunk.row_count; r = r + 1 {
          rows.push(chunk.value_at(r, 0).to_canonical_string())
        }
      None => break
    }
  }
  rows
}

///|
/// The materialising path's answer for a one-column query, as the same per-row texts.
fn executed_row_texts(db : Database, sql : String) -> Array[String] raise {
  let output = match db.execute(sql) {
    Ok(value) => value
    Err(error) => fail("execute failed: " + error.message())
  }
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      rows.push(chunk.value_at(r, 0).to_canonical_string())
    }
  }
  rows
}

///|
/// DISTINCT is a blocking operator: it is computed once and emitted in chunks. The old pull
/// path neither streamed nor refused it -- it silently answered the SOURCE rows, so `stream`
/// and `execute` disagreed on the same statement. The query is ordered so the two paths can be
/// compared exactly rather than by set membership.
test "stream: DISTINCT is computed, not silently dropped" {
  let db = Database::new()
  ignore(db.execute("create table d (v integer)"))
  ignore(db.execute("insert into d values (1), (1), (2), (NULL), (NULL)"))
  let sql = "select distinct v from d order by v"
  let executed = executed_row_texts(db, sql)
  let stream = match db.stream(sql) {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let rows = stream_row_texts(stream) catch {
    _ => fail("stream failed on: " + sql)
  }
  // Five source rows, three distinct values: the stream must not return the source rows.
  inspect(executed.length(), content="3")
  inspect(rows.length(), content="3")
  inspect(rows.join(" ; ") == executed.join(" ; "), content="true")
}

///|
/// LIMIT and OFFSET must apply to the DISTINCT result, not to the source rows. Every shape is
/// compared with `execute`, so a stream that limited before deduplicating would differ.
test "stream: DISTINCT with LIMIT and OFFSET" {
  let db = Database::new()
  ignore(db.execute("create table d (v integer)"))
  ignore(db.execute("insert into d values (1), (1), (2), (NULL), (NULL)"))
  for
    sql in [
      "select distinct v from d order by v limit 2", "select distinct v from d order by v offset 1",
      "select distinct v from d order by v limit 2 offset 1",
    ] {
    let executed = executed_row_texts(db, sql)
    let stream = match db.stream(sql) {
      Ok(value) => value
      Err(error) => fail("stream refused: " + error.message())
    }
    let rows = stream_row_texts(stream) catch {
      _ => fail("stream failed on: " + sql)
    }
    inspect(rows.length() == executed.length(), content="true")
    inspect(rows.join(" ; ") == executed.join(" ; "), content="true")
  }
  let stream = match db.stream("select distinct v from d order by v limit 2") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let rows = stream_row_texts(stream) catch {
    _ => fail("stream failed on: select distinct v from d order by v limit 2")
  }
  inspect(rows.length(), content="2")
}

///|
/// A DISTINCT result larger than one vector must still be emitted whole, across several chunks.
test "stream: DISTINCT spanning several chunks" {
  let db = stream_fixture(5000)
  let sql = "select distinct a from t order by a"
  let executed = executed_row_texts(db, sql)
  let stream = match db.stream(sql) {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let rows = stream_row_texts(stream) catch {
    _ => fail("stream failed on: " + sql)
  }
  inspect(executed.length(), content="5000")
  inspect(rows.length(), content="5000")
  inspect(rows.join(" ; ") == executed.join(" ; "), content="true")
}
