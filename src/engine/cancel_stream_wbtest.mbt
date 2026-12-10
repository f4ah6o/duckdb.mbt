///|
/// Whitebox helper to install a cancellation check hook during a test block.
fn[T] with_cancel_test_hook(hook : () -> Unit, body : () -> T) -> T {
  let prev = cancel_test_hook.val
  cancel_test_hook.val = Some(hook)
  defer {
    cancel_test_hook.val = prev
  }
  body()
}

///|
/// Collect all chunks from a `QueryStream` into a `QueryOutput`-compatible representation.
fn drain_query_stream(
  stream : QueryStream,
) -> (Array[String], Array[LogicalType], Array[Chunk]) raise {
  let chunks : Array[Chunk] = []
  while true {
    match stream.next_chunk() {
      Some(chunk) => chunks.push(chunk)
      None => break
    }
  }
  (stream.names(), stream.types(), chunks)
}

///|
/// Flatten an array of chunks into canonical text rows.
fn canonical_rows_from_chunks(chunks : Array[Chunk]) -> Array[String] {
  let rows : Array[String] = []
  for chunk in chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_canonical_string())
      }
      rows.push(cells.join("|"))
    }
  }
  rows
}

///|
/// Assert that `Database::open_query` produces identical schema, types, row count, NULLs, and
/// row order to `Database::execute`.
fn assert_open_query_matches_execute(
  execute_db : Database,
  stream_db : Database,
  sql : String,
) -> Unit raise {
  let expected = match execute_db.execute(sql) {
    Ok(output) => output
    Err(error) => fail("execute failed for '" + sql + "': " + error.message())
  }
  let stream = match stream_db.open_query(sql) {
    Ok(s) => s
    Err(error) =>
      fail("open_query failed for '" + sql + "': " + error.message())
  }
  assert_eq(stream.names(), expected.names)
  assert_eq(stream.types(), expected.types)
  let (_, _, stream_chunks) = drain_query_stream(stream)
  assert_eq(stream.is_finished(), true)
  // Calling next_chunk() past finished keeps returning None.
  assert_true(stream.next_chunk() is None)
  let expected_rows = canonical_rows_from_chunks(expected.chunks)
  let actual_rows = canonical_rows_from_chunks(stream_chunks)
  assert_eq(actual_rows.length(), expected_rows.length())
  assert_eq(actual_rows, expected_rows)
}

///|
test "cancel token unit lifecycle and Interrupted error category" {
  let token = CancelToken::new()
  assert_eq(token.is_cancelled(), false)
  token.check()

  token.cancel()
  assert_eq(token.is_cancelled(), true)
  // Idempotent second cancel.
  token.cancel()
  assert_eq(token.is_cancelled(), true)

  let caught : EngineError? = try {
    token.check()
    None
  } catch {
    error => Some(error)
  }
  match caught {
    Some(EngineError::Interrupted(message~) as err) => {
      assert_eq(message, "Query interrupted")
      assert_eq(err.message(), "Query interrupted")
      assert_true(err.category() == ErrorCategory::Interrupted)
      assert_eq(err.category().name(), "interrupted")
    }
    Some(other) => fail("expected Interrupted, got " + other.message())
    None => fail("expected check() to raise Interrupted")
  }
}

///|
test "pre-cancelled token immediately aborts execute_cancellable and open_query" {
  let db = Database::new()
  let token = CancelToken::new()
  token.cancel()

  match
    db.execute_cancellable(
      "CREATE TABLE should_not_exist (a INT); SELECT 1", token,
    ) {
    Ok(_) => fail("expected Interrupted error")
    Err(error) => {
      assert_true(error.category() == ErrorCategory::Interrupted)
      assert_eq(error.category().name(), "interrupted")
    }
  }
  assert_true(db.find_table("should_not_exist") is None)

  match
    db.open_query(
      "CREATE TABLE also_not_created (a INT); SELECT 1",
      cancel=Some(token),
    ) {
    Ok(_) => fail("expected Interrupted error from open_query")
    Err(error) => {
      assert_true(error.category() == ErrorCategory::Interrupted)
      assert_eq(error.message(), "Query interrupted")
    }
  }
  assert_true(db.find_table("also_not_created") is None)

  // Database remains clean and usable after pre-cancelled errors.
  assert_true(active_exec_context.val.cancel_token is None)
  assert_true(active_exec_context.val.stream_token is None)
  let ok_out = match db.execute("SELECT 43 AS v") {
    Ok(out) => out
    Err(e) => fail("unexpected error: " + e.message())
  }
  assert_eq(canonical_rows_from_chunks(ok_out.chunks), ["43"])
}

///|
test "open_query over range(50000) is lazy and cancel aborts remaining 47952 rows" {
  let db = Database::new()
  let token = CancelToken::new()
  let stream = match
    db.open_query("SELECT range FROM range(50000)", cancel=Some(token)) {
    Ok(s) => s
    Err(e) => fail("open_query failed: " + e.message())
  }
  assert_eq(stream.names(), ["range"])
  assert_eq(stream.types(), [LogicalType::BigInt])
  assert_eq(stream.cursor, 0)
  assert_eq(stream.is_finished(), false)

  let first = match stream.next_chunk() {
    Some(chunk) => chunk
    None => fail("expected first chunk")
  }
  assert_eq(first.row_count, 2048)
  assert_eq(first.value_at(0, 0).to_canonical_string(), "0")
  assert_eq(first.value_at(2047, 0).to_canonical_string(), "2047")
  assert_eq(stream.cursor, 2048)
  assert_eq(stream.is_finished(), false)

  token.cancel()
  let next_res : Result[Chunk?, EngineError] = Ok(stream.next_chunk()) catch {
    error => Err(error)
  }
  match next_res {
    Err(EngineError::Interrupted(_)) => ()
    Err(other) => fail("expected Interrupted, got " + other.message())
    Ok(_) => fail("expected next_chunk() to raise Interrupted after cancel")
  }
  assert_eq(stream.cursor, 2048)
  assert_eq(stream.is_finished(), true)

  // Subsequent next_chunk() after cancel continues raising Interrupted.
  let second_res : Result[Chunk?, EngineError] = Ok(stream.next_chunk()) catch {
    error => Err(error)
  }
  assert_true(second_res is Err(EngineError::Interrupted(_)))

  // Database state is clean after cancellation.
  assert_true(active_exec_context.val.cancel_token is None)
  assert_true(active_exec_context.val.stream_token is None)
  let follow = match db.execute("SELECT 43") {
    Ok(out) => out
    Err(e) => fail("follow-up execute failed: " + e.message())
  }
  assert_eq(canonical_rows_from_chunks(follow.chunks), ["43"])
}

///|
test "open_query over generate_series and QueryStream::cancel abort early" {
  let db = Database::new()
  let stream = match
    db.open_query("SELECT g FROM generate_series(1, 50000) AS s(g)") {
    Ok(s) => s
    Err(e) => fail("open_query failed: " + e.message())
  }
  let c1 = match stream.next_chunk() {
    Some(chunk) => chunk
    None => fail("expected chunk")
  }
  assert_eq(c1.row_count, 2048)
  assert_eq(c1.value_at(0, 0).to_canonical_string(), "1")
  assert_eq(c1.value_at(2047, 0).to_canonical_string(), "2048")
  assert_eq(stream.cursor, 2048)

  stream.cancel()
  let err_res : Result[Chunk?, EngineError] = Ok(stream.next_chunk()) catch {
    error => Err(error)
  }
  assert_true(err_res is Err(EngineError::Interrupted(_)))
  assert_eq(stream.cursor, 2048)
  assert_eq(stream.is_finished(), true)
}

///|
test "open_query over large table is lazy, handles offsets, and respects cancel" {
  let db = Database::new()
  ignore(
    db.execute(
      "CREATE TABLE big_t AS SELECT i::INTEGER AS id, (i * 10)::INTEGER AS val FROM range(6000) t(i)",
    ),
  )
  let token = CancelToken::new()
  let stream = match
    db.open_query(
      "SELECT id, id + 1 AS next_id, val FROM big_t WHERE id >= 100",
      cancel=Some(token),
    ) {
    Ok(s) => s
    Err(e) => fail("open_query failed: " + e.message())
  }
  assert_eq(stream.names(), ["id", "next_id", "val"])
  assert_eq(stream.types(), [
    LogicalType::Integer,
    LogicalType::Integer,
    LogicalType::Integer,
  ])
  assert_eq(stream.cursor, 0)

  // Chunk 1: source rows 0..2047, filtered to 100..2047 (1948 rows).
  let c1 = match stream.next_chunk() {
    Some(chunk) => chunk
    None => fail("expected chunk 1")
  }
  assert_eq(c1.row_count, 1948)
  assert_eq(c1.value_at(0, 0).to_canonical_string(), "100")
  assert_eq(c1.value_at(0, 1).to_canonical_string(), "101")
  assert_eq(c1.value_at(0, 2).to_canonical_string(), "1000")
  assert_eq(stream.cursor, 2048)

  // Chunk 2: source rows 2048..4095 (offset > 0), verifying slice offset arithmetic & filter.
  let c2 = match stream.next_chunk() {
    Some(chunk) => chunk
    None => fail("expected chunk 2")
  }
  assert_eq(c2.row_count, 2048)
  assert_eq(c2.value_at(0, 0).to_canonical_string(), "2048")
  assert_eq(c2.value_at(0, 1).to_canonical_string(), "2049")
  assert_eq(c2.value_at(2047, 0).to_canonical_string(), "4095")
  assert_eq(c2.value_at(2047, 1).to_canonical_string(), "4096")
  assert_eq(stream.cursor, 4096)

  // Cancel before chunk 3 is ever scanned.
  token.cancel()
  let c3_res : Result[Chunk?, EngineError] = Ok(stream.next_chunk()) catch {
    error => Err(error)
  }
  assert_true(c3_res is Err(EngineError::Interrupted(_)))
  assert_eq(stream.cursor, 4096)
  assert_eq(stream.is_finished(), true)
}

///|
test "mid-query cooperative cancellation inside execute_cancellable across operators" {
  let db = Database::new()

  // 1. Multi-statement batch stops between statements.
  let batch_token = CancelToken::new()
  let mut batch_checks = 0
  let batch_res = with_cancel_test_hook(
    fn() {
      batch_checks = batch_checks + 1
      if batch_checks == 4 {
        batch_token.cancel()
      }
    },
    fn() {
      db.execute_cancellable(
        "CREATE TABLE s1 (x INT); CREATE TABLE s2 (x INT); CREATE TABLE s3 (x INT)",
        batch_token,
      )
    },
  )
  match batch_res {
    Err(EngineError::Interrupted(_)) => ()
    Err(other) => fail("expected Interrupted, got " + other.message())
    Ok(_) => fail("expected batch cancellation")
  }
  assert_true(db.find_table("s1") is Some(_))
  assert_true(db.find_table("s3") is None)

  // 2. Large range aggregation cancels mid-execution.
  let range_token = CancelToken::new()
  let mut range_checks = 0
  let range_res = with_cancel_test_hook(
    fn() {
      range_checks = range_checks + 1
      if range_checks == 5 {
        range_token.cancel()
      }
    },
    fn() {
      db.execute_cancellable("SELECT sum(range) FROM range(50000)", range_token)
    },
  )
  assert_true(range_res is Err(EngineError::Interrupted(_)))
  // Prove it stopped at check 5 rather than running all ~25+ 2048-row blocks.
  assert_eq(range_checks, 5)

  // 3. Large ORDER BY cancels mid-sort.
  let sort_token = CancelToken::new()
  let mut sort_checks = 0
  let sort_res = with_cancel_test_hook(
    fn() {
      sort_checks = sort_checks + 1
      if sort_checks == 6 {
        sort_token.cancel()
      }
    },
    fn() {
      db.execute_cancellable(
        "SELECT range FROM range(20000) ORDER BY range DESC", sort_token,
      )
    },
  )
  assert_true(sort_res is Err(EngineError::Interrupted(_)))
  assert_eq(sort_checks, 6)

  // 4. Selective filtered lazy stream cancels inside next_chunk() before reaching end.
  let filter_token = CancelToken::new()
  let mut filter_checks = 0
  let stream = match
    db.open_query(
      "SELECT range FROM range(100000) WHERE range > 99990",
      cancel=Some(filter_token),
    ) {
    Ok(s) => s
    Err(e) => fail("open_query failed: " + e.message())
  }
  let pull_res : Result[Chunk?, EngineError] = with_cancel_test_hook(
    fn() {
      filter_checks = filter_checks + 1
      if filter_checks == 4 {
        filter_token.cancel()
      }
    },
    fn() { Ok(stream.next_chunk()) catch { error => Err(error) } },
  )
  assert_true(pull_res is Err(EngineError::Interrupted(_)))
  assert_true(stream.cursor < 100000)

  // 5. Database remains completely clean after all mid-query cancellations.
  assert_true(active_exec_context.val.cancel_token is None)
  assert_true(active_exec_context.val.stream_token is None)
  assert_true(cancel_test_hook.val is None)
  assert_open_query_matches_execute(db, db, "SELECT 43 AS answer")
}

///|
test "QueryStream close() cleanly stops stream without raising Interrupted" {
  let db = Database::new()
  let stream = match db.open_query("SELECT range FROM range(10000)") {
    Ok(s) => s
    Err(e) => fail("open_query failed: " + e.message())
  }
  let first = match stream.next_chunk() {
    Some(c) => c
    None => fail("expected first chunk")
  }
  assert_eq(first.row_count, 2048)
  assert_eq(stream.cursor, 2048)

  stream.close()
  assert_eq(stream.is_finished(), true)
  assert_true(stream.next_chunk() is None)
  assert_true(stream.next_chunk() is None)
  assert_eq(stream.cursor, 2048)

  // Even if cancel() is called after close(), closed stream returns None cleanly.
  stream.cancel()
  assert_true(stream.next_chunk() is None)
}

///|
test "interleaved streams and executes do not leak cancellation state" {
  let db = Database::new()
  let t1 = CancelToken::new()
  let t2 = CancelToken::new()
  let s1 = match
    db.open_query("SELECT range FROM range(5000)", cancel=Some(t1)) {
    Ok(s) => s
    Err(e) => fail("s1 open_query failed: " + e.message())
  }
  let s2 = match
    db.open_query("SELECT range FROM range(5000)", cancel=Some(t2)) {
    Ok(s) => s
    Err(e) => fail("s2 open_query failed: " + e.message())
  }

  t1.cancel()
  let r1 : Result[Chunk?, EngineError] = Ok(s1.next_chunk()) catch {
    error => Err(error)
  }
  assert_true(r1 is Err(EngineError::Interrupted(_)))

  // s2 and db.execute remain unaffected.
  let c2 = match s2.next_chunk() {
    Some(chunk) => chunk
    None => fail("expected s2 chunk")
  }
  assert_eq(c2.row_count, 2048)
  assert_open_query_matches_execute(db, db, "SELECT 99 AS ok")
}

///|
test "equivalence: open_query matches Database::execute across query shapes" {
  let exec_db = Database::new()
  let stream_db = Database::new()

  // Scalar SELECT without FROM
  assert_open_query_matches_execute(exec_db, stream_db, "SELECT 42 AS answer")

  // Multi-chunk range() and empty range(0)
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT i, i * 2 AS dbl FROM range(6500) AS r(i)",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT i FROM range(0) AS r(i)",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT g FROM generate_series(1, 4500) AS s(g)",
  )

  // DDL / DML via both execute and open_query
  let setup = [
    "CREATE TABLE items (id INTEGER, grp INTEGER, label VARCHAR)", "INSERT INTO items SELECT i::INTEGER, (i % 7)::INTEGER, CASE WHEN i % 5 = 0 THEN NULL ELSE 'v' || i::VARCHAR END FROM range(5000) AS t(i)",
    "UPDATE items SET label = 'patched' WHERE id = 5", "DELETE FROM items WHERE id = 10",
  ]
  for stmt in setup {
    assert_open_query_matches_execute(exec_db, stream_db, stmt)
  }

  // Table scan with WHERE + LIMIT (including multi-chunk LIMIT > vector_size)
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT id, grp, label FROM items WHERE id % 3 = 0 LIMIT 2500",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT id, label FROM items LIMIT 0",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT id, label FROM items WHERE false",
  )

  // Generated columns on table scan across multiple chunks
  let gen_setup = [
    "CREATE TABLE gen_t (a INTEGER, b AS (a * 3 + 1))", "INSERT INTO gen_t SELECT i::INTEGER FROM range(4500) AS t(i)",
  ]
  for stmt in gen_setup {
    assert_open_query_matches_execute(exec_db, stream_db, stmt)
  }
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT a, b FROM gen_t WHERE a >= 2000 LIMIT 2200",
  )

  // Blocking operators: ORDER BY, GROUP BY, JOIN, WINDOW, VALUES
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT id, label FROM items WHERE id < 3000 ORDER BY id DESC",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT grp, count(*) AS cnt, sum(id) AS total FROM items GROUP BY grp ORDER BY grp",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT a.id, b.id AS rhs FROM (SELECT id FROM items WHERE id < 20) a JOIN (SELECT id FROM items WHERE id >= 10 AND id < 30) b ON a.id = b.id ORDER BY a.id",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT id, sum(id) OVER (ORDER BY id) AS running FROM items WHERE id < 2500",
  )
  assert_open_query_matches_execute(
    exec_db, stream_db, "SELECT id, label FROM (VALUES (1, 'a'), (2, NULL), (3, 'c')) AS t(id, label)",
  )

  // Multi-statement SQL ending in a query
  assert_open_query_matches_execute(
    exec_db, stream_db, "CREATE TABLE ms_t (k INT); INSERT INTO ms_t VALUES (3), (1), (2); SELECT k FROM ms_t ORDER BY k",
  )

  // Non-default vector_size and optimizer-off parity
  let small_exec = Database::with_vector_size(128)
  let small_stream = Database::with_vector_size(128)
  assert_open_query_matches_execute(
    small_exec, small_stream, "SELECT i, i + 10 AS p FROM range(500) AS t(i) WHERE i % 4 = 1 LIMIT 70",
  )
  assert_open_query_matches_execute(
    exec_db.with_optimizer(false),
    stream_db.with_optimizer(false),
    "SELECT i, i * 2 AS d FROM range(3000) AS t(i) LIMIT 2100",
  )
}
