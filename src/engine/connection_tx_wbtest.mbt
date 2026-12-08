///|
fn tx_test_rows(output : QueryOutput) -> Array[Array[String]] {
  let out : Array[Array[String]] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let row : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        row.push(chunk.columns[c].value_at(r).to_duckdb_string())
      }
      out.push(row)
    }
  }
  out
}

///|
fn tx_test_stream_rows(
  stream : QueryStream,
) -> Array[Array[String]] raise Error {
  let out : Array[Array[String]] = []
  while true {
    match stream.next_chunk() {
      None => break
      Some(chunk) =>
        for r = 0; r < chunk.row_count; r = r + 1 {
          let row : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            row.push(chunk.columns[c].value_at(r).to_duckdb_string())
          }
          out.push(row)
        }
    }
  }
  out
}

///|
fn tx_test_assert_tx_err(
  res : Result[QueryOutput, EngineError],
) -> Unit raise Error {
  match res {
    Err(EngineError::Transaction(_)) => ()
    Err(other) =>
      fail("expected Transaction error, got " + other.category().name())
    Ok(_) => fail("expected Transaction error, got Ok")
  }
}

///|
test "Connection isolates session settings, TEMP objects, and PREPARE across siblings" {
  let db = Database::new()
  let c1 = db.connect()
  let c2 = db.connect()

  // Session settings stay isolated per connection.
  ignore(c1.execute("SET integer_division = true").unwrap())
  ignore(c1.execute("SET default_collation = 'nocase'").unwrap())
  assert_eq(tx_test_rows(c1.execute("SELECT 7 / 2, 'a' = 'A'").unwrap()), [
    ["3", "true"],
  ])
  assert_eq(tx_test_rows(c2.execute("SELECT 7 / 2, 'a' = 'A'").unwrap()), [
    ["3.5", "false"],
  ])

  // TEMP tables, views, sequences stay isolated per connection.
  ignore(
    c1
    .execute("CREATE TEMP TABLE t (v INT); INSERT INTO t VALUES (10)")
    .unwrap(),
  )
  ignore(c1.execute("CREATE TEMP VIEW tv AS SELECT v * 2 AS x FROM t").unwrap())
  ignore(c1.execute("CREATE TEMP SEQUENCE ts START 100").unwrap())

  ignore(
    c2
    .execute("CREATE TEMP TABLE t (v INT); INSERT INTO t VALUES (20)")
    .unwrap(),
  )
  assert_eq(
    tx_test_rows(c1.execute("SELECT x, nextval('ts') FROM tv").unwrap()),
    [["20", "100"]],
  )
  assert_eq(tx_test_rows(c2.execute("SELECT v FROM t").unwrap()), [["20"]])
  match c2.execute("SELECT * FROM tv") {
    Err(EngineError::Catalog(_)) => ()
    Err(other) =>
      fail(
        "expected Catalog error on sibling TEMP view, got " +
        other.category().name(),
      )
    Ok(_) => fail("expected Catalog error on sibling TEMP view, got Ok")
  }

  // Connection::close() cleans up TEMP objects and rejects future calls.
  c1.close()
  assert_eq(tx_test_rows(c2.execute("SELECT v FROM t").unwrap()), [["20"]])
  tx_test_assert_tx_err(c1.execute("SELECT 1"))
  match c1.open_query("SELECT 1") {
    Err(EngineError::Transaction(_)) => ()
    Ok(_) => fail("expected open_query to fail on closed connection")
    Err(other) =>
      fail(
        "expected Transaction error on closed open_query, got " +
        other.category().name(),
      )
  }
}

///|
test "transaction syntax variants and DuckDB Transaction error semantics" {
  let db = Database::new()
  let conn = db.connect()
  assert_true(!conn.in_transaction())

  // COMMIT / ROLLBACK outside active tx -> EngineError::Transaction.
  tx_test_assert_tx_err(conn.execute("COMMIT"))
  tx_test_assert_tx_err(conn.execute("ROLLBACK TRANSACTION"))
  tx_test_assert_tx_err(conn.execute("ABORT"))
  tx_test_assert_tx_err(conn.execute("END TRANSACTION"))

  // START TRANSACTION / COMMIT TRANSACTION
  ignore(conn.execute("START TRANSACTION").unwrap())
  assert_true(conn.in_transaction())
  ignore(
    conn.execute("CREATE TABLE accounts (id INT PRIMARY KEY, bal INT)").unwrap(),
  )
  ignore(conn.execute("INSERT INTO accounts VALUES (1, 100)").unwrap())
  ignore(conn.execute("COMMIT TRANSACTION").unwrap())
  assert_true(!conn.in_transaction())

  // Nested BEGIN raises Transaction & aborts tx; ABORT clears it cleanly.
  ignore(conn.execute("BEGIN TRANSACTION").unwrap())
  ignore(conn.execute("INSERT INTO accounts VALUES (2, 200)").unwrap())
  tx_test_assert_tx_err(conn.execute("BEGIN"))
  tx_test_assert_tx_err(conn.execute("SELECT * FROM accounts"))
  ignore(conn.execute("ABORT TRANSACTION").unwrap())
  assert_true(!conn.in_transaction())
  assert_eq(
    tx_test_rows(
      conn.execute("SELECT id, bal FROM accounts ORDER BY id").unwrap(),
    ),
    [["1", "100"]],
  )

  // Runtime/constraint error inside tx marks tx aborted; COMMIT rolls back and closes tx.
  ignore(conn.execute("BEGIN").unwrap())
  ignore(conn.execute("INSERT INTO accounts VALUES (3, 300)").unwrap())
  match conn.execute("INSERT INTO accounts VALUES (1, 999)") {
    Err(EngineError::Constraint(_)) => ()
    Err(other) =>
      fail("expected Constraint error, got " + other.category().name())
    Ok(_) => fail("expected Constraint error, got Ok")
  }
  tx_test_assert_tx_err(conn.execute("SELECT * FROM accounts"))
  ignore(conn.execute("COMMIT").unwrap())
  assert_true(!conn.in_transaction())
  assert_eq(
    tx_test_rows(
      conn.execute("SELECT id, bal FROM accounts ORDER BY id").unwrap(),
    ),
    [["1", "100"]],
  )
}

///|
test "snapshot isolation: no dirty reads, no non-repeatable reads, read-your-own-writes" {
  let db = Database::new()
  ignore(
    db
    .execute(
      "CREATE TABLE kv (k INT PRIMARY KEY, v VARCHAR); INSERT INTO kv VALUES (1, 'init')",
    )
    .unwrap(),
  )
  ignore(db.execute("CREATE TABLE log (id INT)").unwrap())

  let c1 = db.connect()
  let c2 = db.connect()

  // c1 starts snapshot tx at commit_version with (1, 'init').
  ignore(c1.execute("BEGIN").unwrap())
  ignore(c1.execute("INSERT INTO kv VALUES (2, 'uncommitted')").unwrap())
  // No dirty read in c2.
  assert_eq(
    tx_test_rows(c2.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
    [["1", "init"]],
  )
  // Read-your-own-writes in c1.
  assert_eq(
    tx_test_rows(c1.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
    [["1", "init"], ["2", "uncommitted"]],
  )

  // c2 commits auto-commit updates on log and kv(1) -> c1 must NOT see them (snapshot isolation).
  ignore(c2.execute("INSERT INTO log VALUES (99)").unwrap())
  ignore(c2.execute("UPDATE kv SET v = 'committed_by_c2' WHERE k = 1").unwrap())
  assert_eq(tx_test_rows(c1.execute("SELECT id FROM log").unwrap()), [])
  assert_eq(
    tx_test_rows(c1.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
    [["1", "init"], ["2", "uncommitted"]],
  )

  // Note: c1 wrote `kv`, so committing c1 conflicts with c2's write on `kv`.
  tx_test_assert_tx_err(c1.execute("COMMIT"))
  assert_true(!c1.in_transaction())
  // c2 sees committed state without c1's aborted row 2.
  assert_eq(
    tx_test_rows(c2.execute("SELECT k, v FROM kv ORDER BY k").unwrap()),
    [["1", "committed_by_c2"]],
  )
  // New statement on c1 sees latest snapshot including c2's commit.
  assert_eq(tx_test_rows(c1.execute("SELECT id FROM log").unwrap()), [["99"]])
}

///|
test "non-conflicting commits succeed while write-write and DDL conflicts abort with EngineError::Transaction" {
  let db = Database::new()
  ignore(
    db.execute("CREATE TABLE t_a (x INT); CREATE TABLE t_b (x INT)").unwrap(),
  )

  let c1 = db.connect()
  let c2 = db.connect()

  // Non-conflicting concurrent writes to distinct tables both commit cleanly.
  ignore(c1.execute("BEGIN; INSERT INTO t_a VALUES (1)").unwrap())
  ignore(c2.execute("BEGIN; INSERT INTO t_b VALUES (2)").unwrap())
  ignore(c1.execute("COMMIT").unwrap())
  ignore(c2.execute("COMMIT").unwrap())
  assert_eq(
    tx_test_rows(db.execute("SELECT a.x, b.x FROM t_a a, t_b b").unwrap()),
    [["1", "2"]],
  )

  // Concurrent write-write conflict between two explicit transactions on t_a.
  ignore(c1.execute("BEGIN; UPDATE t_a SET x = 10").unwrap())
  ignore(c2.execute("BEGIN; INSERT INTO t_a VALUES (20)").unwrap())
  ignore(c1.execute("COMMIT").unwrap())
  tx_test_assert_tx_err(c2.execute("COMMIT"))
  assert_eq(tx_test_rows(db.execute("SELECT x FROM t_a ORDER BY x").unwrap()), [
    ["10"],
  ])

  // Concurrent DDL DROP TABLE conflict.
  ignore(c1.execute("BEGIN; INSERT INTO t_b VALUES (3)").unwrap())
  ignore(c2.execute("DROP TABLE t_b").unwrap())
  tx_test_assert_tx_err(c1.execute("COMMIT"))

  // Concurrent CREATE TABLE same name conflict.
  ignore(c1.execute("BEGIN; CREATE TABLE t_new (x INT)").unwrap())
  ignore(c2.execute("CREATE TABLE t_new (x INT)").unwrap())
  tx_test_assert_tx_err(c1.execute("COMMIT"))
}

///|
test "Connection::close() auto-rollbacks active tx and fires external catalog tx callbacks cleanly" {
  let db = Database::new()
  ignore(
    db
    .execute("CREATE TABLE local_t (x INT); INSERT INTO local_t VALUES (1)")
    .unwrap(),
  )

  let events : Array[String] = []
  let other_events : Array[String] = []
  let ext_tbl : ExternalTable = {
    catalog: "ext",
    schema: "main",
    name: "remote_t",
    columns: ["v"],
    types: [LogicalType::Integer],
    scan: fn(_) {
      let col = Column::nulls(LogicalType::Integer, 0).append([Scalar::Int(7L)])
      match Chunk::make([LogicalType::Integer], [col]) {
        Ok(c) => Ok([c])
        Err(m) => Err(EngineError::Internal(message=m))
      }
    },
    insert: Some(fn(_) { Ok(1L) }),
  }
  ignore(
    db
    .attach_catalog({
      name: "ext",
      list_schemas: fn() { Ok(["main"]) },
      list_tables: fn(_) { Ok([ext_tbl]) },
      lookup_table: fn(s, t) {
        if s.to_lower() == "main" && t.to_lower() == "remote_t" {
          Ok(Some(ext_tbl))
        } else {
          Ok(None)
        }
      },
      on_begin: Some(fn() {
        events.push("begin")
        Ok(())
      }),
      on_commit: Some(fn() {
        events.push("commit")
        Ok(())
      }),
      on_rollback: Some(fn() {
        events.push("rollback")
        Ok(())
      }),
      execute_ddl: None,
    })
    .unwrap(),
  )
  ignore(
    db
    .attach_catalog({
      name: "unused",
      list_schemas: fn() { Ok(["main"]) },
      list_tables: fn(_) { Ok([]) },
      lookup_table: fn(_, _) { Ok(None) },
      on_begin: Some(fn() {
        other_events.push("begin")
        Ok(())
      }),
      on_commit: Some(fn() {
        other_events.push("commit")
        Ok(())
      }),
      on_rollback: Some(fn() {
        other_events.push("rollback")
        Ok(())
      }),
      execute_ddl: None,
    })
    .unwrap(),
  )

  // Tx only reading local_t does NOT fire external callbacks.
  let c1 = db.connect()
  ignore(c1.execute("BEGIN; SELECT * FROM local_t; COMMIT").unwrap())
  assert_eq(events, [])
  assert_eq(other_events, [])

  // Tx touching ext via INSERT INTO fires on_begin once then on_commit.
  ignore(
    c1
    .execute(
      "BEGIN; INSERT INTO ext.remote_t VALUES (9); SELECT * FROM ext.remote_t; COMMIT",
    )
    .unwrap(),
  )
  assert_eq(events, ["begin", "commit"])
  assert_eq(other_events, [])

  // Tx opened with open_query + Connection::close() auto-rollbacks both local_t and ext.
  events.clear()
  ignore(c1.execute("BEGIN; INSERT INTO local_t VALUES (99)").unwrap())
  let stream = c1.open_query("SELECT * FROM ext.remote_t").unwrap()
  assert_eq(tx_test_stream_rows(stream), [["7"]])
  assert_eq(events, ["begin"])
  c1.close()
  assert_true(!c1.in_transaction())
  assert_eq(events, ["begin", "rollback"])
  assert_eq(tx_test_rows(db.execute("SELECT x FROM local_t").unwrap()), [["1"]])
}

///|
test "Database::execute, execute_cancellable, and open_query remain backward compatible via default connection" {
  let db = Database::new()
  let tok = CancelToken::new()
  ignore(
    db
    .execute_cancellable(
      "BEGIN; CREATE TABLE compat (v INT); INSERT INTO compat VALUES (42); COMMIT",
      tok,
    )
    .unwrap(),
  )
  let stream = db.open_query("SELECT v FROM compat").unwrap()
  assert_eq(tx_test_stream_rows(stream), [["42"]])
}

///|
test "explicit ROLLBACK reverts TEMP objects, persistent DDL/DML, and external catalog writes" {
  let db = Database::new()
  let conn = db.connect()
  ignore(
    conn
    .execute(
      "CREATE TEMP TABLE tmp_keep (v INT); INSERT INTO tmp_keep VALUES (1)",
    )
    .unwrap(),
  )
  ignore(
    conn
    .execute(
      "CREATE TABLE perm_keep (v INT); INSERT INTO perm_keep VALUES (10)",
    )
    .unwrap(),
  )

  ignore(conn.execute("BEGIN").unwrap())
  ignore(conn.execute("INSERT INTO tmp_keep VALUES (2)").unwrap())
  ignore(conn.execute("CREATE TEMP TABLE tmp_drop (x INT)").unwrap())
  ignore(conn.execute("DELETE FROM perm_keep").unwrap())
  ignore(conn.execute("CREATE VIEW v_drop AS SELECT 1 AS a").unwrap())
  ignore(conn.execute("CREATE SEQUENCE seq_drop START 5").unwrap())
  ignore(conn.execute("ROLLBACK").unwrap())

  assert_eq(
    tx_test_rows(conn.execute("SELECT v FROM tmp_keep ORDER BY v").unwrap()),
    [["1"]],
  )
  assert_eq(tx_test_rows(conn.execute("SELECT v FROM perm_keep").unwrap()), [
    ["10"],
  ])
  for
    sql in [
      "SELECT * FROM tmp_drop", "SELECT * FROM v_drop", "SELECT nextval('seq_drop')",
    ] {
    match conn.execute(sql) {
      Err(EngineError::Catalog(_)) => ()
      Err(other) =>
        fail(
          "expected Catalog after ROLLBACK for " +
          sql +
          ", got " +
          other.category().name(),
        )
      Ok(_) => fail("expected rolled-back object to disappear: " + sql)
    }
  }
}

///|
test "persistent sequence snapshot isolation, conflict detection, and nextval rollback semantics" {
  let db = Database::new()
  let c1 = db.connect()
  let c2 = db.connect()
  ignore(c1.execute("CREATE SEQUENCE s_base START 5").unwrap())

  // Sibling sequence created after c1 BEGIN stays invisible to c1 and survives c1 ROLLBACK/close().
  ignore(c1.execute("BEGIN").unwrap())
  ignore(c2.execute("CREATE SEQUENCE s_sib START 50").unwrap())
  match c1.execute("SELECT nextval('s_sib')") {
    Err(EngineError::Catalog(_)) => ()
    Err(other) =>
      fail(
        "expected Catalog error for snapshot isolation on sequence, got " +
        other.category().name(),
      )
    Ok(_) => fail("c1 should not see sibling-committed sequence")
  }
  ignore(c1.execute("ROLLBACK").unwrap())
  assert_eq(tx_test_rows(c2.execute("SELECT nextval('s_sib')").unwrap()), [
    ["50"],
  ])

  // nextval on pre-existing sequence interleaves concurrently with no duplicates, advances
  // monotonically across erroring statements and QueryStream pulls, and does not rewind on ROLLBACK.
  ignore(c1.execute("BEGIN").unwrap())
  assert_eq(tx_test_rows(c2.execute("SELECT nextval('s_base')").unwrap()), [
    ["5"],
  ])
  assert_eq(tx_test_rows(c1.execute("SELECT nextval('s_base')").unwrap()), [
    ["6"],
  ])
  assert_eq(tx_test_rows(c1.execute("SELECT nextval('s_base')").unwrap()), [
    ["7"],
  ])
  assert_eq(tx_test_rows(c2.execute("SELECT nextval('s_base')").unwrap()), [
    ["8"],
  ])
  match c1.execute("SELECT nextval('s_base'), 1 // 0") {
    Err(EngineError::InvalidInput(_)) => ()
    Err(other) =>
      fail(
        "expected InvalidInput on div-by-zero, got " + other.category().name(),
      )
    Ok(_) => fail("expected div-by-zero error")
  }
  ignore(c1.execute("ROLLBACK").unwrap())
  assert_eq(tx_test_rows(c2.execute("SELECT nextval('s_base')").unwrap()), [
    ["10"],
  ])

  let stream_db = Database::with_vector_size(1)
  let s1 = stream_db.connect()
  let s2 = stream_db.connect()
  ignore(s1.execute("CREATE SEQUENCE seq_stream START 100").unwrap())
  ignore(s1.execute("BEGIN").unwrap())
  let st = s1.open_query("SELECT nextval('seq_stream') FROM range(2)").unwrap()
  let ch0 = st.next_chunk().unwrap()
  assert_eq(ch0.columns[0].value_at(0).to_duckdb_string(), "100")
  assert_eq(tx_test_rows(s2.execute("SELECT nextval('seq_stream')").unwrap()), [
    ["101"],
  ])
  let ch1 = st.next_chunk().unwrap()
  assert_eq(ch1.columns[0].value_at(0).to_duckdb_string(), "102")
  ignore(s1.execute("ROLLBACK").unwrap())

  // Concurrent sequence name conflict aborts commit with Transaction error, and c1.close() preserves s_sib.
  ignore(c1.execute("BEGIN; CREATE SEQUENCE s_race START 1").unwrap())
  ignore(c2.execute("CREATE SEQUENCE s_race START 10").unwrap())
  tx_test_assert_tx_err(c1.execute("COMMIT"))
  assert_eq(
    tx_test_rows(
      c2.execute("SELECT nextval('s_race'), nextval('s_sib')").unwrap(),
    ),
    [["10", "51"]],
  )

  ignore(c1.execute("BEGIN; CREATE SEQUENCE s_uncommitted START 99").unwrap())
  c1.close()
  assert_eq(tx_test_rows(c2.execute("SELECT nextval('s_sib')").unwrap()), [
    ["52"],
  ])
  match c2.execute("SELECT nextval('s_uncommitted')") {
    Err(EngineError::Catalog(_)) => ()
    _ => fail("uncommitted sequence should not leak after close()")
  }
}

///|
test "ENUM, ALIAS, MACRO, PREPARE isolation, rollback, and conflict detection" {
  let db = Database::new()
  let c1 = db.connect()
  let c2 = db.connect()

  // PREPARE isolation across connections.
  ignore(c1.execute("PREPARE add_one AS SELECT $1::INT + 1").unwrap())
  assert_eq(tx_test_rows(c1.execute("EXECUTE add_one(41)").unwrap()), [["42"]])
  match c2.execute("EXECUTE add_one(1)") {
    Err(EngineError::Binder(_)) => ()
    Err(other) =>
      fail(
        "expected Binder error for sibling PREPARE isolation, got " +
        other.category().name(),
      )
    Ok(_) => fail("c2 should not execute c1's prepared statement")
  }
  ignore(c1.execute("DEALLOCATE add_one").unwrap())

  // ENUM / ALIAS / scalar & table MACRO inside tx isolate from sibling and roll back cleanly.
  ignore(c1.execute("BEGIN").unwrap())
  ignore(
    c1
    .execute(
      "CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE TYPE uid AS BIGINT; CREATE MACRO dbl(x) AS x * 2; CREATE MACRO tmac(n) AS TABLE SELECT n AS v",
    )
    .unwrap(),
  )
  assert_eq(
    tx_test_rows(
      c1.execute("SELECT 'sad'::mood, 7::uid, dbl(3), v FROM tmac(9)").unwrap(),
    ),
    [["sad", "7", "6", "9"]],
  )
  match c2.execute("SELECT 1::uid") {
    Err(_) => ()
    Ok(_) => fail("c2 should not see uncommitted alias type uid")
  }
  ignore(c1.execute("ROLLBACK").unwrap())
  for bad_sql in ["SELECT 'sad'::mood", "SELECT 1::uid"] {
    match c1.execute(bad_sql) {
      Err(_) => ()
      Ok(_) => fail("expected rolled-back type error for " + bad_sql)
    }
  }
  match c1.execute("SELECT * FROM tmac(1)") {
    Err(_) => ()
    Ok(_) => fail("expected rolled-back table macro tmac to disappear")
  }

  // Concurrent type & macro creation conflict on COMMIT.
  ignore(c1.execute("BEGIN; CREATE TYPE c_alias AS BIGINT").unwrap())
  ignore(c2.execute("CREATE TYPE c_alias AS VARCHAR").unwrap())
  tx_test_assert_tx_err(c1.execute("COMMIT"))

  ignore(c1.execute("BEGIN; CREATE MACRO m_race(x) AS x + 1").unwrap())
  ignore(c2.execute("CREATE MACRO m_race(x) AS x + 2").unwrap())
  tx_test_assert_tx_err(c1.execute("COMMIT"))
}

///|
test "pre-runtime errors abort tx, on_commit failure rolls back atomically, and append_chunk updates OCC versions" {
  let db = Database::new()
  ignore(
    db
    .execute(
      "CREATE TABLE t_occ (id BIGINT, name VARCHAR); CREATE TABLE t_perm (v INT); INSERT INTO t_perm VALUES (1)",
    )
    .unwrap(),
  )
  let c1 = db.connect()

  // split_sql_statements error inside active tx marks tx aborted.
  ignore(c1.execute("BEGIN; INSERT INTO t_perm VALUES (2)").unwrap())
  match c1.execute("SELECT 'unterminated") {
    Err(EngineError::Parse(_)) => ()
    _ => fail("expected Parse error for unterminated literal")
  }
  tx_test_assert_tx_err(c1.execute("SELECT * FROM t_perm"))
  ignore(c1.execute("ROLLBACK").unwrap())
  assert_eq(tx_test_rows(db.execute("SELECT v FROM t_perm").unwrap()), [["1"]])

  // Cancelled execute_cancellable / open_query / QueryStream::next_chunk inside tx mark tx aborted.
  let tok = CancelToken::new()
  tok.cancel()
  ignore(c1.execute("BEGIN").unwrap())
  match c1.execute_cancellable("SELECT 1", tok) {
    Err(EngineError::Interrupted(_)) => ()
    _ => fail("expected Interrupted on execute_cancellable")
  }
  tx_test_assert_tx_err(c1.execute("SELECT 1"))
  ignore(c1.execute("ROLLBACK").unwrap())

  ignore(c1.execute("BEGIN").unwrap())
  match c1.open_query("SELECT 1", cancel=Some(tok)) {
    Err(EngineError::Interrupted(_)) => ()
    _ => fail("expected Interrupted on open_query")
  }
  tx_test_assert_tx_err(c1.execute("SELECT 1"))
  ignore(c1.execute("ROLLBACK").unwrap())

  let tok2 = CancelToken::new()
  ignore(c1.execute("BEGIN").unwrap())
  let st = c1
    .open_query("SELECT range FROM range(5000)", cancel=Some(tok2))
    .unwrap()
  ignore(st.next_chunk())
  tok2.cancel()
  let interrupted = try {
    ignore(st.next_chunk())
    false
  } catch {
    EngineError::Interrupted(_) => true
    _ => false
  }
  assert_true(interrupted)
  tx_test_assert_tx_err(c1.execute("SELECT 1"))
  ignore(c1.execute("ROLLBACK").unwrap())

  // append_chunk and discard_table_prefix bump OCC versions so conflicting tx COMMIT aborts.
  let c_col1 = Column::nulls(LogicalType::BigInt, 0).append([Scalar::Int(10L)])
  let c_col2 = Column::nulls(LogicalType::Varchar, 0).append([
    Scalar::String("a"),
  ])
  let chunk = Chunk::make([LogicalType::BigInt, LogicalType::Varchar], [
    c_col1, c_col2,
  ]).unwrap()
  ignore(c1.execute("BEGIN; INSERT INTO t_occ VALUES (1, 'tx')").unwrap())
  ignore(db.append_chunk("t_occ", ["id", "name"], chunk).unwrap())
  tx_test_assert_tx_err(c1.execute("COMMIT"))

  ignore(c1.execute("BEGIN; INSERT INTO t_occ VALUES (2, 'tx2')").unwrap())
  ignore(db.discard_table_prefix("t_occ", 1).unwrap())
  tx_test_assert_tx_err(c1.execute("COMMIT"))

  // ExternalCatalog on_commit failure prevents local persistent writes and triggers on_rollback.
  let log_events : Array[String] = []
  let ext_tbl : ExternalTable = {
    catalog: "failcat",
    schema: "main",
    name: "t",
    columns: ["x"],
    types: [LogicalType::Integer],
    scan: fn(_) {
      let col = Column::nulls(LogicalType::Integer, 0).append([Scalar::Int(5L)])
      Ok([Chunk::make([LogicalType::Integer], [col]).unwrap()])
    },
    insert: None,
  }
  ignore(
    db
    .attach_catalog({
      name: "failcat",
      list_schemas: fn() { Ok(["main"]) },
      list_tables: fn(_) { Ok([ext_tbl]) },
      lookup_table: fn(_, _) { Ok(Some(ext_tbl)) },
      on_begin: Some(fn() {
        log_events.push("begin")
        Ok(())
      }),
      on_commit: Some(fn() {
        log_events.push("commit_fail")
        Err(EngineError::Transaction(message="remote commit failed"))
      }),
      on_rollback: Some(fn() {
        log_events.push("rollback")
        Ok(())
      }),
      execute_ddl: None,
    })
    .unwrap(),
  )
  ignore(
    c1
    .execute("BEGIN; INSERT INTO t_perm VALUES (999); SELECT * FROM failcat.t")
    .unwrap(),
  )
  tx_test_assert_tx_err(c1.execute("COMMIT"))
  assert_true(!c1.in_transaction())
  assert_eq(log_events, ["begin", "commit_fail", "rollback"])
  assert_eq(tx_test_rows(db.execute("SELECT v FROM t_perm").unwrap()), [["1"]])
}
