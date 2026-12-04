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
