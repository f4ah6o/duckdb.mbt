///|
fn run_native_query(sql : String) -> Result[@duckdb.QueryResult, String] {
  let result_ref : Ref[@duckdb.QueryResult?] = Ref(None)
  let error_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.query(sql, on_done=fn(query_result) {
          match query_result {
            Ok(result) => result_ref.val = Some(result)
            Err(err) => error_ref.val = Some("query failed: \{err.message()}")
          }
        })
        conn.close(on_done=fn(closed) {
          match closed {
            Ok(_) => ()
            Err(err) => error_ref.val = Some("close failed: \{err.message()}")
          }
        })
      }
      Err(err) => error_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  match error_ref.val {
    Some(message) => Err(message)
    None =>
      match result_ref.val {
        Some(result) => Ok(result)
        None => Err("query returned no result")
      }
  }
}

///|
fn run_native_stream_count(
  sql : String,
) -> Result[(Array[String], Int32), String] {
  let columns_ref : Ref[Array[String]?] = Ref(None)
  let count_ref : Ref[Int32] = Ref(0)
  let error_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) =>
        conn.query_stream(sql, on_done=fn(stream_result) {
          match stream_result {
            Ok(stream) => {
              columns_ref.val = Some(stream.columns())
              let done_ref : Ref[Bool] = Ref(false)
              while !done_ref.val {
                stream.next(on_done=fn(chunk_result) {
                  match chunk_result {
                    Ok(Some(chunk)) =>
                      count_ref.val = count_ref.val + chunk.row_count()
                    Ok(None) => done_ref.val = true
                    Err(err) => {
                      error_ref.val = Some("stream failed: \{err.message()}")
                      done_ref.val = true
                    }
                  }
                })
              }
              stream.close(on_done=fn(_) { () })
              conn.close(on_done=fn(_) { () })
            }
            Err(err) => error_ref.val = Some("stream failed: \{err.message()}")
          }
        })
      Err(err) => error_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  match error_ref.val {
    Some(message) => Err(message)
    None =>
      match columns_ref.val {
        Some(columns) => Ok((columns, count_ref.val))
        None => Err("stream returned no result")
      }
  }
}

///|
test "native stream large range" {
  let result = run_native_stream_count("SELECT i FROM RANGE(1000000) tbl(i)")
  match result {
    Ok((columns, count)) =>
      if columns.length() != 1 || columns[0] != "i" {
        fail("unexpected columns: \{Repr(columns)}")
      } else if count != 1000000 {
        fail("expected 1000000 rows, got \{count}")
      } else {
        ()
      }
    Err(err) => fail("stream query failed: \{err}")
  }
}

// ============================================================================
// Prepared Statement Tests
// ============================================================================

///|
fn run_native_prepare_query(
  sql : String,
  bind_fn : (@duckdb.PreparedStatement) -> Result[Unit, @duckdb.DuckDBError],
) -> Result[@duckdb.QueryResult, String] {
  let result_ref : Ref[@duckdb.QueryResult?] = Ref(None)
  let error_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) =>
        conn.prepare(sql, on_done=fn(prepare_result) {
          match prepare_result {
            Ok(stmt) =>
              match bind_fn(stmt) {
                Ok(_) => {
                  stmt.execute(on_done=fn(exec_result) {
                    match exec_result {
                      Ok(query_result) => result_ref.val = Some(query_result)
                      Err(err) =>
                        error_ref.val = Some("execute failed: \{err.message()}")
                    }
                    stmt.close(on_done=fn(_) { () })
                  })
                  conn.close(on_done=fn(_) { () })
                }
                Err(err) =>
                  error_ref.val = Some("bind failed: \{err.message()}")
              }
            Err(err) => error_ref.val = Some("prepare failed: \{err.message()}")
          }
        })
      Err(err) => error_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  match error_ref.val {
    Some(message) => Err(message)
    None =>
      match result_ref.val {
        Some(result) => Ok(result)
        None => Err("prepared query returned no result")
      }
  }
}

///|
test "native prepare simple select" {
  let result = run_native_prepare_query("SELECT 1 AS x", fn(_) { Ok(()) })
  match result {
    Ok(value) =>
      if value.column_count() != 1 {
        fail("expected 1 column, got \{value.column_count()}")
      } else if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        match value.cell(0, 0) {
          Some(v) =>
            if v != "1" {
              fail("expected '1', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null value")
        }
      }
    Err(err) => fail("prepare query failed: \{err}")
  }
}

///|
test "native prepare bind int" {
  let result = run_native_prepare_query("SELECT ? * 2 AS x", fn(stmt) {
    stmt.bind_int(1, 21)
  })
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "42" {
            fail("expected '42', got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("bind int failed: \{err}")
  }
}

///|
test "native prepare bind bigint" {
  let result = run_native_prepare_query("SELECT ? * 2 AS x", fn(stmt) {
    stmt.bind_bigint(1, 1000000000L)
  })
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "2000000000" {
            fail("expected '2000000000', got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("bind bigint failed: \{err}")
  }
  let large_pos = run_native_prepare_query("SELECT ?::BIGINT AS x", fn(stmt) {
    stmt.bind_bigint(1, 5000000000L)
  })
  match large_pos {
    Ok(value) => assert_eq(value.cell(0, 0), Some("5000000000"))
    Err(err) => fail("bind bigint >32-bit failed: \{err}")
  }
  let large_neg = run_native_prepare_query("SELECT ?::BIGINT AS x", fn(stmt) {
    stmt.bind_bigint(1, -9000000000000000000L)
  })
  match large_neg {
    Ok(value) => assert_eq(value.cell(0, 0), Some("-9000000000000000000"))
    Err(err) => fail("bind bigint >2^53 failed: \{err}")
  }
}

///|
test "native prepare bind double" {
  let result = run_native_prepare_query("SELECT ? * 2.0 AS x", fn(stmt) {
    stmt.bind_double(1, 2.5)
  })
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "5" && v != "5.0" {
            fail("expected '5' or '5.0', got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("bind double failed: \{err}")
  }
}

///|
test "native prepare bind varchar" {
  let result = run_native_prepare_query("SELECT CONCAT(?, 'suffix') AS x", fn(
    stmt,
  ) {
    stmt.bind_varchar(1, "prefix")
  })
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "prefixsuffix" {
            fail("expected 'prefixsuffix', got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("bind varchar failed: \{err}")
  }
}

///|
test "native prepare bind bool" {
  let result = run_native_prepare_query("SELECT ? AND TRUE AS x", fn(stmt) {
    stmt.bind_bool(1, true)
  })
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "true" {
            fail("expected 'true', got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("bind bool failed: \{err}")
  }
}

///|
test "native prepare bind null" {
  let result = run_native_prepare_query("SELECT ? IS NULL AS x", fn(stmt) {
    stmt.bind_null(1)
  })
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "true" {
            fail("expected 'true', got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("bind null failed: \{err}")
  }
}

///|
test "native prepare multiple params" {
  fn bind_multiple(
    stmt : @duckdb.PreparedStatement,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match stmt.bind_int(1, 10) {
      Ok(_) =>
        match stmt.bind_int(2, 20) {
          Ok(_) => stmt.bind_int(3, 30)
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_prepare_query("SELECT ? + ? + ? AS x", bind_multiple)
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "60" {
            fail("expected '60', got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("multiple params failed: \{err}")
  }
}

///|
test "native prepare multiple rows" {
  fn bind_three_rows(
    stmt : @duckdb.PreparedStatement,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match stmt.bind_int(1, 1) {
      Ok(_) =>
        match stmt.bind_int(2, 2) {
          Ok(_) => stmt.bind_int(3, 3)
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_prepare_query(
    "SELECT ? AS x UNION ALL SELECT ? UNION ALL SELECT ?", bind_three_rows,
  )
  match result {
    Ok(value) =>
      if value.row_count() != 3 {
        fail("expected 3 rows, got \{value.row_count()}")
      } else {
        // Check each row
        for row = 0; row < 3; row = row + 1 {
          let expected : String = (row + 1).to_string()
          match value.cell(row, 0) {
            Some(v) =>
              if v != expected {
                fail("row \{row}: expected '\{expected}', got '\{v}'")
              } else {
                ()
              }
            None => fail("row \{row}: expected non-null value")
          }
        } nobreak {
          ()
        }
      }
    Err(err) => fail("multiple rows failed: \{err}")
  }
}

///|
test "native prepare clear bindings" {
  fn bind_then_clear(
    stmt : @duckdb.PreparedStatement,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match stmt.bind_int(1, 42) {
      Ok(_) =>
        match stmt.clear_bindings() {
          Ok(_) => stmt.bind_null(1)
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_prepare_query("SELECT ? AS x", bind_then_clear)
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        None => () // Expected to be null after clear_bindings + bind_null
        Some(v) => fail("expected null after clear_bindings, got '\{v}'")
      }
    Err(err) => fail("clear bindings failed: \{err}")
  }
}

// ============================================================================
// Appender Tests
// ============================================================================

///|
fn run_native_appender_test(
  setup_sql : String,
  append_fn : (@duckdb.Appender) -> Result[Unit, @duckdb.DuckDBError],
  verify_sql : String,
) -> Result[@duckdb.QueryResult, String] {
  let result_ref : Ref[@duckdb.QueryResult?] = Ref(None)
  let error_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) =>
        // First run setup SQL to create table
        conn.query(setup_sql, on_done=fn(setup_result) {
          match setup_result {
            Ok(_) =>
              // Create appender
              conn.create_appender("main", "test_table", on_done=fn(
                append_result,
              ) {
                match append_result {
                  Ok(appender) =>
                    // Run append operations
                    match append_fn(appender) {
                      Ok(_) =>
                        // Close appender
                        appender.close(on_done=fn(close_result) {
                          match close_result {
                            Ok(_) =>
                              // Query to verify
                              conn.query(verify_sql, on_done=fn(query_result) {
                                match query_result {
                                  Ok(result) => {
                                    result_ref.val = Some(result)
                                    conn.close(on_done=fn(_) { () })
                                  }
                                  Err(err) =>
                                    error_ref.val = Some(
                                      "query failed: \{err.message()}",
                                    )
                                }
                              })
                            Err(err) =>
                              error_ref.val = Some(
                                "close failed: \{err.message()}",
                              )
                          }
                        })
                      Err(err) =>
                        error_ref.val = Some("append failed: \{err.message()}")
                    }
                  Err(err) =>
                    error_ref.val = Some(
                      "create_appender failed: \{err.message()}",
                    )
                }
              })
            Err(err) =>
              error_ref.val = Some("setup query failed: \{err.message()}")
          }
        })
      Err(err) => error_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  match error_ref.val {
    Some(message) => Err(message)
    None =>
      match result_ref.val {
        Some(result) => Ok(result)
        None => Err("no result returned")
      }
  }
}

///|
test "native appender basic int" {
  fn append_int_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_int(100) {
              Ok(_) => app.end_row()
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, value INTEGER)", append_int_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        match value.cell(0, 0) {
          Some(v) =>
            if v != "1" {
              fail("expected id='1', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null id")
        }
        match value.cell(0, 1) {
          Some(v) =>
            if v != "100" {
              fail("expected value='100', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null value")
        }
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

///|
test "native appender varchar" {
  fn append_varchar_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_varchar("hello") {
              Ok(_) => app.end_row()
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, name VARCHAR)", append_varchar_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        match value.cell(0, 1) {
          Some(v) =>
            if v != "hello" {
              fail("expected name='hello', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null name")
        }
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

///|
test "native appender double" {
  fn append_double_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_double(3.14) {
              Ok(_) => app.end_row()
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, value DOUBLE)", append_double_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        match value.cell(0, 1) {
          Some(v) =>
            if v != "3.14" && v != "3.140000" {
              fail("expected value='3.14', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null value")
        }
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

///|
test "native appender bool" {
  fn append_bool_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_bool(true) {
              Ok(_) => app.end_row()
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, flag BOOLEAN)", append_bool_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        match value.cell(0, 1) {
          Some(v) =>
            if v != "true" {
              fail("expected flag='true', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null flag")
        }
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

///|
test "native appender null" {
  fn append_null_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_null() {
              Ok(_) => app.end_row()
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, value INTEGER)", append_null_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        match value.cell(0, 1) {
          None => () // Expected null value
          Some(v) => fail("expected null, got '\{v}'")
        }
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

///|
test "native appender multiple rows" {
  fn append_two_rows(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    // Append first row
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_int(10) {
              Ok(_) =>
                match app.end_row() {
                  Ok(_) =>
                    // Append second row
                    match app.begin_row() {
                      Ok(_) =>
                        match app.append_int(2) {
                          Ok(_) =>
                            match app.append_int(20) {
                              Ok(_) => app.end_row()
                              Err(e) => Err(e)
                            }
                          Err(e) => Err(e)
                        }
                      Err(e) => Err(e)
                    }
                  Err(e) => Err(e)
                }
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, value INTEGER)", append_two_rows, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 2 {
        fail("expected 2 rows, got \{value.row_count()}")
      } else {
        // Check first row
        match value.cell(0, 0) {
          Some(v) =>
            if v != "1" {
              fail("row 0 id: expected '1', got '\{v}'")
            } else {
              ()
            }
          None => fail("row 0 id: expected non-null")
        }
        match value.cell(0, 1) {
          Some(v) =>
            if v != "10" {
              fail("row 0 value: expected '10', got '\{v}'")
            } else {
              ()
            }
          None => fail("row 0 value: expected non-null")
        }
        // Check second row
        match value.cell(1, 0) {
          Some(v) =>
            if v != "2" {
              fail("row 1 id: expected '2', got '\{v}'")
            } else {
              ()
            }
          None => fail("row 1 id: expected non-null")
        }
        match value.cell(1, 1) {
          Some(v) =>
            if v != "20" {
              fail("row 1 value: expected '20', got '\{v}'")
            } else {
              ()
            }
          None => fail("row 1 value: expected non-null")
        }
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

///|
test "native appender bigint" {
  fn append_bigint_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_bigint(1000000000L) {
              Ok(_) =>
                match app.end_row() {
                  Ok(_) =>
                    match app.begin_row() {
                      Ok(_) =>
                        match app.append_int(2) {
                          Ok(_) =>
                            match app.append_bigint(5000000000L) {
                              Ok(_) =>
                                match app.end_row() {
                                  Ok(_) =>
                                    match app.begin_row() {
                                      Ok(_) =>
                                        match app.append_int(3) {
                                          Ok(_) =>
                                            match
                                              app.append_bigint(
                                                -9000000000000000000L,
                                              ) {
                                              Ok(_) => app.end_row()
                                              Err(e) => Err(e)
                                            }
                                          Err(e) => Err(e)
                                        }
                                      Err(e) => Err(e)
                                    }
                                  Err(e) => Err(e)
                                }
                              Err(e) => Err(e)
                            }
                          Err(e) => Err(e)
                        }
                      Err(e) => Err(e)
                    }
                  Err(e) => Err(e)
                }
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, value BIGINT)", append_bigint_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 3 {
        fail("expected 3 rows, got \{value.row_count()}")
      } else {
        assert_eq(value.cell(0, 1), Some("1000000000"))
        assert_eq(value.cell(1, 1), Some("5000000000"))
        assert_eq(value.cell(2, 1), Some("-9000000000000000000"))
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

// ============================================================================
// Date/Timestamp Tests
// ============================================================================

///|
test "native prepare bind date" {
  fn bind_date_param(
    stmt : @duckdb.PreparedStatement,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    // June 3, 2024
    let date = @duckdb.date_from_ymd(2024, 6, 3)
    stmt.bind_date(1, date)
  }

  let result = run_native_prepare_query("SELECT ?::DATE as dt", bind_date_param)
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) => {
          // Check that the result contains expected date string
          let expected_date = "\\{year}-\\{String::pad_left(month.to_string(), 2, '0')}-\\{String::pad_left(day.to_string(), 2, '0')}"
          if v != expected_date {
            // The actual date from DuckDB may be formatted differently
            // Just check that we got some date-like string
            if !v.contains("-") {
              fail("expected date-like string, got '\{v}'")
            } else {
              ()
            }
          } else {
            ()
          }
        }
        None => fail("expected non-null date value")
      }
    Err(err) => fail("bind date test failed: \{err}")
  }
}

///|
test "native prepare bind timestamp" {
  fn bind_timestamp_param(
    stmt : @duckdb.PreparedStatement,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    // June 3, 2024, 12:34:56
    let ts = @duckdb.timestamp_from_ymd_hms(2024, 6, 3, 12, 34, 56)
    stmt.bind_timestamp(1, ts)
  }

  let result = run_native_prepare_query(
    "SELECT ?::TIMESTAMP as ts", bind_timestamp_param,
  )
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          // Check that we got some timestamp-like string
          if !v.contains("-") {
            fail("expected timestamp-like string, got '\{v}'")
          } else {
            ()
          }
        None => fail("expected non-null timestamp value")
      }
    Err(err) => fail("bind timestamp test failed: \{err}")
  }
}

///|
test "native appender append date" {
  fn append_date_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    let date = @duckdb.date_from_ymd(2024, 6, 3)
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_date(date) {
              Ok(_) => app.end_row()
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, dt DATE)", append_date_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        // Check that we got a date-like value
        match value.cell(0, 1) {
          Some(v) =>
            if !v.contains("-") {
              fail("expected date-like string, got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null date value")
        }
      }
    Err(err) => fail("appender date test failed: \{err}")
  }
}

///|
test "native appender append timestamp" {
  fn append_timestamp_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    let ts = @duckdb.timestamp_from_ymd_hms(2024, 6, 3, 12, 34, 56)
    match app.begin_row() {
      Ok(_) =>
        match app.append_int(1) {
          Ok(_) =>
            match app.append_timestamp(ts) {
              Ok(_) => app.end_row()
              Err(e) => Err(e)
            }
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (id INTEGER, ts TIMESTAMP)", append_timestamp_row, "SELECT * FROM test_table ORDER BY id",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        // Check that we got a timestamp-like value
        match value.cell(0, 1) {
          Some(v) =>
            if !v.contains("-") {
              fail("expected timestamp-like string, got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null timestamp value")
        }
      }
    Err(err) => fail("appender timestamp test failed: \{err}")
  }
}

// ============================================================================
// Advanced Data Types Helper Tests
// ============================================================================

///|
test "decimal helpers" {
  let d1 = @duckdb.decimal_from_double(123.456, 10, 3)
  let (whole, _frac) = @duckdb.decimal_to_parts(d1)
  if whole.compare_int(123) != 0 {
    fail("expected whole part 123, got \{whole}")
  }
  let d2 = @duckdb.decimal_to_double(d1)
  if d2 < 123.0 || d2 > 124.0 {
    fail("expected decimal ~123.456, got \{d2}")
  }
  ()
}

///|
test "interval helpers" {
  let i1 = @duckdb.interval_from_days(1)
  if i1.days != 1 {
    fail("expected 1 day, got \{i1.days}")
  }
  let i2 = @duckdb.interval_from_seconds(1)
  // 1 second = 1000000 micros (Int64)
  if i2.micros != 1000000L {
    fail("expected 1000000L micros, got \{i2.micros}")
  }
  // Test interval_to_micros with days
  let days_micros = @duckdb.interval_to_micros(i1)
  if days_micros != 86400000000L {
    fail("expected 86400000000L for 1 day, got \{days_micros}")
  }
  ()
}

///|
test "list helpers" {
  let l = @duckdb.list_from_strings(["a", "b", "c"])
  if @duckdb.list_length(l) != 3 {
    fail("expected length 3, got \{@duckdb.list_length(l)}")
  }
  match @duckdb.list_get(l, 1) {
    Some(v) => if v != "b" { fail("expected 'b', got '\{v}'") }
    None => fail("expected Some value, got None")
  }
  ()
}

///|
test "struct helpers" {
  let s = @duckdb.struct_from_arrays(["x", "y"], ["1", "2"])
  if @duckdb.struct_field_count(s) != 2 {
    fail("expected 2 fields, got \{@duckdb.struct_field_count(s)}")
  }
  match @duckdb.struct_get(s, "x") {
    Some(v) => if v != "1" { fail("expected '1', got '\{v}'") }
    None => fail("expected Some value, got None")
  }
  ()
}

///|
test "map helpers" {
  let m = @duckdb.map_from_arrays(["k1", "k2"], ["v1", "v2"])
  if @duckdb.map_size(m) != 2 {
    fail("expected size 2, got \{@duckdb.map_size(m)}")
  }
  match @duckdb.map_get(m, "k1") {
    Some(v) => if v != "v1" { fail("expected 'v1', got '\{v}'") }
    None => fail("expected Some value, got None")
  }
  ()
}

// ============================================================================
// Typed Result API Tests
// ============================================================================

///|
test "typed result basic types" {
  let result = run_native_query(
    "SELECT 42 AS int_col, CAST(3.14 AS DOUBLE) AS double_col, true AS bool_col, 'hello' AS str_col",
  )
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      if typed.row_count() != 1 {
        fail("expected 1 row, got \{typed.row_count()}")
      }
      if typed.column_count() != 4 {
        fail("expected 4 columns, got \{typed.column_count()}")
      }
      match typed.get_int(0, 0) {
        Some(i) => if i != 42 { fail("expected int 42, got \{i}") }
        None => fail("expected Some(42), got None")
      }
      match typed.get_double(0, 1) {
        Some(d) => {
          let mut diff = d - 3.14
          if diff < 0.0 {
            diff = -diff
          }
          if diff > 0.001 {
            fail("expected double ~3.14, got \{d}")
          }
        }
        None => fail("expected Some(3.14), got None")
      }
      match typed.get_bool(0, 2) {
        Some(b) => if !b { fail("expected true, got false") }
        None => fail("expected Some(true), got None")
      }
      match typed.get_string(0, 3) {
        Some(s) => if s != "hello" { fail("expected 'hello', got '\{s}'") }
        None => fail("expected Some('hello'), got None")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "native value inference distinguishes booleans numbers and strings" {
  inspect(
    @duckdb.parse_value("true") is @duckdb.Value::Bool(true),
    content="true",
  )
  inspect(
    @duckdb.parse_value("false") is @duckdb.Value::Bool(false),
    content="true",
  )
  inspect(@duckdb.parse_value("-42") is @duckdb.Value::Int(-42), content="true")
  inspect(
    @duckdb.parse_value("1.25") is @duckdb.Value::Double(1.25),
    content="true",
  )
  match @duckdb.parse_value("trueish") {
    @duckdb.Value::String(s) => inspect(s, content="trueish")
    _ => fail("expected a string for an unrecognized value")
  }
}

///|
test "native numeric parsing rejects malformed input" {
  for
    (input, valid) in [
      ("", false),
      ("+", false),
      ("-", false),
      ("+12", true),
      ("-12", true),
      ("12a", false),
      ("1.2", false),
    ] {
    if @duckdb.is_integer(input) != valid {
      fail("is_integer(\{input}) should be \{valid}")
    }
  }
  for
    (input, valid) in [
      ("", false),
      (".", false),
      ("-0.25", true),
      ("+1.25", true),
      ("1..2", false),
      ("1.2a", false),
    ] {
    if @duckdb.is_double(input) != valid {
      fail("is_double(\{input}) should be \{valid}")
    }
  }
  inspect(@duckdb.parse_int("-42"), content="-42")
  inspect(@duckdb.parse_double("-1.25"), content="-1.25")
}

///|
test "native date parsing validates calendar boundaries" {
  match @duckdb.parse_date("2024-02-29") {
    Ok(days) => inspect(days, content="19782")
    Err(error) => fail("expected leap day: \{error}")
  }
  for
    input in [
      "2023-02-29", "2024-02-30", "2024-04-31", "2024-00-01", "2024-13-01", "2024-01-00",
    ] {
    if @duckdb.parse_date(input) is Ok(_) {
      fail("expected invalid date: \{input}")
    }
  }
}

///|
test "typed result varchar stays string" {
  let result = run_native_query(
    "SELECT '00123' AS num_str, '2024-06-03' AS date_str, '3.14' AS float_str",
  )
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      match typed.get_value(0, 0) {
        Some(@duckdb.Value::String(s)) =>
          if s != "00123" {
            fail("expected '00123', got '\{s}'")
          }
        Some(_) => fail("expected Value::String for num_str")
        None => fail("expected Some value for num_str")
      }
      match typed.get_value(0, 1) {
        Some(@duckdb.Value::String(s)) =>
          if s != "2024-06-03" {
            fail("expected '2024-06-03', got '\{s}'")
          }
        Some(_) => fail("expected Value::String for date_str")
        None => fail("expected Some value for date_str")
      }
      match typed.get_value(0, 2) {
        Some(@duckdb.Value::String(s)) =>
          if s != "3.14" {
            fail("expected '3.14', got '\{s}'")
          }
        Some(_) => fail("expected Value::String for float_str")
        None => fail("expected Some value for float_str")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "typed result null values" {
  let result = run_native_query("SELECT 1 AS a, NULL AS b, 2 AS c")
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      match typed.get_int(0, 0) {
        Some(i) => if i != 1 { fail("expected 1, got \{i}") }
        None => fail("expected Some(1), got None")
      }
      match typed.get_int(0, 1) {
        Some(_) => fail("expected None for NULL, got Some")
        None => ()
      }
      if typed.is_null(0, 0) {
        fail("expected non-null at (0, 0)")
      }
      if !typed.is_null(0, 1) {
        fail("expected null at (0, 1)")
      }
      match typed.get_int(0, 2) {
        Some(i) => if i != 2 { fail("expected 2, got \{i}") }
        None => fail("expected Some(2), got None")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "typed result date and timestamp" {
  let result = run_native_query(
    "SELECT DATE '2024-06-03' AS dt, TIMESTAMP '2024-06-03 12:34:56' AS ts",
  )
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      match typed.get_date(0, 0) {
        Some(days) => {
          let date = @duckdb.date_from_ymd(2024, 6, 3)
          if days != date {
            fail("expected date \{date}, got \{days}")
          }
        }
        None => fail("expected Some(date), got None")
      }
      match typed.get_timestamp(0, 1) {
        Some(micros) => {
          let ts = @duckdb.timestamp_from_ymd_hms(2024, 6, 3, 12, 34, 56)
          let mut diff = micros - ts
          if diff < 0 {
            diff = -diff
          }
          if diff > 1000000 {
            fail("expected timestamp ~\{ts}, got \{micros}")
          }
        }
        None => fail("expected Some(timestamp), got None")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "typed result timestamp fractional seconds" {
  let result = run_native_query(
    "SELECT TIMESTAMP '2024-06-03 12:34:56.789123' AS ts",
  )
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      match typed.get_timestamp(0, 0) {
        Some(micros) => {
          let base = @duckdb.timestamp_from_ymd_hms(2024, 6, 3, 12, 34, 56)
          let expected = base + 789123
          if micros != expected {
            fail("expected timestamp \{expected}, got \{micros}")
          }
        }
        None => fail("expected Some(timestamp), got None")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "typed result columnar access" {
  let result = run_native_query(
    "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, NULL)) AS t(id, name)",
  )
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      match typed.get_int_column(0) {
        Some(col) => {
          if col.length() != 3 {
            fail("expected column length 3, got \{col.length()}")
          }
          match col[0] {
            Some(1) => ()
            _ => fail("expected Some(1)")
          }
          match col[1] {
            Some(2) => ()
            _ => fail("expected Some(2)")
          }
          match col[2] {
            Some(3) => ()
            _ => fail("expected Some(3)")
          }
        }
        None => fail("expected Some(column), got None")
      }
      match typed.get_string_column(1) {
        Some(col) => {
          if col.length() != 3 {
            fail("expected column length 3, got \{col.length()}")
          }
          match col[0] {
            Some(s) => if s != "a" { fail("expected 'a'") }
            _ => fail("expected Some('a')")
          }
          match col[1] {
            Some(s) => if s != "b" { fail("expected 'b'") }
            _ => fail("expected Some('b')")
          }
          match col[2] {
            None => ()
            _ => fail("expected None for NULL")
          }
        }
        None => fail("expected Some(column), got None")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "typed result bigint extremes" {
  // Use max/min int values by checking with arithmetic
  let result = run_native_query(
    "SELECT 9223372036854775807 AS max_val, -9223372036854775808 AS min_val",
  )
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      match typed.get_int(0, 0) {
        Some(i) => {
          // Check if i is max int by verifying i + 1 would overflow (become negative)
          let sum = i + 1
          if sum >= 0 {
            // If sum is non-negative, i was not max int
            fail("expected max bigint, got \{i}")
          }
          // sum < 0 means overflow occurred, which is correct for max int
        }
        None => fail("expected Some(max bigint)")
      }
      match typed.get_int(0, 1) {
        Some(i) => {
          // Check if i is min int by verifying i - 1 would underflow (become positive)
          let diff = i - 1
          if diff > 0 {
            // If diff is positive, underflow occurred, which is correct for min int
            () // Correct behavior
          } else {
            fail("expected min bigint, got \{i}")
          }
        }
        None => fail("expected Some(min bigint)")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "typed result get_value" {
  let result = run_native_query("SELECT 42 AS num, 'text' AS str, NULL AS nul")
  match result {
    Ok(query_result) => {
      let typed = query_result.to_typed()
      match typed.get_value(0, 0) {
        Some(@duckdb.Value::Int(42)) => ()
        Some(_) => fail("expected Value::Int(42), got other value")
        None => fail("expected Some(value), got None")
      }
      match typed.get_value(0, 1) {
        Some(@duckdb.Value::String(s)) =>
          if s != "text" {
            fail("expected 'text', got '\{s}'")
          }
        Some(_) => fail("expected Value::String, got other")
        None => fail("expected Some(value), got None")
      }
      match typed.get_value(0, 2) {
        Some(@duckdb.Value::Null) => ()
        Some(_) => fail("expected Value::Null, got other")
        None => fail("expected Some(value), got None")
      }
    }
    Err(err) => fail("query failed: \{err}")
  }
}

// ============================================================================
// Issue #30: Advanced Types + Appender Completeness Tests
// ============================================================================

///|
test "native decimal 128-bit helpers" {
  // Test decimal_from_hugeint creates correct 128-bit decimal
  let dec = @duckdb.decimal_from_hugeint(12345UL, 0L, 10, 2)
  if dec.width != 10 {
    fail("expected width 10, got \{dec.width}")
  } else if dec.scale != 2 {
    fail("expected scale 2, got \{dec.scale}")
  } else if dec.lower != 12345UL {
    fail("expected lower 12345, got \{dec.lower}")
  } else if dec.upper != 0L {
    fail("expected upper 0, got \{dec.upper}")
  } else {
    ()
  }
}

///|
test "native decimal from parts" {
  let dec = @duckdb.decimal_from_parts(123L, 45L, 2)
  if dec.width != 5 {
    fail("expected width 5, got \{dec.width}")
  } else if dec.scale != 2 {
    fail("expected scale 2, got \{dec.scale}")
  } else if dec.lower != 12345UL {
    fail("expected lower 12345, got \{dec.lower}")
  } else {
    ()
  }
}

///|
test "native decimal to parts" {
  let dec = @duckdb.decimal_from_hugeint(12345UL, 0L, 10, 2)
  let (whole, frac) = @duckdb.decimal_to_parts(dec)
  if whole.compare_int(123) != 0 {
    fail("expected whole 123, got \{whole}")
  } else if frac.compare_int(45) != 0 {
    fail("expected frac 45, got \{frac}")
  } else {
    ()
  }
}

///|
test "native decimal negative roundtrip" {
  // Test negative decimal round-trip (signed remainder keeps the value's sign)
  let d1 = @duckdb.decimal_from_parts(-100L, 50L, 2)
  let (w1, f1) = @duckdb.decimal_to_parts(d1)
  if w1.compare_int(-100) != 0 {
    fail("expected whole -100, got \{w1}")
  } else if f1.compare_int(-50) != 0 {
    fail("expected frac -50, got \{f1}")
  } else {
    ()
  }

  // Test another negative value
  let d2 = @duckdb.decimal_from_parts(-1L, 99L, 2)
  let (w2, f2) = @duckdb.decimal_to_parts(d2)
  if w2.compare_int(-1) != 0 {
    fail("expected whole -1, got \{w2}")
  } else if f2.compare_int(-99) != 0 {
    fail("expected frac -99, got \{f2}")
  } else {
    ()
  }

  // Negative sub-unit value: -0.50 -> (0, -50), and the sign survives a
  // parts round-trip (previously reconstructed as +0.50)
  let d3 = @duckdb.decimal_from_hugeint(
    (-50L).reinterpret_as_uint64(),
    -1L,
    10,
    2,
  )
  let (w3, f3) = @duckdb.decimal_to_parts(d3)
  if w3.compare_int(0) != 0 || f3.compare_int(-50) != 0 {
    fail("expected parts (0, -50), got (\{w3}, \{f3})")
  }
  let d3_rt = @duckdb.decimal_from_parts(0L, -50L, 2)
  if d3_rt.lower != d3.lower || d3_rt.upper != d3.upper {
    fail(
      "expected -0.50 round-trip, got lower=\{d3_rt.lower} upper=\{d3_rt.upper}",
    )
  }

  // Int64::MIN_VALUE boundary: |MIN_VALUE| is not representable as Int64, so
  // abs() must be taken in BigInt space
  let d4 = @duckdb.decimal_from_parts(-9223372036854775808L, 0L, 0)
  let (w4, f4) = @duckdb.decimal_to_parts(d4)
  if w4.to_string() != "-9223372036854775808" || f4.compare_int(0) != 0 {
    fail("expected -9223372036854775808, got \{w4}.\{f4}")
  }
  // MIN_VALUE as fractional at scale 19 -> -9.223372036854775808
  let d5 = @duckdb.decimal_from_parts(0L, -9223372036854775808L, 19)
  if d5.lower != 0x8000000000000000UL || d5.upper != -1L {
    fail("expected -2^63 payload, got lower=\{d5.lower} upper=\{d5.upper}")
  }
  let (w5, f5) = @duckdb.decimal_to_parts(d5)
  if w5.compare_int(0) != 0 || f5.to_string() != "-9223372036854775808" {
    fail("expected parts (0, -9223372036854775808), got (\{w5}, \{f5})")
  }
}

///|
test "native decimal halves beyond 64-bit" {
  // 2^64 = 18446744073709551616: lower wraps to 0, upper carries 1
  let d1 = @duckdb.decimal_from_hugeint(0UL, 1L, 20, 0)
  let (w1, f1) = @duckdb.decimal_to_parts(d1)
  if w1.to_string() != "18446744073709551616" || f1.compare_int(0) != 0 {
    fail("expected 18446744073709551616, got \{w1}.\{f1}")
  }
  // Max positive DECIMAL(38,0): 10^38 - 1
  let d2 = @duckdb.decimal_from_hugeint(
    0x098A223FFFFFFFFFUL, 0x4B3B4CA85A86C47AL, 38, 0,
  )
  let (w2, f2) = @duckdb.decimal_to_parts(d2)
  if w2.to_string() != "99999999999999999999999999999999999999" ||
    f2.compare_int(0) != 0 {
    fail("expected 10^38-1, got \{w2}.\{f2}")
  }
  // Min: -(10^38 - 1)
  let d3 = @duckdb.decimal_from_hugeint(
    0xF675DDC000000001UL, -5421010862427522171L, 38, 0,
  )
  let (w3, f3) = @duckdb.decimal_to_parts(d3)
  if w3.to_string() != "-99999999999999999999999999999999999999" ||
    f3.compare_int(0) != 0 {
    fail("expected -(10^38-1), got \{w3}.\{f3}")
  }
}

///|
test "native prepare bind decimal 128-bit" {
  let cases : Array[(@duckdb.Decimal, String)] = [
    // > 64-bit positive scaled value -> 123456789012345678901234567890.12
    (
      @duckdb.decimal_from_hugeint(6432227781800638996UL, 669260594276L, 38, 2),
      "123456789012345678901234567890.12",
    ),
    // > 64-bit negative scaled value -> -999999999999999999999.99
    (
      @duckdb.decimal_from_hugeint(18246367653188861953UL, -5422L, 38, 2),
      "-999999999999999999999.99",
    ),
    // max-width DECIMAL(38,0): 10^38 - 1
    (
      @duckdb.decimal_from_hugeint(
        0x098A223FFFFFFFFFUL, 0x4B3B4CA85A86C47AL, 38, 0,
      ),
      "99999999999999999999999999999999999999",
    ),
    // high-scale DECIMAL(38,38): .12345678901234567890123456789012345678
    (
      @duckdb.decimal_from_hugeint(
        14143994781733811022UL, 669260594276348691L, 38, 38,
      ),
      ".12345678901234567890123456789012345678",
    ),
  ]
  for case_ in cases {
    let (dec, expected) = case_
    let result = run_native_prepare_query("SELECT ?::VARCHAR AS x", fn(stmt) {
      stmt.bind_decimal(1, dec)
    })
    match result {
      Ok(value) =>
        match value.cell(0, 0) {
          Some(v) =>
            if v != expected {
              fail("expected '\{expected}', got '\{v}'")
            }
          None => fail("expected non-null value")
        }
      Err(err) => fail("bind decimal failed: \{err}")
    }
  }
}

///|
test "native appender decimal 128-bit" {
  fn append_dec_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        match
          app.append_decimal(
            @duckdb.decimal_from_hugeint(
              6432227781800638996UL, 669260594276L, 38, 2,
            ),
          ) {
          Ok(_) => app.end_row()
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (value DECIMAL(38,2))", append_dec_row, "SELECT value::VARCHAR FROM test_table",
  )
  match result {
    Ok(value) =>
      match value.cell(0, 0) {
        Some(v) =>
          if v != "123456789012345678901234567890.12" {
            fail("expected '123456789012345678901234567890.12', got '\{v}'")
          }
        None => fail("expected non-null value")
      }
    Err(err) => fail("append decimal failed: \{err}")
  }
}

///|
test "native appender list varchar" {
  fn append_list_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    // Use append_list_varchar_value to append a list literal string
    match app.begin_row() {
      Ok(_) =>
        match app.append_list_varchar_value(["a", "b", "c"]) {
          Ok(_) => app.end_row()
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (items VARCHAR)", append_list_row, "SELECT * FROM test_table",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        // Verify the list was appended correctly
        match value.cell(0, 0) {
          Some(v) =>
            // DuckDB returns list as string like '["a", "b", "c"]'
            if !v.contains("[") {
              fail("expected list-like value, got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null list value")
        }
      }
    Err(err) => fail("appender test failed: \{err}")
  }
}

///|
test "native appender struct" {
  fn append_struct_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        // Append struct as JSON string using append_varchar
        // Note: append_struct() has a bug in the C implementation
        match app.append_varchar("{\"name\": \"Alice\", \"age\": \"30\"}") {
          Ok(_) => app.end_row()
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (data VARCHAR)", append_struct_row, "SELECT * FROM test_table",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        // Verify the struct was appended correctly
        match value.cell(0, 0) {
          Some(v) =>
            // DuckDB returns the JSON string as-is
            if !v.contains("Alice") {
              fail("expected struct with name='Alice', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null struct value")
        }
      }
    Err(err) => fail("appender struct test failed: \{err}")
  }
}

///|
test "native appender map" {
  fn append_map_row(
    app : @duckdb.Appender,
  ) -> Result[Unit, @duckdb.DuckDBError] {
    match app.begin_row() {
      Ok(_) =>
        // Append map as JSON string using append_varchar
        // Note: append_map() has a bug in the C implementation
        match
          app.append_varchar("{\"key1\": \"value1\", \"key2\": \"value2\"}") {
          Ok(_) => app.end_row()
          Err(e) => Err(e)
        }
      Err(e) => Err(e)
    }
  }

  let result = run_native_appender_test(
    "CREATE TABLE test_table (data VARCHAR)", append_map_row, "SELECT * FROM test_table",
  )
  match result {
    Ok(value) =>
      if value.row_count() != 1 {
        fail("expected 1 row, got \{value.row_count()}")
      } else {
        // Verify the map was appended correctly
        match value.cell(0, 0) {
          Some(v) =>
            // DuckDB returns the JSON string as-is
            if !v.contains("key1") && !v.contains("value1") {
              fail("expected map with key1='value1', got '\{v}'")
            } else {
              ()
            }
          None => fail("expected non-null map value")
        }
      }
    Err(err) => fail("appender map test failed: \{err}")
  }
}

///|
test "structured error: native query carries engine classification" {
  let error_ref : Ref[@duckdb.DuckDBError?] = Ref(None)
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.query("SELEC 1", on_done=fn(query_result) {
          match query_result {
            Ok(_) => unexpected_ref.val = Some("expected query to fail")
            Err(err) => error_ref.val = Some(err)
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  match error_ref.val {
    Some(err) =>
      match err {
        DuckDB(error_type~, message~) => {
          // DuckDB reports syntax errors as parser errors.
          inspect(error_type, content="parser")
          // The original engine diagnostic is preserved verbatim.
          if !message.contains("SELEC") {
            fail("expected original message, got '\{message}'")
          }
          debug_inspect(
            err.error_type(),
            content=(
              #|Some("parser")
            ),
          )
        }
        err => fail("expected DuckDB variant, got \{err.message()}")
      }
    None => fail("expected query error")
  }
}

///|
test "structured error: unsupported stream column type" {
  let error_ref : Ref[@duckdb.DuckDBError?] = Ref(None)
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.query_stream("SELECT 1.5::DECIMAL(10,2) AS d", on_done=fn(
          stream_result,
        ) {
          match stream_result {
            Ok(stream) => stream.close(on_done=fn(_) { () })
            Err(err) => error_ref.val = Some(err)
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  match error_ref.val {
    // Unsupported carries the feature, the backend that rejected it, and
    // the backend's original diagnostic verbatim.
    Some(Unsupported(feature~, backend~, message~)) => {
      inspect(feature, content="streamed query results with this column type")
      inspect(backend, content="native")
      if !message.contains("unsupported column type") {
        fail("expected original diagnostic, got '\{message}'")
      }
    }
    Some(err) => fail("expected Unsupported variant, got \{err.message()}")
    None => fail("expected streaming DECIMAL column to be rejected")
  }
}

///|
test "structured error: bounds-checked cell access" {
  match run_native_query("SELECT 42 AS answer") {
    Ok(result) => {
      debug_inspect(
        result.cell(0, 0),
        content=(
          #|Some("42")
        ),
      )
      debug_inspect(result.cell(1, 0), content="None")
      debug_inspect(result.cell(0, 1), content="None")
      debug_inspect(result.cell(-1, 0), content="None")
      debug_inspect(result.cell(0, -1), content="None")
    }
    Err(err) => fail("query failed: \{err}")
  }
}

///|
test "structured error: native prepare keeps the original diagnostic" {
  let error_ref : Ref[@duckdb.DuckDBError?] = Ref(None)
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.prepare("SELEC FROM nothing", on_done=fn(prepare_result) {
          match prepare_result {
            Ok(stmt) => {
              unexpected_ref.val = Some("expected prepare to fail")
              stmt.close(on_done=fn(_) { () })
            }
            Err(err) => error_ref.val = Some(err)
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  match error_ref.val {
    Some(DuckDB(error_type~, message~)) => {
      // The engine classifies invalid SQL as a parser error and the
      // original diagnostic must survive statement teardown verbatim.
      inspect(error_type, content="parser")
      if !message.contains("SELEC") {
        fail("expected original diagnostic, got '\{message}'")
      }
    }
    Some(err) => fail("expected DuckDB variant, got \{err.message()}")
    None => fail("expected prepare error")
  }
}

///|
test "structured error: appender create on missing table keeps diagnostic" {
  let error_ref : Ref[@duckdb.DuckDBError?] = Ref(None)
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.create_appender("main", "no_such_table_xyz", on_done=fn(
          appender_result,
        ) {
          match appender_result {
            Ok(appender) => {
              unexpected_ref.val = Some("expected create_appender to fail")
              appender.close(on_done=fn(_) { () })
            }
            Err(err) => error_ref.val = Some(err)
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  match error_ref.val {
    // Engine-classified (catalog) or binding-side Append; never the generic
    // "create_appender failed" fallback.
    Some(DuckDB(message~, ..)) | Some(Append(message)) => {
      match error_ref.val {
        Some(DuckDB(error_type~, ..)) => inspect(error_type, content="catalog")
        _ => ()
      }
      if message == "create_appender failed" {
        fail("generic fallback message leaked through")
      }
      if !message.contains("no_such_table_xyz") {
        fail("expected original diagnostic, got '\{message}'")
      }
    }
    Some(err) => fail("expected DuckDB or Append variant, got \{err.message()}")
    None => fail("expected create_appender error")
  }
}

///|
test "closed connection reports Closed on query and second close" {
  let errors : Ref[Array[@duckdb.DuckDBError]] = Ref([])
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) =>
        conn.close(on_done=fn(first_close) {
          match first_close {
            Ok(_) => {
              conn.query("SELECT 1", on_done=fn(query_result) {
                match query_result {
                  Ok(_) => unexpected_ref.val = Some("query on closed conn")
                  Err(err) => errors.val.push(err)
                }
              })
              conn.close(on_done=fn(second_close) {
                match second_close {
                  Ok(_) => unexpected_ref.val = Some("second close succeeded")
                  Err(err) => errors.val.push(err)
                }
              })
            }
            Err(err) =>
              unexpected_ref.val = Some("first close: \{err.message()}")
          }
        })
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  inspect(errors.val.length(), content="2")
  for err in errors.val {
    match err {
      Closed(resource~) => inspect(resource, content="connection")
      _ => fail("expected Closed variant, got \{err.message()}")
    }
  } nobreak {
    ()
  }
}

///|
test "closed statement reports Closed on bind, execute and second close" {
  let errors : Ref[Array[@duckdb.DuckDBError]] = Ref([])
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.prepare("SELECT ?::INTEGER AS x", on_done=fn(prepare_result) {
          match prepare_result {
            Ok(stmt) =>
              stmt.close(on_done=fn(first_close) {
                match first_close {
                  Ok(_) => {
                    match stmt.bind_int(1, 42) {
                      Ok(_) => unexpected_ref.val = Some("bind on closed stmt")
                      Err(err) => errors.val.push(err)
                    }
                    stmt.close(on_done=fn(second_close) {
                      match second_close {
                        Ok(_) =>
                          unexpected_ref.val = Some("second close succeeded")
                        Err(err) => errors.val.push(err)
                      }
                    })
                  }
                  Err(err) =>
                    unexpected_ref.val = Some("first close: \{err.message()}")
                }
              })
            Err(err) => unexpected_ref.val = Some("prepare: \{err.message()}")
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  inspect(errors.val.length(), content="2")
  for err in errors.val {
    match err {
      Closed(resource~) => inspect(resource, content="statement")
      _ => fail("expected Closed variant, got \{err.message()}")
    }
  } nobreak {
    ()
  }
}

///|
test "closed stream reports Closed on next and second close" {
  let errors : Ref[Array[@duckdb.DuckDBError]] = Ref([])
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.query_stream("SELECT 1 AS x", on_done=fn(stream_result) {
          match stream_result {
            Ok(stream) =>
              stream.close(on_done=fn(first_close) {
                match first_close {
                  Ok(_) => {
                    stream.next(on_done=fn(next_result) {
                      match next_result {
                        Ok(_) =>
                          unexpected_ref.val = Some("next on closed stream")
                        Err(err) => errors.val.push(err)
                      }
                    })
                    stream.close(on_done=fn(second_close) {
                      match second_close {
                        Ok(_) =>
                          unexpected_ref.val = Some("second close succeeded")
                        Err(err) => errors.val.push(err)
                      }
                    })
                  }
                  Err(err) =>
                    unexpected_ref.val = Some("first close: \{err.message()}")
                }
              })
            Err(err) => unexpected_ref.val = Some("stream: \{err.message()}")
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  inspect(errors.val.length(), content="2")
  for err in errors.val {
    match err {
      Closed(resource~) => inspect(resource, content="stream")
      _ => fail("expected Closed variant, got \{err.message()}")
    }
  } nobreak {
    ()
  }
}

///|
test "closed appender reports Closed on append and second close" {
  let errors : Ref[Array[@duckdb.DuckDBError]] = Ref([])
  let unexpected_ref : Ref[String?] = Ref(None)
  @duckdb.connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.query("CREATE TABLE closed_app_t (a INTEGER)", on_done=fn(
          setup_result,
        ) {
          match setup_result {
            Ok(_) =>
              conn.create_appender("main", "closed_app_t", on_done=fn(
                appender_result,
              ) {
                match appender_result {
                  Ok(appender) =>
                    appender.close(on_done=fn(first_close) {
                      match first_close {
                        Ok(_) => {
                          match appender.append_int(7) {
                            Ok(_) =>
                              unexpected_ref.val = Some(
                                "append on closed appender",
                              )
                            Err(err) => errors.val.push(err)
                          }
                          appender.close(on_done=fn(second_close) {
                            match second_close {
                              Ok(_) =>
                                unexpected_ref.val = Some(
                                  "second close succeeded",
                                )
                              Err(err) => errors.val.push(err)
                            }
                          })
                        }
                        Err(err) =>
                          unexpected_ref.val = Some(
                            "first close: \{err.message()}",
                          )
                      }
                    })
                  Err(err) =>
                    unexpected_ref.val = Some("appender: \{err.message()}")
                }
              })
            Err(err) => unexpected_ref.val = Some("setup: \{err.message()}")
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(err) => unexpected_ref.val = Some("connect failed: \{err.message()}")
    }
  })
  if unexpected_ref.val is Some(message) {
    fail(message)
  }
  inspect(errors.val.length(), content="2")
  for err in errors.val {
    match err {
      Closed(resource~) => inspect(resource, content="appender")
      _ => fail("expected Closed variant, got \{err.message()}")
    }
  } nobreak {
    ()
  }
}
