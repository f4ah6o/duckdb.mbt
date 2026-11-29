///|
fn run_native_fixture_query(sql : String) -> Result[QueryResult, String] {
  let result_ref : Ref[QueryResult?] = Ref(None)
  let error_ref : Ref[String?] = Ref(None)
  connect(on_ready=fn(result) {
    match result {
      Ok(conn) => {
        conn.query(sql, on_done=fn(query_result) {
          match query_result {
            Ok(value) => result_ref.val = Some(value)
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
        Some(value) => Ok(value)
        None => Err("query returned no result")
      }
  }
}

///|
fn expect_query_result(case : FixtureCase, result : QueryResult) -> Unit raise {
  expect_fixture_case(case, result.columns, result.rows, result.nulls)
}

///|
test "native fixtures" {
  for case in fixture_cases {
    let result = run_native_fixture_query(case.sql)
    match result {
      Ok(value) => expect_query_result(case, value)
      Err(err) => fail("fixture '\{case.name}' failed: \{err}")
    }
  } nobreak {
    ()
  }
}
