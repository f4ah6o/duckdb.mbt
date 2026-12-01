///|
/// Whitebox coverage for structured `DuckDBError` classification. Runs on
/// every supported target since it exercises message translation only.
test "error classification: engine error type from message prefix" {
  match query_error("Parser Error: syntax error at or near \"SELEC\"") {
    DuckDB(error_type~, message~) => {
      inspect(error_type, content="parser")
      inspect(
        message,
        content="Parser Error: syntax error at or near \"SELEC\"",
      )
    }
    err => fail("expected DuckDB variant, got \{err.message()}")
  }
}

///|
test "error classification: engine type normalizes and strips Error suffix" {
  match prepare_error("Invalid Input Error: bad value") {
    DuckDB(error_type~, ..) => inspect(error_type, content="invalid_input")
    err => fail("expected DuckDB variant, got \{err.message()}")
  }
}

///|
test "error classification: closed handle sentinel" {
  match backend_error("js", "ERR_CLOSED:connection") {
    Closed(resource~) => {
      inspect(resource, content="connection")
      inspect(
        DuckDBError::Closed(resource~).message(),
        content="connection is closed",
      )
    }
    err => fail("expected Closed variant, got \{err.message()}")
  }
}

///|
test "error classification: unsupported feature sentinels" {
  match
    bind_error("WASM backend does not support direct BLOB prepared parameters") {
    Unsupported(feature~, backend~, message~) => {
      inspect(feature, content="direct blob prepared parameters")
      inspect(backend, content="wasm")
      // the backend diagnostic is preserved verbatim
      inspect(
        message,
        content="WASM backend does not support direct BLOB prepared parameters",
      )
    }
    err => fail("expected Unsupported variant, got \{err.message()}")
  }
  match
    append_error(
      "Appender is not supported for WASM backend. Use INSERT statements instead.",
    ) {
    Unsupported(feature~, backend~, message~) => {
      inspect(feature, content="appender")
      inspect(backend, content="wasm")
      inspect(
        message,
        content="Appender is not supported for WASM backend. Use INSERT statements instead.",
      )
    }
    err => fail("expected Unsupported variant, got \{err.message()}")
  }
  match bind_error("Appender not yet supported for JS backend") {
    Unsupported(feature~, backend~, message~) => {
      inspect(feature, content="appender")
      inspect(backend, content="js")
      inspect(message, content="Appender not yet supported for JS backend")
    }
    err => fail("expected Unsupported variant, got \{err.message()}")
  }
}

///|
test "error contract: binding-generated Unsupported synthesizes its message" {
  match unsupported_error("duckdb bindings", "unsupported target") {
    Unsupported(feature~, backend~, message~) => {
      inspect(feature, content="duckdb bindings")
      inspect(backend, content="unsupported target")
      inspect(
        message,
        content="duckdb bindings is not supported on the unsupported target backend",
      )
    }
    err => fail("expected Unsupported variant, got \{err.message()}")
  }
}

///|
test "error classification: unclassified messages keep the stage variant" {
  match query_error("duckdb_query failed") {
    Query(message) => inspect(message, content="duckdb_query failed")
    err => fail("expected Query variant, got \{err.message()}")
  }
  match prepare_error("duckdb_prepare failed") {
    Prepare(message) => inspect(message, content="duckdb_prepare failed")
    err => fail("expected Prepare variant, got \{err.message()}")
  }
  match bind_error("bind_int failed") {
    Bind(message) => inspect(message, content="bind_int failed")
    err => fail("expected Bind variant, got \{err.message()}")
  }
  match append_error("append_int failed") {
    Append(message) => inspect(message, content="append_int failed")
    err => fail("expected Append variant, got \{err.message()}")
  }
  match backend_error("native", "duckdb_open failed") {
    Backend(backend~, message~) => {
      inspect(backend, content="native")
      inspect(message, content="duckdb_open failed")
    }
    err => fail("expected Backend variant, got \{err.message()}")
  }
}

///|
test "error classification: native null-handle sentinels" {
  match query_error("connection is null") {
    Closed(resource~) => inspect(resource, content="connection")
    err => fail("expected Closed variant, got \{err.message()}")
  }
  match bind_error("statement is null") {
    Closed(resource~) => inspect(resource, content="statement")
    err => fail("expected Closed variant, got \{err.message()}")
  }
  match append_error("appender is null") {
    Closed(resource~) => inspect(resource, content="appender")
    err => fail("expected Closed variant, got \{err.message()}")
  }
}

///|
test "error accessors: message and error_type" {
  let variants = [
    DuckDBError::Query("q"),
    DuckDBError::Prepare("p"),
    Bind("b"),
    Append("a"),
    Unsupported(feature="appender", backend="wasm", message="no appender"),
    Closed(resource="stream"),
    InvalidArgument(argument="alias", reason="must not be empty"),
    Backend(backend="native", message="boom"),
    DuckDB(error_type="catalog", message="table not found"),
  ]
  let messages = variants.map(fn(err) { err.message() })
  debug_inspect(
    messages,
    content=(
      #|[
      #|  "q",
      #|  "p",
      #|  "b",
      #|  "a",
      #|  "no appender",
      #|  "stream is closed",
      #|  "invalid argument alias: must not be empty",
      #|  "boom",
      #|  "table not found",
      #|]
    ),
  )
  debug_inspect(
    DuckDBError::DuckDB(error_type="catalog", message="x").error_type(),
    content=(
      #|Some("catalog")
    ),
  )
  debug_inspect(DuckDBError::Query("x").error_type(), content="None")
}

///|
test "decimal Value::to_string renders full 128-bit" {
  // Positive max-width decimal: 10^38 - 1
  let d1 = decimal_from_hugeint(
    687399551400673279UL, 5421010862427522170L, 38, 0,
  )
  inspect(
    Value::Decimal(d1).to_string(),
    content="99999999999999999999999999999999999999",
  )
  // Negative value between -1 and 0 keeps its sign
  let d2 = decimal_from_hugeint((-50L).reinterpret_as_uint64(), -1L, 10, 2)
  inspect(Value::Decimal(d2).to_string(), content="-0.50")
}

///|
test "error classification: node 2.0 open-stream appender failure maps to resource_in_use" {
  let msg = "Failed to append: connection has an open result; drain or destroy it before starting a new query"
  match append_error(msg) {
    DuckDB(error_type~, message~) => {
      inspect(error_type, content="resource_in_use")
      assert_eq(message, msg)
    }
    err => fail("expected DuckDB variant, got \{err.message()}")
  }
}
