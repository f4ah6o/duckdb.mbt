///|
extern "js" fn js_connect(
  path : String,
  backend : JsBackend,
  shared_worker_url : String,
  on_ok : (Connection) -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(path, backend, sharedWorkerUrl, on_ok, on_err) => {
  #|  const toError = (err) => err && err.message ? err.message : String(err);
  #|  const isNode = typeof process !== "undefined" && !!(process.versions && process.versions.node);
  #|  let mode = backend | 0;
  #|  if (mode === 0) {
  #|    mode = isNode ? 1 : 2;
  #|  }
  #|  const connectNode = async () => {
  #|    const api = await import("@duckdb/node-api");
  #|    const instance = await api.DuckDBInstance.create(path || ":memory:");
  #|    const connection = await instance.connect();
  #|    on_ok({ kind: "node", instance, connection });
  #|  };
  #|  const connectWasm = async () => {
  #|    if (!sharedWorkerUrl && typeof Worker === "undefined") {
  #|      throw new Error("duckdb-wasm requires Worker support");
  #|    }
  #|    const duckdb = await import("@duckdb/duckdb-wasm");
  #|    const bundles = duckdb.getJsDelivrBundles();
  #|    const bundle = await duckdb.selectBundle(bundles);
  #|    const logger = new duckdb.ConsoleLogger();
  #|    const worker = !sharedWorkerUrl ? new Worker(bundle.mainWorker) : (() => {
  #|      if (typeof SharedWorker === "undefined") {
  #|        throw new Error("duckdb-wasm shared worker mode requires SharedWorker support");
  #|      }
  #|      if (bundle.pthreadWorker) {
  #|        throw new Error("duckdb-wasm shared worker mode does not support the pthreads bundle");
  #|      }
  #|      const url = new URL(sharedWorkerUrl, globalThis.location?.href);
  #|      url.searchParams.set("worker", bundle.mainWorker);
  #|      const port = new SharedWorker(url).port;
  #|      port.start();
  #|      let closed = false;
  #|      return {
  #|        postMessage: (message, transfer) => port.postMessage(message, transfer),
  #|        addEventListener: port.addEventListener.bind(port),
  #|        removeEventListener: port.removeEventListener.bind(port),
  #|        terminate() {
  #|          if (closed) return;
  #|          closed = true;
  #|          try {
  #|            port.postMessage({ type: "__duckdb_disconnect" });
  #|          } catch {
  #|            // The port may already be closed during tab teardown.
  #|          }
  #|          port.close();
  #|        },
  #|      };
  #|    })();
  #|    const db = new duckdb.AsyncDuckDB(logger, worker);
  #|    await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  #|    const conn = await db.connect();
  #|    on_ok({ kind: "wasm", db, conn, worker });
  #|  };
  #|  const run = async () => {
  #|    if (mode === 1) {
  #|      await connectNode();
  #|      return;
  #|    }
  #|    if (mode === 2) {
  #|      await connectWasm();
  #|      return;
  #|    }
  #|    throw new Error("unknown JsBackend");
  #|  };
  #|  run().catch((err) => on_err(toError(err)));
  #|}

///|
extern "js" fn js_connection_backend_kind(conn : Connection) -> Int32 =
  #|(conn) => conn && conn.kind === "wasm" ? 2 : conn && conn.kind === "node" ? 1 : 0

///|
extern "js" fn js_statement_backend_kind(stmt : PreparedStatement) -> Int32 =
  #|(stmt) => {
  #|  const kind = stmt && (stmt.backend || (stmt.connection && stmt.connection.kind));
  #|  return kind === "wasm" ? 2 : kind === "node" ? 1 : 0;
  #|}

///|
extern "js" fn js_appender_backend_kind(appender : Appender) -> Int32 =
  #|(appender) => {
  #|  const kind = appender && appender.connection && appender.connection.kind;
  #|  return kind === "wasm" ? 2 : kind === "node" ? 1 : 0;
  #|}

///|
fn backend_from_kind(kind : Int32) -> Backend {
  if kind == 2 {
    Backend::Wasm
  } else if kind == 1 {
    Backend::Node
  } else {
    Backend::Unsupported
  }
}

///|
/// The backend this connection runs on ("node" or "wasm" as resolved at
/// connect time).
pub fn Connection::backend(self : Connection) -> Backend {
  backend_from_kind(js_connection_backend_kind(self))
}

///|
/// The backend this statement was prepared on.
pub fn PreparedStatement::backend(self : PreparedStatement) -> Backend {
  backend_from_kind(js_statement_backend_kind(self))
}

///|
/// The backend this appender writes to.
pub fn Appender::backend(self : Appender) -> Backend {
  backend_from_kind(js_appender_backend_kind(self))
}

///|
extern "js" fn js_query_stream(
  conn : Connection,
  sql : String,
  on_ok : (ResultStream) -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(conn, sql, on_ok, on_err) => {
  #|  const toError = (err) => err && err.message ? err.message : String(err);
  #|  const runNode = async () => {
  #|    const api = await import('@duckdb/node-api');
  #|    const result = await conn.connection.stream(sql);
  #|    const columns = result.columnNames();
  #|    const typeIds = columns.map((_, idx) => result.columnTypeId(idx));
  #|    on_ok({
  #|      kind: "node",
  #|      result,
  #|      columns,
  #|      typeIds,
  #|      floatTypeId: api.DuckDBTypeId.FLOAT,
  #|      doubleTypeId: api.DuckDBTypeId.DOUBLE,
  #|    });
  #|  };
  #|  const runWasm = async () => {
  #|    const reader = await conn.conn.send(sql, true);
  #|    await reader.open();
  #|    let columns = [];
  #|    if (reader && reader.schema && reader.schema.fields) {
  #|      columns = reader.schema.fields.map((field) => field.name);
  #|    }
  #|    on_ok({ kind: "wasm", reader, columns, done: false });
  #|  };
  #|  const run = async () => {
  #|    if (conn && conn.closed) { on_err("ERR_CLOSED:connection"); return; }
  #|    if (conn && conn.kind === "node") {
  #|      await runNode();
  #|      return;
  #|    }
  #|    if (conn && conn.kind === "wasm") {
  #|      await runWasm();
  #|      return;
  #|    }
  #|    throw new Error("unknown connection backend");
  #|  };
  #|  run().catch((err) => on_err(toError(err)));
  #|}

///|
extern "js" fn js_stream_columns_ffi(
  stream : ResultStream,
) -> FixedArray[String] =
  #|(stream) => {
  #|  if (stream && Array.isArray(stream.columns)) {
  #|    return stream.columns;
  #|  }
  #|  return [];
  #|}

///|
fn js_stream_columns(stream : ResultStream) -> Array[String] {
  Array::from_fixed_array(js_stream_columns_ffi(stream))
}

///|
extern "js" fn js_stream_column_count(stream : ResultStream) -> Int32 =
  #|(stream) => {
  #|  if (stream && Array.isArray(stream.columns)) {
  #|    return stream.columns.length;
  #|  }
  #|  return 0;
  #|}

///|
extern "js" fn js_stream_close(
  stream : ResultStream,
  on_ok : () -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(stream, on_ok, on_err) => {
  #|  const run = async () => {
  #|    if (stream && stream.closed) { on_err("ERR_CLOSED:stream"); return; }
  #|    if (stream && stream.kind === "node" &&
  #|        stream.result && typeof stream.result.closeSync === "function") {
  #|      stream.result.closeSync();
  #|    }
  #|    if (stream && stream.kind === "wasm") {
  #|      if (stream.reader && typeof stream.reader.cancel === "function") {
  #|        await stream.reader.cancel();
  #|      }
  #|      stream.done = true;
  #|    }
  #|    stream.closed = true;
  #|    on_ok();
  #|  };
  #|  run().catch((err) => on_err(err && err.message ? err.message : String(err)));
  #|}

///|
extern "js" fn js_close(
  conn : Connection,
  on_ok : () -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(conn, on_ok, on_err) => {
  #|  const toError = (err) => err && err.message ? err.message : String(err);
  #|  const run = async () => {
  #|    if (conn && conn.closed) { on_err("ERR_CLOSED:connection"); return; }
  #|    if (conn && conn.kind === "node") {
  #|      if (conn.connection && typeof conn.connection.closeSync === "function") {
  #|        conn.connection.closeSync();
  #|      }
  #|      if (conn.instance && typeof conn.instance.close === "function") {
  #|        await conn.instance.close();
  #|      } else if (conn.instance && typeof conn.instance.closeSync === "function") {
  #|        conn.instance.closeSync();
  #|      }
  #|    conn.closed = true;
  #|      on_ok();
  #|      return;
  #|    }
  #|    if (conn && conn.kind === "wasm") {
  #|      if (conn.conn && typeof conn.conn.close === "function") {
  #|        await conn.conn.close();
  #|      }
  #|      if (conn.db && typeof conn.db.terminate === "function") {
  #|        await conn.db.terminate();
  #|      }
  #|      if (conn.worker && typeof conn.worker.terminate === "function") {
  #|        conn.worker.terminate();
  #|      }
  #|    conn.closed = true;
  #|      on_ok();
  #|      return;
  #|    }
  #|    throw new Error("unknown connection backend");
  #|  };
  #|  run().catch((err) => on_err(toError(err)));
  #|}

///|
/// For browser WASM, serve `shared_worker_url` from the page origin. Tabs using
/// the same bridge URL share one engine, with a separate connection per call.
pub fn connect(
  on_ready~ : (Result[Connection, DuckDBError]) -> Unit,
  path~ : String = ":memory:",
  backend~ : JsBackend = JsBackend::Auto,
  shared_worker_url~ : String? = None,
) -> Unit {
  touch_public_types(backend)
  js_connect(
    path,
    backend,
    shared_worker_url.unwrap_or(""),
    fn(conn) { on_ready(Ok(conn)) },
    fn(message) { on_ready(Err(backend_error("js", message))) },
  )
}

///|
pub fn Connection::close(
  self : Connection,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  js_close(self, fn() { on_done(Ok(())) }, fn(message) {
    on_done(Err(backend_error("js", message)))
  })
}

///|
pub fn Connection::query(
  self : Connection,
  sql : String,
  on_done~ : (Result[QueryResult, DuckDBError]) -> Unit,
) -> Unit {
  self.query_chunks(sql, on_done=fn(result) {
    match result {
      Ok(chunks) => on_done(Ok(chunks_to_query_result(chunks)))
      Err(err) => on_done(Err(err))
    }
  })
}

///|
pub fn Connection::query_stream(
  self : Connection,
  sql : String,
  on_done~ : (Result[ResultStream, DuckDBError]) -> Unit,
) -> Unit {
  js_query_stream(self, sql, fn(stream) { on_done(Ok(stream)) }, fn(message) {
    on_done(Err(query_error(message)))
  })
}

///|
pub fn ResultStream::columns(self : ResultStream) -> Array[String] {
  js_stream_columns(self)
}

///|
pub fn ResultStream::column_count(self : ResultStream) -> Int32 {
  js_stream_column_count(self)
}

///|
pub fn ResultStream::next(
  self : ResultStream,
  on_done~ : (Result[DataChunk?, DuckDBError]) -> Unit,
) -> Unit {
  self.next_chunk(on_done=fn(result) {
    match result {
      Ok(chunk) => on_done(Ok(chunk.map(fn(chunk) { chunk.to_data_chunk() })))
      Err(err) => on_done(Err(err))
    }
  })
}

///|
pub fn ResultStream::close(
  self : ResultStream,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  js_stream_close(self, fn() { on_done(Ok(())) }, fn(message) {
    on_done(Err(backend_error("js", message)))
  })
}

// ============================================================================
// Prepared Statement JS FFI
// ============================================================================

///|
extern "js" fn js_prepare(
  conn : Connection,
  sql : String,
  on_ok : (PreparedStatement) -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(conn, sql, on_ok, on_err) => {
  #|  const toError = (err) => err && err.message ? err.message : String(err);
  #|  const run = async () => {
  #|    if (conn && conn.closed) { on_err("ERR_CLOSED:connection"); return; }
  #|    if (conn && conn.kind === "node") {
  #|      try {
  #|        const statement = await conn.connection.prepare(sql);
  #|        on_ok({ kind: "prepared", connection: conn, backend: conn.kind, statement });
  #|        return;
  #|      } catch (e) {
  #|        on_err(toError(e));
  #|        return;
  #|      }
  #|    }
  #|    if (conn && conn.kind === "wasm") {
  #|      try {
  #|        // Use real duckdb-wasm prepared statements
  #|        const statement = await conn.conn.prepare(sql);
  #|        on_ok({
  #|          kind: "prepared",
  #|          connection: conn,
  #|          backend: conn.kind,
  #|          statement,
  #|          sql,
  #|          params: {},
  #|        });
  #|        return;
  #|      } catch (e) {
  #|        on_err(toError(e));
  #|        return;
  #|      }
  #|    }
  #|    throw new Error("unknown connection backend");
  #|  };
  #|  run().catch((err) => on_err(toError(err)));
  #|}

///|
extern "js" fn js_bind_int(
  stmt : PreparedStatement,
  index : Int32,
  value : Int32,
) -> Result[Unit, String] =
  #|(stmt, index, value) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindInteger(index, value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    // WASM: store parameters for later use in execute
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "int", value };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_bigint(
  stmt : PreparedStatement,
  index : Int32,
  value : Int64,
) -> Result[Unit, String] =
  #|(stmt, index, value) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindBigInt(index, BigInt(value));
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "bigint", value };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_double(
  stmt : PreparedStatement,
  index : Int32,
  value : Double,
) -> Result[Unit, String] =
  #|(stmt, index, value) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindDouble(index, value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "double", value };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_varchar(
  stmt : PreparedStatement,
  index : Int32,
  value : String,
) -> Result[Unit, String] =
  #|(stmt, index, value) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindVarchar(index, value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "varchar", value };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_bool(
  stmt : PreparedStatement,
  index : Int32,
  value : Bool,
) -> Result[Unit, String] =
  #|(stmt, index, value) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindBoolean(index, value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "bool", value };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_null(
  stmt : PreparedStatement,
  index : Int32,
) -> Result[Unit, String] =
  #|(stmt, index) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindNull(index);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "null", value: null };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_clear_bindings(
  stmt : PreparedStatement,
) -> Result[Unit, String] =
  #|(stmt) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.clearBindings();
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    stmt.params = {};
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_date(
  stmt : PreparedStatement,
  index : Int32,
  date_str : String,
) -> Result[Unit, String] =
  #|(stmt, index, date_str) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindDate(index, date_str);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "date", value: date_str };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_timestamp(
  stmt : PreparedStatement,
  index : Int32,
  timestamp_str : String,
) -> Result[Unit, String] =
  #|(stmt, index, timestamp_str) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindTimestamp(index, timestamp_str);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "timestamp", value: timestamp_str };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

// ============================================================================
// Advanced Type Bindings
// ============================================================================

///|
extern "js" fn js_bind_blob(
  stmt : PreparedStatement,
  index : Int32,
  data : Bytes,
) -> Result[Unit, String] =
  #|(stmt, index, data) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      const uint8Array = new Uint8Array(data.byteLength);
  #|      for (let i = 0; i < data.byteLength; i++) {
  #|        uint8Array[i] = data.readUint8(i);
  #|      }
  #|      stmt.statement.bindBlob(index, { bytes: uint8Array });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    return { ok: false, error: "WASM backend does not support direct BLOB prepared parameters" };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_decimal(
  stmt : PreparedStatement,
  index : Int32,
  width : Int32,
  scale : Int32,
  lower : UInt64,
  upper : Int64,
) -> Result[Unit, String] =
  #|(stmt, index, width, scale, lower, upper) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  const value = BigInt.asIntN(128, (BigInt(upper) << 64n) | BigInt.asUintN(64, lower));
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindDecimal(index, { width, scale, value });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "decimal", width, scale, value };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_interval(
  stmt : PreparedStatement,
  index : Int32,
  months : Int32,
  days : Int32,
  micros : Int64,
) -> Result[Unit, String] =
  #|(stmt, index, months, days, micros) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bindInterval(index, { months, days, micros: BigInt(micros) });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    if (!stmt.params) stmt.params = {};
  #|    stmt.params[index] = { type: "interval", months, days, micros };
  #|    return { ok: true };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
extern "js" fn js_bind_list_varchar_ffi(
  stmt : PreparedStatement,
  index : Int32,
  values : FixedArray[String],
) -> Result[Unit, String] =
  #|(stmt, index, values) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      stmt.statement.bind(index, { items: values }, { typeId: 24 }); // LIST type
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    return { ok: false, error: "WASM backend does not support direct LIST prepared parameters" };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
fn js_bind_list_varchar(
  stmt : PreparedStatement,
  index : Int32,
  values : Array[String],
) -> Result[Unit, String] {
  js_bind_list_varchar_ffi(stmt, index, FixedArray::from_array(values))
}

///|
extern "js" fn js_bind_struct_ffi(
  stmt : PreparedStatement,
  index : Int32,
  fields : FixedArray[String],
  values : FixedArray[String],
) -> Result[Unit, String] =
  #|(stmt, index, fields, values) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      const entries = fields.map((name, i) => ({ name, value: values[i] }));
  #|      stmt.statement.bindStruct(index, { entries });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    return { ok: false, error: "WASM backend does not support direct STRUCT prepared parameters" };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
fn js_bind_struct(
  stmt : PreparedStatement,
  index : Int32,
  fields : Array[String],
  values : Array[String],
) -> Result[Unit, String] {
  js_bind_struct_ffi(
    stmt,
    index,
    FixedArray::from_array(fields),
    FixedArray::from_array(values),
  )
}

///|
extern "js" fn js_bind_map_ffi(
  stmt : PreparedStatement,
  index : Int32,
  keys : FixedArray[String],
  values : FixedArray[String],
) -> Result[Unit, String] =
  #|(stmt, index, keys, values) => {
  #|    if (stmt && stmt.closed) return { ok: false, error: "ERR_CLOSED:statement" };
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "node" && stmt.statement) {
  #|    try {
  #|      const entries = keys.map((key, i) => ({ key, value: values[i] }));
  #|      stmt.statement.bindMap(index, { entries });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  if (stmt && stmt.kind === "prepared" && stmt.connection && stmt.connection.kind === "wasm") {
  #|    return { ok: false, error: "WASM backend does not support direct MAP prepared parameters" };
  #|  }
  #|  return { ok: false, error: "unknown statement backend" };
  #|}

///|
fn js_bind_map(
  stmt : PreparedStatement,
  index : Int32,
  keys : Array[String],
  values : Array[String],
) -> Result[Unit, String] {
  js_bind_map_ffi(
    stmt,
    index,
    FixedArray::from_array(keys),
    FixedArray::from_array(values),
  )
}

// ============================================================================
// Appender API (Node API only)
// ============================================================================

///|
extern "js" fn js_create_appender(
  conn : Connection,
  table : String,
  on_ok : (Appender) -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(conn, table, on_ok, on_err) => {
  #|  const toError = (err) => err && err.message ? err.message : String(err);
  #|  const run = async () => {
  #|    if (conn && conn.closed) { on_err("ERR_CLOSED:connection"); return; }
  #|    if (conn && conn.kind === "node") {
  #|      try {
  #|        const appender = await conn.connection.createAppender(table);
  #|        // Stash the node-api module so vectorized append_chunk can build
  #|        // DuckDBDataChunk synchronously (it is already in the module cache).
  #|        const api = await import("@duckdb/node-api");
  #|        on_ok({ kind: "appender", connection: conn, appender, api });
  #|        return;
  #|      } catch (e) {
  #|        on_err(toError(e));
  #|        return;
  #|      }
  #|    }
  #|    if (conn && conn.kind === "wasm") {
  #|      on_err("Appender is not supported for WASM backend. Use INSERT statements, insertCSVFromPath(), insertJSONFromPath(), or insertArrowTable() instead.");
  #|      return;
  #|    }
  #|    on_err("unknown connection backend");
  #|  };
  #|  run().catch((err) => on_err(toError(err)));
  #|}

///|
extern "js" fn js_appender_begin_row(
  appender : Appender,
) -> Result[Unit, String] =
  #|(appender) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      // No-op in Node API, but kept for API compatibility
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_int(
  appender : Appender,
  value : Int32,
) -> Result[Unit, String] =
  #|(appender, value) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendInteger(value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_bigint(
  appender : Appender,
  value : Int64,
) -> Result[Unit, String] =
  #|(appender, value) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendBigInt(BigInt(value));
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_double(
  appender : Appender,
  value : Double,
) -> Result[Unit, String] =
  #|(appender, value) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendDouble(value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_varchar(
  appender : Appender,
  value : String,
) -> Result[Unit, String] =
  #|(appender, value) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendVarchar(value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_bool(
  appender : Appender,
  value : Bool,
) -> Result[Unit, String] =
  #|(appender, value) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendBoolean(value);
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_null(
  appender : Appender,
) -> Result[Unit, String] =
  #|(appender) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendNull();
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_blob(
  appender : Appender,
  data : Bytes,
) -> Result[Unit, String] =
  #|(appender, data) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      const uint8Array = new Uint8Array(data.byteLength);
  #|      for (let i = 0; i < data.byteLength; i++) {
  #|        uint8Array[i] = data.readUint8(i);
  #|      }
  #|      appender.appender.appendBlob({ bytes: uint8Array });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_decimal(
  appender : Appender,
  width : Int32,
  scale : Int32,
  lower : UInt64,
  upper : Int64,
) -> Result[Unit, String] =
  #|(appender, width, scale, lower, upper) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  const value = BigInt.asIntN(128, (BigInt(upper) << 64n) | BigInt.asUintN(64, lower));
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendDecimal({ width, scale, value });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_append_interval(
  appender : Appender,
  months : Int32,
  days : Int32,
  micros : Int64,
) -> Result[Unit, String] =
  #|(appender, months, days, micros) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.appendInterval({ months, days, micros: BigInt(micros) });
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_end_row(appender : Appender) -> Result[Unit, String] =
  #|(appender) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.endRow();
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_flush(appender : Appender) -> Result[Unit, String] =
  #|(appender) => {
  #|    if (appender && appender.closed) return { ok: false, error: "ERR_CLOSED:appender" };
  #|  if (appender && appender.kind === "appender" && appender.appender) {
  #|    try {
  #|      appender.appender.flushSync();
  #|      return { ok: true };
  #|    } catch (e) {
  #|      return { ok: false, error: e.message || String(e) };
  #|    }
  #|  }
  #|  return { ok: false, error: "invalid appender" };
  #|}

///|
extern "js" fn js_appender_close(
  appender : Appender,
  on_ok : () -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(appender, on_ok, on_err) => {
  #|  const toError = (err) => err && err.message ? err.message : String(err);
  #|  const run = async () => {
  #|    if (appender && appender.closed) { on_err("ERR_CLOSED:appender"); return; }
  #|    if (appender && appender.kind === "appender" && appender.appender) {
  #|      try {
  #|        appender.appender.closeSync();
  #|    appender.closed = true;
  #|        on_ok();
  #|        return;
  #|      } catch (e) {
  #|        on_err(toError(e));
  #|        return;
  #|      }
  #|    }
  #|    on_err("invalid appender");
  #|  };
  #|  run().catch((err) => on_err(toError(err)));
  #|}

///|
extern "js" fn js_execute_prepared_stream(
  stmt : PreparedStatement,
  on_ok : (ResultStream) -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(stmt, on_ok, on_err) => {
  #|  const decimalToString = (value, scale) => {
  #|    let raw = String(value);
  #|    let sign = "";
  #|    if (raw.startsWith("-")) {
  #|      sign = "-";
  #|      raw = raw.slice(1);
  #|    }
  #|    if (scale <= 0) return sign + raw;
  #|    while (raw.length <= scale) raw = "0" + raw;
  #|    const split = raw.length - scale;
  #|    return sign + raw.slice(0, split) + "." + raw.slice(split);
  #|  };
  #|  const materializeWasmParams = (stmt) => {
  #|    const params = [];
  #|    if (!stmt.params) return params;
  #|    const indices = Object.keys(stmt.params).map(Number).sort((a, b) => a - b);
  #|    for (const index of indices) {
  #|      const param = stmt.params[index];
  #|      if (param.type === "null") {
  #|        params.push(null);
  #|      } else if (param.type === "bigint") {
  #|        params.push(BigInt(param.value));
  #|      } else if (param.type === "date" || param.type === "timestamp") {
  #|        params.push(param.value);
  #|      } else if (param.type === "blob") {
  #|        params.push(new Uint8Array(param.value));
  #|      } else if (param.type === "decimal") {
  #|        params.push(decimalToString(param.value, param.scale));
  #|      } else if (param.type === "interval") {
  #|        params.push(`${param.months} months ${param.days} days ${param.micros} microseconds`);
  #|      } else if (param.type === "list_varchar") {
  #|        params.push(param.value);
  #|      } else if (param.type === "struct") {
  #|        const obj = {};
  #|        for (let i = 0; i < param.fields.length; i++) {
  #|          obj[param.fields[i]] = param.values[i];
  #|        }
  #|        params.push(obj);
  #|      } else if (param.type === "map") {
  #|        params.push(param.keys.map((key, i) => ({ key, value: param.values[i] })));
  #|      } else {
  #|        params.push(param.value);
  #|      }
  #|    }
  #|    return params;
  #|  };
  #|  const run = async () => {
  #|    if (stmt && stmt.closed) { on_err("ERR_CLOSED:statement"); return; }
  #|    const backend = stmt && (stmt.backend || (stmt.connection && stmt.connection.kind));
  #|    const inferred = backend || (stmt && stmt.statement && typeof stmt.statement.query === "function" ? "wasm" : null);
  #|    const kind = inferred || (stmt && stmt.statement && typeof stmt.statement.run === "function" ? "node" : null);
  #|    if (kind === "node" && stmt && stmt.kind === "prepared" && stmt.statement) {
  #|      try {
  #|        const api = await import('@duckdb/node-api');
  #|        const result = await stmt.statement.stream();
  #|        const columns = result.columnNames();
  #|        const typeIds = columns.map((_, idx) => result.columnTypeId(idx));
  #|        on_ok({
  #|          kind: "node",
  #|          result,
  #|          columns,
  #|          typeIds,
  #|          floatTypeId: api.DuckDBTypeId.FLOAT,
  #|          doubleTypeId: api.DuckDBTypeId.DOUBLE,
  #|        });
  #|        return;
  #|      } catch (e) {
  #|        on_err(e.message || String(e));
  #|        return;
  #|      }
  #|    }
  #|    if (kind === "wasm" && stmt && stmt.kind === "prepared" && stmt.statement) {
  #|      try {
  #|        const reader = await stmt.statement.send(...materializeWasmParams(stmt));
  #|        let columns = [];
  #|        if (reader && reader.schema && reader.schema.fields) {
  #|          columns = reader.schema.fields.map((field) => field.name);
  #|        }
  #|        on_ok({ kind: "wasm", reader, columns, done: false });
  #|        return;
  #|      } catch (e) {
  #|        on_err(e.message || String(e));
  #|        return;
  #|      }
  #|    }
  #|    on_err("unknown statement backend");
  #|  };
  #|  run().catch((err) => on_err(err.message || String(err)));
  #|}

///|
extern "js" fn js_close_prepared(
  stmt : PreparedStatement,
  on_ok : () -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(stmt, on_ok, on_err) => {
  #|  const run = async () => {
  #|    if (stmt && stmt.closed) { on_err("ERR_CLOSED:statement"); return; }
  #|    const backend = stmt && (stmt.backend || (stmt.connection && stmt.connection.kind));
  #|    const inferred = backend || (stmt && stmt.statement && typeof stmt.statement.query === "function" ? "wasm" : null);
  #|    const kind = inferred || (stmt && stmt.statement && typeof stmt.statement.run === "function" ? "node" : null);
  #|    if (kind === "node" && stmt && stmt.kind === "prepared" && stmt.statement) {
  #|      try {
  #|        // Node-api statements are automatically cleaned up
  #|    stmt.closed = true;
  #|        on_ok();
  #|        return;
  #|      } catch (e) {
  #|        on_err(e.message || String(e));
  #|        return;
  #|      }
  #|    }
  #|    if (kind === "wasm" && stmt && stmt.kind === "prepared" && stmt.statement) {
  #|      try {
  #|        if (typeof stmt.statement.close === "function") {
  #|          await stmt.statement.close();
  #|        }
  #|        stmt.params = {};
  #|    stmt.closed = true;
  #|        on_ok();
  #|        return;
  #|      } catch (e) {
  #|        on_err(e.message || String(e));
  #|        return;
  #|      }
  #|    }
  #|    on_err("unknown statement backend");
  #|  };
  #|  run().catch((err) => on_err(err.message || String(err)));
  #|}

// ============================================================================
// Prepared Statement API Implementation
// ============================================================================

///|
pub fn Connection::prepare(
  self : Connection,
  sql : String,
  on_done~ : (Result[PreparedStatement, DuckDBError]) -> Unit,
) -> Unit {
  js_prepare(self, sql, fn(stmt) { on_done(Ok(stmt)) }, fn(message) {
    on_done(Err(prepare_error(message)))
  })
}

///|
pub fn PreparedStatement::bind_int(
  self : PreparedStatement,
  index : Int32,
  value : Int32,
) -> Result[Unit, DuckDBError] {
  match js_bind_int(self, index, value) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn PreparedStatement::bind_bigint(
  self : PreparedStatement,
  index : Int32,
  value : Int64,
) -> Result[Unit, DuckDBError] {
  match js_bind_bigint(self, index, value) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn PreparedStatement::bind_double(
  self : PreparedStatement,
  index : Int32,
  value : Double,
) -> Result[Unit, DuckDBError] {
  match js_bind_double(self, index, value) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn PreparedStatement::bind_varchar(
  self : PreparedStatement,
  index : Int32,
  value : String,
) -> Result[Unit, DuckDBError] {
  match js_bind_varchar(self, index, value) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn PreparedStatement::bind_bool(
  self : PreparedStatement,
  index : Int32,
  value : Bool,
) -> Result[Unit, DuckDBError] {
  match js_bind_bool(self, index, value) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn PreparedStatement::bind_null(
  self : PreparedStatement,
  index : Int32,
) -> Result[Unit, DuckDBError] {
  match js_bind_null(self, index) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn PreparedStatement::clear_bindings(
  self : PreparedStatement,
) -> Result[Unit, DuckDBError] {
  match js_clear_bindings(self) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

// ============================================================================
// Date/Timestamp API Implementation (JS Backend)
// ============================================================================

///|
pub fn PreparedStatement::bind_date(
  self : PreparedStatement,
  index : Int32,
  days : Int32,
) -> Result[Unit, DuckDBError] {
  // Convert days to ISO date string for JS
  let (year, month, day) = date_to_ymd(days)
  let date_str = "\{year}-\{String::pad_start(month.to_string(), 2, '0')}-\{String::pad_start(day.to_string(), 2, '0')}"
  match js_bind_date(self, index, date_str) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn PreparedStatement::bind_timestamp(
  self : PreparedStatement,
  index : Int32,
  micros : Int64,
) -> Result[Unit, DuckDBError] {
  // Convert microseconds to ISO timestamp string for JS
  let (year, month, day, hour, minute, second) = timestamp_to_ymd_hms(micros)
  let date_str = "\{year}-\{String::pad_start(month.to_string(), 2, '0')}-\{String::pad_start(day.to_string(), 2, '0')}"
  let time_str = "\{String::pad_start(hour.to_string(), 2, '0')}:\{String::pad_start(minute.to_string(), 2, '0')}:\{String::pad_start(second.to_string(), 2, '0')}"
  let timestamp_str = "\{date_str} \{time_str}"
  match js_bind_timestamp(self, index, timestamp_str) {
    Ok(_) => Ok(())
    Err(message) => Err(bind_error(message))
  }
}

///|
pub fn Appender::append_date(
  self : Appender,
  days : Int32,
) -> Result[Unit, DuckDBError] {
  let _ = days
  Err(self.capabilities().unsupported("appender append_date"))
}

///|
pub fn Appender::append_timestamp(
  self : Appender,
  micros : Int64,
) -> Result[Unit, DuckDBError] {
  let _ = micros
  Err(self.capabilities().unsupported("appender append_timestamp"))
}

///|
/// Cumulative days before each month (for non-leap years).
fn days_before_month(m : Int32) -> Int32 {
  match m {
    1 => 0
    2 => 31
    3 => 59
    4 => 90
    5 => 120
    6 => 151
    7 => 181
    8 => 212
    9 => 243
    10 => 273
    11 => 304
    12 => 334
    _ => 0
  }
}

///|
/// Count leap years between year 1 and the given year (exclusive).
fn count_leap_years_before(year : Int32) -> Int32 {
  let y = year - 1
  y / 4 - y / 100 + y / 400
}

///|
/// Convert year, month, day to days since 1970-01-01 (Unix epoch).
/// Uses accurate Gregorian calendar calculation with leap year support.
pub fn date_from_ymd(year : Int32, month : Int32, day : Int32) -> Int32 {
  // Days from 1970 to the beginning of the given year
  let year_delta = year - 1970
  let leap_years = count_leap_years_before(year) - count_leap_years_before(1970)
  let year_days = year_delta * 365 + leap_years

  // Days from beginning of year to beginning of month
  let month_days = days_before_month(month)

  // Add leap day if past February in a leap year
  let leap_day = if month > 2 && is_leap_year(year) { 1 } else { 0 }

  // Day of month (0-indexed)
  let day_days = day - 1
  year_days + month_days + leap_day + day_days
}

///|
/// Convert days since 1970-01-01 to year, month, day.
/// Uses accurate Gregorian calendar calculation with leap year support.
pub fn date_to_ymd(total_days : Int32) -> (Int32, Int32, Int32) {
  // Use a simpler algorithm: count years from 1970
  let mut days = total_days
  let mut year = 1970

  // Count years forward
  while days >= 365 {
    let leap = if is_leap_year(year) { 1 } else { 0 }
    let days_in_year = 365 + leap
    if days >= days_in_year {
      days = days - days_in_year
      year = year + 1
    } else {
      break
    }
  }

  // Find month
  let is_leap = is_leap_year(year)
  let mut month = 1
  let mut remaining = days

  // Cumulative days for each month
  while month <= 12 {
    let dim = match month {
      2 => if is_leap { 29 } else { 28 }
      4 | 6 | 9 | 11 => 30
      _ => 31
    }
    if remaining < dim {
      break
    }
    remaining = remaining - dim
    month = month + 1
  }
  let day = remaining + 1
  (year, month, day)
}

///|
/// Convert date components to a timestamp (microseconds since 1970-01-01).
/// Note: This is a simplified calculation. For production use, use a proper date library.
pub fn timestamp_from_ymd_hms(
  year : Int32,
  month : Int32,
  day : Int32,
  hour : Int32,
  minute : Int32,
  second : Int32,
) -> Int64 {
  let date_days = date_from_ymd(year, month, day)
  let date_days_64 = date_days.to_int64()
  let day_micros = date_days_64 * 86400L * 1000000L
  let hour_64 = hour.to_int64()
  let minute_64 = minute.to_int64()
  let second_64 = second.to_int64()
  let time_micros = (hour_64 * 3600L + minute_64 * 60L + second_64) * 1000000L
  day_micros + time_micros
}

///|
/// Convert timestamp (microseconds since 1970-01-01) to date components.
/// Note: This is a simplified calculation. For production use, use a proper date library.
pub fn timestamp_to_ymd_hms(
  micros : Int64,
) -> (Int32, Int32, Int32, Int32, Int32, Int32) {
  let total_seconds = micros / 1000000L
  let days = (total_seconds / 86400L).to_int()
  let seconds_in_day = (total_seconds % 86400L).to_int()
  let hour = seconds_in_day / 3600
  let remaining_seconds = seconds_in_day % 3600
  let minute = remaining_seconds / 60
  let second = remaining_seconds % 60
  let (year, month, day) = date_to_ymd(days)
  (year, month, day, hour, minute, second)
}

///|
pub fn PreparedStatement::execute(
  self : PreparedStatement,
  on_done~ : (Result[QueryResult, DuckDBError]) -> Unit,
) -> Unit {
  self.execute_chunks(on_done=fn(result) {
    match result {
      Ok(chunks) => on_done(Ok(chunks_to_query_result(chunks)))
      Err(err) => on_done(Err(err))
    }
  })
}

///|
pub fn PreparedStatement::execute_stream(
  self : PreparedStatement,
  on_done~ : (Result[ResultStream, DuckDBError]) -> Unit,
) -> Unit {
  js_execute_prepared_stream(self, fn(stream) { on_done(Ok(stream)) }, fn(
    message,
  ) {
    on_done(Err(query_error(message)))
  })
}

///|
pub fn PreparedStatement::close(
  self : PreparedStatement,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  js_close_prepared(self, fn() { on_done(Ok(())) }, fn(message) {
    on_done(Err(backend_error("js", message)))
  })
}

// ============================================================================
// Configuration API Implementation
// ============================================================================

///|
extern "js" fn js_config_create() -> Config =
  #|() => {
  #|  return { kind: "config", options: {} };
  #|}

///|
extern "js" fn js_config_set(
  cfg : Config,
  key : String,
  value : String,
) -> Result[Unit, String] =
  #|(cfg, key, value) => {
  #|  try {
  #|    cfg.options[key] = value;
  #|    return { ok: true };
  #|  } catch (e) {
  #|    return { ok: false, error: e.message || String(e) };
  #|  }
  #|}

///|
extern "js" fn js_connect_with_config(
  path : String,
  config : Config,
  backend : JsBackend,
  shared_worker_url : String,
  on_ok : (Connection) -> Unit,
  on_err : (String) -> Unit,
) -> Unit =
  #|(path, config, backend, sharedWorkerUrl, on_ok, on_err) => {
  #|  const toError = (err) => err && err.message ? err.message : String(err);
  #|  const isNode = typeof process !== "undefined" && !!(process.versions && process.versions.node);
  #|  let mode = backend | 0;
  #|  if (mode === 0) {
  #|    mode = isNode ? 1 : 2;
  #|  }
  #|
  #|  const configOptions = config.options || {};
  #|
  #|  const connectNode = async () => {
  #|    const api = await import("@duckdb/node-api");
  #|    const instance = await api.DuckDBInstance.create(path || ":memory:", configOptions);
  #|    const connection = await instance.connect();
  #|    on_ok({ kind: "node", instance, connection });
  #|  };
  #|
  #|  const connectWasm = async () => {
  #|    if (!sharedWorkerUrl && typeof Worker === "undefined") {
  #|      throw new Error("duckdb-wasm requires Worker support");
  #|    }
  #|    const duckdb = await import("@duckdb/duckdb-wasm");
  #|    const bundles = duckdb.getJsDelivrBundles();
  #|    const bundle = await duckdb.selectBundle(bundles);
  #|    const logger = new duckdb.ConsoleLogger();
  #|    const worker = !sharedWorkerUrl ? new Worker(bundle.mainWorker) : (() => {
  #|      if (typeof SharedWorker === "undefined") {
  #|        throw new Error("duckdb-wasm shared worker mode requires SharedWorker support");
  #|      }
  #|      if (bundle.pthreadWorker) {
  #|        throw new Error("duckdb-wasm shared worker mode does not support the pthreads bundle");
  #|      }
  #|      const url = new URL(sharedWorkerUrl, globalThis.location?.href);
  #|      url.searchParams.set("worker", bundle.mainWorker);
  #|      const port = new SharedWorker(url).port;
  #|      port.start();
  #|      let closed = false;
  #|      return {
  #|        postMessage: (message, transfer) => port.postMessage(message, transfer),
  #|        addEventListener: port.addEventListener.bind(port),
  #|        removeEventListener: port.removeEventListener.bind(port),
  #|        terminate() {
  #|          if (closed) return;
  #|          closed = true;
  #|          try {
  #|            port.postMessage({ type: "__duckdb_disconnect" });
  #|          } catch {
  #|            // The port may already be closed during tab teardown.
  #|          }
  #|          port.close();
  #|        },
  #|      };
  #|    })();
  #|    const db = new duckdb.AsyncDuckDB(logger, worker);
  #|    await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  #|    const conn = await db.connect();
  #|    on_ok({ kind: "wasm", db, conn, worker });
  #|  };
  #|
  #|  const run = async () => {
  #|    if (mode === 1) {
  #|      await connectNode();
  #|      return;
  #|    }
  #|    if (mode === 2) {
  #|      await connectWasm();
  #|      return;
  #|    }
  #|    throw new Error("unknown JsBackend");
  #|  };
  #|  run().catch((err) => on_err(toError(err)));
  #|}

///|
pub fn Config::create() -> Config {
  js_config_create()
}

///|
pub fn Config::set(
  self : Config,
  key : String,
  value : String,
) -> Result[Unit, DuckDBError] {
  match js_config_set(self, key, value) {
    Ok(_) => Ok(())
    Err(message) => Err(backend_error("js", message))
  }
}

///|
/// For browser WASM, serve `shared_worker_url` from the page origin. Tabs using
/// the same bridge URL share one engine, with a separate connection per call.
pub fn connect_with_config(
  on_ready~ : (Result[Connection, DuckDBError]) -> Unit,
  config : Config?,
  path~ : String = ":memory:",
  backend~ : JsBackend = JsBackend::Auto,
  shared_worker_url~ : String? = None,
) -> Unit {
  touch_public_types(backend)
  match config {
    Some(cfg) =>
      js_connect_with_config(
        path,
        cfg,
        backend,
        shared_worker_url.unwrap_or(""),
        fn(conn) { on_ready(Ok(conn)) },
        fn(message) { on_ready(Err(backend_error("js", message))) },
      )
    None =>
      // Call the original connect function - need to create a wrapper
      js_connect(
        path,
        backend,
        shared_worker_url.unwrap_or(""),
        fn(conn) { on_ready(Ok(conn)) },
        fn(message) { on_ready(Err(backend_error("js", message))) },
      )
  }
}

// ============================================================================
// Appender API Implementation (Node backend only)
// ============================================================================

///|
pub fn Connection::create_appender(
  self : Connection,
  schema : String,
  table : String,
  on_done~ : (Result[Appender, DuckDBError]) -> Unit,
) -> Unit {
  match self.capabilities().require(BackendFeature::Appender) {
    Ok(_) => {
      // Note: schema parameter is ignored for Node API (uses table name only)
      let _ = schema
      js_create_appender(self, table, fn(a) { on_done(Ok(a)) }, fn(e) {
        on_done(Err(append_error(e)))
      })
    }
    Err(err) => on_done(Err(err))
  }
}

///|
pub fn Appender::begin_row(self : Appender) -> Result[Unit, DuckDBError] {
  match js_appender_begin_row(self) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::append_int(
  self : Appender,
  value : Int32,
) -> Result[Unit, DuckDBError] {
  match js_appender_append_int(self, value) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::append_bigint(
  self : Appender,
  value : Int64,
) -> Result[Unit, DuckDBError] {
  match js_appender_append_bigint(self, value) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::append_double(
  self : Appender,
  value : Double,
) -> Result[Unit, DuckDBError] {
  match js_appender_append_double(self, value) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::append_varchar(
  self : Appender,
  value : String,
) -> Result[Unit, DuckDBError] {
  match js_appender_append_varchar(self, value) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::append_bool(
  self : Appender,
  value : Bool,
) -> Result[Unit, DuckDBError] {
  match js_appender_append_bool(self, value) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::append_null(self : Appender) -> Result[Unit, DuckDBError] {
  match js_appender_append_null(self) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::end_row(self : Appender) -> Result[Unit, DuckDBError] {
  match js_appender_end_row(self) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::flush(self : Appender) -> Result[Unit, DuckDBError] {
  match js_appender_flush(self) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn Appender::close(
  self : Appender,
  on_done~ : (Result[Unit, DuckDBError]) -> Unit,
) -> Unit {
  js_appender_close(self, fn() { on_done(Ok(())) }, fn(e) {
    on_done(Err(backend_error("js", e)))
  })
}

// ============================================================================
// Advanced Data Types for JS Backend
// ============================================================================

// ----------------------------------------------------------------------------
// Blob Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_blob(
  self : PreparedStatement,
  index : Int32,
  value : Bytes,
) -> Result[Unit, DuckDBError] {
  match self.capabilities().require(BackendFeature::BlobBind) {
    Err(err) => Err(err)
    Ok(_) =>
      match js_bind_blob(self, index, value) {
        Ok(_) => Ok(())
        Err(e) => Err(bind_error(e))
      }
  }
}

///|
pub fn Appender::append_blob(
  self : Appender,
  value : Bytes,
) -> Result[Unit, DuckDBError] {
  match js_appender_append_blob(self, value) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

// ----------------------------------------------------------------------------
// Decimal Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_decimal(
  self : PreparedStatement,
  index : Int32,
  value : Decimal,
) -> Result[Unit, DuckDBError] {
  // Pass the 128-bit halves to JS as BigInts; the FFI reconstructs the
  // signed 128-bit scaled value without narrowing.
  match
    js_bind_decimal(
      self,
      index,
      value.width,
      value.scale,
      value.lower,
      value.upper,
    ) {
    Ok(_) => Ok(())
    Err(e) => Err(bind_error(e))
  }
}

///|
pub fn Appender::append_decimal(
  self : Appender,
  value : Decimal,
) -> Result[Unit, DuckDBError] {
  match
    js_appender_append_decimal(
      self,
      value.width,
      value.scale,
      value.lower,
      value.upper,
    ) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
/// Create a decimal from a floating-point value with specified precision.
/// Note: This is approximate due to floating-point representation, and is
/// exact only when `value * 10^scale` fits in an Int64.
/// For values exceeding 64-bit range, use decimal_from_hugeint instead.
pub fn decimal_from_double(
  value : Double,
  width : Int32,
  scale : Int32,
) -> Decimal {
  let scaled = (value * @math.pow(10.0, scale.to_double())).to_int64()
  { width, scale, lower: scaled.reinterpret_as_uint64(), upper: scaled >> 63, }
}

///|
/// Convert decimal to floating-point (approximate).
/// Uses the full 128-bit payload; the result is still limited by Double
/// precision (53-bit mantissa).
pub fn decimal_to_double(decimal : Decimal) -> Double {
  let two64 = 18446744073709551616.0
  let value = decimal.upper.to_double() * two64 + decimal.lower.to_double()
  value / @math.pow(10.0, decimal.scale.to_double())
}

///|
/// Create a decimal from integer parts.
/// The scaled value is `whole * 10^scale +/- |fractional|`; the result is
/// negative when `whole` or `fractional` is negative, so a negative
/// `fractional` encodes negative sub-unit values like -0.50 and the parts
/// contract round-trips through `decimal_to_parts`. Excess bits beyond 128
/// are truncated. `|fractional|` is expected to be less than 10^scale.
pub fn decimal_from_parts(
  whole : Int64,
  fractional : Int64,
  scale : Int32,
) -> Decimal {
  let negative = whole < 0L || fractional < 0L
  let magnitude = bigint_abs(BigInt::from_int64(whole)) * pow10_bigint(scale) +
    bigint_abs(BigInt::from_int64(fractional))
  let value = if negative { -magnitude } else { magnitude }
  let width = if whole == 0L {
    String::length(bigint_abs(BigInt::from_int64(fractional)).to_string())
  } else {
    String::length(bigint_abs(BigInt::from_int64(whole)).to_string()) + scale
  }
  decimal_from_scaled_bigint(value, width.max(1), scale)
}

///|
/// Get the whole and fractional parts of a decimal.
/// Returns the signed whole part (`value / 10^scale`, truncated toward zero)
/// and the signed fractional remainder (`value mod 10^scale`), both as BigInt
/// so the full 128-bit payload is preserved. The remainder keeps the sign of
/// the value, so `decimal_from_parts` reconstructs the original decimal —
/// including negative sub-unit values like -0.50 -> (0, -50).
pub fn decimal_to_parts(decimal : Decimal) -> (BigInt, BigInt) {
  let divisor = pow10_bigint(decimal.scale)
  let value = decimal_scaled_bigint(decimal)
  (value / divisor, value % divisor)
}

///|
/// Create a decimal from 128-bit parts.
/// `lower` is the unsigned low 64 bits and `upper` the signed high 64 bits of
/// the scaled 128-bit value, matching `duckdb_hugeint` exactly.
pub fn decimal_from_hugeint(
  lower : UInt64,
  upper : Int64,
  width : Int32,
  scale : Int32,
) -> Decimal {
  { width, scale, lower, upper, }
}

// ----------------------------------------------------------------------------
// Interval Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_interval(
  self : PreparedStatement,
  index : Int32,
  value : Interval,
) -> Result[Unit, DuckDBError] {
  match js_bind_interval(self, index, value.months, value.days, value.micros) {
    Ok(_) => Ok(())
    Err(e) => Err(bind_error(e))
  }
}

///|
pub fn Appender::append_interval(
  self : Appender,
  value : Interval,
) -> Result[Unit, DuckDBError] {
  match
    js_appender_append_interval(self, value.months, value.days, value.micros) {
    Ok(_) => Ok(())
    Err(e) => Err(append_error(e))
  }
}

///|
pub fn interval_from_parts(
  months : Int32,
  days : Int32,
  micros : Int64,
) -> Interval {
  { months, days, micros, }
}

///|
pub fn interval_from_days(days : Int32) -> Interval {
  { months: 0, days, micros: 0, }
}

///|
pub fn interval_from_hours(hours : Int32) -> Interval {
  let micros = hours.to_int64() * 3600L * 1000000L
  { months: 0, days: 0, micros, }
}

///|
pub fn interval_from_minutes(minutes : Int32) -> Interval {
  let micros = minutes.to_int64() * 60L * 1000000L
  { months: 0, days: 0, micros, }
}

///|
pub fn interval_from_seconds(seconds : Int32) -> Interval {
  let micros = seconds.to_int64() * 1000000L
  { months: 0, days: 0, micros, }
}

///|
pub fn interval_from_months(months : Int32) -> Interval {
  { months, days: 0, micros: 0, }
}

///|
pub fn interval_to_micros(interval : Interval) -> Int64 {
  let days_micros = interval.days.to_int64() * 86400L * 1000000L
  interval.micros + days_micros
}

// ----------------------------------------------------------------------------
// List Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_list_varchar(
  self : PreparedStatement,
  index : Int32,
  values : Array[String],
) -> Result[Unit, DuckDBError] {
  match self.capabilities().require(BackendFeature::ListBind) {
    Err(err) => Err(err)
    Ok(_) =>
      match js_bind_list_varchar(self, index, values) {
        Ok(_) => Ok(())
        Err(e) => Err(bind_error(e))
      }
  }
}

///|
pub fn list_from_strings(elements : Array[String]) -> List {
  { elements, }
}

///|
pub fn list_length(list : List) -> Int32 {
  list.elements.length()
}

///|
pub fn list_get(list : List, index : Int32) -> String? {
  if index >= 0 && index < list.elements.length() {
    Some(list.elements[index])
  } else {
    None
  }
}

// ----------------------------------------------------------------------------
// Struct Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_struct(
  self : PreparedStatement,
  index : Int32,
  value : Struct,
) -> Result[Unit, DuckDBError] {
  match self.capabilities().require(BackendFeature::StructBind) {
    Err(err) => Err(err)
    Ok(_) =>
      match js_bind_struct(self, index, value.fields, value.values) {
        Ok(_) => Ok(())
        Err(e) => Err(bind_error(e))
      }
  }
}

///|
pub fn struct_from_arrays(
  fields : Array[String],
  values : Array[String],
) -> Struct {
  { fields, values, }
}

///|
pub fn struct_from_pairs(pairs : Array[(String, String)]) -> Struct {
  let fields = pairs.map(fn(p) { p.0 })
  let values = pairs.map(fn(p) { p.1 })
  { fields, values, }
}

// Helper function to find index in array

///|
fn array_index_of(arr : Array[String], val : String) -> Int32? {
  let mut i = 0
  while i < arr.length() {
    if arr[i] == val {
      return Some(i)
    }
    i = i + 1
  }
  None
}

///|
pub fn struct_get(s : Struct, field_name : String) -> String? {
  let idx = array_index_of(s.fields, field_name)
  match idx {
    Some(i) => if i < s.values.length() { Some(s.values[i]) } else { None }
    None => None
  }
}

///|
pub fn struct_field_count(s : Struct) -> Int32 {
  s.fields.length()
}

// ----------------------------------------------------------------------------
// Map Type
// ----------------------------------------------------------------------------

///|
pub fn PreparedStatement::bind_map(
  self : PreparedStatement,
  index : Int32,
  map : Map,
) -> Result[Unit, DuckDBError] {
  match self.capabilities().require(BackendFeature::MapBind) {
    Err(err) => Err(err)
    Ok(_) =>
      match js_bind_map(self, index, map.keys, map.values) {
        Ok(_) => Ok(())
        Err(e) => Err(bind_error(e))
      }
  }
}

///|
pub fn map_from_arrays(keys : Array[String], values : Array[String]) -> Map {
  { keys, values, }
}

///|
pub fn map_from_pairs(pairs : Array[(String, String)]) -> Map {
  let keys = pairs.map(fn(p) { p.0 })
  let values = pairs.map(fn(p) { p.1 })
  { keys, values, }
}

///|
pub fn map_get(m : Map, key : String) -> String? {
  let idx = array_index_of(m.keys, key)
  match idx {
    Some(i) => if i < m.values.length() { Some(m.values[i]) } else { None }
    None => None
  }
}

///|
pub fn map_size(m : Map) -> Int32 {
  m.keys.length()
}
