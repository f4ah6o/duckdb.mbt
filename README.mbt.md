# f4ah6o/duckdb

[CI](https://github.com/f4ah6o/duckdb.mbt/actions/workflows/ci.yml)
[mooncakes.io](https://mooncakes.io/docs/f4ah6o/duckdb)
[License](LICENSE)

DuckDB for MoonBit and JavaScript/WebAssembly: a **zero-FFI, instant-start Pure MoonBit SQL engine** targeting DuckDB 2.0.1 (`@f12o/duckdb` on npm and `f4ah6o/duckdb/engine` in MoonBit), alongside **DuckDB FFI bindings** (`f4ah6o/duckdb` for Native `libduckdb`, Node.js `@duckdb/node-api`, and Browser `@duckdb/duckdb-wasm`) and **Quack remote protocol helpers** (`f4ah6o/duckdb/quack`).

## Choose Your Package

| Package / Distribution | Runtime / Targets | Dependencies | Best For |
|---|---|---|---|
| **`@f12o/duckdb`** (npm, v0.9.1) | Browser, Edge Workers, Node, Bun, Deno (`js` ESM / `wasm-gc`) | Zero runtime dependencies | Lightweight synchronous in-memory SQL (~10k–100k rows), fast cold starts, unit tests |
| **`f4ah6o/duckdb/engine`** (MoonBit) | `js`, `wasm-gc`, `wasm`, `native` | `moonbitlang/core` only (no FFI, no `libduckdb`) | Pure MoonBit embedded SQL on any MoonBit target |
| **`f4ah6o/duckdb`** (MoonBit) | `native`, `js` (`wasm`/`wasm-gc` are stubs) | `libduckdb`, `@duckdb/node-api`, or `@duckdb/duckdb-wasm` | Full DuckDB engine features, large Parquet/CSV/Arrow workloads, extensions |
| **`f4ah6o/duckdb/quack`** (MoonBit) | `native`, `js` | Requires `f4ah6o/duckdb` connection | Querying and attaching remote DuckDB `quack` endpoints |

## Quick Start: JavaScript / TypeScript (`@f12o/duckdb`)

```bash
pnpm add @f12o/duckdb
```

```ts
import { Database } from "@f12o/duckdb";

const db = new Database();
db.register("sales", [
  { region: "Aichi", amount: 1200 },
  { region: "Tokyo", amount: 1800 },
  { region: "Aichi", amount: 900 },
]);
const rows = db.query("SELECT region, SUM(amount) AS total FROM sales GROUP BY region");
db.close();
```

- **Default entry (`@f12o/duckdb`)**: zero-dependency Pure ESM (`target=js`). Synchronous `query()` with no Web Worker, no `.wasm` loader, and no Node built-ins — works in browsers, Node (>= 22), Bun, Deno, and Cloudflare Workers.
- **Wasm-GC entry (`@f12o/duckdb/wasm`)**: optional `loadDuckDB(bytes)` entry paired with `@f12o/duckdb/core.wasm` for Wasm-GC environments.

### `@f12o/duckdb` vs `@duckdb/duckdb-wasm`

Refresh this table with `pnpm run build:bindings && pnpm run bench:vs-wasm -- --update-readme`, and
verify the committed table with `pnpm run check:bench-readme`.

<!-- bench:vs-duckdb-wasm:start -->
| Metric | `@f12o/duckdb` (Pure JS) | `@duckdb/duckdb-wasm` (base) |
|---|---|---|
| Bundle (Raw / gzip / brotli) | 1.60 MB / 425.6 KB / 300.7 KB | 32.96 MB / 8.39 MB / 5.67 MB |
| TTFQ (cold start, median) | 25.16 ms | 272.05 ms |
| 10k rows GROUP BY | 2.74 ms | 0.50 ms |
| 10k rows ORDER BY LIMIT 10 | 4.33 ms | 1.01 ms |
| 100k rows GROUP BY | 11.43 ms | 0.88 ms |
| 100k rows ORDER BY LIMIT 10 | 40.40 ms | 3.15 ms |
| Edge / Sync API | Yes (no Worker, no Wasm loader) | Async Worker / Wasm init |
<!-- bench:vs-duckdb-wasm:end -->

The table is one recorded run (`benchmarks/vs_duckdb_wasm.json` names the machine and versions); timings are machine-specific. SQL coverage is tracked separately in [CONFORMANCE.md](CONFORMANCE.md).

- **Use `@f12o/duckdb`** for Edge Workers (Cloudflare Workers / Deno Deploy), lightweight browser UI filtering, Vitest/unit tests, and in-memory SQL over arrays or CSV up to ~10k–100k rows where bundle size, cold-start latency, and synchronous ergonomics matter.
- **Use `@duckdb/duckdb-wasm`** (or native DuckDB) for multi-hundred-MB to multi-GB Parquet/Arrow files, SIMD-accelerated OLAP scans, HTTP range-request queries, or full DuckDB extension/SQL coverage.

## Quick Start: MoonBit

Add the module to your MoonBit project:

```bash
moon add f4ah6o/duckdb
```

Import the packages you need in `moon.pkg`:

```moonbit
import {
  "f4ah6o/duckdb",
  "f4ah6o/duckdb/engine",
}
```

### Pure MoonBit Engine (`f4ah6o/duckdb/engine`)

Runs without FFI or `libduckdb` across `js`, `wasm-gc`, `wasm`, and `native`.

```mbt nocheck
let db = @engine.Database::new()
let conn = db.connect()
match conn.execute("SELECT 1 AS a, 'duck' AS b") {
  Ok(out) => {
    println("columns: \{out.names}")
    println("chunks: \{out.chunks.length()}")
  }
  Err(err) => println("[\{err.category()}] \{err.message()}")
}
conn.close()
```

**Current status (DuckDB v2.0.1 target):**
- **Conformance**: **71 / 71 PASS** on the differential regression corpus across `js`, `wasm-gc`, `wasm`, and `native`; **9,469 PASS / 0 MISMATCH / 37 UNSUPPORTED** of 9,506 judged cases on the pinned DuckDB v2.0.1 SQLLogicTest corpus (366 files). Live generated numbers are in [CONFORMANCE.md](CONFORMANCE.md) and the ranked unsupported backlog is in [docs/UNSUPPORTED.md](docs/UNSUPPORTED.md).
- **Streaming & extensibility**: Supports `Database::open_query` / `Connection::open_query` (`QueryStream`), `Database::stream` (`ChunkStream`), `CancelToken`, and `ExternalCatalog` attachment.
- **Formally checked kernels**: Uses Lean-checked kernels for Boolean/integer-literal `WHERE` predicates ([docs/BOOLEAN-WHERE-GUARANTEE.md](docs/BOOLEAN-WHERE-GUARANTEE.md)) and direct `INTEGER` arithmetic ([docs/INTEGER-ARITH-GUARANTEE.md](docs/INTEGER-ARITH-GUARANTEE.md)).

### DuckDB Bindings (`f4ah6o/duckdb`)

```mbt nocheck
@duckdb.connect(on_ready=fn(result) {
  match result {
    Ok(conn) => {
      conn.query(
        "SELECT 1 AS a, NULL AS b, 'duck' AS c",
        on_done=fn(query_result) {
          match query_result {
            Ok(res) => {
              println("columns: \{res.columns}")
              println("rows: \{res.rows}")
              println("nulls: \{res.nulls}")
            }
            Err(err) => println("query failed: \{err.message()}")
          }
        },
      )
      conn.close(on_done=fn(_) { () })
    }
    Err(err) => println("connect failed: \{err.message()}")
  }
})
```

**Runtime prerequisites:**
- **Native**: install `libduckdb` (`brew install duckdb` on macOS, or `sudo scripts/install_libduckdb.sh 2.0.1 /usr/local` on Linux).
- **JS (Node.js)**: install `@duckdb/node-api` in your JS project.
- **JS (Browser WASM)**: install `@duckdb/duckdb-wasm` (requires Web `Worker` support).

## Feature Support Matrix (`f4ah6o/duckdb`)

The tables below are generated from the runtime `BackendCapabilities` table (`src/duckdb_capabilities.mbt`). Run `scripts/support_matrix.sh` after changing capabilities; CI fails on drift.

<!-- support-matrix:begin -->
<!-- Generated from BackendCapabilities (src/duckdb_capabilities.mbt) by scripts/support_matrix.sh -- do not edit by hand. -->
| Feature | Native | JS (Node) | JS (WASM) |
|---------|--------|-----------|-----------|
| Connection & Query | ✅ | ✅ | ✅ |
| Prepared Statements | ✅ | ✅ | ✅ |
| Streaming Results | ✅ | ✅ | ✅ |
| Appender | ✅ | ✅ (Node only) | ❌ |
| Appender DataChunk | ✅ | ✅ (Node only) | ❌ |
| Arrow Integration | ✅ | ✅ | ✅ |
| Advanced Types | ⚠️ | ⚠️ | ⚠️ |

**Legend:** ✅ Full support | ⚠️ Partial support | ❌ Not supported

### Advanced Types Detailed Support

| Type | Native Bind | Native Append | Node Bind | Node Append | WASM Bind |
|------|-------------|---------------|-----------|-------------|-----------|
| Decimal | ✅ 128-bit | ✅ 128-bit | ✅ 128-bit | ✅ 128-bit | ✅ direct string param + SQL cast |
| Interval | ✅ | ✅ | ✅ | ✅ | ✅ direct string param + SQL cast |
| Blob | ✅ | ✅ | ✅ | ✅ | ❌ unsupported |
| List | ✅ VARCHAR | ✅ VARCHAR | ✅ VARCHAR (Node only) | ❌ | ❌ unsupported |
| Struct | ✅ VARCHAR | ✅ VARCHAR | ✅ VARCHAR (Node only) | ❌ | ❌ unsupported |
| Map | ✅ VARCHAR | ✅ VARCHAR | ✅ VARCHAR (Node only) | ❌ | ❌ unsupported |
<!-- support-matrix:end -->

**Backend limitations:**
- **Decimal**: carries DuckDB's full 128-bit scaled integer (`lower : UInt64`, `upper : Int64`). Use `decimal_from_hugeint`, `decimal_from_parts`, and `decimal_to_parts` for exact round-trips; `decimal_to_double` loses precision above $2^{53}$.
- **List / Struct / Map**: represented as VARCHAR string arrays on bind/append and rely on DuckDB casting.
- **JS (WASM)**: Appender is unsupported (use `INSERT` statements). Direct prepared parameters are verified only for `Decimal` and `Interval` as strings with an explicit cast (e.g., `?::DECIMAL(10,2)`, `?::INTERVAL`); `Blob`, `List`, `Struct`, and `Map` direct parameters are unsupported.
- **Appender date/timestamp helpers**: native only.
- **Arrow Integration**: supports `ArrowResult::to_chunks` and typed `Vector` accessors on all targets. Nested columns (`List`, `Struct`, `Map`) decode to `VectorData::List`/`Struct`/`Map` (`list_parts`/`struct_parts`/`map_parts`); tagged-JSON `Any` fallback is used only for `UNION`, `BIT`, `TIME_TZ`, and `BIGNUM`.

## Bindings Usage Guides

### Typed Results

`QueryResult` stores rows as strings plus a null mask. Use typed getters directly, or convert once with `to_typed()` for repeated access:

```mbt nocheck
conn.query("SELECT 1 AS a, 2.5 AS b, NULL AS c", on_done=fn(query_result) {
  match query_result {
    Ok(res) => {
      let a0 = res.get_int(0, 0) // Some(1)
      let typed = res.to_typed()
      let b0 = typed.get_double(0, 1) // Some(2.5)
      let c0 = typed.get_string(0, 2) // None
      println("\{a0} \{b0} \{c0}")
    }
    Err(err) => println("query failed: \{err.message()}")
  }
})
```

### Prepared Statements & Error Handling

All `bind_*` methods and `Config::set` return `Result[Unit, DuckDBError]` (synchronous on both JS and native). Errors use structured variants (`Query`, `Prepare`, `Bind`, `Append`, `Unsupported`, `Closed`, `InvalidArgument`, `Backend`, `DuckDB`) with `err.message()` and `err.error_type()`.

```mbt nocheck
match stmt.bind_int(1, 42) {
  Ok(_) =>
    match stmt.bind_varchar(2, "hello") {
      Ok(_) => ()
      Err(err) => println("bind failed: \{err.message()}")
    }
  Err(err) => println("bind failed: \{err.message()}")
}
```

### Streaming Results

Use `query_stream` to consume large results chunk by chunk without materializing everything in MoonBit memory. Always call `stream.close(...)` when finished (on DuckDB 2.0, an unfinished stream keeps the connection busy and causes `Appender::flush` to fail with `resource_in_use`).

```mbt nocheck
conn.query_stream(
  "SELECT i FROM RANGE(1000000) tbl(i)",
  on_done=fn(stream_result) {
    match stream_result {
      Ok(stream) => {
        let mut total = 0
        let done = Ref::new(false)
        while !done.val {
          stream.next(on_done=fn(chunk_result) {
            match chunk_result {
              Ok(Some(chunk)) => total = total + chunk.row_count()
              Ok(None) => done.val = true
              Err(err) => {
                done.val = true
                println("stream failed: \{err.message()}")
              }
            }
          })
        }
        stream.close(on_done=fn(_) { () })
        println("rows: \{total}")
      }
      Err(err) => println("stream failed: \{err.message()}")
    }
  },
)
```

### JS Backend Selection, Capabilities & Config

Select the JS runtime with `JsBackend::Auto` (default: Node in Node.js, WASM in browsers), `JsBackend::Node`, or `JsBackend::Wasm`, and query support via `conn.backend()` and `conn.capabilities()`. Capability-gated operations fail fast before FFI with `DuckDBError::Unsupported(feature~, backend~, message~)`.

```mbt nocheck
let config = @duckdb.Config::create()
let _ = config.set("memory_limit", "1GB")

@duckdb.connect_with_config(
  on_ready=fn(result) {
    match result {
      Ok(conn) => {
        let caps = conn.capabilities()
        match caps.require(@duckdb.BackendFeature::BlobBind) {
          Ok(_) => ()
          Err(err) => println("unsupported: \{err.message()}")
        }
      }
      Err(err) => println("connect failed: \{err.message()}")
    }
  },
  Some(config),
  path=":memory:",
  backend=@duckdb.JsBackend::Auto,
)
```

### Browser SharedWorker

To share one in-memory engine across browser tabs (MVP bundle only; pthreads unsupported), serve `web/duckdb-shared-worker.js` at `/duckdb-shared-worker.js` on your page origin and pass `shared_worker_url`:

```mbt nocheck
@duckdb.connect(
  shared_worker_url=Some("/duckdb-shared-worker.js"),
  on_ready=fn(_result) { () },
)
```

### Quack Remote Protocol (`f4ah6o/duckdb/quack`)

Thin SQL wrappers over DuckDB's `quack` extension (`install`, `load`, `serve`, `create_secret`, `query`, `attach`). Non-local endpoints default to HTTPS (`disable_ssl=true` opts into plain HTTP).

```mbt nocheck
@quack.install(conn, on_done=fn(_) { () })
@quack.load(conn, on_done=fn(_) { () })
@quack.serve(conn, "quack:localhost", token="super_secret", on_done=fn(_) { () })
@quack.create_secret(conn, "super_secret", scope="quack:localhost", on_done=fn(_) { () })
@quack.query(
  conn,
  "quack:localhost",
  "SELECT 42 AS answer",
  token="super_secret",
  on_done=fn(res) {
    match res {
      Ok(rows) => println("\{rows.rows}")
      Err(err) => println("quack query failed: \{err.message()}")
    }
  },
)
@quack.attach(conn, "quack:localhost", "remote_db", token="super_secret", on_done=fn(_) { () })
```

## Target Setup & Local Testing

### Native (`libduckdb`)

`scripts/install_libduckdb.sh <version> <prefix>` downloads the matching DuckDB release archive (1.x `.zip` or 2.0+ `duckdb-shared-libs-*.tar.gz`) and installs headers and shared libraries:

```bash
# macOS (Homebrew or pinned version)
brew install duckdb
# or: sudo scripts/install_libduckdb.sh 2.0.1 "$(brew --prefix)"

# Ubuntu / Debian
sudo scripts/install_libduckdb.sh 2.0.1 /usr/local
```

`src/moon.pkg` searches `/opt/homebrew/{include,lib}`, `/usr/local/{include,lib}`, and `/usr/{include,lib}` by default. For a custom prefix:

```bash
moon build --target native -- -L/usr/local/lib -Wl,-rpath,/usr/local/lib -lduckdb
```

### JavaScript & Browser WASM

```bash
pnpm install
moon test --target js
pnpm test:wasm-browser:install # one-time Playwright Chromium install
pnpm test:wasm-browser
```

## Supported Versions & CI Coverage

[GitHub Actions](.github/workflows/ci.yml) exercises the full support matrix on every PR. Toolchain and DuckDB versions (`.tool-versions`: `1.0.0-rc1+3c0520448`) are pinned and verified by `pnpm check:dep-pins`.

| Backend | Command | Runner | DuckDB under test |
|---|---|---|---|
| Native | `moon check --target native` + `moon test --target native` | `macos-latest` (2.0.1), `ubuntu-latest` | libduckdb `1.5.6`, `2.0.1` |
| JS (Node) | `moon check --target js` + `moon test --target js` | `ubuntu-latest`, Node 24 | `@duckdb/node-api` `1.5.6-r.2` (min), `2.0.1-r.1` (pinned) |
| JS (WASM) | `pnpm test:wasm-browser` (Playwright Chromium) | `ubuntu-latest` | `@duckdb/duckdb-wasm` `1.33.1-dev18.0` (min), `1.33.1-dev115.0` (compat), `1.33.1-dev128.0` (pinned) |

<details>
<summary>DuckDB 2.0 behavioral changes affecting callers</summary>

DuckDB 1.4 reached EOL on 2026-11-17; CI targets the 1.5 and 2.0 lines (Browser WASM remains on 1.x until a stable 2.0 npm release ships).

- **Storage format**: 2.0 creates storage v69 files unreadable by 1.x. To preserve 1.5 compatibility, set `config.set("storage_compatibility_version", "v1.5.6")` before connecting.
- **`TIMESTAMPTZ_NS`**: reported as `ColumnType::TimestampTzNs` (type id 42) with text cell values; no typed accessor yet.
- **Streams & appenders**: an unfinished `ResultStream` blocks `Appender::flush` with `resource_in_use`; drain or close streams first.
- **Error classification**: `err.error_type()` adds `data_corruption` and `resource_in_use`.
- **Parser messages**: syntax errors remain `parser`, now with multi-line `LINE n:` and caret context.
- **Lambda syntax**: single-arrow `x -> x + 1` is disabled by default (use `lambda x: x + 1`, or `SET lambda_syntax='ENABLE_SINGLE_ARROW'`).
- **Integer division**: `//` and `%` by zero now raise an error instead of returning `NULL`.

</details>

## Public API Guarantees

- **Ownership & lifetime**: `Connection`, `PreparedStatement`, `ResultStream`, `Appender`, and `ArrowResult` guard their underlying handles; calling `close` twice or using a closed handle returns `DuckDBError::Closed(resource~)`. Materialized results (`QueryResult`, `DataChunk`, `VectorChunk`, `Vector`) are fully owned in MoonBit memory.
- **Error contract**: failable operations return `Result[T, DuckDBError]` (or pass `Result` to callbacks) with structured variants and normalized `error_type()` categories.
- **Capability contract**: unsupported operations fail before FFI with `DuckDBError::Unsupported(feature~, backend~, message~)`.
- **Target behavior**: `f4ah6o/duckdb` supports Native, JS Node, and JS Browser WASM (`wasm`/`wasm-gc` compile stub implementations returning `Unsupported`, and `Config::create` aborts). For pure `wasm`/`wasm-gc` execution without FFI, use `f4ah6o/duckdb/engine`.

## Related Documentation

- [MIGRATION.md](MIGRATION.md) — 0.6.4 → 0.7.0 breaking changes and before/after examples
- [CONFORMANCE.md](CONFORMANCE.md) — `f4ah6o/duckdb/engine` differential & SQLLogicTest conformance dashboard
- [docs/UNSUPPORTED.md](docs/UNSUPPORTED.md) — ranked unsupported SQL feature backlog
- [SUITE-STATUS.md](SUITE-STATUS.md) — full module test totals by target
- [LICENSE](LICENSE) — Apache-2.0
