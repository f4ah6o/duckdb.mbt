# f4ah6o/duckdb

[CI](https://github.com/f4ah6o/duckdb.mbt/actions/workflows/ci.yml)
[mooncakes.io](https://mooncakes.io/docs/f4ah6o/duckdb)
[License](LICENSE)

Zero-FFI, ultra-lightweight, instant-start DuckDB-compatible SQL engine in Pure MoonBit (`@f12o/duckdb` for JS ESM / Wasm-GC, `f4ah6o/duckdb/engine` for MoonBit), alongside native (`libduckdb`), Node.js (`@duckdb/node-api`), and browser WASM (`@duckdb/duckdb-wasm`) bindings plus Quack remote protocol helpers (`f4ah6o/duckdb/quack`).

The pure engine uses a Lean-checked kernel for `WHERE` predicates built from Boolean
logic and comparisons between an `INTEGER` column and an integer literal. Its [guarantee ledger](docs/BOOLEAN-WHERE-GUARANTEE.md)
distinguishes the IR theorems from DuckDB 2.0.1 measurements and runtime tests.
For direct `INTEGER` arithmetic, the [arithmetic ledger](docs/INTEGER-ARITH-GUARANTEE.md)
explains when an evaluated row returns a value, NULL, or an overflow error, and why this
does not determine whether an optimizer evaluates a guarded expression.

## Quick Start (`@f12o/duckdb` — Browser / Edge / Node)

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

- **Default entry (`@f12o/duckdb`)**: zero-dependency Pure ESM (`target=js`). Synchronous `query()` with no Web Worker, no `.wasm` loader, and no Node built-ins — works in browsers, Node, Bun, Deno, and Cloudflare Workers.
- **Wasm-GC entry (`@f12o/duckdb/wasm`)**: optional `loadDuckDB(bytes)` entry paired with `@f12o/duckdb/core.wasm` for Wasm-GC environments.

## `@f12o/duckdb` vs `@duckdb/duckdb-wasm`

Refresh this table with `pnpm run build:bindings && pnpm run bench:vs-wasm -- --update-readme`, and
verify the committed table with `pnpm run check:bench-readme`.

<!-- bench:vs-duckdb-wasm:start -->
| Metric | `@f12o/duckdb` (Pure JS) | `@duckdb/duckdb-wasm` (base) |
|---|---|---|
| Bundle (Raw / gzip / brotli) | 6.51 MB / 750.6 KB / 465.9 KB | 32.96 MB / 8.39 MB / 5.67 MB |
| TTFQ (cold start, median) | 39.44 ms | 279.28 ms |
| 10k rows GROUP BY | 2.88 ms | 0.49 ms |
| 10k rows ORDER BY LIMIT 10 | 4.52 ms | 1.02 ms |
| 100k rows GROUP BY | 11.80 ms | 0.90 ms |
| 100k rows ORDER BY LIMIT 10 | 41.84 ms | 3.19 ms |
| Edge / Sync API | Yes (no Worker, no Wasm loader) | Async Worker / Wasm init |
<!-- bench:vs-duckdb-wasm:end -->

The table is one recorded run (`benchmarks/vs_duckdb_wasm.json` names the machine and versions);
timings are machine-specific. SQL coverage is tracked separately in [CONFORMANCE.md](CONFORMANCE.md).

### When to use / When NOT to use

- **Use `@f12o/duckdb`** for Edge Workers (Cloudflare Workers / Deno Deploy), lightweight browser UI filtering, Vitest/unit tests, and in-memory SQL over arrays or CSV up to ~10k–100k rows where bundle size, cold-start latency, and synchronous ergonomics matter.
- **Use `@duckdb/duckdb-wasm`** (or native DuckDB) for multi-hundred-MB to multi-GB Parquet/Arrow files, SIMD-accelerated OLAP scans, HTTP range-request queries, or full DuckDB extension/SQL coverage.

## Packages

| Package | Purpose | Supported Targets |
|---|---|---|
| `f4ah6o/duckdb` | DuckDB bindings (C API, Node API, Browser WASM) | `native`, `js` (`wasm`/`wasm-gc` are stubs) |
| `f4ah6o/duckdb/engine` | Pure MoonBit SQL engine (zero FFI, `moonbitlang/core` only) | `js`, `wasm-gc`, `wasm`, `native` |
| `f4ah6o/duckdb/quack` | Thin SQL wrappers for DuckDB's `quack` remote protocol extension | `native`, `js` |

## Quick Start

Add the module to your MoonBit project:

```bash
moon add f4ah6o/duckdb
```

Import the package you need in `moon.pkg`:

```moonbit
import {
  "f4ah6o/duckdb",
  "f4ah6o/duckdb/engine",
}
```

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

### Pure MoonBit Engine (`f4ah6o/duckdb/engine`)

`f4ah6o/duckdb/engine` runs completely without FFI or `libduckdb`, making it usable on `wasm`, `wasm-gc`, `js`, and `native` targets alike.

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

- **Conformance (DuckDB v2.0.1 target)**: 71/71 PASS on the differential regression corpus across `js`, `wasm-gc`, `wasm`, and `native`; 9,469 PASS / 0 MISMATCH / 37 UNSUPPORTED of 9,506 judged on the pinned DuckDB v2.0.1 SQLLogicTest corpus (366 files).
- **Streaming & cancellation**: supports `Database::open_query` / `Connection::open_query` (`QueryStream`), `Database::stream` (`ChunkStream`), `CancelToken`, and `ExternalCatalog` attachment.
- See [CONFORMANCE.md](CONFORMANCE.md) for live generated numbers and [docs/UNSUPPORTED.md](docs/UNSUPPORTED.md) for the ranked unsupported feature backlog.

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

**Notes & Backend Limitations:**
- **Decimal**: carries DuckDB's full 128-bit scaled integer (`lower : UInt64`, `upper : Int64`, two's complement). Use `decimal_from_hugeint`, `decimal_from_parts`, and `decimal_to_parts` (`BigInt` whole part + signed fractional remainder) for exact round-trips; `decimal_to_double` loses precision above $2^{53}$.
- **List / Struct / Map**: represented as VARCHAR string arrays on bind/append and rely on DuckDB casting.
- **JS (WASM)**: Appender is unsupported (use `INSERT` statements). Direct prepared parameters are verified only for `Decimal` and `Interval` as strings with an explicit cast (e.g., `?::DECIMAL(10,2)`, `?::INTERVAL`); `Blob`, `List`, `Struct`, and `Map` direct parameters are unsupported.
- **Appender date/timestamp helpers**: native only.
- **Arrow Integration**: supports `ArrowResult::to_chunks` and typed `Vector` accessors on all targets. Nested columns (`List`, `Struct`, `Map`) decode to `VectorData::List`/`Struct`/`Map` (`list_parts`/`struct_parts`/`map_parts`); tagged-JSON `Any` fallback is used only for unsupported types (`UNION`, `BIT`, `TIME_TZ`, `BIGNUM`).

## Usage Guides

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

All `bind_*` methods and `Config::set` return `Result[Unit, DuckDBError]` (synchronous on JS as well as native). Errors use structured variants (`Query`, `Prepare`, `Bind`, `Append`, `Unsupported`, `Closed`, `InvalidArgument`, `Backend`, `DuckDB`) with `err.message()` and `err.error_type()`.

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

<details>
<summary>Streaming aggregation example (per-row chunk iteration)</summary>

```mbt nocheck
pub struct Aggregates {
  mut total_rows : Int
  mut sum_values : Int
}

let agg = Ref::new({ total_rows: 0, sum_values: 0 })
let done = Ref::new(false)

conn.query_stream(
  "SELECT value FROM measurements",
  on_done=fn(stream_result) {
    match stream_result {
      Ok(stream) => {
        while !done.val {
          stream.next(on_done=fn(chunk_result) {
            match chunk_result {
              Ok(Some(chunk)) =>
                for row = 0; row < chunk.row_count(); row = row + 1 {
                  match chunk.cell(row, 0) {
                    Some(v) => {
                      agg.val.total_rows += 1
                      agg.val.sum_values += parse_int(v)
                    }
                    None => ()
                  }
                }
              Ok(None) => done.val = true
              Err(err) => {
                done.val = true
                println("error: \{err.message()}")
              }
            }
          })
        }
        stream.close(on_done=fn(_) {
          println("Total: \{agg.val.total_rows}, Sum: \{agg.val.sum_values}")
        })
      }
      Err(err) => println("stream failed: \{err.message()}")
    }
  },
)
```

</details>

### JS Backend Selection, Capabilities & Config

Select the JS runtime with `JsBackend::Auto` (default: Node in Node.js, WASM in browsers), `JsBackend::Node`, or `JsBackend::Wasm`, and query runtime support via `conn.backend()` and `conn.capabilities()`:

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

Capability-gated operations fail fast before crossing FFI with `DuckDBError::Unsupported(feature~, backend~, message~)`.

### Browser SharedWorker

To share one in-memory engine across browser tabs (MVP bundle only; pthreads unsupported), serve `web/duckdb-shared-worker.js` at `/duckdb-shared-worker.js` on your page origin and pass `shared_worker_url`:

```mbt nocheck
@duckdb.connect(
  shared_worker_url=Some("/duckdb-shared-worker.js"),
  on_ready=fn(_result) { () },
)
```

Each tab gets its own connection; closing the last tab releases the engine.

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

`scripts/install_libduckdb.sh <version> <prefix>` downloads the matching DuckDB release archive (handling both 1.x `.zip` and 2.0+ `duckdb-shared-libs-*.tar.gz`) and installs headers and shared libraries:

```bash
# macOS (Homebrew or pinned version)
brew install duckdb
# or: sudo scripts/install_libduckdb.sh 2.0.1 "$(brew --prefix)"

# Ubuntu / Debian
sudo scripts/install_libduckdb.sh 2.0.1 /usr/local
```

`src/moon.pkg` searches `/opt/homebrew/{include,lib}`, `/usr/local/{include,lib}`, and `/usr/{include,lib}` by default. If you link from a custom prefix:

```bash
moon build --target native -- -L/usr/local/lib -Wl,-rpath,/usr/local/lib -lduckdb
```

If you see `Undefined symbols ... _duckdb_*`, verify that `duckdb.h` and `libduckdb.dylib`/`.so` exist in those search paths.

### JavaScript & Browser WASM

```bash
pnpm install
moon test --target js
pnpm test:wasm-browser:install # one-time Playwright Chromium install
pnpm test:wasm-browser
```

## Supported Versions & CI Coverage

[GitHub Actions](.github/workflows/ci.yml) exercises the full support matrix on every PR. DuckDB and MoonBit toolchain versions (`.tool-versions`: `1.0.0-rc1+3c0520448`) are explicitly pinned and verified by `pnpm check:dep-pins` (`scripts/check_duckdb_pins.mjs`).

| Backend | Command | Runner | DuckDB under test |
|---------|---------|--------|-------------------|
| Native | `moon check --target native` + `moon test --target native` | `macos-latest` (2.0.1 only), `ubuntu-latest` | libduckdb `1.5.6`, `2.0.1` |
| JS (Node) | `moon check --target js` + `moon test --target js` | `ubuntu-latest`, Node 24 | `@duckdb/node-api` `1.5.6-r.2` (minimum), `2.0.1-r.1` (pinned) |
| JS (WASM) | `pnpm test:wasm-browser` (Playwright Chromium) | `ubuntu-latest` | `@duckdb/duckdb-wasm` `1.33.1-dev18.0` (minimum), `1.33.1-dev115.0` (compatibility), `1.33.1-dev128.0` (pinned) |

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
- [SUITE-STATUS.md](SUITE-STATUS.md) — full module test totals by target
- [LICENSE](LICENSE) — Apache-2.0
