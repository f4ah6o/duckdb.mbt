# f4ah6o/duckdb

MoonBit bindings for DuckDB on native and JavaScript targets.

> **Upgrading from 0.6.4?** See [MIGRATION.md](MIGRATION.md) for the
> 0.6.4 → 0.7.0 breaking changes (structured errors, 128-bit Decimal, typed
> Arrow vectors, the `quack` package move) with before/after examples.

Zero-FFI, ultra-lightweight, instant-start DuckDB-compatible SQL engine in Pure MoonBit (`@f12o/duckdb` for JS ESM / Wasm-GC, `f4ah6o/duckdb/engine` for MoonBit), alongside native (`libduckdb`), Node.js (`@duckdb/node-api`), and browser WASM (`@duckdb/duckdb-wasm`) bindings plus Quack remote protocol helpers (`f4ah6o/duckdb/quack`).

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
| Bundle (Raw / gzip / brotli) | 6.34 MB / 730.0 KB / 453.1 KB | 32.96 MB / 8.39 MB / 5.67 MB |
| TTFQ (cold start, median) | 37.92 ms | 277.79 ms |
| 10k rows GROUP BY | 2.84 ms | 0.49 ms |
| 10k rows ORDER BY LIMIT 10 | 5.26 ms | 1.06 ms |
| 100k rows GROUP BY | 11.55 ms | 0.89 ms |
| 100k rows ORDER BY LIMIT 10 | 59.27 ms | 3.24 ms |
| Edge / Sync API | Yes (no Worker, no Wasm loader) | Async Worker / Wasm init |
<!-- bench:vs-duckdb-wasm:end -->

The table is one recorded run (`benchmarks/vs_duckdb_wasm.json` names the machine and versions);
timings are machine-specific. SQL coverage is tracked separately in [CONFORMANCE.md](CONFORMANCE.md).

### When to use / When NOT to use

- **Use `@f12o/duckdb`** for Edge Workers (Cloudflare Workers / Deno Deploy), lightweight browser UI filtering, Vitest/unit tests, and in-memory SQL over arrays or CSV up to ~10k–100k rows where bundle size, cold-start latency, and synchronous ergonomics matter.
- **Use `@duckdb/duckdb-wasm`** (or native DuckDB) for multi-hundred-MB to multi-GB Parquet/Arrow files, SIMD-accelerated OLAP scans, HTTP range-request queries, or full DuckDB extension/SQL coverage.

## Targets

- **Native**: links against `libduckdb` via the DuckDB C API.
- **JavaScript**: compile with the MoonBit JS target and pick a backend at runtime:
  - `JsBackend::Node` uses `@duckdb/node-api`.
  - `JsBackend::Wasm` uses `@duckdb/duckdb-wasm` in the browser.
- **MoonBit wasm/wasm-gc targets are not supported** (they use stub implementations).

## Feature Support Matrix

The tables below are generated from the runtime `BackendCapabilities` table
(`src/duckdb_capabilities.mbt`) — the same data `conn.capabilities()` exposes
and capability-gated operations consult. Run `scripts/support_matrix.sh` after
changing capabilities; CI regenerates the section and fails on drift.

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

**Notes:**
- Decimal carries the full DuckDB 128-bit scaled integer as `lower : UInt64` and
  `upper : Int64` halves (two's complement). `decimal_from_hugeint` builds a
  `Decimal` from halves, `decimal_from_parts`/`decimal_to_parts` convert
  to/from whole+fractional parts (`decimal_to_parts` returns `BigInt` values so
  whole parts beyond 64 bits are preserved, with a signed fractional remainder
  so negative sub-unit values like `-0.50` round-trip), and
  `decimal_to_double` may lose precision above 2^53, matching DuckDB semantics.
- List/Struct/Map are represented as string arrays (VARCHAR-only) and rely on DuckDB casting.
- JS (WASM) uses direct duckdb-wasm prepared parameters only. Verified advanced prepared-statement bind support is limited to Decimal and Interval string parameters with an explicit SQL cast, for example `?::DECIMAL(10,2)` or `?::INTERVAL`.
- JS (WASM) Blob, List, Struct, and Map direct prepared parameters are explicitly unsupported: the browser smoke test fails for them against `@duckdb/duckdb-wasm` 1.33.1-dev18.0 through 1.33.1-dev128.0.
- Appender date/timestamp helpers are only implemented for native targets.

### Arrow Integration

Basic support is available on all targets:
- Arrow query result type
- Schema extraction
- Columnar access via canonical typed vectors (`ArrowResult::to_chunks` +
  `Vector` accessors)
- Supported types: BOOLEAN, INTEGER, VARCHAR, DOUBLE, BIGINT (plus wider
  `ColumnType` coverage through the typed vectors)

**Note:** Nested columns (List, Struct, Map) decode logically on every
backend — `Vector::value_at(row)` yields `Value::List`/`Struct`/`Map`,
and the typed accessors (`list_parts`/`struct_parts`/`map_parts`) work
because real `VectorData::List`/`Struct`/`Map` is produced. A tagged-JSON
`Any` cell fallback remains only for genuinely unsupported types
(UNION/BIT/TIME_TZ/BIGNUM).

## CI Coverage

[GitHub Actions](.github/workflows/ci.yml) exercises the full public support
matrix on every PR. DuckDB versions under test are pinned and printed in the
job logs so failures can be attributed to a backend/version combination.

| Backend | Command | Runner | DuckDB under test |
|---------|---------|--------|-------------------|
| Native | `moon check --target native` + `moon test --target native` | `macos-latest` (2.0.1 only), `ubuntu-latest` | libduckdb `1.5.6`, `2.0.1` |
| JS (Node) | `moon check --target js` + `moon test --target js` | `ubuntu-latest`, Node 24 | `@duckdb/node-api` `1.5.6-r.2` (minimum), `2.0.1-r.1` (pinned) |
| JS (WASM) | `pnpm test:wasm-browser` (Playwright Chromium) | `ubuntu-latest` | `@duckdb/duckdb-wasm` `1.33.1-dev18.0` (minimum), `1.33.1-dev115.0` (compatibility), `1.33.1-dev128.0` (pinned) |

### MoonBit toolchain

The MoonBit toolchain is pinned in [`.tool-versions`](.tool-versions) and CI
installs exactly that version, so a toolchain bump is a deliberate PR rather
than a surprise breakage. The current pin is `1.0.0-rc1+3c0520448`
(`moon 0.1.20261126`); `moon check` passes with no warnings on `native`, `js`,
`wasm`, and `wasm-gc`.

To upgrade, change the pin, then run `moon check --deny-warn` for each target,
`moon fmt`, `moon info`, and `moon test` for `native` and `js`.

### Updating DuckDB dependencies

All DuckDB versions — `libduckdb`, `@duckdb/node-api`, and
`@duckdb/duckdb-wasm` — are pinned and bumped deliberately; CI never tests
`latest`.

- **Verification path.** A version bump lands as a PR that updates the pin in
  `package.json` (JS) or `ci.yml` (native) *and* adds the new version to the
  CI matrix — the matrix install step is what actually exercises a version.
  The oldest matrix entry stays as the minimum supported version until
  intentionally dropped; the newest entry matches the `package.json` pin.
  The `duckdb-pins` CI job
  (`scripts/check_duckdb_pins.mjs`, runnable locally via
  `pnpm check:dep-pins`) enforces this: it fails when a `package.json` pin
  does not equal the newest matrix entry or when the Native row of the table
  above drifts from the `ci.yml` matrix, so neither half of a bump can land
  alone.
- **Automated bumps.** [Dependabot](.github/dependabot.yml) opens grouped
  weekly PRs for `@duckdb/*` npm packages and GitHub Actions. A Dependabot PR
  is merged only after the new version is added to the `ci.yml` matrix (the
  `duckdb-pins` job fails otherwise) and the full backend suite is green:
  `moon test --target js` + `pnpm test:wasm-browser` for JS bumps,
  `moon test --target native` for native bumps.
- **Advanced-type re-check.** The browser smoke check exercises direct
  prepared parameters for Decimal, Interval, Blob, List, Struct, and Map. If a
  bump flips any of them between supported and unsupported, update the
  `BackendCapabilities` table in `src/duckdb_capabilities.mbt`, regenerate the
  Advanced Types table with `scripts/support_matrix.sh`, and update the
  expected-unsupported set in `scripts/wasm_browser_smoke.mjs` in the same PR.
- A DuckDB 2.0 lane runs on both the native (`libduckdb` `2.0.1`) and Node
  (`@duckdb/node-api` `2.0.1-r.1`) backends. The native install step uses
  `scripts/install_libduckdb.sh <version> <prefix>`, which picks the release
  asset layout from the version: `libduckdb-<platform>.zip` before 2.0 and
  `duckdb-shared-libs-<platform>.tar.gz` from 2.0 on. The 2.0 archive also
  ships `duckdb_v2.h`, which the native shim uses to detect the 2.0 headers.
  The Browser WASM backend stays on 1.x until a stable 2.0 `@duckdb/duckdb-wasm`
  release is published on npm.

## DuckDB 2.0

The native backend is tested against libduckdb 1.5.6 and 2.0.1, and the Node
backend is tested against `@duckdb/node-api` 1.5.6-r.2 and 2.0.1-r.1. DuckDB 1.4
reached end of life on 2026-11-17 and is no longer supported in favor of the
1.5 and 2.0 LTS lines. 2.0 changed engine behavior that callers can observe:

- **Storage format.** Databases created by 2.0 use storage version 69 and
  cannot be opened by 1.x. To keep a file readable by older engines, set the
  compatibility version before opening it:

  ```mbt nocheck
  let config = Config::create()
  let _ = config.set("storage_compatibility_version", "v1.5.6")
  connect_with_config(on_ready=fn(result) { /* ... */ }, Some(config), path="app.db")
  ```

- **`TIMESTAMPTZ_NS`.** The new nanosecond timestamp-with-time-zone type is
  reported as `ColumnType::TimestampTzNs` (type id 42) and its cells carry
  DuckDB's text (`2024-06-03 12:34:56.123456789+00`), in materialized and
  streaming results alike. There is no typed accessor yet.
- **Streams and appenders.** An unfinished `ResultStream` keeps the connection
  busy: `Appender::flush` fails with `resource_in_use` until the stream is
  drained or closed. Drain streams before appending on the same connection.
- **Error classification.** 2.0 adds `data_corruption` and `resource_in_use`
  to `err.error_type()`.
- **Parser messages.** Syntax errors still classify as `parser`, but the text
  now includes a `LINE n:` line and a caret on additional lines.
- **Lambda syntax.** The single-arrow form (`x -> x + 1`) is disabled by
  default; use `lambda x: x + 1`. `SET lambda_syntax='ENABLE_SINGLE_ARROW'`
  restores it until DuckDB 2.1.
- **Integer division.** `//` and `%` by zero now raise an error instead of
  returning NULL.

## Installation

### Native Target

The native target links against `libduckdb` using the DuckDB C API.

#### Install libduckdb

The repository ships `scripts/install_libduckdb.sh <version> <prefix>`, which
downloads the matching release asset, installs every C header, and places the
shared library under `<prefix>/lib`. CI uses it for both supported versions.

**macOS (Homebrew):**
```bash
brew install duckdb
```

Homebrew may lag behind the latest release. To test a specific version, run
the script against the Homebrew prefix:

```bash
sudo scripts/install_libduckdb.sh 2.0.1 "$(brew --prefix)"
```

**Ubuntu/Debian:**
```bash
sudo scripts/install_libduckdb.sh 2.0.1 /usr/local
```

Manual equivalent for 2.0 and later (the archive name changed from the 1.x
`libduckdb-<platform>.zip`):

```bash
curl -fsSL -o /tmp/libduckdb.tar.gz \
  https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-shared-libs-linux-amd64.tar.gz
mkdir -p /tmp/libduckdb
tar -xzf /tmp/libduckdb.tar.gz -C /tmp/libduckdb
sudo cp /tmp/libduckdb/*.h /usr/local/include/
sudo cp /tmp/libduckdb/libduckdb.so /usr/local/lib/
sudo ldconfig
```

**From Source:**
```bash
git clone https://github.com/duckdb/duckdb.git
cd duckdb
mkdir build && cd build
cmake ..
make -j$(nproc)
sudo make install
sudo ldconfig
```

#### Linker Configuration

When compiling, you may need to specify the library path:

```bash
moon build --target-native -- -L/usr/local/lib -Wl,-rpath,/usr/local/lib -lduckdb
```

Or set `PKG_CONFIG_PATH` if libduckdb provides a pkg-config file. The default
`src/moon.pkg` includes common include/library search paths for both macOS and
Ubuntu:

- Include: `/opt/homebrew/include`, `/usr/local/include`, `/usr/include`
- Library: `/opt/homebrew/lib`, `/usr/local/lib`, `/usr/lib`

The linker still requires `-lduckdb`, so `libduckdb` must be installed on the
machine.

#### Troubleshooting Native Link Errors

If you hit errors like `Undefined symbols ... _duckdb_*`, check:

1. `duckdb.h` exists in one of the include paths above.
2. `libduckdb.dylib` (macOS) or `libduckdb.so` (Linux) exists in one of the
   library paths above.
3. `moon test --target native` runs in an environment where those paths are
   visible to the linker.

### JavaScript Targets

#### Node.js

The Node.js backend uses `@duckdb/node-api`. Install JavaScript dependencies
with pnpm:

```bash
pnpm install
```

#### Browser (WASM)

The browser backend uses `@duckdb/duckdb-wasm` and requires browser Worker
support. The package is installed by the same pnpm setup:

```bash
pnpm install
```

Run the browser smoke check to verify the local setup:

```bash
pnpm test:wasm-browser
```

If Chromium is not installed for Playwright yet, install it once:

```bash
pnpm test:wasm-browser:install
```

The smoke check serves the local `@duckdb/duckdb-wasm` bundle over HTTP, verifies
`Worker` support, and exercises direct duckdb-wasm prepared parameters for
Decimal, Blob, Interval, List, Struct, and Map. Decimal and Interval are
expected to pass; Blob, List, Struct, and Map are expected to remain unsupported.
Cross-origin isolation may be required for future pthread/SharedArrayBuffer
paths, but the current smoke check uses the MVP worker bundle.

##### SharedWorker

Serve `web/duckdb-shared-worker.js` at `/duckdb-shared-worker.js` on the page origin.
Pass the same bridge URL from each tab:

```mbt nocheck
connect(
  shared_worker_url=Some("/duckdb-shared-worker.js"),
  on_ready=fn(_result) { () },
)
```

The worker owns one engine. Each tab opens its own connection to the same tables.
This mode is browser-only and does not support the pthreads bundle. Closing a tab
closes only its port. Closing the last tab releases the in-memory engine. Leave
`shared_worker_url` unset to keep the dedicated worker.

### JavaScript Limitations

- **WASM Appender** - Not supported for WASM backend (use INSERT statements instead)
- **WASM Advanced Types** - Decimal and Interval prepared-statement binds are supported as direct string parameters with explicit SQL casts; Blob, List, Struct, and Map direct prepared parameters are unsupported
- **Node.js Advanced Types** - Decimal, Interval, Blob are supported for bind/append; List/Struct/Map are VARCHAR-only
- **JS Appender Date/Timestamp** - Not implemented (native only)

## Quack Remote Protocol

Quack helpers live in the `f4ah6o/duckdb/quack` package and are thin SQL
wrappers built on the generic extension primitives
(`Connection::install_extension` / `load_extension` / `attach` / `query`).
They use DuckDB's `quack` extension instead of implementing the low-level
`application/duckdb` wire format in MoonBit.

Quack was experimental in DuckDB 1.5.x and is distributed from DuckDB's
`core_nightly` extension repository there. DuckDB 2.0 ships a polished
protocol, but the helper functions (and the extension's SQL surface) can still
change between releases; the native suite only pins the generated SQL, so run
the calls against your target engine version before depending on them.

```mbt nocheck
connect(on_ready=fn(result) {
  match result {
    Ok(conn) => {
      @quack.install(conn, on_done=fn(_) { () })
      @quack.load(conn, on_done=fn(_) { () })
      @quack.serve(
        conn,
        "quack:localhost",
        token="super_secret",
        on_done=fn(started) {
          match started {
            Ok(info) => println("quack server: \{info.rows}")
            Err(err) => println("quack serve failed: \{err}")
          }
        },
      )
    }
    Err(err) => println("connect failed: \{err}")
  }
})
```

Client helpers cover scoped secrets, stateless remote queries, and attached
remote catalogs:

```mbt nocheck
@quack.create_secret(
  conn,
  "super_secret",
  scope="quack:localhost",
  on_done=fn(_) { () },
)

@quack.query(
  conn,
  "quack:localhost",
  "SELECT 42 AS answer",
  token="super_secret",
  on_done=fn(result) {
    match result {
      Ok(rows) => println("\{rows.rows}")
      Err(err) => println("quack query failed: \{err}")
    }
  },
)

@quack.attach(
  conn,
  "quack:localhost",
  "remote_db",
  token="super_secret",
  on_done=fn(_) { () },
)
```

For non-local endpoints, DuckDB's Quack client assumes HTTPS by default. Use
`disable_ssl=true` only when a remote endpoint is intentionally served over
plain HTTP, and prefer a TLS-terminating reverse proxy for exposed services.

## Usage

```mbt nocheck
connect(on_ready=fn (result) {
  match result {
    Ok(conn) => {
      conn.query(
        "select 1 as a, NULL as b, 'duck' as c",
        on_done=fn (query_result) {
          match query_result {
            Ok(result) => {
              println("columns: \{result.columns}")
              println("rows: \{result.rows}")
              println("nulls: \{result.nulls}")
            }
            Err(err) => println("query failed: \{err}")
          }
        },
      )
      conn.close(on_done=fn (closed) {
        match closed {
          Ok(_) => ()
          Err(err) => println("close failed: \{err}")
        }
      })
    }
    Err(err) => println("connect failed: \{err}")
  }
})
```

## Typed Results

`QueryResult` stores rows as strings plus a null mask. Use the typed helpers for
convenience, or convert to a `TypedQueryResult` for repeated access:

```mbt nocheck
conn.query("select 1 as a, 2.5 as b, NULL as c", on_done=fn (query_result) {
  match query_result {
    Ok(result) => {
      let value = result.get_int(0, 0) // Some(1)
      let typed = result.to_typed()
      let b0 = typed.get_double(0, 1)
      let c0 = typed.get_string(0, 2) // None
      println("\{value} \{b0} \{c0}")
    }
    Err(err) => println("query failed: \{err}")
  }
})
```

## Streaming Results

Use `query_stream` to process large datasets in chunks without materializing
the full result in MoonBit memory:

### Basic Streaming (Count Rows)

```mbt nocheck
connect(on_ready=fn (result) {
  match result {
    Ok(conn) => {
      conn.query_stream(
        "SELECT i FROM RANGE(1000000) tbl(i)",
        on_done=fn (stream_result) {
          match stream_result {
            Ok(stream) => {
              let mut total = 0
              let done = Ref::new(false)
              while !done.val {
                stream.next(on_done=fn (chunk_result) {
                  match chunk_result {
                    Ok(Some(chunk)) => total = total + chunk.row_count()
                    Ok(None) => done.val = true
                    Err(err) => {
                      done.val = true
                      println("stream failed: \{err}")
                    }
                  }
                })
              }
              stream.close(on_done=fn (_) { () })
              println("rows: \{total}")
            }
            Err(err) => println("stream failed: \{err}")
          }
        },
      )
    }
    Err(err) => println("connect failed: \{err}")
  }
})
```

### Aggregation Example

For more advanced use cases, you can aggregate data while streaming:

```mbt nocheck
// Aggregate state to track running totals
pub struct Aggregates {
  mut total_rows : Int
  mut sum_values : Int
  mut min_value : Int?
  mut max_value : Int?
}

let agg_ref = Ref::new({ total_rows: 0, sum_values: 0, min_value: None, max_value: None })
let done_ref = Ref::new(false)

conn.query_stream(
  "SELECT value FROM measurements",
  on_done=fn (stream_result) {
    match stream_result {
      Ok(stream) => {
        while !done_ref.val {
          stream.next(on_done=fn (chunk_result) {
            match chunk_result {
              Ok(Some(chunk)) => {
                // Process each row in the chunk
                for row = 0; row < chunk.row_count(); row = row + 1 {
                  match chunk.cell(row, 0) {
                    Some(v) => {
                      let value = parse_int(v)
                      agg_ref.val.total_rows = agg_ref.val.total_rows + 1
                      agg_ref.val.sum_values = agg_ref.val.sum_values + value
                      // Update min/max...
                    }
                    None => ()
                  }
                }
              }
              Ok(None) => done_ref.val = true
              Err(err) => { done_ref.val = true; println("error: \{err}") }
            }
          })
        }
        stream.close(on_done=fn (_) {
          println("Total: \{agg_ref.val.total_rows}")
          println("Sum: \{agg_ref.val.sum_values}")
        })
      }
      Err(err) => println("stream failed: \{err}")
    }
  },
)
```

### Streaming Limitations

- Streamed `DataChunk` values are strings plus a null mask, consistent with `QueryResult`.
- Always call `ResultStream::close` when finished to release resources.

## JS Backend Selection

Use `JsBackend::Auto` (default), `JsBackend::Node`, or `JsBackend::Wasm`:

```mbt nocheck
connect(
  on_ready=fn (result) { /* ... */ },
  backend=JsBackend::Wasm,
)
```

- `Auto` - Detects environment (Node.js uses Node, browser uses WASM)
- `Node` - Forces `@duckdb/node-api`
- `Wasm` - Forces `@duckdb/duckdb-wasm`

## Backend Capabilities

Every handle reports which backend it runs on and what that backend supports.
`conn.capabilities()` returns a `BackendCapabilities` struct (the same table
that generates the Feature Support Matrix above); `conn.backend()` reports the
resolved `Backend` (`Native`, `Node`, `Wasm`, or `Unsupported`).

```mbt nocheck
connect(on_ready=fn (result) {
  match result {
    Ok(conn) => {
      let caps = conn.capabilities()
      if caps.appender {
        // safe to call conn.create_appender(...)
      }
      match caps.require(BackendFeature::BlobBind) {
        Ok(_) => () // bind_blob is available
        Err(err) => println("gated: \{err.message()}")
      }
    }
    Err(err) => println("connect failed: \{err}")
  }
})
```

Operations that a backend cannot provide fail with the structured
`DuckDBError::Unsupported(feature~, backend~)` error, so callers can match on
`feature`/`backend` instead of parsing message text. Capability-gated checks
run before the FFI layer, so e.g. `create_appender` on a WASM connection
fails immediately with `Unsupported(feature="appender", backend="wasm")`.

## Configuration

Configuration is only available on native/JS targets (not wasm/wasm-gc).
Create a config, set options, then connect with it:

```mbt nocheck
let config = Config::create()
match config.set("memory_limit", "1GB") {
  Ok(_) => ()
  Err(err) => println("config set failed: \{err}")
}

connect_with_config(
  on_ready=fn (result) { /* ... */ },
  Some(config),
  path=":memory:",
)
```

## Error Handling

All `bind_*` methods and `Config::set` return `Result[Unit, DuckDBError]` on both native and JS targets:
- **Success**: Returns `Ok(())`
- **Failure**: Returns `Err(err)` where `err` is a structured `DuckDBError`
  variant (`Query`, `Prepare`, `Bind`, `Append`, `Unsupported`, `Closed`,
  `InvalidArgument`, `Backend`, `DuckDB`); `err.message()` returns the
  diagnostic text and `err.error_type()` the engine classification when one
  exists. See [MIGRATION.md](MIGRATION.md) for the 0.6.4 `Message` migration.

On JS targets, bind operations are synchronous and errors are properly propagated. Use pattern matching to handle errors:

```mbt nocheck
match stmt.bind_int(1, 42) {
  Ok(_) =>
    match stmt.bind_varchar(2, "hello") {
      Ok(_) => ()
      Err(e) => println("bind failed: \{e}")
    }
  Err(e) => println("bind failed: \{e}")
}
```

## Public API Guarantees

- **Ownership & lifetime.** `Connection`, `PreparedStatement`, `ResultStream`,
  `Appender`, and `ArrowResult` manage their underlying engine handles. Calling
  `close` is idempotent-safe in the sense that a second `close` or any operation
  after `close` fails cleanly with `DuckDBError::Closed(resource~)` rather than
  touching freed handles. Materialized results (`QueryResult`, `DataChunk`,
  `VectorChunk`, `Vector`) are fully owned in MoonBit memory after delivery.
  On DuckDB 2.0, an unfinished `ResultStream` keeps its connection busy: drain
  or close the stream before flushing an `Appender` on the same connection.
- **Error contract.** Failable operations report `Result[T, DuckDBError]` (and
  deliver `Result` to callbacks) instead of raising opaque exceptions. Callers
  can match on structured variants (`Query`, `Prepare`, `Bind`, `Append`,
  `Unsupported`, `Closed`, `InvalidArgument`, `Backend`, `DuckDB`), inspect
  `err.error_type()` for normalized engine error categories, and read the full
  diagnostic text via `err.message()`.
- **Capability contract.** `conn.backend()` and `conn.capabilities()` (plus the
  corresponding helpers on `PreparedStatement` and `Appender`) expose the
  runtime `BackendCapabilities` table. Capability-gated operations validate
  support before crossing the FFI boundary and return
  `DuckDBError::Unsupported(feature~, backend~, message~)` when unavailable.
- **Supported targets & versions.** Supported targets are Native (`libduckdb`),
  JS Node (`@duckdb/node-api`), and JS Browser WASM (`@duckdb/duckdb-wasm`).
  MoonBit `wasm` and `wasm-gc` targets compile only stub implementations that
  return `DuckDBError::Unsupported` (and `Config::create` aborts because a
  stub `Config` cannot be constructed). See [CI Coverage](#ci-coverage) above
  for the exact pinned engine versions tested in CI.
