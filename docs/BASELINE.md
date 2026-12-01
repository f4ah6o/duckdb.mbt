# Baseline — Phase 0 audit

This file records the state of the repository *before* the Pure engine work began.
Every number below was produced by running the command shown on the machine and date
recorded. It is not a summary of intent.

## Identity

| Field | Value |
|---|---|
| Repository | https://github.com/f4ah6o/duckdb.mbt |
| HEAD | `fd9702a` (Merge pull request #107 from `feat/duckdb-2.0-js`) |
| Branch | `main`, clean working tree |
| Latest tag | `v0.9.1` |
| CI on `main` | **green** (run 46239997952, push 2026-11-29) |
| Audit date | 2026-12-01 |

## Toolchain

```
moon   0.1.20261126 (ccd306a 2026-11-26)
moonc  v1.0.0-rc1+3c0520448 (2026-11-26)
node   v26.14.0
duckdb CLI v2.0.0 (Cyanoptera)
libduckdb v2.0.0 (Homebrew, /opt/homebrew)
actrun not installed
```

## Measured gates

| Command | Result |
|---|---|
| `moon check --deny-warn --target js` | PASS |
| `moon check --deny-warn --target wasm-gc` | PASS |
| `moon check --deny-warn --target wasm` | PASS |
| `moon check --deny-warn --target native` | PASS |
| `moon test --target js` | **104 / 104 PASS** |
| `moon test --target native` | **169 / 173 PASS, 4 FAIL** |
| `moon test --target wasm-gc` | **0 tests** (`no test entry found`) |
| `moon test --target wasm` | **0 tests** (`no test entry found`) |
| `pnpm test:wasm-browser` | NOT RUN (no `node_modules`) |

### The four native failures: investigated and resolved

```
duckdb_duckdb2_wbtest.mbt:47  native build and engine major version agree
duckdb_duckdb2_wbtest.mbt:80  duckdb 2.0: TIMESTAMPTZ_NS renders engine text
duckdb_duckdb2_wbtest.mbt:134 duckdb 2.0: TIMESTAMPTZ_NS streams
duckdb_duckdb2_wbtest.mbt:184 duckdb 2.0: appender flush needs a drained stream
```

Homebrew's libduckdb installs `duckdb.h` but **not** `duckdb_v2.h`. `src/duckdb_native.c`
probes 2.0 support with `__has_include("duckdb_v2.h")`, so the shim compiled in 1.x mode while
linking a 2.x library. The first failure asserts that mismatch explicitly; the other three
cascade from it.

**Not an explanation -- verified.** With the official 2.0.1 headers on `CPATH` and a clean
rebuild (the C object is cached, so a stale one silently reproduces the mismatch):

```
moon test --target native          313/317   (before)
scripts/test_native_matched.sh src 260/260   (after)
moon test --target native          317/317   (after, with headers)
```

`scripts/test_native_matched.sh` fetches the pinned headers into `~/.cache/duckdb-mb/<version>`,
runs `moon clean`, and executes the suite with `CPATH`/`LIBRARY_PATH`/`DYLD_LIBRARY_PATH` set.
Anyone can reproduce the 317/317 claim with one command, which is the point: a recorded
explanation that nobody re-tests is indistinguishable from an excuse.

CI was always green because `scripts/install_libduckdb.sh` installs the release tarball headers;
the mismatch only ever existed on a developer machine with distro-packaged DuckDB.


## Defect: target gating disables eleven files on every target

`options.targets` in MoonBit is a condition tree. `[ "and", "native", "wasm-gc" ]`
requires a build to be *both* targets at once, which never happens. Verified in a scratch
module: a file gated that way is excluded under `--target js`, `native`, `wasm-gc`,
`wasm`, **and** `--target all`; only `or`-gated and ungated files ran.

Consequences in this repository:

| File | LOC | `pub` items | State today |
|---|---|---|---|
| `src/duckdb_connection_state_machine.mbt` | 599 | 6 | never compiled |
| `src/duckdb_appender_state_machine.mbt` | 933 | 5 | never compiled |
| `src/duckdb_pbt_test.mbt` | 1970 | 0 | never compiled |
| `src/duckdb_{blob,collection,decimal,interval}_pbt_test.mbt` | n/a | 0 | never compiled |
| `src/pbt/generators.mbt` | n/a | 38 | never compiled |
| `src/pbt/properties.mbt` | n/a | 13 | never compiled |
| `src/pbt/shrinkers.mbt` | n/a | 10 | never compiled |
| `src/pbt/stateful.mbt` | n/a | 23 | never compiled |

This is also why `--target wasm-gc` and `--target wasm` report zero tests: every test file
is gated to `native`, `js`, or an unsatisfiable `and`.

Repairing the gating is an **additive** public-API change (those files export 95 `pub`
items in total), so it is tracked separately as issue 0009 rather than being smuggled
into unrelated PRs.

## Existing verification assets

- `scripts/generate_duckdb_fixtures.js` generates `src/duckdb_fixture_cases_wbtest.mbt`,
  a table of `{name, sql, columns, rows, nulls}` replayed against native and JS. Useful
  precedent, but string-only, untyped, and unable to compare the Pure engine.
- `src/pbt_generated_test.mbt` (native only) and `src/duckdb.pbt.md` (Aletheia output).
- `scripts/support_matrix.sh` regenerates the README support matrix from
  `BackendCapabilities`, and CI fails on drift. The conformance dashboard follows the
  same pattern.

## Ecosystem survey

The MoonBit registry was searched before designing anything, to avoid duplicating mature
code:

| Need | Candidate | Decision |
|---|---|---|
| Zstandard | `gaato/zstd@0.6.1` | reuse (P4) |
| Snappy | `gaato/snappy@0.1.1` | reuse (P4) |
| DEFLATE | `Milky2018/moon_yazi@0.1.4` | reuse (P4) |
| Arrow IPC | `shunge/arrow@0.2.3` | evaluate (P4) |
| Parquet | `mizchi/parquet@0.2.2`, `sgy1023-crt/parquet@0.3.0` | evaluate (P4) |
| Whole SQL engine | `superbigcup325/moonlake@0.6.4` | **not adopted** |

`moonlake` is the closest existing artifact, but it targets a generic SQL dialect rather
than DuckDB-observable semantics and brings its own value/vector/plan model. Adopting it
would not deliver the mission's deliverable (DuckDB compatibility proven against a pinned
oracle) and would conflict with the frozen public `Vector` contract. Recorded here so the
decision is auditable rather than implicit.

## Dependencies and target-specific code

`pub type Connection` / `PreparedStatement` / `Appender` / `ResultStream` are declared once
in `src/duckdb.mbt` and given per-target representations:

- `src/duckdb_native.mbt` — opaque C handles (`#external`), `extern "C"` into
  `src/duckdb_native.c` (4199 LOC).
- `src/duckdb_js.mbt` — JS objects via `extern "js"` closures.
- `src/duckdb_unsupported.mbt` — stubs returning structured `Unsupported` errors.

Any Pure backend must therefore be introduced through a representation change in a later
phase (P5); the engine itself must not depend on these files. Dependency direction is
enforced in `ARCHITECTURE.md`.