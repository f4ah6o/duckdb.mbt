# 0004-oracle-recorder — Native DuckDB oracle adapter and recorded snapshots

- **Phase:** P0
- **Dependencies:** 0003

## Objective

Pin native DuckDB as the semantic oracle and record typed observations that all targets can verify against.

## Scope

native-gated oracle file using the existing binding; src/cmd/record_oracle; tests/differential/cases.json; recorded/duckdb-2.0.1.json; manifests/oracle.json.

## Non-goals

Automatic re-recording during test runs; 1.5.6 lane recording.

## Oracle behavior

native DuckDB 2.0.1 (1.5.6 supported lane)

## Acceptance criteria

The same case produces byte-identical canonical JSON across two runs, and the snapshot test passes on all four targets.

## Required tests

snapshot_test.mbt (all targets), oracle parity test (native).

## Target matrix

js, wasm-gc, wasm, native
