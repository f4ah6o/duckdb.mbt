# 0006-ci-cross-target — CI: wasm-gc and wasm test jobs plus an engine isolation job

- **Phase:** P0
- **Dependencies:** 0002, 0005

## Objective

Ensure cross-target verification is actually executed in CI, not only locally.

## Scope

ci.yml targets job (check --deny-warn + test for wasm-gc and wasm) and engine-isolation job on a runner without libduckdb.

## Non-goals

Changing the existing native or js matrices.

## Oracle behavior

n/a

## Acceptance criteria

CI reports non-zero test counts for wasm-gc and wasm; the isolation job proves the engine builds without libduckdb.

## Required tests

The workflow itself.

## Target matrix

wasm-gc, wasm, js, native

## Status: done

The `targets` job runs wasm-gc and wasm and fails when a target executes zero tests.
The `engine-isolation` job runs on a runner without libduckdb and asserts its absence,
checks and tests src/engine there, runs the js differential snapshots, and enforces the
bundle gate. Workflow YAML validated; 7 jobs.
