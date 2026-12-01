# 0011-binder-and-executor — Catalog, type inference, binder, logical plan, and vectorized operators

- **Phase:** P1
- **Dependencies:** 0010, 0004

## Objective

Execute the P1 grammar end to end over 2048-row chunks.

## Scope

In-memory catalog, DuckDB-compatible implicit casts for the subset, three-valued logic, Values/Scan/Project/Filter/Limit operators, Engine::execute and ResultSet.

## Non-goals

Optimizer, aggregates, ordering, persistence.

## Oracle behavior

native DuckDB 2.0.1

## Acceptance criteria

SELECT queries over VALUES and tables produce correct chunks; unsupported constructs return NotSupported rather than a wrong answer.

## Required tests

Unit tests plus differential corpus on all four targets.

## Target matrix

js, wasm-gc, wasm, native
