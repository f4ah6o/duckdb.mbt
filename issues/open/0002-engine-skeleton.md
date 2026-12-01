# 0002-engine-skeleton — Engine package skeleton: logical types, validity bitmap, columns, chunks

- **Phase:** P0
- **Dependencies:** 0001

## Objective

Create f4ah6o/duckdb/engine with a canonical typed columnar model and tests that execute on all four targets.

## Scope

LogicalType, ValidityBitmap over FixedArray[UInt64], Scalar, Column/ColumnKind, Chunk, EngineConfig(vector_size).

## Non-goals

Selection vectors, dictionary vectors, spill, SQL.

## Oracle behavior

n/a

## Acceptance criteria

moon test -p f4ah6o/duckdb/engine passes on js, wasm-gc, wasm, and native; the package imports nothing from f4ah6o/duckdb.

## Required tests

Bitmap boundary cases (0,1,63,64,65,2048), NULL vs '' vs 0 distinctness, slice copies not aliases.

## Target matrix

js, wasm-gc, wasm, native (ungated)
