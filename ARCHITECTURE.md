# Architecture

## Dependency direction

```
        src/  (f4ah6o/duckdb — public API, frozen)
          |                 ^
          |                 | (adapter, P5 only)
          v                 |
   Native / Node / Wasm   engine/  (Pure MoonBit: no FFI, no duckdb import)
   adapters                  |
                             +--> moonbitlang/core only

   differential/        --> engine/            (comparator, corpus, snapshots)
   differential_oracle/ --> engine/ + differential/ + src/   (native-only oracle)
```

Rules:

1. `engine/` imports nothing from this module. It is independently buildable with
   `moon test -p f4ah6o/duckdb/engine` and never links libduckdb.
2. `src/` may import `engine/` only at the P5 adapter boundary.
3. `differential/` imports the engine only, so it builds and tests with no libduckdb.
   `differential_oracle/` may import both; it is the only place that reaches DuckDB, and it
   is native-gated. Neither is a runtime dependency of the shipped API.
4. No cycles. Target-specific code lives only in `src/` (native C stub, JS closures),
   never in `engine/`.

## Layering

```
SQL text
  | lexer.mbt        tokens carrying source positions
  v
  | parser.mbt       recursive descent -> ast.mbt
  v
  | binder.mbt       catalog.mbt + types.mbt -> typed expressions
  v
  | plan.mbt         logical plan (Values / Scan / Project / Filter / Limit)
  v
  | executor.mbt     physical operators, pull-based, 2048-row chunks
  v
  | chunk.mbt        canonical typed columnar data
  v
ResultSet
```

Syntax, binding, planning, and execution are separate modules with separate tests. The
execution layer consumes a plan, never SQL, so a future DataFrame or relational-expression
API can drive it directly without generating SQL strings.

## Data model

`engine/` owns its representation; the public `Vector` / `Value` model is frozen and is
mapped by a thin adapter at P5.

- `LogicalType` — Boolean, TinyInt, SmallInt, Integer, BigInt, Float, Double, Varchar,
  Blob, Date, Timestamp, Null, Unknown.
- `ValidityBitmap` — one bit per row over `FixedArray[UInt64]`. A cleared bit means SQL
  NULL. NULL is never conflated with `''`, `0`, or `NaN`.
- `Column` — `logical_type` + `kind : ColumnKind` + validity. `ColumnKind::Flat` is
  implemented now; `Constant` and `Dictionary` are added in P2 without changing operator
  signatures.
- `Chunk` — column types, columns, and `row_count`. Default vector size is 2048 (DuckDB's
  convention), configurable through `EngineConfig`.

Boxed per-row values are never used on execution hot paths. `Scalar` exists for literals,
comparison output, and the observation/reporting boundary.

## Execution

Operators are pull-based: `next_chunk() -> Chunk?`. They compose into a pipeline and stop
at the first chunk boundary, so `LIMIT` never materializes more than it needs. Operators
hold no FFI state and are deterministic for a fixed input.

## Host boundary

Nothing in `engine/` performs I/O or target dispatch. Browser, Node, OPFS, and file I/O
concerns stay outside the engine and enter through explicit host adapters in later phases.

## Verification boundary

The comparator and the oracle adapter are not part of the engine. Native DuckDB is the
semantic oracle, pinned by `manifests/oracle.json`; committed snapshots let js, wasm-gc,
and wasm verify the same observations without a DuckDB runtime.
## Implemented vs planned

Everything under "implemented" exists and is exercised by tests. Everything under
"planned" does not exist yet; most of it currently returns a structured `NotSupported`.

### Implemented today

| Layer | What exists |
|---|---|
| Types | `LogicalType`, `Scalar`, `ValidityBitmap` (bitmap over `FixedArray[UInt64]`) |
| Storage | `Column`/`Chunk` types, but **relations are still row-oriented** `Array[Array[Scalar]]` |
| Syntax | lexer, AST, recursive-descent parser: `WHERE`, `GROUP BY`, `ORDER BY`, `LIMIT`, `BETWEEN`, `IN`, `CAST` |
| Binding | name resolution and type inference live inside the evaluator, not in a separate pass |
| Execution | direct AST evaluation; whole relation materialized; insertion-sort `ORDER BY` |
| Aggregation | grouping by canonical key, `COUNT/SUM/MIN/MAX/AVG` |
| Verification | typed comparator, native oracle, recorded snapshots, 53-case corpus, generated dashboard |

### Planned, in the order they will be done

| Target | Why it blocks further feature work |
|---|---|
| Typed columnar storage | row-oriented storage boxes every cell and defeats vectorization |
| Pull-based chunk execution | everything is materialized, so `LIMIT` cannot stop early |
| Independent binder | binding is entangled with evaluation, so no plan can be built or optimized |
| Logical/physical plan split | the AST is executed directly, leaving nothing to optimize or explain |
| O(n log n) sort | `ORDER BY` is insertion sort |
| Optimizer with an off-switch | none exists, so optimized-vs-unoptimized verification is not yet meaningful |

SQL feature expansion (JOIN, subqueries, window functions, Parquet/Arrow) is paused until the
rows above are done. See `ROADMAP.md`.

