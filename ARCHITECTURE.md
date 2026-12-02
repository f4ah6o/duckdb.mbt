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

This section is the honest map. Everything under "implemented" exists and is exercised by tests;
everything under "planned" does not exist, or exists only in part, and says so.

### Implemented and measured

| Layer | State |
|---|---|
| Types | `LogicalType` incl. `HugeInt` and `Decimal(width, scale)`, `Scalar`, validity bitmaps |
| Exact numerics | integer `SUM` returns HUGEINT in 128-bit arithmetic; DECIMAL literals typed as DuckDB types them; no path routes either through `Double` |
| Storage | relations hold typed contiguous columns (`Column`), not `Array[Array[Scalar]]` |
| Binding | `bind_expr` resolves names to indices and decides types before execution, for WHERE, projection, ORDER BY, GROUP BY keys and aggregate items |
| Plans | `LogicalPlan` is lowered by `compile_physical` to nodes named after their algorithm (`MergeSort`, `HashAggregate`); `execute_physical` is the only code that touches data |
| Execution | typed columnar predicate/arithmetic fast path (2.96x on `WHERE a % 3 = 0`); hash group table (5.0x); aggregates no longer box per row; stable merge sort (283x on the worst case) |
| Streaming | `Database::stream` + `next_chunk()` covers scan, filter, limit, offset, aggregate and sort. Blocking operators (sort, aggregate, offset) compute once through the bound plan path and emit in chunks; time to first chunk is measurable and bounded by vector size |
| Verification | 61-case corpus with strict types and names, per-statement outcomes, fault-injection tests for the comparator, one oracle version (2.0.1) on every lane, and DuckDB's own SQLLogicTest files with both ratios published |
| Reference path | `Database::execute_reference` walks the AST directly, so the plan path has a witness rather than only a green corpus |

### Planned, in the order they will be done

| Target | Why it is not done |
|---|---|
| Streaming blocking operators | ORDER BY and DISTINCT still refuse the pull-based path. GROUP BY is supported but consumes its input whole before emitting, so `LIMIT` saves output work, not input work. |
| Optimizer with an off-switch | the physical plan exists to be rewritten; nothing rewrites it, so optimized-vs-unoptimized verification is not yet meaningful |
| Boxing in casts and unary | `BCast` and `BUnary` still build a `Scalar` per row; predicates and aggregates do not |
| Implicit casts at bind time | the binder decides result types and inserts `BCast` only for an explicit `CAST`; a mixed-type comparison such as `double_col > 1` is coerced by the evaluator per row |
| SQLLogicTest coverage | ten files, half the steps `SKIP`; a sample, not coverage |


Not implemented at all, and refused explicitly rather than faked: JOIN, subqueries, window
functions, CTEs, DISTINCT, HAVING, `CAST` to HUGEINT/DECIMAL, Parquet/Arrow.
