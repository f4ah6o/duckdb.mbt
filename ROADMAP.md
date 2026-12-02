# Roadmap

## Current policy

**Large SQL feature expansion is paused** — JOIN, window functions, subqueries, Parquet. The
engine is being rebuilt underneath the verification harness first, and every claim below is
either backed by a test or marked as not done.

## Where the correction plan stands

| # | Item | State | Evidence |
|---|---|---|---|
| 1 | Strict type and column-name comparison | **done** | recordings carry `DESCRIBE` schema; `compare_types`/`compare_names` default to true; an observer that reports no types yields `UNSUPPORTED` rather than a pass |
| 2 | Exact HUGEINT and DECIMAL | **done** | `BigInt`-backed `HugeInt`/`Decimal`; integer `SUM` returns HUGEINT; decimal literals typed as DuckDB types them; no path routes either through `Double` |
| 3 | Per-statement differential verification | **done** | setup outcomes recorded and compared; a differing class names the statement |
| 4 | Comparator self-verification | **done** | ten injected faults, each asserted to fail; one control asserted to pass |
| 5 | Unified oracle version | **done** | recordings and the live lane are both DuckDB 2.0.1; the 1.5.6 lane classifies differences per case |
| 12 | Benchmark baseline | **done** | `benchmarks/baseline.json`, `BENCHMARKS.md` |
| 6 | Typed columnar storage | **in progress** | GO for the full migration (owner decision): removes the one-`Scalar`-per-cell representation for memory, native typed operations, explicit validity, vectorisation and reduced debt. Accepted as one coherent change with a temporary reference implementation allowed for differential verification only; no second authoritative representation, no permanent shim |
| 7 | Independent binder | **done** | `bind_expr` resolves names and result types, and coerces mixed-type operands to one type before execution (#154). Verified by asserting operand types after binding rather than result values, because per-row coercion is not visible in a value |
| 8 | Logical and physical plans | **done** | `LogicalPlan` lowered by `compile_physical`; the AST path survives as `execute_reference`; `optimize_physical` rewrites with an off-switch, and a test runs seven query shapes optimized and unoptimized requiring identical rows. Its only rule is subsumed by the table-backed scan, so the equivalence test currently compares plans that differ less than it implies |
| 9 | Pull-based vectorised execution | **done** | `Database::stream` + `next_chunk()` covers scan, filter, limit, offset, aggregate and sort; `LIMIT` stops the scan (5.7 us at 100 000 rows against 3 ms for a full pass); `peak_cells()` makes intermediate memory measurable. Blocking operators still materialise their input, which is inherent to hash aggregation and sorting -- the memory is measured, not bounded by spilling |
| 10 | O(n log n) sort | **done** | stable merge sort; 283x on the previous worst case |
| 11 | SQLLogicTest ingestion | **done** | Infrastructure, not broad compatibility: upstream DuckDB files ingested, supported cases executed, unsupported cases and their reasons preserved, both rates published separately, and the unsupported set drives the implementation backlog. Zero fully compatible upstream files in four searched directories is a compatibility finding, not an infrastructure failure. Broad coverage resumes after the architectural work |
| 13 | CI stabilization | **done** | the four native failures were investigated and proved a header mismatch; browser lanes promoted to required; the macOS gap is declared |
| 14 | Documentation and implementation alignment | **in progress** | dashboards, benchmark tables and the unsupported list are generated; this file and `ARCHITECTURE.md` are maintained by hand and drift |

**Not started:** the optimizer and its off-switch, streaming for blocking operators, the Pure
Backend, and any large SQL feature.

## Development policy (owner decision)

The correction plan is a means to a sound architecture, not an immutable specification. When an
acceptance criterion becomes circular, it is redefined around the underlying engineering objective
and the decision is recorded.

Five independent dimensions, which must never become circular release gates:

| Dimension | State |
|---|---|
| Infrastructure completeness | ingestion, verification harness, CI gates |
| Feature completeness | SQL constructs and functions |
| Semantic compatibility | agreement with DuckDB on what is implemented |
| Architectural readiness | representation, plan, execution model |
| Performance maturity | measured throughput and memory |

Architectural investments are preferred even when immediate benchmarks show no improvement.
Reversible engineering decisions are made autonomously and their trade-offs documented; only
irreversible decisions, major scope changes, or unresolved correctness risks are escalated.

## Order of remaining work

1. **Streaming blocking operators** — ORDER BY and GROUP BY are why the pull-based path refuses
   most queries. Until they stream, "pull-based execution" is a narrow claim.
2. **Optimizer with an off-switch** — the physical plan exists to be rewritten; nothing rewrites
   it. The off-switch is what makes optimized-vs-unoptimized verification possible.
3. **Finish removing boxing** — casts and unary operators still build a `Scalar` per row.
4. **Widen SQLLogicTest ingestion** — ten files is a sample, not coverage, and `SKIP` is half the
   corpus.
5. **Pure Backend integration**, then SQL feature expansion.

## Non-goals (deferred, not forbidden)

`.duckdb` file-format compatibility, C/C++ ABI compatibility, native extensions, WAL and crash
recovery, distributed execution, full MVCC, byte-exact `EXPLAIN` output, byte-exact error
messages.

## Compatibility policy

Two numbers are published, never one: the hand-written corpus (a denominator this project chose)
and DuckDB's own SQLLogicTest files (one it did not). `UNSUPPORTED`, `SKIP` and `NOT_RUN` stay
visible in the dashboard; a step nobody ran is not evidence in either direction.

Compatibility is never inferred from one passing example, and no number is restated by hand where
it can be generated.
