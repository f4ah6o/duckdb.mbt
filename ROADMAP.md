# Roadmap

Each phase ends in executable functionality and regression evidence. A phase is not done
because documents exist.

| Phase | Deliverable | Gate |
|---|---|---|
| Phase 0 | Audit, baseline, architecture, backlog | Baseline commands recorded verbatim |
| P0 | Shared contracts, engine package, oracle adapter, comparator, cross-target runner, minimal browser bundle | One case executes on the oracle and every target; an injected mismatch is detected |
| P1 | Lexer, parser, catalog, types, NULL semantics, CREATE/INSERT/SELECT/VALUES, WHERE, LIMIT/OFFSET | Supported queries match native DuckDB on all four targets; Pure JS runs in a browser |
| P2 | Typed vectors, columnar tables, chunk execution, ORDER BY, GROUP BY, HAVING, DISTINCT, aggregates, joins, set ops, first optimizer | Chunk-size independence; optimized == unoptimized; TPC-H subset matches |
| P3 | DECIMAL/HUGEINT, temporal, intervals, VARCHAR semantics, LIST/STRUCT/MAP, function catalog, CASE, CTE, subqueries, window functions, prepared statements | Per-feature differential evidence; unsupported stays visible |
| P4 | CSV, JSON, Arrow, Parquet, compression | Independent conformance and fuzzing per format; read before write |
| P5 | `Backend::Pure` behind the existing public API | Capabilities reflect reality; frozen API preserved; Pure is not the default |
| P6 | Browser-first: worker, cancellation, OPFS, streaming, memory budgeting | Works offline, no `.wasm`, no cross-origin isolation required |
| P7 | Measured performance | Reproducible benchmarks against DuckDB-Wasm; no claim without data |

## Non-goals (deferred, not forbidden)

`.duckdb` file-format compatibility, C/C++ ABI compatibility, native extensions, WAL and
crash recovery, distributed execution, full MVCC, byte-exact `EXPLAIN` output, and
byte-exact error messages.

## Compatibility policy

Compatibility is never inferred from one passing example. The denominator is the
applicable reference corpus, and `UNSUPPORTED` / `NOT_RUN` stay visible in the dashboard.
