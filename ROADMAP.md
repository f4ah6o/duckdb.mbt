# Roadmap

## Current policy

**SQL feature expansion is paused.** Adding JOIN, subqueries, or file formats on top of a
row-oriented, fully-materialized, AST-executing engine would bake today's shortcuts into
every future feature. The next work hardens the execution engine and the verification that
guards it.

## Order of work

1. **CI stabilization** — Playwright mirror failures, required checks, dashboard and oracle
   provenance consistency.
2. **Oracle / comparator hardening** — exact HUGEINT and DECIMAL observation, multi-statement
   state comparison, chunk-size independence, fault injection.
3. **Typed columnar storage** — replace `Array[Array[Scalar]]` with typed columns.
4. **Binder and logical plan** — separate name resolution, type inference, and implicit casts
   from evaluation; introduce a plan between AST and execution.
5. **Pull-based chunk execution** — `next_chunk()` instead of materializing whole relations,
   so `LIMIT` stops early and intermediates stay bounded.
6. **Cross-target differential verification** — the existing harness, extended to every
   target and to optimized-vs-unoptimized once an optimizer exists.
7. **Benchmark baseline** — measurement starts now, not at P7.
8. **Experimental `Backend::Pure`** — integrated with the public API early, never a silent
   fallback.
9. **SQL feature expansion** — JOIN, subqueries, window functions.
10. **Parquet / Arrow / compression**.

The earlier P0–P7 phase table is in git history; this ordering supersedes it.

## Non-goals (deferred, not forbidden)

`.duckdb` file-format compatibility, C/C++ ABI compatibility, native extensions, WAL and
crash recovery, distributed execution, full MVCC, byte-exact `EXPLAIN` output, byte-exact
error messages.

## Compatibility policy

Compatibility is never inferred from one passing example. The denominator is the applicable
reference corpus, and `UNSUPPORTED` / `NOT_RUN` stay visible in the dashboard.

