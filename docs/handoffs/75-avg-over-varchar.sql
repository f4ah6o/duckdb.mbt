-- Handoff: avg over varchar
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB raises a binder error for AVG over VARCHAR (and over BOOLEAN: `No function matches ... avg(BOOLEAN)`); this engine answers NULL / 1.0, so the aggregate-typing steps are judged wrong.
-- Upstream case: test/sql/aggregate/aggregates/test_aggregate_types_scalar.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 75-avg-over-varchar.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 75-avg-over-varchar.sql
-- expect: error
SELECT AVG('hello');
