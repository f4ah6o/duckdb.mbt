-- Handoff: fractional limit
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB casts a constant LIMIT to BIGINT with rounding (1.25 -> 1 row, 1.75 -> 2 rows); this engine refuses with `LIMIT must be an integer`.
-- Upstream case: test/sql/order/test_limit.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 64-fractional-limit.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 64-fractional-limit.sql
SELECT a FROM (VALUES (11), (12)) t(a) LIMIT 1.25;
