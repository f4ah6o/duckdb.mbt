-- Handoff: fractional limit
-- Status: fixed. LIMIT/OFFSET goes through the CAST rule rather than demanding an INTEGER, so a non-integer constant is rounded as DuckDB rounds it: `LIMIT 1.25` keeps one row and `LIMIT 2.5` keeps three, because 2.5 is a DECIMAL and DECIMAL-to-integer rounds half away from zero. A negative constant is DuckDB's binder error `LIMIT/OFFSET cannot be negative`.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB casts a constant LIMIT to BIGINT with rounding (1.25 -> 1 row, 1.75 -> 2 rows); this engine refuses with `LIMIT must be an integer`.
-- Upstream case: test/sql/order/test_limit.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 64-fractional-limit.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 64-fractional-limit.sql
SELECT a FROM (VALUES (11), (12)) t(a) LIMIT 1.25;
