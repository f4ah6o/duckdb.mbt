-- Handoff: CAST to DECIMAL rounds the excess scale, then range-checks
-- Why it is a real gap: 9.49 cast to DECIMAL(1,0) rounds to 9 in DuckDB (9.5 raises, because 10 does not fit);
-- this engine refuses 9.49 outright with 'cannot cast DECIMAL(1,0) without dropping
-- digits'. DuckDB rounds before it checks the range; this engine checks first.
-- Upstream case: test/sql/types/decimal/decimal_exception.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 43-decimal-cast-rounding.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 43-decimal-cast-rounding.sql
SELECT CAST(9.49 AS DECIMAL(1,0));
