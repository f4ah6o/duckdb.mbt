-- Handoff: DECIMAL cast enforces precision
-- Why it is a real gap: DuckDB raises Conversion Error when 1000 does not fit in DECIMAL(3,0); this engine keeps it.
-- Upstream case: test/sql/types/decimal/decimal_try_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 33-decimal-out-of-range.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 33-decimal-out-of-range.sql
-- expect: error
SELECT CAST(1000 AS DECIMAL(3,0));
