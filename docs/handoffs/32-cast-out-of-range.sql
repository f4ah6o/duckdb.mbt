-- Handoff: CAST enforces the destination range
-- Why it is a real gap: DuckDB raises Conversion Error when 200 does not fit in TINYINT; this engine stores it.
-- Upstream case: test/sql/overflow/test_overflow.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 32-cast-out-of-range.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 32-cast-out-of-range.sql
-- expect: error
SELECT CAST(200 AS TINYINT);
