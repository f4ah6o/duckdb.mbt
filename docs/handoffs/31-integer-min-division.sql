-- Handoff: minimum / -1 overflow
-- Why it is a real gap: DuckDB raises Out of Range for the minimum integer divided by -1; this engine returns the positive value.
-- Upstream case: test/sql/function/operator/test_division_overflow.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 31-integer-min-division.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 31-integer-min-division.sql
-- expect: error
SELECT (-128)::TINYINT // (-1)::TINYINT;
