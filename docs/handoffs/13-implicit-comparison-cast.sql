-- Handoff: implicit coercion in comparison
-- Why it is a real gap: DuckDB casts a string to the numeric side of a comparison, and a DATE to a VARCHAR comparison; this engine refuses both.
-- Upstream case: test/sql/function/operator/test_comparison.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 13-implicit-comparison-cast.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 13-implicit-comparison-cast.sql
SELECT '1000' > 20, DATE '2021-01-01' = '2021-01-01';
