-- Handoff: VARCHAR comparison is lexicographic
-- Why it is a real gap: DuckDB compares two VARCHAR values lexicographically, so '1000' > '20' is false; this engine compares them numerically.
-- Upstream case: test/sql/function/operator/test_comparison.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 14-string-comparison.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 14-string-comparison.sql
SELECT '1000' > '20';
