-- Handoff: SELECT DISTINCT
-- Why it is a real gap: SELECT DISTINCT is parsed and then refused; COUNT(DISTINCT ...) is implemented.
-- Upstream case: test/sql/function/operator/test_arithmetic_sqllogic.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 03-select-distinct.expected (tab-separated, one row per line).
-- Run: duckdb -list < 03-select-distinct.sql
SELECT DISTINCT x % 2 FROM (VALUES (1),(1),(2),(3),(3)) t(x) ORDER BY 1;
