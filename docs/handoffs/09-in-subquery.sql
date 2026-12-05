-- Handoff: IN (subquery)
-- Why it is a real gap: IN over a subquery is refused; the scalar-subquery path does not cover it.
-- Upstream case: test/sql/setops/union_order_by_expression.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 09-in-subquery.expected (tab-separated, one row per line).
-- Run: duckdb -list < 09-in-subquery.sql
SELECT s, s IN (SELECT s FROM (VALUES ('b')) t2(s)) AS present FROM (VALUES ('a'),('b')) t1(s) ORDER BY s;
