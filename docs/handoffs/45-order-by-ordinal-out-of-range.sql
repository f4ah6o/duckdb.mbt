-- Handoff: ORDER BY ordinal is resolved against the select list
-- Why it is a real gap: DuckDB raises a binder error for ORDER BY 2 when the select list has one column; this
-- engine resolves the ordinal against the FROM columns and silently orders by b.
-- Upstream case: test/sql/order/test_order_by_exceptions.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 45-order-by-ordinal-out-of-range.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 45-order-by-ordinal-out-of-range.sql
-- expect: error
SELECT a FROM (VALUES (11, 22), (12, 21), (13, 22)) t(a, b) ORDER BY 2;
