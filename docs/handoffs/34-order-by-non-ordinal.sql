-- Handoff: ORDER BY rejects a non-integer literal
-- Why it is a real gap: DuckDB raises a Binder Error for ORDER BY NULL, true, or false because the literal has no effect; this engine accepts it.
-- Upstream case: test/sql/order/test_order_by_non_ordinal_literal.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 34-order-by-non-ordinal.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 34-order-by-non-ordinal.sql
-- expect: error
SELECT a FROM (VALUES (1), (2)) t(a) ORDER BY NULL;
