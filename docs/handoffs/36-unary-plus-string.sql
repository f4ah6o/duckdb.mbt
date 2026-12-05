-- Handoff: unary plus has no VARCHAR overload
-- Why it is a real gap: DuckDB has no + for VARCHAR and raises a Binder Error; this engine returns the string.
-- Upstream case: test/sql/function/numeric/test_unary.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 36-unary-plus-string.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 36-unary-plus-string.sql
-- expect: error
SELECT +'hello';
