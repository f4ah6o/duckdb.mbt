-- Handoff: DECIMAL addition widens the result type
-- Status: fixed. DECIMAL arithmetic now decides its result type with DuckDB's width/scale rule
--         (addition widens p by one), so typeof reports DECIMAL(5,0) and DECIMAL(19,0).
-- Why it is a real gap: Adding two DECIMAL(p,s) values widens p by one; this engine keeps the operand width.
-- Upstream case: test/sql/types/decimal/decimal_promotion.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 25-decimal-promotion.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 25-decimal-promotion.sql
SELECT typeof(1::DECIMAL(4,0) + 1::DECIMAL(4,0)), typeof(1::DECIMAL(18,0) + 1::DECIMAL(18,0));
