-- Handoff: DECIMAL VARCHAR rendering keeps the declared scale
-- Why it is a real gap: DuckDB renders a DECIMAL(3,3) value below 1 as .100: every declared scale digit is
-- printed and there is no leading zero; this engine prints 0.100.
-- Upstream case: test/sql/types/decimal/test_decimal.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 41-decimal-text-scale.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 41-decimal-text-scale.sql
SELECT '0.1'::DECIMAL(3,3)::VARCHAR;
