-- Handoff: NULL propagation in arithmetic
-- Why it is a real gap: Arithmetic with a NULL operand is NULL in DuckDB; this engine rejects the operands instead of propagating NULL.
-- Upstream case: test/sql/types/null/test_null.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 12-null-arithmetic.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 12-null-arithmetic.sql
SELECT 3 + NULL, NULL + NULL, 1 + (NULL + NULL);
