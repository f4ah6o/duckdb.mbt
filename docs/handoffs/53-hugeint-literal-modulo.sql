-- Handoff: hugeint literal modulo
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB evaluates this modulo as DOUBLE and answers -0.0 (typeof is DOUBLE); this engine raises `value ... is out of range for the destination type HUGEINT` instead of answering.
-- Upstream case: test/sql/types/hugeint/test_hugeint_arithmetic.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 53-hugeint-literal-modulo.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 53-hugeint-literal-modulo.sql
SELECT -170141183460469231731687303715884105728 % 170141183460469231731687303715884105728;
