-- Handoff: AND/OR coerce an integer operand to BOOLEAN
-- Why it is a real gap: DuckDB casts INTEGER to BOOLEAN in a logical operator (0 is false, anything else true),
-- so 1 AND 0 is false; this engine raises a binder error instead of answering.
-- Upstream case: test/sql/function/generic/case_condition.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 42-logical-operand-coercion.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 42-logical-operand-coercion.sql
SELECT 1 AND 0;
