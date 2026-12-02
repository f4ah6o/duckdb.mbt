-- Handoff: abs(-0.0) is positive zero
-- Why it is a real gap: abs() of a negative zero is positive zero, and a FLOAT renders with a decimal point; this engine returns 0 for FLOAT and -0.0 for DOUBLE.
-- Upstream case: test/sql/function/numeric/abs.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 29-abs-negative-zero.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 29-abs-negative-zero.sql
SELECT abs('-0.0'::FLOAT), abs('-0.0'::DOUBLE);
