-- Handoff: COALESCE short-circuits
-- Why it is a real gap: COALESCE stops at its first non-NULL argument and must not evaluate the rest; this engine evaluates and fails on 'hello'::INT.
-- Upstream case: test/sql/projection/coalesce_error.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 28-coalesce-short-circuit.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 28-coalesce-short-circuit.sql
SELECT COALESCE(1, 'hello'::INT);
