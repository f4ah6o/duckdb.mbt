-- Handoff: round uhugeint
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB's round over UHUGEINT answers the value as DOUBLE (1.0); this engine answers NULL.
-- Upstream case: test/sql/types/uhugeint/test_uhugeint_functions.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 60-round-uhugeint.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 60-round-uhugeint.sql
SELECT round(1::UHUGEINT, 0)::VARCHAR;
