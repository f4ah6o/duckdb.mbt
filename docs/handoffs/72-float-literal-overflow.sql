-- Handoff: float literal overflow
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB parses a decimal literal too large for DOUBLE as infinity; this engine refuses with `could not parse numeric literal` (and the same for '1e1000'::DOUBLE).
-- Upstream case: test/sql/overflow/test_numeric_overflow.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 72-float-literal-overflow.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 72-float-literal-overflow.sql
SELECT 1e1000;
