-- Handoff: boolean text cast
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB reads the accepted BOOLEAN spellings (t/true/yes/y and f/false/no/n, case-insensitively) and also casts DECIMAL and HUGEINT 1/0 to BOOLEAN; this engine accepts only true/false digits.
-- Upstream case: test/sql/cast/test_boolean_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 51-boolean-text-cast.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 51-boolean-text-cast.sql
SELECT CAST('yes' AS BOOLEAN), CAST('t' AS BOOLEAN), CAST('n' AS BOOLEAN);
