-- Handoff: integer literal prefix
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB rejects a signed or underscore-split binary literal; this engine accepts it and answers -1.
-- Upstream case: test/sql/cast/test_string_binary_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 70-integer-literal-prefix.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 70-integer-literal-prefix.sql
-- expect: error
SELECT '-0b1'::INT;
