-- Handoff: substring argument range
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB rejects a substring offset or length outside the 32-bit supported range; this engine silently answers 'abc'. Twenty upstream substring/substring_grapheme steps are judged wrong.
-- Upstream case: test/sql/function/string/test_substring.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 61-substring-argument-range.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 61-substring-argument-range.sql
-- expect: error
SELECT substring('abc', 9223372036854775807, -9223372036854775808);
