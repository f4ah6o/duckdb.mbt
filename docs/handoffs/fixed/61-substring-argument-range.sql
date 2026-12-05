-- Handoff: substring argument range
-- Status: fixed. substring checks its offset and its length against DuckDB's supported range, [-4294967296, 4294967295], before reading the string, and names which argument it rejected. Measured on 2.0.1: `substring('abc', 4294967296)` is an Out of Range Error while `substring('abc', 4294967295)` is the empty string, and INT64_MIN as a LENGTH is an error rather than the whole string.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB rejects a substring offset or length outside the 32-bit supported range; this engine silently answers 'abc'. Twenty upstream substring/substring_grapheme steps are judged wrong.
-- Upstream case: test/sql/function/string/test_substring.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 61-substring-argument-range.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 61-substring-argument-range.sql
-- expect: error
SELECT substring('abc', 9223372036854775807, -9223372036854775808);
