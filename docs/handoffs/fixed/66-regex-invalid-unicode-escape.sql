-- Handoff: regex invalid unicode escape
-- Status: fixed. A `\x{...}` escape is range-checked as its digits ACCUMULATE. The check used to run on the final value, and eight hexadecimal digits overflow Int32, so `\x{FFFFFFFF}` wrapped to -1, passed, and a regular expression DuckDB rejects was accepted. The first excess digit is far below the wrap point.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB rejects a \x{...} escape above U+10FFFF as invalid input; this engine accepts it and answers false.
-- Upstream case: test/sql/function/string/regexp_unicode_literal.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 66-regex-invalid-unicode-escape.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 66-regex-invalid-unicode-escape.sql
-- expect: error
SELECT regexp_matches('x', '\x{FFFFFFFF}');
