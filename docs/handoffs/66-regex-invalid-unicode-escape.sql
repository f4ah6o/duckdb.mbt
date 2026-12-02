-- Handoff: regex invalid unicode escape
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB rejects a \x{...} escape above U+10FFFF as invalid input; this engine accepts it and answers false.
-- Upstream case: test/sql/function/string/regexp_unicode_literal.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 66-regex-invalid-unicode-escape.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 66-regex-invalid-unicode-escape.sql
-- expect: error
SELECT regexp_matches('x', '\x{FFFFFFFF}');
