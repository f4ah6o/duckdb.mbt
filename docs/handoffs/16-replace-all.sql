-- Handoff: replace() replaces every occurrence
-- Why it is a real gap: DuckDB's replace() replaces all non-overlapping occurrences; this engine replaces only the first.
-- Upstream case: test/sql/function/string/test_replace.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 16-replace-all.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 16-replace-all.sql
SELECT replace('aaaaaaa', 'a', '0123'), replace('hello', 'l', '-');
