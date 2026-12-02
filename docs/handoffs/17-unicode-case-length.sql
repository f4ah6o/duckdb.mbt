-- Handoff: Unicode case mapping and grapheme length
-- Why it is a real gap: upper()/lower() must fold non-ASCII letters, and length() counts grapheme clusters for an emoji ZWJ sequence; this engine does neither.
-- Upstream case: test/sql/function/string/test_caseconvert.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 17-unicode-case-length.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 17-unicode-case-length.sql
SELECT upper('áaaá'), lower('S̈'), length('🤦🏼‍♂️');
