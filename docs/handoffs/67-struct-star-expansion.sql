-- Handoff: struct star expansion
-- The upstream case is recorded from DuckDB 2.0.1; this engine does not answer it yet.
-- Why it is a real gap: DuckDB expands a struct star (a.*) into the struct's fields; this engine raises `Referenced table "a" not found!`, so five upstream struct-star steps are judged wrong.
-- Upstream case: test/sql/projection/select_struct_star.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 67-struct-star-expansion.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 67-struct-star-expansion.sql
SELECT a.* FROM (VALUES ({'i': 1, 'j': 2})) t(a);
