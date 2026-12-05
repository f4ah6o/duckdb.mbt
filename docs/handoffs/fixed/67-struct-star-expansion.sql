-- Handoff: struct star expansion
-- Status: fixed. A qualified star whose qualifier is not a FROM item resolves to a STRUCT-typed COLUMN and expands into that struct's fields, with the modifiers applied to the FIELD names (measured: `a.* EXCLUDE (i)` over STRUCT(i, j) reports j, and `a.* LIKE 'i'` reports i). A source still wins when both exist, and a non-struct column keeps DuckDB's rejection.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB expands a struct star (a.*) into the struct's fields; this engine raises `Referenced table "a" not found!`, so five upstream struct-star steps are judged wrong.
-- Upstream case: test/sql/projection/select_struct_star.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 67-struct-star-expansion.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 67-struct-star-expansion.sql
SELECT a.* FROM (VALUES ({'i': 1, 'j': 2})) t(a);
