-- Handoff: star exclude duplicate names
-- Status: fixed. EXCLUDE removes EVERY column with the matching name, not the first one found: `SELECT * EXCLUDE (i, j) FROM a(i,j,k), b(i,j,k)` reports the two k columns. A name that matches nothing stays DuckDB's binder error.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: EXCLUDE must drop every matching column name; this engine drops the name from the first source only and returns four columns instead of two.
-- Upstream case: test/sql/projection/select_star_exclude.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 68-star-exclude-duplicate-names.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 68-star-exclude-duplicate-names.sql
SELECT * EXCLUDE (i, j) FROM (VALUES (1,2,3)) a(i,j,k), (VALUES (1,2,3)) b(i,j,k);
