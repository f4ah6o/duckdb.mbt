-- Handoff: count qualified star
-- Status: fixed. The parser carries `a.*` through to the binder as a star-marked column instead of rejecting it, and the aggregate binds it to `count(*)` after validating the qualifier. Measured on 2.0.1: `count(t.*)` over a 1x3 cross join is 3 and over `(VALUES (1, NULL)) t(a, b)` it is 1, so the argument contributes no column at all. Every other aggregate keeps DuckDB's nested-star binder error, which is why `sum(t.*)` and `count(DISTINCT t.*)` still refuse.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB accepts a qualified star as a function argument (COUNT(a.*) counts the rows of a); this engine refuses it with `STAR expression is only allowed as the root element of an expression`, so every COUNT / count(*) OVER () over a qualified star is judged wrong.
-- Upstream case: test/sql/aggregate/aggregates/test_count_qualified_star.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 49-count-qualified-star.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 49-count-qualified-star.sql
SELECT count(t.*) FROM (VALUES (1), (2)) t(i);
