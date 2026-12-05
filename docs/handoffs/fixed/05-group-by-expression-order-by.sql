-- Handoff: ORDER BY references a column that is not in scope
-- Status: fixed. ORDER BY resolves GROUP BY expressions structurally (qualifiers ignored),
--         including keys the select list does not project, which the aggregate computes as
--         hidden items; kept as regression evidence.
-- Why it is a real gap: DuckDB resolves ORDER BY expressions against the GROUP BY expressions; the engine rejects nine spellings of this valid query, so it is a wrong refusal rather than a missing feature.
-- Upstream case: test/sql/aggregate/group/test_group_on_expression.test (outside the ingested corpus: it exposes a mismatch)
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 05-group-by-expression-order-by.expected (tab-separated, one row per line).
-- Run: duckdb -list < 05-group-by-expression-order-by.sql
SELECT j * 2 FROM (VALUES (1),(2),(3)) integer(j) GROUP BY j * 2 ORDER BY j * 2;
