-- Handoff: column 'a' does not exist in the current scope
-- Status: fixed. An earlier select-list alias is expanded into later expressions in the same
--         list before binding; kept as regression evidence.
-- Why it is a real gap: DuckDB makes a projection alias visible to later expressions in the same SELECT list.
-- Upstream case: test/sql/projection/test_scalar_projection.test (outside the ingested corpus: it exposes a mismatch)
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 06-select-alias-in-list.expected (tab-separated, one row per line).
-- Run: duckdb -list < 06-select-alias-in-list.sql
SELECT 1 AS a, a * 2 AS b;
