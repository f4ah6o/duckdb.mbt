-- Handoff: UHUGEINT literals
-- Status: fixed. An integer literal above HUGEINT's maximum now binds as UHUGEINT with its exact
--         value; kept as regression evidence for the 128-bit unsigned type.
-- Why it is a real gap: DuckDB binds an integer literal above HUGEINT's range as UHUGEINT; this engine rejects it as out of range.
-- Upstream case: test/sql/types/uhugeint/uhugeint_literal.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 21-uhugeint-literal.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 21-uhugeint-literal.sql
SELECT 340282366920938463463374607431768211455, typeof(340282366920938463463374607431768211455);
