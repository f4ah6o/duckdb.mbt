-- Handoff: boolean text cast
-- Status: fixed. The text-to-BOOLEAN rule is DuckDB's spelling table, measured on 2.0.1: case-insensitive `true`/`t`/`yes`/`y` and `1` are true, `false`/`f`/`no`/`n` and `0` are false, anything else is a conversion error. Every integer width, DECIMAL and BIGNUM also casts (zero false, non-zero true).
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB reads the accepted BOOLEAN spellings (t/true/yes/y and f/false/no/n, case-insensitively) and also casts DECIMAL and HUGEINT 1/0 to BOOLEAN; this engine accepts only true/false digits.
-- Upstream case: test/sql/cast/test_boolean_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 51-boolean-text-cast.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 51-boolean-text-cast.sql
SELECT CAST('yes' AS BOOLEAN), CAST('t' AS BOOLEAN), CAST('n' AS BOOLEAN);
