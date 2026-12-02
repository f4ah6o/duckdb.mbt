-- Handoff: double large text
-- Status: fixed. CAST(DOUBLE AS VARCHAR) routes through DuckDB's display rule instead of MoonBit's `Double::to_string`. The rule already existed for a DOUBLE cell; a CAST is the same conversion, and the two spellings had drifted: exponent notation from decimal exponent 16, a two-digit signed exponent, and always at least one fractional digit.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB renders a DOUBLE of magnitude >= 1e16 in exponent form; this engine prints the plain integer digits, so every HUGEINT/UHUGEINT/DECIMAL to DOUBLE rendering in that file is judged wrong.
-- Upstream case: test/sql/types/hugeint/test_hugeint_to_floating_rounding.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 57-double-large-text.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 57-double-large-text.sql
SELECT CAST(CAST('-18014398509481987' AS HUGEINT) AS DOUBLE)::VARCHAR;
