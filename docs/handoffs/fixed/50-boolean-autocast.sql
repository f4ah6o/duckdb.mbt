-- Handoff: boolean autocast
-- Status: fixed. Comparability now accepts BOOLEAN beside any numeric type and beside VARCHAR. The VALUE rule follows DuckDB's cast direction: the BOOLEAN becomes 1/0 against a numeric operand (`true = 2` is false) and the TEXT becomes BOOLEAN against a VARCHAR one (`true = 'yes'` is true, `true = 'x'` is a conversion error).
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB autocasts BOOLEAN against an INTEGER or VARCHAR operand in a comparison; this engine refuses with `cannot compare BOOLEAN with INTEGER`, so 18 comparison steps across the two upstream files are judged wrong.
-- Upstream case: test/sql/cast/boolean_autocast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 50-boolean-autocast.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 50-boolean-autocast.sql
SELECT true = 1, false = 0, true = '1', false = '0';
