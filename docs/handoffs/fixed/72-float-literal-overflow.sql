-- Handoff: float literal overflow
-- Status: fixed. A numeric literal above DOUBLE's range is INFINITY, not an error: DuckDB answers `Infinity` for `1e309`, `1e1000` and `1.7976931348623159e308`, and `typeof` is DOUBLE. The classification is measured rather than assumed -- MoonBit's parser succeeds for every magnitude at or below the maximum and fails only above it, and underflow already saturates to zero.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB parses a decimal literal too large for DOUBLE as infinity; this engine refuses with `could not parse numeric literal` (and the same for '1e1000'::DOUBLE).
-- Upstream case: test/sql/overflow/test_numeric_overflow.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 72-float-literal-overflow.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 72-float-literal-overflow.sql
SELECT 1e1000;
