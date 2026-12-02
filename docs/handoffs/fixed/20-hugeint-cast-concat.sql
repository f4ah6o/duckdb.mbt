-- Handoff: HUGEINT cast and rendering
-- Status: fixed. A HUGEINT now converts to a narrower integer with a destination-range check, and
--         concat renders every argument through the VARCHAR cast instead of dropping non-strings;
--         kept as regression evidence.
-- Why it is a real gap: A HUGEINT converts to a narrower integer when it fits, and renders its decimal digits in concat(); this engine refuses the cast and drops the value.
-- Upstream case: test/sql/types/hugeint/test_hugeint_conversion.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 20-hugeint-cast-concat.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 20-hugeint-cast-concat.sql
SELECT 42::HUGEINT::TINYINT, concat('hello number ', 100::HUGEINT);
