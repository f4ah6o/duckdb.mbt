-- Handoff: hugeint literal modulo
-- Status: fixed. Two rules were wrong together. HUGEINT against UHUGEINT has no common integer type -- 128 unsigned bits would need a 129-bit signed holder -- so the pair promotes to DOUBLE (typeof is DOUBLE for HUGEINT/BIGINT/INTEGER + UHUGEINT, all measured); UHUGEINT was missing from the unsigned-width table, so HUGEINT's arm won. And DOUBLE `%` is IEEE fmod, which keeps the DIVIDEND's sign when the remainder is zero, so the answer is `-0.0` rather than `0.0`.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB evaluates this modulo as DOUBLE and answers -0.0 (typeof is DOUBLE); this engine raises `value ... is out of range for the destination type HUGEINT` instead of answering.
-- Upstream case: test/sql/types/hugeint/test_hugeint_arithmetic.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 53-hugeint-literal-modulo.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 53-hugeint-literal-modulo.sql
SELECT -170141183460469231731687303715884105728 % 170141183460469231731687303715884105728;
