-- Handoff: integer literal prefix
-- Status: fixed. The string-to-integer cast uses DuckDB's grammar, not MoonBit's `parse_int64`: a base prefix (`0x`, `0b`) may not carry a sign, `0o` is not a prefix at all, and an underscore cannot follow the prefix. The result is then range-checked against the destination, so `'-0b1'::INT` is a conversion error while `'0b1'::INT` is 1.
-- Verified against the pinned oracle by scripts/check_handoffs.mjs, which now runs this query
-- Why it is a real gap: DuckDB rejects a signed or underscore-split binary literal; this engine accepts it and answers -1.
-- Upstream case: test/sql/cast/test_string_binary_cast.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 70-integer-literal-prefix.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 70-integer-literal-prefix.sql
-- expect: error
SELECT '-0b1'::INT;
