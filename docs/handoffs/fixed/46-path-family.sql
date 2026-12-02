-- Handoff: the path-parsing family answers as DuckDB does
-- Why it is a real gap: parse_path, parse_filename, parse_dirname, parse_dirpath and path_join were
--   all refused by name ('scalar function: path parsing', 116 steps in three SQLLogicTest files),
--   because the splitting rules (separator sets, the platform default, the trimming rules and the
--   path join's scheme/authority compatibility check) were not implemented at all.
-- Upstream cases: test/sql/function/string/parse_path.test and test/sql/function/string/path_join.test
-- Pinned oracle: DuckDB 2.0.1 (commit 8d78114e90a53823803660bf821f6073ac87da8c).
-- Expected output: 46-path-family.expected (pipe-separated, one row per line).
-- Run: duckdb -list < 46-path-family.sql
-- Every column is one rule: the leading-separator element, the default separator (both slashes),
-- the POSIX meaning of 'system', a path that is nothing but separators, extension trimming, a
-- trim that must not cross a separator, the FIRST-component dirname, dirpath keeping its
-- separators, dot-segment removal, and a URI whose authority is preserved.
SELECT
    parse_path('/a//b/file.csv'),
    parse_path('path/to/file.csv\file2.csv'),
    parse_path('a\b/c', 'system'),
    parse_path('///', 'both_slash'),
    parse_filename('path/to/file.csv', true),
    parse_filename('/path/to/file.csv\file2.csv', true, 'forward_slash'),
    parse_dirname('path/to/file.csv'),
    parse_dirname('///path/to//file.csv', 'forward_slash'),
    parse_dirpath('///path/to//file.csv', 'forward_slash'),
    path_join('dir//subdir/', './file'),
    path_join('s3://foo', '../..'),
    path_join('file:/usr/local', '../bin'),
    path_join('a', 'b', 'c', 'd');
