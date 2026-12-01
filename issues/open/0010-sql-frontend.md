# 0010-sql-frontend — SQL frontend: lexer, AST, recursive-descent parser

- **Phase:** P1
- **Dependencies:** 0002

## Objective

Turn SQL text into a positioned AST for the P1 grammar without external generator dependencies.

## Scope

Comments (-- and /* */), string escapes, numeric/string/boolean/date/timestamp literals, precedence-climbing expressions, SELECT/VALUES/CREATE TABLE/INSERT/DROP with WHERE/LIMIT/OFFSET.

## Non-goals

ORDER BY, GROUP BY, joins, subqueries, CTEs, window functions.

## Oracle behavior

Parser-error categorization only

## Acceptance criteria

Round-trip and error-position tests pass; syntax errors carry a source position.

## Required tests

Parser tests on all four targets.

## Target matrix

js, wasm-gc, wasm, native
