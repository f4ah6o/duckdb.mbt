# 0014 — Split the native oracle adapter out of the differential package

- **Phase:** P0 (architecture)

## Objective

Let the corpus evaluator and comparator run without linking libduckdb.

## Problem

`f4ah6o/duckdb/differential` imports `f4ah6o/duckdb` so that `oracle_native.mbt` can reach
the bindings. MoonBit imports are package-wide, so on the native target the *whole* package
links libduckdb — including `evaluate_recorded_corpus`, which needs no DuckDB at all. The
conformance CI job had to install libduckdb purely because of that.

## Scope

1. Create `f4ah6o/duckdb/differential-oracle` holding `oracle_native.mbt` and the live
   corpus test, importing both the comparator package and the bindings.
2. Keep observation, comparison policy, corpus, recorded snapshots, and the evaluator free
   of any DuckDB import.
3. Drop the libduckdb install step from the `conformance-drift` job.

## Acceptance criteria

`moon check --deny-warn --target native src/differential` succeeds on a machine without
libduckdb, and the conformance job no longer installs it.

## Non-goals

Changing any comparison semantics or corpus content.


## Status: done

f4ah6o/duckdb/differential_oracle now holds oracle_native.mbt and the live corpus test.
otool -L on differential.{internal,whitebox,blackbox}_test.exe reports zero duckdb
references. The conformance-drift job no longer installs libduckdb, and engine-isolation
now checks and tests src/differential where libduckdb is asserted absent.
