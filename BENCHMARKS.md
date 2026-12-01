# Benchmarks

## Status

No benchmark numbers are published yet. This file defines the methodology so that later
numbers are reproducible and comparable, and makes explicit that no performance claim in
this project is currently backed by measurement.

## Rules

1. Measure before optimizing; optimize only measured bottlenecks.
2. Native DuckDB is a semantic oracle and a performance reference point. DuckDB-Wasm is
   the browser baseline under identical data and comparable conditions.
3. Never publish a superiority claim without the command, dataset, machine, and browser
   versions.

## Metrics to collect (P7)

Cold startup, warm startup, compressed and uncompressed bundle size, peak memory, query
latency, throughput, time to first result, time to first chunk, cancellation latency,
main-thread blocking, and GC overhead.

## Harness

`src/cmd/vector_bench` and `src/cmd/appender_bench` exist for binding-level
microbenchmarks. Engine benchmarks arrive in P7 as a separate executable so they never
gate pull requests.
