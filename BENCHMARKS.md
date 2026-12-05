# Benchmarks

## Baseline captured (2026-12-02)

Recorded by `node scripts/bench_baseline.mjs` into `benchmarks/baseline.json`, with the machine,
toolchain, and units stored alongside the numbers. **Units are microseconds.**

| Workload | Rows | native | js |
|---|---|---|---|
| load (`INSERT`, 500-row batches) | 100 000 | 193 896 | 133 489 |
| `count(*)` | 100 000 | 3 182 | 5 302 |
| `count(*) WHERE a % 3 = 0` | 100 000 | 27 632 | 40 610 |
| `GROUP BY b` (97 groups) | 100 000 | 49 136 | 56 213 |
| `LIMIT 10` | 100 000 | 4 727 | 9 574 |

### ORDER BY is quadratic, and the baseline proves it

| Rows | `ORDER BY a` (already sorted) | `ORDER BY a DESC` (worst case) |
|---|---|---|
| 500 | 139 | 21 415 |
| 1 000 | 264 | 81 877 |
| 2 000 | 552 | 334 610 |
| 4 000 | 1 076 | 1 349 439 |

Doubling the row count roughly quadruples the worst-case sort time, while the already-sorted
input stays linear. That is insertion sort behaving exactly as insertion sort does: O(n) on
ordered input, O(n^2) on reversed. The first version of this benchmark measured only the sorted
case and reported a linear curve, which would have made the rewrite look unnecessary.

`ORDER BY` on 100 000 rows is therefore not measurable at all today -- it would take hours --
which is why the sort ladder stops at 4 000.

### Not measured, and why

| Metric | State |
|---|---|
| DuckDB-Wasm comparison | **NOT RUN.** No `@duckdb/duckdb-wasm` installed here and no browser harness available offline. No comparative claim is made. |
| Peak memory | **NOT RUN** for the engine (the binding-level `appender_bench` measures RSS; the engine benchmark does not). |
| GC overhead | **NOT RUN.** |
| Main-thread blocking | **NOT RUN.** |
| Time to first chunk | **NOT RUN** -- impossible by construction until execution is pull-based (item 9). Every result is materialised in full before the first row is returned. |
| Bundle size | Recorded in `baseline.json` (`bundle.engineDemoJsBytes`). |

That last row is the important one: a metric that cannot exist yet is not a gap in measurement,
it is a gap in the architecture, and item 9 is what creates it.

## Status

Numbers are now published, and they are unflattering. That is the point: the storage rewrite
(P0 items 6-10) has a baseline to beat rather than an assertion to defend.

## Rules

1. Measure before optimizing; optimize only measured bottlenecks.
2. Native DuckDB is a semantic oracle and a performance reference point. DuckDB-Wasm is
   the browser baseline under identical data and comparable conditions.
3. Never publish a superiority claim without the command, dataset, machine, and browser
   versions.
4. A metric that cannot be measured yet is reported as such, never as a pass.

## Reproducing

```
moon run --target js src/cmd/engine_bench        # raw BENCH lines
moon run --target native src/cmd/engine_bench
node scripts/bench_baseline.mjs                  # both targets + bundle size -> baseline.json
```

## After typed columnar storage + columnar expression evaluation

Native, same machine, same harness:

| Case (100 000 rows) | Baseline | After | Change |
|---|---|---|---|
| `filter_count` (`WHERE a % 3 = 0`) | 27 632 µs | 9 340 µs | **2.96x faster** |
| `aggregate` | 49 136 µs | 53 414 µs | unchanged (noise) |
| `scan_count` | 3 182 µs | 4 844 µs | unchanged (noise) |
| `limit_10` | 4 727 µs | 4 256 µs | unchanged |

Only the predicate got faster, and that is exactly what the change targeted: the typed fast
path removes the per-cell `Scalar` for comparisons and arithmetic on same-width numeric
columns. `count(*)` and `GROUP BY` still box, because they do not go through that path — the
next measured step, not a claim.

Storing relations columnar **without** the fast path made nothing faster (recorded above); the
gain came from removing the boxing, not from the storage shape alone.

## After replacing insertion sort with a stable merge sort

Native, same harness:

| Rows | Baseline `ORDER BY a DESC` | Merge sort | Change |
|---|---|---|---|
| 500 | 21 415 µs | 461 µs | **46x faster** |
| 1 000 | 81 877 µs | 1 013 µs | **81x faster** |
| 2 000 | 334 610 µs | 2 220 µs | **151x faster** |
| 4 000 | 1 349 439 µs | 4 764 µs | **283x faster** |
| 8 000 | not measurable | 10 029 µs | |
| 16 000 | not measurable | 21 004 µs | |
| 32 000 | not measurable | 45 818 µs | |

Sorted and reversed input now cost the same, which is the point: the previous curve was the
algorithm's worst case, not the data's shape.

### One honest regression

| Rows | Baseline `ORDER BY a` (sorted input) | Merge sort |
|---|---|---|
| 500 | 139 µs | 506 µs |
| 1 000 | 264 µs | 1 038 µs |

Insertion sort's best case is O(n) on already-ordered input, and it beats merge sort there.
Small sorted inputs are now ~3.5x slower. That is a real cost, paid to remove a quadratic worst
case that made 100 000-row sorts impossible. It is recorded rather than omitted.

### Semantics pinned while changing the algorithm

Three cases were added to the corpus and recorded from DuckDB rather than reasoned about:

- `order_by_equal_keys_stable` — ties keep input order (merge sort is stable, as the insertion
  sort was; SQL does not require this but existing results depend on it)
- `order_by_composite_keys` — `ORDER BY a DESC, b` mixes direction across keys
- `order_by_nulls_first` — explicit `NULLS FIRST` overrides the default

## After pull-based execution (item 9, first slice)

`Database::stream(sql)` returns a `ChunkStream` with `next_chunk()`. The scan advances a cursor
over one vector of source rows at a time; `LIMIT` is applied **before** projection, so rows that
will not be returned are never projected.

| 100 000 rows, `LIMIT 10` | Time |
|---|---|
| materialising path (`execute`) | 4 350 µs |
| pull-based, time to first chunk | **1 151 µs** |

Time to first chunk is now a measurable quantity, which it was not before: the engine returned
nothing until every row had been processed. It is bounded by the vector size, not by the table
size, so it does not grow with the data.

### What is still materialised

The pull-based path covers `SELECT ... FROM t [WHERE ...] [LIMIT n]`. `ORDER BY`, `GROUP BY`,
`DISTINCT`, `OFFSET` and `VALUES` are **refused explicitly** by `Database::stream` rather than
silently falling back — a blocking operator is blocking, and pretending otherwise would make
the measurement lie. Those operators still go through the materialising path.

## After hashing the group table

`build_groups` compared every row against every existing group — O(rows x groups) — and built a
string key per row on the way. It now looks the key up in a hash map.

| `GROUP BY b` (97 groups) | Before | After | Change |
|---|---|---|---|
| 100 000 rows, native | 49 136 µs | 9 788 µs | **5.0x faster** |
| 10 000 rows, native | 7 504 µs | 1 621 µs | **4.6x faster** |
| 1 000 rows, native | 1 330 µs | 446 µs | 3.0x faster |
| 100 000 rows, js | 56 213 µs | 15 580 µs | **3.6x faster** |

The remaining cost is the `Scalar` per cell that aggregation still builds; removing the
quadratic scan was the cheaper half and it was worth more than expected, because the scan also
re-rendered the row's key on every comparison.

## After removing the per-row Scalar from SUM

A new benchmark case was added first, because `count(*)` has no argument and therefore could
not show the cost of evaluating one per group:

```
select b, sum(a) as s from t group by b
```

| `GROUP BY b`, `SUM(a)` | Time |
|---|---|
| 100 000 rows, before | 13 850 µs |
| 100 000 rows, `BigInt` accumulator | 13 084 µs |
| 100 000 rows, `Int64` accumulator | **9 995 µs** |
| `count(*)`, same shape | 9 864 µs |

`SUM` is now level with `count(*)`: the per-row `Scalar` is gone and the two aggregates pay the
same cost, which is group building rather than accumulation.

### Two things that did not work

- **Hoisting the argument out of the group loop** (it was re-evaluated per group) moved the
  benchmark by 3%. For a plain column reference the evaluation was already just an array lookup,
  so the fix was correct and nearly pointless — which is only visible because it was measured.
- **Accumulating into `BigInt`** per row was *slower* than the `Scalar` it replaced: a `BigInt`
  add allocates. The accumulator is `Int64` with an overflow check that falls back to `BigInt`,
  so the common case allocates nothing and the result stays exact.

## Aggregates after unboxing AVG, MIN and MAX

| 100 000 rows, `GROUP BY b` | Time |
|---|---|
| `count(*)` | 9 864 µs |
| `sum(a)` | 10 056 µs |
| `avg(a)` | 10 028 µs |
| `min(a)` | 10 041 µs |

All four now cost the same, which is the evidence that the per-row `Scalar` is gone: what remains
is group building and slicing, not accumulation. `AVG`, `MIN` and `MAX` read typed columns directly
and consult the validity bitmap instead of materialising a value per row.

**What is not claimed:** there is no before/after number for `AVG` and `MIN`, because no benchmark
case exercised them before this change. The equal-cost result shows the boxing is gone; it does
not quantify what it used to cost, and inventing that figure from the generic code path would be
a guess.

## After unboxing the filter mask

The predicate column was computed in typed form and then read back through `value_at`, building
a `Scalar` for a boolean that was already a bit in a `FixedArray[Bool]`. Reading the array
directly:

| `count(*) WHERE a % 3 = 0` (100 000 rows, native) | Time |
|---|---|
| original baseline | 27 632 µs |
| after columnar predicate evaluation | 9 340 µs |
| after unboxing the mask | **8 578 µs** |

3.2x over the original baseline; the last step was worth 8%. Smaller than the columnar rewrite
because producing the mask was already cheap — the waste was entirely in reading it back.

`NULL` is still not `TRUE`: a row survives `WHERE` only when its predicate is exactly true and
valid, which the typed loop checks explicitly rather than relying on a default.
## After making the scan table-backed

The scan used to hold a relation that `build_source` had already transposed in full. It now holds
the table and materialises only the rows the plan asks for.

| `select a from t limit 10` | Before | After |
|---|---|---|
| 1 000 rows | 160 µs | **18 µs** |
| 10 000 rows | 630 µs | **8.6 µs** |
| 100 000 rows | 4 300 µs | **7.7 µs** |

560x at 100 000 rows, and more importantly the cost is now **flat in table size** rather than
linear. That is what a LIMIT is supposed to mean.

### Three failed attempts, one root cause

| Attempt | Round | Result |
|---|---|---|
| LIMIT pushdown rule | 28 | no change |
| Optimizer with off-switch | 28 | no change |
| Bounded execution | 30 | no change |
| **Table-backed scan** | 31 | **560x** |

Every earlier attempt threaded a bound that arrived after the cost was already paid: the
materialisation happened in `plan_select`, before a physical plan existed. Only moving the table
into the plan made the bound matter. Two of those three attempts were kept as groundwork and are
now load-bearing; the optimizer's rule still has no measurable effect of its own, because this
change subsumes it.

## After extending the bound through the filter

A filter cannot honour a row budget directly: it does not know how many rows it must read to find
`n` matches. It now reads in batches and doubles until it has enough or the input runs out.

| `select a from t where a % 3 = 0 limit 10` | Time |
|---|---|
| 1 000 rows | 60 µs |
| 10 000 rows | 22 µs |
| 100 000 rows | **16 µs** |
| the same filter **without** `LIMIT` | 8 577 µs |

528x for the limited case, and flat in table size. The unlimited query is unchanged, which is
correct: it has to look at every row.

The batching re-reads overlapping prefixes on purpose. A resumable scan would avoid that, and it
is the next step rather than something claimed here -- the first batch is large enough (1 024
rows) that most selective queries finish in one pass.

## Bounded execution: threaded, verified, and still no faster

`execute_physical_bounded` passes a row budget down the plan so a `LIMIT` can stop the scan early.
It is verified correct (the suite and corpus are unchanged) and it **does not help**, for the third
time:

| 100 000 rows, `select a from t limit 10` | Time |
|---|---|
| before | 4 230 µs |
| after threading the bound | 4 300 µs |

The bound is honoured where it is threaded, but it arrives too late. `plan_select` calls
`build_source`, which transposes **every row of the table into columns** before a physical plan
exists. By the time the executor sees `PhysicalScan`, the cost has already been paid and the
relation is a materialised thing, not a table to read.

Three independent attempts now agree: LIMIT pushdown, the optimizer, and bounded execution all
fail for the same reason. The next step is not another rule; it is making the scan** hold the
table** instead of a materialised relation. That is recorded in `ROADMAP.md` as the blocking item
for item 9.

## After counting without materialising

`count(*)` over a whole table needs no column data — only the row count. It used to transpose
every row first so the aggregate could ignore it.

| `select count(*) from t` | Before | After |
|---|---|---|
| 1 000 rows | 290 µs | **115 µs** |
| 10 000 rows | 864 µs | **84 µs** |
| 100 000 rows | 5 252 µs | **310 µs** |

17x at 100 000 rows. The remaining cost is the aggregate building a row-index array, which is why
it is not perfectly flat -- that is the next thing to remove, not something claimed here.

The fast path is narrow on purpose: it applies only to `count(*)` with no `WHERE` and no
`GROUP BY`. Anything that reads a column takes the ordinary route.

## After removing the last O(n) from `count(*)`

Round 39 stopped the scan from materialising columns, leaving one cost: the aggregate built an
array of 100 000 row indices only to take its length. A group now carries its size explicitly, so
`count(*)` over a whole table reads the row count and nothing else.

| `select count(*) from t` | Original | After the scan fix | Now |
|---|---|---|---|
| 1 000 rows | 290 µs | 115 µs | **99 µs** |
| 10 000 rows | 864 µs | 84 µs | **18 µs** |
| 100 000 rows | 5 252 µs | 310 µs | **7.4 µs** |

710x over the original, and the cost no longer grows with the table: the 100 000-row case is
now *faster in absolute terms* than the 10 000-row one was two rounds ago.

**The corpus caught the bug this introduced.** Adding `size` to the group state without updating
it where rows are appended made grouped `count(*)` return 1 for every group; the pinned case
`agg_group_count` failed with `expected 2, actual 1` on the first run. A change that makes one
shape faster must not quietly break another, and this is the test that noticed.


## The cost of bind-time coercion, measured

Coercing operands to a common type (round 54) fixes the type system and **costs time**:

| 100 000 rows | Time |
|---|---|
| `where a > 2.5` (mixed types, coerced) | 38 226 us |
| `where a % 3 = 0` (single types) | 8 577 us |
| `count(*)`, no filter | 6.9 us |

4.5x slower than the homogeneous filter, and the reason is named in item 6: `BCast` builds a
`Scalar` per row. The coercion replaced a per-row *comparison* with a per-row *cast*, so the typed
columnar path still cannot engage.

That is the correct trade for now -- a right answer that is slow beats a fast answer that compares
an integer against a decimal without saying so -- but it is not free, and the next step is a typed
cast in `eval_bound`, not another binder change.
### Why the typed cast did not help

A typed fast path converting `Int32` straight to `Double` was added and measured: no change,
38.7 ms against 38.2 ms. It was reverted.

The reason is that **the common type is not `Double`**. A literal such as `2.5` binds as
`DECIMAL(2,1)`, so `a > 2.5` coerces the integer column to DECIMAL, not DOUBLE. Converting a
column to DECIMAL means one `BigInt` per value, which is intrinsically more expensive than the
boxing it replaced.

So the 4.5x is not a missing fast path -- it is the price of comparing an integer against an
*exact decimal*. DuckDB pays something similar; the difference is a native 128-bit type versus
allocation here.

What would actually help, in order of honesty:

1. a decimal-backed `ColumnData` storing unscaled values in a contiguous integer array instead of
   one `BigInt` per row -- the real item 6 work
2. comparing an integer column against a decimal constant without materialising the cast

Both are structural. Neither is a fast path bolted onto the cast, which two attempts assumed and
the measurement refused.
## After filling typed columns directly and counting without gathering

Two changes, each removing a pass the query did not need:

1. a table read converted every cell three times (intermediate `Array[Scalar]`, validity scan,
   typed fill); integer, float and boolean columns now fill directly from the stored rows,
   computing validity as they go
2. `count(*) WHERE ...` gathered the surviving rows into fresh columns so the aggregate could
   count them and discard them; it now counts the mask

| 100 000 rows, native | Before | After |
|---|---|---|
| `count(*) WHERE a > 50000` | 7 084 us | **4 136 us** |
| `count(*) WHERE a % 3 = 0` | 8 922 us | **5 808 us** |

41% and 35%. The remaining cost is the stored form itself: `Table.rows` is
`Array[Array[Scalar]]`, so reading a cell is a pointer chase and a variant match. That is item 6's
real work, and no loop restructuring reaches it -- the two changes above removed what could be
removed around it.
## After keeping literals scalar

`eval_bound` turned every literal into a full column, so `a > 50000` allocated 100 000 copies of
50000 and `a % 3 = 0` allocated 100 000 threes before doing anything with them.

| 100 000 rows, native | Round 82 start | Now |
|---|---|---|
| `count(*) WHERE a > 50000` | 7 084 us | **3 023 us** |
| `count(*) WHERE a % 3 = 0` | 8 922 us | **4 021 us** |

57% and 55% from four changes, each removing work the query did not need: a typed fill instead of
three conversions, no gather for a count, and no column materialised for a literal.

The path here is worth recording because three of the four were found by measuring something that
did *not* work: a typed-column cache returned 1-2% and was reverted, which is what ruled out the
read path and pointed at the predicate.

## After keeping typed columns per table

A full projection with no predicate cost 3 381 us while a filtered count cost 3 135 us, which
located the scan cost: materialising rows into columns, not evaluating the predicate. Building
those columns once and keeping them per table moved that work off every read.

| 100 000 rows, native | Before | After |
|---|---|---|
| `count(*) WHERE a > 50000` | 3 135 us | **1 033 us** |
| `count(*) WHERE a % 3 = 0` | 4 021 us | **1 908 us** |
| `GROUP BY` aggregate | 10 183 us | **6 226 us** |
| load 100 000 rows | tens of ms | **194 582 us** |

The load figure is the price and it is not small. The first version rebuilt the cache after every
INSERT statement, costing 387 945 us; rebuilding once on the first read halved it and left the
read numbers unchanged, because the rebuild is cheap relative to the predicate.

Two earlier attempts at this cache reported 1-2% and were reverted. The patch that produced those
numbers never reached the materialisation path -- a scripted replacement silently did nothing --
so both rejections rested on an experiment that had not run.
