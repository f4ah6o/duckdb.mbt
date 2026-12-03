# Handoff

State of the correction plan, what was measured, and what the next session should do first.
Everything here was verified at the commit named at the bottom; nothing is aspirational.

## Where the plan stands

| # | Item | State | Notes |
|---|---|---|---|
| 1 | Strict type and column-name comparison | done | recordings carry `DESCRIBE` schema; an observer reporting no types yields `UNSUPPORTED` |
| 2 | Exact HUGEINT and DECIMAL | done | `BigInt`-backed; integer `SUM` returns HUGEINT; no path routes either through `Double` |
| 3 | Per-statement differential verification | done | setup outcomes recorded and compared |
| 4 | Comparator self-verification | done | ten injected faults, one control |
| 5 | Unified oracle version | done | both lanes are DuckDB 2.0.1 |
| 6 | Typed columnar storage | **done** | typed columns are the authoritative storage; view slices; no per-cell `Scalar` on the read path. Filtering 26% slower, first query ~1.5x slower, both stated |
| 7 | Independent binder | **done for correctness** (#154) | names, result types and operand coercion are all resolved before execution; the remaining cost is item 6's decimal storage, not the binder |
| 8 | Logical and physical plans | done | `compile_physical` lowers; `optimize_physical` exists with an off-switch |
| 9 | Pull-based vectorised execution | **done** | scan, filter, limit, offset, aggregate and sort all stream; blocking operators materialise and `peak_cells()` measures that; no spilling |
| 10 | O(n log n) sort | done | stable merge sort |
| 11 | SQLLogicTest ingestion | **done** | infrastructure definition (owner decision): upstream cases ingested, supported ones executed, unsupported preserved with reasons, both rates published, backlog derived. Broad coverage is now a continuous objective |
| 12 | Benchmark baseline | done | `benchmarks/baseline.json` |
| 13 | CI stabilization | done | native failures proved to be a header mismatch; browser lanes required; macOS gap declared |
| 14 | Documentation alignment | in progress | generated artefacts are current; prose is maintained by hand |

## Measured results you can rely on

| Change | Effect | Where |
|---|---|---|
| columnar predicate evaluation | 2.96x on `WHERE a % 3 = 0` | `BENCHMARKS.md` |
| hash group table | 5.0x on `GROUP BY` | `BENCHMARKS.md` |
| unboxed `SUM`/`AVG`/`MIN`/`MAX` | level with `count(*)` | `BENCHMARKS.md` |
| stable merge sort | 283x on the worst case | `BENCHMARKS.md` |
| table-backed scan | 560x on `LIMIT`, flat in table size | `BENCHMARKS.md` |
| bounded filter | 528x on `WHERE ... LIMIT` | `BENCHMARKS.md` |
| LIST type + `equi_width_bins` | SQLLogicTest pass 80 -> 144 of 173 (mismatch 4 -> 0, refused 89 -> 29) | `docs/UNSUPPORTED.md` |
| ordered aggregates + `approx_top_k` + `list_sort` | pass 144 -> 149 of 173 (mismatch 0, refused 29 -> 24) | `docs/UNSUPPORTED.md` |
| `UNION`/`UNION ALL`, `IS DISTINCT FROM`, `len(list)`, negative `range()`, `CREATE OR REPLACE TABLE` | pass 149 -> 171 of 188 (mismatch 0, refused 24 -> 17, skipped 84 -> 69); `CREATE OR REPLACE` alone only relabelled the temporal CTAS refusal `parse: expected TABLE` -> `range()` | `docs/UNSUPPORTED.md` |
| counted aggregates (`min(v,n)`, `max(v,n)`, `arg_max(v,k,n)`, `arg_min(v,k,n)`) | pass 171 -> 174 of 188 (mismatch 0, refused 17 -> 14); 3 of the 4 counted-aggregate steps pass, the fourth is refused by the sharper name `arg_max/arg_min with a count over tied keys` | `docs/UNSUPPORTED.md` |
| `SET threads` as a documented no-op, every other setting refused by name | pass 174 -> 175, judged 188 -> 189, skip 69 -> 68; the refusal count stayed at 14 because the step the accepted `SET` unblocked (`//` integer division in approx_top_k.test) is itself refused, by name, as `parse: expected an expression` | `docs/UNSUPPORTED.md` |
| `CASE` branch widening (NULL arm adopts the concrete arm type) + the ELSE arm is now type-checked | pass 175 -> 177, judged 189 -> 191, skip 68 -> 66, refused 14 -> 14; the ELSE arm was previously unchecked, so `CASE WHEN c THEN 1 ELSE 'x' END` stored 0 -- now refused by name | `docs/UNSUPPORTED.md` |
| `ORDER BY` inside `SUM`/`AVG` is honoured (group sorted, then accumulated) | pass 177 -> 178, refused 14 -> 13; the difference is measurable, not cosmetic: over (9007199254740992, 1, 1, 0) the ordered sum is 9007199254740994 and the scan-order sum 9007199254740992 | `docs/UNSUPPORTED.md` |
| `AVG(INTERVAL)` (DuckDB's fieldwise division, derived and verified) | pass 179 -> 181, refused 12 -> 10, mismatch 0 throughout; the `AVG over INTERVAL` bucket is gone | `docs/UNSUPPORTED.md` |
| `EXPORT_STATE` / `finalize` / `combine` / `combine_aggr` / `to_aggregate_state` (the aggregate-state machinery) | pass 7293 -> 7301, refused 529 -> 521, mismatch 0, skip 3035 unchanged, over the 7822 judged steps; `parse: expected )` 24 -> 20, `scalar function` 12 -> 11, and the `aggregate state functions` bucket is gone | `docs/UNSUPPORTED.md` |
| the same, for what the state is NOT | measured on the pinned 2.0.1 oracle: `typeof(sum(x) EXPORT_STATE)` is `AGGREGATE_STATE`, the value prints as the ACCUMULATOR (bare for a one-field state, `{'count': 3, 'value': 6}` for avg) and is identical on every run, so no serialized bytes are exposed; `combine_aggr(st, 0)` and a NULL state answer the NULL state, a negative multiplicity is an Invalid Input error, and `combine` of two fsum states needs the 2Sum rounding term (a plain field-wise add answers err 0 where the oracle answers -1). States for `list`, `histogram`, `quantile_cont`, `approx_top_k`, `mode`, `any_value`, `arg_*`, `bitstring_agg`, `stddev`, `product`, `geomean`, `first`, `last` and `sum(BIGNUM)` are refused BY NAME: their state is a hash table, a sort buffer or a set whose layout was not measured, and `sum(BIGNUM)` has no state callback in DuckDB either | `src/engine/aggregate_state.mbt` |
| prepared statement layer (`PREPARE`/`EXECUTE`/`DEALLOCATE`) + the two `LIMIT` bugs it exposed | pass 7659 -> 7736 of judged 8136 -> 8211 (mismatch 0, unsupported 477 -> 475, skip 2726 -> 2651); of the 138 steps skipped behind a PREPARE divergence, 69 are now passes and 6 are refused by a sharper name; the 11 first refusals became 10 passes and one relabelled refusal; fixed corpus 71/71 on all four targets | `docs/UNSUPPORTED.md` |

### Three rules the refusal reduction measured

**An aggregate `ORDER BY` must be applied, not dropped -- or refused.** For a floating-point
`SUM`/`AVG` it changes the answer: `sum(n ORDER BY ABS(n))` over (9007199254740992, 1, 1, 0)
is 9007199254740994, while the scan order answers 9007199254740992. The clause is now honoured
by sorting the group and accumulating in that order. `COUNT`, `MIN`, `MAX` and the quantiles
are decided by the multiset alone, so the clause is provably a no-op there; `ARG_MAX`/`ARG_MIN`
keep the first row on a tie, so it is still refused for them.

**Equal keys in `arg_max_n`/`arg_min_n` are a heap artifact, and are refused.** DuckDB's
output order for rows whose keys are equal does not follow the input order and changes with
`n`: against DuckDB 2.0.1, `arg_max(v, k, 2)` over `(10, 9), (20, 9), (30, 9)` returned
`[20, 10]`, `arg_max(v, k, 3)` over `(10,9), (20,9), (30,8), (40,8)` returned `[10, 20, 30]`,
and `arg_max(v, k, 4)` over six equal-key rows returned `[30, 40, 20, 10]`. The engine refuses
a group whose selected keys are not distinct (`arg_max/arg_min with a count over tied keys`)
rather than reproduce an unspecified layout; a tie below the cut is still answered.

**`//` is a lexer gap, not an aggregate gap.** DuckDB's integer division is read here as the
start of a comment, which is why accepting `SET threads=4` unblocked a step that is refused as
`parse: expected an expression` instead of passing. It is one step and one token: the first
thing to look at if the `parse:` bucket is attacked next.

**An interval average is fieldwise, and its microsecond remainder is ADDED, not dropped.** The
rule was measured once before and never derived, which is why `AVG(INTERVAL)` stayed refused. It
is derived now, against the 2.0.1 library, and the odd part is real: months, days and micros
divide fieldwise; a month remainder becomes 30 days and a day remainder becomes microseconds; and
the micros remainder is added back (`micros / n + micros % n`) rather than dropped or rounded. Six
rows summing to one second average to 166670 microseconds, where truncation gives 166666 and
rounding gives 166667. The fields are not renormalised afterwards either, so an average can print
`27 days 36:55:23.408616`. Forty random (months, days, micros, n) combinations agree field for
field. A caller who assumes "divide and round" will be wrong by a few microseconds, which is
exactly the kind of plausible wrong value this project refuses to ship.

**`unnest` is implemented, and the corpus artifact that blocked it is recorded rather than
worked around.** Both executors were built (a plan operator and an independent AST-walking
expansion) and agree on the expansion rules; the tests in `src/engine/unnest_wbtest.mbt` check
them on both routes. One of the two judged steps it unblocks was the problem:
`SELECT unnest(equi_width_bins(-1e308, 1e308, 5, true))` expects `-5e+307` / `-0.0` / `5e+307` /
`1e+308` / `1.5e+308`, but DuckDB 2.0.1 itself answers -4.999999999999999e307, -0.0,
4.999999999999999e307, 9.999999999999998e307 and 1.4999999999999998e308 -- `x = 5e307` is FALSE
for every row in DuckDB 2.0.1. The upstream file passes because DuckDB's own sqllogictest
compares FLOAT/DOUBLE results through `Value::ValuesAreEqual` (test/sqlite/result_helper.cpp),
i.e. approximately, while this harness compares `I` columns as exact text.

The resolution is route (A), not a comparator change: `tests/sqllogictest/oracle_text_overrides.json`
records the upstream rows, the rows libduckdb 2.0.1 renders through its C API, the oracle SQL, and
why they differ. `scripts/generate_slt_corpus.py` applies an override only to the named statement
and fails if the committed upstream text ever changes; `scripts/record_slt_oracle_text.py`
re-records or validates the ledger against the pinned library without this repository's engine.
The recording was made while the engine still refused the step, so it cannot be a copy of an
engine answer. `unnest` lands on `feat/slt-unnest-oracle-text`: judged 191, pass 183, mismatch 0,
unsupported 8, skip 66. `unnest` outside a top-level select item, over a non-LIST, and combined
with GROUP BY/aggregate remains refused by name.

## The failure that took three rounds, and why it is worth remembering

`LIMIT` was slow. Three fixes were attempted and measured before one worked:

1. a `LIMIT`-pushdown rule (no change),
2. an optimizer with an off-switch (no change),
3. a row budget threaded through execution (no change),
4. **making the scan hold the table instead of a materialised relation** (560x).

Each of the first three threaded a bound that arrived after the cost was already paid, because
`plan_select` called `build_source`, which transposed every row before a physical plan existed.
The negative results were kept in `BENCHMARKS.md` rather than deleted, and the third one named the
cause precisely enough for the fourth to know where to look.

### Correction: batching the scan saves memory, not time

It is tempting to assume that streaming a filter over batches of a table scan would be faster,
because rows the predicate rejects would never be materialised. **It would not**, and the reason
matters for how item 9 is scoped:

evaluating the predicate requires the columns of the batch, so every row must be transposed to be
*tested*, whether or not it survives. Batching bounds peak memory; it does not skip work on a
full scan. `filter_count` at 100 000 rows is already about as fast as this design allows.

So item 9's remaining value is correctness under a memory budget, not throughput. Anyone who
starts it expecting a speedup will measure no change and conclude it failed, exactly as three
earlier LIMIT attempts did for a different reason.

### Where the scan cost actually goes

`where a > 50000` over 100 000 rows costs about 7 ms, which is ~70 ns per row. The loop that
fills the columns is not the whole story: the data is converted **twice**.

```
table.rows : Array[Array[Scalar]]        the stored form
  -> Array[Array[Scalar]]                transposed copy in materialise_source
  -> validity pass over Array[Scalar]    column_from_scalars, pass 1
  -> typed FixedArray fill               column_from_scalars, pass 2
```

**Three passes over every cell, not two.** This note originally said two; reading
`column_from_scalars` showed a validity scan before the type-dispatched fill, so the stored form
is converted, scanned, then filled.

Building each typed column directly from `table.rows` would remove one copy *and* fold the
validity check into the fill, because a null is visible at the same moment the value is read.

The cost is that it means writing a per-type transpose (`Int32`, `Int64`, `Double`, `Bool`,
`Varchar`, `HugeInt`, `Decimal`, temporal) where `column_from_scalars` already encodes those
cases once. Duplicating them is how two type-switch tables drift apart, so do it by extracting the
fill logic from `column_from_scalars` rather than writing a second copy.

### The literal is materialised as a full column, and that is the bottleneck

`eval_bound`'s `BLiteral` arm builds

```
column_from_scalars(type_, Array::make(rel.row_count, value))
```

so `a > 50000` allocates **100 000 copies of 50000** and fills a typed array from them before
the comparison runs. `a % 3 = 0` does it twice: once for the 3, once for the 0.

This was found by trying to make the read path cheaper and measuring almost no change (1-2%),
which ruled out the conversion and pointed here. A cached typed-column experiment was written,
measured and reverted for that reason.

The fix is to keep the literal a scalar: in `BBinary`, when one operand is `BLiteral`, evaluate
only the other side and loop over its typed array with the constant, flipping `Lt`/`Gt` when the
literal is on the left. The existing `binary_column_fast` cannot help, because it runs *after*
both operands are already columns -- the allocation has happened by then.

Expected gain: the predicate is most of the remaining 4.1 ms, and this removes an allocation per
literal per query.


### Rejected twice: caching typed columns per table

Building the typed columns at insert time and slicing them on read was tried in round 89 (1-2%,
reverted) and again in round 96 after the literal work changed the balance: filter_gt 6% faster,
filter_count 16% slower, scan_count 12 us versus 7. Reverted both times.

The reason is measurable. `Column::slice` copies the array, so a read still walks n elements, and
the cache adds an O(n) build on every insert. Conversion was never the cost once literals stopped
being materialised -- reading one `Scalar` per cell is, and copying typed cells costs about the
same as reading them.

So the next step is **not** a cache. It is storage that never held rows in the first place.

### Why the SQLLogicTest refusals cannot be widened right now

80 of the 92 refusals report `parse: unexpected trailing input`, and the sample queries all look
like `SELECT approx_quantile(x, 0.5) FROM (VALUES ...) v(x)`. That points at the derived table, so
three probes were parsed directly:

```
select x from (values (1), (2)) v(x)                  parsed
select x from (values (1.5::decimal(4,1))) v(x)       parsed
select 1 from integers;                               parsed
```

All three parse. The derived table, the `::` cast and the trailing semicolon are supported -- the
lexer has recognised `::` as a cast token and `parse_postfix` consumes it.

The difference in the failing queries is the **function call**: an unknown name parses as a column
reference, so the `(` after it is trailing input. The refusals are missing scalar and aggregate
functions (`approx_quantile`, `quantile_cont`, `log`, `coalesce`, ...), and `COUNT(DISTINCT ...)`.

So item 11 cannot be widened by fixing the harness or the parser. It needs SQL functions, which
the current policy freezes until items 6, 8 and 9 are done -- or a different selection of `.test`
files that exercises features this engine already has.

**Update: the prediction was right, and one of those functions has landed.** A LIST logical type
with list literals, typed list storage and DuckDB-compatible rendering made it possible to port
DuckDB 2.0.1's `equi_width_bins` for INTEGER/BIGINT, DOUBLE, DATE and TIMESTAMP. That moved the
ingested ratio from 80/173 to 144/173 (mismatch 4 -> 0, refused 89 -> 29). The two
`unnest(equi_width_bins(...))` steps are the only binning steps still refused, because this
engine has no set-returning function path; every other refusal is unchanged. The remaining
`scalar function` bucket is `approx_top_k`/`list_sort`, which need LIST aggregates and sorting
rather than the type itself.

### Streaming ORDER BY: attempted, blocked on bound sort keys

`Database::stream` supports `GROUP BY` by computing the whole result on the first pull and slicing
it, so extending the same treatment to `ORDER BY` looked mechanical. It is not:

- the streaming path uses the **reference** primitives (`build_source`, `apply_filter`,
  `apply_order_by`), which take raw AST `OrderKey` values
- `apply_order_by` expects keys that have already been bound, because the materialising path binds
  them in `plan_select`

So the streaming path raises `Binder` as soon as a sort is involved. Two ways forward, both
shapes of work rather than one-line fixes: bind the keys inside the streaming path, or have the
blocking branch delegate to the reference executor for the whole statement, which returns a
`QueryOutput` that would need converting back to a `Relation`.

The attempt was reverted; the refusal (`streaming ORDER BY`) is correct until one of those is
done. The lesson is the same one the derived-table probe taught: a supported-looking shape is not
the same as a supported path.

### Item 6: why the cache may be the ceiling of this representation

The typed-column cache removes the read cost. Removing the *representation* -- one `Scalar` per
cell in `Table.rows` -- is a different change, and two measurements suggest it may not pay on its
own:

- `Column` is backed by `FixedArray`, which cannot grow, so appending an inserted row means
  rebuilding that column: O(table) per INSERT, the same quadratic the cache already avoids by
  rebuilding lazily.
- Storing growable typed arrays and converting to `Column` on read costs an O(n) copy, and a copy
  was measured as no cheaper than reading `Scalar` cells.

A safe incremental version was looked for and does not exist. Adding `offset` and `length` to
`Column` with every offset zero changes no behaviour and proves nothing; the moment `slice`
returns a non-zero offset, all 22 sites that index `values[i]` become wrong **silently**, because
nothing about an offset is visible to the compiler. So it is one change or none.

And the payoff may be small: full reads already avoid a copy (the cache returns the column
itself), so views would only help **partial** reads -- and `LIMIT 10` over 100 000 rows is already
6 us. If item 6 is worth doing, it is for memory and for future vectorised operators, not for the
benchmark numbers in this file.

So the next step is not "move the cache into the table". It is a column representation that
supports **views** -- offset and length over a shared buffer -- so a read is neither a copy nor a
per-cell variant match. That is the change item 6 is actually asking for, and it is larger than
anything merged so far.

## A contradiction in the plan itself

Item 11 asks for wider SQLLogicTest ingestion. Four directories were searched and yielded zero
compatible files, because the rest of DuckDB's suite needs `range()`, `EXPLAIN`, `PRAGMA`,
`SET`, nested types and functions this engine does not have.

So item 11 can only advance by **implementing SQL features** -- but the governing policy freezes
feature expansion *until the correction plan, item 11 included, is complete*.

```
item 11 needs features  ->  features are frozen until item 11 is done
```

That is a circular dependency in the plan, not a lack of effort. Resolving it is a decision for
whoever owns the plan, and there are two honest options:

1. **Narrow item 11** to "ingest what the engine supports, and report the denominator honestly",
   which is what it does today, and mark it done on that definition.
2. **Scope the freeze** to exclude the specific functions item 11 needs, treating test coverage
   as part of the correction work rather than as expansion.

Either is defensible. Continuing to hold item 11 at "partial" while forbidding the only work that
would complete it is not, because it makes the completion condition unreachable by construction.

## Before starting item 6, decide whether it is worth doing

Three measurements make this a question rather than a task list entry:

1. **Full reads already avoid a copy.** The typed cache returns the column itself, not a slice,
   so a view would only help *partial* reads -- and `LIMIT 10` over 100 000 rows is 6 us.
2. **There is no safe partial migration.** With every offset zero the change is a no-op that
   proves nothing; with one non-zero offset the 22 direct-indexing sites are silently wrong,
   because the compiler cannot see an offset.
3. **The risk sits on the exact-numeric path.** `ColumnData` is what items 2 and 3 guarantee;
   a half-migrated representation is where 128-bit integers and exact decimals would rot.

So the honest framing is: item 6 buys **memory** and future vectorised operators, not the numbers
in `BENCHMARKS.md`, and it costs a 22-site change that cannot be verified incrementally. Whether
that trade is worth a day is a plan-level decision, and it should be made before the work starts
rather than discovered halfway through.

## Item 6, final step: remove the legacy row storage

View slices are merged (#195): `Column` has `offset`/`length`, `slice` is O(1), and every helper
is offset-aware. What remains is requirement 10 -- `Table.rows` is still the authoritative
full-table representation, with typed columns cached over it.

The nine places that read `table.rows`:

| Site | Use |
|---|---|
| `database.mbt:250` | INSERT appends a row |
| `database.mbt:357` | reference path transposes all rows |
| `physical.mbt:350` | `count(*)` fast path takes the row count |
| `plan.mbt:32` | `PlanSource::row_count` |
| `plan.mbt:435,446,448` | materialising a table |
| `stream.mbt:50,66` | streaming reads rows by index |

Shape of the change: `Table` keeps `typed : Array[Column]` as the storage plus a **bounded
`pending` buffer** of rows inserted since the last read. INSERT appends to `pending`; the first
read merges `pending` into `typed` and clears it. That removes the full-table row copy -- the
thing being removed -- while keeping insert cost O(inserted) instead of the O(table) rebuild that
made batched loads quadratic.

`stream.mbt` is the awkward site: it reads rows by index, so it needs a scalar accessor over typed
storage (`Table::row_at(i)`) built from `value_at`, which is slower per row than the array read it
replaces. Since the streaming path is the one that must not materialise, this needs measuring
before it is assumed acceptable.

## Compatibility phase: what moved, and what did not

| | start | now |
|---|---|---|
| pass | 36 | 75 |
| judged | 129 | 173 |
| skip | 128 | 84 |
| mismatch | 5 | 4 |

Two structural statements -- `CREATE TABLE AS SELECT` and `INSERT ... SELECT` -- account for
seventeen of those passing steps. Eleven scalar functions, `range()`, `typeof` and date literals
added capability and moved **none** of the counts, because the steps that use them also need
constructs the engine still lacks. Before starting the next function, ask which chain it closes.

### Traps paid for in this phase

- `0.5` is a **DECIMAL** literal here, by design: match on the literal's value, never assume Double.
- `cast_scalar(value, from_type, to_type)` takes three arguments and **raises**; parse helpers
  report through `p.fail`, so a cast there must be avoided or contained.
- A function appended at end-of-file has no trailing `///|`, so a patch script looking for one
  raises and changes nothing. Run `python3 patch.py; echo EXIT=$?; grep -c new_symbol`.
- The parser had no lookahead; `Parser::peek_at` exists now and is what keeps a column named
  `date` working while `DATE '...'` is recognised.

### Next candidates, with their real cost

| Item | Size | Note |
|---|---|---|
| `approx_top_k` | large | needs an `ORDER BY` inside the call; `arg_max`/`arg_min` landed on the two-argument route |
| `GROUP BY <expr>` | medium | planner work, not a function |

**Update:** `CREATE SEQUENCE` + `nextval`/`currval` landed without threading a context; see the
note under "The context-threading change cannot land on its own".

## The remaining three items are one architectural gap, not three features

Attempting `arg_max` established this, and it cost a round to learn:

| Item | Needs | Where it is missing |
|---|---|---|
| `arg_max` / `approx_top_k` | the **relation**, to evaluate the key expression | `eval_aggregate` receives only the argument column and group rows |
| `CREATE SEQUENCE` / `nextval` | the **database**, for per-row sequence state | the scalar registry is pure and receives no handle |
| `subquery in FROM` | a **plan node** for a derived relation | the planner has no derived-relation node (landed without one; see below) |

The first two are the same missing thing: an evaluation context threaded explicitly instead of each path
receiving only the pieces it happened to need. `quantile_cont` worked because it needed only the
argument column, which is why it landed while these did not.

**Update:** `arg_max`/`arg_min` landed without threading the relation into `eval_aggregate`.
`execute_aggregate` already held the relation, so it evaluates the key expression once there --
exactly as it already evaluated the argument column -- and threads the resulting key *column* in.
The payload sits on `Aggregate.extra`, not on `AggFunc`. `approx_top_k` remains open because it
needs `ORDER BY` inside the call, which this route does not add.

**Update:** `subquery in FROM` landed without a new plan node. `PlanSource` already had
`SourceRelation` -- an already-materialised relation -- so a derived table is planned and executed
once inside `build_plan_source` and becomes that relation; the outer query then runs unchanged.
The reference route materialises it the same way through its own primitives, so it still witnesses
the whole query instead of delegating the inner one to the plan.

Also established: `AggFunc::ArgMax(Expr)` does **not** compile -- an `Expr` payload inside the `Expr`
enum needs a trait the enum does not carry. `quantile_cont` sidestepped this by carrying a `Double`
percentile; `arg_max` cannot, because its second argument is itself an expression.

So the next structural move is to pass a context down (relation for aggregates, database for scalar
evaluation) rather than to add another function. Two of the three items become tractable at once.

## Why `AggFunc::ArgMax(Expr)` cannot exist

`ast.mbt:47` derives it explicitly:

```moonbit
#derive(Eq, Debug)
pub(all) enum AggFunc { ... }
```

So any payload in `AggFunc` must implement `Eq` and `Debug`. `Double` does, which is why
`QuantileCont(Double)` compiles. `Expr` does not implement either, which is why
`ArgMax(Expr)` does not -- and adding those traits to a recursive enum is not a small change.

The alternatives, with their real cost:

| Approach | Cost |
|---|---|
| `Aggregate` gains `extra~ : Array[Expr]` | 28 construction sites; the general fix, also serves `approx_top_k` |
| implement `Eq`/`Debug` for `Expr` | touches every variant of a recursive enum |
| store the key as an index into the select list | fragile, and hides the expression from the binder |

The first is the honest one: one field, and the compiler enumerates the sites. It is also what the
`quantile_cont` shortcut avoided rather than solved -- that function needed a scalar, not an
expression, so a payload was enough.

**Update:** that approach was taken, with `extra~ : Expr?` rather than `Array[Expr]` because
`arg_max`/`arg_min` take exactly one extra expression. It touched 5 construction sites and 2
exhaustive patterns, not 28: the compiler enumerated them. `AggFunc::ArgMax(Expr)` is still
impossible, exactly as this section says; the expression sits on `Aggregate` instead.

## Tests written beside an implementation only test that implementation

`parse_timestamp_literal` required exactly `YYYY-MM-DD HH:MM:SS` for four months of this project's
history, and every test passed, because the only inputs tested were the format the code accepted.
DuckDB also accepts `TIMESTAMP '1992-01-01'` (midnight) and `'2024-06-22 9:00:00'` (one-digit
hour); both were refused as malformed.

What found it was the **generated unsupported list**, which reports the engine's own refusals
against DuckDB's files rather than against my expectations. The lesson is not "write more tests" --
it is that a test suite and its implementation share an author and therefore share blind spots. The
external oracle is the only thing that does not.

Corollary for the remaining work: when `arg_max` or `nextval` is implemented, the differential and
SQLLogicTest numbers are the check that matters, not a hand-written test that covers the cases the
author happened to think of.

## The context-threading change cannot land on its own

`--deny-warn` treats an unused parameter as a warning, and CI fails on warnings. So threading `rel`
into `eval_aggregate` as a standalone prerequisite refactor **breaks the build**: nothing consumes
it yet.

The change must therefore land together with `arg_max` -- one commit that adds the parameter, the
consumer, and the tests. Anyone planning this as two easy steps will hit a red build on the first
one and conclude the gate is in the way, when the gate is correctly insisting that a parameter
exists only when something uses it.

Same for the database handle that `nextval` needs: it lands with `nextval`, not before.

**Update:** `CREATE SEQUENCE` + `nextval`/`currval` landed without a database handle reaching
the evaluator. The catalog entry (`Sequence`, carrying `mut last_value`) lives on `Database`;
`plan_select` and the reference path run a resolution pass that replaces `nextval('name')` with
`Expr::SequenceCall(sequence, advance)`, so the bound node carries the object it must advance
and `eval_bound` still takes only `(relation, expr)`. Nothing was threaded into
`eval_aggregate` for this, and the scalar registry stays pure: it now refuses `nextval` and
`currval` by name instead of reporting them as unknown functions.

Two execution decisions changed with it. A sequence advances once per *evaluated* row, so an
expression containing one is volatile: the optimizer no longer pushes a LIMIT below a projection
that advances a sequence, and the bounded executor reads a filter's whole input instead of
re-reading overlapping prefixes. Both rewrites are invisible for pure expressions and would have
made the optimized and unoptimized plans disagree about the state they leave behind.

Effect on the numbers: judged 154 -> 161, pass 58 -> 65, skip 103 -> 96. The 31 steps that were
skipped after `CREATE SEQUENCE seq;` are now judgeable until `CREATE TABLE intervals(itvl
INTERVAL)` diverges, which accounts for 24 of them; the other 7 pass. The refusal list lost
`parse: expected TABLE` and gained `parse: unknown type name 'INTERVAL'`.

**Update (INTERVAL, stacked on the sequence branch).** `INTERVAL` is now a logical type with
DuckDB's three independent `months`/`days`/`micros` fields; its text forms (including `@`,
`ago`, `INTERVAL 1 DAY` and time-only input) parse exactly or are refused, storage is
`ColumnData::Interval`, and rendering matches DuckDB 2.0.1. Arithmetic, comparison, casts
from it and `AVG` over it raise `NotSupported` rather than producing a value by an unverified
rule. Effect: judged 161 -> 173, pass 65 -> 75, skip 96 -> 84, unsupported 92 -> 94. The 24
skips after `CREATE TABLE intervals(itvl INTERVAL)` fell to 9; the two `AVG(INTERVAL)` steps
are now judged and refused with a named feature instead of being skipped. The remaining nine
begin at `CREATE OR REPLACE TABLE ... range(DATE, DATE, INTERVAL 1 DAY)`, which needs temporal
range and (later in the same file) `TIMETZ`, not the interval type.

Two separate blockers sit behind those queries. The corpus generator splits expected values on
all whitespace, so any value containing a space (every interval and timestamp average in
`test_avg.test`) is recorded as several rows; that must be fixed in
`scripts/generate_slt_corpus.py` before such a query can pass. And DuckDB's `AVG(INTERVAL)`
does not use plain fieldwise truncation: `1 second / 3` comes back as `00:00:00.333334` and
`1e6 microseconds / 6` as `166670`, a rounding rule that was measured but not derived.

## `approx_quantile` is exact here, and that is a visible deviation

DuckDB's `approx_quantile(x, p)` is a **t-digest sketch**. Its contract is an approximate
quantile: it is fast and bounded in memory, and the value it returns is allowed to differ from the
exact quantile. That is what the name promises.

This engine returns the **exact** quantile instead: it sorts the group and interpolates at `p`,
which is exactly `quantile_cont`'s definition. Three consequences, all deliberate:

- The answer is never *worse* than DuckDB's under the name's own contract -- an exact value is
  within any error bound a sketch promises -- but it is **not the sketch's value**. A caller
  comparing against DuckDB's `approx_quantile` output, or relying on the sketch's behaviour under
  ties or on its memory bound, must not assume the two agree.
- The cost is DuckDB's cost of `quantile_cont` (sort the group), not the sketch's O(n) sampling.
  The name says "approx"; the price is the exact one.
- The result keeps the argument's **type**, as DuckDB's does: `approx_quantile(decimal_col, 0.5)`
  is a DECIMAL, not a DOUBLE. That is why DECIMAL is routed here rather than through
  `quantile_cont`, whose declared type is DOUBLE.

Where an interpolated percentile has no value of the argument's type -- two *distinct* DECIMAL
neighbours and a percentile between them -- the call is **refused** rather than rounded:
`approx_quantile` over `1, 2` as DECIMAL(1,0) has no DECIMAL answer at that scale. Equal
neighbours are exact and are returned.

Refused, and named as such in the generated list rather than as a parser error:

| Query shape | Why |
|---|---|
| `approx_quantile(x, [p1, p2])` | returns a LIST; the engine has no LIST type |
| `approx_quantile(x, p)` over a non-numeric type | the exact quantile needs an order this engine does not have for that type yet |
| `approx_quantile(x, p)` where the interpolation is not representable | rounding would be a wrong value |

`arg_max(v, k, n ORDER BY ...)` and `min(v, n)` / `max(v, n)` stay refused, each by name in the
generated list: they return a LIST of n values, and DuckDB's own order for `arg_max_n` is not a
rule this engine can reproduce (equal keys come back in the reverse of the ORDER BY sequence), so
approximating it would be a wrong value rather than a missing feature.

## `approx_top_k` is exact here, and that is a visible deviation

DuckDB's `approx_top_k(value, k)` is a **SpaceSaving sketch**. Its contract is an approximate
answer with an error term, and its tie order follows the sketch's internal table. This engine
counts every value and returns the **exact** top k:

- Nothing is evicted, so there is no error term. The values returned really are the k most
  frequent, and a caller comparing against DuckDB's sketch output must not assume they agree.
- Ties are broken by **first occurrence** in the aggregate's input. When the call has its own
  `ORDER BY`, that clause orders the input, so it decides *which* values win a tie as well as the
  order they are returned in. That is the one place this engine's tie rule is DuckDB-compatible by
  construction rather than by luck.
- `k` is validated where DuckDB validates it: a constant integer with `0 < k < 1000000`, refused
  with DuckDB's own wording (`k value must be > 0`, `k value cannot be NULL`, ...).
- A group with no non-NULL value returns NULL, not an empty list.

The cost is O(distinct values) memory per group instead of the sketch's bounded table. The name
says "approx"; the price is the exact one. Stated in `src/engine/ast.mbt`
(`AggFunc::ApproxTopK`), in `src/engine/aggregate.mbt`, and pinned by
`src/engine/ordered_aggregate_wbtest.mbt`.

## Ordered aggregates: which clauses are honoured, which are refused

`agg(args ORDER BY expr [DESC])` parses with the clause attached to the aggregate, never to the
enclosing SELECT. What the clause can do depends on the aggregate:

| Aggregate | `ORDER BY` inside the call |
|---|---|
| `approx_top_k` | honoured: it decides count ties, so it changes the answer |
| `count`, `min`, `max`, `quantile_cont`, `approx_quantile` | accepted, provably a no-op |
| `sum`, `avg` over an exact type | accepted, provably a no-op (integer addition is associative) |
| `sum`, `avg` over `FLOAT`/`DOUBLE` | refused by name: floating-point addition is not associative |
| `arg_max`, `arg_min` | refused by name: ties keep the first row in scan order |
| any aggregate with `DISTINCT` | refused by name: DISTINCT keeps rows by value in scan order |

An aggregate nested inside a scalar expression (`list_sort(approx_top_k(x, 2))`, `abs(sum(x))`)
is lifted out: each aggregate is evaluated once per group, bound to a placeholder column, and the
enclosing expression is evaluated over a one-row relation holding those columns. `sum(x) + 1`
therefore reaches the real remaining gap -- only 64-bit integer arithmetic exists, and SUM over an
integer column is HUGEINT -- and is refused with that name instead of a blanket refusal.

The deviation is stated in `src/engine/aggregate.mbt` (`AggFunc::ApproxQuantile`), in
`src/engine/ast.mbt`, and pinned by `src/engine/quantile_wbtest.mbt`.

Effect on the numbers, isolated by reverting only this change in a copy of the tree:
pass 75 -> 80, unsupported 94 -> 89, mismatch 4 -> 4 (unchanged), skip 84 -> 84 (unchanged). The
five steps are the ones in `approx_quantile_decimal_scalar.test` that do not also ask for a LIST;
`typeof` had to be implemented for two of them, and it is now answered at bind time from the type
the binder already decided.

## Derived tables: what the refusal was hiding

`FROM ( SELECT ... ) [AS] alias [(col, ...)]` is now `FromSource::SubqueryRef`. It needed no new
plan node: `PlanSource` already carried `SourceRelation`, so the planner executes the inner SELECT
once, renames its output columns to the alias list, and the outer query reads it like a table.
Both the plan route (`build_plan_source`) and the reference route (`build_source`) materialise it
with their own primitives, so the reference route remains an independent witness. `Database::stream`
treats it as a blocking source and emits the computed relation in chunks rather than refusing it.

Refused by name, never guessed at:

| Query shape | Why |
|---|---|
| `FROM LATERAL (SELECT ...)` | a correlated source: each row may read sources to its left |
| `FROM ((SELECT ...))` | redundant parentheses; which level owns the alias would be a guess |
| `t(a)` against a two-column query | the column-alias count must match the inner width |

The inner query is planned against its own FROM clause only, so a reference to an outer column
fails to bind. That is an explicit error, not one result per outer row; this engine has one FROM
source per query, so there is no honest correlated case to implement yet.

Measured effect on the ingested ratio, native target:

```
before  judged=173 pass=144 mismatch=0 unsupported=29 skip=84
after   judged=173 pass=144 mismatch=0 unsupported=29 skip=84
```

The `subquery in FROM` bucket (3 steps) is gone, but **pass did not move**, and the reason matters
more than the count: all three statements now parse their FROM clause and fail on something else
inside the inner query. Two need `ORDER BY` inside `approx_top_k(...)`; the third needs a window
function's `OVER (ORDER BY ...)`. Both are the same parser gap, which is why `parse: expected )`
moved 5 -> 8. Ordered aggregates are **not** implemented at this commit, so the premise that these
statements were blocked only by the derived table was wrong. They are now refused for what they
actually need, which is the honest ordering for the next increment.

## Window functions: the architecture, the subset, and the refusals

Window functions are implemented as ONE operator with the clause modelled as data, not as
special cases for the two statements that needed them.

**What the window node carries.** `Expr::Window` holds `func` (`row_number`, `ntile`, the
ranking family, `lag`/`lead`, `fill`, or an aggregate), `arg`, `filter`, `partition_by`,
`order_by`, `frame`, and `lag`/`lead`'s `offset` and `default_value`. `frame` is a `WindowFrame` struct with
four separate parts -- `mode` (`ROWS`/`RANGE`/`GROUPS`), `start` and `end` `FrameBound`
(`UNBOUNDED PRECEDING`, `n PRECEDING`, `CURRENT ROW`, `n FOLLOWING`, `UNBOUNDED FOLLOWING`) and
`exclusion` (`NO OTHERS`, `CURRENT ROW`, `GROUP`, `TIES`). The parser reads every one of those
into data; the binder refuses the parts this engine cannot compute, naming them; the executor
has exactly one rule per part.

**The two routes.** The planner lifts every window call out of the select list into a
`PWindow` node that appends one column per call (the select list then refers to that column by
a placeholder name), and `PhysicalWindow` computes it. The AST-walking reference path lifts the
same calls with the same rewrite and computes them with the same operator over the relation IT
built. Sharing the operator is deliberate, like `execute_aggregate`: two implementations of one
frame rule would be two answers, and the witness needs the reference path's own rows and order,
not a second frame rule. Everything around the operator -- FROM, WHERE, projection, ORDER BY,
streaming -- stays independent.

**The semantics, as implemented.**

| Part | Implemented | Rule |
|---|---|---|
| Partition | yes | one window per distinct `PARTITION BY` key; NULL keys group together; frames never cross a partition boundary. No clause means one partition over the whole input. |
| Ordering | per function | `row_number`, `ntile` and `lag`/`lead` require it (they step through the order); `fill` requires exactly one key (it is the interpolation coordinate); `rank` and the frame aggregates need none, because without one every row is a peer and the default frame is the whole partition. The sort is the stable merge sort the query's own ORDER BY uses, so ties keep input order. |
| Frame mode | `ROWS`, and one `RANGE` interval | `ROWS` bounds count rows around the current row. `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` -- DuckDB's default frame when an ORDER BY is written -- ends at the current row's PEER GROUP (rows equal on every ORDER BY key, NULLs equal to each other) and is implemented; a `RANGE` bound that offsets by a value is refused by name. |
| Frame bounds | all five forms | positions are computed as offsets from the current row and CLIPPED by the partition's edges -- `5 FOLLOWING AND 10 FOLLOWING` near the end of a partition is EMPTY, not one row. A frame may end before it starts (empty), which DuckDB also answers. |
| Exclusion | `CURRENT ROW` only | removes the row being computed from its own frame; it removes the POSITION, so it applies even when FILTER would have dropped that row anyway. |
| FILTER | yes | removes rows from the aggregate's input after the frame selected positions. |
| row_number | yes | partition-relative, 1-based, BIGINT; the frame clause is accepted and ignored, which is what SQL defines and what DuckDB answers. |
| rank / dense_rank | yes | 1-based over PEER GROUPS (rows equal on every ORDER BY key, NULLs equal to each other); `rank` leaves gaps after a tie, `dense_rank` does not. BIGINT; the frame clause is ignored. |
| percent_rank / cume_dist | yes | `(rank - 1) / (rows - 1)` and `(rows up to and including the peer group) / rows`, DOUBLE; a one-row partition answers 0 rather than dividing by zero. |
| lag / lead | yes | the argument value `offset` rows away inside the partition (`offset` defaults to 1, is evaluated PER ROW, may be negative or NULL, and NULL answers NULL); outside it, the `default_value` cast to the argument's type, or NULL. BIGINT offset, argument-typed result. |
| fill | yes | linear interpolation of NULLs between the surrounding non-NULL values, with the single ORDER BY value as x; both ends EXTRAPOLATE from the last two anchors, a NULL ordering value is not a coordinate, and the interpolated value converts back by the argument type's own rule (see below). |
| Window aggregates | `count`, `sum`, `min`, `max`, `avg`, `any_value`, `stddev_pop`, `product`, `fsum`, `favg`, and `list`/`array_agg` | computed by the same `eval_aggregate` the grouped path uses, over the frame's row indices, so an empty frame gives COUNT 0, SUM/MIN/MAX/AVG NULL and LIST NULL (not `[]`). `list`/`array_agg` are ONE aggregate under two names, and their element order is the window's ordering. `fsum`/`favg` keep the compensated (Kahan-Babuska-Neumaier) state per frame, so a window segment tree can be combined without losing the correction. |
| Named windows | yes | `WINDOW w AS (...)` may appear after HAVING and may define several windows; `w2 AS (w ORDER BY i)` copies an earlier definition and may add the clauses it does not have (`w` is resolved left to right, case-insensitively). `OVER w` uses a definition as written and `OVER (w ...)` copies it. The parser substitutes the definition into the call, so a parsed statement is the one the writer would have got by writing the clauses out. DuckDB's copying rules are enforced as Parser errors: a framed definition cannot be copied at all, and a base's `PARTITION BY`/`ORDER BY` cannot be overridden. The clause's scope is the select list, as in DuckDB -- a name written in ORDER BY or in a nested query is `window "w" does not exist`. |

**Refused by name, never guessed at** (all checked by tests, with the error category):

| Form | Why |
|---|---|
| `GROUPS`, and a `RANGE` bound that offsets by a value | both are measured in PEER GROUPS -- rows equal on the window's ORDER BY. The one `RANGE` interval whose end needs no value arithmetic (the prefix through the current row's peer group) IS implemented; a `GROUPS` bound counts groups by number, and an offset `RANGE` bound needs an arithmetic over the key, which this engine has not established. |
| `EXCLUDE GROUP`, `EXCLUDE TIES` | need peer groups for the same reason. |
| `row_number`, `ntile`, `lag`/`lead` or `fill` with no `ORDER BY` | they step through (or interpolate along) an order, and without one it would be whatever the scan returned. |
| `arg_max`, `arg_min`, … over a window | two-argument aggregates are not implemented as window functions; the refusal names the function. |
| `DISTINCT` inside a window aggregate, `ORDER BY` inside a window aggregate, an aggregate inside one, a two-argument aggregate as one | each would add a second ordering or a second level of aggregation this operator does not have. |
| `FILTER` on a plain aggregate (no `OVER`) | valid SQL, but the grouped aggregate path has no slot for it; the refusal says so instead of dropping the predicate. |
| a window in WHERE, or beside `unnest` | a window is not a per-row scalar, and `unnest` changes the number of rows a window would read; the planner and the reference path use the same refusal. |
| a window in GROUP BY | a group key is evaluated before any window exists over the groups; the binder refuses the node there by name. (A window in the SELECT list of a grouped query IS supported, over the grouped rows.) |
| impossible frame bounds (`UNBOUNDED FOLLOWING` as a start, `1 FOLLOWING AND 1 PRECEDING`, …) | rejected at parse time with DuckDB's reading and the same Parser category. |

**Named windows, measured.** `WINDOW` is a naming device, so the parser substitutes each
definition into the `OVER` calls that name it and nothing downstream knows a name was written.
The rules are DuckDB's own, checked on 2.0.1 and pinned by tests: definitions resolve left to
right and match case-insensitively, `OVER w` uses a definition as written while `OVER (w ...)`
copies it, a copied definition that carries a frame clause is the Parser error
`cannot copy window "w" because it has a frame clause` (even with no extra clauses written), and
a copy may only ADD the clauses the base does not have (`Cannot override ORDER BY clause of
window "w"`). The clause's scope is the select list, as in DuckDB: a name written in ORDER BY or
in a nested SELECT is `window "w" does not exist`. `favg` was added as a window aggregate
alongside `fsum`; the corpus step named both.

Measured: SQLLogicTest pass 8144 -> 8145, unsupported 393 -> 392, mismatch 0, skip unchanged.

**Two visible differences from DuckDB, both deliberate.**

1. **Row order.** A window adds a column; it does not reorder the relation. DuckDB's window
   operator happens to emit rows in the window's ordering, so its output order differs. Row order
   without an `ORDER BY` carries no SQL guarantee, and both corpus statements sort explicitly.
   The consequence worth knowing: `... LIMIT n` with no `ORDER BY` can select a different
   (equally arbitrary) subset than DuckDB. Pinned by a test.
2. **Ties.** A stable sort means ties in the window's ORDER BY keep input order. DuckDB 2.0.1
   answers the differential cases the same way, but SQL leaves tie order unspecified, so the
   corpus cases use small inputs whose expected value also follows from the stable rule.

**Measured.** `SQLLOGICTEST` before windows: judged 191, pass 183, mismatch 0, unsupported 8.
After: judged 191, pass 185, mismatch 0, unsupported 6 -- the two statements that were refused
as `parse: expected )` now run and both answer what libduckdb 2.0.1 answers (`[b, b, b]` and
`12`). The hand-written differential corpus grew 61 -> 71 cases with ten window cases whose
rows were recorded from pinned libduckdb 2.0.1 (C API, not the CLI, because the installed CLI is
2.0.0), and all 71 pass. The chunk-size independence test runs every corpus case at vector
sizes 1, 3, 7 and 64 against 2048, and a window-specific test does the same for partitions,
frames and EXCLUDE CURRENT ROW.

### Windows over grouped rows, and the rank/positional/fill extension

DuckDB evaluates window functions AFTER grouping, over the grouped rows. That order is now
implemented with the same two operators: a grouped query with windows lowers to
`PWindow(PAggregate(...))`, where the aggregate stage computes one column per group key and per
aggregate expression needed by the select list AND by the window clauses, and the window
operator then runs over that relation. The select list and the window clauses are rewritten to
read the grouped columns, so `sum(sum(v)) OVER ()`, `rank() OVER (ORDER BY sum(v))` and
`lag(sum(v)) OVER (ORDER BY sum(v))` all see the grouped rows. `GROUP BY ALL` is parsed as a
clause of its own and infers its keys from the select list with DuckDB's rule: an item that
binds a column outside an aggregate becomes a key; an item with both an aggregate and a free
column is `Cannot mix aggregates with non-aggregated columns`; a window item with a free column
is `Cannot group on a window clause`. Those are REJECTIONS (Binder), which is what the corpus
records. The reference path builds its own grouped relation and runs the same shared window
operator over it, so the witness covers the new order too.

The rank family is one peer-group scan per partition: `rank` is the group's first position plus
one, `dense_rank` its ordinal, `percent_rank` and `cume_dist` the two ratios. `lag`/`lead`
carry their offset and default as separate fields, evaluated per row. `fill` follows DuckDB's
`WindowFillExecutor` rule, read out of the pinned source and then checked against the library:
interpolation inside [0, 1] truncates toward zero for the integers, extrapolation rounds
half-to-even for them, HUGEINT goes through exact 128-bit subtraction and a checked add (the
third corpus case is that overflow), and FLOAT/DOUBLE interpolate in floating point. A NULL
ordering value splits the run and is never filled. DECIMAL, the unsigned integers and the
temporal types are refused by name because their interpolation rules were not derived here.

Measured: SQLLogicTest pass 2396 -> 2407, unsupported 191 -> 180, mismatch 0, skip unchanged.
The eleven steps are all of `group_by_all_window.test` (6), `test_group_by_error.test` (2) and
the three `fill` steps in `test_hugeint_cast_from_floating_bounds.test`. `SUM` over HUGEINT had
to be added for `sum(sum(v)) OVER ()`; it is exact, with a checked 128-bit add.

### Comparing values whose types differ

Three cross-type comparison rules were measured on 2.0.1 and are implemented; the coercion is
decided in ONE place (`comparison_common_type` in `eval.mbt`), so the infix operator, the
quoted-function spelling (`"="(a, b)`) and `IS [NOT] DISTINCT FROM` cannot disagree about what a
pair means. The infix spelling is cast at bind time; the quoted-function spelling evaluates
values and casts them from the bound argument types, because DuckDB would otherwise be told a
DATE payload and a TIMESTAMP payload are the same kind of number.

- **DATE / TIMESTAMP family.** The common type is the FINER unit: DATE < TIMESTAMP_S <
  TIMESTAMP_MS < TIMESTAMP < TIMESTAMP_NS. `DATE '2000-01-02' = TIMESTAMP '2000-01-02 12:00:00'`
  is false, and `DATE '2000-01-01' < TIMESTAMP '2000-01-01 00:00:00.000001'` is true -- casting
  the other way would answer both differently. Two temporal types outside the family (TIME beside
  a DATE, TIMESTAMPTZ beside a local instant) keep the named refusal in the quoted spelling and
  the Binder rejection DuckDB reports for the infix one.
- **STRUCTs of different shape.** The common type is the UNION of the two field lists, by NAME,
  with the LEFT operand's fields first and a field only one side has becoming NULL; NULL sorts
  after every non-NULL field, so `{'a':1,'b':2} < {'a':1}` is true (b is 2 vs NULL). The order
  is observable: `{'a':0,'b':9} < {'b':5,'a':1}` is true because `a` is compared first.
  A name-matched field pair whose TYPES differ still keeps the named refusal -- DuckDB widens
  those with numeric-promotion and VARCHAR rules this engine has not measured.
- **LISTs of different element types, for EQUALITY only.** A VARCHAR element absorbs the other
  side and the lists compare as TEXT: `"="(['a'], [1])` is false, `"="([1], ['1'])` is true and
  `"="([1], ['01'])` is false (a numeric comparison would answer that last one true). ORDERING
  such a pair is DuckDB's own rejection ("Cannot compare values of type INTEGER[] and type
  VARCHAR[] - an explicit cast is required"), which is a Binder error here too.

What stays refused: the SCALAR spelling of the same idea (`1 = '1'`). DuckDB casts the text to
the number there, including its Conversion error for a non-numeric string, and that rule is a
different one from the list rule above -- it would need its own measurement.

Measured: SQLLogicTest pass 8145 -> 8147, unsupported 392 -> 390, mismatch 0, skip unchanged.
The two steps are the two comparison rows of `test_comparison_function_call_types.test`.

### `is_histogram_other_bin`: what the sentinel is

One more refusal was reachable and is now implemented. Against libduckdb 2.0.1 the function
answers whether a value is the sentinel `histogram()` uses for its "other" bucket, and the
sentinel is the **type's maximum**: 127 for TINYINT, 32767 for SMALLINT, 2147483647 for
INTEGER, 9223372036854775807 for BIGINT, 170141183460469231731687303715884105727 for HUGEINT,
18446744073709551615 for UBIGINT, and for DECIMAL(p,s) the largest value the precision holds
(`999.9` for DECIMAL(4,1)). FLOAT and DOUBLE have no sentinel -- even the maximum DOUBLE answers
false -- and neither do VARCHAR, BOOLEAN, DATE, TIMESTAMP, INTERVAL, BLOB or LIST: no value of
those types is the other bin. A NULL value answers NULL.

The rule is desugared in the binder into an equality against the sentinel, because the scalar
registry receives boxed values (127 is an Int whether it came from a TINYINT or a BIGINT) and
the ARGUMENT'S TYPE is what decides the sentinel. SQL's three-valued equality then supplies the
NULL answer, instead of that being a second rule to keep in step.

## Do these next, in this order

1. **A view-based column representation.** `Column` gains offset and length over a shared buffer,
   so a slice is O(1) and a read is neither a copy nor a per-cell variant match. This is the only
   remaining path to item 6, and it is bounded: **22 pattern matches** on `Flat(ColumnData::...)`
   and **13 direct constructions** need to become offset-aware. Three cheaper alternatives were
   measured and are ruled out -- see the item 6 notes above.
2. **Delete or replace the optimizer's only rule.** It is subsumed by the table-backed scan and
   cannot move a benchmark. The off-switch and the equivalence test stay; they are what item 8
   asked for.
3. **Widen SQLLogicTest by implementing SQL functions, not parser work.** Probing showed
   `FROM (VALUES ...) v(x)`, `::DECIMAL(w,s)` and trailing semicolons all parse; the 80 refusals
   are unknown function names (`approx_quantile`, `log`, `coalesce`) and `COUNT(DISTINCT ...)`.
   That is feature work, frozen until item 6 lands.
   The files are **fetchable**: `raw.githubusercontent.com/duckdb/duckdb/v2.0.1/test/sql/...`
   responds, so widening the corpus does not need a network proxy or a checkout. Pick files whose
   setup avoids `range()` and unknown functions, add them under `tests/sqllogictest/`, extend
   `manifest.json`, and re-run `scripts/generate_slt_corpus.py`.
   **Not as easy as it sounds**: listing `test/sql/aggregate/aggregates` at `v2.0.1` shows the
   small files there are `approx_quantile`, `arg_min_max_n`, `bitstring_agg`, `histogram` — all
   unsupported function families. The directories adjacent to the current corpus are mostly the
   ones whose features this engine lacks. Widening needs a broader search (`test/sql/order`,
   `test/sql/types`, `test/sql/aggregate/distinct`) and a content check per file, not a quick
   copy of a few siblings.
   Three directories were checked in this spirit and yielded nothing usable:
   `aggregate/aggregates` (exotic aggregates), `order` (`ORDER BY ALL`, `SET`, nested lists,
   `generate_series`), `aggregate/distinct` (`DISTINCT`, which this engine refuses). The existing
   ten files were chosen *because* they avoid those; the remaining suite is written for a
   full-featured engine.

   So item 11's real blocker is not only the feature freeze: **DuckDB's own tests assume features
   this engine has not implemented**, and the compatible subset is thin. Widening is a search with
   a low hit rate, and each candidate costs a fetch and a read.

## Process lessons that cost real time

- **Conflict resolution by keeping both sides loses functions.** Rebasing two branches that each
  appended helpers silently dropped `build_plan_source` and `materialise_source`; the compiler
  caught it, but only because something referenced them. Resolve hunk by hunk and read the result.
- **Do not push to `main` directly, even to test the gate.** An empty commit reading
  `test: direct push should be rejected` is on `main` because admins bypassed the PR requirement.
  `enforce_admins` is now true and force-push is blocked, so it cannot be removed without a
  bypass.
- **Measure before believing a fix.** Two changes in this session were correct, verified, and
  worthless. Both were reported as such, which is why the fourth attempt was aimed correctly.
- **A skip is not a pass.** `SKIP` in the SQLLogicTest harness is excluded from the ratio and
  reported separately; enabling `query R` turned six skips into real findings.

## Verification commands

```
moon test --target js|wasm-gc|wasm|native
node scripts/conformance.mjs        # regenerates both ratios in CONFORMANCE.md
node scripts/unsupported_report.mjs # regenerates docs/UNSUPPORTED.md
scripts/test_native_matched.sh      # native suite against matching libduckdb headers
node scripts/slt_expectations.mjs --record  # re-pin the per-file SQLLogicTest counts
node scripts/slt_expectations.mjs --render  # re-render the pin (CI drift-checks this)
```

### The SQLLogicTest count pin

The differential test used to assert the corpus counts as four snapshot literals inside
`src/differential/slt_wbtest.mbt`. Every feature branch rewrote those same lines, so every
parallel merge conflicted on them. The numbers now live one row per ingested file in
`tests/sqllogictest/slt_expectations.json`, and `slt_wbtest.mbt` compares them exactly against
the engine's per-file classification. A branch that moves counts in different files now
produces non-overlapping diffs, and the hand-written test file does not change at all.

The two modes are a safety property rather than a convenience. `--record` measures the corpus
on js and rewrites the JSON; it refuses a nonzero mismatch (a wrong answer is a defect, never an
expectation) and a per-file pass drop (no `PASS` becoming `UNSUPPORTED` has ever been honest in
this corpus; `--allow-pass-drop=<file>` names the exact exception and belongs in the commit
message). `--render` is offline: it only renders the JSON, so it cannot invent a number, and
`moon test --update` cannot rewrite the pin because the values are not snapshot literals. CI
re-renders the module and fails on a stale copy, while the test matrix on four targets is the
gate that catches a count that no longer matches the engine.

## Two defects found by scoping item 7 (already fixed, keep them in mind)

**`numeric_rank` returned -1 for HUGEINT and DECIMAL**, so the promotion ladder resolved
`promote_numeric(HugeInt, Integer)` to `Integer` and `promote_numeric(Decimal(10,2), Integer)` to
`Integer`. That was live in arithmetic result typing: `SUM(BIGINT) + 1` was typed 32-bit. Fixed in
#147, with ten assertions that did not exist before -- **no test noticed the bug**, which is why
the fix ships with tests rather than alone.

**Arithmetic over an aggregate is refused.** `select sum(a) + 1 from t` raises
`expression must be a grouping key or an aggregate in a grouped query`. DuckDB supports it, so
this is a real gap, pinned by a test so the boundary is visible. It also blocks the only query
shape that would verify promotion end to end.

## Attempted and reverted: `coerce_pair` in the binder

After fixing promotion, inserting casts between mixed-type operands was tried and **reverted**.

The change was small -- cast each operand to `promote_numeric(lt, rt)` when the types differ --
and it broke a corpus case immediately:

```
case 'compare_int_double': result vs error (expected a result set, actual not_supported)
```

Root cause, isolated afterwards: **`2.5` is not a `Double`.** A decimal literal binds as
`Scalar::Decimal` with type `Decimal(2,1)`, so

```
promote_numeric(Integer, Decimal(2,1))  -> Decimal(2,1)
BCast(BLiteral(1, Integer), Decimal(2,1)) -> cast_scalar(.., Decimal) -> NotSupported
```

and `CAST to DECIMAL` raises `NotSupported` by design, because it was never implemented. The
coercion was therefore asking the evaluator for a cast the engine explicitly refuses.

**Item 7 depends on implementing `CAST` to both DECIMAL and HUGEINT.** Until those exist, any
binder-side coercion between ordinary integers and decimal or huge literals will turn working
queries into errors. That is a real dependency, not a detail: it means item 7 cannot land before
item 2's cast coverage is complete, even though item 2's values are already exact.

## Upstream corpus: cumulative and version-pinned (2026-12-02)

The SQLLogicTest corpus is no longer a fixed set of 10 files. It is 41 files, all byte-identical
to DuckDB `v2.0.1` (commit `8d78114e90a53823803660bf821f6073ac87da8c`), and it grows by adding
files: `tests/sqllogictest/provenance.json` records each upstream path and sha256,
`tests/sqllogictest/cumulative.json` is the append-only step-count record, and the generator
refuses a missing file, a hash mismatch, a removal, or a step-count reduction.

| Metric | Before (10 files) | After (41 files) |
|---|---|---|
| SQLLogicTest judged | 191 | 373 |
| PASS | 186 | 346 |
| MISMATCH | 0 | 0 |
| UNSUPPORTED | 5 | 27 |
| SKIP | 66 | 94 |
| Compatibility (PASS / judged) | 97.4% | 92.8% |
| Execution (judged / steps) | 74.3% | 79.9% |

The compatibility dip is the honest measurement of 22 newly exposed refusals, not a
regression: five INTERSECT/EXCEPT steps, five NTILE steps, three missing scalar functions, and
nine single-case grammar or semantic gaps. `docs/UNSUPPORTED.md` groups every refusal by root
cause and ranks it by cases unlocked; `docs/unsupported.json` carries every case as data.
`docs/handoffs/` turns the highest-value gaps, including four wrong-answer defects found outside
the ingested set, into standalone SQL plus the exact output the pinned DuckDB 2.0.1 returns.

Nothing here changes the recorded regression corpus in `tests/differential/`; the two metrics
are reported side by side in `CONFORMANCE.md` and neither is allowed to move the other.

## Upstream corpus: second expansion (2026-12-02)

Round 1 rejected 68 candidate files because they exposed 159 mismatching steps. Those files were
re-audited against the current engine, together with 88 candidate files in the same directories
that no round-1 audit had covered (156 in all; the list is
`tests/sqllogictest/audit-round2.txt`). The audit is reproducible:

```
python3 scripts/audit_slt_candidates.py --upstream-root <duckdb v2.0.1 checkout> \
    --list tests/sqllogictest/audit-round2.txt --results /tmp/audit-round2
```

It copies the module to a throwaway directory (so it cannot touch the shared `_build/`),
generates its corpus with `scripts/generate_slt_corpus.py`'s own parser, and exits non-zero when
any candidate mismatches. A candidate is only ingested when the audit reports `mismatch=0` and at
least one PASS; a file with nothing but refusals and skips adds no passing evidence.

| Outcome | Files |
|---|---|
| re-audited | 156 |
| ingested (mismatch 0, >= 1 PASS) | 63 |
| clean but no PASS (nothing to evidence) | 27 |
| still mismatching (excluded) | 66 |

Of the 68 previously rejected files, 20 now audit clean (13 ingested) and 48 still have a
mismatch (117 steps). The 88 newly audited files add 70 clean files (50 ingested) and 18
mismatching ones (150 steps). Every one of the 267 mismatching steps stays out of the corpus;
each is either a new handoff under `docs/handoffs/` or named below as a defect the current
handoff format cannot express.

| Metric | Before (41 files) | After (104 files) |
|---|---|---|
| SQLLogicTest judged | 373 | 1967 |
| PASS | 359 | 912 |
| MISMATCH | 0 | 0 |
| UNSUPPORTED | 14 | 1055 |
| SKIP | 94 | 946 |
| Compatibility (PASS / judged) | 96.2% | 46.4% |
| Execution (judged / steps) | 79.9% | 67.5% |
| Recorded regression corpus | 71/71 | 71/71 |

The compatibility drop is the honest measurement of what DuckDB's own tests exercise beyond the
curated set: 1041 newly judged steps are refused, because this engine does not implement
UHUGEINT/BIGNUM, DECIMAL promotion and range checks, interval parsing, most of the string and
regex function family, or SQL-standard aliasing and pseudocolumns. A refusal is not a pass, and
the new files were not filtered by their refusal count. The fixed regression corpus is untouched
and stays 71/71 on js, wasm-gc, wasm and native.

Twenty-eight handoffs were added (`10-*` through `37-*`), each recorded from DuckDB 2.0.1:
GROUP BY ALL, select-list alias in WHERE, NULL arithmetic, implicit comparison coercion,
VARCHAR ordering, CASE truthiness, `replace` over all occurrences, Unicode case and grapheme
length, MIN over VARCHAR, AVG over DATE, HUGEINT cast and rendering, UHUGEINT literals, INTERVAL
parsing and ordering, LIST ordering, DECIMAL promotion, FLOAT/DOUBLE text, VALUES list
inference, COALESCE short-circuiting, `abs(-0.0)`, and eight queries DuckDB rejects but this
engine accepts (integer arithmetic overflow, minimum / -1, CAST range, DECIMAL range, ORDER BY
non-ordinal literal, fractional exponent cast, unary plus on VARCHAR, mixed concat types). The
last eight use a new `-- expect: error` handoff form: the checker verifies that the oracle
rejects the query and that the engine rejects it with a semantic error, not with a
`not_supported` refusal.

Four defect classes are not representable as handoffs and are recorded here instead:

- **`rowid`.** DuckDB exposes `rowid` only on a base table, and a handoff is one query; the
  four upstream files that use it (`coalesce_rowid.test`, `test_is_null.test`,
  `test_least_greatest.test`, `test_scalar_executor.test`) stay out.
- **INSERT validation.** A column-count mismatch and the `DEFAULT` keyword are statement
  errors, not a value query (`test_insert_invalid.test`, `test_big_insert.test`,
  `test_simple_projection.test`).
- **Exact-text equality on numerically equal DECIMAL/FLOAT output.** DuckDB's runner compares a
  numeric result by value, so it accepts `100` for `100.000`; this corpus compares `I` columns
  as exact text, so rows the oracle prints as `100.000` against an upstream `100` stay out. Some
  of the 47 remaining mismatches in `cast_to_decimal.test` are that text difference; the file
  also has genuine range errors, so it is not ingestable either way. This is the documented
  exact-text rule, not an engine answer, and no expectation was relaxed to hide it.
- **Aggregate typing and the `ALL` quantifier.** `AVG` over VARCHAR/BOOLEAN/DATE must be a
  binder error, `SUM(DATE)` must be an error, and `MAX(ALL x)` must parse; the files that mix
  these with a genuine wrong answer (`test_aggregate_types.test`,
  `test_aggregate_types_scalar.test`, `signed_cast_repro.test`) stay out.

The audit also corrected one measurement rule: a BOOLEAN result is compared as a value (`1`/`0`
and `true`/`false` are the same answer), matching DuckDB's own runner
(`test/sqlite/result_helper.cpp`). Eight false mismatches disappeared; no file became ingestable
because of it, so it did not move the corpus. The whitebox test pins the rule.

## Third expansion: the template-placeholder defect, and 104 -> 123 files (2026-12-02)

The third round re-audited the 93 candidate files round 2 left out (66 mismatching, 27 clean with
no PASS). The audit exposed a **harness defect** in the corpus, not a corpus question: 27 of the
31 `parse: unexpected character '{'` refusals were unsubstituted template placeholders --
`{type}`, `{FUN}`, `{val}`, `{datatype}` -- copied out of a `loop`/`foreach` body. DuckDB's runner
expands a loop by substituting `{name}` in the statement text once per iteration
(`LoopReplacement` in `test/sqlite/sqllogic_test_runner.cpp`); the generator had copied the
template line, so the engine was asked a question no engine can answer and the refusal was
counted as a missing feature. **This correction moves a published number**: the
`parse: unexpected character '{'` root cause in `docs/UNSUPPORTED.md` was published as 31 cases
and is now 4. The 27 cases were never real refusals; they were never real steps either.

`scripts/generate_slt_corpus.py` now expands `loop name start end` (`start .. end-1`) and
`foreach name v1 v2 ...` (comma tuples included) the way the runner does, and keeps an
unexpandable loop -- a `<alltypes>`-style collection token, an `!` removal, a variable reference
-- as SKIP steps carrying the reason, because that value list lives in DuckDB's runner source and
not in the file. No placeholder reaches the engine: the only `{...}` left in the generated
corpus is `format('{L}', 123456789)`, which is a string literal upstream too. Expansion is
measured on its own, with no new files:

| Metric | Before (104 files) | After expansion (104 files) |
|---|---|---|
| SQLLogicTest judged | 1995 | 2123 |
| PASS | 1341 | 1419 |
| MISMATCH | 0 | 0 |
| UNSUPPORTED | 654 | 704 |
| SKIP | 908 | 965 |
| `parse: unexpected character '{'` cases | 31 | 4 |

Expansion also exposed a real wrong answer, which is the point of judging the real statements.
`test_top_n_nulls_small.test`'s `loop i 0 2` runs the same statements twice against two physical
layouts; the second pass rebuilds the table with `SELECT NULL i, i j FROM range(1000) tbl(i)`,
and this engine answers `j` as NULL because a select-list alias shadows a FROM column of the
same name (`fixed/06-select-alias-in-list` closed only the case where the name is not in FROM).
It is minimised as `docs/handoffs/38-select-alias-shadows-input.sql`; the loop's later
iterations stay unjudged through an explicit `LOOP_HOLDS` entry in the generator that names the
handoff and emits counted SKIP steps, because a mismatch is a defect rather than a tolerance.
The first iteration -- the coverage the corpus already had -- still runs, so the hold cannot lose
a step that was previously judged.

The 19 files that now audit clean with at least one PASS are ingested through the same provenance,
hash and append-only guards. `float_integer_cast.test` alone contributes 77 passes (the loop
over integer widths is the file's method, and it was previously collapsed into one template
line); `test_hugeint_conversion.test` contributes 39. The four "rowid" files the previous section
recorded as not ingestable now audit clean and are ingested: their rowid steps are honest
refusals, and the rest of each file passes, so the earlier note is superseded rather than
forgotten.

| Outcome | Files |
|---|---|
| re-audited | 93 |
| ingested (mismatch 0, >= 1 PASS) | 19 |
| clean but no PASS (nothing to evidence) | 26 |
| still mismatching (excluded) | 48 |

| Metric | Before (104 files) | After (123 files) |
|---|---|---|
| SQLLogicTest judged | 2123 | 2475 |
| PASS | 1419 | 1610 |
| MISMATCH | 0 | 0 |
| UNSUPPORTED | 704 | 865 |
| SKIP | 965 | 1106 |
| Compatibility (PASS / judged) | 66.8% | 65.1% |
| Execution (judged / steps) | 68.8% | 69.1% |
| Recorded regression corpus | 71/71 | 71/71 |

The compatibility dip is the honest measurement of 161 newly judged refusals in the new files:
the engine still does not implement UHUGEINT/BIGNUM arithmetic, DECIMAL range checks, interval
parsing, or much of the string family, and a refusal is not a pass. The 48 files that still
mismatch are the round-2 defect classes plus the newly exposed alias defect; they stay out, and
none of their expectations was edited.

The round also minimised seven defects the excluded files expose, each validated against DuckDB
2.0.1 by `scripts/check_handoffs.mjs`: FLOAT arithmetic overflowing in single precision
(`39-float-overflow`), a hex integer string being range-checked (`40-hex-string-cast`), DECIMAL
text keeping the declared scale (`41-decimal-text-scale`), AND/OR coercing an integer operand
(`42-logical-operand-coercion`), CAST to DECIMAL rounding before the range check
(`43-decimal-cast-rounding`), HUGEINT SUM/AVG overflow raising instead of answering NULL
(`44-hugeint-sum-overflow`), and ORDER BY resolving an ordinal against the select list
(`45-order-by-ordinal-out-of-range`). One more defect is stateful and therefore not expressible
as a one-query handoff: after `CREATE TABLE t(a UHUGEINT, b UHUGEINT)` and two separate INSERTs,
`SELECT a - b FROM t` answers 0, 0, 0 where DuckDB raises Out of Range -- the subtraction is
range-checked on the literal path but not over stored columns. The upstream file is
`test/sql/types/uhugeint/uhugeint_subtract_overflow.test`; it stays out.

## `rowid`: stored row identity, not scan position (2026-12-03)

`rowid` on a base table is implemented. The identity is assigned at INSERT from a per-table
monotone counter (`Table::next_rowid`) and stored with the row (`Table::rowids`), so it belongs
to the row and not to wherever a scan finds it: a DELETE leaves the survivors' numbers unchanged
and never reuses a removed one, and an UPDATE rewrites values while keeping the number. DuckDB's
observable rules, checked against 2.0.1: 0-based per table; monotone across INSERTs, including
after every row has been deleted; stable across repeated scans within one transaction; unchanged
by UPDATE; reset by `CREATE OR REPLACE TABLE` (it builds a new table); BIGINT and never NULL;
hidden from `*`; shadowed by a declared column named `rowid`; ambiguous when unqualified over
two tables; and absent from VALUES, `range()`, derived tables and table functions.

The scan carries the identity as a real trailing column of the relation, so filter, sort, slice
and cross join move it with its row without knowing what it is, and every projection drops it,
so it never reaches a result. The binder (`find_in_schema`) resolves `rowid` for the plan path and
`Relation::find_column` does the same for the reference path; the pull-based stream materialises
the same stored values. `SELECT *` and every star modifier see only the table's columns, which is
what keeps `* EXCLUDE (rowid)` a binder error here exactly as it is in DuckDB.

All 8 upstream steps now pass (pass 2396 -> 2404, mismatch 0, unsupported 191 -> 183, skip 994
unchanged) in the five files the refusal named. Judging one of them exposed a real wrong answer
the refusal had hidden: `replace(s, 'a', 'x')` replaced only the FIRST occurrence (`aardvark` ->
`xardvark`; the oracle answers `xxrdvxrk`). `replace` now replaces every non-overlapping
occurrence, an empty source is a no-op as DuckDB's is, and the old whitebox expectation of
`bXana` -- the bug itself -- is corrected to `bXXa`.

DELETE and UPDATE are still not statements in this engine. That is why the storage model is
pinned by `src/engine/rowid_wbtest.mbt`, which performs those two mutations directly on the
storage layer: the statements, when they land, can only be added on top of the stored identity,
and a scan counter substituted for it fails the tests that already exist.

## Fourth expansion: 567 candidates, 243 ingested, and 26 minimised defects (2026-12-03)

The engine grew by set operations, derived tables, windows (rank/lag/fill/GROUP BY ALL),
LIST/STRUCT/TUPLE/VARIANT/UUID/BIGNUM/unsigned/temporal types, a regex engine, Unicode
case/grapheme/strip_accents tables, BLOB, sequences, CTAS, `INSERT ... SELECT`, `rowid`,
`SELECT DISTINCT`, star modifiers and slices. The fourth round therefore re-audited every
candidate the third round had left out against the current engine, and added the candidate
files in the same 23 directories that no earlier round had ever covered.

| Outcome | Files |
|---|---|
| re-audited | 567 (74 previously rejected + 493 new) |
| ingested (mismatch 0, >= 1 PASS) | 243 (17 previously rejected + 226 new) |
| clean but no PASS (nothing to evidence) | 242 |
| still mismatching (excluded) | 80 files, 429 steps |
| rejected by the generator's own whole-row guard | 1 |
| rejected for a basename collision (the corpus is flat) | 1 |

| Metric | Before (123 files) | After (366 files) |
|---|---|---|
| SQLLogicTest judged | 2636 | 7638 |
| PASS | 2598 | 4353 |
| MISMATCH | 0 | 0 |
| UNSUPPORTED | 38 | 3285 |
| SKIP | 945 | 3219 |
| Compatibility (PASS / judged) | 98.6% | 57.0% |
| Execution (judged / steps) | 73.6% | 70.3% |
| Recorded regression corpus | 71/71 | 71/71 |

The compatibility drop is the honest measurement of 3247 newly judged refusals, not a
regression: the new files exercise DuckDB's list operators (`<->`, `<<`, `>>`), DISTINCT
aggregates, MAP/UNION/BIT types, `$` parameters, named arguments and the rest of the string
family, none of which this engine implements. A refusal is not a pass, and the new files were
not filtered by their refusal count. The fixed regression corpus is untouched and stays 71/71
on js, wasm-gc, wasm and native.

At 366 files the generated `src/differential/slt_corpus.mbt` outgrew MoonBit's per-segment line
limit and `moon check --deny-warn` refused it (`text_segment_excceed`). The generator now emits
the steps in chunks, one top-level function each, with `slt_files()` unchanged as the entry
point. The split is lexical: no file changes order, no step is dropped, and the totals above are
the same before and after it. `--deny-warn` is clean on js, wasm-gc, wasm and native again.

The 17 previously rejected files that are now ingestible are the ones the intervening engine
work unblocked: the three BIGNUM files (61 passes), `test_overflow.test`, `test_top_n_lists.test`,
`test_insert_invalid.test`, the two `group_by_all_*` files, `bit_count_hugeint`,
`test_division_overflow`, `test_null`, `boolean_to_decimal_cast`, `cardinality_list`,
`list_position_null_needle`, `list_value_arrays`, `test_jaro_winkler` and
`test_string_array_slice`. Each was re-audited, not assumed.

Every one of the 429 mismatching steps stays out of the corpus. Twenty-six distinct engine
defects are minimised under `docs/handoffs/` (`49-*` through `75-*`, with `56` withdrawn below
because it turned out to be a harness escaping rule rather than an engine answer), each
recorded from DuckDB 2.0.1 by `scripts/check_handoffs.mjs`: qualified stars as function arguments (`count(a.*)`),
BOOLEAN autocast and BOOLEAN text cast, DECIMAL to integer range checks, the HUGEINT-literal
modulo, untyped NULL comparison, `ARRAY[...]` literals, DOUBLE exponent rendering, DECIMAL to
DOUBLE conversion and literal parsing off by one ulp, `round` over UHUGEINT, substring argument
range checks, duplicate STRUCT fields, integer WHERE truthiness, fractional LIMIT, single-list
`concat`, invalid `\x{...}` regex escapes, struct-star expansion, `* EXCLUDE` over duplicate
column names, fractional interval units, signed binary literals, `REPLACE` arity, `1e1000`
parsing to infinity, the nested-list histogram sentinel, the `col0` name of a VALUES CTAS, and
`AVG` over VARCHAR/BOOLEAN.

Four mismatch classes are not engine defects and are recorded here instead of as handoffs:

- **The file's expectation is platform-conditional and the oracle does not reproduce it.**
  `test_bigint_avg.test` says `require longdouble`, which this harness records as one skip and
  then judges the query anyway; on this arm64 oracle DuckDB itself answers -0.5, not the file's
  0, so the step is a mismatch against an expectation no build here can satisfy. The engine's
  answer equals the oracle's.
- **DuckDB's runner compares numerically where this corpus compares text.** `group_by_limits.test`
  writes ` 1` (one leading space) and DuckDB's `Value::ValuesAreEqual` accepts it; the documented
  exact-text rule does not. `null_byte.test` writes `goo\0se` as an escape, and the engine's value
  is a real NUL byte; DuckDB's own writer escapes it, this harness does not. Neither is an engine
  answer, and no expectation was relaxed to hide either.
- **An unmodelled runner capability.** `arg_min_max_n_tpch.test` needs `require tpch` and its
  `lineitem` data, and `regex_operators_v1_5_view.test` needs `unzip`/`load` directives this
  harness does not model. Their later steps run against a database the file never created, so
  they are refused rather than ingested.
- **A stateful or non-SELECT defect, which a one-query handoff cannot express.** UPDATE of list
  elements (`list_updates.test`, `list_updates_varchar.test`, `nested_list_updates.test`),
  `INSERT ... RETURNING` and the affected-row count returned by an INSERT used as a query
  (`insert_query_node.test`, `test_simple_projection.test`), qualified `rowid` over a self join
  (`test_row_id_expression.test`), and the already-recorded UHUGEINT column subtraction.
  `list_updates.test` answers four rows where the file has three, and `nested_list_updates.test`
  returns the pre-update list, so the UPDATE path itself is wrong; that is the first thing to
  attack next.

One rejection is not a defect. `test_weighted_avg.test` has an expected result whose cells do
not form whole rows of its declared width, which `scripts/generate_slt_corpus.py` rejects for
the whole file; and `test/sql/function/list/list_distinct.test` was clean with four passes but
cannot be ingested because `test/sql/types/list/list_distinct.test` (eight passes) already owns
that basename in the flat corpus.

Eight handoffs that were open before this round now pass through the engine and were left in
place rather than moved: `04-list-comparison`, `10-group-by-all`, `12-null-arithmetic`,
`16-replace-all`, `24-list-ordering`, `27-values-list-inference`, `34-order-by-non-ordinal` and
`37-concat-list-type-error`. They are regression evidence already; moving them to `fixed/` is a
ledger cleanup that this round did not do.

The new root-cause ranking, recomputed from the corpus, is led by `parse: expected an
expression` (1690 cases, 7 files -- mostly the list operators), `scalar function` (740 cases,
82 files), `parse: unexpected character '$'` (111), `parse: unexpected trailing input` (72),
`CAST to or from LIST` (58), `parse: expected a statement` (49), `parse: expected )` (45) and
`parse: expected ]` (41). `docs/UNSUPPORTED.md` carries the full table.


## Round 4 defect sweep: 26 handoffs closed, and the one pass it had to give up (2026-12-03)

Every handoff this round minimised (`49-*` through `75-*`) was attacked, highest value first: the
FALSE ACCEPTS first (the engine answering where DuckDB refuses), then the wrong values, then the
refusals that should have been answers. Twenty-six of them are now fixed and moved to
`docs/handoffs/fixed/` with a `Status:` line naming the rule derived, together with two earlier
handoffs the same work unblocked by accident (`35-fractional-exponent-cast`, whose cause was the
same string-to-integer grammar, and `40-hex-string-cast`, whose cause was the same missing
destination range check). `scripts/check_handoffs.mjs` reports 74 expectations matching the
oracle, 54 also passing through the engine and 20 still open.

The defects were not 26 separate bugs. Five root causes account for nineteen of them:

| Root cause | Handoffs | What the rule turned out to be |
|---|---|---|
| The string-to-integer cast used MoonBit's grammar and skipped the destination range check | 70, 35, 40 | DuckDB's grammar: a base prefix carries no sign, `0o` is not a prefix, an underscore cannot follow the prefix; then the exact decimal is rounded half away from zero and checked against the DESTINATION width |
| A DOUBLE or DECIMAL conversion made two roundings | 57, 58, 59 | DECIMAL to DOUBLE parses the exact decimal text once; DOUBLE renders through DuckDB's own display rule, not `Double::to_string` |
| A boolean context demanded BOOLEAN instead of coercing | 50, 51, 63, 75 | The context applies the ordinary CAST: a numeric predicate is truthiness, a VARCHAR one must be a BOOLEAN spelling, and an aggregate binds only for the overloads DuckDB declares |
| The binder accepted a type or arity DuckDB has no overload for | 62, 71, 52, 60 | Duplicate STRUCT field names, `replace`'s single three-VARCHAR form, DECIMAL-to-integer range, and `round`'s unsigned overload set (UTINYINT..UINTEGER to BIGINT, UBIGINT to HUGEINT, UHUGEINT to DOUBLE) |
| A star or a NULL in an expression position was handled by one rule where DuckDB has three | 49, 54, 67, 68 | `count(a.*)` is `count(*)`; an untyped NULL beside a LIST is an ordinary NULL comparison; `a.*` over a STRUCT column expands to its fields; EXCLUDE drops every match |

The rest were single rules: `substring`'s argument range (61), the regex `\x{...}` check that
overflowed Int32 before it ran (66), `ARRAY[...]` as a second list-literal spelling (55),
`concat`'s LIST overload family (65), unnamed VALUES columns being `col0` (74), the LIST
histogram sentinel being the empty list (73), a literal above DOUBLE's range being infinity
(72), a fractional interval unit applying to the next smaller field in exact decimal
arithmetic (69), and HUGEINT against UHUGEINT having no common integer type (53).

### The two rules that a one-line fix would have got wrong

**`HUGEINT % UHUGEINT` is a DOUBLE modulo.** The temptation is to widen to HUGEINT, which is what
the engine did, and the value 2^127 then fails its own range check. UHUGEINT holds 0..2^128-1,
whose signed holder would need 129 bits, so the pair has NO common integer type and DuckDB
promotes to DOUBLE. `typeof(HUGEINT + UHUGEINT)`, `typeof(BIGINT + UHUGEINT)` and
`typeof(INTEGER + UHUGEINT)` are all DOUBLE on 2.0.1, while `UBIGINT + UHUGEINT` stays UHUGEINT.
The answer is `-0.0` and not `0.0`, because DOUBLE `%` is IEEE `fmod`, which keeps the
dividend's sign on a zero remainder.

**A fractional interval unit is not a truncation.** The fraction goes to the NEXT smaller field
and the conversion rounds to the microsecond, half away from zero: `1.5 YEAR` is `1 year 6
months` (the residual month fraction dropped), `1.5 MONTH` is `1 month 15 days` (30 days per
month), `1.5 WEEK` is `10 days 12:00:00`, `-1.5 DAY` is `-1 day -12:00:00`, `1.9999999 SECOND` is
`00:00:02` and `0.0000000009 DAY` is 78 microseconds (77.76 rounds up). Doing it on a Double
would have lost the digits; the implementation keeps them as an exact scaled integer.

### The pass this round gives up, and why it is honest

`tests/sqllogictest/slt_expectations.json` moves pass 4353 -> 4351 and unsupported 3285 -> 3287,
all of it in `array_length.test`, and the recorder needed
`--allow-pass-drop=array_length.test`. The two steps are the `statement error` cases
`array_length(ARRAY[1, 2, 3], 2)` and `array_length(ARRAY[1, 2, 3], 0)`. They used to be scored as
PASS only because the engine could not PARSE `ARRAY[...]` at all: the rejection had nothing to do
with the question the file asks, and the same parse error also refused the file's LEGAL
`array_length(ARRAY[1, 2, 3], 1)`. Handoff 55 made `ARRAY[...]` parse, so the two steps are now
refused for the honest reason -- `array_length`'s dimension argument is `Not implemented Error`
in DuckDB 2.0.1 itself ("array_length for lists with dimensions other than 1 not implemented"),
which is this harness's UNSUPPORTED bucket. A pass that was a parse error became the refusal
DuckDB itself gives; `docs/UNSUPPORTED.md` records the `scalar function` bucket moving 740 -> 743
and the `parse: expected :` bucket disappearing.

Mismatch stayed 0 on the 366-file corpus on js, wasm-gc, wasm and native, and the fixed
regression corpus stayed 71/71 on all four.

## Round 5: named arguments, INTERVAL and BIT (2026-12-03)

Baseline `98ea3c1`: SQLLogicTest files 366, judged 7769, PASS 6978, MISMATCH 0,
UNSUPPORTED 791, SKIP 3088; fixed regression corpus 71/71. This round moves PASS to 7064
(+86), UNSUPPORTED to 728 (-63), SKIP to 3065 (-23), MISMATCH stays 0, and the fixed corpus
stays 71/71 on js, wasm-gc, wasm and native. The SKIP drop is the interval file whose setup
used to diverge (its later steps are now judged).

### Named arguments (+19, one file also +3 from aggregate parameter names)

DuckDB's `f(name := value)` is parsed into `Call(named~)` and bound by name. The three shapes
whose parameter names were measured on 2.0.1 are implemented: `unnest(recursive := bool,
max_depth := k)` (the parser reads the constant, the binder turns it into a STATIC expansion
depth clamped to the list nesting, and both execution routes expand leaf GROUPS so a sibling
UNNEST restarts at each final parent -- the oracle's zip rule, measured); `struct_insert(base,
name := value)` (the names are DATA and become result struct fields); and the one-argument
aggregates `avg(x := ...)`, `sum/count/min/max/list/any_value(arg := ...)`. A positional
argument after a named one is a binder error, an unknown unnest parameter is DuckDB's binder
error, and `max_depth := 0` is a binder error. Duplicate `unnest` named arguments are accepted
with the last mode-setting argument winning (measured: `max_depth` then `recursive := true`
unwraps fully).

Five of the original 21 steps are NOT answered, by name: three are `unnest` over a STRUCT, which
expands into multiple COLUMNS (a separate execution feature), and two are `union_value`, which
needs the `UNION` type this engine still refuses to parse. They remain refusals, not values.

### INTERVAL (+41)

* Comparison normalises a month to 30 days and folds days with microseconds; storage and
  rendering do not normalise, and DISTINCT/GROUP BY keep the raw fields. ORDER BY, MIN/MAX,
  `list_contains` and `IS DISTINCT FROM` share the normalised key (the `list_contains` rule had
  to change: it used fieldwise identity and the oracle uses normalised equality).
* Addition and subtraction are fieldwise and overflow-checked. DATE/TIMESTAMP/TIME/TIMETZ
  combine with INTERVAL in DuckDB's field order: the month step clamps the day to the target
  month's length (`2024-01-31 + 1 MONTH` is `2024-02-29`), DATE becomes TIMESTAMP, and TIME uses
  only the time part and wraps modulo a day.
* `INTERVAL '30' DAY` (quoted amount + unit), the `microseconds` unit, fractional seconds
  (truncated to six digits) and INT64_MIN microseconds parse; INT64_MIN renders and round-trips;
  `normalized_interval` carries micros into days and days into 30-day months, saturating all
  three fields at the sign's limit when the month carry does not fit (the corpus pins both
  extremes). `to_microseconds` and unary minus over INTERVAL are implemented.
* A trailing comma in a `VALUES` list is accepted. That also moved one `statement error` step in
  `generate_series_timestamp.test` from PASS (it used to pass through a PARSE refusal) to a
  named missing feature -- `generate_series` over TIMESTAMP -- which is the one recorded
  `--allow-pass-drop` of this round.

Still refused, by name and outside this round's three areas: `AVG(INTERVAL)` over
`EXPORT_STATE` (aggregate state functions), INTERVAL JOIN steps (`JOIN`), scalar subqueries,
`UPDATE`, multiplication/division over INTERVAL.

### BIT (+26)

`BIT` is a logical type whose payload is the bit TEXT stored in a VARCHAR column (a stated
limit: not a packed bitmap). VARCHAR <-> BIT validates the digits (only 0/1; the empty string
is the one-bit zero), BLOB -> BIT is eight bits per byte (an empty BLOB is a conversion error,
which is what makes TRY_CAST answer NULL), BIT -> BLOB left-pads to a byte, and BIT <-> integers
of the type's own width uses two's complement. Equality is length plus bits, order is
lexicographic 0 < 1 with a shorter prefix first (both measured), and a VARCHAR beside a BIT is
cast to BIT. `bit_count`/`bit_length` over BIT answer BIGINT, `get_bit` reads from the LEFT, and
BIT_AND/OR/XOR fold equal-length bitstrings. `bitstring_agg(arg [, min, max])` uses the group's
observed min/max when the range is not written, and a range longer than INT32_MAX is DuckDB's
out-of-range error. 128-bit and floating BIT conversions are refused by name (not measured
against the corpus, so not implemented).

### The oracle facts that shaped the code

**INTERVAL comparison is normalised, storage is not.** `INTERVAL '30' DAY = INTERVAL '1' MONTH`
is true, `INTERVAL '1 DAY' - INTERVAL '1 HOUR' = INTERVAL '23' HOURS` is true, and
`DISTINCT` still returns both spellings because two interval values differ in their fields.
Using one equality for both would have made one of the two wrong.

**A recursive UNNEST zips its sibling per parent list, not per input row.**
`SELECT UNNEST([[1,2,3],[4,5]], recursive := true) AS a, UNNEST([1,2,3]) AS b` answers
`(1,1) (2,2) (3,3) (4,1) (5,2) (NULL,3)`: the sibling restarts at each final parent. A
whole-row zip would have answered `(4,NULL) (5,NULL)` and looked plausible.

**BIT order is lexicographic, not numeric.** `'0' < '00'` is true and `'01' < '1'` is true,
so the values are ordered by their bit text; equality still needs the same length
(`'01' = '1'` is false). A numeric comparison would have disagreed with the oracle on both.

### Verification for this round

`moon check --deny-warn` clean on js, wasm-gc, wasm and native; `moon test` 671/671 (js),
598/598 (wasm-gc), 566/566 (wasm), 772 with the four documented native header-mismatch
failures (SUITE-STATUS.md says those four are environmental); `engine_demo` js release builds
and `check_engine_isolation.mjs` passes; `scripts/conformance.mjs`, `unsupported_report.mjs`,
`support_matrix.sh` and `moon info` regenerated; `check_handoffs.mjs` and
`DUCKDB_MB_CACHE=/tmp/ddlib ./scripts/test_native_matched.sh` pass. The generated
`slt_corpus.mbt` formatting churn from `moon fmt` is deliberately not committed.

## Prepared statements: the binding layer (`PREPARE` / `EXECUTE` / `DEALLOCATE`)

The ranking in `docs/UNSUPPORTED.md` said 11 first refusals for `prepared statement parameters`.
That number was the wrong size for the job: the corpus runner marks a file DIVERGED after a failed
setup statement, so 138 further steps were hidden behind the same refusal -- 149 unjudged steps in
ten files. The 149 is an upper bound, not a forecast, because four of those files re-diverge on a
deliberate refusal immediately after the prepare (`test_all_types()`, `WITH RECURSIVE`, `CREATE
MACRO`, `<->`). Measured outcome: of the 138 skipped steps, 69 are now passes, 6 are refused by a
sharper name, and 63 are still skipped behind the next refusal; 10 of the 11 first refusals became
passes and the eleventh is still refused, now by the name of the operator it depends on.

### What the oracle pinned, and what the code does

* **A parameter is a NUMBER, and the argument binds to it.** `?` takes the next number after the
  highest seen (`SELECT $1, ?` numbers the `?` 2), `?N` and `$N` write it out, and `$0`/`?0` are
  Parser Errors ("Parameter numbers must be greater than 0"). `SELECT $2, $1` therefore swaps the
  first two arguments. Supplying a value for a number the body never uses is `Parameter
  argument/count mismatch, identifiers of the excess parameters: N`; leaving a used number unset is
  `Values were not provided for the following parameters: N`.
* **The parameter TYPE is deferred to EXECUTE.** `PREPARE p AS SELECT typeof(?)` answers INTEGER
  for `EXECUTE p(1)` and VARCHAR for `EXECUTE p('a')`, and `can_cast_implicitly(?,'one')` answers
  `false` rather than raising a cast error, so binding happens at EXECUTE, not at PREPARE. That is
  why the body is stored as TEXT and re-parsed with the argument spliced into each parameter
  position: the engine binds an AST into a plan and has no way to store a plan and re-bind it, and
  a substitution is what reproduces the deferred rule. `PREPARE p AS SELECT nosuchcol` is still a
  Binder Error in the oracle, so this is a KNOWN LIMIT here (the body is not bound at PREPARE; a
  bind-time error surfaces at EXECUTE) and it is stated in `src/engine/prepared.mbt` rather than
  hidden.
* **Where a parameter may sit.** `LIMIT ?` and `OFFSET ?` are allowed (read at EXECUTE, and a NULL
  there means no-limit / skip-nothing); `ORDER BY ?` and `GROUP BY ?` are a Parameter Not Allowed
  Error at PREPARE, which is a REJECTION and is reported at PREPARE here as well, because at
  EXECUTE the value would already be substituted and the statement would answer a question DuckDB
  never asked.
* **The command surface.** `EXECUTE name` runs a zero-parameter body; an unknown name is a Binder
  Error (`Prepared statement "x" does not exist`); names are case-insensitive; re-preparing a name
  REPLACES it; `DEALLOCATE name` and `DEALLOCATE PREPARE name` are the same statement;
  `DEALLOCATE` of a name that does not exist is a NO-OP; `DEALLOCATE ALL` is a Parser Error. The
  no-op and the error are both reproduced exactly, because that is the pair that differs silently.
* **`?` outside a PREPARE body** is DuckDB's `Invalid Input Error: Values were not provided for the
  following parameters: N` (measured, not invented), which is what the lexer now reports instead of
  a named refusal. That alone moved one corpus step from UNSUPPORTED to PASS.

### Refused by name, with the measured reason

* `$name` named parameters -- supplied BY NAME at EXECUTE (`EXECUTE p(x := 1)`); binding a name to
  a position would answer a different question than DuckDB does.
* a body that is not a SELECT -- DuckDB prepares INSERT/UPDATE/DELETE as well, which the
  text-splice model cannot store.
* a parameterized body whose NULL-substituted form this grammar cannot read (the
  `limit_parameter.test` body that writes `LIMIT ?::VARCHAR %`).
* an EXECUTE argument that is not a literal constant the binder can fold -- DuckDB evaluates an
  arbitrary constant expression ONCE, and a spliced volatile one would be evaluated once per row.
* `statement: LIMIT <expr> %` (3 steps) -- the percentage limit is a real DuckDB feature
  (`floor(rows * percent / 100)`, refused above 100%); refusing it by name is what keeps the
  parameterized `LIMIT ?::VARCHAR %` body from being answered with a plain row count.
* `prepared statement parameter type inference for a function argument` (2 steps, `EXECUTE
  q([1,2,3], 1.4)`): the oracle casts the DECIMAL 1.4 to the type it inferred for the parameter,
  and in a function-argument position that is the function's DECLARED parameter type (`list_resize`'s
  size is UINT64), which this engine's function registry does not carry. The cast is refused
  instead of guessed; every other argument of that same prepared statement still runs.

### Two silent wrong answers found by pinning `EXECUTE name(NULL)`

Nailed down while measuring `LIMIT ?`:

* `LIMIT NULL` used to raise `Invalid Input Error: LIMIT must not be NULL`. The oracle returns
  EVERY row (`SELECT * FROM range(3) LIMIT NULL`), and `LIMIT NULL OFFSET 1` returns rows 1 and 2.
  `OFFSET NULL` likewise means 0. The clause now takes a `when_null` value (unlimited / 0) at each
  of its four call sites.
* `LIMIT 9223372036854775807` used to narrow the BIGINT through Int32, wrap to -1 and return NO
  rows; the oracle returns every row. The value now saturates at the row budget. `EXECUTE
  v7(9223372036854775807, NULL)` in `test_limit_parameter.test` is the step that would have caught
  it as a wrong answer.

Also landed with this round: `array_resize` is `list_resize` under the oracle's other spelling
(the corpus loops over both names and expects identical answers), which recovered 19 of the 32
`list_resize.test` steps on its own.

### The one recorded pass drop

`limit_invalid_index_value.test` and `negative_offset.test` each lose one pass into UNSUPPORTED, and
both are recorded with a named `--allow-pass-drop`. Evidence: the two steps are `statement error`
steps for `LIMIT 50% OFFSET (...)` and `LIMIT -1%`, and they used to pass through a PARSER error
(`expected an expression`) on a construct the oracle parses -- the harness scores any rejection as
the expected one, so a parse error stood in for a real rejection. Before this round they were
phantom passes; the percentage-limit form is now a named gap instead, and the step's real rejection
(the OFFSET value's out-of-range error) becomes reachable only when that feature lands.

### Verification for this round

`moon check --deny-warn` clean on js, wasm-gc, wasm and native; `moon test` 759/759 (js), 686/686
(wasm-gc), 654/654 (wasm), 856/860 (native, the four documented header-mismatch tests); fixed
corpus 71/71 on all four targets; SQLLogicTest judged 8136 -> 8211, pass 7659 -> 7736, unsupported
477 -> 475, skip 2726 -> 2651, mismatch 0 throughout; `engine_demo` js release builds and
`check_engine_isolation.mjs` passes; `scripts/conformance.mjs`, `unsupported_report.mjs`,
`slt_expectations.mjs --record`, `support_matrix.sh` and `moon info` regenerated;
`check_handoffs.mjs` and `DUCKDB_MB_CACHE=/tmp/ddlib ./scripts/test_native_matched.sh` pass. The
generated `slt_corpus.mbt` formatting churn from `moon fmt` is deliberately not committed.

## Parse tail: separators, sampling, entropy, and CREATE TABLE constraints (2026-12-04)

The five steps still refused as `parse: expected )` were measured one at a time before anything
was written. Three of the five did not have the cause the bucket's label suggested.

### What the measurements said

* `hash_func.test`: `approx_count_distinct((range, range))` — the parenthesised TUPLE already
  parsed (`SELECT (1, 2)` and `hash((1,2))` both ran), so the tuple was not the gap. The parse
  error was the NUMERIC LITERAL: `range(1_000_000)` and `800_000` were lexed as `1`, `range(...)`
  and `800`, and the `_000` remainder reached `)`. DuckDB accepts single digit separators in SQL
  numeric literals (`SELECT 1_0.5` is 10.5, `1.5_0` is 1.50, `1e1_0` is 1e10, measured on 2.0.0),
  and this package already had that grammar for string-to-number casts.
* `mode_rewrite_memory.test`: `mode(i ORDER BY i DESC)` parsed; the clause that failed was
  `entropy(i ORDER BY i DESC)`. `entropy` is a DuckDB AGGREGATE, but it was not in the aggregate
  name table, so the generic scalar-call path read its `ORDER BY` as `expected )`.
* `setseed_pinned_values.test` (2): the clause is `USING SAMPLE`. The upstream file pins
  `[5, 23, 30, 56, 71]` and `[1, 6, 13, 21, 25, 28, 42, 68, 71, 94]` after `setseed(0.42)`; those
  values reproduce on this machine's 2.0.0 only under the seed, differ without it, and the file
  itself `require vector_size 2048` + `skip_reload`. The result is a function of DuckDB's PRNG
  and reservoir layout, not of the SQL semantics, so it stays refused by name.
* `test_insert.test`: the CREATE had BOTH `NOT NULL` and `UNIQUE`; neither was parsed, so the
  setup failed and the INSERT behind it was skipped as a diverged state.

### What landed

* Numeric digit separators in the lexer: one `_` between two digits, canonicalised out of the
  Number token so every literal reader (values, type modifiers, frame offsets, INTERVAL units)
  continues to see plain digits. `1_` and `1__0` stay the literal 1 followed by an alias, as in
  DuckDB.
* `USING SAMPLE` is refused by name (feature `USING SAMPLE`) before the join loop, with the
  PRNG/reservoir reason on the refusal. A JOIN's `USING (cols)` still runs.
* `entropy(...)` is refused by name (feature `aggregate: entropy`), with and without an aggregate
  ORDER BY. The name stays a column reference when no parenthesis follows.
* `CREATE TABLE` records column-level `NOT NULL` and `UNIQUE`, and the executor enforces both:
  INSERT validates the whole staged batch before storing anything (DuckDB leaves the table
  unchanged when an INSERT fails), UPDATE validates the rewritten row set, UNIQUE permits any
  number of NULLs, and `DELETE` simply keeps a valid subset. The engine's error categories gain
  `Constraint` (DuckDB's own class), mapped from the oracle's `constraint` error type.
  `DEFAULT`/`CHECK`/`PRIMARY KEY` column constraints and table-level constraints are refused by
  name instead of parsed and dropped.

### What could not pass, and why

* `hash_func.test` now refuses a step later, as `scalar function ... approx_count_distinct`; even
  with that aggregate implemented the query needs all 1,000,000 rows of `range()` in a blocking
  aggregate, and this engine refuses above 400,000 materialised range rows by a measurement
  recorded in `range_source.mbt` (1,000,000 costs +143% js time and +7% peak RSS; 1,600,000 is
  4.2x and 1.48 GB). Raising the bound for a parse-tail task would trade the conformance run for
  one step, so it was not raised.
* `mode_rewrite_memory.test` now refuses by name at `aggregate: entropy`; the same 1,000,000-row
  materialisation bound would be the next obstacle, and `mode`'s tie behaviour at that size is
  DuckDB's hash-table artifact (the engine's existing refusal stays).
* `setseed_pinned_values.test` keeps both sample steps as `USING SAMPLE` refusals; `random()` and
  `uuid()` remain the pre-existing `scalar function` refusals.
* `test_insert.test` passes both the CREATE and the long-string INSERT: 6 pass / 1 unsupported /
  1 skip became 8 pass / 0 / 0.

### Counters

SQLLogicTest judged 8557 -> 8558, pass 8167 -> 8169, mismatch 0 -> 0, unsupported 390 -> 389,
skip 2305 -> 2304. The `parse: expected )` bucket is gone (5 -> 0); `aggregate: entropy` (4) and
`USING SAMPLE` (2) are the new named buckets, and `test_insert.test` is pinned at (8, 0, 0, 0).
`node scripts/unsupported_report.mjs` reports 87 root causes; the generated docs are not
committed, per the round's instructions.

### Verification for this round

`moon check --deny-warn --target js` clean; `moon test --target js` 898/898;
`node scripts/slt_expectations.mjs --record` succeeded without `--allow-pass-drop`;
`moon fmt src/engine src/differential` (the generated `slt_corpus.mbt` churn reverted);
`moon info` regenerated. Commit `agent/parsetail`; no merge, rebase or push.
