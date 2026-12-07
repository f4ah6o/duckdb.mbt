# Root-level agent documentation audit (raw)

Baseline: commit `2b3d182` (2026-12-08), MoonBit `1.0.0-rc1+3c0520448` (`moon 0.1.20261126`), macOS arm64.
Scope: `AGENTS.md`, `ARCHITECTURE.md`, `CONFORMANCE.md`, `SUITE-STATUS.md`, `ROADMAP.md`, `BENCHMARKS.md`, `MIGRATION.md`, `README.mbt.md` — 8 files, 89,526 B, 1,991 lines.
Classes: **R** restates code/types/structure (delete); **M** mechanically enforceable (named existing/new target); **J** irreducible judgment; **S** stale/false (evidence below); **U** user-facing/out of scope.
Byte accounting is by line range and sums exactly to each file's `wc -c` size; ranges do not overlap.

## Verification log

- `moon test --target js` -> `Total tests: 995, passed: 995, failed: 0`; SLT counters `judged=8659 pass=8302 mismatch=0 unsupported=357 skip=2203`.
- `moon fmt --check` -> exit 255 on exactly one file, generated `src/differential/slt_corpus.mbt` (1,313,195 B). `ci.yml` has no fmt job.
- `moon info --frozen` in an isolated copy (rsync to /tmp, no `.git`/`_build`) changed no committed `*.mbti` (md5 identical). No CI job checks `.mbti` drift.
- `node scripts/check_duckdb_pins.mjs` -> pass; `scripts/support_matrix.sh` in the copy -> README block byte-identical.
- `tests/differential/cases.json` -> 71 cases; `tests/sqllogictest/manifest.json` -> 366 files, tag `v2.0.1`, commit `8d78114e90a5`.
- `moon build --target-native --help` -> `error: unexpected argument '--target-native' found` (tip: `--target`).
- Concurrent working-tree additions at audit time (untracked, not in `2b3d182`): `.github/workflows/agent-text.yml`, `scripts/check_agent_text.mjs`, `scripts/check_repo_rules.mjs`, `src/engine/architecture_contract_wbtest.mbt`, `docs/agent-text.json`, `docs/audit/ENFORCEMENT.md`; `package.json` is modified. They are treated as **new** enforcement, not baseline.

## Per-file claims

### `AGENTS.md` — bytes: 3205, lines: 72, role: Agent operating guide: conventions, DuckDB 1.5.6/2.0.1 shim rules, tooling workflow, agent-facing: yes

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-4 | Project Agents.md Guide | J | keep |
| 5-13 | MoonBit packages are organized per directory ... `moon.pkg.json` | S | rewrite |
| 14-19 | MoonBit code is organized in block style, each block is separated by `///\|` | R | delete |
| 20-23 | Try to keep deprecated blocks in file called `deprecated.mbt` | S | delete |
| 24-26 | The native shim supports libduckdb 1.5.6 and 2.0.1 from one source file. | M | enforce:native/* matrix (ci.yml, existing) |
| 27-30 | Detect 2.0 with `__has_include("duckdb_v2.h")` (`DUCKDB_MB_HAS_DUCKDB2`). | J | keep |
| 31-33 | Guard every 2.0-only enum constant or function with | M | enforce:native/* both-header builds; add -Wall -Werror |
| 34-35 | Do not read the payload of NULL values. DuckDB leaves it unspecified, and | M | enforce:src/duckdb_duckdb2_wbtest.mbt (2.0.1 lane) |
| 36-39 | Tests for behavior that differs by engine version branch on | J | keep |
| 40-44 | `scripts/install_libduckdb.sh <version> <prefix>` selects the release asset | M | enforce:scripts/check_duckdb_pins.mjs (existing) |
| 45-47 | `moon fmt` is used to format your code properly. | R | delete |
| 48-53 | `moon info` is used to update the generated interface of the package, each | R | delete |
| 54-57 | In the last step, run `moon info && moon fmt` | S | rewrite |
| 58-61 | Run `moon test` to check the test is passed. MoonBit supports snapshot | M | enforce:moon test (ci.yml, existing) |
| 62-64 | You can run `moon check` to check the code is linted correctly. | M | enforce:moon check (ci.yml) |
| 65-69 | When writing tests, you are encouraged to use `inspect` and run | R | delete |
| 70-72 | agent-todo.md has some small tasks that are easy for AI to pick up | S | delete |

### `ARCHITECTURE.md` — bytes: 6217, lines: 117, role: Architecture rationale: package dependency rules, data model, implemented-vs-planned map, agent-facing: yes

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-2 | Architecture | J | keep |
| 3-17 | engine/  (Pure MoonBit: no FFI, no duckdb import) | R | delete |
| 18-21 | `engine/` imports nothing from this module. | M | enforce:engine-isolation/no-libduckdb (existing) |
| 22-23 | `src/` may import `engine/` only at the P5 adapter boundary. | M | enforce:new scripts/check_import_graph.mjs |
| 24-25 | `differential_oracle/` may import both; it is the only place that reaches DuckDB, and it | M | enforce:engine-isolation job + src/*/moon.pkg |
| 26-27 | No cycles. Target-specific code lives only in `src/` (native C stub, JS closures), | M | enforce:moon check package graph + targets/* jobs |
| 28-46 | Layering | R | delete |
| 47-50 | Syntax, binding, planning, and execution are separate modules with separate tests. The | J | keep |
| 51-56 | Data model | R | delete |
| 57-58 | `LogicalType` -- Boolean, TinyInt, SmallInt, Integer, BigInt, Float, ... | S | rewrite |
| 59-60 | `ValidityBitmap` — one bit per row over `FixedArray[UInt64]`. A cleared bit means SQL | M | enforce:new src/engine/architecture_contract_wbtest.mbt |
| 61-63 | `Column` — `logical_type` + `kind : ColumnKind` + validity. `ColumnKind::Flat` is | R | delete |
| 64-65 | `Chunk` — column types, columns, and `row_count`. Default vector size is 2048 (DuckDB's | M | enforce:new src/engine/architecture_contract_wbtest.mbt |
| 66-68 | Boxed per-row values are never used on execution hot paths. | S | delete |
| 69-74 | Operators are pull-based: `next_chunk() -> Chunk?`. | S | rewrite |
| 75-79 | Host boundary | M | enforce:scripts/check_engine_isolation.mjs |
| 80-85 | Verification boundary | M | enforce:engine-isolation job (moon test js src/differential) |
| 86-89 | This section is the honest map. | J | keep |
| 90-94 | \| Layer \| State \| | R | delete |
| 95-98 | \| Types \| `LogicalType` incl. `HugeInt` and `Decimal(width, scale)`, `Scalar`, validity bitmaps \| | R | delete |
| 99-100 | \| Plans \| `LogicalPlan` is lowered by `compile_physical` to nodes named after their algorithm (`Mer… | R | delete |
| 101-101 | \| Streaming \| `Database::stream` + `next_chunk()` covers scan, filter, limit, offset, aggregate and… | M | enforce:new src/engine/architecture_contract_wbtest.mbt + existing stream_wbtest.mbt |
| 102-102 | 61-case corpus with strict types and names | S | rewrite |
| 103-103 | \| Reference path \| `Database::execute_reference` walks the AST directly, so the plan path has a wit… | M | enforce:plan_wbtest.mbt (agrees with reference path) |
| 104-108 | \| Target \| Why it is not done \| | R | delete |
| 109-109 | ORDER BY and DISTINCT still refuse the pull-based path. | S | rewrite |
| 110-110 | the physical plan exists to be rewritten; nothing rewrites it | S | rewrite |
| 111-111 | \| Boxing in casts and unary \| `BCast` and `BUnary` still build a `Scalar` per row; predicates and a… | J | keep |
| 112-112 | the binder ... inserts `BCast` only for an explicit `CAST` | S | rewrite |
| 113-113 | ten files, half the steps `SKIP`; a sample, not coverage | S | rewrite |
| 114-117 | Not implemented at all ... JOIN, subqueries, window functions, CTEs, DISTINCT | S | rewrite |

### `CONFORMANCE.md` — bytes: 6313, lines: 129, role: Conformance dashboard: generated corpus/SLT counts plus hand-written definitions and CI policy, agent-facing: yes

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-4 | Until the generator (issue 0007) lands, the tables are maintained by hand | S | rewrite |
| 5-19 | Definitions | J | keep |
| 20-25 | Differential corpus (P1) | J | keep |
| 26-30 | script `scripts/conformance.sh`, which runs `src/cmd/conformance` | S | rewrite |
| 31-50 | <!-- conformance:begin --> | M | enforce:conformance-drift (ci.yml, existing) |
| 51-52 | native compares live against DuckDB 2.0.0. | S | rewrite |
| 53-56 | committed recorded observations generated from that same oracle | J | keep |
| 57-58 | `UNSUPPORTED` cases are DECIMAL literals and `SUM`'s HUGEINT | S | delete |
| 59-64 | The live oracle additionally reports version lanes: CI runs DuckDB 1.5.6 and 2.0.1, and | M | enforce:check_oracle_pins.mjs + native/* matrix |
| 65-68 | Suite totals are generated into the block above rather than maintained here. | S | delete |
| 69-70 | Feature status | S | rewrite |
| 71-83 | \| Sql functions \| NOT_RUN \| not implemented \| | S | rewrite |
| 84-85 | CI enforcement | J | keep |
| 86-99 | `main` is protected: 12 status checks are required and branches must be up to date before | J | keep |
| 100-106 | Deliberately not required: `browser-wasm/*`. | S | delete |
| 107-116 | Declared coverage loss | J | keep |
| 117-125 | **Promoted, not assumed:** `browser-wasm/*` is now required. It had failed twice on | J | keep |
| 126-129 | Suite totals live in `SUITE-STATUS.md` and are explicitly **not** a gate: the native row | M | keep |

### `SUITE-STATUS.md` — bytes: 476, lines: 13, role: Generated whole-module suite totals; explicitly informational, not a gate, agent-facing: yes

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-6 | Suite status (informational) | M | enforce:scripts/conformance.mjs (writes file; not drift-gated) |
| 7-13 | \| Target \| Tests \| Result \| | M | enforce:scripts/conformance.mjs (writes file; not drift-gated) |

### `ROADMAP.md` — bytes: 5319, lines: 56, role: Program status: completed correction-plan items, remaining order, non-goals, compatibility policy, agent-facing: yes

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-2 | Roadmap | J | keep |
| 3-7 | The correction plan is complete; SQL feature expansion is resumed. | S | rewrite |
| 8-12 | \| # \| Item \| State \| Evidence \| | R | delete |
| 13-13 | \| 1 \| Strict type and column-name comparison \| **done** \| recordings carry `DESCRIBE` schema; `comp… | M | enforce:comparator_wbtest.mbt |
| 14-14 | \| 2 \| Exact HUGEINT and DECIMAL \| **done** \| `BigInt`-backed `HugeInt`/`Decimal`; integer `SUM` ret… | M | enforce:plan_wbtest.mbt cast tests + architecture_contract |
| 15-15 | \| 3 \| Per-statement differential verification \| **done** \| setup outcomes recorded and compared; a … | M | enforce:recorded_corpus.mbt |
| 16-16 | ten injected faults, each asserted to fail; one control asserted to pass | S | rewrite |
| 17-17 | \| 5 \| Unified oracle version \| **done** \| recordings and the live lane are both DuckDB 2.0.1; the 1… | M | enforce:check_oracle_pins.mjs |
| 18-18 | \| 12 \| Benchmark baseline \| **done** \| `benchmarks/baseline.json`, `BENCHMARKS.md` \| | M | enforce:scripts/bench_baseline.mjs + benchmarks/baseline.json |
| 19-19 | \| 6 \| Typed columnar storage \| **done** \| `Table` holds typed columns as the authoritative storage … | R | delete |
| 20-20 | \| 7 \| Independent binder \| **done** \| `bind_expr` resolves names and result types, and coerces mixe… | M | enforce:plan_wbtest.mbt (binder operand types) |
| 21-21 | \| 8 \| Logical and physical plans \| **done** \| `LogicalPlan` lowered by `compile_physical`; the AST … | M | enforce:plan_wbtest.mbt (optimizer 7-shape equivalence) |
| 22-22 | \| 9 \| Pull-based vectorised execution \| **done** \| `Database::stream` + `next_chunk()` covers scan,… | M | enforce:new src/engine/architecture_contract_wbtest.mbt + stream_wbtest.mbt |
| 23-23 | \| 10 \| O(n log n) sort \| **done** \| stable merge sort; 283x on the previous worst case \| | J | keep |
| 24-24 | Zero fully compatible upstream files in four searched directories | S | rewrite |
| 25-25 | browser lanes promoted to required | S | delete |
| 26-26 | the three prose documents are re-derived from the code each time | S | delete |
| 27-29 | Not started: the optimizer and its off-switch, streaming for blocking operators | S | rewrite |
| 30-32 | Order of remaining work | J | keep |
| 33-34 | Streaming blocking operators -- ORDER BY and GROUP BY are why the pull-based path refuses | S | rewrite |
| 35-36 | Optimizer with an off-switch -- ... nothing rewrites it. | S | rewrite |
| 37-37 | **Finish removing boxing** — casts and unary operators still build a `Scalar` per row. | J | keep |
| 38-39 | ten files is a sample, not coverage, and `SKIP` is half the corpus | S | rewrite |
| 40-41 | **Pure Backend integration**, then SQL feature expansion. | J | keep |
| 42-46 | `.duckdb` file-format compatibility, C/C++ ABI compatibility, native extensions | J | keep |
| 47-56 | Two numbers are published, never one: the hand-written corpus | J | keep |

### `BENCHMARKS.md` — bytes: 19581, lines: 427, role: Chronological performance log: baseline, measurement rules, per-change results, agent-facing: yes

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-14 | Benchmarks | R | delete |
| 15-31 | ORDER BY is quadratic, and the baseline proves it | S | rewrite |
| 32-45 | Time to first chunk \| **NOT RUN** -- impossible by construction | S | rewrite |
| 46-50 | Numbers are now published, and they are unflattering. | J | keep |
| 51-59 | 1. Measure before optimizing; optimize only measured bottlenecks. | J | keep |
| 60-67 | moon run --target js src/cmd/engine_bench | J | keep |
| 68-86 | After typed columnar storage + columnar expression evaluation | J | rewrite |
| 87-103 | \| Rows \| Baseline `ORDER BY a DESC` \| Merge sort \| Change \| | J | rewrite |
| 104-114 | Insertion sort's best case is O(n) on already-ordered input | J | keep |
| 115-124 | `order_by_equal_keys_stable` — ties keep input order | M | enforce:tests/differential/cases.json corpus (existing) |
| 125-138 | `Database::stream(sql)` returns a `ChunkStream` with `next_chunk()`. | J | keep |
| 139-145 | `ORDER BY`, `GROUP BY`, `DISTINCT`, `OFFSET` and `VALUES` are refused explicitly | S | rewrite |
| 146-161 | `build_groups` compared every row against every existing group | J | rewrite |
| 162-180 | select b, sum(a) as s from t group by b | J | rewrite |
| 181-189 | Two things that did not work | J | keep |
| 190-207 | \| 100 000 rows, `GROUP BY b` \| Time \| | J | rewrite |
| 208-225 | The predicate column was computed in typed form | J | rewrite |
| 226-238 | The scan used to hold a relation that `build_source` had already transposed in full. | J | rewrite |
| 239-253 | Three failed attempts, one root cause | J | keep |
| 254-272 | A filter cannot honour a row budget directly | J | rewrite |
| 273-290 | `execute_physical_bounded` passes a row budget down the plan | J | rewrite |
| 291-293 | making the scan** hold the table** ... recorded in `ROADMAP.md` as the blocking item | S | rewrite |
| 294-310 | `count(*)` over a whole table needs no column data | J | rewrite |
| 311-330 | Round 39 stopped the scan from materialising columns | J | rewrite |
| 331-349 | Coercing operands to a common type (round 54) fixes the type system | J | rewrite |
| 350-371 | A typed fast path converting `Int32` straight to `Double` was added and measured | J | keep |
| 372-386 | a table read converted every cell three times | J | rewrite |
| 387-390 | `Table.rows` is `Array[Array[Scalar]]` | S | rewrite |
| 391-406 | `eval_bound` turned every literal into a full column | J | rewrite |
| 407-427 | Building those columns once and keeping them per table moved that work off every read. | J | rewrite |

### `MIGRATION.md` — bytes: 23538, lines: 518, role: User-facing release migration guide (0.6.4->0.7.0, 0.8.0, 0.9.x, upcoming 1.0.0), agent-facing: partly

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-35 | Migration Guide | U | keep |
| 36-51 | Migration Guide: 0.6.4 → 0.7.0 | U | keep |
| 52-68 | 0.9.1: MoonBit 1.0.0-rc1+3c0520448 (moon 0.1.20261126) | U | keep |
| 69-91 | 0.9.0: MoonBit 0.1.20261104 | U | keep |
| 92-118 | 0.8.0: DuckDB 2.0 support and the end of 1.4 | U | keep |
| 119-134 | At a glance | U | keep |
| 135-206 | Errors: `DuckDBError::Message` is gone | U | keep |
| 207-261 | Decimal: full 128-bit payload | U | keep |
| 262-330 | Arrow results: typed vectors | U | keep |
| 331-382 | JS facades: canonical vectors and DuckDB-style strings | U | keep |
| 383-418 | Quack: moved to `f4ah6o/duckdb/quack` | U | keep |
| 419-458 | `Value` and `ColumnType`: new variants (exhaustive `match` breaks) | U | keep |
| 459-484 | Removed: PBT helper leaks | U | keep |
| 485-505 | New in 0.7.0 (additive) | U | keep |
| 506-518 | Deprecated but still working (0.7.0 facades) | U | keep |

### `README.mbt.md` — bytes: 24877, lines: 660, role: User-facing package README (targets, generated support matrix, install, usage, guarantees), agent-facing: partly

| lines | claim (verbatim short quote, <=100 chars) | class | action |
|---|---|---|---|
| 1-7 | f4ah6o/duckdb | U | keep |
| 8-16 | Targets | U | keep |
| 17-48 | The tables below are generated from the runtime `BackendCapabilities` table | M | enforce:support-matrix-drift (ci.yml, existing) |
| 49-61 | **Notes:** | U | keep |
| 62-78 | Arrow Integration | U | keep |
| 79-98 | \| Backend \| Command \| Runner \| DuckDB under test \| | M | enforce:check_duckdb_pins.mjs (Native row, existing); extend to Node/WASM rows |
| 99-139 | To upgrade, change the pin, then run `moon check --deny-warn` for each target, | U | keep |
| 140-159 | DuckDB 2.0 | U | keep |
| 160-160 | There is no typed accessor yet. | S | rewrite |
| 161-174 | streaming results alike. There is no typed accessor yet. | U | keep |
| 175-232 | Installation | U | keep |
| 233-233 | moon build --target-native -- -L/usr/local/lib ... | S | rewrite |
| 234-255 | ``` | U | keep |
| 256-317 | JavaScript Targets | U | keep |
| 318-391 | Quack Remote Protocol | U | keep |
| 392-544 | Usage | U | keep |
| 545-590 | JS Backend Selection | U | keep |
| 591-632 | Configuration | U | keep |
| 633-660 | Public API Guarantees | U | keep |

## Stale claims (evidence)

### `AGENTS.md`
- **L8/L12 wrong filenames.** Names `moon.pkg.json` and `moon.mod.json`; the repo has `moon.pkg` and `moon.mod` (`find . -name 'moon.pkg.json' -o -name 'moon.mod.json'` -> no hits).
- **L21-22 `deprecated.mbt`.** No such file exists (`find src -name 'deprecated*'` empty); `MIGRATION.md` L12-13 says the 0.7.0 shims in `src/deprecated.mbt` were removed in 1.0.0.
- **L55-57 `moon info && moon fmt`.** `moon fmt --check` is red on generated `src/differential/slt_corpus.mbt`; running `moon fmt` rewrites a 1.3 MB generated file, and no CI fmt gate exists to catch it.
- **L71-72 `agent-todo.md`.** Absent (`ls | grep -i todo` empty).
- Verified true and kept: `__has_include("duckdb_v2.h")` probe (`src/duckdb_native.c:15`), no `DUCKDB_API_VERSION_AT_LEAST` anywhere, `native_has_duckdb2()` helper, `duckdb_vector_get_validity` first, `check_duckdb_pins.mjs` parity, `moon info` currently leaves no `.mbti` drift.

### `ARCHITECTURE.md`
- **L102 "61-case corpus"**: `tests/differential/cases.json` has 71 cases; the generated CONFORMANCE table says 71 on all four targets.
- **L109 "ORDER BY and DISTINCT still refuse"**: `stream_wbtest.mbt` has "stream: ordered query matches execute in order" and "stream: grouped query matches execute"; `stream.mbt` computes blocking operators once and emits chunks (`architecture_contract_wbtest.mbt` pins it).
- **L110 "nothing rewrites it"**: `optimize_physical` exists (`src/engine/physical.mbt:762`), is called behind the off-switch at `database.mbt:2337`, and `Database::with_optimizer(..., false)` plus `plan_wbtest.mbt` "optimizer: rewriting never changes the answer" (7 shapes) exercise both sides.
- **L112 "inserts `BCast` only for an explicit `CAST`"**: bind-time coercion is done (ROADMAP item 7; `plan_wbtest.mbt` "binder: comparison operands share a type"; BENCHMARKS bind-coercion section).
- **L113 "ten files, half the steps SKIP"**: 366 files; SKIP 2,203 of 8,659 judged (about 25%).
- **L116-117 "Not implemented at all ... JOIN"**: `src/engine/join_wbtest.mbt` covers INNER/LEFT/RIGHT/FULL/CROSS/USING/NATURAL/POSITIONAL joins; `DISTINCT` lowers to a dedup node (`plan_wbtest.mbt` physical lowering test).
- **L57-58 `LogicalType` list**: omits most real variants — `src/engine/logical_type.mbt` also has `UTinyInt`, `USmallInt`, `UInteger`, `UBigInt`, `UHugeInt`, `Uuid`, `Decimal`, `Bignum`, `Bit`, `Timestamp{S,Ms,Ns}`, `TimestampTz{Ns}`, `Time{Ns}`, `Null`, `Unknown`.
- **L66-68 "Boxed per-row values are never used on execution hot paths"**: contradicted by ROADMAP order-of-work item 3 (casts/unary still build a `Scalar` per row) and by BENCHMARKS' `BCast` cost section.
- **L72 "Operators are pull-based: `next_chunk()`"**: the only `next_chunk` in `src/engine` is `ChunkStream::next_chunk` (`stream.mbt:35`); the plan path is `execute_physical_full`/`execute_physical_bounded` returning a materialised `Relation` (`physical.mbt:152/595`). Pull applies to the stream facade, not to physical operators.

### `CONFORMANCE.md`
- **L3-4 "Until the generator (issue 0007) lands"**: `issues/done/0007-conformance-dashboard.md` exists; the marked block and `scripts/conformance.mjs` exist; `ci.yml` job `conformance-drift` regenerates and runs `git diff --exit-code CONFORMANCE.md`.
- **L26 `scripts/conformance.sh`**: file does not exist (`ls scripts/conformance.sh` -> No such file); the block's own marker says `scripts/conformance.mjs`.
- **L52 "DuckDB 2.0.0"**: `manifests/oracle.json` primary/snapshot lane is 2.0.1; SLT manifest tag is `v2.0.1`.
- **L57-58 "UNSUPPORTED cases are DECIMAL literals and SUM's HUGEINT"**: the generated table directly above shows `UNSUPPORTED = 0` for js, wasm-gc, wasm and native.
- **L68 "Suite totals are generated into the block above"**: there is no suite block in this file; `conformance.mjs` writes suite totals to `SUITE-STATUS.md` (the block above is corpus + SLT counters only).
- **L71-83 feature table**: "Aggregate functions NOT_RUN" contradicts implemented SUM/AVG/MIN/MAX (BENCHMARKS, `architecture_contract_wbtest.mbt`, `aggregate_state_wbtest.mbt`); "JOIN NOT_RUN" contradicts `join_wbtest.mbt`; "Scalar functions ... not implemented" contradicts the 6,004-line `src/engine/scalar_fn.mbt` and UNSUPPORTED root causes that name only missing functions.
- **L100-105 vs L117-122**: the same file says `browser-wasm/*` is "Deliberately not required" and "is now required". `ci.yml` contains the retry/fallback described in L117-122, so L100-105 is the stale paragraph.
- **L87 "12 status checks"**: `ci.yml` defines 13 check runs (3 native matrix cells + 10 others); 13 minus the declared advisory `macos-latest` cell = 12, so the arithmetic is consistent, but branch-protection state is not in the checkout and cannot be verified locally.

### `SUITE-STATUS.md`
- Generated by `scripts/conformance.mjs`; `conformance-drift` diffs **only** `CONFORMANCE.md`, so this file can silently drift despite being generated. Its `js` row (995) matches today's suite exactly; the other rows are machine/header dependent by design.

### `ROADMAP.md`
- **L5 edit residue**: "That engine no longer exists. — JOIN, window functions, subqueries, Parquet." is a broken sentence.
- **L28-29 "Not started: the optimizer and its off-switch, streaming for blocking operators"** contradicts item 8/9 (both implemented; optimizer has a 7-shape equivalence test) and the ordered/grouped stream tests.
- **L38-39 "ten files is a sample ... SKIP is half the corpus"**: 366 files; 2,203/8,659 SKIP (~25%).
- **L16 "ten injected faults ... one control"**: `comparator_fault_wbtest.mbt` has 10 tests total = 1 control + 9 failing injections (off by one).
- **L24 "four searched directories"**: the ingested corpus is a flat 366-file set (`manifest.json`); the four-directory search is pre-ingestion history.
- **L25 "browser lanes promoted to required"** conflicts with CONFORMANCE L100-105 (see above); **L26 "six stale claims were corrected ... re-derived from the code"** is a process claim with no mechanism, and this audit finds stale claims in the same documents.

### `BENCHMARKS.md`
- **L16-30 insertion-sort narrative** describes an algorithm that no longer exists (merge sort, L88-103); "`ORDER BY` on 100 000 rows ... not measurable at all today" is false after the rewrite.
- **L41 time-to-first-chunk "NOT RUN -- impossible by construction"**: measured later in the same file (L131-134: 1,151 µs) and item 9 is marked done.
- **L142-145 "`ORDER BY`, `GROUP BY`, `DISTINCT`, `OFFSET` and `VALUES` are refused explicitly by `Database::stream`"**: ORDER BY and GROUP BY now stream (computed once, emitted in chunks); OFFSET/VALUES remain blocking, so the list is partly stale.
- **L387 "`Table.rows` is `Array[Array[Scalar]]`"**: `Table` (`database.mbt:3`) has `mut typed : Array[Column]?` plus a bounded `pending` write buffer; no `Table.rows` field exists (the `rows` fields at `database.mbt:1796/1886/1955` belong to other structs).
- **L291-293 "The next step ... making the scan hold the table ... recorded in ROADMAP.md"**: done (table-backed scan, L226-238); ROADMAP item 6/9 records it as done.
- Baseline numbers in L8-14 and the sort ladder in L18-23 match `benchmarks/baseline.json` byte-for-value (193896/133489, 3182/5302, 27632/40610, 49136/56213, 4727/9574; 139/21415, 264/81877, 552/334610, 1076/1349439; bundle 488,484 B; units µs). This section is R (duplicate of the committed JSON), not S.

### `MIGRATION.md`
- **L99-101** (0.8.0 section) says native builds are tested against `1.5.6` and `2.0.0`; the current matrix is `1.5.6` and `2.0.1`. Release-scoped history, but the present tense is misleading now.
- Otherwise verified true: `src/deprecated.mbt` absent; `FixtureCase`, `fixture_cases`, `NativeLogicalType`, `NativeVector`, `NativeDataChunk` absent from `src/pkg.generated.mbti`; `Config::create` aborts on wasm stubs (`duckdb_unsupported.mbt:257`); `.tool-versions` = `1.0.0-rc1+3c0520448`; `Backend` derives `Debug` (`duckdb_capabilities.mbt:16`).

### `README.mbt.md`
- **L233 broken command**: `moon build --target-native -- ...` -> `error: unexpected argument '--target-native' found` (the flag is `--target native`).
- **L160 "There is no typed accessor yet"** (TIMESTAMPTZ_NS): `Value::as_timestamp_ns` exists (`src/duckdb_typed_result.mbt:441`) and MIGRATION L456 advertises it; no `Vector`-level accessor was found, so the sentence is imprecise rather than wholly wrong.
- Verified clean: the generated support-matrix block reproduces byte-identically; `check_duckdb_pins.mjs` passes and enforces both the Native table row and the package pins; Node/WASM version rows match `ci.yml` and `package.json`; the 366-file / 8,302-pass numbers match.
- Risk: every MoonBit sample is fenced `mbt nocheck`, so none is compiled; the `--target-native` rot is the proof that samples drift unchecked.

## Never referenced

| file | referenced by (non-audit paths) | note |
|---|---|---|
| `AGENTS.md` | none | Only `docs/audit/PRE-REGISTRATION.md` mentions it; the agent harness reads it implicitly, but no code, CI job, script or other doc links it. |
| `ARCHITECTURE.md` | `src/engine/moon.pkg` comment, `docs/BASELINE.md`, `issues/open/0001-audit-baseline.md` | Actively cited by the engine package comment. |
| `CONFORMANCE.md` | `ci.yml`, `scripts/conformance.mjs`, `scripts/unsupported_report.mjs`, `SUITE-STATUS.md`, `manifests/corpus.json`, `src/cmd/conformance/moon.pkg`, `issues/done/0007` | Central dashboard; drift-gated. |
| `SUITE-STATUS.md` | `scripts/conformance.mjs`, `CONFORMANCE.md` | Written by the generator; drift not gated. |
| `ROADMAP.md` | `BENCHMARKS.md` only | No code/CI reference; a doc island. |
| `BENCHMARKS.md` | `ROADMAP.md` only | No code/CI reference; a doc island. |
| `MIGRATION.md` | `README.mbt.md`, `src/moon.pkg`, `issues/done/0009` | Linked from README and the package config rationale. |
| `README.mbt.md` | `moon.mod` (`readme =`), `ci.yml`, `scripts/support_matrix.sh`, `scripts/check_duckdb_pins.mjs`, `.github/dependabot.yml`, `src/cmd/support_matrix/main.mbt` | Highest-traffic enforced doc. |

Also relevant: `docs/UNSUPPORTED.md` is generated by `scripts/unsupported_report.mjs` but **no CI job runs that generator**, so the unsupported backlog can drift ungated (conformance-drift only covers `CONFORMANCE.md` and `slt_expectations_wbtest.mbt`). Recommend `enforce:new CI step node scripts/unsupported_report.mjs && git diff --exit-code docs/UNSUPPORTED.md docs/unsupported.json`.

## Byte summary

| file | total | R | M | J | S | U | recommend delete | recommend keep | recommend rewrite |
|---|---|---|---|---|---|---|---|---|---|
| `AGENTS.md` | 3205 | 939 | 964 | 500 | 802 | 0 | 1172 | 1464 | 569 |
| `ARCHITECTURE.md` | 6217 | 2306 | 1749 | 575 | 1587 | 0 | 2456 | 2324 | 1437 |
| `CONFORMANCE.md` | 6313 | 0 | 1413 | 3073 | 1827 | 0 | 731 | 4486 | 1096 |
| `SUITE-STATUS.md` | 476 | 0 | 476 | 0 | 0 | 0 | 0 | 476 | 0 |
| `ROADMAP.md` | 5319 | 421 | 1901 | 938 | 2059 | 0 | 881 | 2839 | 1599 |
| `BENCHMARKS.md` | 19581 | 543 | 469 | 16101 | 2468 | 0 | 543 | 4715 | 14323 |
| `MIGRATION.md` | 23538 | 0 | 0 | 0 | 0 | 23538 | 0 | 23538 | 0 |
| `README.mbt.md` | 24877 | 0 | 2833 | 0 | 156 | 21888 | 0 | 24721 | 156 |
| **total** | **89526** | **4209** | **9805** | **21187** | **8899** | **45426** | **5783** | **64563** | **19180** |

`recommend keep` = rows marked keep or enforce (enforce already exists, or is one named new check). `recommend rewrite` = J/S rows worth keeping only in condensed form. `recommend delete` = R/S rows that should disappear outright.

Aggregate reading: of 89,526 B, 4209 B (4.7%) restates code/structure and 8899 B (9.9%) is stale or false; 45426 B (50.7%) is user-facing and out of scope; 21187 B (23.7%) is judgment, of which most of BENCHMARKS is a chronological log that should be condensed.

## Per-file verdict

| file | agent-facing | verdict |
|---|---|---|
| `AGENTS.md` | yes | Keep as the single root guide, but rewrite: drop MoonBit language/tooling restatements (L14-19, 45-53, 65-69), fix `moon.pkg`/`moon.mod`/`agent-todo.md`, delete the `deprecated.mbt` rule, and replace `moon info && moon fmt` with the truth that `moon fmt --check` is red on the generated corpus and must be excluded. Keep the DuckDB 1.5.6/2.0.1 shim section — it is the non-obvious, load-bearing part. |
| `ARCHITECTURE.md` | yes | Keep rules 1, 3 and 4 (they map to the engine-isolation job and the package graph); add a check for rule 2 (src->engine) or defer it. Delete the ASCII diagrams, the `LogicalType` enumeration and the restated data-model bullets; delete every stale implemented/planned row and let the generated CONFORMANCE/UNSUPPORTED dashboards carry status. Target ~2.5 KB. |
| `CONFORMANCE.md` | yes | Keep the marked generated block and the metric definitions; they are correct and drift-gated. Delete/rewrite the hand prose around it: L3-4, 26, 52, 57-58, 68, 100-105. Replace the hand-maintained feature table with a generated one (or delete it). Target ~4 KB. |
| `SUITE-STATUS.md` | yes | Keep (476 B) as an informational artifact, but either add it to `conformance-drift` (`git diff --exit-code SUITE-STATUS.md` would have to accept machine-dependent rows, so prefer deleting the file and pointing at `moon test`) or mark it explicitly non-reproducible. It duplicates `moon test` output that an agent can obtain directly. |
| `ROADMAP.md` | yes | Rewrite to ~1.5 KB: delete the 14-row done-table (every row is already enforced by a named wbtest/script), fix the garbled sentence, delete the "not started" claim that contradicts item 8/9, and delete the stale ten-files/SKIP claims. Keep the non-goals list and the compatibility policy; both are genuine judgment. |
| `BENCHMARKS.md` | yes | Condense hard: keep the four measurement rules, the committed baseline numbers as a link to `baseline.json`, and one current results table (filter 2.96x, GROUP BY 5.0x, merge sort 283x, table-backed scan 560x, LIMIT 16 µs). The ~14 KB chronological log has rotted in place (insertion sort, time-to-first-chunk NOT RUN, Table.rows, stream refusals). Target ~5 KB. |
| `MIGRATION.md` | partly | No agent-facing reduction needed (all U). Keep as the user migration guide. Optional: add a CI check that the 1.0.0 section's removed-symbol lists stay absent from `src/pkg.generated.mbti`. |
| `README.mbt.md` | partly | Keep (user-facing). Fix L233 (`--target native`) and L160 (as_timestamp_ns). Extend `check_duckdb_pins.mjs` to also compare the Node/WASM table rows and the toolchain-pin sentence against `ci.yml`/`package.json`/`.tool-versions`. Consider compiling the `mbt nocheck` samples or deleting the least-maintained ones. |

## Limitations

- GitHub branch-protection state (which checks are actually required) is not in the checkout; claims about the 12 required checks can only be checked for arithmetic consistency against `ci.yml`, not verified.
- The native/wasm suite rows in `SUITE-STATUS.md` were not re-run here (native links libduckdb); only the js row was verified (995/995).
- Benchmark after-numbers were not re-measured; only the baseline table was checked against `benchmarks/baseline.json`.
- **Byte counts** cover the eight audited files at their on-disk state on 2026-12-08 06:19-06:26; other agents were concurrently adding enforcement files to the same tree, and none of the eight audited files were modified while this report was produced.
