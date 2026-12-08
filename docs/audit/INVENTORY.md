# Agent-text inventory and classification

Scope: every unstructured text file an agent working in this repository could be expected to
read: root instructions, architecture/specification Markdown, generated status documents, issue
files, hooks/templates and audit logs. `LICENSE`, `README.mbt.md` and `MIGRATION.md` are
package/user documentation; they are classified `U` (out of scope) rather than deleted, and are
reported so the total is honest.

Repositories searched for agent rules: **zero skill files, zero Cursor rules**, no `.claude/`,
no `.agents/`, no nested `AGENTS.md`, no `CLAUDE.md`. The whole skill surface of this repository
is the root `AGENTS.md`; the session-level skill catalog is not a repository file and is
identical for every agent, so it is a constant of the evaluation rather than a repository text.

Method: every file was read and every line range was assigned exactly one class. The raw
per-claim tables are in `docs/audit/raw/root.md`, `docs/audit/raw/docs.md` and
`docs/audit/raw/misc.md`; this file is the consolidated result.

## Classes

| Class | Meaning | Action |
|---|---|---|
| **R** | restates code, types, package layout, or a test | delete; the code is the source of truth |
| **M** | mechanically enforceable | move to a check (compiler, formatter, linter, generated-drift job, test), then delete the prose |
| **J** | judgment that no check can decide | keep only if concise and non-obvious; rewrite into the minimal guide |
| **S** | stale or false | delete; evidence in the raw report |
| **U** | user-facing, not agent instruction | out of scope; keep and report |

## Inventory

| File | Bytes | Lines | Role | Agent-facing | Verdict |
|---|---:|---:|---|---|---|
| `AGENTS.md` | 3,205 | 72 | root agent instructions | yes | rewrite to ~1.2 KB |
| `ARCHITECTURE.md` | 6,217 | 117 | architecture spec | yes | delete |
| `BENCHMARKS.md` | 19,581 | 427 | benchmark narrative | yes | delete (numbers live in `benchmarks/baseline.json`) |
| `CONFORMANCE.md` | 6,313 | 128 | conformance dashboard + prose | yes | keep generated block; move prose into the generator |
| `MIGRATION.md` | 23,538 | 518 | release migration guide | U | keep |
| `README.mbt.md` | 24,877 | 660 | package README (+ symlink `README.md`) | U | keep (generated matrix already drift-checked) |
| `ROADMAP.md` | 5,319 | 56 | plan and status | yes | delete |
| `SUITE-STATUS.md` | 476 | 13 | generated suite table | yes | keep as generated artifact |
| `docs/BASELINE.md` | 6,382 | 143 | historical audit snapshot | yes | delete |
| `docs/UNSUPPORTED.md` | 8,956 | 93 | generated backlog | yes | keep as generated artifact |
| `docs/HANDOFF.md` | 109,120 | 1,567 | session handoff log | yes | delete |
| `docs/handoffs/README.md` | 3,213 | 58 | handoff contract | yes | keep a short form; enforce the rest |
| `refs/ffi.md` | 18,545 | 547 | upstream MoonBit FFI manual excerpt | no (reference) | delete (zero repo-specific lines) |
| `src/duckdb.pbt.md` | 70,768 | 2,812 | Aletheia-generated PBT output | no (generated) | delete (dead generator, wrong source path) |
| `.githooks/README.md` | 452 | 21 | hook instructions | yes | delete (hook is not installed and does nothing) |
| `.github/PULL_REQUEST_TEMPLATE/pbt.md` | 1,106 | 41 | PR checklist | yes | delete (Aletheia is dead; every item unenforced) |
| `issues/` (14 files) | 15,592 | 379 | work items | yes | delete (all seven "open" issues are already done) |
| `tests/sqllogictest/audit-round2.txt` | 7,622 | 160 | audit data | no (data) | keep (referenced by a test) |
| `tests/sqllogictest/audit-round4.txt` | 28,040 | 578 | audit data | no (data) | keep |

Totals: **359,343 bytes over 32 files** (plus two data logs). Excluding the 99,042 user-facing
bytes, the agent-facing surface is **260,301 bytes**: 107,124 restatement, 13,170 mechanically
enforceable, 27,369 judgment, and 112,638 stale/false. 232,932 bytes (89.5% of the agent-facing
surface) is deleted; the surviving judgment compresses to a ~1.2 KB root guide.

### Class totals by report

| Report | Files | Bytes | R | M | J | S | U |
|---|---:|---:|---:|---:|---:|---:|---:|
| root documents | 8 | 89,526 | 4,209 | 9,805 | 21,187 | 8,899 | 45,426 |
| docs, refs, generated PBT | 6 | 216,984 | 91,767 | 1,144 | 4,729 | 100,799 | 18,545 |
| issues, hooks, templates, logs | 18 | 52,833 | 11,148 | 2,221 | 1,453 | 2,940 | 35,071 |
| **total** | **32** | **359,343** | **107,124** | **13,170** | **27,369** | **112,638** | **99,042** |

Per-claim tables with exact line ranges are in the three raw reports.

## Verified stale or false claims (sample)

Each was checked against the tree or a command, not judged by reading alone.

- `AGENTS.md`: names `moon.pkg.json`/`moon.mod.json` (repo uses `moon.pkg`/`moon.mod`), points at
  `agent-todo.md` (absent) and `src/deprecated.mbt` (absent), and says to run `moon fmt` while
  `moon fmt --check` exits 255 on the generated `src/differential/slt_corpus.mbt`.
- `ARCHITECTURE.md`: "61-case corpus" (71 today), "ORDER BY and DISTINCT still refuse the
  pull-based path" (ORDER BY streams; `Database::stream` silently ignores DISTINCT, a real defect
  found during this audit), "ten files, half SKIP" (366 files, ~25% SKIP), and a LogicalType list
  omitting 17 real variants.
- `CONFORMANCE.md`: cites a nonexistent `scripts/conformance.sh`, calls its generated block
  hand-maintained, and contradicts itself about whether `browser-wasm/*` is required.
- `docs/HANDOFF.md`: its counters disagree with the live run; "verified at the commit named at the
  bottom" names a branch, not a commit.
- `docs/BASELINE.md`: every number superseded (104/104 tests, wasm "0 tests", a repaired
  target-gating defect).
- `src/duckdb.pbt.md`: generated 2026-01-14 against `/Users/fu2hito/src/moonbit/duckdb.mbt/src`,
  which does not exist; 30 of its 36 property names exist in no file.
- `issues/`: all seven open issues are already implemented in the tree.
- `docs/handoffs/README.md`: requires `-- Status: fixed`; 5 of 46 fixed pairs do not carry it.
- `.githooks/README.md`: `core.hooksPath` is unset, so the hook never runs.

## Enforcement conversions

Everything in class **M** is converted in the same change that deletes its prose. The rule-to-
check mapping is in `docs/audit/ENFORCEMENT.md`; the executable form is
`scripts/check_agent_text.mjs`, `scripts/check_repo_rules.mjs`, the new `quality/format-interface`
CI job, the extended `conformance-drift` job, and `src/engine/architecture_contract_wbtest.mbt`.

## Reduction plan

- Delete every **R**, **S** and converted **M** file listed above.
- Keep generated artifacts (`CONFORMANCE.md` block, `SUITE-STATUS.md`, `docs/UNSUPPORTED.md`,
  `docs/unsupported.json`, `benchmarks/baseline.json`) as build outputs with drift checks, not as
  instructions.
- Replace the root `AGENTS.md` with the ~1.2 KB guide that only states rules a check cannot decide.
- Whether the retained generated/operational documents stay in the agent instruction surface is
  decided by the pre-registered ablation (`docs/audit/PRE-REGISTRATION.md`), not by this inventory.