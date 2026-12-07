# Enforcement map

This repository asks agents to follow rules that, until now, existed only as prose in
`AGENTS.md`, `docs/handoffs/README.md` and the dashboards. Prose is not a gate: a rule nobody
runs is advice, and a rule that has already drifted is invisible. This file maps every
maintenance rule to one of four states:

- **New offline gate** -- `scripts/check_agent_text.mjs` or `scripts/check_repo_rules.mjs`,
  run by `.github/workflows/agent-text.yml` on every push to `main` and every pull request.
- **Existing CI** -- a job in `.github/workflows/ci.yml`; not duplicated here.
- **Deferred** -- not executable with the current tree or toolchain, with the concrete blocker
  and the change that would close it.
- **Stale prose** -- the stated rule does not match the repository; nothing can enforce it
  until the text is corrected.

The two offline checks use the Node standard library only: no dependencies, no network, no
MoonBit install. They are the cheap half of the split. Anything that needs a DuckDB header, a
browser, or `moon` stays in `ci.yml` or is listed as deferred below. This file lives under
`docs/audit/`, which discovery deliberately excludes from the agent-text byte budget (audit
evidence is not guidance an agent reads on every task).

## Rule map

| Rule | Stated in | Enforced by | State |
|---|---|---|---|
| Agent-facing text is registered with kind, budget and note | repository-wide policy introduced by this change | `scripts/check_agent_text.mjs` + `agent-text.yml` | new gate |
| Future `skills/` and Cursor rule files are registered | same discovery rule | `check_agent_text.mjs`: `*.md`, `*.mdc`, `*.cursorrules`, `SKILL.md`, nested `AGENTS.md`/`CLAUDE.md` | new gate |
| `AGENTS.md` stays within 1280 bytes | introduced by this change as a budget target | `check_agent_text.mjs` cap (`agentsMdCapBytes`), now 1280 for a 1,209-byte guide | new gate |
| No `DUCKDB_API_VERSION_AT_LEAST` under `src/` | `AGENTS.md` (DuckDB version-specific code) | `scripts/check_repo_rules.mjs` | new gate |
| `#deprecated` only in `deprecated.mbt` | `AGENTS.md` (coding convention) | `scripts/check_repo_rules.mjs` | new gate (vacuous today: no `deprecated.mbt`) |
| `src/engine` imports only `moonbitlang/core` | `ARCHITECTURE.md`, `AGENTS.md` | `scripts/check_repo_rules.mjs` + `engine-isolation` CI job | new gate + existing CI |
| Every `docs/handoffs/**/*.sql` has an `.expected` and vice versa | `docs/handoffs/README.md` | `scripts/check_repo_rules.mjs` | new gate |
| Every file named in `src/moon.pkg`'s `targets` block exists | `src/moon.pkg` (four stale entries survived deleted PBT files) | `scripts/check_repo_rules.mjs` | new gate |
| A moved handoff carries `-- Status: fixed ...` | `docs/handoffs/README.md` | `scripts/check_repo_rules.mjs` | new gate; 5 pre-existing files grandfathered |
| Handoff `.expected` still matches pinned DuckDB 2.0.1 and the engine | `docs/handoffs/README.md` | `node scripts/check_handoffs.mjs` in the `handoffs/oracle-and-engine` CI job | new CI job |
| libduckdb 1.5.6 and 2.0.1 compile from one shim | `AGENTS.md`, `ci.yml` native matrix | `native/*` matrix job | existing CI |
| `install_libduckdb.sh` handles the pre-2.0 zip and the 2.0 tarball layout | `AGENTS.md` | the native matrix installs both versions | existing CI |
| Every 2.0-only constant is guarded by `DUCKDB_MB_HAS_DUCKDB2` | `AGENTS.md` | the 1.5.6 lane fails to compile otherwise | existing CI (indirect) |
| NULL payload is never read before `duckdb_vector_get_validity` | `AGENTS.md` | no static check; the 2.0.1 native tests are the only signal | deferred |
| Version-dependent tests branch on `SELECT version()` | `AGENTS.md` | review only; no static check | deferred |
| Engine bundle has no wasm, DuckDB, Node built-in or network | issue 0005, `ARCHITECTURE.md` | `engine-isolation/no-libduckdb` CI job | existing CI |
| `CONFORMANCE.md`, `SUITE-STATUS.md`, `docs/UNSUPPORTED.md` and `docs/unsupported.json` are generated, not typed | their generators | `conformance-drift` CI job, which now re-runs both generators and diffs all four | existing CI, extended |
| README support matrix is generated from `BackendCapabilities` | `README.mbt.md`, `ci.yml` | `support-matrix-drift` CI job | existing CI |
| DuckDB pins agree across `ci.yml`, README, `package.json`, oracle | `AGENTS.md` | `duckdb-pins` CI jobs | existing CI |
| Block style: every block separated by `///|` | `AGENTS.md` (coding convention) | none; all 291 tracked `.mbt` files contain `///|`, but block *separation* needs a parser | deferred |
| `moon fmt` formats the code | `AGENTS.md` (tooling, deleted) | `quality/format-interface` CI job: `moon fmt --check src src/engine src/quack src/pbt src/cmd`, scoped around the generated corpus | new CI job |
| `moon info` leaves no `.mbti` drift | `AGENTS.md` (tooling, deleted) | `quality/format-interface` CI job: `moon info && git diff --exit-code -- '*.mbti'` | new CI job |
| Snapshot updates via `moon test --update` are intentional | `AGENTS.md` (tooling, deleted) | `quality/format-interface` CI job: `moon test --target js --update && git diff --exit-code` | new CI job |
| The pull-based stream returns the same rows as `execute` for every shape it accepts | `src/engine/stream.mbt` scope comment (deleted prose said DISTINCT was refused) | `src/engine/stream_wbtest.mbt` test "stream: DISTINCT is computed, not silently dropped" | new test; defect found and fixed by this audit |
| `moon check` is the lint gate | `AGENTS.md` (tooling) | `moon check` in native, js and targets jobs | existing CI |
| `moon doc` | issue 0006, `ci.yml` | native job | existing CI |
| `moon coverage analyze` | `AGENTS.md` (tooling) | none; advisory, not a merge criterion | deferred |
| `agent-todo.md` lists small tasks | was `AGENTS.md` | file never existed; the sentence is deleted | stale prose, removed |
| Packages are declared by `moon.pkg.json` / `moon.mod.json` | was `AGENTS.md` | actual files are `moon.pkg` and `moon.mod`; the paragraph is deleted | stale prose, removed |
| Required checks and browser-wasm promotion | was `CONFORMANCE.md` (prose deleted; it contradicted itself) | GitHub branch protection is not repository state | deferred (needs API access) |
| Zero-test target guard | `ci.yml` targets job | `targets/*` CI job | existing CI |

## New gate 1: agent-facing text

`node scripts/check_agent_text.mjs` (also `pnpm check:agent-text`):

1. Discovers `*.md`, `*.mdc`, `*.cursorrules`, `SKILL.md`, and nested `AGENTS.md`/`CLAUDE.md`
   everywhere except `.git`, `node_modules`, `_build`, `.mooncakes`, `.pnpm-store`, `.tmp-sw`,
   `.audit`, and `docs/audit/**`. Symlinks are skipped, so `README.md -> README.mbt.md` is one
   file, not two.
2. Requires every discovered file to be an entry in `docs/agent-text.json` with `kind`
   (`handwritten`, `generated`, `user-facing`, `data`), `budgetBytes`, and a one-line note.
   A future `skills/` or Cursor rules file is discovered by the same walk; its failure message
   says it must be registered.
3. Rejects stale entries, missing files, unknown kinds, malformed budgets, and files over
   budget.
4. For `kind: generated`, requires a `generator` naming an existing repository script, plus a
   `Generated by` marker in the file that names that script. An external generator
   (`external:aletheia`) is accepted only with a warning, because CI cannot re-run it.
5. Caps `AGENTS.md` at `agentsMdCapBytes` (1,280 today; the guide is 1,209 bytes).
6. Prints a table and the total bytes; exits non-zero on any violation.

`docs/unsupported.json` is listed as `kind: data`: discovery does not select JSON, but the
ledger is agent-facing by size and must not grow unnoticed. Data entries are the only ones
allowed outside discovery.

## New gate 2: static repository rules

`node scripts/check_repo_rules.mjs` (also `pnpm check:repo-rules`) checks:

1. `DUCKDB_API_VERSION_AT_LEAST` appears nowhere under `src/` (it still answers 1.5.6 in the
   2.0 headers, so it would silently select the wrong branch).
2. `#deprecated` appears only in a file named `deprecated.mbt`.
3. `src/engine/moon.pkg` imports only `moonbitlang/core` (the dependency direction is
   `f4ah6o/duckdb -> f4ah6o/duckdb/engine`).
4. Every `.sql` under `docs/handoffs/` has its `.expected` pair and every `.expected` has its
   `.sql` (74 pairs today: 46 fixed, 28 open).
5. Every `.sql` under `docs/handoffs/fixed/` contains a line starting `-- Status: fixed`.
   Five pre-existing files are grandfathered by an explicit list in the script; a new fixed
   handoff without the line fails immediately. Remove an entry when the line is added; the
   script warns when an entry becomes stale.

## Evidence collected while writing this file (2026-12-08)

- `node scripts/check_agent_text.mjs` -> PASS, 31 files, 393782 bytes against a 409258-byte
  budget. Warnings: `AGENTS.md` was 3,205 bytes before this change (over the 3,072 target); the
  rewritten guide is 1,209 bytes and the cap is 1,280, so the warning is gone. Also,
  `src/duckdb.pbt.md` is generated by the external Aletheia tool.
- `node scripts/check_repo_rules.mjs` -> PASS (5 checks), 74/74 handoff pairs, plus the five
  grandfathered `-- Status: fixed` warnings.
- `moon fmt --check` -> exit 255, with exactly one differing file:
  `src/differential/slt_corpus.mbt` (1,313,195 bytes), whose header says `Generated by
  scripts/generate_slt_corpus.py. Do not edit by hand.` The formatter wants the generated
  constructor calls laid out differently. A scoped check passes:
  `moon fmt --check src/engine` and `moon fmt --check src/cmd` both exit 0.
  **Caveat:** do not run bare `moon fmt` (which is what `justfile` does) as a gate or a
  cleanup: it rewrites the generated corpus and produces a diff that is then required by the
  next regeneration. Close this by making `scripts/generate_slt_corpus.py` emit formatted
  output (or by using a formatter exclusion once MoonBit supports one), then add
  `moon fmt --check` on the generated packages. Until then the gate must be scoped to
  packages that contain no generated sources.
- `moon info` -> `Finished. moon: no work to do`; hashes of all 13 `pkg.generated.mbti` files
  are unchanged. Interface drift is therefore zero today, but no CI job would notice if it
  were not.
- `moon test --update` was not run here on purpose: it mutates tracked snapshots, and the
  probe that matters is `moon test --update && git diff --exit-code` on a clean tree, which
  belongs in a MoonBit job, not in this node-only workflow.
- 291 tracked `.mbt` files all contain `///|`; that is the floor the prose rule describes, not
  the block-separation property itself.
- `git ls-files` shows the generated `src/differential/slt_corpus.mbt` is committed, so a
  format gate today fails on a file no human is allowed to edit.

## Deferred rules and how to close them

| Rule | Blocker | Closing change |
|---|---|---|
| `moon fmt --check` over the whole tree (not just the packages with no generated sources) | the generated `src/differential/slt_corpus.mbt` already fails the formatter | make `scripts/generate_slt_corpus.py` emit formatted output, or use a formatter exclusion when MoonBit provides one |
| NULL payload rule | a static grep cannot tell an unchecked payload read from a guarded one; this is a C-level dataflow property | a native 2.0.1 test that fills a validity buffer with garbage, or a clang static-analyzer rule |
| Version-branching rule | needs test-source analysis (`SELECT version()` versus a version API) | a MoonBit lint or an AST-level node check once the parser is available |
| Block style `///|` | needs a parser to know where a top-level declaration starts | MoonBit formatter/linter rule; the file-level presence check is already true |
| Required checks and browser-wasm promotion | branch protection is GitHub settings, not repository state | read the branch protection API with a token in a scheduled job |
| `moon coverage analyze` | coverage is advisory and needs a test build per target | a non-gating report job, if coverage ever becomes a merge criterion |

## Prose found false or unenforceable (and deleted)

- `AGENTS.md` pointed at `agent-todo.md`, which never existed. Deleted.
- `AGENTS.md` named `moon.pkg.json` and `moon.mod.json`; the repository uses `moon.pkg` and
  `moon.mod`. Paragraph deleted.
- `AGENTS.md`, `ARCHITECTURE.md`, `ROADMAP.md`, `CONFORMANCE.md`, `BENCHMARKS.md`,
  `docs/BASELINE.md`, `docs/HANDOFF.md` and `src/duckdb.pbt.md` all contained stale claims
  (see `docs/audit/INVENTORY.md`); the files are deleted, not corrected, because every live
  fact they carried is now generated, enforced, or in the commit history.
- `docs/handoffs/README.md` required `-- Status: fixed ...` when a pair moves into `fixed/`,
  but five fixed scripts never got the line: `14-string-comparison.sql`,
  `18-aggregate-min-varchar.sql`, `46-path-family.sql`, `47-path-join-incompatible.sql`,
  `48-path-join-absolute.sql`. They are the explicit grandfather list in the static check; new
  fixed pairs fail without the line.
- The NULL-payload rule and the `SELECT version()` rule are real requirements but not
  statically checkable without a C dataflow analysis or an AST, so they remain review rules
  and stay in the minimal guide.

## Adding a new agent-facing file

Run `node scripts/check_agent_text.mjs`; it lists every discovered file that is not registered.
Add an entry to `docs/agent-text.json` with the current size rounded up as `budgetBytes`, a
`kind`, and a note. For a new `skills/` directory or Cursor rule (`.md`, `.mdc`, `.cursorrules`,
`SKILL.md`), registration is mandatory: discovery finds it whether or not the manifest does,
and the check fails with that instruction until it is listed. Generated files must also name
their generator; prefer a repository script over `external:<tool>` so CI can re-run it.

## CI wiring added or extended by this change

| Job / workflow | State | What it now gates |
|---|---|---|
| `.github/workflows/agent-text.yml` | **new** | `scripts/check_agent_text.mjs` and `scripts/check_repo_rules.mjs` on every push and pull request |
| `quality/format-interface` (in `ci.yml`) | **new** | scoped `moon fmt --check`, `moon info` + `.mbti` drift, `moon test --target js --update` + snapshot drift |
| `conformance-drift` (in `ci.yml`) | **extended** | regenerates `docs/UNSUPPORTED.md` and `docs/unsupported.json` too, and diffs all four generated documents |
| `handoffs/oracle-and-engine` (in `ci.yml`) | **new** | every handoff pair through the pinned 2.0.1 oracle and through the engine |
| `src/engine/architecture_contract_wbtest.mbt` | **new tests** | the executable form of the architecture claims (chunk size, NULL semantics, streaming, determinism, typed storage) |
| `src/engine/stream_wbtest.mbt` | **new test** | the pull-based stream must return the same rows as `execute` for DISTINCT |

`scripts/lib/moon_pkg.mjs` holds the `moon.pkg` import parser shared by the rule checks, and
`scripts/lib/moon_pkg.test.mjs` pins the cases the first version got wrong: `test-import` /
`wbtest-import` blocks, `for "test"` markers, a brace on the next line, CRLF endings, and
comments that merely name a forbidden spelling. The tests run in `agent-text/static-rules`.
