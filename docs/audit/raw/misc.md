# misc: issues, git hook, PBT PR template, sqllogictest audit logs, agent-rule inventory

Workspace: `/Users/fu2hito/src/duckdb` @ `0c6bbe0` (2026-12-08; tree audited from `2b3d182`). Auditor: inv-misc / task-3.
Scope: `issues/open/*` (7), `issues/done/*` (7), `.githooks/README.md`, `.githooks/pre-commit`,
`.github/PULL_REQUEST_TEMPLATE/pbt.md`, `tests/sqllogictest/audit-round2.txt`, `audit-round4.txt`.
Classification: R restates code/types/structure; M mechanically enforceable (target named);
J irreducible judgment; S stale/false today; U user-facing / not agent-facing (data or human forms).
Method: every claim was checked against the tree with the commands in section 6; class bytes are
computed by assigning each physical line to one class (sum equals file bytes; method in section 6).

## 1. Per-file headers and claims

### issues/open (7 files)

FILE issues/open/0001-audit-baseline.md | bytes=700 | lines=32 | role=planning issue (unstarted-work spec) | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 6-9 | "Produce docs/BASELINE.md and ARCHITECTURE.md so every later claim has a recorded starting point." | R | delete |
| 10-13 | "Measured gate results, toolchain versions, the four environmental native failures" | R | delete |
| 14-17 | "Fixing anything found; the audit only records." | J | delete |
| 22-25 | "docs/BASELINE.md contains the exact commands and their results" | J | delete |
| 30-32 | "n/a" (Target matrix) | R | delete |

FILE issues/open/0002-engine-skeleton.md | bytes=805 | lines=32 | role=planning issue (unstarted-work spec) | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Create f4ah6o/duckdb/engine with a canonical typed columnar model and tests that execute on all four targets." | R | delete |
| 12 | "LogicalType, ValidityBitmap over FixedArray[UInt64], Scalar, Column/ColumnKind, Chunk, EngineConfig(vector_size)." | R | delete |
| 24 | "moon test -p f4ah6o/duckdb/engine passes on js, wasm-gc, wasm, and native; the package imports nothing from f4ah6o/duckdb." | M | enforce:ci.yml engine-isolation (check/test --target native src/engine) |
| 28 | "Bitmap boundary cases (0,1,63,64,65,2048), NULL vs '' vs 0 distinctness" | R | delete |
| 32 | "js, wasm-gc, wasm, native (ungated)" | R | delete |

FILE issues/open/0004-oracle-recorder.md | bytes=827 | lines=32 | role=planning issue (unstarted-work spec) | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Pin native DuckDB as the semantic oracle and record typed observations that all targets can verify against." | R | delete |
| 12 | "src/cmd/record_oracle; tests/differential/cases.json; recorded/duckdb-2.0.1.json" | S | delete |
| 16 | "Automatic re-recording during test runs; 1.5.6 lane recording." | J | delete |
| 24 | "the snapshot test passes on all four targets" | M | enforce:src/differential/recorded_snapshot_wbtest.mbt |
| 28 | "snapshot_test.mbt (all targets), oracle parity test (native)." | S | delete |

FILE issues/open/0008-known-mismatches.md | bytes=726 | lines=32 | role=planning issue (unstarted-work spec) | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Track unresolved findings as IMPLEMENTATION_BUG, ORACLE_BUG, VERSION_DIFFERENCE, ..." | R | delete |
| 12 | "manifests/known-mismatches.json with seed, minimal schema, SQL, expected, actual, oracle version" | R | delete |
| 24 | "Every recorded mismatch is reproducible from its own entry and is excluded from the PASS numerator." | M | enforce:new wbtest over manifests/known-mismatches.json |
| 28 | "A test asserts every entry has all required reproduction fields." | M | enforce:new wbtest (missing today) |

FILE issues/open/0010-sql-frontend.md | bytes=762 | lines=32 | role=planning issue (unstarted-work spec) | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Turn SQL text into a positioned AST for the P1 grammar without external generator dependencies." | R | delete |
| 12 | "Comments (-- and /* */), string escapes, numeric/string/boolean/date/timestamp literals" | R | delete |
| 16 | "ORDER BY, GROUP BY, joins, subqueries, CTEs, window functions." (as non-goals) | S | delete |
| 24 | "Round-trip and error-position tests pass; syntax errors carry a source position." | M | enforce:src/engine/parser_*_wbtest.mbt |
| 32 | "js, wasm-gc, wasm, native" | R | delete |

FILE issues/open/0011-binder-and-executor.md | bytes=778 | lines=32 | role=planning issue (unstarted-work spec) | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Execute the P1 grammar end to end over 2048-row chunks." | R | delete |
| 12 | "Values/Scan/Project/Filter/Limit operators, Engine::execute and ResultSet." | S | delete |
| 16 | "Optimizer, aggregates, ordering, persistence." (as non-goals) | J | delete |
| 24 | "unsupported constructs return NotSupported rather than a wrong answer." | M | enforce:docs/UNSUPPORTED.md + recorded corpus (71/71) |
| 28 | "Unit tests plus differential corpus on all four targets." | R | delete |

FILE issues/open/0012-differential-corpus.md | bytes=720 | lines=32 | role=planning issue (unstarted-work spec) | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "At least 30 end-to-end cases whose observations match native DuckDB on every target." | M | enforce:CONFORMANCE.md drift (71 cases, 71/71) |
| 12 | "NULL propagation, three-valued logic, integer overflow, CAST failures, division by zero" | R | delete |
| 16 | "Floating-point tolerance cases beyond explicit per-case policies." | J | delete |
| 24 | "No case is skipped invisibly; every UNSUPPORTED entry names the missing feature." | M | enforce:scripts/conformance.mjs + corpus unsupportedReason |
| 28 | "snapshot_test.mbt and the native oracle parity run." | S | delete |

### issues/done (7 files)

FILE issues/done/0003-differential-harness.md | bytes=1190 | lines=39 | role=completion record for a closed issue | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Compare observations rather than internals, and prove the comparator detects a deliberate fault." | R | delete |
| 12 | "DifferentialCase, ComparisonPolicy, Observation, canonical JSON, comparator" | R | delete |
| 24 | "An injected mutation of a candidate observation yields MISMATCH with the correct column, row, and reason." | M | enforce:src/differential/comparator_fault_wbtest.mbt |
| 28 | "Comparator unit tests plus selfcheck_test.mbt fault injection; runs on all four targets." | S | delete |
| 37 | "The native corpus reports 18 PASS and 1 UNSUPPORTED." | S | delete |

FILE issues/done/0005-pure-js-bundle.md | bytes=1048 | lines=39 | role=completion record for a closed issue | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Ship a browser-runnable single JS file that executes SQL with no .wasm and no external module." | R | delete |
| 12 | "src/cmd/engine_demo, scripts/check_engine_isolation.mjs, CI job." | R | delete |
| 24 | "The built bundle references no .wasm, no @duckdb/*, no node built-ins on the engine path" | M | enforce:scripts/check_engine_isolation.mjs (engine-isolation job) |
| 36-38 | "Verified locally: PASS, 407 KB." | S | delete |
| 39 | "Browser E2E remains NOT_RUN because node_modules is absent." | S | delete |

FILE issues/done/0006-ci-cross-target.md | bytes=999 | lines=39 | role=completion record for a closed issue | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Ensure cross-target verification is actually executed in CI, not only locally." | R | delete |
| 12 | "ci.yml targets job (check --deny-warn + test for wasm-gc and wasm) and engine-isolation job" | R | delete |
| 24 | "CI reports non-zero test counts for wasm-gc and wasm; the isolation job proves the engine builds without libduckdb." | M | enforce:ci.yml targets job zero-test guard |
| 39 | "Workflow YAML validated; 7 jobs." | S | delete |

FILE issues/done/0007-conformance-dashboard.md | bytes=973 | lines=39 | role=completion record for a closed issue | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Publish reproducible PASS/FAIL/UNSUPPORTED/SKIP/TIMEOUT/HARNESS_ERROR/NOT_RUN counts" | R | delete |
| 12 | "src/cmd/conformance, CONFORMANCE.md, CI drift check mirroring support_matrix.sh." | R | delete |
| 24 | "The generator defines compatibility, pass rate, and coverage denominators explicitly; CI fails on drift." | M | enforce:ci.yml conformance-drift (git diff --exit-code CONFORMANCE.md) |
| 37 | "scripts/conformance.sh renders the marked block in CONFORMANCE.md" | S | delete |
| 39 | "Verified: 19 cases, 18 PASS, 1 UNSUPPORTED, 0 FAIL on js, wasm-gc, wasm, and native." | S | delete |

FILE issues/done/0009-target-gating-repair.md | bytes=1587 | lines=45 | role=completion record for a closed issue | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8 | "Fix the eleven unsatisfiable [\"and\", \"native\", \"wasm-gc\"] gates identified in docs/BASELINE.md." | R | delete |
| 16 | "changing the condition to [\"or\", \"native\", \"wasm-gc\"]" | R | delete |
| 24 | "native and wasm-gc test counts rise and stay green; the .mbti diff is additive only." | M | enforce:ci.yml targets job |
| 40-41 | "added 59 property tests to every target (none of them had ever executed)" | M | enforce:src/duckdb_pbt_wbtest.mbt (59/59 named prop_*) |
| 42-45 | "Still excluded, with the blocker recorded in src/moon.pkg ... filed as issue 0013." | S | delete |

FILE issues/done/0013-state-machine-repair.md | bytes=2981 | lines=71 | role=completion record for a closed issue | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 8-9 | "Make duckdb_connection_state_machine.mbt and duckdb_appender_state_machine.mbt compile on native and wasm-gc" | R | delete |
| 12-18 | "Clear the 34 remaining lints ... Flip the two entries in src/moon.pkg" | R | delete |
| 44-46 | "The right fix is a small state_name()/command_name() helper used in the assertion messages, not #derive(Show)." | J | delete |
| 48 | "Remaining lints after the errors clear (39): 23 deprecated @gen.int_range calls" | S | delete |
| 50-53 | "appender_state_machine.mbt:823" / "connection_state_machine.mbt:426" | S | delete |
| 69 | "32 state-machine tests now execute (wasm-gc 87 -> 119, native 261 -> 293)" | M | enforce:moon test counts (18+14=32 verified) |
| 70-71 | "moon check --deny-warn is clean on js, wasm-gc, wasm, and native." | M | enforce:ci.yml check --deny-warn steps |

FILE issues/done/0014-split-oracle-package.md | bytes=1496 | lines=39 | role=completion record for a closed issue | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 9-15 | "MoonBit imports are package-wide, so on the native target the whole package links libduckdb" | J | delete |
| 20-22 | "Create f4ah6o/duckdb/differential-oracle holding oracle_native.mbt and the live corpus test" | R | delete |
| 24-27 | "conformance job no longer installs it" | S | delete |
| 36-39 | "otool -L on differential.{internal,whitebox,blackbox}_test.exe reports zero duckdb references" | M | enforce:/usr/bin/otool -L (measured 0 vs 1, section 2) |
| 37 | "The conformance-drift job no longer installs libduckdb" | S | delete |

### hook, PR template, audit logs

FILE .githooks/README.md | bytes=452 | lines=21 | role=developer setup instructions for a git hook | agent-facing=partly

| lines | claim | class | action |
|---|---|---|---|
| 3 | "This pre-commit hook performs automatic checks before finalizing your commit." | S | delete |
| 11-13 | "Make the hook executable if it isn't already: chmod +x .githooks/pre-commit" | R | delete |
| 16-18 | "Configure Git to use the hooks in the .githooks directory: git config core.hooksPath .githooks" | M | enforce:new scripts/check_hooks_path.sh |
| 21 | "The hook will automatically run when you execute git commit" | M | enforce:same check (false today) |

FILE .githooks/pre-commit | bytes=21 | lines=3 | role=executable pre-commit hook | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 3 | "moon check" | R | rewrite:enforce `moon check --deny-warn` (hook is never invoked: core.hooksPath unset) |

FILE .github/PULL_REQUEST_TEMPLATE/pbt.md | bytes=1106 | lines=41 | role=PR checklist for PBT changes (the only PR template) | agent-facing=partly

| lines | claim | class | action |
|---|---|---|---|
| 4-9 | "Blob/Uuid/Union/Bit" ... "Stateful testing (Connection/Appender)" | U | delete |
| 12-13 | "Functions tested" / "New test files": (list what the diff added) | R | delete |
| 22-25 | "Patterns annotated: yes/no" / "Auto-generated: yes/no" / "Sync script run: yes/no" | S | delete |
| 28-30 | "All tests passing: yes/no" / "Native target: yes/no" / "JavaScript target: yes/no" | M | delete (enforced: ci.yml native/js/targets moon test) |
| 36 | "Tests follow naming convention (prop_*)" | M | enforce:new scripts/check_pbt_naming.mjs |
| 37-38 | "Tests use appropriate generators from src/pbt/generators.mbt" / "shrinkers from src/pbt/shrinkers.mbt" | R | delete |
| 39 | "Test seeds are unique for each test" | M | enforce:new scripts/check_pbt_seeds.mjs |
| 40 | "Edge cases are documented" | J | keep |
| 41 | "CI is passing" | M | delete (CI is the check) |

FILE tests/sqllogictest/audit-round2.txt | bytes=7622 | lines=160 | role=data: upstream sqllogictest candidate list for audit round 2 | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 1 | "Candidates re-audited in corpus-expansion round 2 (2026-12-02), one upstream path per line." | R | keep |
| 2 | "Paths are relative to a duckdb v2.0.1 checkout (commit 8d78114e90a53823803660bf821f6073ac87da8c)." | M | keep (SHA equals tests/sqllogictest/provenance.json:4) |
| 3 | "The first 68 are the files round 1 rejected (mismatch > 0); the rest are candidate files" | R | keep (68+88=156 matches docs/HANDOFF.md) |
| 4 | "See docs/HANDOFF.md." | M | keep (HANDOFF.md:942 names this file) |
| 5-160 | 156 upstream `.test` paths | U | keep (input to scripts/audit_slt_candidates.py --list) |

FILE tests/sqllogictest/audit-round4.txt | bytes=28040 | lines=578 | role=data: upstream sqllogictest candidate list for audit round 4 | agent-facing=no

| lines | claim | class | action |
|---|---|---|---|
| 1-4 | "Candidates re-audited in corpus-expansion round 4 (2026-12-03)" / 74 left out, 493 new | R | keep |
| 5-7 | "python3 scripts/audit_slt_candidates.py --upstream-root <checkout> --list ... --results <dir>" | M | keep (flags exist: script lines 250-252) |
| 8-9 | "80 still mismatching (429 steps, minimised under docs/handoffs/49-75)" | S | rewrite: that path no longer resolves |
| 10-11 | "The engine answer is never the expectation: a mismatch is a defect and the file stays out." | J | keep |
| 12-578 | 567 upstream `.test` paths | U | keep |

## 2. Stale claims

Each row is a present-tense statement contradicted by the tree today.

| file:line | stale claim | evidence today |
|---|---|---|
| issues/done/0003:37 | "The native corpus reports 18 PASS and 1 UNSUPPORTED." | CONFORMANCE.md generated block: 71 cases, 71 PASS, 0 UNSUPPORTED, 0 FAIL on js, wasm-gc, wasm, native. |
| issues/done/0003:28 | "selfcheck_test.mbt" | no such file; the fault-injection test is src/differential/comparator_fault_wbtest.mbt. |
| issues/done/0005:39 | "Browser E2E remains NOT_RUN because node_modules is absent." | node_modules/ exists (182 MB, @duckdb + @playwright); ci.yml job `wasm-browser` runs playwright smoke. |
| issues/done/0005:38 | "Verified locally: PASS, 407 KB." | unpinned size claim; bundle rebuilt by CI with no size assertion, so the number is unverifiable and will drift. |
| issues/done/0006:39 | "Workflow YAML validated; 7 jobs." | ci.yml has 8 jobs: native, support-matrix, js, wasm-browser, duckdb-pins, targets, engine-isolation, conformance-drift. |
| issues/done/0007:37 | "scripts/conformance.sh renders the marked block" | scripts/conformance.sh does not exist; the renderer is scripts/conformance.mjs (same stale name in CONFORMANCE.md:26 and src/cmd/conformance/moon.pkg:3). |
| issues/done/0007:39 | "Verified: 19 cases, 18 PASS, 1 UNSUPPORTED" | 71 cases, 71/71 PASS (CONFORMANCE.md). |
| issues/done/0009:42-45 | "Still excluded ... filed as issue 0013." | both files are enabled: src/moon.pkg:38 and :55 gate them `[ "or", "native", "wasm-gc" ]`; 0013 is closed. |
| issues/done/0013:48 | "Remaining lints ... 23 deprecated @gen.int_range calls" | 23 call sites already use `inclusive=false`; the repair is applied, not remaining. |
| issues/done/0013:50-53 | "appender_state_machine.mbt:823", "connection_state_machine.mbt:426" | files are now 996 and 626 lines; the cited lines are inside the assertion blocks, not the model.state/interpolation sites. |
| issues/done/0014:37 | "The conformance-drift job no longer installs libduckdb" | ci.yml conformance-drift still runs `sudo scripts/install_libduckdb.sh 2.0.1 /usr/local` under the comment "Install libduckdb (the native suite in the dashboard links it)". |
| issues/open/0004:12 | "src/cmd/record_oracle ... recorded/duckdb-2.0.1.json" | actual recorder is scripts/record_oracle_cli.py; recording is tests/differential/recorded/duckdb-2.0.1-cli.json. |
| issues/open/0011:12 | "Engine::execute and ResultSet" | neither symbol exists in src; the API is engine/database.mbt `execute_statement`/`execute_select` and typed chunk results. |
| issues/open/0010:16 | non-goals "ORDER BY, GROUP BY, joins, subqueries, CTEs, window functions" | all implemented: src/engine/{join,window,subquery,setop,aggregate}.mbt, recursive_cte_wbtest.mbt. |
| issues/open/0012:28 | "snapshot_test.mbt" | no such file; the cross-target snapshot test is src/differential/recorded_snapshot_wbtest.mbt. |
| .githooks/README.md:3 | "This pre-commit hook performs automatic checks before finalizing your commit." | `git config --get core.hooksPath` exits 1 (unset), so git never runs .githooks/pre-commit; the hook would only run bare `moon check`, not CI's `--deny-warn`. |
| .githooks/README.md:11 | "Make the hook executable if it isn't already" | mode is already 100755. |
| .github/PULL_REQUEST_TEMPLATE/pbt.md:22-25 | "Aletheia Integration ... Patterns annotated / Auto-generated / Sync script run" | Aletheia is not a dependency: moon.mod imports only moonbitlang/quickcheck; .mooncakes/ holds moonbitlang and quickcheck only, so `moon run .mooncakes/f4ah6o/aletheia/...` cannot run. |
| tests/sqllogictest/audit-round4.txt:9 | "minimised under docs/handoffs/49-75" | docs/handoffs/ now holds ids 04-45 only; ids 49-75 live in docs/handoffs/fixed/ (52 files). |

Verified-not-stale (checked because they look like drift):

- `issues/done/0014`: `otool -L` on `differential.{internal,whitebox,blackbox}_test.exe` = 0 duckdb refs; on `differential_oracle.*` = 1 (expected).
- `issues/done/0013`: 18 + 14 = 32 tests in the two state-machine files, matching the claimed +32 deltas.
- `issues/done/0009`: 59 `prop_*` tests in src/duckdb_pbt_wbtest.mbt (59/59); no `"and"` target gate remains in src/moon.pkg.
- audit-log SHA `8d78114e90a53823803660bf821f6073ac87da8c` equals the live pins in tests/sqllogictest/provenance.json:4 and manifest.json:4.
- round4 header arithmetic: 74 + 493 = 567 paths (567 non-comment lines) and 243 + 242 + 80 + 1 + 1 = 567.

## 3. Never referenced

Search: `grep -rl -F <basename>` and `grep -rn 'issues/'`, excluding .git, node_modules, _build, .mooncakes, .pnpm-store, .tmp-sw.

| file | inbound references | verdict |
|---|---|---|
| issues/open/*.md (7) | 0 by path in committed files. Issue *ids* appear only in data: manifests/known-mismatches.json:33 `"0011-binder-and-executor"`, :52 and :62 `"0003-differential-harness"`. | orphaned planning docs; the two registry rows would dangle if the ids are deleted (rename to rule ids first) |
| issues/done/*.md (7) | 0 by path in committed files | orphaned history; git log + docs/HANDOFF.md already hold it |
| .githooks/README.md | 0 by path except docs/audit/PRE-REGISTRATION.md:16 (audit baseline list) | inert; nothing reads it |
| .githooks/pre-commit | 0; mentioned only by .githooks/README.md:13 | inert |
| .github/PULL_REQUEST_TEMPLATE/pbt.md | 0 textual references (PRE-REGISTRATION.md:16 names the directory) | GitHub applies it as the default template to *every* PR, including non-PBT PRs |
| tests/sqllogictest/audit-round2.txt | docs/HANDOFF.md:942 (names file + exact command); src/differential/slt_wbtest.mbt:531 (comment) | referenced; keep |
| tests/sqllogictest/audit-round4.txt | only its own lines 6-7. docs/HANDOFF.md:1244 describes round 4 but does not name the list. | unreferenced data; keep only as the provenance of the round-4 ingestion |

Cross-audit interaction (state at 2026-12-08, uncommitted worktree): the parallel audit
reduction added `docs/agent-text.json` + `scripts/check_agent_text.mjs` + `.github/workflows/agent-text.yml`.
That manifest registers all 14 issue files as `user-facing`, `.githooks/README.md` as `handwritten`
and `.github/PULL_REQUEST_TEMPLATE/pbt.md` as `user-facing`, with byte budgets. It is not yet
committed, so it is not a committed reference, but it changes the deletion procedure: deleting
any of these files must delete the matching `docs/agent-text.json` entry in the same change, or
`node scripts/check_agent_text.mjs` fails. The two `audit-round*.txt` lists are outside that
discovery (`.txt` data) and are absent from the manifest.

Note: `.audit/ref/` (gitignored baseline copy) contains copies of almost every file audited here,
including `issues/open/0004-oracle-recorder.md` and both audit lists, so the ablation baseline is
preserved even if the tracked copies are deleted.

## 4. Agent-rule inventory (skills, Cursor, .claude/.agents, nested AGENTS.md/CLAUDE.md)

Commands (run from the repository root):

```
find . \( -name .git -o -name node_modules -o -name _build -o -name .mooncakes \
        -o -name .pnpm-store -o -name .tmp-sw \) -prune -o -type f \
     \( -name 'SKILL.md' -o -name '.cursorrules' -o -name 'AGENTS.md' -o -name 'CLAUDE.md' \
        -o -name 'GEMINI.md' -o -name '.windsurfrules' -o -name 'copilot-instructions.md' \) -print
find . \( ...same prune... \) -o -type d \( -name '.cursor' -o -name '.claude' -o -name '.agents' \
        -o -name '.gemini' -o -name '.github' \) -print
find . \( ...same prune... \) -o -type f -iname '*skill*' -print
```

Result: **ZERO** skill files, Cursor rules, `.claude/`, `.agents/`, nested AGENTS.md or CLAUDE.md anywhere.
The only match for the filename set is `./AGENTS.md` at the repository root (3,205 bytes; audited by
another worker). `.github/` is the only matched directory (CI only). No file named *skill* exists.
A wider pass for `.moonagent`, `.codex*`, `.opencode*`, `.aider*`, `.vscode`, `.idea`, `.mcp*`, `TASK.md`,
`SKILL*`, `*instructions*` also returned zero rule/instruction files. The one borderline agent-facing
file is `.github/workflows/copilot-setup-steps.yml` (1,079 bytes) — a GitHub Copilot coding-agent
*environment* workflow that only installs MoonBit (`moon version --all; moon update`); it carries no
rules and duplicates CI setup steps. `.gitignore` reserves `.moonagent/`, which does not exist in the
tree (evidence of removed agent tooling, no current agent directory).

## 5. Byte summary and per-file verdicts

Byte attribution: each physical line of each file assigned to one class by section (title/phase/deps,
objective/scope, non-goals, oracle, acceptance, required tests, target matrix, status, data body).
Delete bytes = bytes recommended for deletion; keep bytes = bytes recommended to keep as build data.

| file | bytes | lines | R | M | J | S | U | delete | keep | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| issues/open/0001-audit-baseline.md | 700 | 32 | 491 | 25 | 184 | 0 | 0 | 700 | 0 | (b) done: both docs exist |
| issues/open/0002-engine-skeleton.md | 805 | 32 | 591 | 148 | 66 | 0 | 0 | 805 | 0 | (b) done: src/engine, CI gate |
| issues/open/0004-oracle-recorder.md | 827 | 32 | 384 | 145 | 78 | 220 | 0 | 827 | 0 | (b) done: snapshots + oracle |
| issues/open/0008-known-mismatches.md | 726 | 32 | 563 | 125 | 38 | 0 | 0 | 726 | 0 | (b) registry shipped; its own test never written |
| issues/open/0010-sql-frontend.md | 762 | 32 | 578 | 106 | 78 | 0 | 0 | 762 | 0 | (b) done and exceeded |
| issues/open/0011-binder-and-executor.md | 778 | 32 | 396 | 158 | 61 | 163 | 0 | 778 | 0 | (b) done; named API never existed |
| issues/open/0012-differential-corpus.md | 720 | 32 | 481 | 106 | 81 | 52 | 0 | 720 | 0 | (b) done: 71 cases, 71/71 x4 |
| issues/done/0003-differential-harness.md | 1190 | 39 | 919 | 131 | 49 | 91 | 0 | 1190 | 0 | historical record; stale counts |
| issues/done/0005-pure-js-bundle.md | 1048 | 39 | 739 | 169 | 48 | 92 | 0 | 1048 | 0 | historical record; stale NOT_RUN |
| issues/done/0006-ci-cross-target.md | 999 | 39 | 752 | 141 | 60 | 46 | 0 | 999 | 0 | historical record; job count stale |
| issues/done/0007-conformance-dashboard.md | 973 | 39 | 581 | 130 | 58 | 204 | 0 | 973 | 0 | historical record; renderer name + counts stale |
| issues/done/0009-target-gating-repair.md | 1587 | 45 | 1060 | 110 | 73 | 344 | 0 | 1587 | 0 | historical record; exclusion paragraph stale |
| issues/done/0013-state-machine-repair.md | 2981 | 71 | 1258 | 188 | 122 | 1413 | 0 | 2981 | 0 | stale line-numbered findings; repair verified |
| issues/done/0014-split-oracle-package.md | 1496 | 39 | 817 | 171 | 425 | 83 | 0 | 1496 | 0 | split verified; libduckdb sentence false |
| .githooks/README.md | 452 | 21 | 93 | 166 | 0 | 19 | 174 | 452 | 0 | inert hook; setup step never performed |
| .githooks/pre-commit | 21 | 3 | 21 | 0 | 0 | 0 | 0 | 21 | 0 | never invoked; bare check |
| .github/PULL_REQUEST_TEMPLATE/pbt.md | 1106 | 41 | 252 | 202 | 32 | 117 | 503 | 1106 | 0 | unenforced human form; Aletheia block dead |
| tests/sqllogictest/audit-round2.txt | 7622 | 160 | 372 | 0 | 0 | 0 | 7250 | 0 | 7622 | keep: referenced by HANDOFF.md |
| tests/sqllogictest/audit-round4.txt | 28040 | 578 | 800 | 0 | 0 | 96 | 27144 | 0 | 28040 | keep: fix header line 9 path |
| **total** | **52833** | **1338** | **11148** | **2221** | **1453** | **2940** | **35071** | **17171** | **35662** | — |

Class totals: R 11,148 B (21.1%), M 2,221 B (4.2%), J 1,453 B (2.7%), S 2,940 B (5.6%), U 35,071 B (66.4%).
The U share is almost entirely the two audit path lists (34,394 B), which are machine input, not prose.

Issue-tree verdicts:

| issue | (a) valid work? | (b) done, not moved? | (c) superseded by docs/UNSUPPORTED.md? | evidence |
|---|---|---|---|---|
| 0001 | no | yes | no | docs/BASELINE.md 6,382 B; ARCHITECTURE.md 6,217 B |
| 0002 | no | yes | no | src/engine/ (218 files: logical_type, validity, column, chunk, scalar); ci.yml engine-isolation |
| 0004 | no | yes | no | manifests/oracle.json; tests/differential/recorded/duckdb-2.0.1-cli.json; src/differential_oracle/ |
| 0008 | partly (its registry test) | yes for the registry | partly | manifests/known-mismatches.json entries=2 resolved=1; no test reads it |
| 0010 | no | yes | no | src/engine/parser.mbt, parse_tail*.mbt, parser_statement_wbtest.mbt |
| 0011 | no | yes | no | src/engine/{binder,plan,database,join,window,subquery,aggregate,setop}.mbt |
| 0012 | no | yes | partly (unsupported half) | tests/differential/cases.json 71 cases; CONFORMANCE.md 71/71 x4 |

Recommendation:

1. Delete `issues/` entirely (15,592 B): nothing reads it by path, every open item is done in the tree,
   and all 14 files have drifted from the code. Keep the two registry ids alive by renaming the
   `issue` fields in manifests/known-mismatches.json to stable rule names first.
   Either way, delete the 14 `issues/**` entries from `docs/agent-text.json` in the same change
   (it budgets them as `user-facing`), or `node scripts/check_agent_text.mjs` fails.
2. Delete `.githooks/` (473 B) or configure `core.hooksPath`; if kept, the hook must run
   `moon check --deny-warn` like CI, and a `scripts/check_*` check must assert the config exists.
3. Replace `.github/PULL_REQUEST_TEMPLATE/pbt.md` (1,106 B) with either nothing or a three-line
   template whose items are all CI checks; delete the Aletheia block, and add
   `scripts/check_pbt_naming.mjs` (59/59 names today) and `scripts/check_pbt_seeds.mjs`
   (110/110 distinct seeds today) instead of asking humans to assert them.
4. Keep both audit-round lists as build data; fix `audit-round4.txt:9` to point at
   `docs/handoffs/fixed/` and name the list in docs/HANDOFF.md so round 4 is reproducible.
5. Add the missing 0008 check: a wbtest that parses manifests/known-mismatches.json, requires
   every entry to carry id/classification/seed/schemaSql/sql/expected/actual/oracleVersion/target/command,
   and fails when an entry is marked resolved but still unreproducible.

## 6. Evidence commands used

```
wc -c / wc -l <file>                         # sizes and line counts, table 5
git config --get core.hooksPath              # exit 1: hook path never configured
git log --oneline -1                         # tree audited from 2b3d182; HEAD 0c6bbe0 by report time
moon check                                   # passes today (bare check, no --deny-warn)
moon test --target js                        # Total tests: 995, passed: 995
python3 -c '...json.load("tests/differential/cases.json")'   # 71 cases
python3 -c '...json.load("manifests/known-mismatches.json")' # entries 2, resolved 1
otool -L _build/native/debug/test/differential/*.exe | grep -ci duckdb   # 0
otool -L _build/native/debug/test/differential_oracle/*.exe | grep -ci duckdb # 1
grep -rlF <basename> .                       # inbound references, section 3
python3 - (parse CheckConfig::new seeds)     # 110 calls, 110 distinct seeds
python3 - (parse test "..." in PBT files)   # src/duckdb_pbt_wbtest.mbt: 59/59 prop_*
find ... -name 'SKILL.md' ...                # zero, section 4
```

Limits: upstream DuckDB v2.0.1 is not checked out here, so whether every path in the two audit
lists still exists upstream was not re-verified; the local pins (provenance.json, manifest.json)
agree on the commit, and the two lists plus docs/HANDOFF.md agree on the round-2 file count (156).
