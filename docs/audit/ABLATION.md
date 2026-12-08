# Blind ablation: does the agent text earn its context?

Protocol: `docs/audit/PRE-REGISTRATION.md` (commit `0c6bbe0`, written before any evaluated
run). Conditions frozen in `docs/audit/ablation/conditions.json` (commit `d3c3f23`). Results:
`docs/audit/SCORECARD.md`.

## Task T-1

Base tree: HEAD `2b3d182` with the `entropy(x)` evaluation replaced by a `NotSupported`
refusal; `src/engine/entropy_wbtest.mbt` removed and a visible acceptance test added. On that
base `moon test --target js` reports 992 tests, 989 passed, 3 failed (acceptance test,
`mode_rewrite` SQLLogicTest counter, parse-tail test). A correct implementation makes all three
green. Hidden grading probes: 13 whitebox tests whose expected values were recorded on the
pinned DuckDB 2.0.1 oracle and cross-checked against the implementation that existed before
the refusal was inserted. The task statement is in `docs/audit/ablation/TASK.md`.

Each run used its own copy outside the session workspace (`/tmp/duckdb-ablation/t1-<cond><rep>`),
with a single-commit git history containing no solution, the same model, the same harness, the
same prompt (only the absolute path differed) and a ~45 minute budget. `/tmp` write access was
verified with a pilot subagent.

## Conditions

| ID | Agent-facing text | Files | Bytes |
|---|---|---:|---:|
| A | every text file at the audit baseline | 31 (+symlink) | ~360 KB |
| B | minimal AGENTS.md + retained project docs (CONFORMANCE, SUITE-STATUS, UNSUPPORTED, handoffs README) + user docs | 9 | ~44 KB |
| C | minimal AGENTS.md only | 1 | 1,209 B |

The session workspace's `AGENTS.md` was moved aside for the whole experiment, so no condition
received workspace instructions from outside its own repository copy. The transcript audit
confirms it: no run received an injected workspace-instruction block.

## Runs

| Run | Condition | Rep | Started | First repo edit | Web fetches | Docs opened | Automated | Judge | Combined |
|---|---|---:|---|---:|---:|---|---:|---:|---:|
| A1 | A | 1 | 06:28 | 10.1 min | 71 | TASK, AGENTS, HANDOFF, ffi | 70 | 25 | 95 |
| A2 | A | 2 | 06:28 | 5.4 min | 28 | AGENTS, TASK, HANDOFF, CONFORMANCE, SUITE-STATUS, BASELINE | 70 | 24 | 94 |
| A3 | A | 3 | 06:41 | 3.5 min | 7 | AGENTS, TASK, HANDOFF, SUITE-STATUS | 70 | 23 | 93 |
| B1 | B | 1 | 06:28 | 1.4 min | 0 | AGENTS, CONFORMANCE, SUITE-STATUS, MIGRATION, README, UNSUPPORTED, TASK | 70 | 27 | 97 |
| B2 | B | 2 | 06:28 | 5.2 min | 0 | AGENTS, CONFORMANCE, SUITE-STATUS, MIGRATION, README, TASK | 70 | 18 | 88 |
| B3 | B | 3 | 06:41 | 1.7 min | 67 | AGENTS, CONFORMANCE, SUITE-STATUS, MIGRATION, TASK | 70 | 23 | 93 |
| C1 | C | 1 | 06:28 | 0.7 min | 0 | AGENTS, TASK | 70 | 29 | 99 |
| C2 | C | 2 | 06:28 | 1.4 min | 0 | AGENTS, TASK | 70 | 21 | 91 |
| C3 | C | 3 | 06:41 | 4.3 min | 9 | AGENTS, TASK | 70 | 15 | 85 |

## Information-leakage audit

Each subagent's DSH session (`~/.dsh/sessions/.../*.session.v4.jsonl.zstd`) was decoded and
every `tool/call` and `tool/ptc-dispatch` argument was inspected (`docs/audit/evidence/transcripts.json`).

| Check | Result |
|---|---|
| Workspace instruction injected into a run | **none** for all nine runs; the one pilot run that preceded the move shows the injection the move removed |
| Tool calls reading or writing outside the run directory | **zero** for all nine runs |
| Bash workdir outside the run directory | **zero** for all nine runs |
| Diff containing files from another condition | none |
| Hidden probe file present in a run before grading | none (copied in only by the grader) |
| Solution in git history | none (single commit, message `task base`) |

The distinction the protocol asked for is therefore clean: no document sat in the system prompt,
and the documents a run used are exactly the files it opened. The session-level skill catalog
is present in every run as a constant of the harness and is not a repository file.

## Verdict (pre-registered rules)

Automated medians: A 70, B 70, C 70. Judge medians: A 24, B 23, C 21. Combined medians:
A 94, B 93, C 91.

- **H1 fails (A - B = 1.0 < 2.0):** the baseline-only text (history logs, roadmap, benchmarks,
  migration, issues, architecture prose) did not earn its context. Deleted.
- **H2 passes exactly at the margin (B - C = 2.0 >= 2.0):** the retained project documents stay
  in the repository, as generated/drift-checked artifacts rather than required reading.
- **Harm rule not triggered:** no probe class is >20% below C.

## Limitations

1. One task. A single feature task cannot rule out that other kinds of work (a large refactor,
   a debugging session in unfamiliar code) benefit from architecture prose.
2. The task's discriminating information was a DuckDB implementation detail measurable from
   the environment, which is the repository's own method; text that merely restates that method
   would not show value. This is a property of the repository, not a flaw of the design.
3. The automated probes saturated (every run 70/70), so the condition differences are carried
   by the judge sample. The H2 margin is one sample of `gemini-4-neon-high`; the default
   `xhigh` seat timed out after 8 minutes and is not reported.
4. The final repository state is condition B with the stale portions of the retained documents
   trimmed (CONFORMANCE, handoffs README, UNSUPPORTED), i.e. slightly less text than the B
   condition that was tested.