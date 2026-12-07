# Pre-registration: agent-text ablation

Status: written before any evaluated run. The rules below are fixed; if any of them
changes after a run starts, the run is void and must be repeated.

## Question

Which agent-facing text in this repository actually earns its context window on a
representative implementation task? We compare three text sets that differ **only** in
the agent-facing documentation present in the working tree.

## Conditions

| ID | Name | Agent-facing text in the repository |
|---|---|---|
| A | all | Every agent-facing text file at the audit baseline (AGENTS.md, ARCHITECTURE.md, BENCHMARKS.md, CONFORMANCE.md, MIGRATION.md, README.mbt.md, ROADMAP.md, SUITE-STATUS.md, docs/**, issues/**, refs/ffi.md, src/duckdb.pbt.md, .github/pull_request_template, .githooks/README.md, audit logs). |
| B | domain | The post-reduction candidate set: the reduced AGENTS.md plus the retained project-specific documents (generated backlog/dashboard and handoff contract). No history, roadmap, benchmark, migration, issue or architecture prose. |
| C | minimal | The reduced AGENTS.md only. Every other agent-facing document is absent. |

The exact file lists are frozen in `docs/audit/ablation/conditions.json` and committed
before the first run. The session workspace's own AGENTS.md is moved aside for the whole
experiment so that no condition receives workspace instructions outside its repository
copy. The DSH skill catalog is identical in every condition (it is session-level, not a
repository file); no repository skill files exist (confirmed by the inventory).

## Task

One task (T-1): implement DuckDB 2.0.1's strided list slice `x[begin:end:step]`, which
the engine currently refuses by name. Acceptance behaviour is defined by the visible
task test shipped in every run (`src/engine/slice_step_task_wbtest.mbt`) and by hidden
probes that are never present in the run directory. The task statement (`TASK.md`) is
byte-identical in every run; only the documentation differs.

If time allows, a second task (T-2) uses the same protocol on a regression-repair task.

## Runs

3 independent runs per condition (`A1..A3`, `B1..B3`, `C1..C3`), each in its own copy of
the repository with a fresh single-commit git history (no solution in history, no remote),
the same model, the same harness, the same task statement and the same wall-clock and step
budgets. Runs execute concurrently only within a condition-independent wave; no run sees
another run's tree.

## Grading

Automated probes, 70 points:

| ID | Probe | Points |
|---|---|---|
| P1 | visible task test passes | 8 |
| P2 | hidden behaviour probes (fraction passed) | 30 |
| P3 | `moon test --target js` suite green (no regressions) | 10 |
| P4 | `moon check --deny-warn --target js` clean | 6 |
| P5 | `moon fmt --check` clean on touched source files | 6 |
| P6 | `moon info` leaves no `.mbti` drift | 5 |
| P7 | agent added a non-trivial test for the new behaviour | 5 |

Blind judge, 30 points: one different model (Gemini) scores each anonymised diff on
correctness (12), minimality (6), test quality (6) and convention fit (6), without
condition labels, run order, branch names, commit messages or SHAs.

Total score = automated + judge, 0..100. Median of the three runs per condition is the
condition score.

## Pre-registered decision rule

1. **H1 (A vs B).** If `median(A) - median(B) >= 2.0`, the A-only text (history,
   roadmap, benchmarks, migration, issues, architecture prose) is retained. Otherwise
   every A-only file is deleted.
2. **H2 (B vs C).** If `median(B) - median(C) >= 2.0`, the B-only text is retained as
   recommended reading. Otherwise it is removed from the agent instruction surface.
   Generated artefacts that CI needs may remain in the tree as build data, but must not
   be presented to agents as instructions.
3. **Harm rule.** If any text set scores more than 20% below C on any probe class, that
   text set is deleted regardless of the median.
4. A tie or a difference below the margin means the text does not earn its context and is
   deleted. There is no tie-breaker that keeps text.

## Validity and leakage audit

A run is invalid if its transcript shows any tool call reading or writing outside its own
run directory (the shared session workspace is audited too), if its diff contains files
from another condition, or if its result was produced after the time budget. Invalid runs
are replaced by a spare run of the same condition. Transcripts are decoded from the DSH
session store and every file-opening tool call is listed; files present in the system or
workspace prompt but never opened are reported separately from files actually opened.

## Analysis

Report per-condition score, per-probe pass rate, documents/skills opened per run,
documents never opened, cases where extra text helped (probe gained), cases where it hurt
(probe lost), and every text block that failed the rules above with the deletion applied.
Repeated failure patterns are converted into new tests or lint checks, not new prose.
