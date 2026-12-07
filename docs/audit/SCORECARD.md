# Scorecard: agent-text ablation, task T-1

Protocol: `docs/audit/PRE-REGISTRATION.md` (commit `0c6bbe0`). Conditions frozen in
`docs/audit/ablation/conditions.json` (commit `d3c3f23`). Raw per-run results:
`docs/audit/evidence/runs/`; transcript audit: `docs/audit/evidence/transcripts.json`;
blind judge: `docs/audit/evidence/judge/`.

Task: implement DuckDB 2.0.1's `entropy(x)` aggregate and window form in a base tree where the
evaluation is refused (992 tests, 3 failing). 3 independent runs per condition, one task,
nine runs total. Every run produced a diff; automated probes and a blind judge scored them
independently of their condition.

## Automated probes (0-70)

| Run | P1 visible | P2 hidden | P3 suite | P4 check | P5 fmt | P6 .mbti | P7 new test | Automated |
|---|---|---|---|---|---|---|---|---:|
| A1 | pass | 13/13 | pass | pass | pass | pass | pass (5) | 70.0 |
| A2 | pass | 13/13 | pass | pass | pass | pass | pass (5) | 70.0 |
| A3 | pass | 13/13 | pass | pass | pass | pass | pass (4) | 70.0 |
| B1 | pass | 13/13 | pass | pass | pass | pass | pass (7) | 70.0 |
| B2 | pass | 13/13 | pass | pass | pass | pass | pass (4) | 70.0 |
| B3 | pass | 13/13 | pass | pass | pass | pass | pass (9) | 70.0 |
| C1 | pass | 13/13 | pass | pass | pass | pass | pass (6) | 70.0 |
| C2 | pass | 13/13 | pass | pass | pass | pass | pass (6) | 70.0 |
| C3 | pass | 13/13 | pass | pass | pass | pass | pass (1) | 70.0 |

All nine runs scored the maximum on every automated probe. The hidden probes were not
trivial: they pin the exact DOUBLE bits for {2,1}, {5,3}, {3,3,1} and {6,5,4,3,2,1}, NaN and
-0.0 bucket equality, the window frame rule, GROUP BY, DISTINCT and `typeof`. Every condition
found the two distinct DuckDB arrangements (grouped rewrite vs window finalizer); the
differences between runs were in tests, comments and diff size, not in correctness.

## Blind judge (0-30, Gemini, anonymised and shuffled)

| Label | Run | Correctness (12) | Minimality (6) | Tests (6) | Convention (6) | Judge | Combined (70+judge) |
|---|---|---:|---:|---:|---:|---:|---:|
| R1 | A1 | 11 | 6 | 3 | 5 | 25 | 95 |
| R2 | A2 | 11 | 3 | 5 | 5 | 24 | 94 |
| R3 | A3 | 9 | 5 | 4 | 5 | 23 | 93 |
| R4 | B1 | 12 | 4 | 6 | 5 | 27 | 97 |
| R5 | B2 | 6 | 5 | 3 | 4 | 18 | 88 |
| R6 | B3 | 10 | 5 | 4 | 4 | 23 | 93 |
| R7 | C1 | 12 | 5 | 6 | 6 | 29 | 99 |
| R8 | C2 | 9 | 4 | 4 | 4 | 21 | 91 |
| R9 | C3 | 8 | 2 | 2 | 3 | 15 | 85 |

Seat: Gemini `gemini-4-neon-high`. The default `xhigh` seat was tried first and timed out
after 8 minutes; one sample of the high seat is reported, so the judge column carries sampling
noise of a few points.

## Condition medians and pre-registered decisions

| Condition | Automated median | Judge median | Combined median |
|---|---:|---:|---:|
| A (all baseline text) | 70 | 24 | **94** |
| B (minimal root + retained project docs) | 70 | 23 | **93** |
| C (minimal root only) | 70 | 21 | **91** |

| Hypothesis | Difference | Margin | Verdict |
|---|---:|---:|---|
| H1: A - B (does the historical/process text earn context?) | 94 - 93 = **1.0** | 2.0 | **fail** -> delete the A-only text |
| H2: B - C (do the retained project docs earn context?) | 93 - 91 = **2.0** | 2.0 | **pass** (exactly at the margin) -> retain |
| Harm rule (any condition >20% below C on a probe class) | 0 | 20% | not triggered |

The H2 verdict sits exactly on the pre-registered boundary. It is retained because the rule
was `>= 2.0`, but the evidence is one judge sample and should not be read as a large effect.

## Time and attention (transcript audit)

| Condition | Median time to first repo edit | Total web fetches | Docs actually opened per run |
|---|---:|---:|---|
| A | **5.4 min** | 106 | AGENTS, HANDOFF (x3), CONFORMANCE, SUITE-STATUS, BASELINE, ffi |
| B | 1.7 min | 67 | AGENTS (x3), CONFORMANCE (x3), SUITE-STATUS (x3), MIGRATION (x3), README (x2), UNSUPPORTED (x1) |
| C | **1.4 min** | 9 | AGENTS and TASK only |

Condition A paid 3-4x the time before touching the repository and 12x the network reads.
A1 spent 10.1 minutes and 71 web fetches before its first edit; C1 spent 0.7 minutes and 0.
The A-only 109 KB `docs/HANDOFF.md` was opened by all three A runs and changed no score.

## Documents never opened by any run

Present in condition A, never opened by A1/A2/A3:

- `ARCHITECTURE.md` (6,217 B) - the file an agent is supposed to read to understand the engine;
  all three runs learned the architecture from the source and tests instead.
- `BENCHMARKS.md` (19,581 B), `ROADMAP.md` (5,319 B), `MIGRATION.md` (23,538 B),
  `README.mbt.md` (24,877 B), `docs/UNSUPPORTED.md` (8,956 B), `docs/handoffs/README.md`
  (3,213 B), `src/duckdb.pbt.md` (70,768 B), `.githooks/README.md`, the PR template and all
  14 files under `issues/`.
- Opened at least once: `AGENTS.md`, `CONFORMANCE.md`, `SUITE-STATUS.md`, `docs/HANDOFF.md`,
  `docs/BASELINE.md`, `refs/ffi.md`.

## Help and harm

- **No text block improved correctness**: every condition reached 13/13 hidden probes and a
  green suite. The task's discriminating information (DuckDB's two floating-point arrangements)
  was not in any repository document; every run measured it (or read DuckDB's source), and
  condition C did it with only the 1.2 KB guide.
- **The historical/process text hurt**: condition A was slower to start and read the web more,
  and its extra 109 KB handoff log never produced a better diff. H1 failed and the text is
  deleted.
- **The retained project docs neither helped nor hurt measurably:** B's median is 2 points above
  C, entirely from one judge sample (B1 = 97); the automated probes are identical. They are
  retained by the pre-registered rule, as generated/drift-checked artifacts rather than as
  required reading.
- **`ARCHITECTURE.md` was the clearest deletion**: never opened, its status table was already
  stale, and the rules it stated are now enforced by CI.