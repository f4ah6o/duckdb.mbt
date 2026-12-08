# Agent guide

MoonBit bindings for DuckDB plus a Pure MoonBit SQL engine under `src/engine`. The engine's
contract is DuckDB 2.0.1's observable behaviour, not a dialect that resembles it.

## Rules that a check cannot decide

- Never guess a DuckDB answer. Measure it on the pinned 2.0.1 oracle (`@duckdb/node-api`,
  `scripts/record_oracle_cli.py`) and write the measurement with the rule it justifies.
- Refuse an unimplemented construct by name (`NotSupported` with a `feature`) instead of
  answering a plausible wrong value. A wrong answer is a defect; a refusal is a backlog item.
- A comment states why the code is the way it is and what was measured. The code already
  states what it does, so a comment that repeats it is noise.
- The reference path (`execute_reference`) and the physical plan must agree; a change to one
  is not done until a test compares them.
- Review the `.mbti` diff deliberately: it is the public API, and an unintended entry is a
  breaking change even when no test fails.
- Do not push to `main`; open a branch and let CI gate it.

<!-- The rest of the old guide (moon commands, DuckDB 2.0 guards, block style) is now
     enforced by CI: see docs/audit/ENFORCEMENT.md. -->