# Task: implement the missing `entropy(x)` evaluation

The engine parses and binds `entropy(expr)` as an aggregate, but its evaluation is missing:
every call fails with `NotSupported: aggregate: entropy`. DuckDB 2.0.1 defines `entropy(x)` as
the base-2 Shannon entropy of the group's value frequencies, and this engine must reproduce its
answers exactly, including the window form.

## Acceptance

- `src/engine/entropy_task_wbtest.mbt` passes.
- `moon test --target js` is green. The `mode_rewrite` SQLLogicTest counters and the parse-tail
  test already expect this feature, so a correct implementation makes the whole suite pass.
- `moon check --deny-warn --target js` is clean, the files you touch are formatted, and
  `.mbti` is in sync (`moon info` leaves no diff).
- Add tests for the behaviour you implement.

## Grading

Your work is graded by hidden probes that are not in this repository: exact DOUBLE output for
several count multisets, the bucket equality shared with `mode`, NaN and -0.0 handling, window
frames, DISTINCT, GROUP BY, and the declared result type. Match the pinned DuckDB 2.0.1 oracle
exactly; do not guess a value.