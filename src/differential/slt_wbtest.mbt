///|
/// The ingested SQLLogicTest files run against the engine, and every step lands in exactly one
/// bucket.
///
/// The point of ingesting DuckDB's own dialect is that the compatibility ratio stops being
/// something this project chose. The step count is asserted so a silently dropped file cannot
/// improve the ratio.
test "sqllogictest: ingested files are classified" {
  let report = SltReport::new()
  for file in slt_files() {
    run_slt_file(file, report)
  }
  let total = report.passed +
    report.mismatched +
    report.unsupported +
    report.skipped
  println(
    "SLTCOUNTS total=" +
    total.to_string() +
    " pass=" +
    report.passed.to_string() +
    " mismatch=" +
    report.mismatched.to_string() +
    " unsupported=" +
    report.unsupported.to_string() +
    " skip=" +
    report.skipped.to_string(),
  )
  for sample in report.samples {
    println("SLTMISMATCH " + sample)
  }
  // Guards. These numbers are the point: the hand-written corpus says 61/61, and DuckDB's own
  // test files say 80 of 173 judged. The gap is the honest measure of what is not implemented,
  // and any change to it has to be deliberate. The move from 58/154 to 65/161 was the sequence
  // work. The move from 65/161 (pass 65, mismatch 4, unsupported 92, skip 96) to 75/173 (pass
  // 75, mismatch 4, unsupported 94, skip 84) is the INTERVAL increment: the interval table, its
  // inserts and the PostgreSQL text forms now pass; two `AVG(INTERVAL)` queries are judged and
  // refused explicitly instead of being skipped behind a diverged setup; and the remaining nine
  // skips are the temporal-range CTAS (`CREATE OR REPLACE TABLE ... range(DATE, DATE, INTERVAL)`
  // with TIMETZ later in the same file), not the INTERVAL type itself.
  //
  // The move to 80/173 (pass 80, mismatch 4, unsupported 89, skip 84) is `approx_quantile(x, p)`
  // plus a bind-time `typeof`: the five steps of approx_quantile_decimal_scalar.test that do not
  // also ask for a LIST now pass, and the sixth is refused by name
  // (`approx_quantile with a list of percentiles`) instead of as "unexpected character '['".
  //
  // The move to 80/173 (pass 80, mismatch 0, unsupported 93, skip 84) was the LIST type alone:
  // its parser no longer refuses `[a, b]`, and `-9223372036854775808` binds as BIGINT's minimum
  // instead of overflowing as a positive literal. That fixed the four
  // `equi_width_bins(-9223372036854775808, ...)` steps, which were the entire mismatch count, but
  // the LIST type by itself unblocked no step: every refused list step also needs a function that
  // returns a list. That is why the pass count stayed at 80 there, and it is the honest measurement.
  //
  // The move to 144/173 (pass 144, mismatch 0, unsupported 29, skip 84) is `equi_width_bins`, the
  // function the binning queries need. 64 of the 66 steps in binning.test now pass: 46 numeric,
  // 14 DATE/TIMESTAMP and the 4 BIGINT-extreme steps that used to be the whole mismatch count.
  // The two `unnest(equi_width_bins(...))` steps are still refused in the `scalar function`
  // bucket, because this engine has no set-returning function path; the other five there are
  // `approx_top_k`/`list_sort`. The LIST type is required for the result, which is why both
  // changes are one increment.
  //
  // The move to 149/173 (pass 149, mismatch 0, unsupported 24, skip 84) is the ordered-aggregate
  // increment: `agg(args ORDER BY ...)` now parses with the clause attached to the aggregate,
  // `approx_top_k` is implemented exactly (three steps), `list_sort` sorts a LIST (one step, the
  // headline statement `list_sort(approx_top_k(...))`, which also needed an aggregate inside a
  // scalar expression to be lifted out of it), and `COUNT(1 ORDER BY 1)` is accepted as the no-op
  // it is. Nothing was hidden: the five steps previously refused as "parse: expected )" are now
  // refused by name (`arg_max/arg_min with a count`, `min/max with a count`), so they moved between
  // buckets rather than into the pass column.
  // The move to 171/188 (pass 171, mismatch 0, unsupported 17, skip 69) is four increments,
  // measured one at a time:
  //   * `IS DISTINCT FROM` (1 step). It also exposed a real bug: a scalar-over-aggregate output
  //     kept its expression text instead of its alias in the aggregate path, so a derived
  //     table's planned schema and its materialised relation disagreed. Fixing that turned the
  //     step from a binder mismatch into a pass.
  //   * `len(list)` (1 step). `len` is length's alias, and a LIST's length is its element count.
  //   * a negative `range()` step (1 refusal plus 15 previously skipped steps, 13 of which
  //     pass). The lexer keeps the sign separate from the number, so the argument folding now
  //     goes through unary minus. The one newly judged step that is refused by name is
  //     `ORDER BY inside SUM over a floating type`, not a wrong answer.
  //   * `UNION` / `UNION ALL` (5 steps): identical types and integer widening only, exact
  //     duplicate elimination (NULLs are duplicates of each other), and ORDER BY resolved
  //     against the combined output with branch-projection expressions mapped to their output
  //     column, as DuckDB does.
  // `CREATE OR REPLACE TABLE` also landed, but it only relabels the temporal CTAS refusal from
  // `parse: expected TABLE` to `range()`: that statement still needs a DATE range with an
  // INTERVAL step, so no counter moved for it.
  //
  // The move to 174/188 (pass 174, mismatch 0, unsupported 14, skip 69) is the counted-aggregate
  // increment: `min(v, n)` / `max(v, n)` return a LIST of the n smallest (largest) values and
  // `arg_max(v, k, n)` / `arg_min(v, k, n)` return the n values whose keys rank highest
  // (lowest). Three of the four refused steps pass; the fourth -- `arg_max(arg, val, 2 ORDER BY
  // arg)`, where every key in the group is equal -- is still refused, under a sharper name than
  // the old bucket (`arg_max/arg_min with a count over tied keys`). That refusal is deliberate:
  // DuckDB's output order for equal keys is an artifact of its internal heap (against DuckDB
  // 2.0.1 the same tie returned `[20, 10]` at n = 2 and `[10, 20]` at n = 3), so a group with a
  // tie among the selected keys is named rather than guessed.
  //
  // The move to 175/189 (pass 175, mismatch 0, unsupported 14, skip 68) is `SET`: `SET threads`
  // and `SET threads TO n` are accepted as a documented no-op -- every plan here runs on one
  // thread, so the count cannot change a value -- and every other setting is refused BY NAME
  // (`SET order_by_non_integer_literal`) instead of landing in the parser bucket. The judged
  // count rose, rather than only the pass count, because the step after `SET threads=4;` in
  // approx_top_k.test is no longer skipped behind a diverged setup. That newly judged step is
  // refused for a real gap the skip had hidden: it uses `//`, DuckDB's integer division, which
  // this lexer reads as the start of a comment. So one refusal left the parser bucket, one
  // entered from the skip column, and the refusal count stayed at 14.
  //
  // The move to 177/191 (pass 177, mismatch 0, unsupported 14, skip 66) is `CASE` branch
  // widening: a NULL arm adopts the one concrete type the other arms produce, so the CTAS in
  // count_execution_paths.test passes and so does the `count(v)` after it (+2). The check now
  // includes the ELSE arm, which it used to skip: `CASE WHEN c THEN 1 ELSE 'x' END` was
  // labelled INTEGER and its string stored as 0 -- a plausible wrong value, now a named
  // refusal. The refusal count did not fall because the failing CTAS had been hiding the two
  // steps behind it: one passes, the other is a window function (`count(*) FILTER (WHERE ...)
  // OVER (... EXCLUDE CURRENT ROW)`) and is refused as `parse: expected )`. 13 + 1 = 14.
  //
  // The move to 178/191 (pass 178, mismatch 0, unsupported 13, skip 66) is `ORDER BY` inside
  // `SUM`/`AVG`: the clause is now HONOURED, by sorting the group before it is accumulated,
  // rather than refused. It cannot be treated as a no-op -- over (9007199254740992, 1, 1, 0)
  // the ordered sum is 9007199254740994 and the scan-order sum is 9007199254740992 -- so the
  // one refused step is now a pass and the refusal bucket is gone.
  inspect(
    report.passed,
    content=(
      #|178
    ),
  )
  // The move to 172/188 (pass 172, mismatch 0, unsupported 16, skip 69) is the
  // `approx_quantile(x, [p1, p2, ...])` LIST form, plus the exact `quantile_cont` over DECIMAL it
  // exposed. The list form alone moved nothing: the one step that asks for it also calls
  // `quantile_cont(x, 0.5)` over a DECIMAL(4,1) column, which was refused because quantile_cont
  // declared DOUBLE. DuckDB keeps the argument's DECIMAL type there (verified: DECIMAL(4,1) in,
  // DECIMAL(4,1) out), so quantile_cont now does too and interpolates exactly; a percentile the
  // DECIMAL cannot hold is still refused instead of rounded, which is where DuckDB truncates.
  // The refusal row moved through three names before disappearing:
  // "approx_quantile with a list of percentiles" -> "quantile_cont over DECIMAL(4,1)" -> gone.
  // `quantile_cont(x, [p])` remains refused by name for the same element-type reason.
  //
  // The move to 174/190 (pass 174, mismatch 0, unsupported 16, skip 67) is the CASE type rule:
  // an untyped NULL branch now adopts the other branches' type instead of forcing the first
  // branch's type, so `CASE WHEN i < 64 THEN i WHEN i < 128 THEN NULL ... ELSE NULL END` is
  // INTEGER as DuckDB says. That let count_execution_paths.test's CTAS and its `count(v)`
  // query pass (96), and the window query behind it is now judged and refused as
  // "parse: expected )" instead of being skipped: the refusal count is unchanged at 16, but
  // two steps moved from skip to pass and one from skip to a named refusal.
  //
  // The move to 175/190 (pass 175, mismatch 0, unsupported 15, skip 67) is ordered floating SUM:
  // `sum(x ORDER BY k)` now folds the group in that order instead of being refused, so
  // test_sum.test's `sum(n ORDER BY ABS(n))` over (2^53, 1, 1, 0) is 2^53 + 2, which is what
  // DuckDB answers. The unordered `sum(n)` stays 2^53, and the difference is the point.
  // `AVG` over a floating type with an ORDER BY is still refused by name.
  inspect(
    report.mismatched,
    content=(
      #|0
    ),
  )
  inspect(
    report.unsupported,
    content=(
      #|13
    ),
  )
  inspect(
    report.skipped,
    content=(
      #|66
    ),
  )
  println(
    "SQLLOGICTEST judged=" +
    report.judged().to_string() +
    " pass=" +
    report.passed.to_string() +
    " mismatch=" +
    report.mismatched.to_string() +
    " unsupported=" +
    report.unsupported.to_string() +
    " skip=" +
    report.skipped.to_string(),
  )
  let features : Array[String] = []
  for entry in report.features {
    features.push(entry.0 + "=" + entry.1.to_string())
  }
  features.sort()
  println("SQLLOGICTEST features: " + features.join(", "))
}
