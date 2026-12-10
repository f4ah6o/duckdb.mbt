///|
/// The ingested SQLLogicTest files run against the engine, and every step lands in exactly one
/// bucket.
///
/// The point of ingesting DuckDB's own dialect is that the compatibility ratio stops being
/// something this project chose. The step count is asserted so a silently dropped file cannot
/// improve the ratio.
test "sqllogictest: ingested files are classified" {
  let report = SltReport::new()
  // Per-file classification, recorded while the corpus runs ONCE. The counters only ever
  // increase, so the difference around one file is that file's own classification; running
  // each file into a separate report would classify the corpus twice for the same evidence.
  let classified : Array[(String, (Int32, Int32, Int32, Int32))] = []
  for file in slt_files() {
    let before_pass = report.passed
    let before_mismatch = report.mismatched
    let before_unsupported = report.unsupported
    let before_skip = report.skipped
    run_slt_file(file, report)
    classified.push(
      (
        file.name,
        (
          report.passed - before_pass,
          report.mismatched - before_mismatch,
          report.unsupported - before_unsupported,
          report.skipped - before_skip,
        ),
      ),
    )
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
  // THE MOVE TO 181/191 (pass 181, mismatch 0, unsupported 10, skip 66) IS `AVG(INTERVAL)`,
  // and it is a measurement, not a relabelling: two steps in test_avg.test that were refused
  // by name are now answerable, and both answer exactly what the file records (`24 days
  // 04:48:00` / `15 days 12:00:00` and `4 years 1 month 10 days 04:18:23`). The rule was
  // DERIVED before it was implemented, against the 2.0.1 library rather than guessed: months,
  // days and micros divide fieldwise, a month remainder is 30 days, a day remainder becomes
  // microseconds, and the micros field keeps its own remainder (`micros / n + micros % n`)
  // instead of dropping it -- DuckDB answers 166670 for six rows summing to one second, where
  // truncation gives 166666 and rounding gives 166667. Forty random combinations agree field
  // for field, and the field is deliberately not renormalised. Before: pass 179, unsupported
  // 12, judged 191. After: pass 181, unsupported 10, judged 191. The `AVG over INTERVAL`
  // feature bucket is gone; skip did not move.
  //
  // THE MOVE TO 186/191 (pass 186, mismatch 0, unsupported 5, skip 66) IS
  // `is_histogram_other_bin`, and it is worth stating what the rule turned out to be rather than
  // only that a step moved: the function answers whether a value is the sentinel histogram()
  // uses for its "other" bucket, and against libduckdb 2.0.1 that sentinel is the TYPE'S MAXIMUM
  // for the integral types and for DECIMAL(p,s) (127 for TINYINT, 2147483647 for INTEGER,
  // 18446744073709551615 for UBIGINT, p nines at the scale for DECIMAL). FLOAT/DOUBLE, VARCHAR,
  // BOOLEAN, DATE, TIMESTAMP, INTERVAL, BLOB and LIST have no sentinel, so no value of theirs is
  // the other bin, and a NULL value answers NULL. The rule is desugared in the binder into an
  // equality against the sentinel (the scalar registry cannot see the argument's type, only its
  // boxed value), so three-valued equality supplies the NULL answer. Before: pass 185,
  // unsupported 6. After: pass 186, unsupported 5. The `scalar function` bucket is gone; skip
  // did not move.
  //
  // THE MOVE TO 185/191 (pass 185, mismatch 0, unsupported 6, skip 66) IS WINDOW AGGREGATES:
  // ROWS frames (start/end bounds), EXCLUDE CURRENT ROW, FILTER, and PARTITION BY. The one
  // remaining window step -- `count(*) FILTER (WHERE ...) OVER (... EXCLUDE CURRENT ROW)` --
  // moved from a named refusal to a pass, and it was checked against libduckdb 2.0.1, which
  // answers 12 for it; so does this engine. Before: pass 184, unsupported 7. After: pass 185,
  // unsupported 6. No step moved between buckets: the refusal bucket lost this step because
  // the statement it refused now runs. skip did not move.
  //
  // THE MOVE TO 184/191 (pass 184, mismatch 0, unsupported 7, skip 66) IS `row_number() OVER
  // (ORDER BY ...)` plus `list()`. Both steps that were refused as `parse: expected )` are the
  // two window statements: the arg_min_max_n one (`list(rs.val)` over a numbered derived table)
  // now passes, and the count_execution_paths one (`count(*) FILTER (...) OVER (... EXCLUDE
  // CURRENT ROW)`) is still refused but BY NAME (`window aggregate functions`), so the parser
  // bucket is gone and the refusal count fell by one. Nothing was relabelled into the pass
  // column: the passing step was checked against libduckdb 2.0.1, which answers `[b, b, b]` for
  // it, and the engine answers the same. Before: pass 183, unsupported 8. After: pass 184,
  // unsupported 7. skip did not move.
  //
  // THE MOVE TO 346/373 (pass 346, mismatch 0, unsupported 27, skip 94, 467 steps) IS THE FIRST
  // UPSTREAM-CORPUS EXPANSION: 31 additional DuckDB files, byte-identical to tag v2.0.1 and
  // recorded in tests/sqllogictest/provenance.json, ingested through the same generator. They
  // add 160 passing steps and 22 refusals; 28 skips are the files' directives, expected-error
  // text, and query types this harness does not judge. The compatibility ratio moved from
  // 186/191 (97.4%) to 346/373 (92.8%) precisely because the new files exposed honest refusals
  // that a curated corpus did not contain: INTERSECT/EXCEPT (5), NTILE (5), NULLIF and the
  // empty-aggregate scalar functions (3), plus nine single-case grammar or semantic gaps. The execution
  // ratio moved from 191/257 (74.3%) to 373/467 (79.9%). Nothing was relabelled: every refused
  // step is a real `NotSupported` or parse refusal, and mismatch stayed 0.
  //
  // THE MOVE TO 183/191 (pass 183, mismatch 0, unsupported 8, skip 66) IS `unnest`, landed on
  // top of the oracle-text recording. Before: pass 181, mismatch 0, unsupported 10, skip 66.
  // Both `unnest(equi_width_bins(...))` steps were refused in the `scalar function` bucket;
  // both are judged now and both answer exactly what DuckDB 2.0.1 answers. The second one
  // (`-1e308, 1e308`) only passes because the corpus records DuckDB's own rendering
  // (`-4.999999999999999e+307`, ...) instead of the upstream file's rounded text
  // (`-5e+307`, ...). That recording is in tests/sqllogictest/oracle_text_overrides.json,
  // obtained from libduckdb 2.0.1's C API while the engine still refused the step, so it cannot
  // be a copy of an engine answer. Landing unnest alone measures pass 182, mismatch 1.
  // THE MOVE TO 351/373 (pass 351, mismatch 0, unsupported 22, skip 94) IS INTERSECT / EXCEPT.
  // All five steps the `INTERSECT and EXCEPT` bucket held now pass: the two NULL cases in
  // test_setops.test, the chained EXCEPT in test_nested_except.test, `EXCEPT ... ORDER BY 1` in
  // test_union_except_empty.test, and `EXCEPT ... ORDER BY ALL` in union_order_by_expression.test.
  // The operators were added to the EXISTING set-operation machinery rather than a second path:
  // one membership rule in `execute_set_op`, DISTINCT results with NULL matching NULL for the
  // plain forms and min / count-difference multiplicity for INTERSECT ALL / EXCEPT ALL, with
  // INTERSECT binding tighter than UNION and EXCEPT (all checked against the 2.0.1 oracle).
  // ORDER BY ALL was implemented in the same increment because the last step needs it; leaving it
  // a Binder error would have turned an honest refusal into a mismatch. Before: pass 346,
  // unsupported 27. After: pass 351, unsupported 22. skip did not move, judged did not move.
  // THE MOVE TO 356/373 (pass 356, mismatch 0, unsupported 17, skip 94) IS `ntile`.
  // All five query steps the `window function ntile` bucket held now pass; the file's six
  // `statement error` steps (wrong arity, zero and negative bucket counts) keep passing because
  // those are still errors. The bucket rule was derived against 2.0.1, not guessed: the first
  // `total % n` buckets hold `total / n + 1` rows and the rest hold `total / n`, with `n >= total`
  // giving each row its own bucket. It is NOT `position * n / total + 1`, which disagrees at six
  // rows and four buckets (1,1,2,2,3,4 versus 1,1,2,3,3,4). The count is evaluated PER ROW
  // (`ntile(i + 1)` over five rows answers 1,1,2,3,5), NULL answers NULL, `n < 1` is invalid
  // input, and a frame clause is ignored exactly as DuckDB ignores it for a rank. Before:
  // pass 351, unsupported 22. After: pass 356, unsupported 17. skip did not move, judged did
  // not move.
  // THE MOVE TO 359/373 (pass 359, mismatch 0, unsupported 14, skip 94) IS `scalar function`.
  // The empty-aggregate step needs STDDEV_SAMP (Welford's recurrence, DOUBLE, NULL below two
  // rows), FIRST and LAST (order-sensitive; a non-empty group without their own ORDER BY is
  // refused by name, and an empty group is NULL), and the two test_null_if steps need NULLIF
  // (first-argument type, three-valued equality, each argument evaluated once). Before: pass
  // 356, unsupported 17. After: pass 359, unsupported 14. mismatch stayed 0 and skip did not
  // move. The third test_null_if step still needs IN (subquery) and stays refused.
  // `range()` IS NOW A GENERATED SOURCE (no count move: still pass 359, unsupported 14). It used
  // to desugar into a VALUES with every value as an AST literal, which is why it was capped at
  // 100000 rows at parse time. The source now carries (start, step, count) and the scan creates
  // the rows it is asked for: a LIMIT reads a prefix, `count(*)` reads only the count, and the
  // parse-time cap is gone. The old ceiling survives as a MATERIALISATION bound named
  // "range() materialisation", because a blocking operator still reads every row into columns;
  // it was deliberately not raised. This exposes what the two blocked cases really need, and
  // they differ: the approx_top_k step now reaches `CASE` branch widening (`0` and `i // 100000`
  // have different integer types) before it ever needs a LIST comparison, and the temporal
  // range still refuses DATE/INTERVAL arguments because temporal columns are P3. The
  // `range()` bucket therefore fell from 2 to 1 without a case changing bucket total; the
  // feature list moved one step to `CASE branches of different types`.
  //
  // THE MOVE TO 912/1967 (pass 912, mismatch 0, unsupported 1055, skip 946, 2913 steps) IS THE
  // SECOND UPSTREAM-CORPUS EXPANSION: 63 additional DuckDB v2.0.1 files. The 68 files that the
  // first round rejected were re-audited, and the candidate directories were scanned for files
  // that had never been audited at all; 156 candidates were run through the current engine.
  // Sixty-three of them now have mismatch 0 and at least one passing step, so they are ingested
  // through the same generator and the same provenance/cumulative guards. They add 553 passes,
  // 1041 honest refusals and 852 skips. The ratio moves from 359/373 (96.2%) to 912/1967
  // (46.4%) because the new files are DuckDB's own tests of features this engine has not
  // implemented -- HUGEINT/UHUGEINT arithmetic, DECIMAL promotion, interval parsing, the string
  // function family -- and a refusal is not a pass. Nothing was relabelled and mismatch is still
  // 0: every one of the 267 mismatching steps found by the audit is a defect and every
  // mismatching file stayed out.
  //
  // The BOOLEAN cell rule is part of the measurement: DuckDB's runner compares a BOOLEAN result
  // by value (1/0, also accepting true/false) rather than by spelling, so a correct boolean
  // answer is no longer reported as a mismatch.
  //
  // THE MOVE TO 1032/1967 (pass 1032, mismatch 0, unsupported 935, skip 946) IS THE FIRST
  // SCALAR-STRING INCREMENT: levenshtein (36 steps), damerau_levenshtein (49, unrestricted
  // Lowrance-Wagner -- 'CA' vs 'ABC' is 2, where optimal string alignment says 3), and
  // concat_ws (36). Two gaps those functions exposed had to be fixed in the same landing or
  // mismatch would not have stayed 0:
  //   - VARCHAR comparison used MoonBit's SHORTLEX order (length first), so ORDER BY over
  //     aloha/ducks/fello/fellow/hallo/hello put 'fellow' last; compare_strings now walks code
  //     points, which is DuckDB's order. That defect was latent behind the refusals.
  //   - the harness compared the expected cell "(empty)" literally, but DuckDB's runner prints
  //     an empty result as "(empty)" (test/sqlite/result_helper.cpp), so seven correct ''
  //     answers were mismatches until slt_run normalised the expected cell.
  // The one concat_ws case that still does not pass orders by rowid; rowid is now a NAMED
  // refusal ("rowid", not a generic scope binder error), which is why unsupported is 935 rather
  // than 934: 36 concat_ws steps left the bucket, 35 passed and 1 became an honest rowid
  // refusal. No step was relabelled into the pass column. Before: pass 912, unsupported 1055.
  // Deltas measured one function at a time: levenshtein 912 -> 948, damerau 948 -> 997,
  // concat_ws with the two gap fixes 997 -> 1032.
  //
  // THE MOVE TO 1045/1967 (pass 1045, mismatch 0, unsupported 922, skip 946) IS TRIM / LTRIM /
  // RTRIM: all 13 steps in the trim/pad/translate family are trim steps, and all pass. Landing
  // them required fixing the corpus generator, which stripped every expected cell; spaces inside
  // a cell are DATA. DuckDB's runner reads expected lines verbatim (ExtractExpectedResult) and
  // compares without trimming, and test_trim.test needs LTRIM('Trailing   ') to answer
  // 'Trailing   ' and LTRIM(' Both ') to answer 'Both '. The strip turned seven correct answers
  // into mismatches and removed the trailing spaces from three more. Before: pass 1032,
  // unsupported 935. After: pass 1045, unsupported 922. mismatch stayed 0, skip did not move.
  //
  // THE MOVE TO 1056/1967 (pass 1056, mismatch 0, unsupported 911, skip 946) IS LPAD / RPAD
  // plus the UCASE/LCASE aliases. Eleven of the twelve pad steps pass. The last one
  // (LPAD/RPAD/UCASE/LCASE over 'MotörHead') exposed that upper/lower were MOONBIT-ASCII-ONLY
  // and answered 'MOTöRHEAD' where DuckDB answers 'MOTÖRHEAD'; a wrong value is not acceptable,
  // so non-ASCII case conversion is now refused by name ("scalar function: non-ASCII case
  // mapping") instead of guessed, and that step is the 1 unsupported. upper(NULL) also became
  // legal (DuckDB answers NULL). Before: pass 1045, unsupported 922. After: pass 1056,
  // unsupported 911. mismatch stayed 0, skip did not move.
  //
  // THE MOVE TO 1075/1967 (pass 1075, mismatch 0, unsupported 892, skip 946) IS TRANSLATE:
  // all 19 steps pass. Positional character mapping, deletion when the target string is
  // shorter, FIRST mapping wins for a duplicated source character (translate('abcde',
  // 'aabcc','14235') is '123de'), Unicode code points as the unit, NULL in any position is
  // NULL. Before: pass 1056, unsupported 911. After: pass 1075, unsupported 892. mismatch
  // stayed 0, skip did not move.
  //
  // THE MOVE TO 1083/1967 (pass 1083, mismatch 0, unsupported 884, skip 946) IS JACCARD.
  // It is the similarity of the two strings' CHARACTER SETS (not bigrams): jaccard('hello',
  // 'hallo') = 3/5, duplicates do not matter, non-ASCII uses code points, an empty argument is
  // an Invalid Input error, and NULL answers NULL. Eight of the twenty steps pass directly; the
  // other twelve are round(jaccard(...), n), which needs round(x, precision) -- a separate root
  // cause that now carries that name instead of the generic "scalar function" key.
  // Landing jaccard also required the harness to compare a numeric cell BY VALUE, as DuckDB's
  // runner does (result_helper.cpp CompareValues): the files write "1" where a DOUBLE renders
  // "1.0". DECIMAL is compared as normalized exact decimal text, FLOAT after rounding the
  // expected text to FLOAT, DOUBLE by value; a VARCHAR cell is still compared as text.
  // Before: pass 1075, unsupported 892. After: pass 1083, unsupported 884. mismatch stayed 0,
  // skip did not move.
  //
  // THE MOVE TO 1111/1967 (pass 1111, mismatch 0, unsupported 856, skip 936) IS BAR: all 28
  // steps pass, using the algorithm from the pinned v2.0.1 bar.cpp rather than a guess --
  // floor(width*8) eighths written as full blocks plus one partial block, spaces to
  // trunc(width), width 0 when x <= min or any argument is NaN, max width when x >= max,
  // width validated to [1, 1000]. Landing it exposed a second corpus-generator defect: a line
  // of SPACES is a bar row, but parse_file() treated blank-LOOKING lines as the end of the
  // result block, so those rows were dropped and the bar steps had 0 expected rows. DuckDB's
  // ExtractExpectedResult ends the block only on a truly EMPTY line. Fixing that made test_bar
  // parse as 40 steps instead of 50 (ten space-only lines had been read as skip directives),
  // so the cumulative.json record for test_bar.test was corrected from 50 to 40 with the
  // generator refusing a silent shrink; skip therefore moves 946 -> 936 without any judged step
  // leaving the denominator. Before: pass 1083, unsupported 884. After: pass 1111,
  // unsupported 856. mismatch stayed 0.
  //
  // THE MOVE TO 1124/1967 (pass 1124, mismatch 0, unsupported 843, skip 936) IS LIST_UNIQUE /
  // ARRAY_UNIQUE: all 13 steps pass. It returns the number of DISTINCT non-NULL elements as
  // BIGINT -- a NULL list answers NULL, empty and all-NULL lists answer 0, NULL elements never
  // count, and distinctness is the engine's canonical value key, so NaN equals NaN and nested
  // lists compare structurally. Before: pass 1111, unsupported 856. After: pass 1124,
  // unsupported 843. mismatch stayed 0, skip did not move.
  //
  // THE MOVE TO 1185/1981 (pass 1185, mismatch 0, unsupported 796, skip 922) IS UHUGEINT:
  // the 128-bit UNSIGNED type as a real type -- parser keyword, literal typing (a positive
  // integer above HUGEINT's maximum is UHUGEINT, and one above 2^128-1 is refused by name as
  // BIGNUM), exact comparison, checked arithmetic (add/subtract/multiply///% with an out-of-range
  // error instead of a wrap, division by zero an invalid-input error, negation of a non-zero
  // value an out-of-range error), ABS, every CAST into and out of it (narrowing casts check the
  // destination width; a floating source rounds half to even and is range checked; a string
  // source accepts the numeric grammar plus 0x/0b with `_` separators), and VARCHAR rendering.
  // Before: pass 1124, unsupported 843, skip 936, judged 1967. After: pass 1185, unsupported
  // 796, skip 922, judged 1981. mismatch stayed 0.
  //
  // The judged count moves because 30 steps of test_uhugeint_conversion.test used to be SKIPPED
  // behind `state diverged: SELECT 127::UHUGEINT::TINYINT;`: the setup statement itself refused,
  // so the rest of that file was not evidence about the engine. It now runs. Of those 30 steps,
  // 16 are the generator's own directive skips (the `----` and "Conversion Error" lines of
  // statement-error blocks, which a diverged file had been counting as "state diverged" instead)
  // and 14 are judged; all 14 pass. The two refusals still in that file (TRY_CAST on a hex
  // literal, the BIGNUM typeof) sit BEFORE the diverged statement, so they were already judged
  // and did not move; no step was relabelled into the pass column.
  //
  // Still refused inside the UHUGEINT bucket after this landing, by name: TRY_CAST (4 steps),
  // TRY(expr) (2), printf/format (4, needs the pending printf branch), a literal wider than
  // UHUGEINT (1, DuckDB's BIGNUM), UBIGINT and the other unsigned widths (4, all in printf
  // tests). The three approx_top_k mismatches a first attempt produced were this landing's own
  // defect -- a masking error in the floating-point-to-integer rounder that turned every
  // [0.5,1) value into 0.5 -- and are fixed, not hidden: mismatch is 0.
  //
  // THE MOVE TO 1238/1995 (pass 1238, mismatch 0, unsupported 757, skip 908) IS THE TEXT AND
  // TYPE CASTS: VARCHAR -> DECIMAL and VARCHAR -> HUGEINT, DOUBLE/FLOAT -> HUGEINT, TRY_CAST,
  // and the DECIMAL arithmetic RESULT TYPE rule.
  //  - VARCHAR -> DECIMAL parses DuckDB's numeric grammar (leading/trailing spaces, sign, a
  //    point with digits on either side, an exponent) and rounds half AWAY from zero at the
  //    destination scale on the digits the user wrote; the width is the destination's, counted
  //    after the exponent moves the point (0.92e19 is DECIMAL(19,0) but not DECIMAL(17,0)).
  //    An empty or sign-only string, a second point, a comma, or a value needing more integer
  //    digits than the width allows is a conversion error, never a truncated answer.
  //  - VARCHAR -> HUGEINT is the same grammar plus the 0x/0b integer notation, rounded half
  //    away from zero and range-checked exactly.
  //  - DOUBLE/FLOAT -> HUGEINT/UHUGEINT rounds half to EVEN, taken exactly from the IEEE bits
  //    (1e30 is 1000000000000000019884624838656, not 10^30) and then range-checked; the same
  //    rounder now backs DOUBLE -> BIGINT, which fixes 2.5 -> 2 (it answered 3).
  //  - TRY_CAST answers NULL where the CONVERSION fails and still refuses a cast the engine
  //    has no rule for, because DuckDB's TRY_CAST suppresses a cast failure, not a binder one.
  //  - The DECIMAL arithmetic result type obeys DuckDB's width/scale rule, which was required
  //    to keep mismatch at 0: once the casts started working, typeof(decimal arithmetic) became
  //    reachable and the old operand-width promotion named DECIMAL(4,2) for a product DuckDB
  //    types DECIMAL(5,2). Values are still refused ("arithmetic over HUGEINT or DECIMAL").
  // Before: pass 1185, unsupported 796, skip 922, judged 1981. After: pass 1238, unsupported
  // 757, skip 908, judged 1995. mismatch stayed 0.
  //
  // The skip count moves because 16 steps of decimal_arithmetic.test were skipped behind
  // `state diverged: INSERT INTO decimals VALUES ('0.1'), ('0.2');`: the INSERT itself refused,
  // so the rest of the file was not evidence. It now runs; 12 of those steps are honest
  // refusals for DECIMAL value arithmetic.
  //
  // Still refused inside these buckets, by name: DECIMAL value arithmetic (28 steps, its own
  // task), decimal division (31, deferred), DECIMAL modulo (6), OVERLAY (29 of the remaining
  // "parse: expected )"), the `||` operator (12, which is why two cast_sign_only_whitespace
  // steps still refuse), TRY(expr) (2), printf/format (2), and BIGNUM (20).
  //
  // THE MOVE TO 1255/1995 (pass 1255, mismatch 0, unsupported 740, skip 908) IS
  // ARRAY_EXTRACT / LIST_EXTRACT plus the corpus-level "(empty)" translation:
  //  - array_extract(list_or_string, i) is 1-based, a negative index counts from the end, an
  //    index of 0 selects nothing, an offset outside a LIST answers NULL while an offset outside
  //    a VARCHAR answers the EMPTY STRING, and a string offset beyond DuckDB's 32-bit bound is
  //    an out-of-range error. The result type is the list's element type or VARCHAR. All 17
  //    steps of test_array_extract.test pass.
  //  - DuckDB's runner spells an empty result "(empty)", so upstream expected cells carry that
  //    spelling for the empty string. The translation now happens ONCE, in the corpus generator
  //    (result_rows), so the generated data holds the value and not the spelling; the
  //    comparator's "(empty)" special case is gone, and a data-level test asserts no generated
  //    cell is the spelling. Provenance is untouched: the upstream .test files are not rewritten,
  //    the rule is a documented format rule like the tab cell delimiter. The comparator test for
  //    the old behaviour was rewritten to the new contract, not deleted: it now also proves a
  //    literal "(empty)" is distinguishable from "", which the old translation hid.
  // Before: pass 1238, unsupported 757, skip 908, judged 1995. After: pass 1255, unsupported
  // 740, skip 908, judged 1995. mismatch stayed 0 and no step changed bucket.
  //
  // THE MOVE TO 1576/2007 (pass 1576, mismatch 0, unsupported 431, skip 896) IS THE LIKE
  // FAMILY plus chr/repeat. Measured by diffing the refusal list before and after this
  // branch's second commit (160 UNSUPPORTED -> PASS, 4 steps newly judged as refusals):
  //  - test_like.test 54, test_glob.test 52, test_ilike.test 22, test_like_escape.test 16,
  //    test_ilike_escape.test 13. LIKE and ILIKE share one `%`/`_`/ESCAPE matcher over code
  //    points; GLOB has its own matcher for `*`/`?`/`[...]`/`\`. Both are iterative with one
  //    backtrack point, so the corpus's many-`%` patterns cannot blow up.
  //  - cast_sign_only_whitespace.test 2 and test_substring_utf8.test 1 are `chr` and
  //    `repeat`, landed because the LIKE-escape files are written with `chr(0)` escapes and
  //    the substring file creates its table with `repeat`; without them those setups would
  //    refuse and hide the rest of each file.
  //  - the trailing-escape error is raised LAZILY, matching the oracle: `'xyz' LIKE 'abc#'
  //    ESCAPE '#'` is false (the literal mismatch is found first) while `'abcd' LIKE 'abc#'
  //    ESCAPE '#'` errors.
  //  - ILIKE folds Unicode case in DuckDB, but this engine only has an ASCII mapping, so an
  //    ILIKE with a non-ASCII operand is REFUSED BY NAME (operator: ILIKE) rather than
  //    answered with a rule DuckDB does not use. SIMILAR TO is refused by name too (operator:
  //    SIMILAR TO): it is a regular expression and there is no regex engine here. Neither
  //    refusal is a pass, and both are listed in docs/UNSUPPORTED.md as their own buckets.
  //    (The ILIKE refusal is HISTORY: the measured Unicode simple-case mapping in case.mbt
  //    now folds these operands and answers them -- see THE MERGED TREE block later in this
  //    comment. SIMILAR TO is still refused by name.)
  //  - star expressions (`* LIKE 'col%'`, `* EXCLUDE (x)`, `* ~ 'regex'`) and qualified
  //    stars (`t.*`) are now refused BY NAME instead of surfacing as trailing input / a
  //    missing column name. They add no passes.
  // Before: pass 1413, unsupported 587, skip 903, judged 2000.
  // After: pass 1576, unsupported 431, skip 896, judged 2007. mismatch stayed 0.
  //
  // THE MOVE TO 1413/2000 (pass 1413, mismatch 0, unsupported 587, skip 903) IS THE
  // PARSER-GRAMMAR WORK: OVERLAY, SUBSTRING ... FROM ... FOR, `||`, the bitwise operators
  // (&, |, ~, <<, >>), the LIST operators (@>, <@, &&), and three named refusals.
  // Measured by diffing the refusal list before and after (71 UNSUPPORTED -> PASS), not
  // estimated:
  //  - overlay.test 31: 29 grammar steps (`expected )`) plus the 2 comma-form calls that were
  //    already parsed but refused as "scalar function: overlay".
  //  - test_hugeint_bitwise.test 26: 20 `expected an expression` (the shifts), 4 `&`/`|`, 2 `~`.
  //    The shift, mask and complement values for HUGEINT are exact through BigInt and are
  //    asserted against the corpus's own recorded values in parser_gap_wbtest.mbt.
  //  - list_has_any_and_has_all.test 7: the `&&` (3) and `@>`/`<@` (4) steps, which reuse the
  //    `list_has_any`/`list_has_all` element rules rather than a second comparison rule.
  //  - test_substring_utf8.test 3: `substring(s FROM a FOR b)` is the standard spelling and
  //    desugars onto `substring(s, a, b)`, whose value rule landed with it.
  //  - test_concat_function.test 1 (`||`), test_format_extensions.test 1 and
  //    test_hugeint_cast_from_floating_bounds.test 1: the last two are the sign-folded
  //    literal fix -- `-123...::HUGEINT` and `-9223372036854775808::DOUBLE` lost their `::`
  //    cast because folding the sign returned early, which surfaced as `expected )` and
  //    `expected AS`.
  //  - the three named refusals (TIME literal, BLOB literal, scalar subquery) add NO passes.
  //    Those steps stay UNSUPPORTED; they are only no longer bare parse errors.
  //  - `judged` +5 and `skip` -5 is not a second pass count: variant_cast_stats' setup
  //    `CREATE TABLE s AS SELECT 'val_' || range ...` now succeeds, so five steps that were
  //    skipped behind `state diverged` are judged; one passes and four are named refusals
  //    (three `parse: unexpected trailing input`, one `{` placeholder).
  // Before: pass 1341, unsupported 654, skip 908, judged 1995.
  // After: pass 1413, unsupported 587, skip 903, judged 2000. mismatch stayed 0.
  //
  // THE `rowsort` DIRECTIVE: the comparator used to ignore `query ... rowsort` and compare
  // row by row, so `SELECT overlay(s PLACING '__' FROM 2 FOR 2) FROM t` (declared rowsort)
  // became the corpus's first mismatch once OVERLAY executed. Both sides are now sorted
  // before comparison when the directive is present, which is what SQLLogicTest defines the
  // directive to mean. It cannot hide an ordering defect: the file itself says the order is
  // not part of the expected answer. Before the fix: mismatch 1 in overlay.test. After: 0.
  //
  // THE MOVE TO 1341/1995 (pass 1341, mismatch 0, unsupported 654, skip 908) IS THIS BRANCH'S
  // THREE FEATURES MERGED ONTO MAIN 713825f: `printf`/`format`, `list_has_any`/`list_has_all`,
  // and `round(x, precision)`. Each delta below was measured ONE AT A TIME on the merged tree
  // (make that scalar refuse again, re-run the corpus, diff), not guessed from the branch's
  // own measurement, which was taken on 0e6de02 where main still lacked the cast work:
  //  - `printf`/`format` moves 63 judged steps through the shared specifier engine in
  //    format_spec.mbt (DuckDB routes both through PrintfResolveTypes and duckdb_fmt). On the
  //    branch's base it moved 53. The other ten are steps that base refused BEFORE printf was
  //    reached, because the argument's own type or cast was missing: the four `::UHUGEINT`
  //    arguments and the two `'1.234'::DECIMAL` arguments of the format tests are six of them.
  //    Main landed UHUGEINT as a real type and the exact VARCHAR->DECIMAL/HUGEINT casts, so
  //    the merged tree reaches those steps. UHUGEINT formats through FmtArgHuge, the existing
  //    128-bit path, because DuckDB prints it exactly and refuses a sign flag on it, which is
  //    what that path already does.
  //  - `list_has_any`/`list_has_all` moves 11: one `(T[], T[]) -> BOOLEAN` template whose NULL
  //    rules are not `=`'s rules (a NULL list answers NULL, a NULL element never matches).
  //  - `round(x, precision)` moves 12. Every round call in the ingested corpus is
  //    `round(jaccard(...), n)`, so on the branch's base those steps were still refused on
  //    jaccard; #245 landed jaccard, and round supplies the second half of that unlock.
  // The branch alone, on 0e6de02, measured pass 1200, unsupported 767, skip 936 (judged 1967).
  // Main before the merge measured pass 1255, unsupported 740, skip 908 (judged 1995). The
  // merged tree was compared with main step by step over the refusal list: exactly 86 steps
  // left UNSUPPORTED for PASS, and no step regressed into UNSUPPORTED from PASS.
  //
  // The three rounding rules stay three code paths; the merge did not collapse them:
  //  - a FLOATING source to an integer CAST rounds half to EVEN (2.5 -> 2), taken from the
  //    IEEE bits by bigint_of_double_rounded, which is what the UHUGEINT landing established;
  //  - a VARCHAR source to an integer or DECIMAL rounds half AWAY from zero on the digits as
  //    written (string_to_int64 -> parse_decimal_text -> decimal_to_int64);
  //  - `round(x, precision)` is DuckDB's scalar, whose rule is half away from zero as well,
  //    but it is computed from the DOUBLE's exact binary value, not from decimal digits.
  //
  // THE MOVE TO 1610/2475 (pass 1610, mismatch 0, unsupported 865, skip 1106) IS CORPUS GROWTH
  // IN TWO MEASURED STEPS ON TOP OF 1341/1995.
  //
  // 1. The generator now expands a `loop`/`foreach` body the way DuckDB's runner does instead of
  //    copying the template line. Before: pass 1341, unsupported 654, skip 908 (judged 1995).
  //    After: pass 1419, unsupported 704, skip 965 (judged 2123). The statements that carried an
  //    unexpanded `{type}`/`{FUN}`/`{val}`/`{datatype}` placeholder -- and were counted as
  //    refused with `parse: unexpected character '{'` -- were never questions any engine could
  //    answer; the real per-type statements now run, so their passes and their honest refusals
  //    both replace the placeholder refusals. That bucket moves 31 -> 4; the four that remain
  //    are genuine STRUCT literals (`{'i': 5}`), not placeholders. `test_top_n_nulls_small.test`'s `loop i 0 2` keeps
  //    its first iteration (LOOP_HOLDS in the generator): the second pass rebuilds the table with
  //    `SELECT NULL i, i j`, which exposes a select-list alias shadowing the FROM column,
  //    minimised as docs/handoffs/38-select-alias-shadows-input.sql and held as counted skips
  //    rather than counted as a mismatch.
  // 2. Nineteen previously rejected candidate files now audit clean with at least one PASS and
  //    are ingested (re-audited from tests/sqllogictest/audit-round2.txt). Before: pass 1419,
  //    unsupported 704, skip 965 (judged 2123, 104 files). After: pass 1610, unsupported 865,
  //    skip 1106 (judged 2475, 123 files). mismatch stayed 0 at every step.
  //
  // THE MOVE TO 1860/2487 (pass 1860, mismatch 0, unsupported 627, skip 1094) IS MERGE 2 OF THE
  // TRAIN: parse-grammar (PR #252) onto the 123-file corpus that merge 1 (corpus3-expansion)
  // installed. Each side was measured on its own base first -- corpus3 alone pass 1610,
  // unsupported 865, skip 1106 (judged 2475); parse-grammar on main's 104-file corpus pass 1576,
  // unsupported 431, skip 896 (judged 2007) -- and the merged tree is MEASURED, not summed. 238
  // of the 865 refusals now pass (OVERLAY, `||`, the bitwise shifts/masks, the LIST operators
  // and the LIKE family: exactly the constructs the branch implemented) and 12 previously
  // skipped steps are judged because the same grammar work un-diverged their setup statements.
  // Both deltas are passes, which is why pass rose by 250 = 238 + 12 and unsupported fell by
  // exactly 238: no step moved from PASS to UNSUPPORTED, and mismatch stayed 0.
  //
  // The 12 newly judged steps were skipped as `state diverged` behind three setup statements
  // that now run: `INSERT INTO nul_escapes ... chr(0) ...` (5 skips), `CREATE TABLE clusters AS
  // SELECT repeat('🦆' || chr(8205), 20) ...` (4) and `CREATE TABLE s AS SELECT 'val_' || range
  // ...` (16). Of those 25 freed steps, 2 land in the directive / expected-error buckets
  // (`----`, one `<REGEX>:.*Syntax`) and 11 sit behind a LATER setup that still diverges --
  // corpus3's `CREATE TABLE obj AS SELECT {'a': range, ...}`, which needs STRUCT literals -- so
  // 25 - 2 - 11 = 12 are judged and all 12 pass. That STRUCT literal is corpus3's own file; this
  // merge only makes it reachable, and it stays a counted skip, never a mismatch.
  //
  // THE MOVE TO 1372/1995 (pass 1372, mismatch 0, unsupported 623, skip 908) IS THIS BRANCH
  // ON MAIN ALONE: LIST_VALUE / LIST_WHERE (9 steps), the four unsigned types (7
  // `parse: unknown type name` steps), `TRY(expr)` with typed range checks (9 + 3), and
  // `string_split` (1) plus exact SUM over DECIMAL (2). Deltas measured one commit at a time:
  // 1341 -> 1350 -> 1357 -> 1369 -> 1372. Each is kept below as the branch wrote it.
  // The move to 1350/1995 (pass 1350, mismatch 0, unsupported 645, skip 908) is LIST_VALUE and
  // LIST_WHERE, plus nested NULL-typed list unification: 9 steps that the list-functions bucket
  // refused now pass (5 LIST_VALUE, 4 LIST_WHERE), and `[[1], [NULL]]` is INTEGER[][] instead of
  // a mixed-type refusal. The tenth former list-functions case, `string_split`, stays refused.
  // Before: pass 1341, mismatch 0, unsupported 654, skip 908 (judged 1995).
  //
  // The move to 1357/1995 (pass 1357, mismatch 0, unsupported 638, skip 908) is UTINYINT,
  // USMALLINT, UINTEGER and UBIGINT as real logical types: all 7 `parse: unknown type name`
  // steps in test_printf and test_format_extensions now pass (4 uppercase, 3 lowercase).
  // Before: pass 1350, mismatch 0, unsupported 645, skip 908 (judged 1995).
  //
  // The move to 1369/1995 (pass 1369, mismatch 0, unsupported 626, skip 908) is `TRY(expr)`,
  // which needed typed integer range checks to be honest (+9 steps: the whole TRY bucket except
  // `TRY(10.0 % 0.0)`, whose decimal modulo is still refused by name, so that step moved INTO
  // the arithmetic bucket), and checked HUGEINT arithmetic (+3: the two modulo-minimum handoff
  // queries and one more step that no longer refuses on HUGEINT). TRY catches only
  // Conversion/InvalidInput, so an unimplemented inner construct still refuses. Before: pass
  // 1357, mismatch 0, unsupported 638, skip 908 (judged 1995).
  //
  // The move to 1372/1995 (pass 1372, mismatch 0, unsupported 623, skip 908) is `string_split`
  // (+1, the last step the list-functions bucket refused) and SUM over DECIMAL (+2, the two
  // exact sums that fit in DECIMAL(38,s); the overflow sums were already refused and still
  // refuse, now as an arithmetic overflow). Before: pass 1369, mismatch 0, unsupported 626,
  // skip 908 (judged 1995).
  //
  // THE MOVE TO 1934/2487 (pass 1934, mismatch 0, unsupported 553, skip 1094) IS MERGE 3 OF
  // THE TRAIN: values-agent (PR #253) onto merge 2. Measured, not added: on main's 104-file
  // corpus the branch closed 31 refusals (1341 -> 1372); on the merged 123-file corpus it closes
  // 74 (1860 -> 1934), because corpus3's new files exercise the same features in more places --
  // LIST_VALUE / LIST_WHERE and string_split (-10 in "scalar function: list functions"), the
  // four unsigned types (-28 across their "unknown type name" buckets), TRY(expr) (-11, plus the
  // checked HUGEINT arithmetic behind it) and exact SUM over DECIMAL (-2 "SUM over non-numeric
  // values", and part of the -23 in "arithmetic over HUGEINT or DECIMAL"). unsupported fell by
  // exactly the same 74 that pass gained, skip did not move, and mismatch stayed 0: every gained
  // step is a refusal that now runs, none left PASS.
  //
  // Five steps changed refusal BUCKET and that is the honest outcome, not a regression: the four
  // decimal_division cases (SELECT decimal_division(1::UTINYINT, 4.00) and the USMALLINT /
  // UINTEGER / UBIGINT spellings) used to stop at "parse: unknown type name" and now reach the
  // function they really need, and TRY(10.0 % 0.0) moved from the TRY bucket to the DECIMAL
  // arithmetic bucket because TRY now runs and the modulo is what refuses. No case was added to
  // or removed from the refusal list.
  // MOVE TO 1345/2001 (pass 1345, mismatch 0, unsupported 656, skip 902), from pass 1341,
  // mismatch 0, unsupported 654, skip 908. THE STRUCT LANDING. Its three measured effects,
  // taken one at a time by diffing the refusal list rather than by reading a total:
  //  - three steps leave the refusal list and PASS: `approx_top_k({'i': skewed_groups}, 5)`
  //    (a struct value is a grouping key, and the aggregate then answers exactly),
  //    `CREATE TABLE struct_table(a ROW(a INTEGER, b INTEGER)[])` (DuckDB's ROW type IS its
  //    STRUCT type), and the `hash_func.test` struct CTAS.
  //  - one step that was SKIPPED is now judged and passes: the `hash_func.test` list CTAS.
  //    It needs VALUES to unify `"NULL"[]` with `INTEGER[]`, which this landing also added
  //    because otherwise the struct CTAS one line above became a MISMATCH -- a StatementOk step
  //    answered with a binder error. `"NULL"[]` beside `INTEGER[]` is one `INTEGER[]` column:
  //    an empty list has no elements to convert. A LIST-typed struct field needed the same rule
  //    one level down, so the field-type unification and the field-wise struct cast are one
  //    rule, not two.
  //  - five steps that were SKIPPED are now judged and REFUSED by name: three `HASH(struct)`/
  //    `HASH(list)` steps, the `MAP(...)` CTAS (no MAP type), and the `ROW(...)` INSERT (ROW is
  //    a TUPLE value, not a STRUCT). They were unreachable while the setup statement before
  //    them was refused, so this is the corpus seeing further, not a regression: 654 - 3 + 5 =
  //    656 refused. The refusal FEATURES move too: the `parse: unexpected character '{'` and
  //    `':'` buckets disappear because those characters now tokenise; their steps are refused
  //    later and more sharply (`expected a struct field name string`, `expected )`), so no
  //    judged step changed bucket into a pass by accident.
  //
  // THE MOVE TO 1940/2504 (pass 1940, mismatch 0, unsupported 564, skip 1077) IS MERGE 4 OF
  // THE TRAIN: feat/struct-type (PR #249) onto merge 3. Measured, not added. On main alone the
  // branch measured pass 1345 (+4), unsupported 656 (+2), skip 902 (-6); on the merged corpus it
  // passes 6 more and judges 17 more, and those are not the same steps:
  //  - FOUR refusals become passes: SELECT approx_top_k({'i': skewed_groups}, 5) and the two
  //    corpus3 CTAS setups that had to become reachable first -- CREATE TABLE structs AS SELECT *
  //    FROM (VALUES ({'i': 5, ...})) and CREATE TABLE obj AS SELECT {'a': range, ...}, the
  //    11-step divergence merge 2 could not get past -- plus CREATE TABLE struct_table(a ROW(a
  //    INTEGER, b INTEGER)[]), because DuckDB's ROW type IS its STRUCT type.
  //  - SEVENTEEN steps that were SKIPPED behind those same setups are judged now: 2 pass (one is
  //    the hash_func.test list CTAS, which needs VALUES to unify "NULL"[] with INTEGER[];
  //    without that rule the struct CTAS one line above is a MISMATCH, a StatementOk answered
  //    with a binder error) and 15 are refused by name. So unsupported RISES 553 -> 564 and that
  //    is the honest direction, not a regression: the 15 are 4 more refusals in `scalar function`
  //    (HASH over a struct, HASH over two lists, and the MAP(...) CTAS), 9 casts that now reach
  //    the VARIANT type stats() exposes, the ROW(...) INSERT (ROW is a TUPLE value) and one
  //    `expected )`. A further 39 steps of the same files sit behind the MAP and ROW setups
  //    (13 + 26 skips), counted as skips and never as mismatches.
  // Total steps did not move (3581), mismatch stayed 0, and no PASS became UNSUPPORTED: the four
  // lost refusals are the only refusals that changed side. The refusal FEATURES move with them,
  // which is the corpus seeing further rather than a regression: `unexpected character '{'`
  // (5) and `':'` (29) fall to 0 because those characters now tokenise, `unknown type name
  // ROW` (1) and `scalar function: STRUCT-returning` (2) fall to 0, and the steps behind them are
  // refused later and more sharply (the new 13-case VARIANT bucket, 8 more in `unexpected
  // trailing input`, 3 `expected )`, 2 `expected a struct field name string`).
  //
  // One HELPER conflict had to be decided, not merged: values-agent's string_split snapshot
  // recorded a nested empty element as bare ([a, , b]) while feat/struct-type's
  // nested_string_text quotes it. The 2.0.1 oracle decides it: CAST(str_split('a,,b', ',') AS
  // VARCHAR) is [a, '', b], and the same function quotes commas, apostrophes and colons
  // correctly ([[a, '']] and {'a': ''}). struct-type's renderer is kept -- it is the
  // oracle-measured one and it also covers STRUCT -- and the single stale snapshot was
  // corrected to the oracle's text, not relaxed: it is still an exact-text assertion.
  //
  // MERGE 5 OF THE TRAIN, fix/insert-atomicity (PR #251), moves NO counter: measured pass 1940,
  // mismatch 0, unsupported 564, skip 1077 (judged 2504), identical to merge 4. That is the
  // honest measurement, not a missing measurement: the branch fixes a STATE defect, not a
  // coverage gap -- a failing INSERT used to append the rows that preceded the failure, and
  // CREATE OR REPLACE dropped the old table before validating the replacement's schema -- so
  // every corpus step it touches already had its answer classified. The guard is still asserted
  // exactly, now as one generated row per file, so that a future change which moves a number has
  // to say why. `exec_wbtest.mbt` pins the atomicity directly (a failed INSERT leaves the table
  // byte-identical, a failed CREATE OR REPLACE leaves the old table in place), which is where
  // the behaviour is verified.
  //
  // THE PATH FAMILY (PR #256) MOVES BOTH COUNTERS AND THE SKIP COLUMN. The merged tree measures
  // pass 1940 -> 2030, mismatch 0, unsupported 564 -> 448, skip 1077 -> 1103 (judged 2504 ->
  // 2478, total 3581 unchanged). parse_path, parse_filename, parse_dirname, parse_dirpath and
  // path_join are implemented against the pinned oracle's own source and pinned case by case
  // in path_wbtest.mbt: 116 refusals in parse_path.test and path_join.test become judged, 112
  // of them passes (path_join.test keeps one refusal, by name).
  //
  // JUDGED FELL BY 26, AND THAT IS A CORRECTION RATHER THAN LOST COVERAGE. parse_path.test
  // carries `require notwindows` and parse_path_windows.test carries `require windows`, and
  // the two assert OPPOSITE answers for the same `system` separator because `system` is the
  // FILE SYSTEM's separator: exactly one of them can hold on a given platform, so judging both
  // forces rows to be mismatches no implementation can avoid. DuckDB's own runner aborts the
  // rest of a file at an unmet `require`, and the generator now does the same (unmet_require in
  // scripts/generate_slt_corpus.py) while keeping every step as a counted SKIP, so the file's
  // 35 steps are all still present and cumulative.json is unchanged.
  //
  // THE 4 PASSES THAT FILE LOSES WERE NEVER EVIDENCE. They are its four zero-argument
  // `statement error` steps, and this harness counts ANY error as satisfying one (the
  // StatementError arm of run_slt_file), so a NotSupported refusal of the whole function was
  // being scored as a passing error. Those steps, the file's 18 passes and the 4 rows that
  // would have become mismatches are all unattainable on this POSIX platform. The drop is
  // therefore recorded as the one named exception
  // (`--allow-pass-drop=parse_path_windows.test`) instead of being hidden by widening the
  // recorder's rule, which is being corrected separately.
  //
  // DECIMAL ARITHMETIC AND BIGNUM (PR #257) MOVE BOTH COUNTERS AGAIN, BY THE SAME 67 STEPS:
  // pass 2030 -> 2097 (+67), unsupported 448 -> 381 (-67), mismatch 0, skip 1103 unchanged,
  // total 3581 (judged 2478). The branch measured the same +67 against the pre-train baseline
  // (1940 -> 2007, 564 -> 497), so the two landings are orthogonal rather than overlapping: no
  // step is unlocked twice, and 11 files move with every one of them a pass increase.
  //  - 34 are DECIMAL +, -, * and % with DuckDB's width rules: decimal_arithmetic 7 -> 28,
  //    decimal_overflow_table 4 -> 9, decimal_mod 3 -> 7, decimal_promotion 6 -> 8 and the
  //    `100::HUGEINT + 0.5` forms in the two auto-cast files. Each was measured against the
  //    pinned oracle before the operator landed.
  //  - 33 are the BIGNUM/VARINT bucket: literal typing and printing, VARCHAR casts (half away
  //    from zero, malformed strings as conversion errors), DOUBLE casts with the range check,
  //    equality and the VARINT alias. test_varchar_bignum_unhappy 11 -> 31, test_bignum_double
  //    2 -> 11, uhugeint_literal 2 -> 4, and one step in each of the two conversion files.
  // One step is deliberately NOT gained: decimal_mod.test's DECIMAL(38,0) % DECIMAL(35,35)
  // needs 73 digits, DuckDB answers it in DOUBLE (3.8355203599945277e-35) while the upstream
  // file records 0.0, and DuckDB's own runner passes that by casting both sides to the column
  // type, which this comparator does not do. Computing the floating value would be a MISMATCH
  // and returning 0.0 a wrong value, so the step stays UNSUPPORTED by name. No refusal became a
  // mismatch or a skip here, and no skip became a pass.
  // POST-MERGE measurement. This branch was rebased onto main 35bdcfd, whose guard measured
  // pass 178, mismatch 0, unsupported 13, skip 66 (judged 191). The merged tree measures pass
  // 179, mismatch 0, unsupported 12, skip 66 (judged 191). The one judgeable step the branch
  // adds is `approx_quantile(x, [p1, p2, ...])` with the exact `quantile_cont` over DECIMAL it
  // needs (+1); `//` alone still closes no step, because the statement that uses it also needs
  // a 1.6M-row `range()` and a LIST comparison. The branch's CASE NULL-arm widening and ordered
  // floating `SUM` were independently implemented on main too, so main's implementation of each
  // was kept rather than landing two.
  //
  // A REFUSAL IS NOT A PASS. `statement error` used to pass on ANY failure, so an engine that
  // merely refused the statement with NotSupported was scored as having rejected it correctly.
  // The classification is now on `EngineError::category()`: binder, catalog, conversion and
  // invalid-input are the rejections such a step asks for; NotSupported is recorded as the
  // refusal it is, by feature name, and Internal is a mismatch because an invariant violation
  // is never the error a file asks for. Measured on this tree the pass count moved 2097 -> 2006
  // (unsupported 381 -> 472) over the same 3581 steps: 91 passes were refusals, in 24 files,
  // and the drop was verified two ways before it was recorded -- each per-file delta equals the
  // number of `statement error` steps in that file whose error category is NotSupported, and
  // the remaining buckets did not move at all (mismatch 0, skip 1103 unchanged).
  //
  // The branch that introduced the rule measured 120 such passes in 33 files on its own base.
  // Nine of those files no longer drop here because main had meanwhile implemented the path
  // family and exact DECIMAL/BIGNUM: their former NotSupported refusals are now real rejections
  // (binder, conversion, invalid-input) and their steps still pass, and parse_path_windows.test
  // sits entirely behind the corpus's own `require windows` gate. Nine files and 29 passes are
  // that difference; the other 24 files and 91 passes are the correction itself.
  //
  // The `Parser` category is deliberately still a pass for these steps: this engine reports
  // `unknown type name 'UUID'` (a type DuckDB has, this engine does not) through the same
  // variant as `expected an expression` (a statement DuckDB rejects), so the category cannot
  // tell them apart. Of the 40 `statement error` steps that land in it, 5 are unknown-type
  // refusals and 35 are real rejections, so 5 phantom passes remain by design until the parser
  // raises NotSupported for an unknown DuckDB type name -- a message-text guess here would trade
  // those five hidden refusals for a hidden pass.
  // STATS OVER A CONSTANT MOVES 22 STEPS FROM SKIP TO JUDGED, 19 OF THEM TO PASS.
  // list_stats.test was 2 pass / 3 unsupported / 22 skip; it is 21 / 6 / 0, and only that
  // file moves: pass 2396 -> 2415, unsupported 191 -> 194, skip 994 -> 972 (judged 2587 ->
  // 2609). The 22 skipped steps sat behind `statement ok SELECT STATS(['hello','world'])`,
  // so one refused SETUP hid them; the three refusals were all STATS over a constant, and a
  // constant's statistics are a property of the value, which is now derived and pinned
  // against the oracle (src/engine/variant_stats_wbtest.mbt). The SETUP statements in that
  // newly reachable run -- STATS over an interval list, the CREATE TABLEs and the INSERTs --
  // pass, so the file runs to the end.
  //  - UNSUPPORTED RISES 3 -> 6, and that is the honest direction: the six newly JUDGED steps
  //    are `STATS([i])` / `STATS(l[1])` over a table column, where DuckDB answers from the
  //    scan's zonemaps after filter propagation. This engine has no statistics propagator, so
  //    they are refused BY NAME ("scalar function: STATS over a non-constant expression")
  //    rather than answered with a value-based guess: values alone give min 3 for
  //    `STATS(l[1])` where the oracle answers 3..4, because list_extract propagates the LIST's
  //    child bounds. Those six steps were SKIPPED before, so no PASS became UNSUPPORTED.
  //  - The VARIANT this adds is the narrowest one that keeps STATS honest: a Scalar/LogicalType/
  //    ColumnData variant with rendering, field access and typeof, and NO cast, NO comparison
  //    and no variant encoder. `n::VARIANT` stays the named `type: VARIANT` refusal, so
  //    variant_cast_stats.test is unchanged at 5 pass / 14 unsupported.
  // THE MERGED TREE MOVES 2511/2611 (pass 2511, mismatch 0, unsupported 100, skip 970, total
  // 3581) BY UNICODE CASE MAPPING AND ILIKE'S FOLD, on top of the 2496 / 115 this branch's
  // STATS and temporal work left. The 15 steps that move are exactly the two refusal buckets
  // the corpus carried: "scalar function: non-ASCII case mapping" 11 (test_caseconvert 2 -> 12,
  // test_pad 28 -> 29) and "operator: ILIKE" 4 (test_ilike 26 -> 29, test_ilike_escape 20 ->
  // 21), measured per file against the merged pin rather than the branch's own. pass and
  // unsupported moved by the same 15 in opposite directions, so JUDGED (2611), SKIP (970) and
  // the total did not move at all, and mismatch stayed 0.
  //
  // The mapping is not hand-written. The pinned 2.0.1 oracle was probed over all 1,112,064 code
  // points a string can hold, and node scripts/generate_case_tables.mjs derives the 1,451
  // uppercase and 1,433 lowercase (from, to) pairs it found, asserting on the way that the
  // mapping is SIMPLE and CONTEXT-FREE: every result is one code point (so upper(U+00DF) is
  // U+1E9E, not two S characters, and lower(U+0130) is "i", not "i" plus a combining dot), and
  // lower(A-SIGMA) is alpha-sigma rather than final sigma. The generator also probes the ILIKE
  // fold: every code point satisfies chr(c) ILIKE lower(chr(c)), and over all 2,956 case-relevant
  // code points (8,732,024 ordered pairs) ILIKE agrees exactly with "lowercases are equal".
  // That is what says the fold is lower() and not upper() or Unicode case folding -- the oracle
  // answers FALSE for dotless-i against "I" and for final sigma against SIGMA (which upper()
  // would make true) and FALSE for sharp-s against "SS" (which case folding would make true),
  // while dotted capital I against "i" is TRUE. Measured, not assumed; the probe is re-run by
  // the generator and the two generated files must come back byte-identical afterwards.
  //
  // Landing it also corrected two things the ASCII version could not state: an ILIKE ESCAPE
  // character is folded with the pattern, because DuckDB lowercases the pattern before it
  // matches ('ab' ILIKE 'aA' ESCAPE 'A' is FALSE, not the raw-pattern trailing-escape error), and
  // an ESCAPE string must be one BYTE for both LIKE and ILIKE, so a one-code-point multi-byte
  // character such as SIGMA is refused instead of being accepted as "one character".
  //
  // THE MERGE KEEPS BOTH FEATURES. The ASCII-only fold and its `has_non_ascii` ILIKE refusal are
  // gone from pattern_match.mbt -- case-agent's measured Unicode fold replaces them -- while the
  // STATS over non-ASCII refusal that also used `has_non_ascii` keeps the predicate, moved next
  // to its one remaining caller in variant_stats.mbt. Neither feature's refusal was dropped and
  // no test was deleted: case-agent's previously-refused ILIKE cases now assert the folded
  // answer, and the STATS-over-a-non-ASCII-string refusal is still asserted where it was.
  //
  // The move to 2404/2587 (pass 2396 -> 2404, mismatch 0, unsupported 191 -> 183, skip 994
  // unchanged) is `rowid` on a base table. The identity is assigned at INSERT from a per-table
  // monotone counter and stored WITH the row, so it is the row's identity and not its scan
  // position: a DELETE leaves the survivors' numbers alone, an UPDATE rewrites values and keeps
  // them, and an INSERT never hands out a number a deleted row had. All 8 previously refused
  // steps pass, in the 5 files the refusal named (coalesce_rowid +2, test_is_null +2,
  // test_concat_ws +1, test_least_greatest +1, test_scalar_executor +2); no step was skipped or
  // deleted. Judging `test_scalar_executor`'s `replace(s,'a','x') FROM ... ORDER BY rowid`
  // exposed a real wrong answer that the refusal had been hiding: `replace` replaced only the
  // FIRST occurrence (`'aardvark'` -> `'xardvark'`; oracle 2.0.1 answers `'xxrdvxrk'`). That
  // is fixed in `scalar_fn.mbt` and pinned by `exec_wbtest.mbt`, whose old expectation of
  // `bXana` was itself the bug. No file's pin loosened: every changed row moved an UNSUPPORTED
  // step into PASS.
  // THE EXPECTATIONS BELOW ARE GENERATED, AND STILL EXACT. They live as one row per ingested
  // file in `tests/sqllogictest/slt_expectations.json`, rendered into the test-only
  // `slt_expectations_wbtest.mbt` by `node scripts/slt_expectations.mjs`. They used to be
  // four snapshot literals here, so every feature branch rewrote these same lines and every
  // parallel merge conflicted on them; a per-file pin lets two branches that move different
  // files merge without touching this test at all.
  //
  // Strictness is unchanged: each file's four counters are compared EXACTLY, the corpus total
  // is compared exactly, the pin must cover every ingested file and no other, and mismatch is
  // asserted to be 0 independently of the pin. A regression cannot be silently pinned: the
  // recorder refuses a nonzero mismatch, a pass that became UNSUPPORTED (a refusal scored as a
  // pass, which only a named `--allow-pass-drop` with evidence in the commit may record), and a
  // pass absorbed by any skip reason except the corpus's own `require` gate, which it names.
  // `moon test --update` cannot rewrite these values because they are not snapshot literals.
  // THE MOVE TO 2437/2587 (pass 2437, mismatch 0, unsupported 150, skip 994) IS THE TEMPORAL
  // TYPE FAMILY, measured on 9b7246b whose guard was pass 2396, mismatch 0, unsupported 191.
  // 41 steps left UNSUPPORTED for PASS, taken from the diffed refusal list rather than
  // estimated:
  //  - 16 in list_where.test and 16 in list_unique.test: the eight temporal cast targets
  //    (DATE, TIME, TIMESTAMP, TIMESTAMP_S, TIMESTAMP_MS, TIMESTAMP_NS, TIMETZ, TIMESTAMPTZ)
  //    and their NULL forms. DATE and TIMESTAMP were refused as `temporal cast`; the other six
  //    as `type: ...`. Each file keeps two unrelated refusals (ENUM, BLOB/FLOAT), which is why
  //    the bucket does not fall to zero.
  //  - 3 in common_operator_coverage.test: the TRY_CAST probes for TIMESTAMP_S, TIMESTAMP_MS
  //    and TIMESTAMPTZ_NS, where malformed or out-of-range text must answer NULL and nothing
  //    else.
  //  - 4 in test_least_greatest.test: DATE/TIMESTAMP 'infinity' and '-infinity' literals,
  //    stored as each type's extreme sentinel and ordered by the stored value, so LEAST is
  //    -infinity and GREATEST is infinity exactly as DuckDB answers.
  //  - 1 in test_format.test and 1 in test_printf.test: `TIME '12:01:00'` as a typed literal.
  // The types are unit-exact: TIMESTAMP_S stores whole seconds, TIMESTAMP_MS milliseconds and
  // TIMESTAMP_NS nanoseconds. Casting from text rounds half away from zero at second and
  // millisecond resolution but TRUNCATES below nanosecond resolution, both measured against
  // libduckdb 2.0.1. The session time zone is FIXED TO UTC, stated in temporal.mbt: the wasm
  // targets have no zone database and the corpus's own zone-aware expectations are recorded
  // with +00. `SET TimeZone` is refused by name rather than accepted and ignored. Nothing
  // moved from PASS to UNSUPPORTED or to SKIP: skip stayed 994 and mismatch stayed 0.

  // THE MOVE TO 2527/2611 (pass 2527, mismatch 0, unsupported 84, skip 970, total 3581) IS THE
  // VARIANT VALUE, on a base measured at e9f1963 (pass 2522, mismatch 0, unsupported 89, skip
  // 970). ONLY ONE FILE MOVES, and it moves by exactly the five steps that are VARIANT values
  // rather than VARIANT statistics: variant_cast_stats.test 5/0/14 -> 10/0/9.
  //  - The five are `m::VARIANT = 50::BIGINT::VARIANT`, the 5000 and >90 forms beside it, and
  //    the two `(o::VARIANT).a::BIGINT` comparisons. They need a cast in (BIGINT and STRUCT
  //    encode to a variant), a field read, a typed comparison over two variants, and a cast
  //    back out; the engine had the type, the display and the field read, and the value rules
  //    landed in variant_value.mbt, pinned against the 2.0.1 oracle by variant_value_wbtest.mbt.
  //    The comparison is DuckDB's own variant order -- a TYPE RANK first (BOOLEAN < NUMBER <
  //    REAL < VARCHAR < ... < ARRAY < OBJECT < a nested NULL) and the value second -- so the
  //    engine answers the corpus's BIGINT = BIGINT case without inventing a numeric coercion
  //    that would also make `1::VARIANT = 1::DOUBLE::VARIANT` true (the oracle answers false).
  //  - The nine that stay UNSUPPORTED are the STATS over a `::VARIANT` cast: eight of them ask
  //    for a variant's SHREDDING statistics (shredding_state, fully_shredded.stats.min, ...) and
  //    one is `stats(MAP {'k': n}::VARIANT)`, which is refused earlier by the MAP type. Those
  //    eight used to be the parser's `type: VARIANT` refusal and are now refused where the
  //    real gap is: seven as `scalar function: STATS over a non-constant expression` and one --
  //    `stats((l::VARIANT)[1])` -- as `scalar function: list index over VARIANT`, because the
  //    index has DuckDB's variant-specific errors (0 is a binder error, a negative index an
  //    invalid-input error) rather than the plain LIST rule. The bucket census moves with them:
  //    `type: VARIANT` 13 -> 0, `STATS over a non-constant` 6 -> 13, and a new one-case
  //    `list index over VARIANT`. (That one-case bucket no longer exists: a later round
  //    implemented `variant[index]` with the measured variant_extract(VARIANT, UINTEGER) rule,
  //    so `stats((l::VARIANT)[1])` now refuses as `STATS over a non-constant` and the census
  //    moves one case there with no net change in the unsupported total.)
  //  - NO PASS BECAME UNSUPPORTED OR SKIP: unsupported fell by exactly the five new passes, and
  //    skip (970) and mismatch (0) did not move. The recorder accepted the per-file row without
  //    an --allow-pass-drop.
  //  - The STATS-over-a-non-constant refusal is unchanged and is a decision, not an oversight:
  //    DuckDB answers it from scan ZONEMAPs after filter propagation. Measured on 2.0.1 this
  //    round: `stats(i) FROM ai WHERE i > 5` reports min 5 (the filter narrowed the zonemap),
  //    and `stats(l[1])` over a LIST column reports the LIST's CHILD bounds 3..4 with
  //    has_null true even when every element is 3 -- so answering them by scanning the rows
  //    would be a wrong answer that looks right. Implementing the propagator is a separate
  //    increment; the engine has no statistics of any kind to propagate.
  // THE MOVE TO 2598/2636 (pass 2598, mismatch 0, unsupported 38, skip 945, total 3581) IS
  // FOUR SMALL CONSTRUCTS AND ONE WIDENING, on a base measured at ebe50ef (pass 2592,
  // mismatch 0, unsupported 43, skip 946). Every rule below was measured on libduckdb 2.0.1
  // before it was implemented, and the recorder accepted the pin without an --allow-pass-drop:
  //
  //  - test_arithmetic_sqllogic.test 13/0/1/0 -> 14/0/0/0 and test_scalar_projection.test
  //    10/0/1/4 -> 11/0/0/4 are `CASE with a base expression`. The simple form is DuckDB's own
  //    rewrite to an equality per arm -- its logical plan prints `CASE WHEN ((2 = 1.5)) THEN
  //    ...` -- so the parser builds `CASE WHEN base = value` and the arm comparison uses the
  //    ordinary `=` binding and three-valued logic. `CASE NULL WHEN NULL` therefore matches no
  //    arm, `CASE 1 END` is a parse error, and the second file's -2 needs the real ELSE arm.
  //    The first file's statement also writes `AVG(ALL 97)`: `ALL` is DuckDB's explicit
  //    no-DISTINCT marker, accepted in every aggregate argument list, while `COUNT(ALL)` stays
  //    a parse error ("ALL requires at least one argument") and is not read as COUNT(*).
  //  - approx_top_k.test 15/0/2/12 -> 16/0/1/12 is the non-constant `k` of
  //    `approx_top_k(x, k) OVER (...)`. The corpus step is a `statement error`, and DuckDB
  //    answers it with a Binder error because it binds the aggregate's arguments -- including
  //    "k must be constant" -- before it plans the window. The parser now applies the same
  //    check to the same shapes `approx_top_k_literal` accepts, before the window-shape
  //    refusal, so the step passes as the rejection it expects; a CONSTANT k still reaches the
  //    named `a two-argument aggregate as a window function` refusal, which is the honest gap.
  //  - test_order_by.test 27/0/1/3 -> 29/0/0/2 is `SET order_by_non_integer_literal`. It is a
  //    real session setting, so it is carried in both states instead of being accepted as a
  //    no-op: by default a non-integer literal ORDER BY key is the Binder rejection the
  //    corpus's `statement error` step names ("ORDER BY non-integer literal has no effect.",
  //    also for 1.5, true and NULL -- a string literal is NOT looked up as a column), and with
  //    the setting on the same key is a constant with no effect, so the remaining keys decide
  //    the order. The plan and reference routes share one helper, RESET restores the default,
  //    and the value forms (true, 1, 'true') are the ones 2.0.1 accepts. The one step that was
  //    skipped behind the SET's failure is now judged and passes, so judged moves 2635 -> 2636.
  //  - test_setops.test 17/0/2/0 -> 18/0/1/0 is VARCHAR absorbing a SCALAR branch in a set
  //    operation: `typeof(x)` is VARCHAR for `SELECT 1 AS x UNION ALL SELECT 'asdf'` and the
  //    rows are '1' and 'asdf', with the same rule for DOUBLE, BOOLEAN and DATE and for
  //    INTERSECT/EXCEPT. A NESTED branch is not absorbed -- `SELECT [1] UNION ALL SELECT 'a'`
  //    is an INTEGER[] result on 2.0.1 whose VARCHAR branch then fails to cast -- so that pair
  //    stays refused by name.
  //  - CASE INTEGER branch widening is IMPLEMENTED and unlocks NOTHING, which is why the
  //    approx_top_k bucket did not fall to zero: `CASE WHEN ... THEN 0 ELSE i // 100000 END`
  //    now promotes INTEGER with BIGINT to BIGINT (2.0.1's typeof for the pair), and the
  //    corpus step then reaches the deliberate `range() materialisation` bound instead, because
  //    its GROUP BY needs all 1,600,000 rows of range(). The widening is exact -- only integer
  //    pairs, only into an integer promotion, so no value changes -- and it is kept because
  //    `CASE WHEN c THEN 0 ELSE <bigint>` is an ordinary SQL idiom that used to be refused;
  //    DECIMAL and floating pairs still refuse by name (they would turn the 1 into 1.0).
  //  - CREATE TYPE (ENUM) was NOT implemented at this point and its two refusals stood
  //    unchanged (the ENUM round below implements it). A faithful
  //    ENUM needs a label-ordered value rule, and this engine compares type-erased scalars:
  //    storing the label as VARCHAR would make `ORDER BY e` sort lexically where DuckDB sorts
  //    by declaration index ('sad' < 'ok' < 'happy'), which is a plausible wrong answer rather
  //    than a refusal. Its two corpus steps stay UNSUPPORTED by name.
  // NO PASS BECAME UNSUPPORTED OR SKIP: unsupported fell by exactly the six new passes and
  // one step that left `state diverged`, so skip 946 -> 945; mismatch stayed 0 on all four
  // targets.
  // THE MOVE TO 7814/8287 (pass 7814, mismatch 0, unsupported 473, skip 2575, total 10862) IS
  // CREATE VIEW / CREATE TEMP TABLE, on the base measured at abf5983 (pass 7752, mismatch 0,
  // unsupported 469, skip 2641, judged 8221). 66 skipped steps became judged: 62 passing and 4
  // refused, and the four `parse: expected TABLE` refusals that hid them are gone.
  //
  // The blocker was structural: CREATE VIEW reached `parse_create_table`, which reported
  // `expected TABLE` at the word VIEW, so once that setup refused the harness marked the rest of
  // the file `state diverged` and every later step in it was SKIP. The four files and what they
  // now measure:
  //  - list_distinct.test 8/0/1/48 -> 53/0/4/0: five `CREATE VIEW ... AS SELECT * FROM
  //    (VALUES ...) tbl(l, r)` setups and the DISTINCT-FROM queries over them. The four
  //    remaining refusals are a real, separately named gap ("IS DISTINCT FROM between different
  //    types": `[] IS DISTINCT FROM [1, 2]`), not parse noise.
  //  - null_constant_return_type.test 24/0/3/16 -> 36/0/4/3: the view setup at the end hid 13
  //    judged steps. 12 pass; the 13th is `duckdb_columns()` and stays refused BY NAME (its row
  //    set carries database_oid/schema_oid/table_oid and per-type storage metadata this
  //    engine's catalog does not have -- the same reason duckdb_sequences() is refused). The 3
  //    remaining SKIPs are the file's own `----`/`Cannot` directives, unchanged.
  //  - limit_percent_view.test 2/0/1/3 -> 4/0/2/0: both CREATE VIEWs pass (the percentage LIMIT
  //    inside a view is the same clause the engine already evaluates); the two queries are
  //    `FROM test_view`, and the FROM-first query form was a separate named refusal at this
  //    point (the statement-forms round below implements it).
  //  - order_by_negative_zero.test 5/0/1/3 -> 8/0/0/1: `CREATE TEMP TABLE` (the TEMP modifier
  //    alone) plus the INSERT and the MATERIALIZED-CTE query that followed it.
  //
  // The semantics are the oracle's, measured through @duckdb/node-api 2.0.1 rather than
  // assumed: CREATE binds the body (a missing table is a Catalog error, a missing column a
  // Binder error) while every reference re-binds it (dropping the base makes the view fail, and
  // re-creating it with an extra column makes that column appear in `SELECT *`); OR REPLACE
  // switches the definition and a plain CREATE of an existing view is a Catalog error; replacing
  // across object kinds (table <-> view) is a Catalog error that leaves the old object; the
  // column alias list renames a PREFIX of the output and refuses more names than columns; DROP
  // TABLE on a view (and the reverse) is a kind-mismatch Catalog error even with IF EXISTS; and
  // a TEMP object shadows the persistent one of the same name, with DROP removing the shadow
  // first. src/engine/view_wbtest.mbt pins every one of those rules.
  //
  // Two wrong answers the unlocks EXPOSED were fixed rather than recorded, so mismatch stayed 0:
  //  - `||` borrowed the other operand's type from an UNTYPED NULL: typeof(NULL || 'z') and
  //    typeof([1] || NULL) answered VARCHAR / INTEGER[] where 2.0.1 answers NULL (the NULL
  //    type), and typeof('z'::BLOB || NULL) answered BLOB. The untyped-NULL rule now comes
  //    before every other arm; a TYPED null still keeps the other side's type.
  //  - the comparator rendered a VARCHAR value whose text is NULL as `NULL`, which is also how
  //    a SQL NULL is written, so DuckDB's `"NULL"` spelling for the string was a guaranteed
  //    mismatch. The result writer now quotes it, exactly as DuckDB's expected files do.
  //
  // `CREATE TABLE ... AS SELECT` already existed; it now also accepts TEMP, and its conflicts
  // are checked per schema layer. Column types still come from the query (measured: 1.5 is
  // DECIMAL(2,1), 'x' VARCHAR, NULL the NULL type), and an OR REPLACE table over a view is the
  // same Catalog kind mismatch as the reverse.
  //
  // NO PASS BECAME UNSUPPORTED OR SKIP: all 66 steps that moved came out of `state diverged`
  // skips, skip fell 2641 -> 2575, and the recorder accepted the pin without an
  // --allow-pass-drop. `parse: expected TABLE` no longer appears in the corpus at all (0
  // refusals); the other CREATE/DROP forms are refused by name, e.g. DROP INDEX/SCHEMA/MACRO.
  //
  // THE MOVE TO 7887/8349 (pass 7887, mismatch 0, unsupported 462, skip 2513, total 10862) IS
  // THE STATEMENT-FORMS + ENUM ROUND. It landed in four separately measured pieces:
  //  - UPDATE and DELETE statements, with the atomicity and identity rules the oracle has. A
  //    statement stages every new row and casts it BEFORE it writes anything, so a failed row
  //    leaves the table unchanged; DELETE keeps each survivor's stored rowid and never reuses a
  //    removed one; UPDATE evaluates every right-hand side against the OLD row (`SET a = b, b =
  //    a` swaps). Both return DuckDB's one-row BIGINT `Count` result. UPDATE ... FROM pairs the
  //    target with each source row; when several matches disagree on the assigned value the
  //    statement is refused by name instead of inventing a choice.
  //    expression_tree_depth 25/0/4/47 -> 27/0/2/47 (both statements pass; EXPLAIN/COPY remain),
  //    test_insert 4/0/1/3 -> 6/0/1/1, test_interval_ops 3/0/1/4 -> 8/0/0/0, test_row_id
  //    10/0/2/4 -> 14/0/0/2 (the hidden rowid is not assignable; a real `rowid` column is),
  //    list_update_with_many_matches 3/0/1/1 -> 5/0/0/0, list_test_many_deletes 2/0/1/6 ->
  //    9/0/0/0, list_select_empty_child keeps its refusal but it is now the real missing scalar
  //    function (`list_select`), not the statement form. test_decimal_ops 48/0/1/6 ->
  //    49/0/0/6 exposed the DECIMAL cast-rounding gap that the DELETE's predicate needs: a
  //    narrower scale now rounds half AWAY FROM ZERO and then range-checks (handoff
  //    43-decimal-cast-rounding now passes through the engine).
  //  - FROM-first queries (`FROM t`, `FROM t SELECT x WHERE p`). The first FROM is the select's
  //    own source and the ordinary clause order stays (a WHERE before SELECT is the parser error
  //    the oracle reports). limit_percent_view 4/0/2/0 -> 6/0/0/0, flatten 26/0/3/8 -> 27/0/2/8,
  //    test_hugeint_conversion keeps its refusal but it is now the missing `query()` table
  //    function rather than the statement form.
  //  - IS DISTINCT FROM over the LIST family: `[] IS [NOT] DISTINCT FROM [1, 2]` and the CASE
  //    whose arm type differs from the literal's are values now (the empty list's element type
  //    is NULL and compares with any element type). A LIST beside a NON-list stays the oracle's
  //    own rejection, and every other cross-type pair keeps the NAMED refusal, because DuckDB
  //    would coerce it (INTEGER beside a numeric string, DATE beside TIMESTAMP) and answering
  //    a rejection there would be a hidden pass. test_comparison_function_call_types 5/0/5/11
  //    -> 7/0/3/11, list_distinct 53/0/4/0 -> 57/0/0/0.
  //  - CREATE TYPE ... AS ENUM, with the label INDEX as the value: the type carries the label
  //    list, the value carries (labels, index), comparison and ORDER BY use the index ('sad' <
  //    'ok' < 'happy', never lexical), rendering uses the label, a VARCHAR converts by exact
  //    label lookup, an enum converts to VARCHAR as its label and to other types through that
  //    text, and a cast between two DIFFERENT enum types is the oracle's refusal. The inline
  //    spelling ENUM('a','b') is the same type. A NON-ENUM CREATE TYPE (DuckDB's alias/DISTINCT
  //    type) is still refused by name. cast_error_logical_types 2/0/1/15 -> 8/0/0/10, list_unique
  //    59/0/1/13 -> 65/0/0/8, list_where 55/0/1/15 -> 62/0/3/6 and list_zip 71/0/2/22 ->
  //    85/0/2/8 (their remaining refusals are ARRAY-argument list functions and one list literal,
  //    not the type), hash_func 7/0/5/21 -> 11/0/12/10 (the HASH calls over enum columns are now
  //    judged and refused by the existing `hash` name), type_constructors keeps its
  //    non-ENUM refusal. list_unique also accepts an ARRAY argument, which DuckDB casts to LIST
  //    implicitly -- that step had been skipped behind the CREATE TYPE divergence and would
  //    have been a mismatch without the rule.
  // NO PASS BECAME UNSUPPORTED OR SKIP: every per-file PASS count rose or held, the recorder
  // accepted the pin with no --allow-pass-drop, and mismatch is 0 on all four targets.
  // HASH IS REPRODUCED FROM THE 2.0.1 SOURCE, MOVING 11 JUDGED STEPS FROM UNSUPPORTED TO PASS.
  // The algorithm is not inferred: HashBytes, the per-type Hash<> specializations, NULL_HASH,
  // CombineHashScalar and the LIST/STRUCT folds are copied from duckdb/duckdb v2.0.1
  // (src/common/types/hash.cpp and src/common/vector_operations/vector_hash.cpp) into engine
  // hash_value.mbt, and every corpus value is reproduced exactly. hash_func.test was
  // 11/0/12/10; it is 22/0/1/10. Its one remaining unsupported step is
  // approx_count_distinct((range, range)), a parser refusal, not HASH. hash_comparison_keys
  // keeps 2/0/9/29: its eight HASH refusals are all over VARIANT and the ninth is the nested
  // CTAS whose TUPLE cast is the blocker. VARIANT was refused BY NAME because 2.0.1 pushes
  // variant_comparator into HASH, and this engine's variant representation cannot tell a BIT
  // payload from a VARCHAR one (their comparator ranks are 13 and 4), so an exact value cannot
  // be produced for every variant. BIGNUM and a COLLATE argument are likewise refused by name.
  // pass 7887 -> 7898, unsupported 462 -> 451, judged 8349 and skip 2513 unchanged, mismatch 0.
  // VARIANT HASHING IS REPRODUCED FROM 2.0.1, MOVING ALL 8 hash_comparison_keys VARIANT STEPS
  // FROM UNSUPPORTED TO PASS. 2.0.1 pushes variant_comparator into HASH, so the value is
  // HashBytes of the comparator's byte-comparable encoding; 2.0.1 exposes that encoding as the
  // scalar function variant_comparator, so the bytes were read off the oracle instead of
  // inferred. variant_comparator.mbt now reproduces the encoding for every variant rank this
  // engine can produce (TIME WITH TIME ZONE stays refused by name), and
  // variant_comparator_wbtest.mbt pins the oracle's own hash values byte for byte (the previous
  // refusal's reason -- "an exact value cannot be produced" -- no longer holds; what was missing
  // was the encoding, not the ability to represent a variant). hash_comparison_keys 2/0/9/29 ->
  // 10/0/1/29: its last unsupported step is the nested CTAS whose TUPLE cast is the blocker, and
  // the 28 skips stay behind that CTAS. hash_func 22/0/1/10 is unchanged (its refusal is not
  // HASH). pass 7997 -> 8005, unsupported 405 -> 397, judged 8402 and skip 2460 unchanged,
  // mismatch 0 on js.
  // THE COMPARATOR NOW USES DUCKDB'S OWN NUMERIC RULE, AND THE FAMILIES IT WAS BLOCKING ARE
  // IMPLEMENTED. The harness compared a numeric cell exactly when its text differed; DuckDB's
  // runner casts both sides to the column type and calls Value::ValuesAreEqual, whose FLOAT/
  // DOUBLE arm is ApproxEqual: two NaNs are equal, other non-finite pairs need plain equality,
  // and finite pairs use |expected - actual| <= |actual| * 0.01 + 1e-8 (test/sqlite/
  // result_helper.cpp, src/common/types/value.cpp, src/common/types.cpp). The corpus's
  // six-decimal cells are that engine's rounded text, so without the rule a CORRECT
  // statistics/jaro/list-distance answer was a mismatch; that measurement is why those
  // families used to be refused by name. `rowsort` also had to sort by DuckDB's byte order:
  // String::compare is MoonBit's SHORTLEX order, which put "NULL" before "20.000000" and could
  // pair a NULL row with a value row.
  // Implemented: the statistics aggregates (var_pop/var_samp/variance/sem, the regr family,
  // corr, kurtosis/kurtosis_pop/skewness -- their Terriberry and Welford accumulators are in
  // aggregate_statistics.mbt), jaro_similarity/jaro_winkler_similarity over CHARACTERS with
  // rapidfuzz's window, prefix boost and cutoff transformation (jaro.mbt), and
  // list_distance/list_cosine_similarity/list_cosine_distance plus the <-> and <=> operators
  // (array_kernels.hpp's scaled cosine fallback and clamp, and the measured LIST overload
  // choice). Per file: test_regression 16/0/54/17 -> 70/0/0/17, test_jaro_winkler 1/0/41/1 ->
  // 40/0/0/3, test_kurtosis 7/0/15/6 -> 22/0/0/6, test_skewness 7/0/13/6 -> 19/0/1/6 (its
  // remaining refusal is the comma-FROM row bound, not skewness), test_corr 3/0/8/2 ->
  // 11/0/0/2, test_sem 3/0/6/2 -> 9/0/0/2, test_stddev 20/0/15/0 -> 34/0/1/0 (SUMMARIZE stays
  // refused), list_cosine_similarity 4/0/14/12 -> 18/0/0/12, list_distance 4/0/18/13 ->
  // 23/0/0/12.
  // ONE MEASUREMENT CORRECTION CAME WITH IT: a LABELLED query (`query T nosort q0`) is
  // hash-compared by DuckDB's runner and this harness implements neither labels nor hashes, so
  // scripts/generate_slt_corpus.py now records those steps as SKIP (`query label`) instead of
  // judging them against an empty expectation. That moved test_jaro_winkler's two labelled
  // steps and test_count_all_types' twelve from unjudgeable comparisons to skips
  // (test_count_all_types 4/0/12/0 -> 4/0/0/12); no PASS moved, and the one test_vector_types
  // case that a reader can judge (test_bignum_subtract) still counts as unsupported.
  // pass 8322 -> 8503, unsupported 355 -> 161, judged 8677 -> 8664, skip 2185 -> 2198,
  // mismatch 0 on all four targets.

  // TRUNC OVER FLOAT/DOUBLE AND THE FOREACH EXPANSION. `trunc` refused the floating overloads
  // because the corpus's specials are written NAN/infinity while the oracle renders nan/inf;
  // with the ApproxEqual rule above that is judgeable, so the FLOAT/DOUBLE forms now follow
  // numeric.cpp's TruncOperatorPrecision (the non-finite intermediate returns the INPUT, which
  // is what keeps NaN and infinity unchanged). The corpus generator also split a foreach value
  // list on commas, so `foreach datatype DOUBLE FLOAT DECIMAL(10,6)` was 'malformed foreach'
  // and every body step was a skip; a comma separates MULTIPLE loop variables, never values of
  // one variable, and the expansion now matches DuckDB's runner. The newly judged bodies are
  // where most of this move is: pass 8503 -> 8743, unsupported 161 -> 181, judged 8664 ->
  // 8924, skip 2198 -> 2237, mismatch 0 on all four targets. Per file: test_trunc 27/0/2/8 ->
  // 47/0/0/0, test_trunc_precision 27/6/8 -> 51/0/0/0, list_unique 65/0/0/8 -> 77/0/0/4,
  // list_where 65/0/0/6 -> 77/0/0/2, list_zip 86/0/1/8 -> 98/0/1/4, test_any_value 21/0/0/14
  // -> 37/0/0/8, test_conjunction_nulls 7/0/0/4 -> 21/0/0/0, test_division_by_zero
  // 43/0/0/44 -> 139/0/16/136, test_qualified_type_cast 14/0/0/7 -> 32/0/0/4, unnest_types
  // 14/0/0/12 -> 30/0/0/6. The constant-input loops in test_kurtosis/test_skewness are now
  // judged and refuse on the comma-FROM row bound (1000 x 1001 rows > the engine's 1,000,000
  // materialisation guard), not on the aggregate: 22/0/6/3 and 19/0/7/3.

  // THREE NUMERIC/TEMPORAL GAPS CLOSED. `//` is defined for every numeric pair: with a
  // non-integer operand its VALUE is ordinary division and its type follows `/`'s measured
  // rule (DOUBLE if a DOUBLE is involved, else FLOAT for a FLOAT, else DOUBLE for a DECIMAL),
  // while a zero divisor still raises "Division by zero" for every type -- unlike `/`, which
  // answers infinity. test_division_by_zero 139/0/16/136 -> 155/0/0/136. `ceil`/`floor` over
  // HUGEINT/UHUGEINT/BIGNUM convert to DOUBLE exactly as the oracle does, so
  // test_hugeint_functions 5/0/2/0 -> 7/0/0/0; the corpus cells look like exact integers but
  // are the DOUBLE rounding, which ApproxEqual accepts. TIMESTAMP -> DATE is the floor day of
  // the UTC instant (a pre-epoch 23:00 belongs to the previous date), which unblocks the DATE
  // column insert (histogram_table_function 17/0/5/6 -> 19/0/4/5) and AVG(ts::DATE) (test_avg
  // 30/0/2/3 -> 31/0/1/3). pass 8743 -> 8764, unsupported 181 -> 161, judged 8924 -> 8925,
  // skip 2237 -> 2236, mismatch 0 on all four targets.

  // INERT SETTINGS, CHECKPOINT, NEXTAFTER AND THREE CORRECTNESS FIXES. The serializer and
  // aggregate-export self-checks and VARIANT shredding select a verification pass or a storage
  // layout, so they are accepted as documented no-ops like threads; CHECKPOINT is a statement
  // now (there is no WAL to flush); nextafter's two-integer pair converts to DOUBLE, which the
  // corpus's integer-looking cells match through ApproxEqual. Three real defects surfaced with
  // the newly judged steps: `hash(INTERVAL)` must use DuckDB's Normalize (no Borrow saturation),
  // or the extreme field pairs hash together; the `count(*) WHERE ...` fast path evaluated its
  // predicate without the conjunction short-circuit the reference path uses (a physical/reference
  // disagreement the corpus pinned); and CREATE TABLE AS over a collated expression is refused by
  // name, because the catalog cannot store the column collation that later DISTINCT/HASH use.
  // pass 8764 -> 8782, unsupported 161, judged 8925 -> 8943, skip 2236 -> 2218, mismatch 0.

  // LOOP TOKEN COLLECTIONS AND LIST_CONCAT'S COMMON ELEMENT TYPE. The generator transcribed
  // DuckDB's ForEachTokenReplace collections (<integral>, <numeric>, <alltypes>,
  // <all_types_columns>, <compression>) and its `!value` removal, so the eight loops the files
  // write as `foreach type <integral>` expand to their real iteration counts (the largest is
  // list_concat's 10x10 type pairs). Judging them exposed list_concat's element-type rule: the
  // engine refused every mixed INTEGER pair, while DuckDB's MaxLogicalType widens
  // same-signedness pairs and CombineNumericTypes picks by pair (measured: tinyint beside
  // usmallint is INTEGER, tinyint beside uinteger BIGINT, bigint beside uhugeint HUGEINT, and
  // hugeint beside uhugeint DOUBLE). list_concat implements that rule and coerces elements that
  // cross the Int64/HUGEINT/DOUBLE storage. pass 8782 -> 9268, judged 8943 -> 9429,
  // unsupported 161, skip 2218 -> 2162, mismatch 0 on all four targets.

  // STATS OVER THE INPUT RELATION. STATS(expr) was answered only for a constant argument; the
  // corpus's non-constant cases are the planner's statistics of a column, of a one-element list
  // of one, of list_extract over a list column, and of arithmetic with a constant. DuckDB
  // replaces STATS at bind time with the statistics of the WHOLE input (which is why the corpus
  // wraps the projection in LIMIT 1 and still reads min 3 / max 4), so the value is computed from
  // the relation the projection reads and repeated per row. That also means the LIMIT pushdown
  // and the budget-narrowed execution must stop at a projection containing STATS, exactly like a
  // sequence-advancing item. With the optimizer disabled DuckDB answers NULL, so
  // enable_optimizer/disable_optimizer are now a carried setting rather than a no-op. Measured
  // rules: a pre-epoch... (none here); list_extract always propagates has_null (min 3 / max 4 /
  // has_null true over [3, 4]); a constant expression uses the same stats_of_constant rule.
  // pass 9268 -> 9282, unsupported 161 -> 147, judged 9429, skip 2162, mismatch 0.

  // CROSS JOIN BOUND. The corpus's constant-input kurtosis/skewness loops build 1000 x 1001 rows
  // above the 1,000,000-row comma-FROM bound; the product is two typed INT64 columns, and the
  // measured cost of raising the bound to 1,100,000 is +100% js wall time on the conformance run
  // (9s -> 18s, ~556MB peak) while wasm-gc stays at 8.4s / ~524MB. A product above the new bound
  // is still refused by name. pass 9282 -> 9295, unsupported 147 -> 134, judged 9429, skip 2162,
  // mismatch 0.

  // CATALOG VIEWS, THE DECIMAL LIST ROUNDING AND THE AVERAGE STATE OVER TIMESTAMP/TIMETZ.
  // duckdb_columns() and duckdb_sequences() are implemented: the column rows carry DuckDB's
  // declared type, LogicalTypeId, numeric precision/radix/scale and nullability (measured per
  // type), and a view's columns are described through plan_output_types; a catalog containing a
  // generated column is still refused because DuckDB's generation_expression text is not kept.
  // The sequence rows carry the declared start, the LAST VALUE (NULL until nextval) and the
  // ToSQL text, whose START is the NEXT value (measured). A list literal's decimal scale
  // reduction now rounds through the decimal CAST instead of refusing (the cast already
  // implements half-away-from-zero), so the corpus's DECIMAL(38,3) list is answered.
  // EXPORT_STATE over avg(TIMESTAMP|TIMETZ) exports the count plus the microsecond total, and
  // finalize truncates the quotient toward zero. pass 9295 -> 9302, unsupported 134 -> 127,
  // judged 9429, skip 2162, mismatch 0.

  // MODE TIES, DISTINCT-AGGREGATE ORDER BY AND VALUE BINS. A mode tie now answers the first
  // value to reach the maximum count in the group's row order (the aggregate ORDER BY when one
  // is written): measured, `mode(v ORDER BY ord ASC NULLS LAST)` over ('a',NULL),('a',4),
  // ('b',3),('b',5) is 'b', and the corpus states an unordered tie may return either candidate.
  // DuckDB's DISTINCT rule -- 'In a DISTINCT aggregate, ORDER BY expressions must appear in the
  // argument list' -- is implemented for every aggregate, so mode(DISTINCT v ORDER BY v DESC)
  // answers 'b' and list(DISTINCT cause ORDER BY date) raises the Binder error. histogram_values
  // without an explicit technique keeps the VALUES as bins for the types equi-width cannot bin
  // (BOOLEAN and LIST now; VARCHAR already did), with the bin label being the value itself.
  // pass 9302 -> 9314, unsupported 127 -> 115, judged 9429, skip 2162, mismatch 0.

  // VARIANT SHREDDING STATISTICS. `STATS(x::VARIANT)` now models the planner's shredding: the
  // cast publishes SHREDDED with one typed bucket (BIGINT for every integer width, VARCHAR with
  // its pinned string statistics, one bucket per STRUCT field, the element bucket for a LIST),
  // and a MAP cast is INCONSISTENT. A variant field extract reads that field's bucket back, a
  // variant element extract propagates has_null at the top level, and a TRY_CAST publishes
  // has_null true at the top level while keeping the bucket's own flags (all measured on 2.0.1).
  // pass 9314 -> 9323, unsupported 115 -> 106, judged 9429, skip 2162, mismatch 0.

  // MAP_FROM_ENTRIES, THE WIDE DECIMAL MODULO AND BARE DATE/TIMESTAMP IDENTIFIERS.
  // MAP_FROM_ENTRIES takes a list of two-field structs or TUPLEs positionally (LIST_ZIP's
  // unnamed tuples are TUPLE(VARIANT, VARIANT)[]), keeps MAP's key validation (a NULL key is
  // the Invalid Input error) and has no overload for any other struct arity. A DECIMAL modulo
  // whose exact result needs more than 38 digits now falls back to the DOUBLE evaluation
  // DuckDB uses (DECIMAL(38,0) % DECIMAL(35,35) is 0.0). A bare DATE or TIMESTAMP keyword
  // that is not followed by a quoted literal is an IDENTIFIER, so a "date" column reads and
  // the corpus's list(DISTINCT cause ORDER BY "date") raises the DISTINCT Binder error.
  // pass 9323 -> 9326, unsupported 106 -> 103, judged 9429, skip 2162, mismatch 0.

  // TEST_ALL_TYPES(). DuckDB's own fixture is implemented: 59 columns, three rows (each type's
  // minimum, its maximum and NULL), every cell measured on the pinned 2.0.1 oracle. The scalar
  // cells are produced through the VARCHAR cast (so the engine's pinned parsers produce the BC
  // dates, the infinity sentinels and the 8388607-digit-free BIGNUMs), the nested columns from
  // the components their display form shows, and the two new types carry them: GEOMETRY stores
  // the WKB bytes (rendered as escaped bytes, castable only within the type) and UNION carries
  // its active tag with the member value. The function's use_large_bignum := true form is
  // refused by name, because those values sit at DuckDB's 8388607-byte BIGNUM bound where +-1
  // must overflow. Alongside it: a BIGNUM compared with a VARCHAR casts the VARCHAR to BIGNUM
  // (measured: '1' = 1::BIGNUM is true), and list_intersect/array_intersect take the common
  // element type (measured: list_intersect([1, 0], [true, false]) is [1, 0]) by casting both
  // lists to the bound element type. pass 9326 -> 9409, unsupported 103 -> 63, judged 9472,
  // skip 2119, mismatch 0.

  // UNION, MIXED BOOLEAN LISTS AND INSERT OR REPLACE. UNION(tag TYPE, ...) is a type now, with
  // union_value(tag := value) building a single-member value, union_extract reading the active
  // member (an inactive member is NULL, a tag the type does not have is the measured Binder
  // error, and a NULL-constant union folds to an untyped NULL so typeof answers "NULL"), and
  // casts INTO a union selecting a member (the active tag when the target has it, else the first
  // member the source implicitly casts to) with DuckDB's two Conversion messages. A list literal
  // mixing BOOLEAN with an integer takes the integer type and casts the booleans ([true, false,
  // 1] is INTEGER[] [1, 0, 1]). INSERT OR REPLACE deletes the stored rows whose UNIQUE/PRIMARY
  // KEY values collide with the inserted rows before appending; the other OR actions stay
  // refused by name. pass 9409 -> 9420, unsupported 63 -> 56, judged 9476, skip 2115, mismatch 0.

  // ISFINITE. `isfinite(x)` is implemented with the rules measured on 2.0.1: FALSE for an
  // infinity and for a NaN, BOOLEAN for FLOAT/DOUBLE, every integer width, DECIMAL, DATE and the
  // timestamp family (whose unit's INT64 sentinel is the infinity), NULL for NULL, and DuckDB's
  // own Binder error for TIME/TIMETZ (no overload). The harness also gained the type-directed
  // rule that a VARCHAR text 'NULL' matches an expected bare NULL cell, because DuckDB's runner
  // casts the expected text to the result's type: test_avg_timestamp_infinity's `query IIII`
  // step expects a bare NULL from a CASE that returns the TEXT 'NULL'. pass 9420 -> 9421,
  // unsupported 56 -> 55, judged 9476, skip 2115, mismatch 0.

  // COLUMN DEFAULTS. A column DEFAULT is parsed into the column definition, bound against the
  // table's schema (DuckDB forbids column references: "DEFAULT expression cannot contain column
  // references"), cast to the column type, and stored with the table. An INSERT that does not
  // write a column stores its default (NULL when it has none), for INSERT ... SELECT, BY NAME
  // and INSERT ... (cols) VALUES alike; a literal-only default is evaluated once at CREATE so a
  // value the column type cannot hold is the Conversion error DuckDB reports there. This
  // unlocked insert_by_name.test's struct-default steps (measured rows: the corpus's own).
  // pass 9421 -> 9429, judged 9484, skip 2115 -> 2107, mismatch 0.

  // QUANTIFIED COMPARISONS over a LIST. `expr = ANY(list)` (SOME is the same word) and its
  // negation `expr <> ALL(list)` are rewritten at bind time into an internal call, because
  // `any(...)` is not a callable function. The rule is SQL's three-valued one, measured on
  // 2.0.1: TRUE on a match, NULL when there is no match but a NULL element, FALSE for an empty
  // list AND for a NULL list (so this is not list_contains, which answers FALSE for a NULL
  // element). The other operator/quantifier pairs are refused by name. This unlocked
  // unnest_table_function.test's `ax = any(b)` step. pass 9429 -> 9430, unsupported 55 -> 54,
  // judged 9484, skip 2107, mismatch 0.

  // LARGE BIGNUMS. DuckDB's BIGNUM is bounded at 8 388 607 data bytes and reports a past-bound
  // result as `Out of Range Error: Overflow/Underflow in Bignum Operation ... Current bignum has
  // 8388608 bytes.`; the exact +/- path and SUM now share one check (`bignum_bounded`).
  // `test_all_types(use_large_bignum := true)` constructs the bound's own magnitude (8 388 607
  // bytes of 0xFF, 2^67108856 - 1, a 20 201 779-digit value measured through the corpus's +-1
  // steps), so test_bignum_sum.test's underflow/overflow steps and the CTAS/INSERT steps after
  // them run. pass 9430 -> 9438, unsupported 54 -> 51, skip 2107 -> 2102, judged 9489,
  // mismatch 0.

  // QUANTILE AND CONSTANT PERCENTILES. `quantile(x, p)` is DuckDB's alias of `quantile_disc`
  // (measured: over 1..4 at 0.25 it answers 1 where quantile_cont answers 1.75), and the
  // two-argument call form now reads its percentile through the same constant-folding helpers the
  // ordered-set path uses instead of requiring a literal. That pins DuckDB's two failures: `The
  // "quantile" argument in function "quantile_disc" must not be NULL` (a NULL constant, which
  // lambda_constant_null.test's step asks for) and `... must be a constant expression` (a column).
  // A lambda argument counts as foldable inside a call, so `filter(NULL, (lambda ...))` folds to
  // NULL as DuckDB does. pass 9438 -> 9439, unsupported 51 -> 50, judged 9489, skip 2102,
  // mismatch 0.

  // LIST_SUM. `list_sum(list)` is the SUM aggregate over the list's elements, so its declared
  // type is SUM's type for the element type (measured on 2.0.1: INTEGER[]/BOOLEAN[] -> HUGEINT,
  // DECIMAL(w,s)[] -> DECIMAL(38,s), FLOAT[]/UHUGEINT[] -> DOUBLE, BIGNUM[] -> BIGNUM, the empty
  // list is NULL HUGEINT), and a type SUM has no overload for is DuckDB's Binder error `No
  // matching aggregate function` (VARCHAR[], INTERVAL[]). The evaluation builds a synthetic column
  // from the elements and calls the SUM aggregate itself, so the exact INTEGER/DECIMAL/BIGNUM
  // accumulation is one implementation. This unlocked test_lambda_with_struct_aliases.test's step.
  // pass 9439 -> 9440, unsupported 50 -> 49, judged 9489, skip 2102, mismatch 0.

  // GROUPING SETS. `GROUP BY CUBE/ROLLUP/GROUPING SETS` is rewritten by the parser into the
  // UNION ALL of one aggregate per grouping set (DuckDB's own answer): each branch projects the
  // items with `GROUPING(<key>)` replaced by that set's constant and a hidden per-key bit column,
  // a key the branch does not group by reads NULL, and the outer query over the union projects
  // the visible items back and orders by the bits. Refused by name: an expression key, a star
  // item, a nested GROUPING, an ORDER BY key that is not an output column or GROUPING(), and a
  // combination with a set operation. Both mode_rewrite.test's CUBE steps pass.
  // pass 9440 -> 9442, unsupported 49 -> 47, judged 9489, skip 2102, mismatch 0.

  // HASH UNDER A COLLATION. 2.0.1 pushes a COLLATE into HASH and hashes the NORMALISED text
  // (measured: hash('A' COLLATE NOCASE) = hash('a' COLLATE NOCASE) is true, so are the NOACCENT
  // and struct forms, while hash('A' COLLATE NOCASE) = hash('A') is false). The binder now
  // rewrites HASH's argument through the collation's normalisation chain -- reaching a STRUCT
  // and LIST literal's fields, and `||` through the collation `collation_name_of` propagates --
  // instead of refusing the call. The CTAS-with-a-collated-column form stays refused: this
  // engine's catalog stores a type without a collation.
  // pass 9442 -> 9443, unsupported 47 -> 46, judged 9489, skip 2102, mismatch 0.

  // CTAS WITH A COLLATED COLUMN. DuckDB stores the collation in the column's TYPE; this catalog
  // records the name beside the column (`Table::collations`, `CreateTableAs::collations~`) while
  // the column type stays VARCHAR, so the stored values are the original text. A query over a
  // table that carries one is refused BY NAME (comparisons/DISTINCT/HASH do not consult it yet).
  // HASH also refuses two DIFFERENT explicit collations among its arguments with DuckDB's Binder
  // error `Cannot combine types with different collation`. This unlocked hash_comparison_keys.test's
  // CTAS and the steps that follow it: pass 9443 -> 9450, unsupported 46 -> 48, skip 2102 -> 2093,
  // judged 9498, mismatch 0.

  // COLLATE IN A COLUMN DEFINITION. `CREATE TABLE t (s VARCHAR COLLATE NOCASE)` now stores the
  // collation beside the column (`Table::collations`), validating the name with DuckDB's own
  // `Catalog Error: Collation with name <name> does not exist!`; the LogicalType stays VARCHAR.
  // A query over such a table is still refused BY NAME (comparisons/DISTINCT/HASH do not consult
  // the collation yet), so no binary-rule answer escapes. This unlocked
  // hash_comparison_keys.test's `CREATE TABLE names (s VARCHAR COLLATE NOCASE)` and the INSERT
  // after it. CREATE INDEX is also implemented as a validated no-op (an index changes no query's
  // rows, only how they are found; a UNIQUE index stays a named refusal), which converted the
  // corpus's CREATE INDEX and CHECKPOINT steps. pass 9450 -> 9454, unsupported 48, skip 2093 ->
  // 2089, judged 9502, mismatch 0.

  // COLLATED COLUMNS APPLY THEIR COLLATION. A column reference binds to a marker
  // (`collated_column_node_name`): a comparison normalises both sides, a projection answers the
  // STORED text, `hash(s)` hashes the normalised text, and any other position refuses by name at
  // evaluation instead of using the binary rule (an aggregate argument has no marker yet, so an
  // aggregate over a collated column is refused at plan time). HASH also normalises un-collated
  // VARCHAR arguments under SET default_collation (a STRUCT/LIST literal's string leaves
  // included), which is what 2.0.1 hashes. pass 9454 -> 9456, unsupported 48 -> 46, judged 9502,
  // skip 2089, mismatch 0.

  // COLLATED AGGREGATES. The aggregate stage binds its arguments against the input column LIST,
  // which carries no collation, so the COUNT shapes with a measured rule are rewritten at plan
  // time (where the table's collations are known): a bare collated column and `hash(<collated
  // column>)` become their normalised form, so `count(DISTINCT s)` and `count(DISTINCT hash(s))`
  // over the corpus's `collated` table answer 1 and 1. ORDER BY over a collated column sorts by
  // the normalised text; GROUP BY and DISTINCT over one are refused by name (their projected
  // value would have to keep the row's own spelling, which the grouped projection cannot express
  // here), as is any other aggregate over one. pass 9456 -> 9457, unsupported 46 -> 45,
  // judged 9502, skip 2089, mismatch 0.

  // RANGE MATERIALISATION BOUND. Re-measured at 1 200 000 rows on the current corpus (js
  // target): 34 s wall time against 21 s at 400 000, with the peak RSS unchanged (2.48 GB
  // against 2.50 GB) because the peak is set by the corpus's other steps, not by the range. The
  // corpus's largest step below 1 600 000 needs 1 100 000, so the bound is 1 200 000 and 1 600 000
  // (approx_top_k.test, measured at 4.2x time and 1.48 GB on that step alone) stays refused.
  // pass 9457 -> 9465, unsupported 45 -> 41, skip 2089 -> 2085, judged 9506, mismatch 0.

  // RANGE BOUND, FINAL VALUE. Measured on the whole corpus (js target): 400000 runs in 21 s at
  // 2.50 GB peak RSS, 1200000 in 34 s at 2.48 GB, and 1600000 in 37 s at 2.42 GB -- the peak is
  // set by the corpus's other steps, not by the range. 1600000 is the largest range the corpus
  // asks to materialise (approx_top_k.test), so the bound is exactly that and a longer range is
  // still refused by name. pass 9465 -> 9466, unsupported 41 -> 40, judged 9506, skip 2085,
  // mismatch 0.

  // APPROX_COUNT_DISTINCT. DuckDB answers an HLL estimate; this engine has no sketch and does not
  // invent one, so it answers the EXACT distinct count -- the same rule approx_top_k already
  // follows (the exact answer is the well-defined one). Measured on 2.0.1: the two agree below
  // the sketch's threshold (2 for (1),(2),(2)), on the type (BIGINT) and on a multiple-argument
  // call being a Binder error; the estimate diverges only above the threshold (982 272 against
  // 1 000 000 for range(1000000)), and the corpus's step asks only for `> 800_000`.
  // pass 9466 -> 9467, unsupported 40 -> 39, judged 9506, skip 2085, mismatch 0.

  // APPROX_QUANTILE now follows the rule measured from DuckDB's own answers instead of
  // quantile_cont's interpolation: the position is `p * n - 0.5` clamped into the group, an exact
  // type rounds the interpolation with ties to EVEN and a temporal type interpolates in its own
  // unit. Measured (2.0.1): INTEGER (1),(2),(3),(4) at 0.25/0.5/0.75 is 2/2/4, not 1.75/2.5/3.25;
  // DECIMAL(2,1) (2.0),(3.0) is 2.0/2.5/3.0; TIMESTAMP Jan 1..4 is the 12:00 midpoints; FLOAT and
  // DOUBLE keep the exact interpolation. No corpus count moves here (its approx_quantile cases
  // are exact under both rules); this is the groundwork for SUMMARIZE, whose quantile columns are
  // approx_quantile. pass 9467, unsupported 39, judged 9506, skip 2085, mismatch 0.

  // SUMMARIZE. The statement and the `FROM (SUMMARIZE <query>)` source are one node: the
  // statistics relation is computed from the inner query's VALUES, so the source builder executes
  // that query (the pattern the recursive CTE source already follows) and then fills DuckDB's
  // measured twelve-column shape (`column_name`, `column_type`, `min`, `max`, `approx_unique`,
  // `avg`, `std`, `q25`, `q50`, `q75`, `count`, `null_percentage DECIMAL(9,2)`). Each statistic
  // is the engine's own aggregate, so avg/std/quantiles carry their existing rules, and a
  // statistic whose aggregate has no overload for the column's type renders NULL, which is what
  // SUMMARIZE does (measured: std is NULL for TIMESTAMP, avg for VARCHAR, every quantile for
  // VARCHAR). approx_unique is the exact distinct count, the same rule approx_count_distinct
  // follows. pass 9467 -> 9469, unsupported 39 -> 37, judged 9506, skip 2085, mismatch 0.

  // APPROX_QUANTILE ignores non-finite values, which is what DuckDB's sketch does: measured on
  // 2.0.1, (inf),(2.0) answers 2 at every percentile, (-inf),(inf) answers NULL, and
  // (nan),(2.0),(3.0) answers 2.5 at the median, while quantile_cont keeps them. A temporal
  // interpolation runs in DOUBLE: a TIMESTAMP pair of infinities lands on the epoch. That removed
  // SUMMARIZE's last divergence (a DOUBLE column holding inf now reads 2.0/2.0/2.0 for q25/q50/q75
  // and the TIMESTAMP pair's q50 is the epoch), so summarize.mbt's KNOWN DIVERGENCE note is now a
  // statement of the rule. pass 9469, unsupported 37, judged 9506, skip 2085, mismatch 0.

  // BACKLOG RE-VERIFICATION (no count change). Every remaining root cause was re-checked against
  // the oracle this round: test_vector_types(CAST(NULL AS BIGNUM), ...) returns ELEVEN fixed rows
  // (the type's min, its max, NULL and the constant/dictionary/sequence vector encodings) -- an
  // artifact of DuckDB's execution engine, now stated in the refusal's test; the json_extract step
  // needs a JSON value type (its expected output has '{'f': []}' inside a STRUCT); arg_max_n's tie
  // order is not derivable (its 'ORDER BY arg' does not appear in the result, which is input order
  // for one step and a top-N of DISTINCT values for another); EXPLAIN compares plan text (verified
  // in an earlier round); COPY/ATTACH/read_json are file I/O; uuid/random/USING SAMPLE/sampled
  // histograms are pinned PRNG output; pragma_storage_info reports storage segments this engine has
  // no layout for. pass 9469, unsupported 37, judged 9506, skip 2085, mismatch 0.

  // DOCS: the 'why these remain' table is now DERIVED from the run's cases instead of hand-written,
  // so it cannot go stale: each refused case is classified (engine artifacts 16, randomness 11,
  // JSON value type 1, file I/O 9 -- 37 in total) and a class whose cases get implemented
  // disappears. The previous hand-written table still claimed SUMMARIZE was 'not measurable' and
  // that the range bound was 400 000, both of which this session implemented. No count change:
  // pass 9469, unsupported 37, judged 9506, skip 2085, mismatch 0.

  let expected_files = slt_expected_files()
  let pins : Map[String, (Int32, Int32, Int32, Int32)] = Map([])
  for pin in expected_files {
    let (name, pass, mismatch, unsupported, skip) = pin
    if pins.contains(name) {
      fail("duplicate sqllogictest expectation for " + name)
    }
    pins.set(name, (pass, mismatch, unsupported, skip))
  }
  let mut matched_pins = 0
  let mut expected_pass = 0
  let mut expected_mismatch = 0
  let mut expected_unsupported = 0
  let mut expected_skip = 0
  for entry in classified {
    let (name, counters) = entry
    let (pass, mismatched, unsupported, skipped) = counters
    match pins.get(name) {
      None =>
        fail(
          "no recorded sqllogictest expectation for " +
          name +
          "; run `node scripts/slt_expectations.mjs --record` and commit the per-file diff",
        )
      Some(counters) => {
        let (pin_pass, pin_mismatch, pin_unsupported, pin_skip) = counters
        matched_pins = matched_pins + 1
        expected_pass = expected_pass + pin_pass
        expected_mismatch = expected_mismatch + pin_mismatch
        expected_unsupported = expected_unsupported + pin_unsupported
        expected_skip = expected_skip + pin_skip
        if pass != pin_pass {
          fail(
            name +
            ": expected " +
            pin_pass.to_string() +
            " passing steps, got " +
            pass.to_string(),
          )
        }
        if mismatched != pin_mismatch {
          fail(
            name +
            ": expected " +
            pin_mismatch.to_string() +
            " mismatching steps, got " +
            mismatched.to_string(),
          )
        }
        if unsupported != pin_unsupported {
          fail(
            name +
            ": expected " +
            pin_unsupported.to_string() +
            " refused steps, got " +
            unsupported.to_string(),
          )
        }
        if skipped != pin_skip {
          fail(
            name +
            ": expected " +
            pin_skip.to_string() +
            " skipped steps, got " +
            skipped.to_string(),
          )
        }
      }
    }
  }
  if matched_pins != expected_files.length() {
    fail(
      "sqllogictest expectations pin " +
      expected_files.length().to_string() +
      " files but only " +
      matched_pins.to_string() +
      " are ingested; a dropped file cannot improve the ratio",
    )
  }
  if report.passed != expected_pass {
    fail(
      "sqllogictest pass total: expected " +
      expected_pass.to_string() +
      ", got " +
      report.passed.to_string(),
    )
  }
  if report.mismatched != expected_mismatch {
    fail(
      "sqllogictest mismatch total: expected " +
      expected_mismatch.to_string() +
      ", got " +
      report.mismatched.to_string(),
    )
  }
  if report.unsupported != expected_unsupported {
    fail(
      "sqllogictest unsupported total: expected " +
      expected_unsupported.to_string() +
      ", got " +
      report.unsupported.to_string(),
    )
  }
  if report.skipped != expected_skip {
    fail(
      "sqllogictest skip total: expected " +
      expected_skip.to_string() +
      ", got " +
      report.skipped.to_string(),
    )
  }
  if expected_mismatch != 0 {
    fail(
      "the sqllogictest expectation pins a nonzero mismatch; mismatch must stay 0",
    )
  }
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

///|
/// A judged `I` column is compared as exact text, so the engine must write DOUBLE values the
/// way DuckDB's `CAST(value AS VARCHAR)` does. Before this, `SELECT unnest(...)` over a DOUBLE
/// list printed `9` where DuckDB prints `9.0` (and `0` for `-0.0`), which was a rendering gap,
/// not a value difference.
test "sqllogictest: DOUBLE columns render with DuckDB's text" {
  inspect(slt_render_typed(@engine.Scalar::Double(9.0), "I"), content="9.0")
  inspect(slt_render_typed(@engine.Scalar::Double(-0.0), "I"), content="-0.0")
  inspect(
    slt_render_typed(@engine.Scalar::Double(1.0e16), "I"),
    content="1e+16",
  )
  inspect(
    slt_render_typed(@engine.Scalar::Double(1.0 / 3.0), "I"),
    content="0.3333333333333333",
  )
  inspect(
    slt_render_typed(@engine.Scalar::Double(5.0e-324), "I"),
    content="5e-324",
  )
  inspect(slt_render_typed(@engine.Scalar::Null, "I"), content="NULL")
  // `R` still rounds to three decimals on both sides; the display change does not touch it.
  inspect(
    slt_render_typed(@engine.Scalar::Double(1.0 / 3.0), "R"),
    content="0.333",
  )
  // End to end through the engine: the value a query produces must reach the comparator with
  // DuckDB's text, not only the scalar constructor used above.
  let db = @engine.Database::new()
  match db.execute("select cast(9.0 as double) as d") {
    Ok(output) =>
      match output.chunks[0].value_at(0, 0) {
        @engine.Scalar::Double(_) =>
          inspect(
            slt_render_typed(output.chunks[0].value_at(0, 0), "I"),
            content="9.0",
          )
        _ => fail("expected a DOUBLE column")
      }
    Err(error) => fail(error.message())
  }
}

///|
/// DuckDB'\''s own SQLLogicTest runner compares a BOOLEAN result by value, not by spelling.
///
/// It renders the result as "1"/"0" and accepts "true"/"1" or "false"/"0" on the expected side
/// (test/sqlite/result_helper.cpp). This engine renders "true"/"false"; without the rule a
/// file whose expectations are numeric would be called wrong for a correct answer.
test "sqllogictest: BOOLEAN cells compare by value, not spelling" {
  inspect(slt_boolean_cell_matches("true", "1"), content="true")
  inspect(slt_boolean_cell_matches("true", "TRUE"), content="true")
  inspect(slt_boolean_cell_matches("true", "true"), content="true")
  inspect(slt_boolean_cell_matches("false", "0"), content="true")
  inspect(slt_boolean_cell_matches("false", "False"), content="true")
  inspect(slt_boolean_cell_matches("false", "false"), content="true")
  // Anything else is still a mismatch: the rule is an equivalence, not a wildcard.
  inspect(slt_boolean_cell_matches("true", "0"), content="false")
  inspect(slt_boolean_cell_matches("false", "13"), content="false")
  inspect(slt_boolean_cell_matches("true", "yes"), content="false")
  // End to end: an upstream file that writes 0 for a BOOLEAN column passes, and a VARCHAR
  // cell that happens to read "true" does not get the boolean rule.
  let report = SltReport::new()
  let file : SltFile = {
    name: "boolean.test",
    steps: [
      Query("SELECT 1 <> 1", "I", [["0"]]),
      Query("SELECT 1 <> 0", "I", [["1"]]),
      Query("SELECT '1'", "T", [["true"]]),
    ],
  }
  run_slt_file(file, report)
  inspect(report.passed, content="2")
  inspect(report.mismatched, content="1")
  inspect(
    report.samples[0],
    content="SELECT '1': row 1 column 1 expected true, got 1",
  )
}

///|
/// SQLLogicTest's "(empty)" spelling is translated ONCE, at corpus generation, because DuckDB's
/// writer prints an empty result that way (test/sqlite/result_helper.cpp). The comparator
/// therefore compares the empty string as ordinary text and carries no "(empty)" rule, which
/// keeps a literal "(empty)" distinguishable from the empty string.
test "sqllogictest: the corpus stores the empty string, not the (empty) spelling" {
  // Data-level guard: the generated corpus may not contain the spelling anywhere. If the
  // generator's translation is ever dropped, this fails instead of quietly reintroducing a
  // comparator special case that only some paths would honour.
  let mut spelling_cells = 0
  let mut empty_cells = 0
  for file in slt_files() {
    for step in file.steps {
      match step {
        Query(_, _, expected) =>
          for row in expected {
            for cell in row {
              if cell == "(empty)" {
                spelling_cells = spelling_cells + 1
              }
              if cell == "" {
                empty_cells = empty_cells + 1
              }
            }
          }
        _ => ()
      }
    }
  }
  inspect(spelling_cells, content="0")
  inspect(empty_cells > 0, content="true")
  // The comparator treats the stored value as text: a real empty answer matches "", the
  // spelling is now just seven characters, and a non-empty answer does not match "".
  let report = SltReport::new()
  let file : SltFile = {
    name: "empty.test",
    steps: [
      Query("SELECT ''", "T", [[""]]),
      Query("SELECT 'x'", "T", [[""]]),
      Query("SELECT ''", "T", [["(empty)"]]),
    ],
  }
  run_slt_file(file, report)
  inspect(report.passed, content="1")
  inspect(report.mismatched, content="2")
}

///|
/// The numeric fallback is DuckDB's `ApproxEqual`, not exact equality. Its tolerance is one
/// percent of the answer's magnitude plus 1e-8 (src/common/types.cpp). That is the rule the
/// corpus's six-decimal cells were written against, so a correct DOUBLE answer must pass
/// against them; getting it wrong would keep every statistics and list-distance family in the
/// refusal column.
test "sqllogictest: numeric cells use DuckDB's ApproxEqual tolerance" {
  // One percent of the actual value, plus 1e-8 absolute, is the whole rule.
  inspect(slt_approx_equal_double(1.0, 1.009), content="true")
  inspect(slt_approx_equal_double(1.0, 1.02), content="false")
  // Near zero the relative part vanishes, so only 1e-8 remains: the rule is not a wildcard.
  inspect(slt_approx_equal_double(0.0, 1.0e-9), content="true")
  inspect(slt_approx_equal_double(0.0, 1.0e-7), content="false")
  // A NaN answer is a value, and two NaNs are equal; NaN is not equal to a number.
  let nan = 0.0 / 0.0
  let inf = 1.0 / 0.0
  inspect(slt_approx_equal_double(nan, nan), content="true")
  inspect(slt_approx_equal_double(nan, 1.0), content="false")
  inspect(slt_approx_equal_double(1.0, nan), content="false")
  // Non-finite pairs fall back to plain equality (no tolerance around infinity).
  inspect(slt_approx_equal_double(inf, inf), content="true")
  inspect(slt_approx_equal_double(inf, -inf), content="false")
  inspect(slt_approx_equal_double(1.0, inf), content="false")
  // FLOAT gets the float-width epsilon, computed in double and rounded once.
  inspect(slt_approx_equal_float(1.0F, 1.005F), content="true")
  inspect(slt_approx_equal_float(1.0F, 1.02F), content="false")
  // The cell rule reaches the same conclusion for a Scalar.
  inspect(
    slt_numeric_cell_matches(@engine.Scalar::Double(nan), "NAN"),
    content="true",
  )
  inspect(
    slt_numeric_cell_matches(@engine.Scalar::Double(inf), "Infinity"),
    content="true",
  )
  inspect(
    slt_numeric_cell_matches(@engine.Scalar::Double(1.0), "0.0"),
    content="false",
  )
  // End to end: a rounded expectation and a one-percent-off expectation both pass, a two
  // percent one does not, and a tiny value is not absorbed by the absolute epsilon.
  let report = SltReport::new()
  let file : SltFile = {
    name: "tolerance.test",
    steps: [
      Query("SELECT (1.0::DOUBLE) / 3.0", "I", [["0.333333"]]),
      Query("SELECT 1.0::DOUBLE", "I", [["1.009"]]),
      Query("SELECT 1.0::DOUBLE", "I", [["1.02"]]),
      Query("SELECT 0.0000001::DOUBLE", "I", [["0.0"]]),
    ],
  }
  run_slt_file(file, report)
  inspect(report.passed, content="2")
  inspect(report.mismatched, content="2")
}

///|
/// `rowsort` aligns rows by DuckDB's byte-wise string order, not MoonBit's shortlex order.
///
/// `String::compare` compares lengths first, so under it "NULL" sorts before "20.000000" and a
/// NULL row could be paired with a value row. DuckDB's runner sorts the rendered strings with
/// `std::string`'s operator<, which puts "20.000000" first; the alignment below only holds under
/// that order.
test "sqllogictest: rowsort uses DuckDB's byte order, not shortlex" {
  inspect(compare_text_lexicographic("NULL", "20.000000") > 0, content="true")
  inspect(compare_text_lexicographic("10", "9") < 0, content="true")
  inspect(row_order_by_text([["NULL"], ["20.000000"]])[0], content="1")
  let report = SltReport::new()
  let file : SltFile = {
    name: "rowsort.test",
    steps: [
      Query(
        "SELECT x FROM (VALUES (20.0::DOUBLE), (NULL)) t(x)",
        "I rowsort",
        [["20.000000"], ["NULL"]],
      ),
    ],
  }
  run_slt_file(file, report)
  inspect(report.passed, content="1")
}

///|
/// The mismatch report names a cell that is actually wrong. The pass/fail decision applies the
/// BOOLEAN and numeric value rules; the diagnosis loop used to apply only the BOOLEAN one, so a
/// row that failed on a later column could be reported against an earlier column that agreed
/// by value.
test "sqllogictest: mismatch diagnosis skips cells that agree by value" {
  let report = SltReport::new()
  let file : SltFile = {
    name: "diagnosis.test",
    steps: [Query("SELECT 1.0, 2.0", "II", [["1", "3"]])],
  }
  run_slt_file(file, report)
  inspect(report.mismatched, content="1")
  inspect(
    report.samples[0].contains("column 2 expected 3, got 2.0"),
    content="true",
  )
}

///|
/// SQLLogicTest compares a numeric result by VALUE when its text does not match, because
/// DuckDB's runner casts both sides to the column's type (test/sqlite/result_helper.cpp,
/// CompareValues). The jaccard files write integral results as "1" while CAST(double AS VARCHAR)
/// is "1.0"; without this rule every integral jaccard step would be a false mismatch.
test "sqllogictest: numeric cells compare by value when the text differs" {
  let report = SltReport::new()
  let file : SltFile = {
    name: "numeric.test",
    steps: [
      // 1.0 renders as "1.0" but equals the expected "1".
      Query("SELECT 1.0", "I", [["1"]]),
      // Not numerically equal: still a mismatch.
      Query("SELECT 0.5", "I", [["1"]]),
      // A VARCHAR cell is not numeric: "1" and "1.0" stay different text.
      Query("SELECT '1'", "I", [["1.0"]]),
    ],
  }
  run_slt_file(file, report)
  inspect(report.passed, content="1")
  inspect(report.mismatched, content="2")
}
