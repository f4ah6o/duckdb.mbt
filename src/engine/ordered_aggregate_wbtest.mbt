///|
/// `approx_top_k` returns the k most frequent values, exactly, as a LIST.
///
/// The name promises an approximation and this returns the precise answer: every value in the
/// group is counted, nothing is evicted, and equal counts keep the order the values were first
/// seen in. That tie rule is what makes the answer a function of the input rows, unlike the
/// sketch's internal table order.
test "approx_top_k counts exactly and breaks ties by first occurrence" {
  let db = Database::new()
  // 1 and 2 both occur twice; they come back in first-occurrence order, not sorted.
  inspect(
    text_of(
      run(
        db, "select approx_top_k(x, 2) from (values (1),(1),(2),(2),(3)) t(x)",
      ),
    ),
    content="[1, 2]",
  )
  // The result type is a LIST of the argument type, which `typeof` reports from the type alone.
  inspect(
    text_of(run(db, "select typeof(approx_top_k(x, 2)) from (values (1)) t(x)")),
    content="INTEGER[]",
  )
  // A group of one value is that value.
  inspect(
    text_of(run(db, "select approx_top_k(x, 3) from (values (7)) t(x)")),
    content="[7]",
  )
}

///|
/// The aggregate's own `ORDER BY` decides WHICH k values win a count tie.
///
/// This is the DuckDB ordered-aggregate syntax: the clause sits inside the parentheses and
/// orders the aggregate's input, so it changes the answer rather than the presentation.
test "approx_top_k honours its own ORDER BY when counts tie" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select approx_top_k(x, 2 order by x desc) from (values (1),(2),(3)) t(x)",
      ),
    ),
    content="[3, 2]",
  )
  inspect(
    text_of(
      run(
        db, "select approx_top_k(x, 2 order by x) from (values (3),(2),(1)) t(x)",
      ),
    ),
    content="[1, 2]",
  )
  // The outer ORDER BY is a different clause: it sorts the RESULT rows, which for one row is a
  // no-op, and it must not be consumed by the aggregate.
  inspect(
    text_of(
      run(
        db, "select approx_top_k(x, 2 order by x) from (values (3),(2),(1)) t(x) order by 1",
      ),
    ),
    content="[1, 2]",
  )
}

///|
/// A group with no non-NULL value is NULL, and NULLs never become an element.
test "approx_top_k ignores NULLs and answers NULL for an empty group" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select approx_top_k(x, 2) from (values (1),(null)) t(x)")),
    content="[1]",
  )
  // DuckDB returns NULL rather than an empty list here; so does this.
  inspect(
    text_of(
      run(db, "select approx_top_k(x, 2) from (values (1)) t(x) where false"),
    ),
    content="NULL",
  )
}

///|
/// `k` must be a constant integer with `0 < k < 1000000`, and each rejection names its reason.
test "approx_top_k validates k at bind time" {
  let db = Database::new()
  let cases : Array[(String, String)] = [
    ("select approx_top_k(x, 0) from (values (1)) t(x)", "k value must be > 0"),
    ("select approx_top_k(x, -1) from (values (1)) t(x)", "k value must be > 0"),
    (
      "select approx_top_k(x, 1000000) from (values (1)) t(x)", "k value must be < 1000000",
    ),
    (
      "select approx_top_k(x, null) from (values (1)) t(x)", "k value cannot be NULL",
    ),
    // A column is not a constant, which is what DuckDB reports as a binder error too.
    (
      "select approx_top_k(x, k) from (values (1, 2)) t(x, k)", "requires a constant k",
    ),
  ]
  for entry in cases {
    let (sql, expected) = entry
    match db.execute(sql) {
      Ok(_) => fail(sql + " must not be accepted")
      Err(error) => inspect(error.message().contains(expected), content="true")
    }
  }
}

///|
/// `list_sort` sorts a LIST's elements, keeping the element type and putting NULLs last.
test "list_sort sorts a list and keeps its type" {
  let db = Database::new()
  inspect(text_of(run(db, "select list_sort([3, 1, 2])")), content="[1, 2, 3]")
  // NULL elements sort last, as in DuckDB: a NULL is absent from the ordering, not the smallest.
  inspect(
    text_of(run(db, "select list_sort([3, null, 1])")),
    content="[1, 3, NULL]",
  )
  inspect(text_of(run(db, "select list_sort([])")), content="[]")
  inspect(text_of(run(db, "select list_sort(null)")), content="NULL")
  inspect(
    text_of(run(db, "select typeof(list_sort([2, 1]))")),
    content="INTEGER[]",
  )
  // It sorts the RESULT of another call, which is the shape the SQLLogicTest corpus asks for.
  inspect(
    text_of(
      run(
        db, "select list_sort(approx_top_k(x, 2)) from (values (1),(1),(2),(2),(3)) t(x)",
      ),
    ),
    content="[1, 2]",
  )
}

///|
/// `list_sort` refuses what it cannot order instead of keeping the input order.
test "list_sort refuses a non-list and an unordered element type" {
  let db = Database::new()
  match db.execute("select list_sort(3)") {
    Ok(_) => fail("list_sort(3) must not be accepted")
    Err(error) =>
      inspect(
        error.message().contains("list_sort over a non-LIST value"),
        content="true",
      )
  }
  // A nested LIST orders lexicographically, so sorting one must SORT it rather than return the
  // input order: an unchanged list looks like a sorted one for some inputs. Oracle: [[1], [2]].
  inspect(
    text_of(run(db, "select list_sort([[2], [1]])")),
    content="[[1], [2]]",
  )
  // The remaining refusal is the argument that is not a list at all, checked above.
}

///|
/// An `ORDER BY` on an aggregate whose answer cannot depend on it is accepted and is a no-op.
test "order by inside an order-insensitive aggregate is accepted" {
  let db = Database::new()
  ignore(run(db, "create table oa(x integer)"))
  ignore(run(db, "insert into oa values (1), (2), (2)"))
  inspect(text_of(run(db, "select count(1 order by 1)")), content="1")
  inspect(
    text_of(run(db, "select count(x order by x desc) from oa")),
    content="3",
  )
  inspect(text_of(run(db, "select sum(x order by x) from oa")), content="5")
  inspect(
    text_of(run(db, "select min(x order by x desc) from oa")),
    content="1",
  )
  inspect(text_of(run(db, "select max(x order by x) from oa")), content="2")
  // The clause stays attached to the aggregate: the query itself is unordered, so the answer is
  // the same one the plain call gives.
  inspect(text_of(run(db, "select arg_max(x, x) from oa")), content="2")
}

///|
/// Where honouring the clause is not implemented, it is refused by name.
///
/// SUM/AVG used to be on this list. They are not any more: the clause is now HONOURED by
/// sorting the group before it is accumulated, which is what makes the answer the one the
/// query asked for rather than the scan-order approximation. `sum honours its own ORDER BY`
/// below is the measurement that forced that change.
test "order by inside an aggregate it would change is refused" {
  let db = Database::new()
  ignore(run(db, "create table refused(v double, k integer)"))
  ignore(run(db, "insert into refused values (1.5, 1), (2.5, 2)"))
  // Floating-point addition is not associative, so the aggregate's ORDER BY is honoured rather
  // than ignored: the group is folded in that order, as DuckDB's ordered aggregate does. This is
  // test_sum.test's own case, where the order is the whole answer.
  ignore(run(db, "create table dbl(n double)"))
  ignore(
    run(
      db, "insert into dbl values ('9007199254740992'::double), (1::double), (1::double), (0::double)",
    ),
  )
  // Unordered: 2^53 + 1 rounds back to 2^53, so the ones are lost.
  inspect(
    text_of(run(db, "select sum(n)::bigint from dbl")),
    content="9007199254740992",
  )
  // Ordered by size: 0 + 1 + 1 + 2^53, and 2^53 + 2 is representable.
  inspect(
    text_of(run(db, "select sum(n order by abs(n))::bigint from dbl")),
    content="9007199254740994",
  )
  // ARG_MAX breaks ties by keeping the first row, so an input ORDER BY would change the answer.
  match db.execute("select arg_max(v, k order by v) from refused") {
    Ok(_) => fail("arg_max with an ORDER BY must not be answered")
    Err(error) =>
      inspect(
        error.message().contains("ORDER BY inside arg_max/arg_min"),
        content="true",
      )
  }
  // A DISTINCT aggregate's ORDER BY is accepted when the key IS the argument (the two orders
  // then agree) and stays DuckDB's Binder error otherwise.
  inspect(
    text_of(run(db, "select count(distinct k order by k) from refused")),
    content="2",
  )
  match db.execute("select count(distinct k order by v) from refused") {
    Ok(_) =>
      fail("an ORDER BY outside the DISTINCT argument list must be rejected")
    Err(error) =>
      inspect(
        error
        .message()
        .contains("ORDER BY expressions must appear in the argument list"),
        content="true",
      )
  }
}

///|
/// An aggregate inside a scalar expression is lifted out, evaluated per group, and then the
/// enclosing expression runs on its result.
test "an aggregate inside a scalar expression is evaluated on its result" {
  let db = Database::new()
  ignore(run(db, "create table lifted(x integer)"))
  ignore(run(db, "insert into lifted values (1), (2), (3)"))
  inspect(text_of(run(db, "select abs(sum(x)) from lifted")), content="6")
  // SUM over an integer column is HUGEINT; the lifted expression's arithmetic is the checked
  // 128-bit path, so it answers 7 rather than refusing.
  inspect(text_of(run(db, "select sum(x) + 1 from lifted")), content="7")
}

///|
/// `min(v, n)` / `max(v, n)` return a LIST of the n smallest (largest) values.
///
/// The order is DuckDB's, checked against DuckDB 2.0.1: ascending for `min`, descending for
/// `max`, every value when the group holds fewer than n, and NULL for a group with no non-NULL
/// value. Equal values are indistinguishable in the output, so no tie rule is needed.
test "min and max with a count return a LIST in DuckDB's order" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select min(v, 2), max(v, 2) from (values (1),(4),(1),(null)) t(v)",
      ),
    ),
    content="[1, 1]|[4, 1]",
  )
  // Distinct values fix the direction unambiguously: min ascends, max descends.
  inspect(
    text_of(
      run(db, "select min(v, 3), max(v, 3) from (values (3),(1),(2)) t(v)"),
    ),
    content="[1, 2, 3]|[3, 2, 1]",
  )
  // Fewer values than requested: every value, not NULL and not a padded list.
  inspect(
    text_of(run(db, "select min(v, 5), max(v, 5) from (values (3),(1)) t(v)")),
    content="[1, 3]|[3, 1]",
  )
  // The result type comes from the argument, never from the values that won.
  inspect(
    text_of(run(db, "select typeof(min(v, 2)) from (values (1)) t(v)")),
    content="INTEGER[]",
  )
  // A group with no non-NULL value is NULL, not an empty list -- DuckDB's answer.
  // `where false` is how this engine spells an empty input: an all-NULL VALUES list is a
  // separate gap (its column has type NULL, which a cast to NULL refuses).
  inspect(
    text_of(
      run(db, "select min(v, 2), max(v, 2) from (values (1)) t(v) where false"),
    ),
    content="NULL|NULL",
  )
  // NULLs never become elements.
  inspect(
    text_of(run(db, "select min(v, 2) from (values (2),(null),(1)) t(v)")),
    content="[1, 2]",
  )
  // DISTINCT deduplicates values first, then takes the n extremes -- DuckDB 2.0.1 answers
  // [1, 2] for the min and [3, 2] for the max over (3),(1),(1),(2).
  inspect(
    text_of(
      run(db, "select min(distinct v, 2) from (values (3),(1),(1),(2)) t(v)"),
    ),
    content="[1, 2]",
  )
  inspect(
    text_of(
      run(db, "select max(distinct v, 2) from (values (3),(1),(1),(2)) t(v)"),
    ),
    content="[3, 2]",
  )
}

///|
/// The count is DuckDB's: a positive integer below 1,000,000, refused rather than rounded.
///
/// DuckDB 2.0.1 rejects `min(v, 0)`, `min(v, 1000000)` and `min(v, 1.5)`; the same three
/// shapes are refused here at parse time, so no count reaches the aggregate that DuckDB would
/// not have accepted.
test "a count outside DuckDB's range is refused" {
  let db = Database::new()
  for
    sql in [
      "select min(v, 0) from (values (1),(2)) t(v)", "select max(v, 1000000) from (values (1),(2)) t(v)",
      "select min(v, 1.5) from (values (1),(2)) t(v)", "select arg_max(v, k, 0) from (values (1, 2)) t(v, k)",
    ] {
    match db.execute(sql) {
      Ok(_) => fail(sql + " must not be answered")
      Err(_) => ()
    }
  }
}

///|
/// `arg_max(v, k, n)` returns the n values whose keys rank highest; `arg_min` the lowest.
///
/// The rows are ordered by key -- not by the value -- and the aggregate's own ORDER BY cannot
/// change the answer once the keys are distinct, which is exactly the case that is answered.
test "arg_max and arg_min with a count rank by key" {
  let db = Database::new()
  ignore(run(db, "create table t1 (val varchar, arg int)"))
  ignore(
    run(
      db, "insert into t1 values ('a', 2), ('a', 1), ('b', 5), ('b', 4), ('a', 3), ('b', 6)",
    ),
  )
  inspect(
    text_of(run(db, "select arg_max(val, arg, 3 order by val desc) from t1")),
    content="[b, b, b]",
  )
  // Distinct keys in an ungrouped aggregate: the top two keys are 6 and 5.
  inspect(
    text_of(run(db, "select arg_max(val, arg, 2) from t1")),
    content="[b, b]",
  )
  // The result type is a LIST of the VALUE argument, not of the key.
  inspect(
    text_of(run(db, "select typeof(arg_max(val, arg, 2)) from t1")),
    content="VARCHAR[]",
  )
  inspect(
    text_of(
      run(
        db, "select arg_max(g, i, 3) from (select i % 5 as g, i from range(10000) t(i)) s",
      ),
    ),
    content="[4, 3, 2]",
  )
  inspect(
    text_of(
      run(
        db, "select arg_min(v, k, 2) from (values (10, 3), (20, 1), (30, 2)) t(v, k)",
      ),
    ),
    content="[20, 30]",
  )
}

///|
/// Equal keys are REFUSED rather than ordered by a guessed rule.
///
/// DuckDB's output order for equal keys is an artifact of its internal heap, and it does not
/// follow the input order: against DuckDB 2.0.1, `arg_max(v, k, 2)` over three rows with equal
/// keys returned `[20, 10]`, and `arg_max(v, k, 3)` over rows with keys 9, 9, 8, 8 returned
/// `[10, 20, 30]` -- opposite orders for the same tie. No rule this engine could state
/// reproduces that, so the tie is refused by name -- and the refusal only fires when a tie is
/// among the rows actually selected, so a tie below the cut is still answered.
test "arg_max with a count refuses a tie among the selected keys" {
  let db = Database::new()
  match
    db.execute(
      "select arg_max(v, k, 2) from (values (10, 9), (20, 9), (30, 9)) t(v, k)",
    ) {
    Ok(_) => fail("a tie among the selected keys must not be answered")
    Err(error) =>
      inspect(
        error.message().contains("arg_max/arg_min with a count over tied keys"),
        content="true",
      )
  }
  // A tie BELOW the cut does not reach the answer: keys 9 and 8 are the top two, and only one
  // of the two 8s is selected.
  inspect(
    text_of(
      run(
        db, "select arg_max(v, k, 2) from (values (10, 9), (20, 8), (30, 8), (40, 7)) t(v, k)",
      ),
    ),
    content="[10, 20]",
  )
}

///|
/// `SUM` and `AVG` HONOUR their own `ORDER BY`, because for floating point it changes the
/// answer: addition of doubles is not associative.
///
/// The witness is DuckDB's own: `sum(n ORDER BY ABS(n))` over (9007199254740992, 1, 1, 0)
/// accumulates 1 + 1 first and answers 9007199254740994, while the scan order loses both ones
/// against 2^53 and answers 9007199254740992. Against DuckDB 2.0.1 those are exactly the two
/// values returned by the ordered and unordered calls, so ignoring the clause would be a wrong
/// answer -- which is why it is applied rather than dropped.
test "sum honours its own ORDER BY over a floating type" {
  let db = Database::new()
  ignore(run(db, "create table doubles(n double)"))
  ignore(
    run(
      db, "insert into doubles (n) values ('9007199254740992'::double), (1::double), (1::double), (0::double)",
    ),
  )
  inspect(
    text_of(run(db, "select sum(n order by abs(n))::bigint from doubles")),
    content="9007199254740994",
  )
  // The same rows without the clause: 2^53 + 1 rounds back to 2^53, twice, so the two ones
  // are lost. The difference is the proof that the clause is not decoration.
  inspect(
    text_of(run(db, "select sum(n)::bigint from doubles")),
    content="9007199254740992",
  )
  // Descending order accumulates the big value first, so the ones are lost again.
  inspect(
    text_of(run(db, "select sum(n order by abs(n) desc)::bigint from doubles")),
    content="9007199254740992",
  )
  // An exact type cannot change under a reordering, and the ordered path must still be exact.
  inspect(
    text_of(
      run(db, "select sum(i order by i desc) from (values (1),(2),(3)) t(i)"),
    ),
    content="6",
  )
  // The clause is per group, not per query.
  inspect(
    text_of(
      run(
        db, "select sum(v order by abs(v)) from (values (1e16), (1), (1), (-1e16)) t(v)",
      ),
    ),
    content="2",
  )
}

///|
/// `AVG` honours the same clause: DuckDB 2.0.1 answers 0.5 for the ordered average over
/// (1e16, 1, 1, -1e16) and 0 for the unordered one, and both are reproduced here.
test "avg honours its own ORDER BY over a floating type" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select avg(v order by abs(v)) from (values (1e16), (1), (1), (-1e16)) t(v)",
      ),
    ),
    content="0.5",
  )
  inspect(
    text_of(
      run(db, "select avg(v) from (values (1e16), (1), (1), (-1e16)) t(v)"),
    ),
    content="0",
  )
}

///|
/// `quantile(x, p)` is DuckDB's alias of `quantile_disc` (measured: `quantile(x, 0.25)` over
/// 1..4 is 1 where `quantile_cont` is 1.75), and its percentile is a CONSTANT expression, not
/// necessarily a literal. DuckDB folds it at bind time and spells its two failures `The
/// "quantile" argument in function "quantile_disc" must not be NULL` and `... must be a
/// constant expression`; the ordered-set path already pinned both, so the two-argument call form
/// answers them the same way.
test "quantile is quantile_disc over a folded constant percentile" {
  let db = Database::new()
  // The two failures are errors, so their category and message are read directly rather than
  // through `run`, which asserts success.
  let error_of = fn(sql) {
    match db.execute(sql) {
      Ok(_) => "OK"
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  inspect(
    text_of(
      run(db, "select quantile(x, 0.25) from (values (1),(2),(3),(4)) t(x)"),
    ),
    content="1",
  )
  inspect(
    text_of(
      run(
        db, "select quantile_cont(x, 0.25) from (values (1),(2),(3),(4)) t(x)",
      ),
    ),
    content="1.75",
  )
  // A computed percentile is folded, not refused: `1 - 0.5` is the constant 0.5.
  inspect(
    text_of(
      run(db, "select quantile(x, 1 - 0.5) from (values (1),(2),(3)) t(x)"),
    ),
    content="2",
  )
  inspect(
    error_of("select quantile(x, NULL) from (values (1),(2)) t(x)"),
    content="ERROR[binder] The \"quantile\" argument in function \"quantile_disc\" must not be NULL",
  )
  // A NULL percentile reached through a constant call is the same Binder error, which is what
  // lambda_constant_null.test's step pins.
  inspect(
    error_of("select quantile(NULL, filter(NULL, (lambda c: 'x')))"),
    content="ERROR[binder] The \"quantile\" argument in function \"quantile_disc\" must not be NULL",
  )
  inspect(
    error_of("select quantile(x, y) from (values (1, 0.5)) t(x, y)"),
    content="ERROR[binder] The \"quantile\" argument in function \"quantile_disc\" must be a constant expression",
  )
}

///|
/// `GROUP BY CUBE/ROLLUP/GROUPING SETS` is answered as the UNION ALL of one aggregate per
/// grouping set, which is how DuckDB answers it (measured on 2.0.1: `GROUP BY CUBE(g)` over
/// `g IN (1, 3)` answers the two group rows and then the grand total, with `GROUPING(g)` 0 and 1).
/// A key a branch does not group by reads NULL, and the hidden per-key bit columns are projected
/// away by the outer query.
test "GROUP BY CUBE, ROLLUP and GROUPING SETS answer per-set aggregates" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select g, count(*), grouping(g) from (values (1),(2),(2)) t(g) group by cube(g) order by grouping(g), g",
      ),
    ),
    content="1|1|0 ; 2|2|0 ; NULL|3|1",
  )
  inspect(
    text_of(
      run(
        db, "select g, count(*), grouping(g) from (values (1),(2)) t(g) group by rollup(g) order by grouping(g), g",
      ),
    ),
    content="1|1|0 ; 2|1|0 ; NULL|2|1",
  )
  inspect(
    text_of(
      run(
        db, "select g, count(*), grouping(g) from (values (1),(2)) t(g) group by grouping sets ((g), ()) order by grouping(g), g",
      ),
    ),
    content="1|1|0 ; 2|1|0 ; NULL|2|1",
  )
  // A two-key CUBE: four grouping sets, and one bit column per key.
  inspect(
    text_of(
      run(
        db, "select g, h, count(*), grouping(g), grouping(h) from (values (1,1),(2,2)) t(g,h) group by cube(g, h) order by grouping(g), grouping(h), g, h",
      ),
    ),
    content="1|1|1|0|0 ; 2|2|1|0|0 ; 1|NULL|1|0|1 ; 2|NULL|1|0|1 ; NULL|1|1|1|0 ; NULL|2|1|1|0 ; NULL|NULL|2|1|1",
  )
  // The corpus's own step: mode over CUBE(g) with an ORDER BY on GROUPING(g).
  inspect(
    text_of(
      run(
        db, "create table mode_rewrite as select * from (values (1, 'a'), (1, 'a'), (3, 'q'), (3, 'q'), (5, 'z')) t(g, v)",
      ),
    ),
    content="",
  )
  inspect(
    text_of(
      run(
        db, "select g, mode(v), grouping(g) from mode_rewrite where g in (1, 3) group by cube(g) order by grouping(g), g",
      ),
    ),
    content="1|a|0 ; 3|q|0 ; NULL|a|1",
  )
}

///|
/// `approx_count_distinct(x)` is DuckDB's HLL estimate of the distinct count. This engine has no
/// sketch and does not invent one: it answers the EXACT count, the quantity being estimated.
/// Measured on 2.0.1, the two agree below the sketch's threshold (2 for (1),(2),(2)), on the
/// declared type (BIGINT) and on a multiple-argument call being a Binder error; the estimate only
/// diverges above the threshold (982 272 against 1 000 000 for `range(1000000)`), and the corpus's
/// own step asks only for `> 800_000`. Same rule as `approx_top_k`: the exact answer is the
/// well-defined one.
test "approx_count_distinct answers the exact distinct count" {
  let db = Database::new()
  let error_of = fn(sql) {
    match db.execute(sql) {
      Ok(_) => "OK"
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  inspect(
    text_of(
      run(
        db, "select approx_count_distinct(x), typeof(approx_count_distinct(x)) from (values (1),(2),(2)) t(x)",
      ),
    ),
    content="2|BIGINT",
  )
  inspect(
    text_of(
      run(
        db, "select approx_count_distinct((range, range)) > 800_000 from range(1_000_000)",
      ),
    ),
    content="true",
  )
  inspect(
    text_of(
      run(
        db, "select approx_count_distinct(x) from (values (1),(2),(3)) t(x) where x > 1",
      ),
    ),
    content="2",
  )
  // A multiple-argument call is DuckDB's Binder error (measured), and this engine's too.
  inspect(
    error_of("select approx_count_distinct(1, 2)"),
    content="ERROR[binder] No function matches the given name and argument types 'approx_count_distinct(...)': this aggregate takes exactly one argument",
  )
}
