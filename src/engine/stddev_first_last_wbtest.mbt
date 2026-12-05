///|
/// `STDDEV_SAMP` is DuckDB 2.0.1's Welford recurrence, not a textbook two-pass formula:
/// the result type is DOUBLE, NULLs are skipped, and a group with fewer than two rows is
/// NULL. The expected values below were read from libduckdb 2.0.1 and agree to the last
/// digit that DuckDB prints.
test "stddev_samp follows DuckDB sample deviation" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select stddev_samp(x) from (values (1),(2),(3)) t(x)")),
    content="1",
  )
  inspect(
    text_of(
      run(
        db, "select stddev_samp(x) from (values (0.1),(0.2),(0.3),(0.4)) t(x)",
      ),
    ),
    content="0.12909944487358055",
  )
  // A two-pass formula rounds differently here; the recurrence matches the oracle exactly.
  inspect(
    text_of(run(db, "select stddev_samp(x) from (values (1e16),(1e16+2)) t(x)")),
    content="2",
  )
  // Fewer than two non-NULL rows: NULL, not 0. One row has no sample deviation.
  inspect(
    text_of(run(db, "select stddev_samp(x) from (values (1)) t(x)")),
    content="NULL",
  )
  inspect(
    text_of(run(db, "select stddev_samp(x) from (values (1),(NULL)) t(x)")),
    content="NULL",
  )
  inspect(
    text_of(
      run(db, "select stddev_samp(x) from (values (1),(NULL),(3),(NULL)) t(x)"),
    ),
    content="1.4142135623730951",
  )
  // The declared type is DOUBLE for every numeric argument, as DuckDB reports it.
  inspect(
    text_of(run(db, "select typeof(stddev_samp(x)) from (values (1)) t(x)")),
    content="DOUBLE",
  )
  // The clause is honoured, not dropped: the recurrence is not associative.
  inspect(
    text_of(
      run(
        db, "select stddev_samp(x order by x desc) from (values (1),(2),(3)) t(x)",
      ),
    ),
    content="1",
  )
}

///|
/// `FIRST`/`LAST` choose a ROW. With an aggregate `ORDER BY` the group is sorted and the
/// boundary row is taken; without one the boundary is the group's first/last row in INPUT
/// order, which 2.0.1 answers reproducibly and which this engine's materialised input makes
/// well defined. NULLs are values a row can carry, so neither form skips them.
test "first and last pick the boundary row of an ordered group" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select first(i order by i), last(i order by i) from (values (3),(1),(2)) t(i)",
      ),
    ),
    content="1|3",
  )
  inspect(
    text_of(
      run(
        db, "select first(i order by i desc), last(i order by i desc) from (values (3),(1),(2)) t(i)",
      ),
    ),
    content="3|1",
  )
  // FIRST/LAST do not skip NULL: a NULL is a value a row can carry. DuckDB places it LAST
  // in both directions by default, so it is the last ascending row and the first descending
  // one, which is exactly what the boundary picks.
  inspect(
    text_of(
      run(
        db, "select first(i order by i), last(i order by i) from (values (null),(2),(1)) t(i)",
      ),
    ),
    content="1|NULL",
  )
  inspect(
    text_of(
      run(
        db, "select first(i order by i desc), last(i order by i desc) from (values (null),(2),(1)) t(i)",
      ),
    ),
    content="2|NULL",
  )
  // An empty group has no row to choose, so the answer is NULL even without the clause.
  inspect(
    text_of(
      run(
        db, "select first(i), last(i) from (values (1),(2)) t(i) where i > 10",
      ),
    ),
    content="NULL|NULL",
  )
  // The result type is the argument type, so an all-NULL group still has a typed answer.
  inspect(
    text_of(
      run(db, "select typeof(first(i order by i)) from (values (1)) t(i)"),
    ),
    content="INTEGER",
  )
  inspect(
    text_of(
      run(db, "select first(i order by i) from (values (1),(1),(2)) t(i)"),
    ),
    content="1",
  )
  // Without ORDER BY the boundary is the group's input order. Measured on 2.0.1: `first`
  // over (VALUES (3),(1),(2)) is 3 and `last` is 2, on every run.
  inspect(
    text_of(run(db, "select first(i), last(i) from (values (3),(1),(2)) t(i)")),
    content="3|2",
  )
  // FIRST/LAST do not skip NULL -- ANY_VALUE is the form that does. Measured on 2.0.1:
  // first over (NULL),(1),(NULL) is NULL, last is NULL, and any_value is 1.
  inspect(
    text_of(
      run(
        db, "select first(i), last(i), any_value(i) from (values (null),(1),(null)) t(i)",
      ),
    ),
    content="NULL|NULL|1",
  )
  inspect(
    text_of(run(db, "select first(i), last(i) from (values (1),(null)) t(i)")),
    content="1|NULL",
  )
  inspect(
    text_of(run(db, "select first(i), last(i) from (values (null),(1)) t(i)")),
    content="NULL|1",
  )
  // The unordered boundary is per GROUP, in that group's input order.
  inspect(
    text_of(
      run(
        db, "select g, first(i), last(i) from (values (1,10),(2,20),(1,30)) t(g,i) group by g order by g",
      ),
    ),
    content="1|10|30 ; 2|20|20",
  )
}

///|
/// A tie on every ORDER BY key with DIFFERENT values is refused by NAME, never answered with
/// one possible row: the clause orders the rows but does not choose between them, so the
/// answer would be the executor's input order again.
test "first and last refuse an order that does not determine the answer" {
  let db = Database::new()
  let tied = refusal_of(
    db, "select first(i order by k) from (values (1,1),(2,1)) t(i,k)",
  )
  inspect(tied.contains("first/last with a tied ORDER BY"), content="true")
  // LAST has the same rule; the refusal names the function that asked.
  let tied_last = refusal_of(
    db, "select last(i order by k) from (values (1,1),(2,1)) t(i,k)",
  )
  inspect(tied_last.contains("first/last with a tied ORDER BY"), content="true")
  inspect(tied_last.contains("which of these rows is last"), content="true")
  // A tie whose values agree is not ambiguous: every candidate row answers the same.
  inspect(
    text_of(
      run(db, "select first(i order by k) from (values (7,1),(7,1)) t(i,k)"),
    ),
    content="7",
  )
}

///|
/// DISTINCT does not move FIRST/LAST's boundary, measured on 2.0.1: `last(DISTINCT i)` over
/// (1),(2),(1) is the last INPUT row (1), not the last first-occurrence (2). The modifier is
/// accepted and the aggregate's own ORDER BY still applies.
test "first and last accept DISTINCT without changing the boundary" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select first(distinct i), last(distinct i) from (values (1),(2),(1)) t(i)",
      ),
    ),
    content="1|1",
  )
  inspect(
    text_of(
      run(
        db, "select last(distinct i) from (values (0),(1),(2),(0),(1),(2),(0)) t(i)",
      ),
    ),
    content="0",
  )
  inspect(
    text_of(
      run(
        db, "select first(distinct i order by i), last(distinct i order by i) from (values (1),(2),(1)) t(i)",
      ),
    ),
    content="1|2",
  )
  inspect(
    text_of(
      run(db, "select any_value(distinct i) from (values (1),(2),(1)) t(i)"),
    ),
    content="1",
  )
}

///|
/// `NULLIF(a, b)` is `a` unless `a = b` is TRUE. The result type is the FIRST argument's
/// (NULL included), and the comparison is ordinary three-valued equality, so a NULL
/// operand does not make the result NULL. Oracle-checked against 2.0.1.
test "nullif uses three-valued equality and the first type" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select nullif('hello', 'world') as a, nullif(1, 1) as b, nullif(1, 2) as c",
      ),
    ),
    content="hello|NULL|1",
  )
  inspect(
    text_of(
      run(
        db, "select nullif(null, 1) as a, nullif(1, null) as b, nullif(null, null) as c",
      ),
    ),
    content="NULL|1|NULL",
  )
  // Nested NULLIF is the shape the upstream test file uses.
  inspect(
    text_of(run(db, "select nullif(nullif('hello', 'world'), 'blabla') as a")),
    content="hello",
  )
  inspect(
    text_of(
      run(
        db, "select nullif(cast(a as varchar), '11') from (values (11),(13),(12)) t(a)",
      ),
    ),
    content="NULL ; 13 ; 12",
  )
  inspect(
    text_of(run(db, "select typeof(nullif(1, 2.0)) as t")),
    content="INTEGER",
  )
  // Mixed numeric operands compare exactly, and the RETURNED value keeps the first type. This
  // is the regression that returned 0: promoting the first operand to DECIMAL and relabelling
  // the promoted value as INTEGER read its storage default.
  inspect(text_of(run(db, "select nullif(1, 2.0) as a")), content="1")
  inspect(text_of(run(db, "select nullif(2, 1.0) as a")), content="2")
  inspect(text_of(run(db, "select nullif(1.0, 2) as a")), content="1.0")
  // The first argument is evaluated once: a CASE desugaring would advance this sequence
  // twice per row. The exact next value is checked, not just the row count.
  ignore(run(db, "create sequence s1"))
  inspect(
    text_of(run(db, "select nullif(nextval('s1'), 1) as a")),
    content="NULL",
  )
  inspect(text_of(run(db, "select currval('s1') as c")), content="1")
}

///|
/// 2.0.1 rejects RESPECT/IGNORE NULLS on a non-window aggregate (`Parser Error:
/// RESPECT/IGNORE NULLS is not supported for non-window functions`), so the modifier must
/// not be silently ignored: the parser rejects it here too. `refusal_of` itself fails the
/// test if the statement executes.
test "first and last reject IGNORE/RESPECT NULLS like the oracle" {
  let db = Database::new()
  refusal_of(db, "select first(i ignore nulls) from (values (1),(2)) t(i)")
  |> ignore
  refusal_of(db, "select last(i respect nulls) from (values (1),(2)) t(i)")
  |> ignore
  refusal_of(db, "select any_value(i ignore nulls) from (values (1),(2)) t(i)")
  |> ignore
  refusal_of(
    db, "select first(i ignore nulls order by i) from (values (1),(2)) t(i)",
  )
  |> ignore
}
