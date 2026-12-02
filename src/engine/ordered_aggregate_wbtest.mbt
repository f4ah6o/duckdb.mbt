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
  // A nested LIST has no order in this engine, so sorting one must raise rather than return the
  // elements unchanged -- an unchanged list looks like a sorted one for some inputs.
  match db.execute("select list_sort([[2], [1]])") {
    Ok(_) => fail("list_sort over nested lists must not be answered")
    Err(error) =>
      inspect(error.message().contains("comparison over LIST"), content="true")
  }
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
test "order by inside an aggregate it would change is refused" {
  let db = Database::new()
  ignore(run(db, "create table refused(v double, k integer)"))
  ignore(run(db, "insert into refused values (1.5, 1), (2.5, 2)"))
  // Floating-point addition is not associative, so ignoring the order could change the result.
  match db.execute("select sum(v order by v) from refused") {
    Ok(_) => fail("SUM over DOUBLE with an ORDER BY must not be answered")
    Err(error) =>
      inspect(
        error.message().contains("ORDER BY inside SUM over a floating type"),
        content="true",
      )
  }
  // ARG_MAX breaks ties by keeping the first row, so an input ORDER BY would change the answer.
  match db.execute("select arg_max(v, k order by v) from refused") {
    Ok(_) => fail("arg_max with an ORDER BY must not be answered")
    Err(error) =>
      inspect(
        error.message().contains("ORDER BY inside arg_max/arg_min"),
        content="true",
      )
  }
  // DISTINCT deduplicates in scan order; combining it with an input order needs two orders.
  match db.execute("select count(distinct k order by k) from refused") {
    Ok(_) => fail("DISTINCT with an ORDER BY must not be answered")
    Err(error) =>
      inspect(
        error.message().contains("DISTINCT with an aggregate ORDER BY"),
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
  // The lift exposes the real remaining gap rather than hiding behind a blanket refusal: SUM
  // over an integer column is HUGEINT, and only 64-bit integer arithmetic is implemented.
  match db.execute("select sum(x) + 1 from lifted") {
    Ok(_) => fail("arithmetic over HUGEINT must not be answered")
    Err(error) =>
      inspect(
        error.message().contains("arithmetic over HUGEINT or DECIMAL"),
        content="true",
      )
  }
}
