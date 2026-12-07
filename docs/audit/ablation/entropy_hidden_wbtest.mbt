///|
/// Hidden grading probes for `entropy(x)`.
///
/// Every expectation here was recorded from the pinned DuckDB 2.0.1 oracle (and from the
/// repository's own implementation at the commit before this file was added). These cases are
/// deliberately absent from the visible acceptance test: they pin the exact DOUBLE bits, the
/// bucket equality shared with MODE, the window frame rule and the type rule.
test "hidden entropy: last-bit arrangement for counts {2,1}" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "select printf('%.17g', entropy(v)) from (values (1),(1),(2)) t(v)"),
    ),
    content="0.91829583405448945",
  )
}

///|
test "hidden entropy: last-bit arrangement for counts {5,3}" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db,
        "select printf('%.17g', entropy(v)) from (values (1),(1),(1),(1),(1),(2),(2),(2)) t(v)",
      ),
    ),
    content="0.95443400292496516",
  )
}

///|
test "hidden entropy: last-bit arrangement for counts {3,3,1}" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db,
        "select printf('%.17g', entropy(v)) from (values (1),(1),(1),(2),(2),(2),(3)) t(v)",
      ),
    ),
    content="1.4488156357251847",
  )
}

///|
test "hidden entropy: last-bit arrangement for counts {6,5,4,3,2,1}" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db,
        "select printf('%.17g', entropy(v)) from (values (1),(1),(1),(1),(1),(1),(2),(2),(2),(2),(2),(3),(3),(3),(3),(4),(4),(4),(5),(5),(6)) t(v)",
      ),
    ),
    content="2.3983029951155599",
  )
}

///|
test "hidden entropy: NaN is one bucket and -0.0 shares 0.0's" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "select printf('%.17g', entropy(v)) from (values ('nan'::double),('nan'::double),('nan'::double),(1.0),(1.0)) t(v)"),
    ),
    content="0.97095059445466858",
  )
  inspect(
    text_of(
      run(db, "select printf('%.17g', entropy(v)) from (values (0.0::double),(-0.0::double)) t(v)"),
    ),
    content="0",
  )
}

///|
test "hidden entropy: bucket key is the canonical value text" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select printf('%.17g', entropy(v)) from (values ('a'),('b'),('b')) t(v)")),
    content="0.91829583405448945",
  )
  inspect(
    text_of(run(db, "select printf('%.17g', entropy(v)) from (values (true),(false)) t(v)")),
    content="1",
  )
  inspect(
    text_of(
      run(db, "select printf('%.17g', entropy(v)) from (values (date '2020-01-01'),(date '2020-01-02')) t(v)"),
    ),
    content="1",
  )
}

///|
test "hidden entropy: window ROWS frame" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db,
        "select i, printf('%.17g', entropy(v) over (order by i rows between 1 preceding and current row)) from (values (1,1),(2,1),(3,2)) t(i,v) order by i",
      ),
    ),
    content="1|0 ; 2|0 ; 3|1",
  )
}

///|
test "hidden entropy: an aggregate ORDER BY cannot change the answer" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select printf('%.17g', entropy(v order by v desc)) from (values (1),(1),(2)) t(v)")),
    content="0.91829583405448945",
  )
}

///|
test "hidden entropy: grouped form" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db,
        "select k, printf('%.17g', entropy(v)) from (values (1,1),(1,2),(2,1),(2,1)) t(k,v) group by k order by k",
      ),
    ),
    content="1|1 ; 2|0",
  )
}

///|
test "hidden entropy: result type is DOUBLE for every argument" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select typeof(entropy(v)) from (values ('a')) t(v)")),
    content="DOUBLE",
  )
  inspect(text_of(run(db, "select typeof(entropy(NULL))")), content="DOUBLE")
}

///|
test "hidden entropy: DISTINCT deduplicates before counting" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "select printf('%.17g', entropy(DISTINCT v)) from (values (1),(1),(1),(2),(2)) t(v)"),
    ),
    content="1",
  )
}

///|
test "hidden entropy: MODE and ENTROPY share the bucket rule" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "select mode(v)::varchar, printf('%.17g', entropy(v)) from (values ('nan'::double),('nan'::double),('nan'::double),(1.0),(1.0)) t(v)"),
    ),
    content="nan|0.97095059445466858",
  )
}

///|
test "hidden entropy: FLOAT NaN bucket" {
  let db = Database::new()
  inspect(
    text_of(
      run(db, "select printf('%.17g', entropy(v)) from (values ('nan'::float),('nan'::float),('nan'::float),(1.0),(1.0)) t(v)"),
    ),
    content="0.97095059445466858",
  )
}