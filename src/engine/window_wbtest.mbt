///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// The category rather than the message is compared, because that is the part of the error
/// contract the differential harness also compares.
fn window_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => window_render(output)
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// Render a result as one line per row of cells joined by " | ".
fn window_render(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_canonical_string())
      }
      rows.push(cells.join(" | "))
    }
  }
  if rows.length() == 0 {
    "(no rows)"
  } else {
    rows.join("\n")
  }
}

///|
/// The fixture the window tests share: a table whose `arg` values are all distinct, and a small
/// two-partition table for PARTITION BY.
fn window_fixture() -> Database {
  let db = Database::new()
  ignore(db.execute("create table t1 (val varchar, arg int)"))
  ignore(
    db.execute(
      "insert into t1 values ('a', 2), ('a', 1), ('b', 5), ('b', 4), ('a', 3), ('b', 6)",
    ),
  )
  ignore(db.execute("create table parts (g int, x int)"))
  ignore(
    db.execute("insert into parts values (1, 10), (1, 20), (2, 5), (2, 7)"),
  )
  db
}

///|
/// `row_number() OVER (ORDER BY ...)` numbers rows in the window's ordering.
///
/// Every expectation in this file was recorded from libduckdb 2.0.1, never from this engine.
test "window: row_number follows the window ordering" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select arg, row_number() over (order by arg) as rid from t1 order by arg",
    ),
    content="1 | 1\n2 | 2\n3 | 3\n4 | 4\n5 | 5\n6 | 6",
  )
  inspect(
    window_run(
      db, "select arg, row_number() over (order by arg desc) as rid from t1 order by arg",
    ),
    content="1 | 6\n2 | 5\n3 | 4\n4 | 3\n5 | 2\n6 | 1",
  )
  // Several keys, in priority order, with DESC on the first only.
  inspect(
    window_run(
      db, "select x, y, row_number() over (order by x desc, y) as rid from (values (1, 10), (2, 20), (2, 5)) t(x, y) order by x desc, y",
    ),
    content="2 | 5 | 1\n2 | 20 | 2\n1 | 10 | 3",
  )
  // NULLs sort LAST by default in both directions, the same rule the query's own ORDER BY uses.
  inspect(
    window_run(
      db, "select x, row_number() over (order by x) as rid from (values (null), (1), (2)) t(x) order by x",
    ),
    content="1 | 1\n2 | 2\nNULL | 3",
  )
}

///|
/// `ntile(n)` splits a partition into n buckets, the first `total % n` one row larger.
///
/// Every expectation here was recorded from libduckdb 2.0.1. The uneven cases are the ones that
/// separate DuckDB's rule from `position * n / total + 1`: 6 rows in 4 buckets answer
/// 1,1,2,2,3,4 (not 1,1,2,3,3,4) and 7 rows in 3 buckets answer 1,1,1,2,2,3,3.
test "window: ntile follows DuckDB's bucket rule" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, ntile(2) over (order by i) from range(5) t(i) order by i",
    ),
    content="0 | 1\n1 | 1\n2 | 1\n3 | 2\n4 | 2",
  )
  // 6 rows do not divide evenly into 4 buckets: the first two hold 2 rows each.
  inspect(
    window_run(
      db, "select i, ntile(4) over (order by i) from range(6) t(i) order by i",
    ),
    content="0 | 1\n1 | 1\n2 | 2\n3 | 2\n4 | 3\n5 | 4",
  )
  inspect(
    window_run(
      db, "select i, ntile(3) over (order by i) from range(7) t(i) order by i",
    ),
    content="0 | 1\n1 | 1\n2 | 1\n3 | 2\n4 | 2\n5 | 3\n6 | 3",
  )
  // More buckets than rows: each row gets its own bucket, and no number exceeds the partition.
  inspect(
    window_run(
      db, "select i, ntile(1000) over (order by i) from range(4) t(i) order by i",
    ),
    content="0 | 1\n1 | 2\n2 | 3\n3 | 4",
  )
  inspect(
    window_run(
      db, "select i, ntile(1) over (order by i) from range(4) t(i) order by i",
    ),
    content="0 | 1\n1 | 1\n2 | 1\n3 | 1",
  )
}

///|
/// `ntile`'s bucket count is evaluated PER ROW, as DuckDB evaluates it: a NULL count answers
/// NULL for that row, and a count below 1 is an invalid-input error rather than a guessed bucket.
test "window: ntile argument is evaluated per row" {
  let db = window_fixture()
  // Each row's own count decides its bucket, which is why the answers are 1,1,2,3,5; a
  // constant-count implementation would answer 1,1,1,1,1.
  inspect(
    window_run(
      db, "select i, ntile(i + 1) over (order by i) from range(5) t(i) order by i",
    ),
    content="0 | 1\n1 | 1\n2 | 2\n3 | 3\n4 | 5",
  )
  inspect(
    window_run(
      db, "select i, ntile(null) over (order by i) from range(3) t(i) order by i",
    ),
    content="0 | NULL\n1 | NULL\n2 | NULL",
  )
  inspect(
    window_run(db, "select i, ntile(0) over (order by i) from range(3) t(i)"),
    content="ERROR[invalid_input]",
  )
  inspect(
    window_run(db, "select i, ntile(-2) over (order by i) from range(3) t(i)"),
    content="ERROR[invalid_input]",
  )
  // A non-integer bucket count and wrong arity are refused rather than cast or read past.
  inspect(
    window_run(db, "select i, ntile(1.5) over (order by i) from range(3) t(i)"),
    content="ERROR[not_supported]",
  )
  inspect(
    window_run(db, "select ntile() over (order by i) from range(3) t(i)"),
    content="ERROR[parser]",
  )
  inspect(
    window_run(db, "select ntile(1, 2) over (order by i) from range(3) t(i)"),
    content="ERROR[parser]",
  )
}

///|
/// `ntile` restarts per partition, keeps input order for ties, and IGNORES a frame clause: a
/// bucket is a rank, so no frame can change it, and DuckDB answers a framed ntile the same as an
/// unframed one (checked against 2.0.1 for ROWS and RANGE).
test "window: ntile partitions, ties and frames" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select g, i, ntile(2) over (partition by g order by i) from (values (1,1),(1,2),(1,3),(2,10),(2,20)) t(g,i) order by g, i",
    ),
    content="1 | 1 | 1\n1 | 2 | 1\n1 | 3 | 2\n2 | 10 | 1\n2 | 20 | 2",
  )
  // Ties keep input order, the same stable rule the frame tests state.
  inspect(
    window_run(
      db, "select i, ntile(2) over (order by k) from (values (1,5),(2,5),(3,5),(4,5)) t(i,k) order by i",
    ),
    content="1 | 1\n2 | 1\n3 | 2\n4 | 2",
  )
  inspect(
    window_run(
      db, "select i, ntile(2) over (order by i nulls first) from (values (1),(null),(2)) t(i) order by i nulls first",
    ),
    content="NULL | 1\n1 | 1\n2 | 2",
  )
  inspect(
    window_run(
      db, "select i, ntile(2) over (order by i rows between 1 preceding and current row) from range(5) t(i) order by i",
    ),
    content="0 | 1\n1 | 1\n2 | 1\n3 | 2\n4 | 2",
  )
  inspect(
    window_run(
      db, "select i, ntile(2) over (order by i range between unbounded preceding and current row) from range(5) t(i) order by i",
    ),
    content="0 | 1\n1 | 1\n2 | 1\n3 | 2\n4 | 2",
  )
  // Frame validation now lives in the aggregate branch, the only reader: a ranking function
  // carries and ignores any frame, which is what DuckDB does for row_number too.
  inspect(
    window_run(
      db, "select i, row_number() over (order by i range between unbounded preceding and current row) from range(3) t(i) order by i",
    ),
    content="0 | 1\n1 | 2\n2 | 3",
  )
  // The reference path applies the same invalid-input rule.
  match
    db.execute_reference("select ntile(0) over (order by i) from range(3) t(i)") {
    Ok(_) => fail("ntile(0) must not answer a bucket")
    Err(error) => inspect(error.category() is InvalidInput, content="true")
  }
}

///|
/// `PARTITION BY` restarts the window in each partition, and a partition's edges -- not the
/// relation's -- decide where a frame is clipped.
test "window: partitions are independent windows" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select g, x, row_number() over (partition by g order by x) as rn from parts order by g, x",
    ),
    content="1 | 10 | 1\n1 | 20 | 2\n2 | 5 | 1\n2 | 7 | 2",
  )
  inspect(
    window_run(
      db, "select g, x, sum(x) over (partition by g order by x rows between unbounded preceding and current row) as s from parts order by g, x",
    ),
    content="1 | 10 | 10\n1 | 20 | 30\n2 | 5 | 5\n2 | 7 | 12",
  )
  // A frame of one row before and after is clipped at each partition's edges: row 10 of
  // partition 1 has no preceding row, and row 7 of partition 2 has no following row.
  inspect(
    window_run(
      db, "select g, x, min(x) over (partition by g order by x rows between 1 preceding and 1 following) as m from parts order by g, x",
    ),
    content="1 | 10 | 10\n1 | 20 | 10\n2 | 5 | 5\n2 | 7 | 5",
  )
  // Two partition keys, and a NULL key groups with itself.
  inspect(
    window_run(
      db, "select k, n, count(*) over (partition by k order by n rows between unbounded preceding and unbounded following) as c from (values (1, 'a'), (1, 'b'), (null, 'c'), (null, 'd')) t(k, n) order by n",
    ),
    content="1 | a | 2\n1 | b | 2\nNULL | c | 2\nNULL | d | 2",
  )
}

///|
/// A frame is a POSITION range around the current row, clipped by the partition; the aggregate
/// then reads the rows the frame selected.
test "window: frame bounds and clipping" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, count(*) over (order by i rows between 2 preceding and 2 following exclude current row) as c from range(10) t(i) order by i",
    ),
    content="0 | 2\n1 | 3\n2 | 4\n3 | 4\n4 | 4\n5 | 4\n6 | 4\n7 | 4\n8 | 3\n9 | 2",
  )
  // UNBOUNDED on either side is the partition edge, not the relation's.
  inspect(
    window_run(
      db, "select i, count(*) over (order by i rows between unbounded preceding and unbounded following) as c from range(4) t(i) order by i",
    ),
    content="0 | 4\n1 | 4\n2 | 4\n3 | 4",
  )
  // A frame entirely past the end of the partition is EMPTY: count is 0 and sum is NULL, which
  // is SQL's empty-set answer, not zero.
  inspect(
    window_run(
      db, "select i, count(*) over (order by i rows between 5 following and 10 following) as c, sum(i) over (order by i rows between 5 following and 10 following) as s from range(3) t(i) order by i",
    ),
    content="0 | 0 | NULL\n1 | 0 | NULL\n2 | 0 | NULL",
  )
  // A frame may END before it starts; DuckDB answers it with an empty frame rather than an
  // error, and so does this.
  inspect(
    window_run(
      db, "select i, count(*) over (order by i rows between 1 preceding and 2 preceding) as c from range(4) t(i) order by i",
    ),
    content="0 | 0\n1 | 0\n2 | 0\n3 | 0",
  )
  // The one-bound shorthand is "from that bound to CURRENT ROW".
  inspect(
    window_run(
      db, "select i, sum(i) over (order by i rows unbounded preceding) as s from (values (1, 10), (2, 20), (3, 30)) t(i, x) order by i",
    ),
    content="1 | 1\n2 | 3\n3 | 6",
  )
}

///|
/// Ties in the window's ORDER BY.
///
/// A ROWS frame counts rows, so which of two tied rows comes first decides the answer. This
/// engine sorts STABLY, so ties keep input order; DuckDB 2.0.1 answers these same rows the same
/// way, and the numbers below were recorded from it. SQL itself leaves the tie order
/// unspecified, which is why this is one test with a stated rule rather than an accident.
test "window: ties keep input order" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, k, sum(k) over (order by k rows between unbounded preceding and current row) as s from (values (0, 1), (1, 1), (2, 2)) t(i, k) order by i",
    ),
    content="0 | 1 | 1\n1 | 1 | 2\n2 | 2 | 4",
  )
  inspect(
    window_run(
      db, "select i, k, count(*) over (order by k rows between 1 preceding and 1 following) as c from (values (0, 1), (1, 1), (2, 2)) t(i, k) order by i",
    ),
    content="0 | 1 | 2\n1 | 1 | 3\n2 | 2 | 2",
  )
  inspect(
    window_run(
      db, "select i, k, sum(k) over (order by k rows between 1 preceding and 1 following) as s from (values (0, 1), (1, 1), (2, 2)) t(i, k) order by i",
    ),
    content="0 | 1 | 2\n1 | 1 | 4\n2 | 2 | 3",
  )
}

///|
/// NULL handling: a NULL argument is not counted, and a frame whose rows are all NULL has no
/// non-NULL value to sum, so SUM is NULL while COUNT(*) still counts the rows.
test "window: NULLs inside a frame" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, x, sum(x) over (order by i rows between 2 preceding and current row) as s, count(x) over (order by i rows between 2 preceding and current row) as c from (values (0, 10), (1, 20), (2, null), (3, 40)) t(i, x) order by i",
    ),
    content="0 | 10 | 10 | 1\n1 | 20 | 30 | 2\n2 | NULL | 30 | 2\n3 | 40 | 60 | 2",
  )
  inspect(
    window_run(
      db, "select i, x, sum(x) over (order by i rows between current row and current row) as s from (values (0, null), (1, 5)) t(i, x) order by i",
    ),
    content="0 | NULL | NULL\n1 | 5 | 5",
  )
}

///|
/// `EXCLUDE CURRENT ROW` removes exactly the row being computed from its own frame.
test "window: EXCLUDE CURRENT ROW" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, count(*) over (order by i rows between 1 preceding and 1 following exclude current row) as c from range(3) t(i) order by i",
    ),
    content="0 | 1\n1 | 2\n2 | 1",
  )
  // EXCLUDE NO OTHERS is the default, spelled out: it must agree with writing nothing.
  inspect(
    window_run(
      db, "select i, count(*) over (order by i rows between 1 preceding and 1 following exclude no others) as c from range(3) t(i) order by i",
    ),
    content="0 | 2\n1 | 3\n2 | 2",
  )
  // The exclusion is applied to the frame's POSITIONS, so a single-row frame becomes empty.
  inspect(
    window_run(
      db, "select i, count(*) over (order by i rows between current row and current row exclude current row) as c from range(3) t(i) order by i",
    ),
    content="0 | 0\n1 | 0\n2 | 0",
  )
}

///|
/// `FILTER` removes rows from the aggregate's input, after the frame has chosen positions.
test "window: FILTER" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, sum(x) filter (where x > 10) over (order by i rows between 1 preceding and 1 following) as s from (values (1, 10), (2, 20), (3, 30)) t(i, x) order by i",
    ),
    content="1 | 20\n2 | 50\n3 | 50",
  )
  // A filter that no row in the frame passes leaves COUNT(*) at 0 and SUM at NULL.
  inspect(
    window_run(
      db, "select i, count(*) filter (where x > 100) over (order by i rows between 1 preceding and 1 following) as c, sum(x) filter (where x > 100) over (order by i rows between 1 preceding and 1 following) as s from (values (1, 10), (2, 20)) t(i, x) order by i",
    ),
    content="1 | 0 | NULL\n2 | 0 | NULL",
  )
}

///|
/// The two corpus statements that needed windows, end to end.
test "window: the corpus statements" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "SELECT list(rs.val) FROM (SELECT val, arg, row_number() OVER (ORDER BY arg DESC) as rid FROM t1 ORDER BY val) as rs WHERE rid < 4;",
    ),
    content="[b, b, b]",
  )
  // sum(c) = 12 for the EXCLUDE CURRENT ROW frame over range(10); libduckdb 2.0.1 answers 12.
  inspect(
    window_run(
      db, "SELECT sum(c) FROM ( SELECT count(*) FILTER (WHERE i % 3 = 0) OVER ( ORDER BY i ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW ) AS c FROM range(10) t(i) );",
    ),
    content="12",
  )
}

///|
/// A window function adds a column; it does not reorder the relation.
///
/// This is a deliberate, documented difference from DuckDB, whose window operator happens to
/// emit rows in the window's ordering. Row order without an ORDER BY carries no SQL guarantee,
/// and the statement this engine's corpus exercises sorts its result explicitly, so the engine
/// keeps the input order instead of copying an implementation artifact.
test "window: row order is the input order, not the window ordering" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select val, row_number() over (order by arg desc) as rid from t1",
    ),
    content="a | 5\na | 6\nb | 2\nb | 3\na | 4\nb | 1",
  )
}

///|
/// Everything outside the implemented window subset is refused BY NAME, never computed over a
/// frame, a partition or a mode the engine did not apply.
test "window: the unimplemented surface is refused by name" {
  let db = window_fixture()
  let refused : Array[String] = [
    // GROUPS is a frame MODE this engine does not implement, and RANGE is implemented only for
    // the interval that ends at the current row's peer group (see the test below); a RANGE
    // bound that adds or subtracts a VALUE is still refused by name.
    "select i, count(*) over (order by i range between 1 preceding and current row) from range(3) t(i)",
    "select i, count(*) over (order by i groups between 1 preceding and current row) from range(3) t(i)",
    // EXCLUDE GROUP and EXCLUDE TIES also need peer groups.
     "select i, count(*) over (order by i rows between 1 preceding and current row exclude group) from range(3) t(i)",
    "select i, count(*) over (order by i rows between 1 preceding and current row exclude ties) from range(3) t(i)",
    // A frame without an ORDER BY would count rows in an arbitrary scan order.
     "select i, sum(i) over (rows between 1 preceding and current row) from range(3) t(i)",
    // Functions that step through the window order need it.
     "select row_number() over () from t1", "select i, lag(i) over () from range(3) t(i)",
    // Functions that are not implemented as windows.
     "select arg_max(arg, arg) over (order by arg rows between 1 preceding and current row) from t1",
    // FILTER still has one unimplemented position: a function that reads no rows has nothing to
    // filter, and this engine refuses the clause there by name instead of ignoring it.
     "select ntile(2) filter (where arg > 1) over (order by arg) from t1",
    // A window is not a per-row scalar.
     "select arg from t1 where row_number() over (order by arg) = 1",
    // unnest changes the number of rows a window would read.
     "select unnest([1, 2]), row_number() over (order by arg) from t1",
  ]
  for sql in refused {
    inspect(window_run(db, sql), content="ERROR[not_supported]")
  }
}

///|
/// A window over a column the grouping does not provide is a REJECTION, not a missing feature:
/// DuckDB rejects these too, which is why the corpus records them as `statement error`.
test "window: a grouped window over an ungrouped column is rejected" {
  let db = window_fixture()
  let rejected : Array[String] = [
    "select arg, row_number() over (order by arg), count(*) from t1", "select arg, rank() over (order by arg) from t1 group by all",
    "select arg, sum(arg) as s, lag(sum(arg)) over (order by arg) from t1 group by all",
    "select arg, sum(arg) over () from t1 group by all",
  ]
  for sql in rejected {
    inspect(window_run(db, sql), content="ERROR[binder]")
  }
}

///|
/// The ranking family: rank and dense_rank count peer groups, percent_rank and cume_dist scale
/// those counts by the partition size. Every number was recorded from libduckdb 2.0.1.
test "window: the ranking family follows ties and NULLs" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, t, rank() over (order by t) as r, dense_rank() over (order by t) as d, percent_rank() over (order by t) as p, cume_dist() over (order by t) as c from (values (1, 10), (2, 20), (3, 20), (4, 30), (5, null)) v(i, t) order by i",
    ),
    content="1 | 10 | 1 | 1 | 0 | 0.2\n2 | 20 | 2 | 2 | 0.25 | 0.6\n3 | 20 | 2 | 2 | 0.25 | 0.6\n4 | 30 | 4 | 3 | 0.75 | 0.8\n5 | NULL | 5 | 4 | 1 | 1",
  )
  // Without an ORDER BY every row is a peer, so every rank is 1 and cume_dist is 1.
  inspect(
    window_run(
      db, "select i, rank() over () as r, dense_rank() over () as d, percent_rank() over () as p, cume_dist() over () as c from range(3) t(i) order by i",
    ),
    content="0 | 1 | 1 | 0 | 1\n1 | 1 | 1 | 0 | 1\n2 | 1 | 1 | 0 | 1",
  )
  // Partition-relative, ties share a peer group, and the frame clause is ignored by definition.
  inspect(
    window_run(
      db, "select g, i, rank() over (partition by g order by i rows between 1 preceding and current row) as r, cume_dist() over (partition by g order by i) as c from (values (1, 10), (1, 20), (1, 30), (2, 5), (2, 5)) t(g, i) order by g, i",
    ),
    content="1 | 10 | 1 | 0.3333333333333333\n1 | 20 | 2 | 0.6666666666666666\n1 | 30 | 3 | 1\n2 | 5 | 1 | 1\n2 | 5 | 1 | 1",
  )
  // A one-row partition answers percent_rank 0 rather than dividing by zero.
  inspect(
    window_run(
      db, "select g, percent_rank() over (partition by g order by i) as p, cume_dist() over (partition by g order by i) as c from (values (1, 10), (2, 5)) t(g, i) order by g",
    ),
    content="1 | 0 | 1\n2 | 0 | 1",
  )
}

///|
/// lag and lead read the row at a per-row offset inside the partition; outside it the result is
/// the default (CAST to the argument type) or NULL. Recorded from libduckdb 2.0.1.
test "window: lag and lead" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select i, x, lag(x) over (order by i) as l, lead(x) over (order by i) as d from (values (1, 10), (2, 20), (3, 30)) t(i, x) order by i",
    ),
    content="1 | 10 | NULL | 20\n2 | 20 | 10 | 30\n3 | 30 | 20 | NULL",
  )
  inspect(
    window_run(
      db, "select i, lag(x, 2) over (order by i) as l, lead(x, 2) over (order by i) as d from (values (1, 10), (2, 20), (3, 30)) t(i, x) order by i",
    ),
    content="1 | NULL | 30\n2 | NULL | NULL\n3 | 10 | NULL",
  )
  // A negative offset reverses the direction.
  inspect(
    window_run(
      db, "select i, lag(x, -1) over (order by i) as l, lead(x, -1) over (order by i) as d from (values (1, 10), (2, 20), (3, 30)) t(i, x) order by i",
    ),
    content="1 | 20 | NULL\n2 | 30 | 10\n3 | NULL | 20",
  )
  // The default fills only the out-of-partition rows, and an offset of 0 reads the row itself.
  inspect(
    window_run(
      db, "select i, lag(x, 1, -1) over (order by i) as l, lead(x, 1, -1) over (order by i) as d from (values (1, 10), (2, 20), (3, 30)) t(i, x) order by i",
    ),
    content="1 | -1 | 20\n2 | 10 | 30\n3 | 20 | -1",
  )
  inspect(
    window_run(
      db, "select i, lag(x, 0) over (order by i) as l, lead(x, 0) over (order by i) as d from (values (1, 10), (2, 20)) t(i, x) order by i",
    ),
    content="1 | 10 | 10\n2 | 20 | 20",
  )
  // A NULL offset answers NULL even when a default is written; the default is CAST to the
  // argument type, so 0.5 becomes 1 for an INTEGER column.
  inspect(
    window_run(
      db, "select i, lag(x, null, 99) over (order by i) as l from (values (1, 10), (2, 20)) t(i, x) order by i",
    ),
    content="1 | NULL\n2 | NULL",
  )
  inspect(
    window_run(
      db, "select i, lag(x, 1, 0.5) over (order by i) as l from (values (1, 10), (2, 20)) t(i, x) order by i",
    ),
    content="1 | 1\n2 | 10",
  )
  // The offset is evaluated per row, and each partition restarts the walk.
  inspect(
    window_run(
      db, "select g, i, lag(x, i - 1) over (partition by g order by i) as l from (values (1, 1, 10), (1, 2, 20), (2, 1, 30), (2, 2, 40)) t(g, i, x) order by g, i",
    ),
    content="1 | 1 | 10\n1 | 2 | 10\n2 | 1 | 30\n2 | 2 | 30",
  )
}

///|
/// fill interpolates NULLs linearly between the surrounding non-NULL values, using the single
/// ORDER BY value as x. Every expectation was recorded from libduckdb 2.0.1.
test "window: fill interpolates and extrapolates" {
  let db = window_fixture()
  // Inside [0, 1] the integral path truncates: 10/3 is 3 and 20/3 is 6, not 3 and 7.
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (1, 0), (2, null), (3, null), (4, 10)) t(i, x) order by i",
    ),
    content="1 | 0\n2 | 3\n3 | 6\n4 | 10",
  )
  // A trailing gap extrapolates from the last TWO anchors, so the slope can round up.
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (1, 0), (4, 10), (5, null), (6, null)) t(i, x) order by i",
    ),
    content="1 | 0\n4 | 10\n5 | 13\n6 | 17",
  )
  // A leading gap extrapolates BACKWARDS from the first two anchors.
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (1, null), (3, 10), (5, 20)) t(i, x) order by i",
    ),
    content="1 | 0\n3 | 10\n5 | 20",
  )
  // One anchor fills every gap; a tie in x uses the first anchor as the lower endpoint.
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (1, 5), (2, null), (3, null)) t(i, x) order by i",
    ),
    content="1 | 5\n2 | 5\n3 | 5",
  )
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (1, 0), (2, null), (2, null), (4, 8)) t(i, x) order by i",
    ),
    content="1 | 0\n2 | 2\n2 | 2\n4 | 8",
  )
  // A NULL ordering value is not a coordinate: that row keeps its value, and the scan cannot
  // cross it, so the row after it copies the last anchor before the gap.
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (1, 0), (null, 5), (3, null)) t(i, x) order by i",
    ),
    content="1 | 0\n3 | 0\nNULL | 5",
  )
  // The three HUGEINT corpus shapes: the interpolated value lands on the minimum, and the
  // last one overflows the checked 128-bit addition instead of wrapping.
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (1, 0::HUGEINT), (2, '-85070591730234615865843651857942052864'::HUGEINT), (3, null)) t(i, x) order by i",
    ),
    content="1 | 0\n2 | -85070591730234615865843651857942052864\n3 | -170141183460469231731687303715884105728",
  )
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (0::BIGINT, '-170141183460469231731687303715884105728'::HUGEINT), (1, null), (4611686018427387904, '170141183460469231731687303715884105727'::HUGEINT)) t(i, x) order by i",
    ),
    content="0 | -170141183460469231731687303715884105728\n1 | -170141183460469231731687303715884105728\n4611686018427387904 | 170141183460469231731687303715884105727",
  )
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i) from (values (0::BIGINT, -1::HUGEINT), (18014398509481983, null), (18014398509481984, '-170141183460469231731687303715884105728'::HUGEINT)) t(i, x) order by i",
    ),
    content="ERROR[invalid_input]",
  )
  // DOUBLE is interpolated in floating point and cast back here so the text is exact.
  inspect(
    window_run(
      db, "select i, fill(x) over (order by i)::BIGINT from (values (1.0::DOUBLE, 0.0::DOUBLE), (3.0::DOUBLE, null), (5.0::DOUBLE, 8.0::DOUBLE)) t(i, x) order by i",
    ),
    content="1 | 0\n3 | 4\n5 | 8",
  )
  // FILL needs exactly one ORDER BY expression, and a type that supports subtraction.
  inspect(
    window_run(db, "select fill(x) over () from (values (1)) t(x)"),
    content="ERROR[binder]",
  )
  inspect(
    window_run(
      db, "select fill(x) over (order by i, x) from (values (1, 2)) t(i, x)",
    ),
    content="ERROR[binder]",
  )
  inspect(
    window_run(
      db, "select fill(x) over (order by i) from (values (1, 'a')) t(i, x)",
    ),
    content="ERROR[binder]",
  )
}

///|
/// A grouped query with a window: DuckDB evaluates windows AFTER grouping, over the grouped
/// rows, and GROUP BY ALL infers its keys from the select list. Every expectation is from 2.0.1.
test "window: windows over grouped rows" {
  let db = window_fixture()
  ignore(db.execute("create table gt (g int, v int)"))
  ignore(
    db.execute(
      "insert into gt values (0, 0), (0, 3), (0, 6), (0, 9), (1, 1), (1, 4), (1, 7), (2, 2), (2, 5), (2, 8)",
    ),
  )
  // The window sees the three grouped rows, not the ten input rows.
  inspect(
    window_run(
      db, "select g, sum(sum(v)) over () from gt group by all order by g",
    ),
    content="0 | 45\n1 | 45\n2 | 45",
  )
  inspect(
    window_run(db, "select g, count(*) over () from gt group by all order by g"),
    content="0 | 3\n1 | 3\n2 | 3",
  )
  // A window ORDER BY may name an aggregate; it is computed once per group and the window then
  // ranks the grouped rows by it.
  inspect(
    window_run(
      db, "select g, sum(v), rank() over (order by sum(v)) from gt group by all order by g",
    ),
    content="0 | 18 | 3\n1 | 12 | 1\n2 | 15 | 2",
  )
  inspect(
    window_run(
      db, "select g, sum(v), lag(sum(v), 1, 0) over (order by sum(v)) from gt group by all order by g",
    ),
    content="0 | 18 | 15\n1 | 12 | 0\n2 | 15 | 12",
  )
  // An explicit group key is a legal operand of a window clause.
  inspect(
    window_run(
      db, "select g, rank() over (order by g) from gt group by g order by g",
    ),
    content="0 | 1\n1 | 2\n2 | 3",
  )
  // Without GROUP BY, an aggregate inside a window still forces the implicit single group.
  inspect(window_run(db, "select sum(sum(v)) over () from gt"), content="45")
  // A group key written as an expression is still a group key.
  inspect(
    window_run(db, "select g + 1, count(*) from gt group by all order by 1"),
    content="1 | 4\n2 | 3\n3 | 3",
  )
}

///|
/// The frame bounds DuckDB rejects at parse time are rejected here with the same reading.
test "window: impossible frame bounds are parse errors" {
  let db = window_fixture()
  let rejected : Array[String] = [
    "select count(*) over (order by i rows between 1 following and 1 preceding) from range(3) t(i)",
    "select count(*) over (order by i rows between current row and 1 preceding) from range(3) t(i)",
    "select count(*) over (order by i rows between 1 following and current row) from range(3) t(i)",
    "select count(*) over (order by i rows unbounded following) from range(3) t(i)",
    "select count(*) over (order by i rows between unbounded preceding and unbounded preceding) from range(3) t(i)",
  ]
  for sql in rejected {
    inspect(window_run(db, sql), content="ERROR[parser]")
  }
}

///|
/// The plan path and the reference path must answer a window query identically.
///
/// The window operator itself is shared, deliberately and like `execute_aggregate`: two
/// implementations of one frame rule would be two answers. What this compares is the wiring --
/// the window is computed over the reference path's own relation, from its own FROM/WHERE, and
/// the two routes must agree on every row.
test "window: both execution paths agree" {
  let db = window_fixture()
  let queries : Array[String] = [
    "select arg, row_number() over (order by arg) as rid from t1 order by arg", "select arg, row_number() over (order by arg desc, val) as rid from t1 order by arg",
    "select g, x, row_number() over (partition by g order by x) as rn from parts order by g, x",
    "select g, x, sum(x) over (partition by g order by x rows between 1 preceding and 1 following) as s from parts order by g, x",
    "select i, count(*) filter (where i % 2 = 0) over (order by i rows between 2 preceding and 2 following exclude current row) as c from range(6) t(i) order by i",
    "select list(val) from (select val, row_number() over (order by arg desc) as rid from t1 order by val) as rs where rid < 4",
    "select i, ntile(2) over (order by i) from range(5) t(i) order by i", "select i, ntile(4) over (order by i) from range(6) t(i) order by i",
    "select i, ntile(3) over (order by i) from range(7) t(i) order by i", "select i, ntile(1000) over (order by i) from range(4) t(i) order by i",
    "select i, ntile(i + 1) over (order by i) from range(5) t(i) order by i", "select i, ntile(null) over (order by i) from range(3) t(i) order by i",
    "select g, i, ntile(2) over (partition by g order by i) from (values (1,1),(1,2),(1,3),(2,10),(2,20)) t(g,i) order by g, i",
    "select i, ntile(2) over (order by i rows between 1 preceding and current row) from range(5) t(i) order by i",
    // The functions added with the ranking/positional/fill extension, on both routes.
     "select i, rank() over (order by i) as r, dense_rank() over (order by i) as d, percent_rank() over (order by i) as p, cume_dist() over (order by i) as c from range(5) t(i) order by i",
    "select i, lag(i, 2, -1) over (order by i) as l, lead(i, 1) over (order by i) as d from range(5) t(i) order by i",
    "select i, fill(x) over (order by i) from (values (1, 0), (2, null), (4, 8)) t(i, x) order by i",
    "select g, sum(v), rank() over (order by sum(v)) from (values (0, 1), (0, 2), (1, 5)) t(g, v) group by all order by g",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => window_render(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => window_render(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
}

///|
/// The fixture at a chosen vector size, for the chunk-size independence check.
fn window_fixture_at(vector_size : Int32) -> Database {
  let db = Database::with_vector_size(vector_size)
  ignore(db.execute("create table parts (g int, x int)"))
  ignore(
    db.execute("insert into parts values (1, 10), (1, 20), (2, 5), (2, 7)"),
  )
  ignore(db.execute("create table t1 (val varchar, arg int)"))
  ignore(
    db.execute(
      "insert into t1 values ('a', 2), ('a', 1), ('b', 5), ('b', 4), ('a', 3), ('b', 6)",
    ),
  )
  db
}

///|
/// A chunk boundary must never be observable in a window result.
///
/// A window is computed over the whole relation before the result is chunked, so the chunk size
/// is a delivery detail. This checks it, because a window operator is exactly the kind of thing
/// that could accidentally read one batch instead of the whole input -- and a frame that saw
/// only part of its partition would produce a confident wrong number.
test "window: the answer does not depend on the chunk size" {
  let queries : Array[String] = [
    "select g, x, row_number() over (partition by g order by x) as rn from parts order by g, x",
    "select g, x, sum(x) over (partition by g order by x rows between unbounded preceding and current row) as s from parts order by g, x",
    "select i, count(*) over (order by i rows between 2 preceding and 2 following exclude current row) as c from range(10) t(i) order by i",
    "select i, ntile(3) over (order by i) from range(10) t(i) order by i", "select i, ntile(4) over (order by i) from range(11) t(i) order by i",
    "select val, row_number() over (order by arg desc) as rid from t1", "SELECT sum(c) FROM ( SELECT count(*) FILTER (WHERE i % 3 = 0) OVER ( ORDER BY i ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW ) AS c FROM range(10) t(i) );",
    "select i, rank() over (order by i) as r, cume_dist() over (order by i) as c from range(10) t(i) order by i",
    "select i, lag(i, 3, -1) over (order by i) as l from range(10) t(i) order by i",
    "select i, fill(x) over (order by i) from (values (1, 0), (2, null), (4, 8)) t(i, x) order by i",
    "select g, sum(v), rank() over (order by sum(v)) from (values (0, 1), (0, 2), (1, 5)) t(g, v) group by all order by g",
  ]
  for sql in queries {
    let reference = window_run(window_fixture_at(2048), sql)
    for size in [1, 2, 3, 5] {
      inspect(window_run(window_fixture_at(size), sql), content=reference)
    }
  }
}

///|
/// The streaming route delivers a window result in chunks without changing it.
///
/// A window is a blocking operator, so the pull-based path computes it once through the plan and
/// then emits the result; this checks that the two delivery routes agree row for row.
test "window: streaming delivers the same rows" {
  let db = window_fixture()
  let sql = "select g, x, sum(x) over (partition by g order by x rows between unbounded preceding and current row) as s, row_number() over (partition by g order by x) as rn from parts"
  let streamed = match db.stream(sql) {
    Ok(stream) => {
      let rows : Array[String] = []
      let mut going = true
      while going {
        match stream.next_chunk() {
          Some(chunk) =>
            for r = 0; r < chunk.row_count; r = r + 1 {
              let cells : Array[String] = []
              for c = 0; c < chunk.columns.length(); c = c + 1 {
                cells.push(chunk.value_at(r, c).to_canonical_string())
              }
              rows.push(cells.join(" | "))
            }
          None => going = false
        }
      }
      rows.join("\n")
    }
    Err(error) => fail("stream failed: " + error.message())
  }

  inspect(streamed, content=window_run(db, sql))
}

///|
/// `approx_top_k(value, k) OVER (...)` stays refused, but the binder validates `k` first.
///
/// DuckDB binds the aggregate's arguments -- including the rule that `k` must be constant --
/// before it plans the window, so a non-constant `k` is a Binder error for this statement and
/// this engine now reports the same rejection instead of a window-shape refusal. A constant
/// `k` still reaches the named refusal, because the two-argument window aggregate itself is not
/// implemented and the sketch's values are not this engine's contract.
test "window: approx_top_k validates k like the aggregate form" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "select arg, approx_top_k(val, arg) over (order by arg) from t1",
    ),
    content="ERROR[binder]",
  )
  match db.execute("select approx_top_k(val, 2) over (order by arg) from t1") {
    Ok(_) =>
      fail("a two-argument window aggregate must be refused, not answered")
    Err(error) => {
      inspect(error.category() is NotSupported, content="true")
      inspect(
        error.message().contains("two-argument aggregate as a window function"),
        content="true",
      )
    }
  }
}

///|
/// Window forms of four aggregates the engine already implements: any_value, stddev_pop,
/// product and fsum.
///
/// The four queries at the top are the corpus statements, and the values are the corpus's own
/// 2.0.1-recorded expectations. The extra cases pin the three frame shapes the corpus uses --
/// whole partition, PARTITION BY, and ORDER BY with a ROWS BETWEEN frame -- with exact
/// arithmetic (integers and exact squares), so no rounding rule is being guessed at.
test "window: any_value, stddev_pop, product and fsum over frames" {
  let db = window_fixture()
  inspect(
    window_run(
      db, "SELECT ANY_VALUE(i) OVER (PARTITION BY i) AS a FROM generate_series(1, 5) t(i) ORDER BY ALL",
    ),
    content="1\n2\n3\n4\n5",
  )
  inspect(
    window_run(db, "select stddev_pop(42) over () from range(3)"),
    content=(
      #|0
      #|0
      #|0
    ),
  )
  inspect(
    window_run(
      db, "select product(i) over (partition by i%2) from (values (1), (2), (4), (NULL)) t(i)",
    ),
    content=(
      #|1
      #|8
      #|8
      #|NULL
    ),
  )
  // ORDER BY plus an explicit whole-partition frame: every row reads the same rows, and fsum's
  // compensation turns (1e16, 1, -1e16) into exactly 1 rather than 0 or 2e16.
  inspect(
    window_run(
      db, "select i, fsum(x) over (order by i rows between unbounded preceding and unbounded following) from (values (0, 1e16), (1, 1.0), (2, -1e16)) t(i, x) order by i",
    ),
    content=(
      #|0 | 1
      #|1 | 1
      #|2 | 1
    ),
  )
  // A sliding ROWS frame, clipped at the partition's leading edge.
  inspect(
    window_run(
      db, "select i, product(x) over (order by i rows between 1 preceding and current row) from (values (0, 2.0), (1, 3.0), (2, 4.0)) t(i, x) order by i",
    ),
    content=(
      #|0 | 2
      #|1 | 6
      #|2 | 12
    ),
  )
  inspect(
    window_run(
      db, "select i, fsum(x) over (order by i rows between 1 preceding and current row) from (values (0, 2.0), (1, 3.0), (2, 4.0)) t(i, x) order by i",
    ),
    content=(
      #|0 | 2
      #|1 | 5
      #|2 | 7
    ),
  )
  // An empty frame answers each aggregate's empty-set value: NULL for all four. The bounds
  // `1 PRECEDING AND 2 PRECEDING` end before they start, which is empty for every row.
  inspect(
    window_run(
      db, "select i, any_value(x) over (order by i rows between 1 preceding and 2 preceding), product(x) over (order by i rows between 1 preceding and 2 preceding), fsum(x) over (order by i rows between 1 preceding and 2 preceding), stddev_pop(x) over (order by i rows between 1 preceding and 2 preceding) from (values (0, 2), (1, 3)) t(i, x) order by i",
    ),
    content=(
      #|0 | NULL | NULL | NULL | NULL
      #|1 | NULL | NULL | NULL | NULL
    ),
  )
  // PARTITION BY with exactly computable deviations: (10, 20) has mean 15 and population
  // deviation 5; (5, 5) has deviation 0.
  inspect(
    window_run(
      db, "select g, stddev_pop(x) over (partition by g) from (values (1, 10), (1, 20), (2, 5), (2, 5)) t(g, x) order by g, x",
    ),
    content=(
      #|1 | 5
      #|1 | 5
      #|2 | 0
      #|2 | 0
    ),
  )
  // any_value skips NULLs inside the frame; each of these frames has one non-NULL value, so
  // the answer cannot depend on the order the frame's rows arrive in.
  inspect(
    window_run(
      db, "select i, any_value(x) over (order by i rows between 2 preceding and current row) from (values (0, NULL), (1, 7)) t(i, x) order by i",
    ),
    content="0 | NULL\n1 | 7",
  )
  inspect(
    window_run(
      db, "select g, any_value(x) over (partition by g) from (values (1, 10), (1, 10), (2, 20)) t(g, x) order by g",
    ),
    content="1 | 10\n1 | 10\n2 | 20",
  )
  // any_value has an overload for every type, so a VARCHAR argument binds and answers.
  inspect(
    window_run(
      db, "select any_value(x) over () from (values ('hello'), (NULL)) t(x)",
    ),
    content="hello\nhello",
  )
}

///|
/// The newly windowed aggregates keep the frame rules the older ones already state, and the
/// aggregates this engine does not implement stay refused by name.
///
/// The DEFAULT frame (ORDER BY with no written frame) is one of those shared rules: it is
/// RANGE UNBOUNDED PRECEDING .. the current row's peer group, implemented once for every frame
/// aggregate, so the same query with different aggregate names reads the same rows.
test "window: the newly windowed aggregates keep the same frame rules" {
  let db = window_fixture()
  let refused : Array[String] = [
    // A frame without ORDER BY counts rows in an arbitrary scan order.
    "select i, product(x) over (rows between 1 preceding and current row) from (values (0, 1.0)) t(i, x)",
    // A RANGE bound that offsets by a VALUE is not implemented; EXCLUDE GROUP needs peer groups.
     "select i, stddev_pop(x) over (order by i range between 1 preceding and current row) from (values (0, 1.0)) t(i, x)",
    "select i, any_value(x) over (order by i rows between 1 preceding and current row exclude group) from (values (0, 1.0)) t(i, x)",
    // `mode` over a frame with a tie is ANSWERED now: the first value to reach the maximum in
    // the frame's row order wins, which is the rule the grouped aggregate uses.
  ]
  inspect(
    window_run(db, "select mode(x) over () from (values (1), (2)) t(x)"),
    content="1\n1",
  )
  for sql in refused {
    inspect(window_run(db, sql), content="ERROR[not_supported]")
  }
  // ORDER BY without a written frame is the peer-group default, and every frame aggregate
  // answers it (measured on 2.0.0: both rows of the single peer group read the whole group).
  inspect(
    window_run(
      db, "select i, fsum(x) over (order by i), product(x) over (order by i) from (values (0, 1.0), (0, 2.0)) t(i, x) order by i",
    ),
    content="0 | 3 | 2\n0 | 3 | 2",
  )
  // The argument type is checked by the aggregate's own overload rule, so a VARCHAR
  // product/fsum is the Binder error the grouped form reports, not a NULL this engine invented.
  for
    sql in [
      "select product(x) over () from (values ('hello')) t(x)", "select fsum(x) over () from (values ('hello')) t(x)",
    ] {
    inspect(window_run(db, sql), content="ERROR[binder]")
  }
}

///|
/// MODE as a window aggregate reads the frame's frequencies, exactly as the grouped form reads
/// a group's. Measured on 2.0.0, matching the `mode_rewrite.test` corpus step: a frame whose top
/// count is unique answers that value, and a tie is still refused by name rather than guessed.
test "window: mode reads the frame's frequency buckets" {
  let db = Database::new()
  inspect(
    window_run(
      db, "select i, mode(v) over (order by i rows between 2 preceding and current row)::varchar from (values (1, 'nan'::double), (2, 'nan'::double), (3, 1.0), (4, 1.0), (5, 'nan'::double)) t(i, v) order by i",
    ),
    content=(
      #|1 | nan
      #|2 | nan
      #|3 | nan
      #|4 | 1.0
      #|5 | 1.0
    ),
  )
  // The whole-partition default frame of `OVER ()` is the whole input, so the grouped answer
  // is the windowed one.
  inspect(
    window_run(
      db, "select mode(v) over (), mode(v) over () from (values ('a'), ('a'), ('a'), ('b'), ('b')) t(v) limit 1",
    ),
    content="a | a",
  )
}

///|
/// A window aggregate written with ORDER BY and no frame gets DuckDB's DEFAULT frame:
/// `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, whose END is the current row's PEER
/// GROUP -- every row tied with it on the window's ORDER BY keys.
///
/// Every expectation was measured on libduckdb 2.0.0 and matches the 2.0.1-recorded corpus
/// answer for the flatten case below. The explicit ROWS frame is pinned beside the default,
/// because the two differ exactly at a tie and that difference is the whole peer-group rule.
test "window: the default frame ends at the current row's peer group" {
  let db = Database::new()
  // Ties: rows 2 and 2 are one peer group, so the default frame already holds both of them at
  // the first of the two; the ROWS frame holds one.
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x) from (values (1), (2), (2), (3)) t(x) order by x",
    ),
    content=(
      #|1 | [1]
      #|2 | [1, 2, 2]
      #|2 | [1, 2, 2]
      #|3 | [1, 2, 2, 3]
    ),
  )
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x rows between unbounded preceding and current row) from (values (1), (2), (2), (3)) t(x) order by x",
    ),
    content=(
      #|1 | [1]
      #|2 | [1, 2]
      #|2 | [1, 2, 2]
      #|3 | [1, 2, 2, 3]
    ),
  )
  // The peer rule is a rule over the frame's POSITIONS, not a property of list: sum reads the
  // same peer groups (1 = 1, 5 = 1+2+2, 8 = 1+2+2+3).
  inspect(
    window_run(
      db, "select x, sum(x) over (order by x) from (values (1), (2), (2), (3)) t(x) order by x",
    ),
    content="1 | 1\n2 | 5\n2 | 5\n3 | 8",
  )
  // DESC reverses the window order; the peers are still the rows equal on the key.
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x desc) from (values (1), (2), (2), (3)) t(x) order by x",
    ),
    content=(
      #|1 | [3, 2, 2, 1]
      #|2 | [3, 2, 2]
      #|2 | [3, 2, 2]
      #|3 | [3]
    ),
  )
  // NULLs are peers of each other, and their sort position (last by default, first under
  // NULLS FIRST) decides where the group lands.
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x) from (values (1), (null), (2)) t(x) order by x",
    ),
    content="1 | [1]\n2 | [1, 2]\nNULL | [1, 2, NULL]",
  )
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x nulls first) from (values (1), (null), (2)) t(x) order by x",
    ),
    content="1 | [NULL, 1]\n2 | [NULL, 1, 2]\nNULL | [NULL]",
  )
  // Every ORDER BY key must be EQUAL for two rows to be peers.
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x, x) from (values (1), (2), (2)) t(x) order by x",
    ),
    content="1 | [1]\n2 | [1, 2, 2]\n2 | [1, 2, 2]",
  )
  // The written RANGE prefix is the same interval as the default, so it answers the same rows.
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x range between unbounded preceding and current row) from (values (1), (2), (2), (3)) t(x) order by x",
    ),
    content=(
      #|1 | [1]
      #|2 | [1, 2, 2]
      #|2 | [1, 2, 2]
      #|3 | [1, 2, 2, 3]
    ),
  )
  // EXCLUDE CURRENT ROW removes exactly the row being computed, leaving its peers in the frame;
  // at x = 1 the frame becomes empty, and an empty list group is NULL.
  inspect(
    window_run(
      db, "select x, array_agg(x) over (order by x range between unbounded preceding and current row exclude current row) from (values (1), (2), (2), (3)) t(x) order by x",
    ),
    content="1 | NULL\n2 | [1, 2]\n2 | [1, 2]\n3 | [1, 2, 2]",
  )
  // No ORDER BY: every row is a peer, so the default frame is the WHOLE partition.
  inspect(
    window_run(
      db, "select x, array_agg(x) over () from (values (1), (2)) t(x) order by x",
    ),
    content="1 | [1, 2]\n2 | [1, 2]",
  )
}

///|
/// The corpus step that motivated the window form: `array_agg` over a partitioned, ordered
/// window whose elements are themselves LISTs, so the answer is a LIST of LISTs.
///
/// This is the `flatten.test` statement verbatim, and the rows are its 2.0.1-recorded
/// expectations (the statement is `rowsort`, so the expected rows are a multiset).
test "window: array_agg over a window of LISTs (the flatten corpus case)" {
  let db = Database::new()
  inspect(
    window_run(
      db, "with v_data (col, list) as ( select * FROM (VALUES ('a', [1,2,3]), ('b', [4,5]), ('a', [2,6])) ), v_list_of_lists ( col, list, list_of_lists ) as ( select v.*, array_agg(v.list) over (partition by v.col order by v.list) from v_data v ) select v.*, flatten(v.list_of_lists) from v_list_of_lists v order by v.col, v.list",
    ),
    content=(
      #|a | [1, 2, 3] | [[1, 2, 3]] | [1, 2, 3]
      #|a | [2, 6] | [[1, 2, 3], [2, 6]] | [1, 2, 3, 2, 6]
      #|b | [4, 5] | [[4, 5]] | [4, 5]
    ),
  )
}

///|
/// A `WINDOW w AS (...)` definition is a NAMING device: `OVER w` is exactly the clauses it
/// abbreviates, and the parser substitutes them into the call.
///
/// Every expectation below is libduckdb 2.0.1's answer, measured never produced by this engine.
test "window: a named WINDOW clause entry is the clauses it names" {
  let db = Database::new()
  ignore(window_run(db, "create table nw (i integer, k integer, v integer)"))
  ignore(
    window_run(db, "insert into nw values (1, 1, 10), (2, 1, 20), (3, 2, 30)"),
  )
  // The corpus shape: the definition carries the frame, the call carries the name.
  inspect(
    window_run(
      db, "select i, sum(v) over w from nw window w as (partition by k order by i rows between unbounded preceding and unbounded following) order by i",
    ),
    content="1 | 30\n2 | 30\n3 | 30",
  )
  // Several definitions in one clause, each used once.
  inspect(
    window_run(
      db, "select sum(v) over a, sum(v) over b from nw window a as (order by i rows between unbounded preceding and unbounded following), b as (partition by k) order by 1, 2",
    ),
    content="60 | 30\n60 | 30\n60 | 30",
  )
  // Inheritance: `w2` starts from `w` and adds the ORDER BY and frame `w` does not have.
  inspect(
    window_run(
      db, "select i, sum(v) over w2 from nw window w as (partition by k), w2 as (w order by i rows between unbounded preceding and current row) order by i",
    ),
    content="1 | 10\n2 | 30\n3 | 30",
  )
  // The parenthesised spelling COPIES a definition and may add to it.
  inspect(
    window_run(
      db, "select i, sum(v) over (w rows between unbounded preceding and current row) from nw window w as (order by i) order by i",
    ),
    content="1 | 10\n2 | 30\n3 | 60",
  )
  // Names are matched case-insensitively, as in DuckDB.
  inspect(
    window_run(
      db, "select i, sum(v) over W from nw window w as (order by i rows between unbounded preceding and current row) order by i",
    ),
    content="1 | 10\n2 | 30\n3 | 60",
  )
  // A definition a query never uses is legal and changes nothing.
  inspect(
    window_run(db, "select 1 from nw window w as (order by i) limit 1"),
    content="1",
  )
}

///|
/// The rules DuckDB states for a named window that cannot be resolved are Parser errors, and
/// this engine reports the same rejection for the same reason.
///
/// Measured on 2.0.1: an unknown name is `window "w" does not exist`, a repeated definition is
/// `window "w" is already defined`, a definition that COPIES one carrying a frame clause is
/// `cannot copy window "w" because it has a frame clause` (even when nothing is written after the
/// name), and a copy may not override the base's PARTITION BY or ORDER BY.
test "window: an unresolvable named window is a parser error" {
  let db = Database::new()
  ignore(window_run(db, "create table nw (i integer, k integer, v integer)"))
  ignore(
    window_run(db, "insert into nw values (1, 1, 10), (2, 1, 20), (3, 2, 30)"),
  )
  let refused : Array[String] = [
    // No WINDOW clause at all.
    "select sum(v) over z from nw",
    // A forward reference: definitions resolve left to right.
     "select sum(v) over b from nw window b as (a order by i), a as (partition by k)",
    // A repeated name.
     "select 1 from nw window w as (order by i), w as (partition by k)",
    // Copying a definition that carries a frame clause, with and without extra clauses.
     "select sum(v) over (w) from nw window w as (order by i rows between 1 preceding and current row)",
    "select sum(v) over (w rows between 1 preceding and current row) from nw window w as (order by i rows between 2 preceding and current row)",
    "select sum(v) over z from nw window w as (order by i rows between 1 preceding and current row), z as (w)",
    // Overriding a clause the base already has.
     "select sum(v) over z from nw window w as (order by i), z as (w order by v)",
    "select sum(v) over z from nw window w as (partition by k), z as (w partition by i)",
  ]
  for sql in refused {
    inspect(window_run(db, sql), content="ERROR[parser]")
  }
}

///|
/// `favg` is a window aggregate too, over the same frame machinery as `fsum`.
///
/// Measured on 2.0.1: a compensated average and a compensated sum over the same
/// whole-partition frame answer 0.33333333333333331 and 1, not the plain left-to-right sum
/// (1e16 + 1.0 - 1e16 is 0 in DOUBLE arithmetic, which would give 0 and 0).
test "window: favg is a window aggregate" {
  let db = Database::new()
  inspect(
    window_run(
      db, "select i, printf('%.17g', favg(v) over (order by i rows between unbounded preceding and unbounded following)), printf('%.17g', fsum(v) over (order by i rows between unbounded preceding and unbounded following)) from (values (1, 1e16::double), (2, 1.0), (3, -1e16::double)) t(i, v) order by i",
    ),
    content="1 | 0.33333333333333331 | 1\n2 | 0.33333333333333331 | 1\n3 | 0.33333333333333331 | 1",
  )
}

///|
/// `regr_count(x, y) OVER (...)` carries its SECOND argument through the window frame.
///
/// Measured on the pinned 2.0.1 oracle over the corpus's `aggr` table: the whole-partition
/// default frame answers, for every row of a partition, the number of rows in that partition
/// whose BOTH arguments are non-NULL -- 0 for the single row of k = 1 and 3 for each of the four
/// rows of k = 2. `OVER ()` is the same whole-partition frame with one partition, so every row
/// answers 3. The grouped form is pinned too, because the window path must not change it.
///
/// An ORDER BY or a written frame changes which pairs a row's frame holds, and that rule is not
/// derived here, so those shapes stay NAMED refusals rather than a plausible wrong count.
test "window: regr_count carries its second argument through the frame" {
  let db = Database::new()
  ignore(
    window_run(
      db, "create table aggr(k int, v decimal(10,2), v2 decimal(10, 2))",
    ),
  )
  ignore(
    window_run(
      db, "insert into aggr values(1, 10, null), (2, 10, 11), (2, 20, 22), (2, 25, null), (2, 30, 35)",
    ),
  )
  inspect(
    window_run(
      db, "select regr_count(v, v2) over (partition by k) from aggr order by k, v",
    ),
    content="0\n3\n3\n3\n3",
  )
  inspect(
    window_run(db, "select regr_count(v, v2) over () from aggr order by v"),
    content="3\n3\n3\n3\n3",
  )
  // The grouped path is unchanged and still counts both non-NULL arguments per group.
  inspect(
    window_run(
      db, "select k, regr_count(v, v2) from aggr group by k order by k",
    ),
    content="1 | 0\n2 | 3",
  )
  for
    sql in [
      "select regr_count(v, v2) over (partition by k order by v) from aggr", "select regr_count(v, v2) over (partition by k rows between unbounded preceding and current row) from aggr",
    ] {
    match db.execute(sql) {
      Ok(_) =>
        fail(
          "a framed two-argument window aggregate must be refused, not answered",
        )
      Err(error) => {
        inspect(error.category() is NotSupported, content="true")
        inspect(
          error.message().contains("ordered or framed window"),
          content="true",
        )
      }
    }
  }
}

///|
/// A window call in GROUP BY is DuckDB's Binder REJECTION, not an unimplemented feature.
///
/// The corpus's `unnest_group_by.test` step is `statement error` with "GROUP BY clause cannot
/// contain window functions"; the same error is what the pinned 2.0.1 oracle reports for both
/// spellings below. Reporting NOT_SUPPORTED here would score a query error as a refusal.
test "window: a window call in GROUP BY is a binder rejection" {
  let db = Database::new()
  inspect(
    window_run(
      db, "SELECT count(*) FROM range(3) t(i) GROUP BY unnest([row_number() OVER ()]);",
    ),
    content="ERROR[binder]",
  )
  inspect(
    window_run(
      db, "SELECT count(*) FROM range(3) t(i) GROUP BY row_number() OVER ()",
    ),
    content="ERROR[binder]",
  )
}

///|
/// An aggregate's own ORDER BY inside a window aggregate orders the rows INSIDE the frame; the
/// window's ORDER BY still decides which rows the frame holds.
///
/// Measured on DuckDB 2.0.0: `list(v ORDER BY ord) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND
/// CURRENT ROW)` over (b,2),(a,1),(c,3) answers [b], then [a, b], then [a, c] -- each frame's own
/// rows sorted by ord, not the partition's.
test "window: aggregate ORDER BY orders the frame" {
  let db = Database::new()
  inspect(
    window_run(
      db, "select i, list(v order by ord) over (order by i rows between 1 preceding and current row) from (values (1, 'b', 2), (2, 'a', 1), (3, 'c', 3)) t(i, v, ord) order by i",
    ),
    content="1 | [b]\n2 | [a, b]\n3 | [a, c]",
  )
  // The clause is honoured for the order-sensitive numeric aggregates too: the frame's rows are
  // accumulated in `v` order (here the same as the frame order, so the values are the running
  // sums 1, 3, 5).
  inspect(
    window_run(
      db, "select i, sum(v order by v) over (order by i rows between 1 preceding and current row) from (values (1, 1.0), (2, 2.0), (3, 3.0)) t(i, v) order by i",
    ),
    content="1 | 1.0\n2 | 3.0\n3 | 5.0",
  )
}

///|
/// DISTINCT inside a window aggregate is applied PER FRAME: each frame's rows are deduplicated
/// before the aggregate reads them.
///
/// Measured on DuckDB 2.0.0: over (1,1.0),(2,2.0),(3,2.0),(4,4.0) with a 2-PRECEDING frame, the
/// third row's frame is {1.0, 2.0, 2.0}, whose DISTINCT average is 1.5 while the plain average is
/// 1.666...; the fourth row's frame is {2.0, 2.0, 4.0}, whose DISTINCT average is 3.0.
test "window: DISTINCT is applied per frame" {
  let db = Database::new()
  inspect(
    window_run(
      db, "select i, avg(distinct v) over (order by i rows between 2 preceding and current row) from (values (1, 1.0), (2, 2.0), (3, 2.0), (4, 4.0)) t(i, v) order by i",
    ),
    content="1 | 1\n2 | 1.5\n3 | 1.5\n4 | 3",
  )
  // A whole-partition frame deduplicates the partition; NULL rows are not values a DISTINCT
  // aggregate counts (measured: count(DISTINCT v) is 2 and count(v) is 3).
  inspect(
    window_run(
      db, "select count(distinct v) over (), count(v) over () from (values (1), (1), (2), (NULL)) t(v) limit 1",
    ),
    content="2 | 3",
  )
}

///|
/// The shapes of a DISTINCT window aggregate this engine cannot define are refused BY NAME, not
/// answered with a guessed order.
test "window: DISTINCT refusals are named" {
  let db = Database::new()
  // `list(DISTINCT x)` WITHOUT an aggregate ORDER BY is DuckDB's hash-table order.
  inspect(
    window_run(
      db, "select list(distinct v) over () from (values (1), (1), (2)) t(v)",
    ),
    content="ERROR[not_supported]",
  )
  // DISTINCT plus an aggregate ORDER BY is only defined when the order IS the argument, as for
  // the grouped form; any other aggregate keeps the named refusal.
  inspect(
    window_run(
      db, "select avg(distinct v order by v) over () from (values (1), (1), (2)) t(v)",
    ),
    content="ERROR[not_supported]",
  )
}

///|
/// `list_mode(list)`: the most frequent non-NULL element, with ties broken by FIRST OCCURRENCE.
///
/// Measured on DuckDB 2.0.0: [1, 2] answers 1 and [2, 1] answers 2, so the tie is not DuckDB's
/// hash order; an all-NULL or empty list answers NULL. The corpus's
/// `list_mode(list(v ORDER BY ord) OVER ())` step needs exactly this rule on a LIST.
test "list_mode: first-occurrence tie rule" {
  let db = Database::new()
  inspect(
    window_run(
      db, "select list_mode([1, 2]), list_mode([2, 1]), list_mode([1, 1, 2, 2]), list_mode([NULL, NULL, 1]), list_mode([NULL])",
    ),
    content="1 | 2 | 1 | 1 | NULL",
  )
  inspect(
    window_run(
      db, "select list_mode(list(v order by ord) over ()) from (values ('b', 1), ('a', 2), ('a', 3), ('b', 4), ('a', 5)) t(v, ord) limit 1",
    ),
    content="a",
  )
}
