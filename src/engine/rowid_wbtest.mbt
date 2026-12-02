///|
/// The row identity belongs to the ROW, not to where a scan happens to find it.
///
/// A scan counter passes every query that only ever INSERTs, and then changes meaning the first
/// time a row is removed: every surviving row after it would report a different `rowid`, so
/// `coalesce(rowid + i, rowid)` would answer a different value for the same stored row on the
/// next scan. These tests hold the storage model to the oracle's rule instead.
///
/// DELETE and UPDATE are not implemented as statements yet, so the two tests below perform the
/// same mutation those statements will perform, directly on the storage the statements will use.
/// That pins the model now: the statements can only be added on top of it, and a scan counter
/// cannot be substituted for the stored identity without failing these tests.
test "rowid: zero-based insertion identity, one space per table" {
  let db = Database::new()
  ignore(run(db, "create table t (id integer, v varchar)"))
  ignore(run(db, "insert into t values (10, 'a'), (20, 'b'), (30, 'c')"))
  inspect(
    text_of(run(db, "select rowid, id from t")),
    content="0|10 ; 1|20 ; 2|30",
  )
  // A second table has its own identity space, starting at 0 again.
  ignore(run(db, "create table u as select i from range(3) tbl(i)"))
  inspect(text_of(run(db, "select rowid, i from u")), content="0|0 ; 1|1 ; 2|2")
  // BIGINT, never NULL: `rowid IS NULL` is false for every stored row.
  inspect(
    text_of(run(db, "select rowid is null, rowid + 1 from u")),
    content="false|1 ; false|2 ; false|3",
  )
  // An empty table has no identity to report, and MAX over no rows is NULL, not 0.
  ignore(run(db, "create table e (i integer)"))
  inspect(text_of(run(db, "select rowid from e")), content="")
  inspect(text_of(run(db, "select max(rowid) from e")), content="NULL")
  // CREATE OR REPLACE builds a new table, so the oracle restarts the identity at 0.
  ignore(run(db, "create or replace table u as select i from range(2) tbl(i)"))
  inspect(text_of(run(db, "select rowid, i from u")), content="0|0 ; 1|1")
}

///|
/// DELETE leaves a gap: the survivors keep the numbers they were given and the freed number is
/// never handed to another row.
test "rowid: stored identity survives removing a row" {
  let db = Database::new()
  ignore(run(db, "create table t (id integer, v varchar)"))
  ignore(run(db, "insert into t values (10, 'a'), (20, 'b'), (30, 'c')"))
  let table = match db.find_table("t") {
    Some(found) => found
    None => fail("table 't' disappeared")
  }
  // Exactly what a DELETE does: drop the row's cells and its identity together, leaving every
  // other identity untouched. A scan counter cannot pass the assertions that follow.
  table.flush()
  let stored = match table.typed {
    Some(columns) => columns
    None => fail("a table with three rows has typed storage")
  }
  table.typed = Some(stored.map(fn(column) { column.gather([0, 2]) }))
  table.rowids = [table.rowids[0], table.rowids[2]]
  inspect(
    text_of(run(db, "select rowid, id, v from t")),
    content="0|10|a ; 2|30|c",
  )
  // The removed identity (1) is not reused; the next insert takes 3.
  ignore(run(db, "insert into t values (40, 'd')"))
  inspect(
    text_of(run(db, "select rowid, id from t order by rowid")),
    content="0|10 ; 2|30 ; 3|40",
  )
  // ORDER BY rowid orders by identity, which is what the corpus asks for; the removed row's
  // number is absent rather than renumbered.
  inspect(
    text_of(run(db, "select rowid from t order by rowid desc limit 2")),
    content="3 ; 2",
  )
}

///|
/// UPDATE keeps the identity and changes only the value.
test "rowid: stored identity survives rewriting a row's value" {
  let db = Database::new()
  ignore(run(db, "create table t (id integer, v varchar)"))
  ignore(run(db, "insert into t values (10, 'a'), (20, 'b'), (30, 'c')"))
  let table = match db.find_table("t") {
    Some(found) => found
    None => fail("table 't' disappeared")
  }
  table.flush()
  // Exactly what an UPDATE does: rebuild the cells with new values and leave `rowids` alone.
  let rows = Array::makei(3, fn(i) { table.row_at(i) })
  rows[1][1] = Scalar::String("Z")
  table.typed = Some(
    Array::makei(table.types.length(), fn(c) {
      column_from_scalars(table.types[c], rows.map(fn(row) { row[c] }))
    }),
  )
  inspect(
    text_of(run(db, "select rowid, id, v from t order by rowid")),
    content="0|10|a ; 1|20|Z ; 2|30|c",
  )
}

///|
/// `coalesce(rowid + i, rowid)` is the expression the upstream corpus uses, and it must not
/// change meaning when a row is removed. The `i` values below are the corpus's own: NULL on even
/// input positions.
test "rowid: coalesce(rowid + i, rowid) is stable across a removal" {
  let db = Database::new()
  ignore(
    run(
      db, "create table c as select case when i%2=0 then null else i end as i from range(6) tbl(i)",
    ),
  )
  let expression = "select i, coalesce(rowid + i, rowid) from c order by rowid"
  inspect(
    text_of(run(db, expression)),
    content="NULL|0 ; 1|2 ; NULL|2 ; 3|6 ; NULL|4 ; 5|10",
  )
  let table = match db.find_table("c") {
    Some(found) => found
    None => fail("table 'c' disappeared")
  }
  table.flush()
  // Remove the row whose identity is 2 (the NULL at position 2), as a DELETE would.
  let stored = match table.typed {
    Some(columns) => columns
    None => fail("a table with six rows has typed storage")
  }
  table.typed = Some(stored.map(fn(column) { column.gather([0, 1, 3, 4, 5]) }))
  table.rowids = [
    table.rowids[0],
    table.rowids[1],
    table.rowids[3],
    table.rowids[4],
    table.rowids[5],
  ]
  // The surviving rows answer the SAME value as before the removal: identity 3 still pairs
  // with i = 3 and answers 6. A scan counter would have called that row 2 and answered 5.
  inspect(
    text_of(run(db, expression)),
    content="NULL|0 ; 1|2 ; 3|6 ; NULL|4 ; 5|10",
  )
}

///|
/// The two execution routes read the same identity.
test "rowid: plan and reference paths agree" {
  let db = Database::new()
  ignore(run(db, "create table t (id integer, v varchar)"))
  ignore(run(db, "insert into t values (10, 'a'), (20, 'b'), (30, 'c')"))
  let queries : Array[String] = [
    "select rowid, id from t", "select rowid, id from t where rowid > 0", "select rowid, id from t order by rowid desc",
    "select rowid is null, rowid + 1 from t", "select max(rowid), min(rowid), count(*) from t",
    "select rowid, count(*) from t group by rowid order by rowid", "select distinct rowid from t order by rowid",
    "select * from t",
  ]
  for sql in queries {
    let planned = match db.execute(sql) {
      Ok(value) => text_of(value)
      Err(error) => fail(sql + " failed on the plan path: " + error.message())
    }
    let reference = match db.execute_reference(sql) {
      Ok(value) => text_of(value)
      Err(error) =>
        fail(sql + " failed on the reference path: " + error.message())
    }
    inspect(planned, content=reference)
  }
}

///|
/// `*` reports the table's columns; the identity is carried, not listed. A real column named
/// `rowid` shadows the virtual one, exactly as DuckDB's does.
test "rowid: hidden from star, shadowed by a real rowid column" {
  let db = Database::new()
  ignore(run(db, "create table t (id integer)"))
  ignore(run(db, "insert into t values (7)"))
  inspect(text_of(run(db, "select * from t")), content="7")
  // The value, not the spelling, decides: the CTAS column is named rowid and holds 100.
  ignore(run(db, "create table w as select rowid + 100 as rowid, id from t"))
  inspect(text_of(run(db, "select * from w")), content="100|7")
  inspect(text_of(run(db, "select rowid from w")), content="100")
  // DECLARED columns shadow too, including through the qualified spelling.
  ignore(run(db, "create table q (rowid integer)"))
  ignore(run(db, "insert into q values (5)"))
  inspect(text_of(run(db, "select rowid from q")), content="5")
  inspect(text_of(run(db, "select * from q")), content="5")
  inspect(text_of(run(db, "select rowid, * from q")), content="5|5")
  inspect(text_of(run(db, "select q.rowid from q")), content="5")
}

///|
/// A source with no table behind it has no identity to report, so it is refused BY NAME rather
/// than answered with a position.
test "rowid: a source without a stored identity is refused by name" {
  let db = Database::new()
  ignore(run(db, "create table t as select i from range(2) tbl(i)"))
  let refused : Array[String] = [
    "select rowid from (select 1 as x) s", "select rowid from range(3)", "select rowid from (values (1)) v(x)",
  ]
  for sql in refused {
    match db.execute(sql) {
      Ok(_) => fail(sql + " was answered with no table identity to report")
      Err(error) =>
        match error {
          NotSupported(feature~, ..) => inspect(feature, content="rowid")
          _ => fail(sql + " was classified as " + error.category().name())
        }
    }
  }
  // Two tables, unqualified: DuckDB rejects it as ambiguous, and so does this. Picking either
  // table's identity would be a value the query did not name.
  ignore(run(db, "create table u as select i from range(2) tbl(i)"))
  match db.execute("select rowid from t, u") {
    Ok(_) => fail("an unqualified rowid over two tables was answered")
    Err(error) => inspect(error.category() is Binder, content="true")
  }
}

///|
/// A streamed read reports the same identity as the materialised read.
test "rowid: the streaming path reports the stored identity" {
  let db = Database::new()
  ignore(run(db, "create table t (id integer)"))
  ignore(run(db, "insert into t values (10), (20), (30)"))
  let stream = match db.stream("select rowid, id from t") {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let rows : Array[String] = []
  let mut next = stream.next_chunk() catch {
    error => fail("stream failed: " + error.message())
  }
  while next is Some(chunk) {
    for r = 0; r < chunk.row_count; r = r + 1 {
      rows.push(
        chunk.value_at(r, 0).to_canonical_string() +
        "|" +
        chunk.value_at(r, 1).to_canonical_string(),
      )
    }
    next = stream.next_chunk() catch {
      error => fail("stream failed: " + error.message())
    }
  }
  inspect(rows.join(" ; "), content="0|10 ; 1|20 ; 2|30")
}
