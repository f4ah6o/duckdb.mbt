///|
/// A derived table is planned and executed once, and the outer query reads the resulting
/// relation. These tests pin the scoping rules: the alias, the optional column list, a missing
/// alias, and the fact that the inner query cannot see the outer one.
test "derived table: alias, column list, and outer scoping" {
  let db = Database::new()
  inspect(text_of(run(db, "select g from (select 1 as g) t")), content="1")
  // The column alias list renames the inner query output columns.
  inspect(
    text_of(run(db, "select a, b from (select 1, 2) t(a, b)")),
    content="1|2",
  )
  // DuckDB accepts a derived table with no alias at all, and so does this engine.
  inspect(text_of(run(db, "select x from (select 3 as x)")), content="3")
  // A qualified reference resolves through the binder; the alias is not a second name to check
  // because every FROM source in this engine is the only one in scope.
  inspect(text_of(run(db, "select t.g from (select 4 as g) t")), content="4")
}

///|
/// `SELECT *` over a derived table expands to the inner query output names, not to "column1".
test "derived table: star expands to the inner output names" {
  let db = Database::new()
  let output = run(db, "select * from (select 1 as x, 'a' as y) t")
  inspect(output.names.join(","), content="x,y")
  inspect(text_of(output), content="1|a")
}

///|
/// The outer query is an ordinary query over the derived relation: WHERE, aggregation, ORDER BY
/// and LIMIT all apply to it. This is the shape the SQLLogicTest refusals needed.
test "derived table: where, aggregate, order by and limit apply to it" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select v from (select i as v from range(5) r(i)) t where v > 2 order by v desc",
      ),
    ),
    content="4 ; 3",
  )
  inspect(
    text_of(
      run(db, "select count(*) from (select i as v from range(5) r(i)) t"),
    ),
    content="5",
  )
  inspect(
    text_of(run(db, "select sum(v) from (select i as v from range(5) r(i)) t")),
    content="10",
  )
}

///|
/// Derived tables nest: the inner query may itself read a derived table.
test "derived table: nesting works to the depth the queries need" {
  let db = Database::new()
  inspect(
    text_of(run(db, "select v from (select v from (select 7 as v) a) b")),
    content="7",
  )
  // Two levels, with the outer level filtering on a renamed column.
  inspect(
    text_of(
      run(
        db, "select k from (select v as k from (select i as v from range(4) r(i)) a) b where k % 2 = 0 order by k",
      ),
    ),
    content="0 ; 2",
  )
}

///|
/// The reference path walks the AST instead of the plan; a derived table must return the same
/// rows through both routes.
test "derived table: the reference path agrees with the plan path" {
  let db = Database::new()
  let sql = "select g, c from (select i % 2 as g, i as c from range(6) r(i)) t where c > 1 order by c"
  let planned = text_of(run(db, sql))
  let reference = match db.execute_reference(sql) {
    Ok(output) => text_of(output)
    Err(error) => fail("reference path refused: " + error.message())
  }
  inspect(reference == planned, content="true")
  inspect(reference, content="0|2 ; 1|3 ; 0|4 ; 1|5")
}

///|
/// A streamed derived table returns the rows `execute` returns. It is computed once and emitted
/// in chunks rather than refused for how it is delivered.
test "derived table: streaming returns the same rows" {
  let db = Database::new()
  let sql = "select x from (select i as x from range(4) r(i)) t"
  let stream = match db.stream(sql) {
    Ok(value) => value
    Err(error) => fail("stream refused: " + error.message())
  }
  let rows : Array[String] = []
  while true {
    match stream.next_chunk() {
      Some(chunk) =>
        for r = 0; r < chunk.row_count; r = r + 1 {
          rows.push(chunk.value_at(r, 0).to_canonical_string())
        }
      None => break
    }
  }
  inspect(rows.join(","), content="0,1,2,3")
}

///|
/// A column alias list of the wrong width is refused during binding, never misapplied.
test "derived table: a mismatched column alias list is refused" {
  let db = Database::new()
  match db.execute("select a from (select 1, 2) t(a)") {
    Ok(_) => fail("a one-name alias list was accepted for a two-column query")
    Err(error) => {
      inspect(error.category() is Binder, content="true")
      inspect(
        error
        .message()
        .contains("declares 1 column names but its query returns 2 columns"),
        content="true",
      )
    }
  }
}

///|
/// Correlation is refused by failing to bind the outer name, which is an explicit error rather
/// than one row of output computed per outer row.
test "derived table: the inner query cannot see the outer scope" {
  let db = Database::new()
  match db.execute("select * from (select t.a) s") {
    Ok(_) => fail("a correlated reference was evaluated instead of refused")
    Err(error) => {
      inspect(error.category() is Binder, content="true")
      inspect(
        error.message().contains("column 'a' does not exist"),
        content="true",
      )
    }
  }
}

///|
/// `LATERAL` is a correlated source, so it is refused by name at parse time.
test "derived table: LATERAL is refused by name" {
  let db = Database::new()
  match db.execute("select * from lateral (select 1) t") {
    Ok(_) => fail("LATERAL was accepted")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) => inspect(feature, content="LATERAL")
        _ => fail("LATERAL failed as " + error.category().name())
      }
  }
}

///|
/// Redundant parentheses around a QUERY are a derived table: DuckDB accepts `((SELECT 1))`, and
/// the extra level groups the set operations inside it. A parenthesised table REFERENCE is not a
/// query, and is still refused by name rather than guessed at.
test "derived table: a parenthesised query is a derived table" {
  let db = Database::new()
  inspect(text_of(run(db, "select * from ((select 1)) t")), content="1")
  // The parentheses group the set operation: `(1 UNION ALL 2) INTERSECT ALL (2)` is 2, whereas
  // reading the union as the whole body would answer 1 and 2.
  inspect(
    text_of(
      run(
        db, "select * from ((select 1 union all select 2) intersect all (select 2)) t",
      ),
    ),
    content="2",
  )
  match db.execute("select * from ((t))") {
    Ok(_) => fail("a parenthesised table reference was accepted")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) =>
          inspect(feature, content="parenthesised FROM source")
        _ =>
          fail(
            "a parenthesised table reference failed as " +
            error.category().name(),
          )
      }
  }
}

///|
/// A parenthesised operand's own ORDER BY/LIMIT belongs to that operand alone, which the flat
/// SelectStmt cannot represent; refusing it by name is honest, whereas dropping it would answer
/// a different query.
test "derived table: a parenthesised operand with its own LIMIT is refused by name" {
  let db = Database::new()
  match
    db.execute("select * from ((select 1 limit 1) union all (select 2)) t") {
    Ok(_) => fail("a parenthesised operand's LIMIT was accepted")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) =>
          inspect(
            feature,
            content="parenthesised query operand with its own ORDER BY/LIMIT",
          )
        _ => fail("the LIMIT operand failed as " + error.category().name())
      }
  }
}

///|
/// A failure inside the derived query is reported as that failure, not as an empty table.
test "derived table: inner failures propagate" {
  let db = Database::new()
  match db.execute("select * from (select * from missing_table) t") {
    Ok(_) => fail("a missing table inside a derived query was accepted")
    Err(error) => inspect(error.category() is Catalog, content="true")
  }
}

///|
/// The inner query is a full SELECT, including GROUP BY; this is the shape the ingested
/// statements use, and the aggregate must run before the outer query sees the relation.
test "derived table: the inner query may aggregate" {
  let db = Database::new()
  ignore(run(db, "create table t (g integer, v integer)"))
  ignore(run(db, "insert into t values (1, 10), (1, 20), (2, 5)"))
  inspect(
    text_of(
      run(
        db, "select g, s from (select g, sum(v) as s from t group by g) d order by g",
      ),
    ),
    content="1|30 ; 2|5",
  )
}

///|
/// A refusal raised while planning the inner query is reported as that refusal, with its own
/// feature name, instead of being swallowed or reworded.
test "derived table: inner refusals keep their feature name" {
  let db = Database::new()
  match db.execute("select * from (select '{\"a\":1}' -> 'a' as x) t") {
    Ok(_) => fail("an inner JSON extraction was accepted")
    Err(error) =>
      match error {
        NotSupported(feature~, ..) =>
          inspect(feature, content="operator: JSON extraction")
        _ => fail("inner JSON extraction failed as " + error.category().name())
      }
  }
}

///|
/// A DISTINCT inside a derived table is the same operator at a nested execution boundary: the
/// inner query deduplicates before the outer one sees its rows, in both routes.
test "derived table: an inner DISTINCT deduplicates" {
  let db = Database::new()
  ignore(run(db, "create table d(i integer)"))
  ignore(run(db, "insert into d values (1), (1), (2), (null), (null)"))
  inspect(
    text_of(run(db, "select i from (select distinct i from d) s order by i")),
    // DuckDB's default NULL placement is NULLS LAST for ASC.
    content="1 ; 2 ; NULL",
  )
}
