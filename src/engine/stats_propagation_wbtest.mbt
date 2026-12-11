///|
/// `STATS(expr)` over an input relation: the VARIANT DuckDB's planner statistics produce.
///
/// Every expectation is the corpus's own cell, re-measured on the pinned 2.0.1 oracle: the
/// statistics are those of the WHOLE input (so `LIMIT 1` does not change them), arithmetic moves
/// the bounds, a LIST's child_stats are its elements', list_extract always propagates has_null,
/// and disabling the optimizer makes the function answer NULL.
test "STATS reports the input's statistics through the expression" {
  let db = Database::new()
  ignore(run(db, "create table integers(i integer)"))
  ignore(run(db, "insert into integers values (1), (2), (3)"))
  let read = fn(sql) {
    match db.execute(sql) {
      Ok(output) => text_of(output)
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  // A column: min/max over every row, not over the one row LIMIT kept.
  inspect(
    read(
      "select s.min, s.max, s.has_null, s.has_no_null from (select stats(i) s from integers limit 1)",
    ),
    content="1|3|false|true",
  )
  // A constant expression the bind-time fold does not read: arithmetic over literals.
  inspect(
    read(
      "select s.min, s.max, s.has_null, s.has_no_null from (select stats(5 + 2) s)",
    ),
    content="7|7|false|true",
  )
  // Arithmetic with a constant moves both bounds; subtraction from the left swaps them.
  inspect(
    read(
      "select s.min, s.max from (select stats(i + 2) s from integers limit 1)",
    ),
    content="3|5",
  )
  inspect(
    read(
      "select s.min, s.max from (select stats(i - 5) s from integers limit 1)",
    ),
    content="-4|-2",
  )
  inspect(
    read(
      "select s.min, s.max from (select stats(i * 2) s from integers limit 1)",
    ),
    content="2|6",
  )
  inspect(
    read(
      "select s.min, s.max from (select stats(i * -1) s from integers limit 1)",
    ),
    content="-3|-1",
  )
  // A one-element list literal reports child_stats for its element.
  inspect(
    read(
      "select s.child_stats.min, s.child_stats.max, s.child_stats.has_null, s.has_null from (select stats([i]) s from integers limit 1)",
    ),
    content="1|3|false|false",
  )
  // list_extract propagates a null even when the elements have none.
  ignore(run(db, "create table lists as select [3, 4] l"))
  inspect(
    read(
      "select s.min, s.max, s.has_null from (select stats(l[1]) s from lists limit 1)",
    ),
    content="3|4|true",
  )
  // With the optimizer disabled DuckDB's propagation does not run, and STATS is NULL.
  ignore(run(db, "pragma disable_optimizer"))
  inspect(read("select stats(i + 1) from integers limit 1"), content="NULL")
  ignore(run(db, "pragma enable_optimizer"))
  inspect(
    read(
      "select s.min, s.max from (select stats(i * -1) s from integers limit 1)",
    ),
    content="-3|-1",
  )
  // An expression this walk cannot read is refused BY NAME, never guessed.
  match
    db.execute("select stats(concat(i::VARCHAR, 'x')) from integers limit 1") {
    Ok(_) => fail("an unpropagated STATS expression must be refused")
    Err(error) => inspect(error.category().name(), content="not_supported")
  }
}

///|
/// `STATS(x::VARIANT)`: the planner fully SHREDS the cast into a typed bucket, and a variant
/// field / element extract reads those buckets back. Every expectation is the corpus's own cell,
/// re-measured on the pinned 2.0.1 oracle.
test "STATS reads a VARIANT cast's shredded buckets" {
  let db = Database::new()
  let read = fn(sql) {
    match db.execute(sql) {
      Ok(output) => text_of(output)
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  ignore(run(db, "create table t as select range n from range(10)"))
  ignore(run(db, "create table sv as select 'val_' || range v from range(10)"))
  ignore(
    run(
      db, "create table nn as select case when range % 2 = 0 then range end c from range(10)",
    ),
  )
  ignore(
    run(
      db, "create table obj as select {'a': range, 'b': 'x' || range} o, [range, range + 100] l from range(50)",
    ),
  )
  // An integer cast stores the values in the variant's 64-bit bucket, with the source bounds.
  inspect(
    read(
      "select s.shredding_state, s.fully_shredded.type, s.fully_shredded.stats.min, s.fully_shredded.stats.max, s.fully_shredded.stats.has_null from (select stats(n::VARIANT) s from t limit 1)",
    ),
    content="SHREDDED|BIGINT|0|9|false",
  )
  // A VARCHAR cast keeps its string statistics, whose bounds are the lexicographic min/max.
  inspect(
    read(
      "select s.fully_shredded.type, s.fully_shredded.stats.min, s.fully_shredded.stats.max from (select stats(v::VARIANT) s from sv limit 1)",
    ),
    content="VARCHAR|val_0|val_9",
  )
  // A nullable source propagates NULLs to the top level AND to the typed bucket.
  inspect(
    read(
      "select s.has_null, s.fully_shredded.stats.has_null from (select stats(c::VARIANT) s from nn limit 1)",
    ),
    content="true|true",
  )
  // A TRY_CAST can always introduce a NULL at the top level, even over a non-NULLable source.
  inspect(
    read(
      "select s.has_null, s.fully_shredded.stats.has_null from (select stats(TRY_CAST(n AS VARIANT)) s from t limit 1)",
    ),
    content="true|false",
  )
  // A STRUCT cast keeps a typed bucket per field, and extracting one reads that bucket back.
  inspect(
    read(
      "select s.fully_shredded.a.type, s.fully_shredded.b.type from (select stats(o::VARIANT) s from obj limit 1)",
    ),
    content="BIGINT|VARCHAR",
  )
  inspect(
    read(
      "select s.fully_shredded.type, s.fully_shredded.stats.min, s.fully_shredded.stats.max from (select stats((o::VARIANT).a) s from obj limit 1)",
    ),
    content="BIGINT|0|49",
  )
  inspect(
    read(
      "select s.fully_shredded.type, s.fully_shredded.stats.min, s.fully_shredded.stats.max from (select stats((o::VARIANT).b) s from obj limit 1)",
    ),
    content="VARCHAR|x0|x9",
  )
  // A LIST cast shreds its element type; an element extract propagates a null and keeps the
  // child bounds (0..149 over [range, range + 100]).
  inspect(
    read(
      "select s.fully_shredded.type, s.fully_shredded.stats.min, s.fully_shredded.stats.max from (select stats((l::VARIANT)[1]) s from obj limit 1)",
    ),
    content="BIGINT|0|149",
  )
  // A MAP has no single typed bucket, so the cast is INCONSISTENT.
  inspect(
    read(
      "select s.shredding_state from (select stats(MAP {'k': n}::VARIANT) s from t limit 1)",
    ),
    content="INCONSISTENT",
  )
}
