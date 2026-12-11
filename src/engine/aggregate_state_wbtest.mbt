///|
/// The aggregate-state feature end to end: EXPORT_STATE publishes an aggregate's accumulator,
/// finalize recovers the answer, combine/combine_aggr merge states from different row sets, and
/// to_aggregate_state builds one from a value. Every expected string here was measured on the
/// pinned @duckdb/node-api 2.0.1 oracle, not derived from the implementation.

///|
fn state_rows(output : QueryOutput) -> String {
  let rows : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(chunk.value_at(r, c).to_duckdb_string())
      }
      rows.push(cells.join("|"))
    }
  }
  rows.join(" ; ")
}

///|
fn state_run(db : Database, sql : String) -> String raise {
  match db.execute(sql) {
    Ok(output) => state_rows(output)
    Err(error) => fail("unexpected error for '" + sql + "': " + error.message())
  }
}

///|
test "EXPORT_STATE publishes the accumulator and finalize recovers the answer" {
  let db = Database::new()
  // Measured on 2.0.1: typeof is AGGREGATE_STATE; the state text is the accumulator (bare for a
  // one-field state, a struct for a multi-field one).
  inspect(
    state_run(
      db, "select typeof(sum(x) EXPORT_STATE) from (values (1),(2),(3)) t(x)",
    ),
    content="AGGREGATE_STATE",
  )
  inspect(
    state_run(
      db, "select cast(sum(x) EXPORT_STATE as varchar) from (values (1),(2),(3)) t(x)",
    ),
    content="6",
  )
  inspect(
    state_run(
      db, "select cast(avg(x) EXPORT_STATE as varchar) from (values (1),(2),(3)) t(x)",
    ),
    content="{'count': 3, 'value': 6}",
  )
  inspect(
    state_run(
      db, "select finalize(sum(x) EXPORT_STATE) from (values (1),(2),(3)) t(x)",
    ),
    content="6",
  )
  // An empty group's SUM state is NULL; AVG keeps a zero struct (both measured).
  inspect(
    state_run(
      db, "select finalize((select sum(x) EXPORT_STATE from (values (1)) t(x) where false))",
    ),
    content="NULL",
  )
}

///|
test "combine and combine_aggr merge states" {
  let db = Database::new()
  inspect(
    state_run(
      db, "select finalize(combine((select sum(x) EXPORT_STATE from (values (1),(2)) t(x)), (select sum(x) EXPORT_STATE from (values (3)) t(x))))",
    ),
    content="6",
  )
  // combine with an empty subquery's state (SQL NULL) answers the other side.
  inspect(
    state_run(
      db, "select finalize(combine((select sum(x) EXPORT_STATE from (values (1),(2)) t(x)), (select sum(x) EXPORT_STATE from (values (1)) t(x) where false)))",
    ),
    content="3",
  )
  // combine_aggr's multiplicity repeats each state: sum 3 x 5 = 15, and count 3 x 5 = 15.
  inspect(
    state_run(
      db, "with s as (select sum(i) EXPORT_STATE st from range(3) t(i)) select finalize(combine_aggr(st, 5)) from s",
    ),
    content="15",
  )
  inspect(
    state_run(
      db, "with s as (select count(*) EXPORT_STATE st from range(3)) select finalize(combine_aggr(st, 5)) from s",
    ),
    content="15",
  )
  // An average's count and value both scale, so the mean is preserved (measured 1.0).
  inspect(
    state_run(
      db, "with s as (select avg(i) EXPORT_STATE st from range(3) t(i)) select finalize(combine_aggr(st, 5)) from s",
    ),
    content="1.0",
  )
  // A multiplicity of 0 answers the NULL state.
  inspect(
    state_run(
      db, "with s as (select sum(i) EXPORT_STATE st from range(3) t(i)) select finalize(combine_aggr(st, 0)) from s",
    ),
    content="NULL",
  )
}

///|
test "to_aggregate_state builds a state and finalize range-checks a DECIMAL" {
  let db = Database::new()
  // Measured: the DATA is the accumulate value, so 38 nines with DECIMAL(38,2) finalizes to
  // the scaled decimal.
  inspect(
    state_run(
      db, "select finalize(to_aggregate_state(99999999999999999999999999999999999999, 'sum', ['DECIMAL(38,2)']))",
    ),
    content="999999999999999999999999999999999999.99",
  )
  // One digit too many is DuckDB's Invalid Input overflow, not a wrapped value.
  match
    db.execute(
      "select finalize(to_aggregate_state(100000000000000000000000000000000000000, 'sum', ['DECIMAL(38,2)']))::DOUBLE",
    ) {
    Ok(_) => fail("an out-of-range DECIMAL sum was answered instead of refused")
    Err(error) =>
      inspect(
        error.message().contains("Overflow in SUM of DECIMAL"),
        content="true",
      )
  }
}

///|
test "EXPORT_STATE over an aggregate without a measured state is refused by name" {
  let db = Database::new()
  match db.execute("select list(x) EXPORT_STATE from (values (1)) t(x)") {
    Ok(_) => fail("EXPORT_STATE over list was answered")
    Err(error) =>
      inspect(
        error.message().contains("EXPORT_STATE over list"),
        content="true",
      )
  }
}

///|
test "an integer average is exact, and its exported state finalizes to the same value" {
  let db = Database::new()
  // Measured on 2.0.1: the state is {count: 2, value: 9007199254740994} -- an INT128 sum -- and
  // finalize divides that sum once, in DOUBLE. Accumulating each row as a DOUBLE instead gives
  // 4503599627370496, one ULP low.
  inspect(
    state_run(
      db, "select cast(avg(x) EXPORT_STATE as varchar) from (values (9007199254740993::BIGINT),(1::BIGINT)) t(x)",
    ),
    content="{'count': 2, 'value': 9007199254740994}",
  )
  inspect(
    state_run(
      db, "select finalize(avg(x) EXPORT_STATE), avg(x) from (values (9007199254740993::BIGINT),(1::BIGINT)) t(x)",
    ),
    content="4503599627370497.0|4503599627370497.0",
  )
}

///|

///|
/// `avg(TIMESTAMP)`: the state is the same {count, value} struct with the microsecond total, and
/// finalize truncates the quotient toward zero. Measured on 2.0.1.
test "an average over TIMESTAMP exports its microsecond total" {
  let db = Database::new()
  inspect(
    state_run(
      db, "SELECT (avg(ts) EXPORT_STATE)::VARCHAR FROM (VALUES (TIMESTAMP '2000-01-01'), (TIMESTAMP '2000-01-01 00:00:00.000001')) t(ts)",
    ),
    content="{'count': 2, 'value': 1893369600000001}",
  )
  inspect(
    state_run(
      db, "SELECT finalize(avg(TIMESTAMP '2000-01-01') EXPORT_STATE)::VARCHAR",
    ),
    content="2000-01-01 00:00:00",
  )
  inspect(
    state_run(db, "SELECT finalize(avg(NULL::TIMESTAMP) EXPORT_STATE) IS NULL"),
    content="true",
  )
  // A sum of -1 micro over two rows truncates toward zero, which is the oracle's answer.
  inspect(
    state_run(
      db, "SELECT finalize(avg(ts) EXPORT_STATE)::VARCHAR FROM (VALUES (TIMESTAMP '1969-12-31 23:59:59.999999'), (TIMESTAMP '1970-01-01 00:00:00')) t(ts)",
    ),
    content="1970-01-01 00:00:00",
  )
}

///|
test "combining fsum states merges the compensation exactly" {
  let db = Database::new()
  // Measured on 2.0.1: the state of (9007199254740992, 1) is {value: 9007199254740992.0,
  // err: -1.0}, and combining it with the state of (1) answers the same state. A plain
  // field-wise addition would leave err at 0 -- a different value.
  inspect(
    state_run(
      db, "select cast(fsum(x) EXPORT_STATE as varchar) from (values (9007199254740992.0),(1.0)) t(x)",
    ),
    content="{'value': 9007199254740992.0, 'err': -1.0}",
  )
  inspect(
    state_run(
      db, "select cast(combine((select fsum(x) EXPORT_STATE from (values (9007199254740992.0)) t(x)), (select fsum(x) EXPORT_STATE from (values (1.0)) t(x))) as varchar)",
    ),
    content="{'value': 9007199254740992.0, 'err': -1.0}",
  )
  // Measured: two states with their own compensations merge their errors too.
  inspect(
    state_run(
      db, "select cast(combine(to_aggregate_state({'value': 1.0, 'err': -1.0}, 'fsum', ['DOUBLE']), to_aggregate_state({'value': 2.0, 'err': -2.0}, 'fsum', ['DOUBLE'])) as varchar)",
    ),
    content="{'value': 3.0, 'err': -3.0}",
  )
  // fsum's finalize is value - err (measured: {'value': 1.5, 'err': 0.25} answers 1.25).
  inspect(
    state_run(
      db, "select finalize(to_aggregate_state({'value': 1.5, 'err': 0.25}, 'fsum', ['DOUBLE']))",
    ),
    content="1.25",
  )
}

///|
test "min, max and interval states keep their own value shapes" {
  let db = Database::new()
  // Measured: MIN/MAX keep the argument's own type, so the state of a VARCHAR argument is that
  // text and finalize returns it unchanged.
  inspect(
    state_run(
      db, "select cast(min(x) EXPORT_STATE as varchar) from (values ('a'),('b')) t(x)",
    ),
    content="a",
  )
  inspect(
    state_run(
      db, "select finalize(max(x) EXPORT_STATE) from (values ('a'),('b')) t(x)",
    ),
    content="b",
  )
  // Measured on the pinned oracle: an INTERVAL average's state is {count, value INTERVAL}.
  inspect(
    state_run(
      db, "select cast(avg(x) EXPORT_STATE as varchar) from (values (INTERVAL 1 DAY),(INTERVAL 0 DAY)) t(x)",
    ),
    content="{'count': 2, 'value': 1 day}",
  )
  // An average over no row keeps its zero accumulator, not SQL NULL (measured).
  inspect(
    state_run(
      db, "select cast(avg(x) EXPORT_STATE as varchar), finalize(avg(x) EXPORT_STATE) from (values (NULL)) t(x)",
    ),
    content="{'count': 0, 'value': 0}|NULL",
  )
}

///|
/// Importing an lttb state from a LIST: the state's point list IS the value, and each point is cast
/// to the state's point type.
///
/// Measured on 2.0.1 through the corpus: a VALUES row's list is typed from its literals (DECIMAL
/// here) while the state's result type is the aggregate's DOUBLE points, and DuckDB converts the
/// elements on INSERT. A non-list value is the oracle's own
/// `Unimplemented type for cast (INTEGER -> AGGREGATE_STATE)` Conversion error.
test "EXPORT_STATE: an lttb state imports its point list" {
  let db = Database::new()
  ignore(
    state_run(
      db, "create table lttb_states as select lttb(x::double, y::double, 3) export_state as st from (select i x, (i * i)::double y from range(10) t(i)) where false",
    ),
  )
  ignore(state_run(db, "delete from lttb_states"))
  ignore(
    state_run(
      db, "insert into lttb_states values ([{'x':0.0,'y':0.0}, null, null, {'x':3.0,'y':3.0}])",
    ),
  )
  inspect(
    state_run(db, "select finalize(st) from lttb_states"),
    content="[{'x': 0.0, 'y': 0.0}, {'x': 3.0, 'y': 3.0}]",
  )
  // An all-NULL point list is a state whose finalize is NULL.
  ignore(state_run(db, "insert into lttb_states values ([null, null])"))
  inspect(
    state_run(db, "select finalize(st) from lttb_states"),
    content="[{'x': 0.0, 'y': 0.0}, {'x': 3.0, 'y': 3.0}] ; NULL",
  )
  match db.execute("insert into lttb_states values (5)") {
    Ok(_) => fail("a non-list value was accepted as an lttb state")
    Err(error) => inspect(error.category().name(), content="conversion")
  }
}
