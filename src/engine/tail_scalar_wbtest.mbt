///|
/// Run one statement and render its result as canonical text, or its error category.
fn tail_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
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
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// The implicit-cast grid, measured on 2.0.1. Only the pairs this engine's types can carry are
/// checked; the value depends on the TYPES, which is why the helper reads them.
test "can_cast_implicitly: the measured grid" {
  let db = Database::new()
  inspect(
    tail_run(db, "select can_cast_implicitly(1::bigint, null::bigint)"),
    content="true",
  )
  inspect(
    tail_run(db, "select can_cast_implicitly(1::bigint, null::hugeint)"),
    content="true",
  )
  inspect(
    tail_run(db, "select can_cast_implicitly(1::bigint, null::integer)"),
    content="false",
  )
  inspect(
    tail_run(db, "select can_cast_implicitly(1::bigint, null::varchar)"),
    content="false",
  )
  inspect(
    tail_run(db, "select can_cast_implicitly(1::utinyint, null::smallint)"),
    content="true",
  )
  inspect(
    tail_run(db, "select can_cast_implicitly(1::uhugeint, null::hugeint)"),
    content="false",
  )
  inspect(
    tail_run(db, "select can_cast_implicitly(1::float, null::double)"),
    content="true",
  )
  inspect(
    tail_run(db, "select can_cast_implicitly(1::double, null::float)"),
    content="false",
  )
  inspect(
    tail_run(
      db, "select can_cast_implicitly(date '2020-01-01', null::timestamp)",
    ),
    content="true",
  )
  inspect(
    tail_run(
      db, "select can_cast_implicitly(timestamp '2020-01-01', null::date)",
    ),
    content="false",
  )
}

///|
/// range()/generate_series() in SELECT position answer a LIST; the measured rules are the
/// inclusive vs exclusive stop, the direction test, a zero step, and NULL propagation.
test "range and generate_series as scalar LISTs" {
  let db = Database::new()
  inspect(tail_run(db, "select range(4)"), content="[0, 1, 2, 3]")
  inspect(tail_run(db, "select range(1, 4)"), content="[1, 2, 3]")
  inspect(tail_run(db, "select range(1, 10, 2)"), content="[1, 3, 5, 7, 9]")
  inspect(tail_run(db, "select range(0, -5, -2)"), content="[0, -2, -4]")
  inspect(tail_run(db, "select generate_series(1, 3)"), content="[1, 2, 3]")
  inspect(tail_run(db, "select generate_series(1, 5, 0)"), content="[]")
  inspect(tail_run(db, "select range(5, 0, 2)"), content="[]")
  inspect(tail_run(db, "select range(null::bigint, 3)"), content="NULL")
  inspect(tail_run(db, "select typeof(range(3))"), content="BIGINT[]")
}

///|
/// The TIMESTAMP overload of generate_series/range, including the two rejected interval shapes.
test "generate_series over timestamps" {
  let db = Database::new()
  inspect(
    tail_run(
      db, "select generate_series(timestamp '2020-01-01', timestamp '2020-07-01', interval '3' month)",
    ),
    content="['2020-01-01 00:00:00', '2020-04-01 00:00:00', '2020-07-01 00:00:00']",
  )
  inspect(
    tail_run(
      db, "select range(timestamp '2020-01-01', timestamp '2020-07-01', interval '3' month)",
    ),
    content="['2020-01-01 00:00:00', '2020-04-01 00:00:00']",
  )
  inspect(
    tail_run(
      db, "select generate_series(timestamp '2020-06-01', timestamp '2020-01-01', interval '3' month)",
    ),
    content="[]",
  )
  inspect(
    tail_run(
      db, "select generate_series(timestamp '2020-01-01', null, interval '1' day)",
    ),
    content="NULL",
  )
  inspect(
    tail_run(
      db, "select typeof(generate_series(timestamp '2020-01-01', timestamp '2020-01-02', interval '1' day))",
    ),
    content="TIMESTAMP[]",
  )
  // A mixed-sign interval and an infinite bound are REJECTIONS, not values.
  inspect(
    tail_run(
      db, "select generate_series(timestamp '2020-01-01', timestamp '2020-06-01', interval '3' month - interval '3' day)",
    ),
    content="ERROR[invalid_input]",
  )
  inspect(
    tail_run(
      db, "select generate_series('294247-01-10'::timestamp, 'infinity'::timestamp, interval '1' day)",
    ),
    content="ERROR[invalid_input]",
  )
}

///|
/// list_select, list_grade_up, list_reverse_sort, array_sort and the two-argument list_sort.
test "the list function tail" {
  let db = Database::new()
  inspect(tail_run(db, "select list_select([1,2,3], [2,1])"), content="[2, 1]")
  inspect(
    tail_run(db, "select list_select([1,2,3], [-1,0,4])"),
    content="[NULL, NULL, NULL]",
  )
  inspect(
    tail_run(
      db, "select list_select(x, [1]) from (values ([]::integer[])) t(x)",
    ),
    content="[NULL]",
  )
  inspect(tail_run(db, "select list_grade_up([3,1,2])"), content="[2, 3, 1]")
  inspect(tail_run(db, "select list_grade_up([3,NULL,1])"), content="[3, 1, 2]")
  inspect(
    tail_run(db, "select list_reverse_sort([3,NULL,1])"),
    content="[3, 1, NULL]",
  )
  inspect(
    tail_run(db, "select list_sort([3,NULL,1], 'DESC')"),
    content="[3, 1, NULL]",
  )
  inspect(
    tail_run(db, "select array_sort([3,1,2], 'DESC')"),
    content="[3, 2, 1]",
  )
  inspect(
    tail_run(
      db, "select typeof(list_sort(null::int[])), typeof(list_reverse_sort(null::int[])), typeof(array_sort(null::int[3])), typeof(list_grade_up(null::int[])), typeof(list_sort(null::varchar[], 'desc'))",
    ),
    content="INTEGER[] | INTEGER[] | INTEGER[] | BIGINT[] | VARCHAR[]",
  )
  inspect(
    tail_run(db, "select list_sort([3,1], 'nonsense')"),
    content="ERROR[binder]",
  )
}

///|
/// SWITCH over a MAP, list_aggr(list, 'sum'), and the SETSEED call.
test "switch, list_aggr and setseed" {
  let db = Database::new()
  inspect(
    tail_run(db, "select switch(2, map {1:'a', 2:'b'}, 'c')"),
    content="b",
  )
  inspect(
    tail_run(db, "select switch(3, map {1:'a', 2:'b'}, 'c')"),
    content="c",
  )
  inspect(
    tail_run(db, "select typeof(switch(2, map {1:'a', 2:'b'}, 'c'))"),
    content="VARCHAR",
  )
  inspect(tail_run(db, "select list_aggr([1,2,3], 'sum')"), content="6")
  inspect(
    tail_run(db, "select typeof(list_aggr(null::int[], 'sum'))"),
    content="HUGEINT",
  )
  inspect(
    tail_run(db, "select list_aggr([1,2,3], 'avg')"),
    content="ERROR[not_supported]",
  )
  inspect(tail_run(db, "select setseed(0.42)"), content="NULL")
  inspect(tail_run(db, "select typeof(setseed(0.42))"), content="NULL")
}

///|
/// current_schemas is refused in its answering form and rejects a non-BOOLEAN argument with the
/// oracle's own Binder error -- which is the statement-error step the corpus asks for.
test "current_schemas only performs the argument check" {
  let db = Database::new()
  inspect(
    tail_run(db, "select current_schemas('true')"),
    content="ERROR[binder]",
  )
  inspect(
    tail_run(db, "select current_schemas(true)"),
    content="ERROR[not_supported]",
  )
}

///|
/// GEOMEAN and HISTOGRAM, with the oracle's exact DOUBLE text and the MAP type/order.
test "geomean and histogram" {
  let db = Database::new()
  inspect(
    tail_run(db, "select geomean(x) from (values (null),(1),(2)) t(x)"),
    content="1.414213562373095",
  )
  inspect(
    tail_run(db, "select geomean(x) from (values (null)) t(x)"),
    content="NULL",
  )
  inspect(
    tail_run(db, "select geomean(x) from (values (-1),(2)) t(x)"),
    content="NaN",
  )
  inspect(
    tail_run(db, "select histogram(c) from (values (5),(1),(3),(1)) t(c)"),
    content="{1=2, 3=1, 5=1}",
  )
  inspect(
    tail_run(db, "select typeof(histogram(c)) from (values (5),(1)) t(c)"),
    content="MAP(INTEGER, UBIGINT)",
  )
  inspect(
    tail_run(db, "select histogram(c) from (values (5),(1)) t(c) where false"),
    content="NULL",
  )
}

///|
/// The parser tail: typed literals, the tuple literal, E'' escapes and the VARCHAR(n) type.
test "parser tail: typed literals, tuples and E strings" {
  let db = Database::new()
  inspect(
    tail_run(
      db, "select typeof(DECIMAL(4,2) '1.23'), DECIMAL(4,2) '1.23', typeof(STRUCT(a INTEGER) '{\"a\": 42}')",
    ),
    content="DECIMAL(4,2) | 1.23 | STRUCT(a INTEGER)",
  )
  inspect(tail_run(db, "select INTEGER[] '[1,2,3]'"), content="[1, 2, 3]")
  inspect(
    tail_run(db, "select typeof(CHARACTER VARYING 'text')"),
    content="VARCHAR",
  )
  inspect(
    tail_run(db, "select typeof(NATIONAL CHARACTER 'x')"),
    content="VARCHAR",
  )
  inspect(
    tail_run(db, "select typeof(NUMERIC(10, 2) '5.5')"),
    content="DECIMAL(10,2)",
  )
  inspect(tail_run(db, "select typeof(VARCHAR(5) '12345')"), content="VARCHAR")
  inspect(
    tail_run(db, "select typeof(TIMESTAMP(3) '2024-01-01 00:00:00')"),
    content="TIMESTAMP_MS",
  )
  inspect(tail_run(db, "select typeof(null::varchar(10))"), content="VARCHAR")
  inspect(tail_run(db, "select ('a', 1)"), content="(a, 1)")
  inspect(
    tail_run(db, "select typeof(('a', 1))"),
    content="TUPLE(VARCHAR, INTEGER)",
  )
  inspect(tail_run(db, "select length(E'a\\nb')"), content="3")
  inspect(tail_run(db, "select E'a\\101b'"), content="aAb")
  // A VALUES column of tuples widens positionally, as a struct column does.
  inspect(
    tail_run(
      db, "select count(*) from (values ((null, null)), ((1, 'x'))) t(a, b)",
    ),
    content="2",
  )
}
