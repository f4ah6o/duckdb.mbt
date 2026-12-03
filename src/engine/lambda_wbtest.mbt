///|
/// Run one statement and render its result as canonical text, or its error category.
///
/// The category rather than the message is compared because the category is the part of the
/// error contract the differential harness also compares.
fn lam_run(db : Database, sql : String) -> String {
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
        rows.join(" / ")
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `lambda x: body` and the three higher-order list functions, checked against DuckDB 2.0.1.
///
/// The 2.0.1 pin ACCEPTS only the keyword spelling `lambda x[, i]: body`; the older arrow
/// spelling is a Binder error there, so that is what the last case asserts.
test "lambda transform filter reduce" {
  let db = Database::new()
  inspect(
    lam_run(db, "select list_transform([1,2,3], lambda x: x+1)"),
    content="[2, 3, 4]",
  )
  inspect(
    lam_run(db, "select array_transform([1,2,3], lambda x: x+1)"),
    content="[2, 3, 4]",
  )
  inspect(
    lam_run(db, "select list_filter([1,2,3], lambda x: x>1)"),
    content="[2, 3]",
  )
  inspect(
    lam_run(db, "select list_reduce([1,2,3], lambda x,y: x+y)"),
    content="6",
  )
  inspect(
    lam_run(db, "select list_apply([1,2], lambda x: x*2)"),
    content="[2, 4]",
  )
  inspect(lam_run(db, "select apply([1,2], lambda x: x*2)"), content="[2, 4]")
  inspect(lam_run(db, "select filter([1,2], lambda x: x>1)"), content="[2]")
  inspect(lam_run(db, "select reduce([1,2,3], lambda x,y: x+y)"), content="6")
  inspect(
    lam_run(db, "select array_filter([1,2,3], lambda x: true)"),
    content="[1, 2, 3]",
  )
  inspect(
    lam_run(db, "select array_reduce([1,2,3], lambda x,y: x+y)"),
    content="6",
  )
  // A list of STRUCTs, and a body that reads one of its fields.
  inspect(
    lam_run(
      db, "select list_transform([20], lambda x: {'title': x}.title + 30)",
    ),
    content="[50]",
  )
  inspect(
    lam_run(db, "select list_transform([10], lambda x: {'title': x})"),
    content="[{'title': 10}]",
  )
  inspect(
    lam_run(db, "select typeof(list_transform([10], lambda x: {'title': x}))"),
    content="STRUCT(title INTEGER)[]",
  )
  inspect(
    lam_run(
      db, "select list_transform([1,2], lambda x, i: {'a': i::INTEGER, 'b': x})",
    ),
    content="[{'a': 1, 'b': 1}, {'a': 2, 'b': 2}]",
  )
}

///|
/// The second lambda parameter is the element's 1-BASED position (measured on 2.0.1).
test "lambda index parameter is one based" {
  let db = Database::new()
  inspect(
    lam_run(db, "select list_transform([10,20,30], lambda x,i: i)"),
    content="[1, 2, 3]",
  )
  inspect(
    lam_run(db, "select list_transform([10,20], lambda x,i: x+i)"),
    content="[11, 22]",
  )
  inspect(
    lam_run(db, "select typeof(list_transform([10,20], lambda x,i: i))"),
    content="BIGINT[]",
  )
  inspect(
    lam_run(db, "select list_filter([10,20,30], lambda x,i: i > 1)"),
    content="[20, 30]",
  )
  inspect(
    lam_run(db, "select list_reduce([10,20,30], lambda x,y: x*100+y)"),
    content="102030",
  )
}

///|
/// A NULL list answers NULL, a NULL ELEMENT reaches the body as NULL, and an empty list is not
/// the same thing as a NULL one.
test "lambda null and empty lists" {
  let db = Database::new()
  // The untyped NULL list: the pin answers a NULL of the NULL type, not the body's type.
  inspect(
    lam_run(db, "select list_transform(NULL, lambda x: x+1)"),
    content="NULL",
  )
  inspect(
    lam_run(db, "select typeof(list_transform(NULL, lambda x: x+1))"),
    content="NULL",
  )
  inspect(
    lam_run(
      db, "select typeof(list_transform(NULL::INT[], lambda x: x::VARCHAR))",
    ),
    content="VARCHAR[]",
  )
  inspect(
    lam_run(db, "select list_reduce(NULL, lambda x,y: x+y, 5)"),
    content="NULL",
  )
  // A typed NULL list still answers NULL, and a NULL element stays NULL.
  inspect(
    lam_run(db, "select list_transform([1,NULL,3], lambda x: x+1)"),
    content="[2, NULL, 4]",
  )
  inspect(
    lam_run(db, "select list_filter([1,NULL,3], lambda x: x>1)"),
    content="[3]",
  )
  // An empty list is an EMPTY list, and the body's type is its result type.
  inspect(lam_run(db, "select list_transform([], lambda x: x)"), content="[]")
  inspect(
    lam_run(db, "select typeof(list_transform([], lambda x: x))"),
    content="\"NULL\"[]",
  )
  inspect(lam_run(db, "select list_transform([], lambda x: x+1)"), content="[]")
  inspect(
    lam_run(db, "select typeof(list_transform([], lambda x: x+1))"),
    content="INTEGER[]",
  )
  inspect(lam_run(db, "select list_filter([], lambda x: true)"), content="[]")
  inspect(
    lam_run(db, "select list_reduce([], lambda x,y: x+y, 0)"),
    content="0",
  )
  inspect(
    lam_run(db, "select list_reduce([], lambda x,y: x+y)"),
    content="ERROR[not_supported]",
  )
}

///|
/// Scoping: a parameter SHADOWS an outer column of the same name, while a column the parameters
/// do not name stays visible (capture), and a nested lambda shadows the outer one.
test "lambda shadowing and capture" {
  let db = Database::new()
  inspect(lam_run(db, "create table lam_t(a int, y int)"), content="(no rows)")
  inspect(lam_run(db, "insert into lam_t values (5, 7)"), content="(no rows)")
  inspect(
    lam_run(db, "select list_transform([10], lambda x: x + a) from lam_t"),
    content="[15]",
  )
  // The parameter `y` shadows the column `y`: the answer is the element, not the column.
  inspect(
    lam_run(db, "select list_transform([10], lambda y: y) from lam_t"),
    content="[10]",
  )
  inspect(
    lam_run(
      db, "select list_transform([1], lambda x: list_transform([2], lambda x: x))",
    ),
    content="[[2]]",
  )
  inspect(
    lam_run(
      db, "select list_transform([1], lambda x: list_transform([2], lambda y: x + y))",
    ),
    content="[[3]]",
  )
  inspect(
    lam_run(
      db, "select list_transform([1], lambda x: list_transform([2], lambda x: list_reduce([3,4], lambda a,b: a+b)))",
    ),
    content="[[7]]",
  )
  inspect(
    lam_run(
      db, "select list_filter(x, lambda e: e > 1) from (values ([1,2,3]), (NULL), ([4])) v(x)",
    ),
    content="[2, 3] / NULL / [4]",
  )
}

///|
/// The body's type is decided PER LIST, and the result type follows it.
test "lambda result types" {
  let db = Database::new()
  inspect(
    lam_run(db, "select typeof(list_transform([1,2], lambda x: x::VARCHAR))"),
    content="VARCHAR[]",
  )
  inspect(
    lam_run(db, "select typeof(list_transform([1,2], lambda x: x+1))"),
    content="INTEGER[]",
  )
  inspect(
    lam_run(db, "select typeof(list_filter([1.5,2.5], lambda x: x>1))"),
    content="DECIMAL(2,1)[]",
  )
  inspect(
    lam_run(db, "select typeof(list_transform([1,2], lambda x: [x, x]))"),
    content="INTEGER[][]",
  )
  // A filter's result type is the ELEMENT type, never the predicate's.
  inspect(
    lam_run(db, "select typeof(list_filter([1,2], lambda x: x>1))"),
    content="INTEGER[]",
  )
  inspect(
    lam_run(db, "select list_transform([1,2], lambda x: [x, x])"),
    content="[[1, 1], [2, 2]]",
  )
}

///|
/// A filter's predicate is CAST to BOOLEAN: a NULL or FALSE result drops the element, and a
/// non-boolean value that converts is used (measured on 2.0.1: `lambda x: 1` keeps everything).
test "lambda filter predicate coercion" {
  let db = Database::new()
  inspect(
    lam_run(db, "select list_filter([1,2,3], lambda x: NULL)"),
    content="[]",
  )
  inspect(
    lam_run(db, "select list_filter([1,2], lambda x: 1)"),
    content="[1, 2]",
  )
  inspect(
    lam_run(db, "select list_filter([1,2,3], lambda x: x = 2)"),
    content="[2]",
  )
}

///|
/// Refusals by name and arity errors, each with the pin's category.
test "lambda arity and argument errors" {
  let db = Database::new()
  inspect(
    lam_run(db, "select list_transform([1], lambda x,y: x)"),
    content="[1]",
  )
  inspect(
    lam_run(db, "select list_transform([1], lambda x,y,z: x)"),
    content="ERROR[binder]",
  )
  inspect(
    lam_run(db, "select list_reduce([1], lambda x: x)"),
    content="ERROR[binder]",
  )
  inspect(
    lam_run(db, "select list_reduce([1], lambda x,y,z,w: x)"),
    content="ERROR[binder]",
  )
  inspect(lam_run(db, "select list_transform([1], 5)"), content="ERROR[binder]")
  inspect(
    lam_run(db, "select list_transform('abc', lambda x: x)"),
    content="ERROR[binder]",
  )
  // An aggregate inside a body is computed from the ENCLOSING query's group: over the implicit
  // one-row group sum(1) is 1, so DuckDB answers [1] (measured on 2.0.1).
  inspect(
    lam_run(db, "select list_transform([1], lambda x: sum(1))"),
    content="[1]",
  )
  // It may not READ a lambda parameter; DuckDB answers its own Binder error for this.
  inspect(
    lam_run(db, "select list_transform([1], lambda x: sum(x))"),
    content="ERROR[binder]",
  )
  // A lambda outside a higher-order call is the pin's own binder rejection.
  inspect(lam_run(db, "select lambda x: x+1"), content="ERROR[binder]")
  // The deprecated arrow spelling: 2.0.1 refuses it and names the replacement.
  inspect(
    lam_run(db, "select list_transform([1,2], x -> x+1)"),
    content="ERROR[binder]",
  )
}

///|
/// An aggregate inside a lambda body belongs to the enclosing query's group, measured on 2.0.1:
///
///   * over the implicit single group, `list_transform([10], lambda x: sum(1) + x)` is
///     `[13]` over a three-row table (sum(1) = 3) and `[11]` over a FROM-less one-row query;
///   * the aggregate's own result type decides the lambda's: `sum(1)` is HUGEINT, so the list is
///     `HUGEINT[]`;
///   * under GROUP BY the aggregate is the group's value (`sum(i)` per group);
///   * the aggregate may not read a lambda parameter, and its FILTER may not either.
test "aggregate inside a lambda body is the enclosing group's aggregate" {
  let db = Database::new()
  ignore(run(db, "CREATE TABLE t(i INT)"))
  ignore(run(db, "INSERT INTO t VALUES (1), (2), (3)"))
  inspect(
    lam_run(db, "select list_transform([10], lambda x: sum(1) + x) from t"),
    content="[13]",
  )
  inspect(
    lam_run(db, "select list_transform([10], lambda x: sum(i) + x) from t"),
    content="[16]",
  )
  inspect(
    lam_run(
      db, "select list_transform([10], lambda x: sum(1) + {'title': x}.title)",
    ),
    content="[11]",
  )
  inspect(
    lam_run(
      db, "select typeof(list_transform([10], lambda x: sum(1) + {'title': x}.title))",
    ),
    content="HUGEINT[]",
  )
  inspect(
    lam_run(
      db, "select i, list_transform([10], lambda x: sum(i) + x) from t group by i order by i",
    ),
    content="1 | [11] / 2 | [12] / 3 | [13]",
  )
  inspect(
    lam_run(db, "select list_transform([1], lambda x: sum(x))"),
    content="ERROR[binder]",
  )
  inspect(
    lam_run(
      db, "select list_transform([1], lambda x: sum(1) filter (where x > 0))",
    ),
    content="ERROR[binder]",
  )
}
