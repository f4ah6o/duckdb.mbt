///|
/// `list_has_any`/`list_has_all`, pinned against the libduckdb 2.0.1 oracle.

///|
/// Render a boolean registry result, or `ERR` when the call refuses.
fn list_has_text(value : Scalar) -> String {
  match value {
    Bool(b) => if b { "true" } else { "false" }
    Null => "NULL"
    _ => "ERR"
  }
}

///|
/// Run a statement and render its first cell, or the error category.
fn any_exec(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let cell = output.chunks[0].value_at(0, 0)
      match cell {
        Bool(b) => if b { "true" } else { "false" }
        Null => "NULL"
        other => other.to_duckdb_string()
      }
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `expr = ANY(list)` (and its negation `<> ALL`) is DuckDB's quantified comparison with SQL's
/// three-valued rule, measured on 2.0.1: a match is TRUE, no match beside a NULL element is NULL,
/// and an empty OR NULL list is FALSE (not NULL, which is why this is not list_contains).
test "= ANY(list) answers the three-valued quantified comparison" {
  let db = Database::new()
  inspect(any_exec(db, "select 2 = any([1,2,3])"), content="true")
  inspect(any_exec(db, "select 4 = any([1,2,NULL])"), content="NULL")
  inspect(any_exec(db, "select 4 = any([])"), content="false")
  inspect(any_exec(db, "select 4 = any(NULL::INT[])"), content="false")
  inspect(any_exec(db, "select NULL = any([1,2])"), content="NULL")
  inspect(any_exec(db, "select NULL = any([])"), content="false")
  inspect(any_exec(db, "select 'a' = any(['a','b'])"), content="true")
  inspect(any_exec(db, "select 1 = any([1.0::DECIMAL(3,1)])"), content="true")
  inspect(any_exec(db, "select 2 = some([1,2])"), content="true")
  inspect(any_exec(db, "select 3 <> all([1,2])"), content="true")
  inspect(any_exec(db, "select 2 <> all([1,2])"), content="false")
  inspect(any_exec(db, "select 2 <> all([1,NULL])"), content="NULL")
  // The other operator/quantifier pairs are refused by name, not answered.
  inspect(any_exec(db, "select 1 > any([1,2])"), content="ERROR[not_supported]")
}

///|
/// Apply one of the two functions to two list literals.
fn list_has_call(
  name : String,
  left : Array[Scalar],
  right : Array[Scalar],
) -> String {
  list_has_text(
    scalar_apply_typed(name, [Scalar::List(left), Scalar::List(right)], Boolean),
  ) catch {
    _ => "ERR"
  }
}

///|
/// A list of the given ints.
fn list_has_ints(values : Array[Int64]) -> Array[Scalar] {
  values.map(fn(v) { Scalar::Int(v) })
}

///|
/// The element rules: NULL lists, empty lists, NULL elements, and the difference between the
/// two functions.
test "list_has: element semantics" {
  inspect(
    list_has_call(
      "list_has_any",
      list_has_ints([1L, 2L, 3L]),
      list_has_ints([2L, 3L, 4L]),
    ),
    content="true",
  )
  inspect(
    list_has_call(
      "list_has_all",
      list_has_ints([1L, 2L, 3L]),
      list_has_ints([2L, 3L, 4L]),
    ),
    content="false",
  )
  // A NULL element never matches anything, so two NULLs are not a common element.
  inspect(
    list_has_call("list_has_any", [Scalar::Null], [Scalar::Null]),
    content="false",
  )
  // A NULL element of the required list is skipped: it cannot be required to be present.
  inspect(
    list_has_call("list_has_all", list_has_ints([1L]), [Scalar::Null]),
    content="true",
  )
  // Empty lists: nothing is present, everything (vacuously) is present.
  inspect(list_has_call("list_has_any", [], []), content="false")
  inspect(list_has_call("list_has_all", [], []), content="true")
  // A NULL list answers NULL without inspecting the other side.
  inspect(
    list_has_text(
      scalar_apply_typed(
        "list_has_any",
        [Scalar::Null, Scalar::List(list_has_ints([1L]))],
        Boolean,
      ),
    ),
    content="NULL",
  )
  inspect(
    list_has_text(
      scalar_apply_typed(
        "list_has_all",
        [Scalar::List(list_has_ints([1L])), Scalar::Null],
        Boolean,
      ),
    ),
    content="NULL",
  )
  // Nested lists are compared structurally, which is what the list-of-list cases need.
  let nested = Scalar::List([
    Scalar::List(list_has_ints([1L, 2L, 3L])),
    Scalar::Null,
    Scalar::List(list_has_ints([3L, 2L, 1L])),
  ])
  let nested_wanted = Scalar::List([
    Scalar::List(list_has_ints([2L, 3L, 4L])),
    Scalar::Null,
    Scalar::List(list_has_ints([1L, 2L, 3L])),
  ])
  match (nested, nested_wanted) {
    (List(a), List(b)) => {
      inspect(
        list_has_text(
          scalar_apply_typed(
            "list_has_any",
            [Scalar::List(a), Scalar::List(b)],
            Boolean,
          ),
        ),
        content="true",
      )
      inspect(
        list_has_text(
          scalar_apply_typed(
            "list_has_all",
            [Scalar::List(a), Scalar::List(b)],
            Boolean,
          ),
        ),
        content="false",
      )
    }
    _ => ()
  }
}

///|
/// Render a `list_intersect` result as canonical text, or `ERR` when the call refuses.

///|
/// The list type an argument's shape declares, so a nested-list case binds at its own element
/// type instead of the helper's fixed INTEGER.
fn list_intersect_arg_type(value : Scalar) -> LogicalType {
  match value {
    List(items) =>
      match items {
        [] => LogicalType::List(LogicalType::Integer)
        [first, ..] => LogicalType::List(list_intersect_arg_type(first))
      }
    Int(_) => LogicalType::Integer
    _ => LogicalType::Integer
  }
}

///|
fn list_intersect_text(args : Array[Scalar]) -> String {
  try {
    let first = if args.length() >= 1 {
      list_intersect_arg_type(args[0])
    } else {
      LogicalType::List(LogicalType::Integer)
    }
    let second = if args.length() >= 2 {
      list_intersect_arg_type(args[1])
    } else {
      first
    }
    let element = match (first, second) {
      (List(inner), _) => inner
      _ => LogicalType::Integer
    }
    let value = scalar_apply_typed(
      "list_intersect",
      args,
      LogicalType::List(element),
      arg_types=[first, second],
    )
    value.to_canonical_string()
  } catch {
    _ => "ERR"
  }
}

///|
/// `list_intersect`/`array_intersect`, pinned against the 2.0.1 oracle.
///
/// The order is the SECOND list's, not a sort; a NULL element never matches and is never
/// emitted; a NULL first list answers NULL while a NULL second list answers the empty list.
test "list_intersect: order and NULL rules" {
  inspect(
    list_intersect_text([
      Scalar::List(list_has_ints([1L, 2L, 3L])),
      Scalar::List(list_has_ints([2L, 3L, 4L])),
    ]),
    content="[2, 3]",
  )
  // The result follows the second list's order, which is not sorted.
  inspect(
    list_intersect_text([
      Scalar::List(list_has_ints([1L, 2L, 3L])),
      Scalar::List(list_has_ints([3L, 1L, 2L])),
    ]),
    content="[3, 1, 2]",
  )
  // A repeated element in the second list is emitted once.
  inspect(
    list_intersect_text([
      Scalar::List(list_has_ints([1L, 2L, 3L])),
      Scalar::List(list_has_ints([2L, 2L, 3L, 3L])),
    ]),
    content="[2, 3]",
  )
  // NULL never matches anything, including another NULL.
  inspect(
    list_intersect_text([
      Scalar::List([Scalar::Null, Scalar::Int(1L)]),
      Scalar::List([Scalar::Int(1L), Scalar::Null]),
    ]),
    content="[1]",
  )
  // A NULL FIRST list answers NULL; a NULL SECOND list answers the empty list.
  inspect(
    list_intersect_text([Scalar::Null, Scalar::List(list_has_ints([1L, 2L]))]),
    content="NULL",
  )
  inspect(
    list_intersect_text([Scalar::List(list_has_ints([1L, 2L])), Scalar::Null]),
    content="[]",
  )
  inspect(list_intersect_text([Scalar::Null, Scalar::Null]), content="NULL")
  // Nested lists are compared structurally.
  inspect(
    list_intersect_text([
      Scalar::List([
        Scalar::List(list_has_ints([1L, 2L])),
        Scalar::List(list_has_ints([3L])),
      ]),
      Scalar::List([
        Scalar::List(list_has_ints([3L])),
        Scalar::List(list_has_ints([1L, 2L])),
      ]),
    ]),
    content="[[3], [1, 2]]",
  )
}

///|
/// The binder rules: exactly two lists, and element types that can be deduced to one.
fn list_has_bind_text(types : Array[LogicalType]) -> String {
  let outcome = Some(scalar_type("list_has_any", types)) catch { _ => None }
  match outcome {
    Some(t) => t.sql_name()
    None => "ERR"
  }
}

///|
/// The binder rules: exactly two lists, and element types that can be deduced to one.
test "list_has: binding" {
  inspect(
    list_has_bind_text([LogicalType::List(LogicalType::Integer)]),
    content="ERR",
  )
  inspect(
    list_has_bind_text([
      LogicalType::List(LogicalType::Integer),
      LogicalType::List(LogicalType::Integer),
      LogicalType::List(LogicalType::Integer),
    ]),
    content="ERR",
  )
  inspect(
    list_has_bind_text([
      LogicalType::List(LogicalType::Integer),
      LogicalType::Integer,
    ]),
    content="ERR",
  )
  // INT[] against VARCHAR[] cannot be deduced to one template type.
  inspect(
    list_has_bind_text([
      LogicalType::List(LogicalType::Integer),
      LogicalType::List(LogicalType::Varchar),
    ]),
    content="ERR",
  )
  // Numeric element types are promoted, so INT[] against DECIMAL[] and BIGINT[] binds.
  inspect(
    list_has_bind_text([
      LogicalType::List(LogicalType::Integer),
      LogicalType::List(LogicalType::Decimal(4, 1)),
    ]),
    content="BOOLEAN",
  )
  inspect(
    list_has_bind_text([
      LogicalType::List(LogicalType::Integer),
      LogicalType::List(LogicalType::BigInt),
    ]),
    content="BOOLEAN",
  )
  inspect(
    list_has_bind_text([
      LogicalType::List(LogicalType::Integer),
      LogicalType::List(LogicalType::Integer),
    ]),
    content="BOOLEAN",
  )
  inspect(
    list_has_bind_text([
      LogicalType::List(LogicalType::Integer),
      LogicalType::Null,
    ]),
    content="BOOLEAN",
  )
}

///|
/// Promoted numeric elements compare by value: INT against DECIMAL is an exact comparison,
/// never a comparison of their display text.
test "list_has: promoted numeric elements" {
  inspect(
    list_has_call("list_has_any", [Scalar::Int(1L)], [
      Scalar::Decimal(@big.BigInt::from_int(10), 1),
    ]),
    content="true",
  )
  inspect(
    list_has_call("list_has_any", [Scalar::Int(2L)], [
      Scalar::Decimal(@big.BigInt::from_int(10), 1),
    ]),
    content="false",
  )
  inspect(
    list_has_call("list_has_any", [Scalar::Int(1L)], [Scalar::Double(1.0)]),
    content="true",
  )
}

///|
/// `list_sum(list)` is the SUM aggregate over the list's elements, so its declared type is SUM's
/// declared type for the element type. Measured on 2.0.1: INTEGER[]/BOOLEAN[] answer HUGEINT,
/// DECIMAL(w,s)[] answers DECIMAL(38,s), FLOAT[] and UHUGEINT[] answer DOUBLE, BIGNUM[] stays
/// BIGNUM, the empty list is NULL HUGEINT, and a type SUM has no overload for is the Binder error
/// `No matching aggregate function` (VARCHAR[] and INTERVAL[] both).
test "list_sum answers SUM's declared type over the list element type" {
  let db = Database::new()
  let read = fn(sql) {
    match db.execute(sql) {
      Ok(output) => text_of(output)
      Err(error) => "ERROR[" + error.category().name() + "] " + error.message()
    }
  }
  inspect(
    read("select list_sum([1,2,3]), typeof(list_sum([1,2,3]))"),
    content="6|HUGEINT",
  )
  inspect(
    read("select list_sum([1.5, 2.5]), typeof(list_sum([1.5, 2.5]))"),
    content="4.0|DECIMAL(38,1)",
  )
  inspect(
    read("select list_sum([]), typeof(list_sum([]))"),
    content="NULL|HUGEINT",
  )
  inspect(
    read("select list_sum([NULL, 1]), list_sum([NULL]), list_sum(NULL::INT[])"),
    content="1|NULL|NULL",
  )
  inspect(
    read("select list_sum([1.5::FLOAT]), typeof(list_sum([1.5::FLOAT]))"),
    content="1.5|DOUBLE",
  )
  inspect(
    read("select list_sum([1::UHUGEINT]), typeof(list_sum([1::UHUGEINT]))"),
    content="1|DOUBLE",
  )
  inspect(
    read("select list_sum([1::BIGNUM]), typeof(list_sum([1::BIGNUM]))"),
    content="1|BIGNUM",
  )
  inspect(read("select list_sum([true])"), content="1")
  inspect(
    read("select list_sum(['a'])"),
    content="ERROR[binder] No matching aggregate function",
  )
  inspect(
    read("select list_sum([INTERVAL 1 DAY])"),
    content="ERROR[binder] No matching aggregate function",
  )
  // The corpus's shape: a lambda over a struct literal, whose field is summed.
  inspect(
    read(
      "select list_sum(list_transform([20], lambda x: {'title': x}.title + 30))",
    ),
    content="50",
  )
}
