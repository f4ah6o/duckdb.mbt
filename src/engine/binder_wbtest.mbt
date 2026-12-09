///|
/// A schema a binder can resolve against.
fn binder_schema() -> Schema {
  {
    names: ["a", "b"],
    types: [Integer, Varchar],
    origins: None,
    collations: None,
  }
}

///|
/// A relation with the schema but no meaningful values, for type inference.
fn binder_relation(schema : Schema) -> Relation {
  {
    names: schema.names,
    types: schema.types,
    columns: Array::makei(schema.types.length(), fn(i) {
      Column::nulls(schema.types[i], 1)
    }),
    row_count: 1,
  }
}

///|
/// Column references resolve to indices at bind time, so execution never looks them up.
test "binder: column references resolve to indices" {
  let bound = bind_expr(binder_schema(), Column(name="b", qualifier=None)) catch {
    _ => fail("bind failed")
  }
  inspect(bound is BColumn(1, _), content="true")
  inspect(bound.bound_type().sql_name(), content="VARCHAR")
}

///|
/// An unknown column must fail during binding, before any row is read.
test "binder: unknown column fails to bind" {
  let expr = Binary(
    op=Add,
    left=Column(name="nope", qualifier=None),
    right=Literal(value=Scalar::Int(1L), logical_type=Integer),
  )
  let failure = try {
    ignore(bind_expr(binder_schema(), expr))
    None
  } catch {
    error => Some(error)
  }
  match failure {
    None => fail("an unknown column bound successfully")
    Some(EngineError::Binder(_)) => ()
    Some(other) => fail("wrong error class: " + other.message())
  }
}

///|
/// Types are decided at bind time and agree with the evaluator's own inference, which is checked
/// against a constructed relation rather than a hand-written table.
test "binder: types are decided before execution" {
  let schema = binder_schema()
  let rel = binder_relation(schema)
  let column_a : Expr = Column(name="a", qualifier=None)
  let exprs : Array[Expr] = [
    column_a,
    Binary(
      op=Add,
      left=column_a,
      right=Literal(value=Scalar::Int(1L), logical_type=Integer),
    ),
    Binary(
      op=Eq,
      left=column_a,
      right=Literal(value=Scalar::Int(1L), logical_type=Integer),
    ),
    IsNull(expr=column_a, negated=false),
    Cast(expr=column_a, target=Double),
  ]
  for expr in exprs {
    let bound = bind_expr(schema, expr) catch { _ => fail("bind failed") }
    let inferred = infer_expr_type(rel, expr) catch { _ => Null }
    inspect(bound.bound_type().sql_name(), content=inferred.sql_name())
  }
}

///|
/// SUM over an integer column binds to HUGEINT without executing anything.
test "binder: aggregate types are decided at bind time" {
  let expr = Aggregate(
    func=AggFunc::Sum,
    arg=Some(Column(name="a", qualifier=None)),
    extra=None,
    distinct=false,
    order_by=[],
    filter=None,
  )
  let bound = bind_expr(binder_schema(), expr) catch {
    _ => fail("bind failed")
  }
  inspect(bound.bound_type().sql_name(), content="HUGEINT")
}
