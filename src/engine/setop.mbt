///|
/// Set-operation support: type unification across branches, exact duplicate elimination, and
/// the expression-level equality used to decide whether an ORDER BY expression is already a
/// branch projection.

///|
/// Whether a logical type is one of the exact integer widths.
fn is_integer_logical_type(type_ : LogicalType) -> Bool {
  match type_ {
    TinyInt | SmallInt | Integer | BigInt | HugeInt => true
    _ => false
  }
}

///|
/// The one type a set-operation output column has, or an explicit refusal.
///
/// Identical types and integer widening are the cases this engine can do exactly: widening a
/// narrower integer to a wider one preserves every value. DECIMAL scale, FLOAT/DOUBLE and
/// VARCHAR coercion each have a rule of their own in DuckDB, and inventing one here would be a
/// plausible wrong type, so they are refused by name.
fn unify_setop_type(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  if left == right {
    return left
  }
  if left == LogicalType::Null {
    return right
  }
  if right == LogicalType::Null {
    return left
  }
  if is_integer_logical_type(left) && is_integer_logical_type(right) {
    return promote_numeric(left, right)
  }
  raise EngineError::NotSupported(
    feature="set operation with different column types",
    detail="the left branch produces " +
      left.sql_name() +
      " and the right branch " +
      right.sql_name() +
      "; identical types and integer widening are the only cases implemented",
  )
}

///|
/// Whether two parsed expressions are the same expression, case-insensitively for names.
///
/// This is resolution, not evaluation: it decides whether an ORDER BY expression names a branch
/// projection. A false answer only means the caller reports the ORDER BY as unresolvable, so it
/// is safe to return false for shapes that are not compared here (a sequence call, for example).
fn exprs_equivalent(left : Expr, right : Expr) -> Bool {
  match (left, right) {
    (Literal(value=a, logical_type=ta), Literal(value=b, logical_type=tb)) =>
      ta == tb && a.to_canonical_string() == b.to_canonical_string()
    (Column(name=a, qualifier=qa), Column(name=b, qualifier=qb)) =>
      a.to_lower() == b.to_lower() && qualifiers_equivalent(qa, qb)
    (Unary(op=a, operand=ia), Unary(op=b, operand=ib)) =>
      a == b && exprs_equivalent(ia, ib)
    (Binary(op=a, left=la, right=ra), Binary(op=b, left=lb, right=rb)) =>
      a == b && exprs_equivalent(la, lb) && exprs_equivalent(ra, rb)
    (Cast(expr=a, target=ta), Cast(expr=b, target=tb)) =>
      ta == tb && exprs_equivalent(a, b)
    (IsNull(expr=a, negated=na), IsNull(expr=b, negated=nb)) =>
      na == nb && exprs_equivalent(a, b)
    (
      IsDistinct(expr=a, other=oa, negated=na),
      IsDistinct(expr=b, other=ob, negated=nb),
    ) => na == nb && exprs_equivalent(a, b) && exprs_equivalent(oa, ob)
    (Call(name=a, args=aa), Call(name=b, args=ab)) =>
      a.to_lower() == b.to_lower() && expr_arrays_equivalent(aa, ab)
    (
      Case(conditions=ca, results=ra, else_=ea),
      Case(conditions=cb, results=rb, else_=eb),
    ) =>
      expr_arrays_equivalent(ca, cb) &&
      expr_arrays_equivalent(ra, rb) &&
      optional_exprs_equivalent(ea, eb)
    (ListLiteral(elements=ea), ListLiteral(elements=eb)) =>
      expr_arrays_equivalent(ea, eb)
    (Unnest(operand=a), Unnest(operand=b)) => exprs_equivalent(a, b)
    (
      Aggregate(func=fa, arg=aa, extra=xa, distinct=da, order_by=oa),
      Aggregate(func=fb, arg=ab, extra=xb, distinct=db, order_by=ob),
    ) =>
      fa == fb &&
      optional_exprs_equivalent(aa, ab) &&
      optional_exprs_equivalent(xa, xb) &&
      da == db &&
      order_keys_equivalent(oa, ob)
    _ => false
  }
}

///|
fn qualifiers_equivalent(a : String?, b : String?) -> Bool {
  match (a, b) {
    (None, None) => true
    (Some(left), Some(right)) => left.to_lower() == right.to_lower()
    _ => false
  }
}

///|
fn expr_arrays_equivalent(a : Array[Expr], b : Array[Expr]) -> Bool {
  if a.length() != b.length() {
    return false
  }
  for i = 0; i < a.length(); i = i + 1 {
    if !exprs_equivalent(a[i], b[i]) {
      return false
    }
  }
  true
}

///|
fn optional_exprs_equivalent(a : Expr?, b : Expr?) -> Bool {
  match (a, b) {
    (None, None) => true
    (Some(left), Some(right)) => exprs_equivalent(left, right)
    _ => false
  }
}

///|
fn order_keys_equivalent(a : Array[OrderKey], b : Array[OrderKey]) -> Bool {
  if a.length() != b.length() {
    return false
  }
  for i = 0; i < a.length(); i = i + 1 {
    if a[i].descending != b[i].descending {
      return false
    }
    match (a[i].nulls_first, b[i].nulls_first) {
      (Some(x), Some(y)) => if x != y { return false }
      (None, None) => ()
      _ => return false
    }
    if !exprs_equivalent(a[i].expr, b[i].expr) {
      return false
    }
  }
  true
}

///|
/// Execute a set operation over two materialised relations.
///
/// UNION removes duplicate rows by value, where two NULLs are duplicates of each other; UNION ALL
/// keeps every row. Duplicate elimination compares values exactly, never through a formatted
/// string: the canonical text is only a hash bucket, and rows that land in the same bucket are
/// compared cell by cell before one is discarded.
fn execute_set_op(
  kind : SetOpKind,
  left : Relation,
  right : Relation,
) -> Relation raise EngineError {
  if left.names.length() != right.names.length() {
    raise EngineError::Binder(
      message="set operation branches return different numbers of columns: " +
        left.names.length().to_string() +
        " and " +
        right.names.length().to_string(),
    )
  }
  let width = left.names.length()
  let names = left.names
  let types : Array[LogicalType] = []
  let data : Array[Array[Scalar]] = []
  for c = 0; c < width; c = c + 1 {
    let unified = unify_setop_type(left.types[c], right.types[c])
    types.push(unified)
    let values : Array[Scalar] = []
    for row = 0; row < left.row_count; row = row + 1 {
      // No cast when the branch already has the unified type: that also keeps an all-NULL
      // column (type NULL) from being routed through the CAST path, which has no NULL target.
      if left.types[c] == unified {
        values.push(left.columns[c].value_at(row))
      } else {
        values.push(
          cast_scalar(left.columns[c].value_at(row), left.types[c], unified),
        )
      }
    }
    for row = 0; row < right.row_count; row = row + 1 {
      if right.types[c] == unified {
        values.push(right.columns[c].value_at(row))
      } else {
        values.push(
          cast_scalar(right.columns[c].value_at(row), right.types[c], unified),
        )
      }
    }
    data.push(values)
  }
  let combined = Relation::from_columns(names, types, data)
  match kind {
    UnionAll => combined
    Union => dedupe_relation(combined)
  }
}

///|
/// Remove duplicate rows, keeping the first occurrence of each.
fn dedupe_relation(rel : Relation) -> Relation raise EngineError {
  let buckets : Map[String, Array[Int32]] = Map([], capacity=64)
  let kept : Array[Int32] = []
  for row = 0; row < rel.row_count; row = row + 1 {
    let parts : Array[String] = []
    for column in rel.columns {
      parts.push(column.value_at(row).to_canonical_string())
    }
    // The joined text is only a bucket key. Two different rows may collide here; the exact
    // comparison below is what decides duplicate-hood, so a collision costs time, not rows.
    let key = parts.join("\u{0}")
    let bucket = match buckets.get(key) {
      Some(existing) => existing
      None => {
        let created : Array[Int32] = []
        buckets.set(key, created)
        created
      }
    }
    let mut duplicate = false
    for other in bucket {
      if rows_identical(rel, row, other) {
        duplicate = true
        break
      }
    }
    if !duplicate {
      bucket.push(row)
      kept.push(row)
    }
  }
  {
    names: rel.names,
    types: rel.types,
    columns: rel.columns.map(fn(column) { column.gather(kept) }),
    row_count: kept.length(),
  }
}

///|
/// Whether two rows hold the same values, NULL equal to NULL.
fn rows_identical(
  rel : Relation,
  a : Int32,
  b : Int32,
) -> Bool raise EngineError {
  for c = 0; c < rel.columns.length(); c = c + 1 {
    if !values_identical(rel.columns[c].value_at(a), rel.columns[c].value_at(b)) {
      return false
    }
  }
  true
}
