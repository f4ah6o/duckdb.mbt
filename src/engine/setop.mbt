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
/// Whether a type is a single SQL value that DuckDB casts to VARCHAR with the ordinary cast.
///
/// The nested types are excluded on purpose. `SELECT [1] UNION ALL SELECT 'a'` is an INTEGER[]
/// result on 2.0.1 -- VARCHAR is NOT the common type there -- and its VARCHAR branch then fails
/// to cast, so LIST/STRUCT/TUPLE/VARIANT are not absorbed by VARCHAR and stay refused here
/// rather than being given an invented common type.
fn is_scalar_varchar_target(type_ : LogicalType) -> Bool {
  match type_ {
    List(_) | Array(_, _) | Struct(_) | Tuple(_) | Variant => false
    Null | Unknown => false
    _ => true
  }
}

///|
/// The one type a set-operation output column has, or an explicit refusal.
///
/// DuckDB decides this per column with its ordinary implicit-cast rule and then casts both
/// branches to the common type, so the output type IS that common type. The rules implemented
/// here, each measured with `typeof` over the union on the oracle, are:
///
/// - Identical types.
/// - The untyped NULL adopting the other branch's type.
/// - Integer widening, which preserves every value.
/// - DOUBLE absorbing the numeric branch: FLOAT widening is exact, and DuckDB's common type for
///   a signed integer or a DECIMAL beside DOUBLE is DOUBLE, through the ordinary casts this
///   engine already has (measured with `typeof` over the union for INTEGER, BIGINT, HUGEINT,
///   FLOAT and DECIMAL(2,1) beside DOUBLE: all DOUBLE). The corpus case that needed it is
///   `SELECT 1.0/0.0 AS x UNION ALL SELECT 2.0`, whose DECIMAL(2,1) literal must become DOUBLE.
/// - VARCHAR absorbing a SCALAR branch: DuckDB casts the other branch through the ordinary
///   VARCHAR cast (oracle: `typeof(x)` is VARCHAR for `SELECT 1 AS x UNION ALL SELECT 'asdf'`,
///   and the same holds for DOUBLE, BOOLEAN and DATE, with 1 rendering as '1').
/// - Two LISTs whose ELEMENT types unify: the element type is unified by this same function and
///   both branches' elements are then cast one by one (oracle: `SELECT [1] AS x UNION ALL SELECT
///   [2.0]` is DECIMAL(11,1)[], and `SELECT [i] FROM range(1000) UNION ALL SELECT [NULL]` is
///   BIGINT[]). A pair of lists whose elements do not unify is refused, never guessed.
///
/// Everything else stays refused by name rather than given a plausible type:
/// - Any pair whose common type is FLOAT (DECIMAL beside FLOAT, an integer beside FLOAT). DuckDB
///   answers FLOAT, but this engine renders a FLOAT value `2.0` as `2` where the oracle writes
///   `2.0`, so unlocking that pair could publish a value whose own display disagrees with the
///   oracle. The FLOAT display question has to be settled first; it is not this function's to
///   invent.
/// - DECIMAL beside an integer or another DECIMAL: DuckDB's result width is a rule of its own
///   (INTEGER beside DECIMAL(2,1) is DECIMAL(11,1), BIGINT beside it is DECIMAL(20,1), and
///   DECIMAL(2,1) beside DECIMAL(3,2) is DECIMAL(3,2)), and inventing one here would be a
///   plausible wrong type. The unsigned integer widths are outside the signed-only widening
///   above, and a BOOLEAN beside a number is outside it too, so both stay refused.
/// - STRUCT, ARRAY and MAP branches: field-wise unification is a separate rule this engine does
///   not implement.
fn unify_setop_type(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType raise EngineError {
  match unify_setop_type_candidate(left, right) {
    Some(unified) => unified
    None =>
      raise EngineError::NotSupported(
        feature="set operation with different column types",
        detail="the left branch produces " +
          left.sql_name() +
          " and the right branch " +
          right.sql_name() +
          "; identical types, NULL over the other branch, integer widening, DOUBLE over a" +
          " numeric branch, VARCHAR over a scalar branch, and lists over element types that" +
          " unify are the pairs implemented",
      )
  }
}

///|
/// Whether DuckDB's common type for this type beside DOUBLE is DOUBLE, through a cast this engine
/// already performs.
///
/// The unsigned widths are excluded on purpose: the integer widening above is signed-only, and the
/// two rules must not disagree about what this engine can do. BOOLEAN is excluded too: DuckDB
/// casts it into the number (BOOLEAN beside INTEGER is INTEGER), which belongs to the numeric
/// promotion family this function implements only for the DOUBLE case.
fn is_double_setop_operand(type_ : LogicalType) -> Bool {
  match type_ {
    TinyInt | SmallInt | Integer | BigInt | HugeInt | Float => true
    Decimal(_, _) => true
    _ => false
  }
}

///|
/// The common type of one output column, or None when this engine cannot justify one.
///
/// The LIST rule recurses through this same function so a list's element type is unified by
/// exactly the rule a scalar column uses; the refusal, and the branch names in its message, stay
/// in `unify_setop_type`.
fn unify_setop_type_candidate(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType? {
  if left == right {
    return Some(left)
  }
  if left == LogicalType::Null {
    return Some(right)
  }
  if right == LogicalType::Null {
    return Some(left)
  }
  if left == LogicalType::Varchar && is_scalar_varchar_target(right) {
    return Some(LogicalType::Varchar)
  }
  if right == LogicalType::Varchar && is_scalar_varchar_target(left) {
    return Some(LogicalType::Varchar)
  }
  if is_integer_logical_type(left) && is_integer_logical_type(right) {
    return Some(promote_numeric(left, right))
  }
  if right == Double && is_double_setop_operand(left) {
    return Some(Double)
  }
  if left == Double && is_double_setop_operand(right) {
    return Some(Double)
  }
  match (left, right) {
    (List(left_element), List(right_element)) =>
      match unify_setop_type_candidate(left_element, right_element) {
        Some(unified_element) => Some(List(unified_element))
        None => None
      }
    _ => None
  }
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
    (TryCast(expr=a, target=ta), TryCast(expr=b, target=tb)) =>
      ta == tb && exprs_equivalent(a, b)
    (IsNull(expr=a, negated=na), IsNull(expr=b, negated=nb)) =>
      na == nb && exprs_equivalent(a, b)
    (
      IsDistinct(expr=a, other=oa, negated=na),
      IsDistinct(expr=b, other=ob, negated=nb),
    ) => na == nb && exprs_equivalent(a, b) && exprs_equivalent(oa, ob)
    (Call(name=a, args=aa, named=na), Call(name=b, args=ab, named=nb)) =>
      a.to_lower() == b.to_lower() &&
      expr_arrays_equivalent(aa, ab) &&
      named_arrays_equivalent(na, nb)
    (
      Case(conditions=ca, results=ra, else_=ea),
      Case(conditions=cb, results=rb, else_=eb),
    ) =>
      expr_arrays_equivalent(ca, cb) &&
      expr_arrays_equivalent(ra, rb) &&
      optional_exprs_equivalent(ea, eb)
    (ListLiteral(elements=ea), ListLiteral(elements=eb)) =>
      expr_arrays_equivalent(ea, eb)
    (
      Unnest(operand=a, recursive=ra, max_depth=ma),
      Unnest(operand=b, recursive=rb, max_depth=mb),
    ) => ra == rb && ma == mb && exprs_equivalent(a, b)
    (
      Aggregate(func=fa, arg=aa, extra=xa, distinct=da, order_by=oa, filter=pa),
      Aggregate(func=fb, arg=ab, extra=xb, distinct=db, order_by=ob, filter=pb),
    ) =>
      fa == fb &&
      optional_exprs_equivalent(aa, ab) &&
      optional_exprs_equivalent(xa, xb) &&
      da == db &&
      optional_exprs_equivalent(pa, pb) &&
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
/// Whether two named-argument lists are the same names in the same order with equivalent values.
fn named_arrays_equivalent(
  a : Array[(String, Expr)],
  b : Array[(String, Expr)],
) -> Bool {
  if a.length() != b.length() {
    return false
  }
  for i = 0; i < a.length(); i = i + 1 {
    let (name_a, value_a) = a[i]
    let (name_b, value_b) = b[i]
    if name_a != name_b || !exprs_equivalent(value_a, value_b) {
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
/// All six kinds share one shape: both branches are cast to the unified column types FIRST, and
/// then one membership rule decides which rows survive. The rules are DuckDB's, checked against
/// 2.0.1 rather than assumed:
///
/// - UNION and UNION ALL concatenate (then UNION removes duplicates).
/// - INTERSECT / EXCEPT answer the DISTINCT left rows that are (or are not) in the right branch;
///   each surviving row appears once, and NULL matches NULL.
/// - INTERSECT ALL keeps `min(left count, right count)` copies of a row and EXCEPT ALL keeps
///   `max(left count - right count, 0)` copies; both were checked against the oracle where the
///   counts differ (for example a left count of 3 against a right count of 1).
///
/// Duplicate elimination compares values exactly, never through a formatted string: the
/// canonical text is only a hash bucket, and rows that land in the same bucket are compared
/// cell by cell before one is discarded.
///
/// Row ORDER is DuckDB's left-to-right input order for the rows a rule keeps, the same rule
/// UNION already used in this engine. DuckDB's own unordered output is an artifact of its hash
/// table (`SELECT * FROM (VALUES 10,20,30,40,50) EXCEPT SELECT 20` answers 40,50,30,10), so an
/// order that depends on it would not be a rule; a query that needs an order must say ORDER BY.
fn execute_set_op(
  kind : SetOpKind,
  left : Relation,
  right : Relation,
) -> Relation raise EngineError {
  check_active_cancel()
  if left.names.length() != right.names.length() {
    raise EngineError::Binder(
      message="set operation branches return different numbers of columns: " +
        left.names.length().to_string() +
        " and " +
        right.names.length().to_string(),
    )
  }
  let width = left.names.length()
  let types : Array[LogicalType] = []
  for c = 0; c < width; c = c + 1 {
    types.push(unify_setop_type(left.types[c], right.types[c]))
  }
  // A distinct set operation keeps ONE spelling of a group of collation-equal values, and that
  // spelling comes from DuckDB's hash table: measured on 2.0.1 with `default_collation='nocase'`,
  // `SELECT 'a' UNION SELECT 'A'` answers 'A' while `SELECT DISTINCT s` over the same values
  // answers 'a'. That representative rule is not the binary one this engine's deduplication
  // keeps, so the distinct forms are refused by name instead of answering a different spelling.
  // UNION ALL is plain concatenation -- it removes nothing -- so it stays implemented.
  match kind {
    UnionAll => ()
    _ =>
      match session_default_collation() {
        None => ()
        Some(_) =>
          for type_ in types {
            if type_contains_varchar(type_) {
              raise EngineError::NotSupported(
                feature="distinct set operation over VARCHAR under SET default_collation",
                detail="DuckDB's distinct set operations keep one spelling of collation-equal values from their hash table (measured: UNION over 'a' and 'A' answers 'A' while SELECT DISTINCT answers 'a'); this engine would answer a different spelling, so the form is refused rather than answered with a different value. UNION ALL removes nothing and is implemented.",
              )
            }
          }
      }
  }
  // The two sides stay separate: INTERSECT and EXCEPT ask membership questions about the RIGHT
  // branch, which a combined relation could no longer answer.
  let left_cast = cast_relation_to(left, types)
  let right_cast = cast_relation_to(right, types)
  match kind {
    UnionAll => concat_relations(left_cast, right_cast)
    Union => dedupe_relation(concat_relations(left_cast, right_cast))
    // keep_matching=true: the left rows the right branch also holds.
    Intersect => filter_distinct_rows(left_cast, right_cast, true)
    // keep_matching=false: the left rows the right branch does not hold.
    Except => filter_distinct_rows(left_cast, right_cast, false)
    // keep_above_count=false: the first min(left count, right count) copies.
    IntersectAll => filter_bag_rows(left_cast, right_cast, false)
    // keep_above_count=true: the copies left over after right's count are removed.
    ExceptAll => filter_bag_rows(left_cast, right_cast, true)
  }
}

///|
/// Cast every column of a relation to the given types, keeping its own column names.
///
/// A column already at its target type is copied as-is: routing an all-NULL column (type NULL)
/// through the CAST path, which has no NULL target, would fail for no reason.
fn cast_relation_to(
  rel : Relation,
  types : Array[LogicalType],
) -> Relation raise EngineError {
  let data : Array[Array[Scalar]] = []
  for c = 0; c < types.length(); c = c + 1 {
    let values : Array[Scalar] = []
    for row = 0; row < rel.row_count; row = row + 1 {
      if (row & 2047) == 0 {
        check_active_cancel()
      }
      if rel.types[c] == types[c] {
        values.push(rel.columns[c].value_at(row))
      } else {
        values.push(
          cast_scalar(rel.columns[c].value_at(row), rel.types[c], types[c]),
        )
      }
    }
    data.push(values)
  }
  Relation::from_columns(rel.names, types, data)
}

///|
/// Concatenate two relations that already share names and types.
fn concat_relations(left : Relation, right : Relation) -> Relation {
  let data : Array[Array[Scalar]] = []
  for c = 0; c < left.columns.length(); c = c + 1 {
    let values : Array[Scalar] = []
    for row = 0; row < left.row_count; row = row + 1 {
      values.push(left.columns[c].value_at(row))
    }
    for row = 0; row < right.row_count; row = row + 1 {
      values.push(right.columns[c].value_at(row))
    }
    data.push(values)
  }
  Relation::from_columns(left.names, left.types, data)
}

///|
/// The canonical bucket key of one row: a hash hint, never the comparison itself.
///
/// The joined text may collide for different rows; the callers always confirm membership with a
/// cell-by-cell comparison, so a collision costs time, not a row.
///
/// Under a session `default_collation` a plain VARCHAR cell contributes its NORMALISED text, so
/// rows the collation calls equal land in the same bucket; the exact comparison in
/// `rows_identical` would otherwise never see them.
fn row_bucket_key(rel : Relation, row : Int32) -> String raise EngineError {
  let parts : Array[String] = []
  for c = 0; c < rel.columns.length(); c = c + 1 {
    let value = rel.columns[c].value_at(row)
    let text = match value {
      Scalar::String(text) =>
        if rel.types[c] == Varchar {
          session_fold_text(text)
        } else {
          identity_bucket_text(value)
        }
      _ => identity_bucket_text(value)
    }
    parts.push(text)
  }
  parts.join("\u{0}")
}

///|
/// Refuse a distinct/deduplicating operation over a type that carries a NESTED VARCHAR.
///
/// DuckDB's session default collation is a property of the VARCHAR type, so a VARCHAR inside a
/// LIST/STRUCT/MAP/TUPLE/ARRAY would fold inside the nested equality too. This engine's nested
/// identity rule is the binary one, so the shape is refused by name rather than answered with a
/// different set of rows.
fn reject_nested_varchar_columns(
  rel : Relation,
  site : String,
) -> Unit raise EngineError {
  match session_default_collation() {
    None => ()
    Some(_) =>
      for type_ in rel.types {
        if type_ != Varchar && type_contains_varchar(type_) {
          raise nested_varchar_refusal(site)
        }
      }
  }
}

///|
/// The bucket text of one value, chosen so that two values the engine calls IDENTICAL always
/// produce the same text.
///
/// `to_canonical_string` is a display form, and display and identity disagree in one place:
/// a nested `-0.0` prints as `-0.0` (DuckDB prints it that way too) while `values_identical`
/// says it equals `0.0`. Using the display form as a bucket key therefore put two equal rows in
/// different buckets and let UNION and SELECT DISTINCT return both -- oracle-checked against
/// 2.0.1, where both answer one row for `[0.0]` and `[-0.0]`. Zero is normalized here, per
/// element, because the nesting is where the difference survives.
///
/// The text is only a hint: different values may share a bucket, and the caller confirms
/// equality cell by cell.
fn identity_bucket_text(value : Scalar) -> String {
  match value {
    Float(f) => if f == 0.0 { "0" } else { f.to_string() }
    Double(d) => if d == 0.0 { "0" } else { d.to_string() }
    List(values) =>
      "[" + values.map(fn(v) { identity_bucket_text(v) }).join(",") + "]"
    Struct(fields) =>
      "{" +
      fields
      .map(fn(field) {
        let (name, nested) = field
        name + ":" + identity_bucket_text(nested)
      })
      .join(",") +
      "}"
    other => other.to_canonical_string()
  }
}

///|
/// Distinct rows of a relation, with how many times each occurs.
priv struct RowGroups {
  /// The first input row that holds each distinct value.
  representatives : Array[Int32]
  /// The multiplicity of each distinct value.
  counts : Array[Int32]
  /// Canonical text -> indices into `representatives`. A hash hint; exact comparison decides.
  buckets : Map[String, Array[Int32]]
}

///|
/// Group a relation's rows by exact value, keeping first-appearance order.
fn group_rows(rel : Relation) -> RowGroups raise EngineError {
  reject_nested_varchar_columns(rel, "a set operation")
  let representatives : Array[Int32] = []
  let counts : Array[Int32] = []
  let buckets : Map[String, Array[Int32]] = Map([], capacity=64)
  for row = 0; row < rel.row_count; row = row + 1 {
    if (row & 2047) == 0 {
      check_active_cancel()
    }
    let key = row_bucket_key(rel, row)
    let bucket = match buckets.get(key) {
      Some(existing) => existing
      None => {
        let created : Array[Int32] = []
        buckets.set(key, created)
        created
      }
    }
    let mut found : Int32? = None
    for index in bucket {
      if rows_identical(rel, row, representatives[index.to_int()]) {
        found = Some(index)
        break
      }
    }
    match found {
      Some(index) => counts[index.to_int()] = counts[index.to_int()] + 1
      None => {
        let index = representatives.length()
        representatives.push(row)
        counts.push(1)
        bucket.push(index)
      }
    }
  }
  { representatives, counts, buckets, }
}

///|
/// The index in `groups` of the value that row `row_of_left` holds, or None.
///
/// The comparison crosses the two relations because the groups were built from one side while the
/// row comes from the other; a bucket key alone is not evidence that two rows are equal.
fn group_index_of_left_row(
  left : Relation,
  row : Int32,
  groups : RowGroups,
  right : Relation,
) -> Int32? raise EngineError {
  match groups.buckets.get(row_bucket_key(left, row)) {
    Some(bucket) => {
      for index in bucket {
        if cross_rows_identical(
            left,
            row,
            right,
            groups.representatives[index.to_int()],
          ) {
          return Some(index)
        }
      }
      None
    }
    None => None
  }
}

///|
/// Whether two rows from two different relations hold the same values, NULL equal to NULL.
fn cross_rows_identical(
  left : Relation,
  left_row : Int32,
  right : Relation,
  right_row : Int32,
) -> Bool raise EngineError {
  if left.columns.length() != right.columns.length() {
    return false
  }
  for c = 0; c < left.columns.length(); c = c + 1 {
    let left_value = left.columns[c].value_at(left_row)
    let right_value = right.columns[c].value_at(right_row)
    let identical = match (left_value, right_value) {
      (Scalar::String(a_text), Scalar::String(b_text)) =>
        if left.types[c] == Varchar && session_default_collation() is Some(_) {
          session_fold_text(a_text) == session_fold_text(b_text)
        } else {
          values_identical(left_value, right_value)
        }
      _ => values_identical(left_value, right_value)
    }
    if !identical {
      return false
    }
  }
  true
}

///|
/// Keep one copy of each DISTINCT left row whose presence in the right branch matches
/// `keep_matching`.
fn filter_distinct_rows(
  left : Relation,
  right : Relation,
  keep_matching : Bool,
) -> Relation raise EngineError {
  let left_groups = group_rows(left)
  let right_groups = group_rows(right)
  let kept : Array[Int32] = []
  for index in left_groups.representatives {
    let present = match
      group_index_of_left_row(left, index, right_groups, right) {
      Some(_) => true
      None => false
    }
    if present == keep_matching {
      kept.push(index)
    }
  }
  gather_relation_rows(left, kept)
}

///|
/// Keep left rows by MULTIPLICITY: `min(left count, right count)` copies when
/// `keep_above_count` is false (INTERSECT ALL), otherwise the copies left after the right
/// branch's count is removed (EXCEPT ALL).
///
/// The running count is per distinct value, and the comparison is on the RIGHT group's index, so
/// two left rows that are equal share one counter -- which is exactly what makes the rule a
/// multiplicity rule instead of a membership rule.
fn filter_bag_rows(
  left : Relation,
  right : Relation,
  keep_above_count : Bool,
) -> Relation raise EngineError {
  let right_groups = group_rows(right)
  let seen : Array[Int32] = Array::make(
    right_groups.representatives.length(),
    0,
  )
  let kept : Array[Int32] = []
  for row = 0; row < left.row_count; row = row + 1 {
    match group_index_of_left_row(left, row, right_groups, right) {
      Some(index) => {
        let group = index.to_int()
        seen[group] = seen[group] + 1
        let keep = if keep_above_count {
          seen[group] > right_groups.counts[group]
        } else {
          seen[group] <= right_groups.counts[group]
        }
        if keep {
          kept.push(row)
        }
      }
      None =>
        // A left row the right branch does not hold at all: INTERSECT ALL has no copy to keep,
        // EXCEPT ALL has removed nothing from it.
        if keep_above_count {
          kept.push(row)
        }
    }
  }
  gather_relation_rows(left, kept)
}

///|
/// A relation holding the chosen rows of `rel`, in the order given.
fn gather_relation_rows(rel : Relation, rows : Array[Int32]) -> Relation {
  {
    names: rel.names,
    types: rel.types,
    columns: rel.columns.map(fn(column) { column.gather(rows) }),
    row_count: rows.length(),
  }
}

///|
/// Remove duplicate rows, keeping the first occurrence of each.
fn dedupe_relation(rel : Relation) -> Relation raise EngineError {
  reject_nested_varchar_columns(rel, "SELECT DISTINCT or a set operation")
  let buckets : Map[String, Array[Int32]] = Map([], capacity=64)
  let kept : Array[Int32] = []
  for row = 0; row < rel.row_count; row = row + 1 {
    if (row & 2047) == 0 {
      check_active_cancel()
    }
    // The joined text is only a bucket key. Two different rows may collide here; the exact
    // comparison below is what decides duplicate-hood, so a collision costs time, not rows.
    let key = row_bucket_key(rel, row)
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
    let left = rel.columns[c].value_at(a)
    let right = rel.columns[c].value_at(b)
    // A plain VARCHAR cell under a session default collation is equal when its NORMALISED text
    // is equal (measured on 2.0.1: with `default_collation='nocase'`, `SELECT DISTINCT s` over
    // ('a'),('A') is one row). Every other cell keeps the exact identity rule.
    let identical = match (left, right) {
      (Scalar::String(a_text), Scalar::String(b_text)) =>
        if rel.types[c] == Varchar && session_default_collation() is Some(_) {
          session_fold_text(a_text) == session_fold_text(b_text)
        } else {
          values_identical(left, right)
        }
      _ => values_identical(left, right)
    }
    if !identical {
      return false
    }
  }
  true
}
