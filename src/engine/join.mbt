///|
/// Joins: the operator that combines two FROM sources on a condition.
///
/// Why this is at the SOURCE level rather than a new logical node: a join produces a RELATION
/// with a schema, exactly like a table scan or a comma-separated FROM already does, and every
/// operator above it (WHERE, GROUP BY, ORDER BY, LIMIT) then needs no change at all. The
/// existing comma cross join is built the same way, so the two routes share the shape rather
/// than growing a second one.
///
/// Both execution routes call THIS function, so the plan path and the reference path cannot
/// disagree about a join: there is one implementation of the row rules and one of the schema.

///|
/// The individual FROM-item qualifiers a column's origin records.
///
/// Normally a column has one qualifier. A USING / NATURAL join MERGES its key column, and the
/// merged column belongs to BOTH joined sources: `t1.a` and `t2.a` must both name it, while a
/// bare `*` reports it once and `t1.*` / `t2.*` each report it. The origins entry therefore
/// carries every qualifier, separated by NUL, which no identifier can contain.
fn origin_parts(origin : String) -> Array[String] {
  let parts : Array[String] = []
  if origin.length() == 0 {
    return parts
  }
  let mut sb = StringBuilder()
  for c in origin.to_array() {
    if c == '\u{0}' {
      let part = sb.to_string()
      if part.length() > 0 {
        parts.push(part)
      }
      sb = StringBuilder()
    } else {
      sb.write_char(c)
    }
  }
  let last = sb.to_string()
  if last.length() > 0 {
    parts.push(last)
  }
  parts
}

///|
/// Whether a column's origin list names this FROM-item qualifier.
fn origin_names_qualifier(origin : String, qualifier : String) -> Bool {
  if origin.length() == 0 {
    return false
  }
  let target = qualifier.to_lower()
  for part in origin_parts(origin) {
    if part.to_lower() == target {
      return true
    }
  }
  false
}

///|
/// The first qualifier a column's origin records, which is the one a star expansion attaches to
/// the reference it builds. Any of them would resolve; the first keeps the reference stable.
fn origin_first_qualifier(origin : String) -> String? {
  for part in origin_parts(origin) {
    return Some(part)
  }
  None
}

///|
/// The origin of a USING-merged column: every qualifier either side already carried.
fn merge_origins(left : String, right : String) -> String {
  if left.length() == 0 {
    return right
  }
  if right.length() == 0 {
    return left
  }
  let merged : Array[String] = []
  for part in origin_parts(left) {
    merged.push(part)
  }
  for part in origin_parts(right) {
    if !merged
      .iter()
      .any(fn(existing) { existing.to_lower() == part.to_lower() }) {
      merged.push(part)
    }
  }
  merged.join("\u{0}")
}

///|
/// The index of `name` in `names`, matched case-insensitively. The first match wins, which is
/// what a join key needs: a side with two columns of the same name has no single key to use, and
/// DuckDB rejects the reference rather than picking one, so this stays the first for the sides
/// that are unambiguous.
fn join_column_index(names : Array[String], name : String) -> Int32? {
  let target = name.to_lower()
  for i = 0; i < names.length(); i = i + 1 {
    if names[i].to_lower() == target {
      return Some(i)
    }
  }
  None
}

///|
/// Split top-level `AND` conjuncts so equi-join keys can be separated from residual predicates.
fn flatten_and_conjuncts(expr : BoundExpr, out : Array[BoundExpr]) -> Unit {
  match expr {
    BBinary(And, left, right, _) => {
      flatten_and_conjuncts(left, out)
      flatten_and_conjuncts(right, out)
    }
    _ => out.push(expr)
  }
}

///|
/// Whether a bound expression contains a volatile sequence call (`nextval` / `currval`).
fn bound_expr_has_sequence(expr : BoundExpr) -> Bool {
  match expr {
    BSequenceNext(_, _) | BSequenceCurrent(_, _) => true
    BColumn(_, _) | BLiteral(_, _) => false
    BUnary(_, inner, _)
    | BCast(inner, _)
    | BTryCast(inner, _)
    | BTry(inner, _)
    | BIsNull(inner, _)
    | BStructField(inner, _, _)
    | BVariantField(inner, _, _)
    | BUnnest(inner, _, _)
    | BExportedAggregate(inner, _)
    | BFinalize(inner, _)
    | BToAggregateState(inner, _) => bound_expr_has_sequence(inner)
    BBinary(_, l, r, _)
    | BIsDistinct(l, r, _)
    | BNullIf(l, r, _)
    | BCombine(l, r, _) =>
      bound_expr_has_sequence(l) || bound_expr_has_sequence(r)
    BCase(conds, results, else_, _) => {
      for c in conds {
        if bound_expr_has_sequence(c) {
          return true
        }
      }
      for r in results {
        if bound_expr_has_sequence(r) {
          return true
        }
      }
      match else_ {
        Some(e) => bound_expr_has_sequence(e)
        None => false
      }
    }
    BList(items, _) | BCall(_, items, _) => {
      for item in items {
        if bound_expr_has_sequence(item) {
          return true
        }
      }
      false
    }
    BStruct(fields, _) => {
      for pair in fields {
        if bound_expr_has_sequence(pair.1) {
          return true
        }
      }
      false
    }
    BStructInsert(base, fields, _) => {
      if bound_expr_has_sequence(base) {
        return true
      }
      for pair in fields {
        if bound_expr_has_sequence(pair.1) {
          return true
        }
      }
      false
    }
    _ => true
  }
}

///|
/// Report whether a bound expression references columns from the left side and/or right side.
fn join_expr_sides(
  expr : BoundExpr,
  left_width : Int32,
  total_width : Int32,
) -> (Bool, Bool) {
  let used : Array[Bool] = Array::make(total_width.to_int(), false)
  collect_bound_columns(expr, used)
  let mut uses_left = false
  let mut uses_right = false
  for i = 0; i < total_width; i = i + 1 {
    if used[i.to_int()] {
      if i < left_width {
        uses_left = true
      } else {
        uses_right = true
      }
    }
  }
  (uses_left, uses_right)
}

///|
/// Shift column indices in a right-only bound expression from `[left_width .. total_width)`
/// down to `[0 .. right_width)`.
fn remap_right_join_expr(
  expr : BoundExpr,
  left_width : Int32,
  right_width : Int32,
) -> BoundExpr {
  let remap : Array[Int32] = Array::make(
    (left_width + right_width).to_int(),
    -1,
  )
  for i = 0; i < right_width; i = i + 1 {
    remap[(left_width + i).to_int()] = i
  }
  remap_bound_columns(expr, remap)
}

///|
/// Split a bound join condition into hashable equi-join key pairs and residual predicates.
/// Only conjuncts whose both sides are sequence-free, side-local, and hashable by
/// `can_hash_join_pair` become hash keys; everything else stays in `residuals`.
fn split_hash_join_condition(
  cond : BoundExpr,
  left_width : Int32,
  right_width : Int32,
) -> (Array[BoundExpr], Array[BoundExpr], Array[BoundExpr]) {
  let conjuncts : Array[BoundExpr] = []
  flatten_and_conjuncts(cond, conjuncts)
  let left_keys : Array[BoundExpr] = []
  let right_keys : Array[BoundExpr] = []
  let residuals : Array[BoundExpr] = []
  let total_width = left_width + right_width
  for c in conjuncts {
    match c {
      BBinary(Eq, lhs, rhs, _) =>
        if !bound_expr_has_sequence(lhs) &&
          !bound_expr_has_sequence(rhs) &&
          can_hash_join_pair(lhs.bound_type(), rhs.bound_type()) {
          let (ll, lr) = join_expr_sides(lhs, left_width, total_width)
          let (rl, rr) = join_expr_sides(rhs, left_width, total_width)
          if ll && !lr && !rl && rr {
            left_keys.push(lhs)
            right_keys.push(remap_right_join_expr(rhs, left_width, right_width))
          } else if !ll && lr && rl && !rr {
            left_keys.push(rhs)
            right_keys.push(remap_right_join_expr(lhs, left_width, right_width))
          } else {
            residuals.push(c)
          }
        } else {
          residuals.push(c)
        }
      _ => residuals.push(c)
    }
  }
  (left_keys, right_keys, residuals)
}

///|
/// Whether a logical type belongs to the exact integer family whose values share one canonical
/// decimal representation for hash bucketing.
fn is_hash_integer_type(ty : LogicalType) -> Bool {
  match ty {
    TinyInt
    | UTinyInt
    | SmallInt
    | USmallInt
    | Integer
    | UInteger
    | BigInt
    | UBigInt
    | HugeInt
    | UHugeInt
    | Bignum => true
    _ => false
  }
}

///|
/// Whether two key column types can be bucketed soundly by `join_scalar_bucket_key` without
/// risking false negatives against `compare_scalars`.
fn can_hash_join_pair(left_ty : LogicalType, right_ty : LogicalType) -> Bool {
  if is_hash_integer_type(left_ty) && is_hash_integer_type(right_ty) {
    return true
  }
  if left_ty != right_ty {
    return false
  }
  match left_ty {
    Boolean | Varchar | Date | Timestamp | Float | Double | Uuid | Blob => true
    _ => false
  }
}

///|
/// Canonical bucket key for one non-NULL join key cell, or `None` for SQL NULL (which never
/// matches under `=`). Equal values under `compare_scalars` always produce the same key.
fn join_scalar_bucket_key(value : Scalar) -> String? raise EngineError {
  match value {
    Null => None
    Bool(b) => Some(if b { "T" } else { "F" })
    Int(v) => Some(v.to_string())
    HugeInt(v) | UHugeInt(v) | Bignum(v) => Some(v.to_string())
    Float(f) =>
      if f.is_nan() {
        Some("NaN")
      } else if f == 0.0 {
        Some("0")
      } else {
        Some(f.to_string())
      }
    Double(d) =>
      if d.is_nan() {
        Some("NaN")
      } else if d == 0.0 {
        Some("0")
      } else {
        Some(d.to_string())
      }
    String(s) => Some(session_fold_text(s))
    Date(d) => Some(d.to_string())
    Timestamp(t) => Some(t.to_string())
    Uuid(u) => Some(u.to_string())
    Blob(b) => Some(b.to_string())
    _ => None
  }
}

///|
/// Encode one row's multi-column join key, returning `None` if any key column is SQL NULL.
fn join_row_bucket_key(
  cols : Array[Column],
  row : Int32,
) -> String? raise EngineError {
  if cols.length() == 1 {
    return join_scalar_bucket_key(cols[0].value_at(row))
  }
  let sb = StringBuilder()
  for i = 0; i < cols.length(); i = i + 1 {
    match join_scalar_bucket_key(cols[i].value_at(row)) {
      None => return None
      Some(part) => {
        if i > 0 {
          sb.write_char('\u{0}')
        }
        sb.write_string(part.length().to_string())
        sb.write_char(':')
        sb.write_string(part)
      }
    }
  }
  Some(sb.to_string())
}

///|
/// Execute an equi-join with a hash table built on the right side and probed by the left side,
/// preserving nested-loop `(left_row, right_row)` order. Any residual predicates are evaluated
/// only on hash-matched candidate pairs via `Column::gather`.
fn execute_hash_join(
  left : Relation,
  right : Relation,
  combined_names : Array[String],
  combined_types : Array[LogicalType],
  left_key_exprs : Array[BoundExpr],
  right_key_exprs : Array[BoundExpr],
  residuals : Array[BoundExpr],
  pair_left : Array[Int32],
  pair_right : Array[Int32],
  matched_left : Array[Bool],
  matched_right : Array[Bool],
) -> Bool raise EngineError {
  let left_key_cols : Array[Column] = []
  let right_key_cols : Array[Column] = []
  for i = 0; i < left_key_exprs.length(); i = i + 1 {
    let lc = eval_bound(left, left_key_exprs[i])
    let rc = eval_bound(right, right_key_exprs[i])
    if !can_hash_join_pair(lc.logical_type, rc.logical_type) {
      return false
    }
    left_key_cols.push(lc)
    right_key_cols.push(rc)
  }
  let buckets : Map[String, Array[Int32]] = Map([], capacity=64)
  for rj = 0; rj < right.row_count; rj = rj + 1 {
    if (rj & 2047) == 0 {
      check_active_cancel()
    }
    match join_row_bucket_key(right_key_cols, rj) {
      None => ()
      Some(key) =>
        match buckets.get(key) {
          Some(rows) => rows.push(rj)
          None => buckets.set(key, [rj])
        }
    }
  }
  let cand_left : Array[Int32] = []
  let cand_right : Array[Int32] = []
  for li = 0; li < left.row_count; li = li + 1 {
    if (li & 2047) == 0 {
      check_active_cancel()
    }
    match join_row_bucket_key(left_key_cols, li) {
      None => ()
      Some(key) =>
        match buckets.get(key) {
          None => ()
          Some(right_matches) =>
            for rj in right_matches {
              let mut all_eq = true
              for u = 0; u < left_key_cols.length(); u = u + 1 {
                let lv = left_key_cols[u].value_at(li)
                let rv = right_key_cols[u].value_at(rj)
                if lv.is_null() || rv.is_null() || compare_scalars(lv, rv) != 0 {
                  all_eq = false
                  break
                }
              }
              if all_eq {
                cand_left.push(li)
                cand_right.push(rj)
              }
            }
        }
    }
  }
  if residuals.length() == 0 {
    for idx = 0; idx < cand_left.length(); idx = idx + 1 {
      let li = cand_left[idx]
      let rj = cand_right[idx]
      pair_left.push(li)
      pair_right.push(rj)
      matched_left[li.to_int()] = true
      matched_right[rj.to_int()] = true
    }
  } else if cand_left.length() > 0 {
    let gathered_cols : Array[Column] = []
    for col in left.columns {
      gathered_cols.push(col.gather(cand_left))
    }
    for col in right.columns {
      gathered_cols.push(col.gather(cand_right))
    }
    let cand_rel : Relation = {
      names: combined_names,
      types: combined_types,
      columns: gathered_cols,
      row_count: cand_left.length(),
    }
    let mut residual_expr = residuals[0]
    for i = 1; i < residuals.length(); i = i + 1 {
      residual_expr = BBinary(
        BinaryOp::And,
        residual_expr,
        residuals[i],
        Boolean,
      )
    }
    let mask = eval_filter_predicate(cand_rel, residual_expr)
    for idx = 0; idx < cand_left.length(); idx = idx + 1 {
      if (idx & 2047) == 0 {
        check_active_cancel()
      }
      match mask.value_at(idx) {
        Bool(true) => {
          let li = cand_left[idx]
          let rj = cand_right[idx]
          pair_left.push(li)
          pair_right.push(rj)
          matched_left[li.to_int()] = true
          matched_right[rj.to_int()] = true
        }
        _ => ()
      }
    }
  }
  true
}

///|
/// Join two materialised relations, returning the joined relation and the per-column qualifiers
/// its schema needs.
///
/// The output column order follows DuckDB: a plain (ON / CROSS / POSITIONAL) join concatenates
/// left then right; a USING or NATURAL join puts the merged key columns FIRST, in USING order,
/// then the left columns that were not keys, then the right ones.
fn join_relations(
  kind : JoinType,
  natural : Bool,
  using_names : Array[String],
  condition : Expr?,
  left : Relation,
  left_origins : Array[String],
  right : Relation,
  right_origins : Array[String],
  prebound_cond~ : BoundExpr? = None,
) -> (Relation, Array[String]) raise EngineError {
  check_active_cancel()
  let combined_names = left.names + right.names
  let combined_types = left.types + right.types
  let combined_origins = pad_origins(left_origins, left.names.length()) +
    pad_origins(right_origins, right.names.length())
  let combined : Schema = {
    names: combined_names,
    types: combined_types,
    origins: Some(combined_origins),
    collations: None,
  }
  // NATURAL JOIN is USING over the names both sides share, in the LEFT side's order.
  let keys : Array[String] = if natural {
    let common : Array[String] = []
    for name in left.names {
      if is_hidden_column(name) {
        continue
      }
      if join_column_index(right.names, name) is Some(_) {
        if !common
          .iter()
          .any(fn(existing) { existing.to_lower() == name.to_lower() }) {
          common.push(name)
        }
      }
    }
    common
  } else {
    using_names
  }
  let key_left : Array[Int32] = []
  let key_right : Array[Int32] = []
  for name in keys {
    match join_column_index(left.names, name) {
      Some(index) => key_left.push(index)
      None =>
        raise EngineError::Binder(
          message="Column \"" + name + "\" does not exist on left side of join!",
        )
    }
    match join_column_index(right.names, name) {
      Some(index) => key_right.push(index)
      None =>
        raise EngineError::Binder(
          message="Column \"" +
            name +
            "\" does not exist on right side of join!",
        )
    }
  }
  let keyed = keys.length() > 0
  // The predicate that decides a matching pair. A USING join compares each key pair with `=`,
  // whose SQL rule is that a NULL on either side is not a match.
  let pair_left : Array[Int32] = []
  let pair_right : Array[Int32] = []
  if kind == JoinPositional {
    // Positional: row k against row k, padded with NULL on the shorter side. There is no
    // condition, and a written one was refused by the parser.
    let count = if left.row_count > right.row_count {
      left.row_count
    } else {
      right.row_count
    }
    for i = 0; i < count; i = i + 1 {
      pair_left.push(if i < left.row_count { i } else { -1 })
      pair_right.push(if i < right.row_count { i } else { -1 })
    }
  } else {
    let left_rows = left.row_count
    let right_rows = right.row_count
    let matched_left : Array[Bool] = Array::make(left_rows, false)
    let matched_right : Array[Bool] = Array::make(right_rows, false)
    let bound_cond : BoundExpr? = match prebound_cond {
      Some(bound) => Some(bound)
      None =>
        match condition {
          Some(expr) => Some(bind_expr(combined, expr))
          None => None
        }
    }
    if left_rows > 0 && right_rows > 0 {
      let mut handled_by_hash = false
      match bound_cond {
        Some(cond) => {
          let (left_keys, right_keys, residuals) = split_hash_join_condition(
            cond,
            left.names.length(),
            right.names.length(),
          )
          if left_keys.length() > 0 {
            handled_by_hash = execute_hash_join(
              left, right, combined_names, combined_types, left_keys, right_keys,
              residuals, pair_left, pair_right, matched_left, matched_right,
            )
          }
        }
        None =>
          if keyed {
            let left_keys : Array[BoundExpr] = []
            let right_keys : Array[BoundExpr] = []
            for u = 0; u < key_left.length(); u = u + 1 {
              let li = key_left[u].to_int()
              let ri = key_right[u].to_int()
              left_keys.push(
                default_collation_bound(
                  None,
                  BColumn(key_left[u], left.types[li]),
                ),
              )
              right_keys.push(
                default_collation_bound(
                  None,
                  BColumn(key_right[u], right.types[ri]),
                ),
              )
            }
            handled_by_hash = execute_hash_join(
              left,
              right,
              combined_names,
              combined_types,
              left_keys,
              right_keys,
              [],
              pair_left,
              pair_right,
              matched_left,
              matched_right,
            )
          }
      }
      if !handled_by_hash {
        let total = cross_join_row_count([left_rows, right_rows])
        let flags : Array[Bool] = Array::make(total, false)
        match bound_cond {
          Some(cond) => {
            let cross = cross_relations([left, right])
            let column = eval_filter_predicate(cross, cond)
            for k = 0; k < total; k = k + 1 {
              if (k & 2047) == 0 {
                check_active_cancel()
              }
              match column.value_at(k) {
                Bool(true) => flags[k] = true
                _ => ()
              }
            }
          }
          None =>
            if keyed {
              // A USING key comparison goes through the same BBinary\Eq\ node a written `a = b`
              // binds to, so the coercion and the NULL rule are the evaluator's, not a second
              // implementation's.
              let cross = cross_relations([left, right])
              for u = 0; u < key_left.length(); u = u + 1 {
                let li = key_left[u].to_int()
                let ri = key_right[u].to_int()
                let predicate : BoundExpr = BBinary(
                  BinaryOp::Eq,
                  default_collation_bound(
                    None,
                    BColumn(key_left[u], left.types[li]),
                  ),
                  default_collation_bound(
                    None,
                    BColumn(left.names.length() + key_right[u], right.types[ri]),
                  ),
                  Boolean,
                )
                let column = eval_bound(cross, predicate)
                for k = 0; k < total; k = k + 1 {
                  if (k & 2047) == 0 {
                    check_active_cancel()
                  }
                  let equal = match column.value_at(k) {
                    Bool(true) => true
                    _ => false
                  }
                  if u == 0 {
                    flags[k] = equal
                  } else if !equal {
                    flags[k] = false
                  }
                }
              }
            } else {
              // CROSS JOIN, and a join written with no condition at all: every pair matches.
              for k = 0; k < total; k = k + 1 {
                if (k & 2047) == 0 {
                  check_active_cancel()
                }
                flags[k] = true
              }
            }
        }
        for k = 0; k < total; k = k + 1 {
          if (k & 2047) == 0 {
            check_active_cancel()
          }
          if flags[k] {
            let li = k / right_rows
            let rj = k % right_rows
            pair_left.push(li)
            pair_right.push(rj)
            matched_left[li.to_int()] = true
            matched_right[rj.to_int()] = true
          }
        }
      }
    }
    // The unmatched side is NULL-padded. LEFT and FULL keep every left row, RIGHT and FULL every
    // right row; the matched pairs above come first, which is the order a nested loop produces.
    if kind == JoinLeft || kind == JoinFull {
      for i = 0; i < left_rows; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        if !matched_left[i.to_int()] {
          pair_left.push(i)
          pair_right.push(-1)
        }
      }
    }
    if kind == JoinRight || kind == JoinFull {
      for j = 0; j < right_rows; j = j + 1 {
        if (j & 2047) == 0 {
          check_active_cancel()
        }
        if !matched_right[j.to_int()] {
          pair_left.push(-1)
          pair_right.push(j)
        }
      }
    }
  }
  // Assemble the output. A keyed join reports the merged key columns first, each named after
  // the LEFT side's spelling, then the remaining columns of each side in source order.
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let origins : Array[String] = []
  let data : Array[Array[Scalar]] = []
  let output_rows = pair_left.length()
  // A padded row records -1 on the side that has no row; every other index came from that
  // side's own row count, so the read is always in range.
  let pick = fn(li : Int32, source : Column) -> Scalar {
    if li >= 0 {
      source.value_at(li)
    } else {
      Scalar::Null
    }
  }
  if keyed {
    for u = 0; u < key_left.length(); u = u + 1 {
      let li = key_left[u].to_int()
      let ri = key_right[u].to_int()
      let left_column = left.columns[li]
      let right_column = right.columns[ri]
      // The merged column takes the LEFT value when there is one, so a LEFT or INNER join keeps
      // the left spelling and type. A RIGHT join's unmatched rows have no left value, so they
      // take the right one, cast to the left type (an identity cast for a matched row).
      let merged_type = left.types[li]
      let values : Array[Scalar] = []
      for r = 0; r < output_rows; r = r + 1 {
        if (r & 2047) == 0 {
          check_active_cancel()
        }
        let l = pair_left[r]
        let rr = pair_right[r]
        if l >= 0 {
          values.push(pick(l, left_column))
        } else if rr >= 0 {
          let raw = pick(rr, right_column)
          values.push(
            if raw.is_null() {
              Scalar::Null
            } else {
              cast_scalar(raw, right.types[ri], merged_type)
            },
          )
        } else {
          values.push(Scalar::Null)
        }
      }
      names.push(left.names[li])
      types.push(merged_type)
      origins.push(
        merge_origins(
          left_origins_raw(left_origins, li),
          left_origins_raw(right_origins, ri),
        ),
      )
      data.push(values)
    }
    for c = 0; c < left.names.length(); c = c + 1 {
      if key_left.iter().any(fn(k) { k.to_int() == c }) {
        continue
      }
      names.push(left.names[c])
      types.push(left.types[c])
      origins.push(left_origins_raw(left_origins, c))
      let values : Array[Scalar] = []
      for r = 0; r < output_rows; r = r + 1 {
        if (r & 2047) == 0 {
          check_active_cancel()
        }
        values.push(pick(pair_left[r], left.columns[c]))
      }
      data.push(values)
    }
    for c = 0; c < right.names.length(); c = c + 1 {
      if key_right.iter().any(fn(k) { k.to_int() == c }) {
        continue
      }
      names.push(right.names[c])
      types.push(right.types[c])
      origins.push(left_origins_raw(right_origins, c))
      let values : Array[Scalar] = []
      for r = 0; r < output_rows; r = r + 1 {
        if (r & 2047) == 0 {
          check_active_cancel()
        }
        values.push(pick(pair_right[r], right.columns[c]))
      }
      data.push(values)
    }
  } else {
    for c = 0; c < left.names.length(); c = c + 1 {
      names.push(left.names[c])
      types.push(left.types[c])
      origins.push(left_origins_raw(left_origins, c))
      let values : Array[Scalar] = []
      for r = 0; r < output_rows; r = r + 1 {
        if (r & 2047) == 0 {
          check_active_cancel()
        }
        values.push(pick(pair_left[r], left.columns[c]))
      }
      data.push(values)
    }
    for c = 0; c < right.names.length(); c = c + 1 {
      names.push(right.names[c])
      types.push(right.types[c])
      origins.push(left_origins_raw(right_origins, c))
      let values : Array[Scalar] = []
      for r = 0; r < output_rows; r = r + 1 {
        if (r & 2047) == 0 {
          check_active_cancel()
        }
        values.push(pick(pair_right[r], right.columns[c]))
      }
      data.push(values)
    }
  }
  (Relation::from_columns(names, types, data), origins)
}

///|
/// One entry of an origins list, or the empty string when the list is short. A short list is a
/// scope with no FROM item to name, and an empty qualifier is exactly how that is recorded.
fn left_origins_raw(origins : Array[String], index : Int32) -> String {
  if index.to_int() < origins.length() {
    origins[index.to_int()]
  } else {
    ""
  }
}

///|
/// An origins list widened (never narrowed) to `width` entries.
fn pad_origins(origins : Array[String], width : Int32) -> Array[String] {
  if origins.length() == width.to_int() {
    return origins
  }
  let padded : Array[String] = []
  for i = 0; i < width; i = i + 1 {
    padded.push(left_origins_raw(origins, i))
  }
  padded
}

///|
/// Plan-time specification for a join node (`PJoin`, `PhysicalHashJoin`, `PhysicalNestedLoopJoin`).
///
/// Captures the validated join clause, per-side origins, precomputed output schema, and whether
/// `compile_physical` lowers this join to `PhysicalHashJoin` or `PhysicalNestedLoopJoin`.
priv struct PlanJoinSpec {
  kind : JoinType
  natural : Bool
  using_columns : Array[String]
  condition : Expr?
  bound_condition : BoundExpr?
  left_width : Int32
  right_width : Int32
  left_origins : Array[String]
  right_origins : Array[String]
  output_names : Array[String]
  output_types : Array[LogicalType]
  is_hash_join : Bool
}

///|
/// Resolve a join step's output schema, binder errors, and physical strategy (hash vs nested loop)
/// at plan time without materialising either input relation.
fn plan_join_step(
  kind : JoinType,
  natural : Bool,
  using_names : Array[String],
  condition : Expr?,
  left_schema : Schema,
  right_schema : Schema,
) -> (PlanJoinSpec, Schema) raise EngineError {
  let left_origins = match left_schema.origins {
    Some(o) => o
    None => []
  }
  let right_origins = match right_schema.origins {
    Some(o) => o
    None => []
  }
  let combined_names = left_schema.names + right_schema.names
  let combined_types = left_schema.types + right_schema.types
  let combined_origins = pad_origins(left_origins, left_schema.names.length()) +
    pad_origins(right_origins, right_schema.names.length())
  let combined : Schema = {
    names: combined_names,
    types: combined_types,
    origins: Some(combined_origins),
    collations: None,
  }
  let keys : Array[String] = if natural {
    let common : Array[String] = []
    for name in left_schema.names {
      if is_hidden_column(name) {
        continue
      }
      if join_column_index(right_schema.names, name) is Some(_) {
        if !common
          .iter()
          .any(fn(existing) { existing.to_lower() == name.to_lower() }) {
          common.push(name)
        }
      }
    }
    common
  } else {
    using_names
  }
  let key_left : Array[Int32] = []
  let key_right : Array[Int32] = []
  for name in keys {
    match join_column_index(left_schema.names, name) {
      Some(index) => key_left.push(index)
      None =>
        raise EngineError::Binder(
          message="Column \"" + name + "\" does not exist on left side of join!",
        )
    }
    match join_column_index(right_schema.names, name) {
      Some(index) => key_right.push(index)
      None =>
        raise EngineError::Binder(
          message="Column \"" +
            name +
            "\" does not exist on right side of join!",
        )
    }
  }
  let keyed = keys.length() > 0
  let bound_condition : BoundExpr? = match condition {
    Some(expr) => Some(bind_expr(combined, expr))
    None => None
  }
  let is_hash_join = if kind == JoinPositional {
    false
  } else {
    match bound_condition {
      Some(bound_cond) => {
        let (left_keys, _, _) = split_hash_join_condition(
          bound_cond,
          left_schema.names.length(),
          right_schema.names.length(),
        )
        left_keys.length() > 0
      }
      None =>
        if keyed {
          let mut all_hashable = true
          for u = 0; u < key_left.length(); u = u + 1 {
            let li = key_left[u].to_int()
            let ri = key_right[u].to_int()
            if !can_hash_join_pair(
                left_schema.types[li],
                right_schema.types[ri],
              ) {
              all_hashable = false
              break
            }
          }
          all_hashable
        } else {
          false
        }
    }
  }
  let output_names : Array[String] = []
  let output_types : Array[LogicalType] = []
  let output_origins : Array[String] = []
  if keyed {
    for u = 0; u < key_left.length(); u = u + 1 {
      let li = key_left[u].to_int()
      let ri = key_right[u].to_int()
      output_names.push(left_schema.names[li])
      output_types.push(left_schema.types[li])
      output_origins.push(
        merge_origins(
          left_origins_raw(left_origins, li),
          left_origins_raw(right_origins, ri),
        ),
      )
    }
    for c = 0; c < left_schema.names.length(); c = c + 1 {
      if key_left.iter().any(fn(k) { k.to_int() == c }) {
        continue
      }
      output_names.push(left_schema.names[c])
      output_types.push(left_schema.types[c])
      output_origins.push(left_origins_raw(left_origins, c))
    }
    for c = 0; c < right_schema.names.length(); c = c + 1 {
      if key_right.iter().any(fn(k) { k.to_int() == c }) {
        continue
      }
      output_names.push(right_schema.names[c])
      output_types.push(right_schema.types[c])
      output_origins.push(left_origins_raw(right_origins, c))
    }
  } else {
    for c = 0; c < left_schema.names.length(); c = c + 1 {
      output_names.push(left_schema.names[c])
      output_types.push(left_schema.types[c])
      output_origins.push(left_origins_raw(left_origins, c))
    }
    for c = 0; c < right_schema.names.length(); c = c + 1 {
      output_names.push(right_schema.names[c])
      output_types.push(right_schema.types[c])
      output_origins.push(left_origins_raw(right_origins, c))
    }
  }
  let spec : PlanJoinSpec = {
    kind,
    natural,
    using_columns: using_names,
    condition,
    bound_condition,
    left_width: left_schema.names.length(),
    right_width: right_schema.names.length(),
    left_origins,
    right_origins,
    output_names,
    output_types,
    is_hash_join,
  }
  let out_schema = schema_with_origins(
    output_names, output_types, output_origins,
  )
  (spec, out_schema)
}
