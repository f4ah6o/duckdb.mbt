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
/// Join two materialised relations, returning the joined relation and the per-column qualifiers
/// its schema needs.
///
/// The output column order follows DuckDB: a plain (ON / CROSS / POSITIONAL) join concatenates
/// left then right; a USING or NATURAL join puts the merged key columns FIRST, in USING order,
/// then the left columns that were not keys, then the right ones.
pub fn join_relations(
  kind : JoinType,
  natural : Bool,
  using_names : Array[String],
  condition : Expr?,
  left : Relation,
  left_origins : Array[String],
  right : Relation,
  right_origins : Array[String],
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
    let total = cross_join_row_count([left_rows, right_rows])
    let matched_left : Array[Bool] = Array::make(left_rows, false)
    let matched_right : Array[Bool] = Array::make(right_rows, false)
    let flags : Array[Bool] = Array::make(total, false)
    if total > 0 {
      match condition {
        Some(expr) => {
          let cross = cross_relations([left, right])
          let column = eval_bound(cross, bind_expr(combined, expr))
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
                BColumn(key_left[u], left.types[li]),
                BColumn(left.names.length() + key_right[u], right.types[ri]),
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
