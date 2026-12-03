///|
/// Expand `UNNEST(<struct>)` select items into one ordinary select item per leaf field.
///
/// DuckDB's rule, measured on 2.0.1: UNNEST over a STRUCT does NOT change the row count. It
/// expands the struct's FIELDS into COLUMNS, so `SELECT UNNEST(data) FROM tbl2` where `data` is
/// `STRUCT(str VARCHAR, str_list VARCHAR[])` answers ONE row and TWO columns. An alias written
/// on the item is ignored (`SELECT UNNEST({'a': 1, 'b': 2}) AS x` still names the columns `a`
/// and `b`).
///
/// `recursive := true` flattens nested structs down to their LEAF fields and `max_depth := k`
/// flattens k struct levels; the leaf field's own name is the column name, so
/// `STRUCT(b STRUCT(c INTEGER, d INTEGER), c STRUCT(e INTEGER, f INTEGER))` under
/// `recursive := true` answers the four columns `c`, `d`, `e`, `f`. A list-typed field is a
/// leaf: a struct unnest never expands rows, so a `VARCHAR[]` field stays one list-valued
/// column.
///
/// The rewrite runs BEFORE binding because the binder's `BUnnest` operator produces one
/// column; turning the struct case into field reads keeps the row-expanding `unnest` operator
/// and this column-expanding rule from sharing a representation neither of them means.
fn expand_struct_unnest_items(
  items : Array[SelectItem],
  infer : (Expr) -> LogicalType raise EngineError,
) -> Array[SelectItem] {
  let out : Array[SelectItem] = []
  for item in items {
    match item {
      Star | StarExpr(..) => out.push(item)
      Item(expr~, ..) =>
        match expr {
          Unnest(operand~, recursive~, max_depth~) => {
            // The operand type decides whether this is a column expansion or the ordinary
            // row expansion. A type this pass cannot infer is left alone: the item then binds
            // exactly as it did before, keeping its own error instead of an invented one.
            let inferred : LogicalType? = Some(infer(operand)) catch {
              _ => None
            }
            match inferred {
              Some(type_) =>
                match type_ {
                  Struct(_) => {
                    let leaves = struct_unnest_leaves(
                      operand, type_, recursive, max_depth,
                    )
                    for leaf in leaves {
                      let (name, field_expr) = leaf
                      out.push(Item(expr=field_expr, as_name=Some(name)))
                    }
                  }
                  _ => out.push(item)
                }
              None => out.push(item)
            }
          }
          _ => out.push(item)
        }
    }
  }
  out
}

///|
/// How many STRUCT levels one `UNNEST` call flattens.
///
/// The same rule the parser and binder apply to a LIST: an ordinary call expands one level,
/// `max_depth := k` expands k levels, and `recursive := true` expands every level the static
/// type has (the clamp happens naturally, because a leaf field is not a STRUCT).
fn struct_unnest_levels(recursive : Bool, max_depth : Int32) -> Int32 {
  if max_depth > 0 {
    max_depth
  } else if recursive {
    2147483647
  } else {
    1
  }
}

///|
/// The `(column name, field-read expression)` pairs a STRUCT unnest expands into.
///
/// `remaining` is how many more STRUCT levels may be flattened. A non-STRUCT field is always a
/// leaf, whatever the requested depth: the row count must not change, so a LIST field is a
/// column, not an expansion.
fn struct_unnest_leaves(
  operand : Expr,
  type_ : LogicalType,
  recursive : Bool,
  max_depth : Int32,
) -> Array[(String, Expr)] {
  let leaves : Array[(String, Expr)] = []
  match type_ {
    Struct(fields) => {
      let remaining = struct_unnest_levels(recursive, max_depth) - 1
      for field in fields {
        collect_struct_unnest_leaves(
          field.name,
          FieldAccess(expr=operand, field=field.name),
          field.type_,
          remaining,
          leaves,
        )
      }
    }
    _ => ()
  }
  leaves
}

///|
fn collect_struct_unnest_leaves(
  name : String,
  expr : Expr,
  type_ : LogicalType,
  remaining : Int32,
  leaves : Array[(String, Expr)],
) -> Unit {
  match type_ {
    Struct(fields) =>
      if remaining > 0 {
        for field in fields {
          collect_struct_unnest_leaves(
            field.name,
            FieldAccess(expr~, field=field.name),
            field.type_,
            remaining - 1,
            leaves,
          )
        }
      } else {
        leaves.push((name, expr))
      }
    _ => leaves.push((name, expr))
  }
}

///|
/// Whether any `UNNEST` in this expression has a STRUCT operand.
///
/// Used to answer DuckDB's GROUP BY rejection by name: a struct unnest expands COLUMNS, and a
/// group key is one expression, so DuckDB refuses it with "UNNEST of struct cannot be used in
/// GROUP BY clause" (measured on 2.0.1). The operand type is inferred per node; a node whose
/// operand cannot be inferred is not this shape and keeps its own error.
fn expr_has_struct_unnest(schema : Schema, expr : Expr) -> Bool {
  let found : Array[Expr] = []
  collect_unnest_exprs(expr, found)
  for node in found {
    match node {
      Unnest(operand~, ..) => {
        let inferred : LogicalType? = Some(
          bind_expr(schema, operand).bound_type(),
        ) catch {
          _ => None
        }
        match inferred {
          Some(Struct(_)) => return true
          _ => ()
        }
      }
      _ => ()
    }
  }
  false
}

///|
/// Refuse a GROUP BY key that contains a struct unnest, with DuckDB's message.
fn reject_struct_unnest_group_keys(
  schema : Schema,
  groups : Array[Expr],
) -> Unit raise EngineError {
  for group in groups {
    if expr_has_struct_unnest(schema, group) {
      raise EngineError::Binder(
        message="UNNEST of struct cannot be used in GROUP BY clause",
      )
    }
  }
}
