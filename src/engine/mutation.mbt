///|
/// The `Scalar` cells of one row of a materialised relation.
fn relation_row(rel : Relation, row : Int32) -> Array[Scalar] {
  let values : Array[Scalar] = []
  for c = 0; c < rel.columns.length(); c = c + 1 {
    values.push(rel.columns[c].value_at(row))
  }
  values
}

///|
/// Bind a DML predicate and hold it to the boolean rule DuckDB applies in a condition position.
fn bind_dml_predicate(
  schema : Schema,
  predicate : Expr,
) -> BoundExpr raise EngineError {
  let bound = bind_expr(schema, predicate)
  match bound.bound_type() {
    Boolean | Null => ()
    _ =>
      raise EngineError::Binder(
        message="WHERE clause must be a boolean expression",
      )
  }
  bound
}

///|
/// Whether a predicate cell asks for the row to be acted on. A NULL predicate is SQL's
/// "unknown": DuckDB keeps the row (an UPDATE does not touch it, a DELETE does not remove it),
/// which is exactly what a WHERE filter does for a query.
fn predicate_is_true(column : Column, row : Int32) -> Bool {
  match column.value_at(row) {
    Bool(true) => true
    _ => false
  }
}

///|
/// The result of a DML statement: DuckDB returns one BIGINT column named Count holding the
/// number of rows the statement matched. The corpus reads it (a DELETE written as a `query I`
/// step), and returning no rows would be a wrong answer.
fn count_output(db : Database, count : Int32) -> QueryOutput raise EngineError {
  let relation = Relation::from_rows(["Count"], [BigInt], [
    [Scalar::Int(count.to_int64())],
  ])
  {
    names: relation.names,
    types: relation.types,
    chunks: relation_to_chunks(relation, db.vector_size),
  }
}

///|
/// Resolve a mutable local table for `DELETE`/`UPDATE`/`ALTER`, rejecting views and external tables.
fn resolve_mutable_local_table(
  db : Database,
  table : String,
  path : Array[String],
  op : String,
) -> Table raise EngineError {
  match resolve_table_target_parts(db, path, table) {
    LocalTable(found) => found
    LocalView(_) =>
      raise EngineError::Catalog(
        message="cannot " + op + " view '" + table + "'",
      )
    External(ext) =>
      raise EngineError::NotSupported(
        feature=op +
          " on external table '" +
          ext.catalog +
          "." +
          ext.schema +
          "." +
          ext.name +
          "'",
        detail="external catalogs support scan and insert only",
      )
  }
}

///|
/// Execute `DELETE FROM <table> [WHERE <expr>]`.
///
/// The predicate is evaluated ONCE over the scanned relation, so it sees every row exactly as a
/// SELECT's WHERE would; the survivors are staged and only then written back with their stored
/// identities. A row that is removed takes its identity with it and the freed number is never
/// handed out again (`next_rowid` is untouched), which is the oracle's rule.
fn execute_delete(
  db : Database,
  table : String,
  path : Array[String],
  where_ : Expr?,
) -> QueryOutput raise EngineError {
  let target = resolve_mutable_local_table(db, table, path, "DELETE")
  let (rel, origins) = build_source(
    db,
    Some(TableRef(name=table, path~, as_name=None)),
  )
  let predicate = match where_ {
    Some(condition) =>
      Some(
        eval_bound(
          rel,
          bind_dml_predicate(
            schema_with_origins(rel.names, rel.types, origins),
            condition,
          ),
        ),
      )
    None => None
  }
  let kept_rows : Array[Array[Scalar]] = []
  let kept_rowids : Array[Int64] = []
  for i = 0; i < rel.row_count; i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let remove = match predicate {
      Some(column) => predicate_is_true(column, i)
      None => true
    }
    if !remove {
      kept_rows.push(relation_row(rel, i))
      kept_rowids.push(target.rowids[i])
    }
  }
  let removed = rel.row_count - kept_rows.length()
  target.replace_rows(kept_rows, kept_rowids)
  // DuckDB's DELETE returns one row, one BIGINT column named Count, holding the number of rows
  // removed. The corpus reads that cell (`query I` over a DELETE), so an empty result would be a
  // wrong answer even though the table itself is right.
  count_output(db, removed)
}

///|
/// Execute `UPDATE <table> SET ... [FROM ...] [WHERE ...]`.
///
/// Every assignment reads the row's OLD values: DuckDB evaluates all right-hand sides against
/// the row being replaced, so `SET a = b, b = a` swaps the pair rather than reading the value
/// the previous assignment just wrote. Rows are staged first and written back only after every
/// matched row has evaluated and cast, so a failure on one row cannot leave the earlier rows
/// changed.
fn execute_update(
  db : Database,
  table : String,
  path : Array[String],
  table_alias : String?,
  assignments : Array[(String, Expr)],
  from : FromSource?,
  where_ : Expr?,
) -> QueryOutput raise EngineError {
  let target = resolve_mutable_local_table(db, table, path, "UPDATE")
  let (rel, origins) = build_source(
    db,
    Some(TableRef(name=table, path~, as_name=table_alias)),
  )
  // `UPDATE ... FROM` is a join: the predicate and the right-hand sides see the target row and
  // one source row at a time. The combined scope uses the same ORIGINS rule as a comma-FROM, so
  // an unqualified name that both sides define is the same ambiguous reference DuckDB reports.
  let (scope_names, scope_types, scope_origins, source) = match from {
    Some(source) => {
      let (source_rel, source_origins) = build_source(db, Some(source))
      (
        rel.names + source_rel.names,
        rel.types + source_rel.types,
        origins + source_origins,
        Some(source_rel),
      )
    }
    None => (rel.names, rel.types, origins, None)
  }
  let schema = schema_with_origins(scope_names, scope_types, scope_origins)
  // Resolve every assignment before any row is read: an unknown column, a second assignment to
  // the same column, or a non-boolean predicate is a statement that must not write anything.
  let assigned : Array[(Int32, BoundExpr)] = []
  for pair in assignments {
    let (column, value) = pair
    let index = match find_name(target.columns, column) {
      Some(found) => found
      None =>
        raise EngineError::Binder(
          message="Referenced update column " + column + " not found in table!",
        )
    }
    for existing in assigned {
      let (existing_index, _) = existing
      if existing_index == index {
        raise EngineError::Binder(
          message="Multiple assignments to same column \"" +
            target.columns[index] +
            "\"",
        )
      }
    }
    assigned.push((index, bind_expr(schema, value)))
  }
  let bound_where = match where_ {
    Some(condition) => Some(bind_dml_predicate(schema, condition))
    None => None
  }
  let new_rows : Array[Array[Scalar]] = []
  // DuckDB reports the number of rows the predicate MATCHED, not the number whose stored value
  // differs: `UPDATE t SET b = b` still counts every matched row (measured on 2.0.1).
  let mut matched = 0
  match source {
    None => {
      let predicate = match bound_where {
        Some(bound) => Some(eval_bound(rel, bound))
        None => None
      }
      for i = 0; i < rel.row_count; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let old = relation_row(rel, i)
        let matches = match predicate {
          Some(column) => predicate_is_true(column, i)
          None => true
        }
        if !matches {
          new_rows.push(old)
        } else {
          matched = matched + 1
          let one = Relation::from_rows(rel.names, rel.types, [old])
          let updated = old.copy()
          for pair in assigned {
            let (index, bound) = pair
            let value = eval_bound(one, bound).value_at(0)
            updated[index] = cast_scalar(
              value,
              bound.bound_type(),
              target.types[index],
            )
          }
          new_rows.push(updated)
        }
      }
    }
    Some(source_rel) =>
      for i = 0; i < rel.row_count; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let old = relation_row(rel, i)
        let mut chosen : Array[Scalar]? = None
        for j = 0; j < source_rel.row_count; j = j + 1 {
          if (j & 2047) == 0 {
            check_active_cancel()
          }
          let combined = old + relation_row(source_rel, j)
          let one = Relation::from_rows(scope_names, scope_types, [combined])
          let matches = match bound_where {
            Some(bound) => predicate_is_true(eval_bound(one, bound), 0)
            None => true
          }
          if matches {
            let updated = old.copy()
            for pair in assigned {
              let (index, bound) = pair
              let value = eval_bound(one, bound).value_at(0)
              updated[index] = cast_scalar(
                value,
                bound.bound_type(),
                target.types[index],
              )
            }
            match chosen {
              None => chosen = Some(updated)
              Some(first) => {
                // DuckDB updates a target row once even when the join finds several source
                // rows. Which of several DIFFERENT values it would keep is not a documented
                // rule, so an agreeing set is accepted and a disagreeing one is refused by
                // name: picking one would write a value the statement did not determine.
                let mut agree = true
                for pair in assigned {
                  let (index, _) = pair
                  if !values_identical(first[index], updated[index]) {
                    agree = false
                  }
                }
                if !agree {
                  raise EngineError::NotSupported(
                    feature="UPDATE ... FROM with several matching source rows",
                    detail="the join finds more than one source row for the same target row with different assigned values; DuckDB's choice between them is not a documented rule and this engine refuses to invent one",
                  )
                }
              }
            }
          }
        }
        match chosen {
          Some(row) => {
            matched = matched + 1
            new_rows.push(row)
          }
          None => new_rows.push(old)
        }
      }
  }
  target.replace_rows(new_rows, target.rowids)
  count_output(db, matched)
}

///|
/// Execute `ALTER TABLE <table> ALTER COLUMN <column> TYPE <type> USING (<expr>)`.
///
/// The USING expression runs against each row's OLD values: the column being altered keeps its old
/// type while the expression is evaluated (`list_transform(a, ...)` reads `a` as it was stored),
/// and the expression's result is then cast to the declared new type. DuckDB evaluates the whole
/// statement before writing, so a conversion failure or a constraint violation leaves the table
/// untouched; all new rows are therefore built before the declared type is changed.
fn execute_alter_column_type_using(
  db : Database,
  table : String,
  path : Array[String],
  column : String,
  type_ : LogicalType,
  using_ : Expr,
  using_sql : String,
) -> QueryOutput raise EngineError {
  let parts = if path.is_empty() { [table] } else { path }
  if parts.length() >= 2 && !is_builtin_catalog_or_schema_prefix(parts[0]) {
    let cat_name = parts[0]
    match find_external_catalog(db, cat_name) {
      Some(cat) =>
        match cat.execute_ddl {
          Some(cb) => {
            notify_external_catalog_used(cat.name)
            let ddl = "ALTER TABLE " +
              parts.map(quote_sql_ident).join(".") +
              " ALTER COLUMN " +
              quote_sql_ident(column) +
              " TYPE " +
              type_.nested_name() +
              " USING " +
              using_sql
            match cb(ddl) {
              Ok(_) => return QueryOutput::empty()
              Err(err) => raise err
            }
          }
          None => ()
        }
      None =>
        raise EngineError::Catalog(
          message="Catalog \"" + cat_name + "\" does not exist!",
        )
    }
  }
  let target = resolve_mutable_local_table(db, table, path, "ALTER")
  let index = match find_name(target.columns, column) {
    Some(found) => found
    None =>
      raise EngineError::Binder(
        message="Table \"" +
          table +
          "\" does not have a column with name \"" +
          column +
          "\"",
      )
  }
  // DuckDB refuses the rewrite outright when the column has a UNIQUE (or PRIMARY KEY) constraint:
  // "Cannot change the type of a column that has a UNIQUE or PRIMARY KEY constraint specified"
  // (measured on 2.0.1, a Binder error raised before any row is read). A NOT NULL constraint is
  // allowed and is checked against the rewritten rows below.
  for constraint in target.constraints {
    if (constraint.kind == Unique || constraint.kind == PrimaryKey) &&
      constraint.column.to_lower() == column.to_lower() {
      raise EngineError::Binder(
        message="Cannot change the type of a column that has a UNIQUE or PRIMARY KEY constraint specified",
      )
    }
  }
  if !logical_type_is_supported(type_) {
    raise EngineError::NotSupported(
      feature="column type " + type_.sql_name(),
      detail="this engine has no executable rule for this column type yet",
    )
  }
  // The scan carries the hidden rowid column; the USING expression binds against the SAME
  // relation a SELECT would read, so the old types are what it sees and every column of the row
  // is in scope (`USING (a || b)` may name another column).
  let (rel, origins) = build_source(
    db,
    Some(TableRef(name=table, path~, as_name=None)),
  )
  let bound = bind_expr(
    schema_with_origins(rel.names, rel.types, origins),
    using_,
  )
  let new_rows : Array[Array[Scalar]] = []
  for i = 0; i < rel.row_count; i = i + 1 {
    let old = relation_row(rel, i)
    let one = Relation::from_rows(rel.names, rel.types, [old])
    let value = eval_bound(one, bound).value_at(0)
    let updated = old.copy()
    updated[index] = cast_scalar(value, bound.bound_type(), type_)
    new_rows.push(updated)
  }
  // Constraints are checked against the WHOLE new row set before the declared type changes, so a
  // failure cannot leave a table whose type says one thing and whose stored rows say another.
  target.check_replacement_rows(new_rows)
  target.types[index] = type_
  target.replace_rows(new_rows, target.rowids)
  QueryOutput::empty()
}
