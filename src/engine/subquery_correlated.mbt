///|
/// How a correlated subquery is resolved: one execution per DISTINCT outer binding, combined by
/// matching the outer row's values.
///
/// DuckDB evaluates a correlated subquery once per outer row (or decorrelates it into a semi-join,
/// which is the same answer). This engine has no semi-join operator and its resolver runs before
/// any outer row exists, so the shape it CAN answer exactly is this one: the body is run once per
/// distinct binding of the outer columns it reads, and the outer statement then picks the value
/// whose binding matches its own row. Every outer row matches exactly one binding -- the bindings
/// ARE the distinct values of the very expressions being matched, read from the same FROM -- so
/// the result is the per-row evaluation DuckDB performs, not an approximation of it.
///
/// The two bounds below are named refusals rather than allocations, for the same reason the
/// engine's cross-join bound is: the work here is one body execution per binding, so an unbounded
/// binding set would make one statement cost thousands of executions. Every corpus case reads one
/// or two columns over a handful of distinct rows.

///|
/// The most outer columns a correlated body may read.
let max_correlated_outer_columns : Int32 = 16

///|
/// The most distinct outer bindings a correlated body is evaluated for.
let max_correlated_outer_bindings : Int32 = 1024

///|
/// The outer query a correlated body reads its row from.
///
/// Only the FROM source is carried: a correlated body names an outer COLUMN, and that column is
/// read from the outer FROM one distinct binding at a time. There is no separate outer scope
/// object because there is nothing else to carry -- the executor is the caller's `run`.
priv struct OuterScope {
  from : FromSource
}

///|
/// Resolve a subquery body into the expression its value denotes in the row being projected.
///
/// `fold` turns ONE execution's relation into that value, which is what lets the `IN`, `ARRAY` and
/// scalar forms share this machinery: they differ in what a relation means, not in how the outer
/// row is bound.
///
/// An UNCORRELATED body keeps the old path exactly: one execution, one fold.
///
/// A CORRELATED body is answered only when `allow_correlation` says this form has a per-binding
/// rule; otherwise the form keeps its named refusal, so a form this engine has not measured is a
/// named gap instead of a guess.
fn resolve_subquery_value(
  db : Database,
  text : String,
  run : (SelectStmt) -> Relation raise EngineError,
  outer : OuterScope?,
  kind~ : String,
  allow_correlation~ : Bool,
  ctes~ : Array[(String, Array[String], String)] = [],
  fold~ : (Relation) -> (Expr, LogicalType) raise EngineError,
) -> Expr raise EngineError {
  let query = parse_subquery_body(db, text, ctes~)
  match run_or_error(run, query) {
    Ok(relation) => {
      let (value, _) = fold(relation)
      value
    }
    Err(error) =>
      match error {
        EngineError::Interrupted(..) => raise error
        _ =>
          match outer {
            None => raise error
            Some(scope) =>
              if allow_correlation {
                resolve_correlated_by_binding(query, run, scope, fold~)
              } else {
                raise refuse_correlation(error, kind)
              }
          }
      }
  }
}

///|
/// The named refusal a form keeps for a body that reads the outer row.
///
/// Only a body that fails to bind on a NAME is read as correlation: the outer query must have a
/// FROM (there is no row to read otherwise) and the inner binder must report the unknown-column
/// shape, so a genuine typo inside an independent subquery keeps its own binder error.
fn refuse_correlation(error : EngineError, kind : String) -> EngineError {
  match error {
    Binder(message~) =>
      if message.contains("does not exist in the current scope") {
        EngineError::NotSupported(
          feature="correlated " + kind,
          detail="DuckDB evaluates a subquery that reads the outer row once per row; this engine resolves one " +
            kind +
            " result before the outer statement is bound, so it cannot produce that value (the inner binder reported: " +
            message +
            ")",
        )
      } else {
        EngineError::Binder(message~)
      }
    _ => error
  }
}

///|
/// Resolve a correlated body by evaluating it once per distinct outer binding.
///
/// The columns the body reads from the outer row are DISCOVERED by running it: each execution
/// fails on the first name it cannot find, and that name is accepted as an outer column only when
/// the outer FROM actually has such a column (the probe is a real `SELECT <name> FROM <outer>`).
/// A name the outer FROM does not have keeps the body's own binder error, so a typo is not
/// silently read as correlation.
fn resolve_correlated_by_binding(
  query : SelectStmt,
  run : (SelectStmt) -> Relation raise EngineError,
  scope : OuterScope,
  fold~ : (Relation) -> (Expr, LogicalType) raise EngineError,
) -> Expr raise EngineError {
  // A `*` select item would see the injected binding column, because the binding is a FROM item
  // of the body. Refused BY NAME rather than answered with a wider row: the width check would
  // otherwise report "Subquery returns 2 columns" for a body that has one column.
  for item in query.items {
    match item {
      Star | StarExpr(..) =>
        raise EngineError::NotSupported(
          feature="correlated subquery with a `*` select list",
          detail="a correlated body is bound by adding the outer row's columns to its FROM, and `*` would expand them into the result; write the body's column list out instead",
        )
      Item(..) => ()
    }
  }
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let mut sample : Relation? = None
  let mut discovering = true
  while discovering {
    // A typed NULL is the placeholder: it is the one value that cannot make the body's own
    // expressions fail on a type mismatch, and the relation it returns still carries the body's
    // output types even when it has no rows.
    let placeholders : Array[Scalar] = Array::make(names.length(), Scalar::Null)
    let probe = inject_outer_binding(query, names, placeholders, types)
    match run_or_error(run, probe) {
      Ok(relation) => {
        sample = Some(relation)
        discovering = false
      }
      Err(error) => {
        let name = match correlated_column_of(error) {
          Some(found) => found
          None => raise error
        }
        if names.contains(name) {
          raise error
        }
        let column_type = probe_outer_column(run, scope.from, name) catch {
          EngineError::Interrupted(..) as interrupted => raise interrupted
          _ => raise error
        }
        names.push(name)
        types.push(column_type)
        if names.length() > max_correlated_outer_columns {
          raise EngineError::NotSupported(
            feature="correlated subquery over many outer columns",
            detail="the body reads " +
              names.length().to_string() +
              " columns of the outer row, above this engine's bound of " +
              max_correlated_outer_columns.to_string() +
              "; each is evaluated once per distinct binding",
          )
        }
      }
    }
  }
  let sample_relation = match sample {
    Some(relation) => relation
    None =>
      raise EngineError::Internal(
        message="a correlated subquery was resolved without a binding",
      )
  }
  // The sample execution ran with NULLs bound, so its ROWS mean nothing -- but its output TYPE is
  // the body's own output type, which is what the no-match arm of the CASE below needs. It also
  // performs the fold's own shape check ("Subquery returns 2 columns - expected 1").
  let (_, result_type) = fold(sample_relation)
  let bindings = enumerate_outer_bindings(run, scope.from, names, types)
  let mut result : Expr = Literal(value=Scalar::Null, logical_type=result_type)
  for binding in bindings {
    let (values, value_types) = binding
    let relation = run(inject_outer_binding(query, names, values, value_types))
    let (value, _) = fold(relation)
    let mut condition : Expr? = None
    for c = 0; c < names.length(); c = c + 1 {
      // IS NOT DISTINCT FROM, so a NULL binding matches a NULL outer value: the binding IS the
      // outer value, including when it is NULL.
      let one = IsDistinct(
        expr=Column(name=names[c], qualifier=None),
        other=Literal(value=values[c], logical_type=value_types[c]),
        negated=true,
      )
      condition = match condition {
        None => Some(one)
        Some(previous) => Some(Binary(op=And, left=previous, right=one))
      }
    }
    let when = match condition {
      Some(found) => found
      None =>
        Literal(value=Scalar::Bool(true), logical_type=LogicalType::Boolean)
    }
    result = Case(conditions=[when], results=[value], else_=Some(result))
  }
  result
}

///|
/// The column name a body failed to bind, from either error shape that can report one.
///
/// Two shapes carry it: the binder's own "column 'x' does not exist in the current scope", and the
/// implicit-LATERAL refusal of a lone `UNNEST(x)`, whose detail quotes the binder message it
/// swallowed (that is the shape `ARRAY(SELECT ... FROM UNNEST(<outer column>))` produces).
fn correlated_column_of(error : EngineError) -> String? {
  let text = match error {
    Binder(message~) => message
    NotSupported(detail~, ..) => detail
    _ => return None
  }
  let marker = "column '"
  let start = match text.find(marker) {
    Some(index) => index
    None => return None
  }
  let rest = text[start + marker.length():].to_owned()
  let end = match rest.find("'") {
    Some(index) => index
    None => return None
  }
  if !rest[end:].has_prefix("' does not exist in the current scope") {
    return None
  }
  Some(rest[:end].to_owned())
}

///|
/// The type of one outer column, or the body's own error when the outer FROM has no such column.
///
/// The probe is a real query (`SELECT <name> FROM <outer> LIMIT 0`), so the column resolves
/// through exactly the same rules the outer statement will use: a qualified reference that the
/// unqualified probe cannot resolve, or a name two outer sources both supply, fails here and the
/// caller keeps the body's binder error.
fn probe_outer_column(
  run : (SelectStmt) -> Relation raise EngineError,
  from : FromSource,
  name : String,
) -> LogicalType raise EngineError {
  let query = outer_select(
    from,
    [Item(expr=Column(name~, qualifier=None), as_name=None)],
    distinct=false,
    limit=Some(0L),
  )
  let relation = run(query)
  if relation.types.length() != 1 {
    raise EngineError::Binder(
      message="column '" + name + "' does not exist in the current scope",
    )
  }
  relation.types[0]
}

///|
/// The DISTINCT bindings of the outer columns the body reads, in the outer FROM's own row order.
///
/// `LIMIT` is the bound plus one, so the refusal below can tell "exactly at the bound" from
/// "above it" without materialising the rest.
fn enumerate_outer_bindings(
  run : (SelectStmt) -> Relation raise EngineError,
  from : FromSource,
  names : Array[String],
  types : Array[LogicalType],
) -> Array[(Array[Scalar], Array[LogicalType])] raise EngineError {
  let items : Array[SelectItem] = []
  for name in names {
    items.push(Item(expr=Column(name~, qualifier=None), as_name=None))
  }
  let query = outer_select(
    from,
    items,
    distinct=true,
    limit=Some(max_correlated_outer_bindings.to_int64() + 1L),
  )
  let relation = run(query)
  if relation.row_count > max_correlated_outer_bindings {
    raise EngineError::NotSupported(
      feature="correlated subquery over many distinct outer values",
      detail="the outer row supplies more than " +
        max_correlated_outer_bindings.to_string() +
        " distinct bindings for the columns the body reads, above this engine's bound; the body is evaluated once per binding",
    )
  }
  let bindings : Array[(Array[Scalar], Array[LogicalType])] = []
  for r = 0; r < relation.row_count; r = r + 1 {
    let values : Array[Scalar] = []
    let value_types : Array[LogicalType] = []
    for c = 0; c < names.length(); c = c + 1 {
      values.push(relation.columns[c].value_at(r))
      // The enumeration relation's own type, which is the outer column's type; `types` is only
      // the discovery-time declaration, used for the placeholders.
      value_types.push(
        if c < relation.types.length() {
          relation.types[c]
        } else {
          types[c]
        },
      )
    }
    bindings.push((values, value_types))
  }
  bindings
}

///|
/// The body with the outer columns bound to one row of values: a one-row VALUES source placed
/// BEFORE the body's own FROM items, as a comma-list item.
///
/// Placing it first is what makes a correlated `UNNEST` work: `FROM UNNEST(<outer list>)` becomes
/// the implicit-LATERAL form of a comma-separated FROM, which is the row-per-element rule DuckDB
/// uses for exactly this shape, instead of the lone-UNNEST refusal.
fn inject_outer_binding(
  query : SelectStmt,
  names : Array[String],
  values : Array[Scalar],
  types : Array[LogicalType],
) -> SelectStmt {
  if names.length() == 0 {
    return query
  }
  let row : Array[Expr] = []
  for i = 0; i < names.length(); i = i + 1 {
    let logical_type = if i < types.length() {
      types[i]
    } else {
      LogicalType::Null
    }
    row.push(Literal(value=values[i], logical_type~))
  }
  let source = ValuesRef(rows=[row], as_name=None, column_names=names)
  let from = match query.from {
    None => Some(source)
    Some(existing) => Some(CrossRef(items=[source, existing]))
  }
  { ..query, from, }
}

///|
/// A SELECT over the outer FROM, used for the two queries a correlated subquery needs.
fn outer_select(
  from : FromSource,
  items : Array[SelectItem],
  distinct~ : Bool,
  limit~ : Int64?,
) -> SelectStmt {
  {
    distinct,
    items,
    from: Some(from),
    where_: None,
    having: None,
    // The two queries a correlated subquery builds are plain SELECTs; a QUALIFY belongs to
    // neither shape.
    qualify: None,
    order_by: [],
    order_by_all: None,
    group_by: [],
    group_by_all: false,
    limit: match limit {
      Some(count) =>
        Some(Literal(value=Scalar::Int(count), logical_type=BigInt))
      None => None
    },
    limit_percent: false,
    offset: None,
    set_ops: [],
  }
}

///|
/// `ARRAY(SELECT ...)`'s value: the LIST of the body's single column, one element per row, in the
/// order the body produced its rows.
///
/// Measured on 2.0.1: an EMPTY body is the empty LIST of the column's type (not NULL), a NULL
/// element stays a NULL element, and a body with more than one column is the Binder error
/// "Subquery returns 2 columns - expected 1".
fn array_subquery_expr(
  relation : Relation,
) -> (Expr, LogicalType) raise EngineError {
  if relation.types.length() != 1 {
    raise EngineError::Binder(
      message="Subquery returns " +
        relation.types.length().to_string() +
        " columns - expected 1",
    )
  }
  let element = relation.types[0]
  let values : Array[Scalar] = []
  for r = 0; r < relation.row_count; r = r + 1 {
    values.push(relation.columns[0].value_at(r))
  }
  let list_type = LogicalType::List(element)
  (Literal(value=Scalar::List(values), logical_type=list_type), list_type)
}

///|
/// Run a SELECT and hand back its failure instead of raising it, so a caller can inspect WHICH
/// name a body failed to bind before deciding whether the failure is correlation.
fn run_or_error(
  run : (SelectStmt) -> Relation raise EngineError,
  query : SelectStmt,
) -> Result[Relation, EngineError] {
  let mut held : EngineError? = None
  let relation = run(query) catch {
    error => {
      held = Some(error)
      Relation::empty()
    }
  }
  match held {
    Some(error) => Err(error)
    None => Ok(relation)
  }
}
