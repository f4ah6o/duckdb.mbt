///|
/// A stored sequence: one counter shared by every statement that names it.
///
/// The counter lives on this object, and the object lives in the database catalog. A resolved
/// `nextval` carries the object, not a copy of its value, so advancing it is what the next
/// statement observes. That is the difference between real sequence state and a plausible number.
pub(all) struct Sequence {
  name : String
  /// `TEMP`/`TEMPORARY`: the sequence lives in the connection's own temp scope.
  temp : Bool
  /// The FIRST value `nextval` produces. DuckDB's `START [WITH] n`; 1 when the option is absent.
  start : Int64
  /// The last value `nextval` produced. The next call produces one more.
  mut last_value : Int64
  /// Whether `nextval` has produced anything yet. `currval` before that is an explicit error:
  /// a sequence that was never used has no current value, and 0 would be a guess.
  mut started : Bool
  /// Monotonic commit version of the database at the last committed creation of this sequence.
  mut version : Int64
}

///|
/// Advance the sequence by one and return the new value.
///
/// The FIRST call answers `start` rather than `start + 1`, which is what DuckDB's `START 5` means
/// (measured on 2.0.1: `CREATE SEQUENCE s START 5; SELECT nextval('s')` is 5).
///
/// Overflow is refused rather than wrapped: a wrapped value would be a plausible number that
/// silently went backwards.
pub fn Sequence::next(self : Sequence) -> Int64 raise EngineError {
  if !self.started {
    // DuckDB pre-checks `start + increment` against MAXVALUE, so a sequence started AT the BIGINT
    // maximum reports exhaustion on its first `nextval` instead of answering it. Reproduced here
    // so the extreme start is the same rejection, not a value DuckDB never returns.
    if self.start == 9223372036854775807L {
      raise EngineError::InvalidInput(
        message="nextval: sequence '" +
          self.name +
          "' is exhausted (BIGINT maximum)",
      )
    }
    self.started = true
    self.last_value = self.start
    return self.start
  }
  if self.last_value == 9223372036854775807L {
    raise EngineError::InvalidInput(
      message="nextval: sequence '" +
        self.name +
        "' is exhausted (BIGINT maximum)",
    )
  }
  self.last_value = self.last_value + 1L
  self.last_value
}

///|
/// The last value `nextval` produced, without advancing.
pub fn Sequence::current(self : Sequence) -> Int64 raise EngineError {
  if !self.started {
    raise EngineError::Catalog(
      message="currval of sequence '" +
        self.name +
        "' is not yet defined in this session",
    )
  }
  self.last_value
}

///|
/// Case-insensitive sequence lookup in one schema layer.
fn find_sequence_layer(db : Database, name : String, temp : Bool) -> Sequence? {
  let target = name.to_lower()
  for i = 0; i < db.sequences.length(); i = i + 1 {
    if db.sequences[i].temp == temp && db.sequences[i].name.to_lower() == target {
      return Some(db.sequences[i])
    }
  }
  None
}

///|
/// Case-insensitive sequence lookup in the catalog (TEMP shadows persistent).
pub fn Database::find_sequence(self : Database, name : String) -> Sequence? {
  match find_sequence_layer(self, name, true) {
    Some(seq) => Some(seq)
    None => find_sequence_layer(self, name, false)
  }
}

///|
/// Whether a function name is one of the stateful sequence functions.
fn is_sequence_function(lower : String) -> Bool {
  lower == "nextval" || lower == "currval"
}

///|
/// Turn a sequence call into a node that carries the catalog entry it names.
///
/// Why this is a resolution pass and not a scalar function: a sequence advances once per
/// evaluated row, so the evaluator must reach mutable state. The scalar registry is pure by
/// design, and faking state there would either lose it or invent a number. Resolving the name
/// here -- where a `Database` is in hand -- leaves the evaluator one object to advance.
fn resolve_sequence_expr(db : Database, expr : Expr) -> Expr raise EngineError {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    // The REPLACE expressions and the COLUMNS predicate inside the marker can hold sequence calls.
    UnpackStar(spec~) =>
      UnpackStar(spec=resolve_sequences_in_star_spec(db, spec))
    ExportState(expr~) => ExportState(expr=resolve_sequence_expr(db, expr))
    Lambda(params~, body~) =>
      Lambda(params~, body=resolve_sequence_expr(db, body))
    Call(name~, args~, named~) => {
      let lower = name.to_lower()
      if is_sequence_function(lower) {
        return resolve_sequence_call(db, name, lower, args)
      }
      let resolved : Array[Expr] = []
      for arg in args {
        resolved.push(resolve_sequence_expr(db, arg))
      }
      let resolved_named : Array[(String, Expr)] = []
      for entry in named {
        let (field_name, value) = entry
        resolved_named.push((field_name, resolve_sequence_expr(db, value)))
      }
      Call(name~, args=resolved, named=resolved_named)
    }
    Unary(op~, operand~) =>
      Unary(op~, operand=resolve_sequence_expr(db, operand))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=resolve_sequence_expr(db, left),
        right=resolve_sequence_expr(db, right),
      )
    Cast(expr~, target~) => Cast(expr=resolve_sequence_expr(db, expr), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=resolve_sequence_expr(db, expr), target~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=resolve_sequence_expr(db, expr),
        other=resolve_sequence_expr(db, other),
        negated~,
      )
    ListLiteral(elements~) => {
      let resolved : Array[Expr] = []
      for element in elements {
        resolved.push(resolve_sequence_expr(db, element))
      }
      ListLiteral(elements=resolved)
    }
    StructLiteral(fields~) => {
      let resolved : Array[(String, Expr)] = []
      for field in fields {
        let (name, value) = field
        resolved.push((name, resolve_sequence_expr(db, value)))
      }
      StructLiteral(fields=resolved)
    }
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=resolve_sequence_expr(db, expr), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(operand=resolve_sequence_expr(db, operand), recursive~, max_depth~)
    // A window call holds expressions that are evaluated per input row (`arg`, `filter`) and a
    // list of ordering keys, so a sequence inside any of them resolves exactly as it would in a
    // projection. Leaving the node unresolved would turn a resolvable `nextval` into an unknown
    // scalar function instead.
    Window(
      func~,
      arg~,
      extra~,
      filter~,
      distinct~,
      aggregate_order_by~,
      partition_by~,
      order_by~,
      frame~,
      offset~,
      default_value~,
      window_ref~,
    ) => {
      let resolved_arg = match arg {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      let resolved_extra = match extra {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      let resolved_filter = match filter {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      let resolved_order : Array[OrderKey] = []
      for key in order_by {
        resolved_order.push({
          expr: resolve_sequence_expr(db, key.expr),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      let resolved_aggregate_order : Array[OrderKey] = []
      for key in aggregate_order_by {
        resolved_aggregate_order.push({
          expr: resolve_sequence_expr(db, key.expr),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      let resolved_partition : Array[Expr] = []
      for expr in partition_by {
        resolved_partition.push(resolve_sequence_expr(db, expr))
      }
      let resolved_offset = match offset {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      let resolved_default = match default_value {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      Window(
        func~,
        arg=resolved_arg,
        extra=resolved_extra,
        filter=resolved_filter,
        distinct~,
        aggregate_order_by=resolved_aggregate_order,
        partition_by=resolved_partition,
        order_by=resolved_order,
        frame~,
        offset=resolved_offset,
        default_value=resolved_default,
        window_ref~,
      )
    }
    IsNull(expr~, negated~) =>
      IsNull(expr=resolve_sequence_expr(db, expr), negated~)
    Case(conditions~, results~, else_~) => {
      let resolved_conditions : Array[Expr] = []
      for condition in conditions {
        resolved_conditions.push(resolve_sequence_expr(db, condition))
      }
      let resolved_results : Array[Expr] = []
      for result in results {
        resolved_results.push(resolve_sequence_expr(db, result))
      }
      let resolved_else = match else_ {
        Some(value) => Some(resolve_sequence_expr(db, value))
        None => None
      }
      Case(
        conditions=resolved_conditions,
        results=resolved_results,
        else_=resolved_else,
      )
    }
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
      let resolved_arg = match arg {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      let resolved_extra = match extra {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      // A FILTER predicate is evaluated once per input row, so a sequence inside it advances
      // there exactly as one in the argument does.
      let resolved_filter = match filter {
        Some(inner) => Some(resolve_sequence_expr(db, inner))
        None => None
      }
      // An aggregate's own ORDER BY is part of the call, so a sequence inside it resolves the
      // same way a sequence in the argument does.
      let resolved_order : Array[OrderKey] = []
      for key in order_by {
        resolved_order.push({
          expr: resolve_sequence_expr(db, key.expr),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      Aggregate(
        func~,
        arg=resolved_arg,
        extra=resolved_extra,
        distinct~,
        filter=resolved_filter,
        order_by=resolved_order,
      )
    }
    // Leaves, and the node an earlier resolution already produced.
    Literal(..) => expr
    Column(..) => expr
    SequenceCall(..) => expr
  }
}

///|
/// Validate one `nextval` / `currval` call and resolve its name.
///
/// Every refusal is explicit: an arity this engine does not implement, a name that is computed
/// per row, or a name that is not a sequence all raise instead of falling back to a number.
fn resolve_sequence_call(
  db : Database,
  original : String,
  lower : String,
  args : Array[Expr],
) -> Expr raise EngineError {
  if args.length() != 1 {
    raise EngineError::Binder(
      message=original + " takes exactly one argument: a sequence name",
    )
  }
  let name = match args[0] {
    Literal(value=Scalar::String(text), ..) => text
    _ =>
      raise EngineError::Binder(
        message=original +
          " requires a string literal sequence name; a name computed per row cannot be " +
          "resolved before execution",
      )
  }
  match db.find_sequence(name) {
    Some(sequence) => SequenceCall(sequence~, advance=lower == "nextval")
    None =>
      raise EngineError::Catalog(
        message="sequence '" + name + "' does not exist",
      )
  }
}

///|
/// Resolve every sequence call in a SELECT, including `VALUES` cells, the WHERE predicate,
/// GROUP BY and ORDER BY keys, and the aggregate arguments the aggregate path evaluates.
///
/// `plan_select` and the reference path both call this first, so the plan never has to carry a
/// database handle and no execution route can meet an unresolved `nextval`.
fn resolve_sequences_in_select(
  db : Database,
  stmt : SelectStmt,
) -> SelectStmt raise EngineError {
  let from = match stmt.from {
    Some(ValuesRef(rows~, as_name~, column_names~)) => {
      let resolved_rows : Array[Array[Expr]] = []
      for row in rows {
        let resolved_row : Array[Expr] = []
        for cell in row {
          resolved_row.push(resolve_sequence_expr(db, cell))
        }
        resolved_rows.push(resolved_row)
      }
      Some(ValuesRef(rows=resolved_rows, as_name~, column_names~))
    }
    other => other
  }
  let items : Array[SelectItem] = []
  for item in stmt.items {
    items.push(
      match item {
        Star => Star
        StarExpr(spec~) =>
          StarExpr(spec=resolve_sequences_in_star_spec(db, spec))
        Item(expr~, as_name~) =>
          Item(expr=resolve_sequence_expr(db, expr), as_name~)
      },
    )
  }
  let order_by : Array[OrderKey] = []
  for key in stmt.order_by {
    order_by.push({
      expr: resolve_sequence_expr(db, key.expr),
      descending: key.descending,
      nulls_first: key.nulls_first,
    })
  }
  let group_by : Array[Expr] = []
  for group in stmt.group_by {
    group_by.push(resolve_sequence_expr(db, group))
  }
  let where_ = match stmt.where_ {
    Some(predicate) => Some(resolve_sequence_expr(db, predicate))
    None => None
  }
  let having = match stmt.having {
    Some(predicate) => Some(resolve_sequence_expr(db, predicate))
    None => None
  }
  let limit = match stmt.limit {
    Some(expr) => Some(resolve_sequence_expr(db, expr))
    None => None
  }
  let offset = match stmt.offset {
    Some(expr) => Some(resolve_sequence_expr(db, expr))
    None => None
  }
  // A set operation's right-hand bodies are separate scopes: a nextval in one must be resolved
  // against the catalog exactly like one in the first body.
  let set_ops : Array[SetOp] = []
  for op in stmt.set_ops {
    set_ops.push({
      kind: op.kind,
      query: resolve_sequences_in_select(db, op.query),
    })
  }
  {
    distinct: stmt.distinct,
    items,
    from,
    where_,
    having,
    // A `nextval` in QUALIFY is resolved exactly like one in the select list: the predicate is
    // part of this statement's scope, not a separate one.
    qualify: match stmt.qualify {
      Some(expr) => Some(resolve_sequence_expr(db, expr))
      None => None
    },
    order_by,
    order_by_all: stmt.order_by_all,
    group_by,
    group_by_all: stmt.group_by_all,
    limit,
    limit_percent: stmt.limit_percent,
    offset,
    set_ops,
  }
}

///|
/// Resolve sequence calls inside a star expression's REPLACE expressions and COLUMNS
/// predicate. The spec is still DATA when sequences are resolved, so this walk has to happen
/// before expansion rather than relying on the later Item rewrite.
fn resolve_sequences_in_star_spec(
  db : Database,
  spec : StarSpec,
) -> StarSpec raise EngineError {
  let filter = match spec.filter {
    Some(StarColumns(parameter~, predicate~)) =>
      Some(
        StarColumns(parameter~, predicate=resolve_sequence_expr(db, predicate)),
      )
    other => other
  }
  let replace : Array[(String, Expr)] = []
  for entry in spec.replace {
    let (name, expr) = entry
    replace.push((name, resolve_sequence_expr(db, expr)))
  }
  {
    qualifier: spec.qualifier,
    filter,
    exclude: spec.exclude,
    replace,
    rename: spec.rename,
    as_name: spec.as_name,
  }
}
