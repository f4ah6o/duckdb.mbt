///|
/// What a binder resolves names against: the input schema.
priv struct Schema {
  names : Array[String]
  types : Array[LogicalType]
  /// Per-column FROM-item qualifier: the alias a source was given, or its table name when it was
  /// not aliased, and "" when the column has no FROM item to name it (a scope-free relation, a
  /// window placeholder, a projected output). It is what lets `t2.col2` name exactly one column
  /// when two FROM items share a column name, and what `t.*` filters on. `None` means the scope
  /// has no qualifier information at all, in which case a qualified reference falls back to the
  /// plain name rule below.
  origins : Array[String]?
  /// Per-column COLLATE name, or `None`. `None` (the whole field) means the scope carries no
  /// collation information; a table source passes its columns' names so a reference to a collated
  /// column binds to a marker the consumers below can apply or refuse.
  collations : Array[String?]?
}

///|
/// Which higher-order list function a `BHigherOrderList` node executes.
#derive(Eq)
priv enum HigherOrderKind {
  /// `list_transform(list, lambda)`: one output value per input element.
  Transform
  /// `list_filter(list, lambda)`: the elements whose predicate result is TRUE. A NULL or FALSE
  /// predicate drops the element (measured on 2.0.1: `list_filter([1,2,3], lambda x: NULL)` is
  /// the empty list), and a non-BOOLEAN predicate result is CAST to BOOLEAN first, which is why
  /// `list_filter([1,2], lambda x: 1)` keeps both elements.
  Filter
  /// `list_reduce(list, lambda[, initial])`: left fold with the lambda.
  Reduce
}

///|
/// An expression that has been bound: every column reference is an index, and every node
/// carries the type it will produce.
///
/// Why this type exists: the evaluator used to resolve names and infer types *while* executing,
/// so an unknown column surfaced only once rows were already being read, and the same name was
/// looked up again for every batch. Binding once turns both into a single pass that happens
/// before execution and can fail before any row is touched.
priv enum BoundExpr {
  /// A resolved column reference: index into the input relation, and its type.
  BColumn(Int32, LogicalType)
  /// A literal with its type already decided.
  BLiteral(Scalar, LogicalType)
  BUnary(UnaryOp, BoundExpr, LogicalType)
  BBinary(BinaryOp, BoundExpr, BoundExpr, LogicalType)
  BCast(BoundExpr, LogicalType)
  /// `TRY_CAST`: a cast that answers NULL where the conversion fails.
  BTryCast(BoundExpr, LogicalType)
  /// `TRY(expr)`: the inner expression's value, or NULL where a runtime value error occurred.
  BTry(BoundExpr, LogicalType)
  BIsNull(BoundExpr, Bool)
  /// `a IS [NOT] DISTINCT FROM b`. The flag is true for the NOT spelling, matching IsNull's.
  BIsDistinct(BoundExpr, BoundExpr, Bool)
  /// `NULLIF(a, b)`: `a` unless `a = b` is TRUE, in which case NULL. Both operands are
  /// evaluated ONCE, which is why this is a node rather than a CASE desugaring: a CASE would
  /// evaluate `a` both as the comparison operand and as the ELSE value, and a volatile
  /// expression such as `nextval('s')` would advance twice per row.
  BNullIf(BoundExpr, BoundExpr, LogicalType)
  BCase(Array[BoundExpr], Array[BoundExpr], BoundExpr?, LogicalType)
  /// A LIST literal: element expressions and the LIST type they produce.
  BList(Array[BoundExpr], LogicalType)
  /// A STRUCT literal: field names, their bound values, and the STRUCT type they produce.
  ///
  /// Both `{'a': 1}` and `struct_pack(a := 1)` arrive here, so the two spellings cannot end up
  /// with different field order or different types.
  BStruct(Array[(String, BoundExpr)], LogicalType)
  /// `struct_insert(base, name := value, ...)`: the base STRUCT value with the named fields
  /// added (or replaced), in the order DuckDB builds them.
  ///
  /// A node of its own rather than a call because the field NAMES are part of the result type
  /// and of the value: `scalar_type_for_call` sees only types, so a plain `BCall` could not
  /// append a named field. The base is evaluated once.
  BStructInsert(BoundExpr, Array[(String, BoundExpr)], LogicalType)
  /// A field read from a STRUCT value: the base expression, the field INDEX, and the field's
  /// type. The index is resolved here, so execution never searches by name.
  BStructField(BoundExpr, Int32, LogicalType)
  /// A field read from a VARIANT value: the base expression, the field NAME, and the result type,
  /// which is always VARIANT.
  ///
  /// The name cannot be resolved to an index at bind time, because the field set belongs to the
  /// value's run-time type rather than to a declared STRUCT. A key the value does not have is
  /// NULL (measured against 2.0.1), so this node never raises for a missing field.
  BVariantField(BoundExpr, String, LogicalType)
  /// A scalar call with resolved arguments and a decided result type.
  BCall(String, Array[BoundExpr], LogicalType)
  /// `unnest(list)`: bound for its TYPE, but expanded by the unnest operator and never by
  /// `eval_bound`. The payload is the list expression and the ELEMENT type the expansion
  /// produces. This mirrors `BAggregate`, which is likewise bound for typing and executed by
  /// another operator: a node that changes the shape of its result is not a scalar.
  ///
  /// The Int32 is how many LIST levels one output row unwraps: 1 for an ordinary UNNEST, and
  /// the `max_depth`/`recursive` count for DuckDB's recursive form. It is decided here from the
  /// operand's static nesting, because that is the only place the type is known.
  BUnnest(BoundExpr, Int32, LogicalType)
  /// `nextval('name')`: advance the sequence once per evaluated row. The payload is the catalog
  /// entry, so evaluation mutates the one state the next statement reads.
  BSequenceNext(Sequence, LogicalType)
  /// `currval('name')`: the last value the sequence produced, without advancing.
  BSequenceCurrent(Sequence, LogicalType)
  /// Aggregates bind for typing, but are executed by the aggregate path.
  /// An aggregate call. The trailing sort keys are the aggregate's own `ORDER BY`, already
  /// bound: they order the aggregate's INPUT, not the query's output.
  BAggregate(
    AggFunc,
    BoundExpr?,
    BoundExpr?,
    Bool,
    Array[PlanSortKey],
    LogicalType,
  )
  /// A higher-order list function: `list_transform`, `list_filter`, or `list_reduce`.
  ///
  /// The lambda body is bound against the OUTER schema extended at the FRONT with the parameter
  /// columns, so a parameter shadows an outer column of the same name (which is what DuckDB
  /// does: measured `SELECT list_transform([10], lambda y: y) FROM t(x, y)` is `[10]`) while an
  /// outer column the parameters do not name stays visible (capture). `outer_indices` maps each
  /// surviving outer column in that extended schema back to its index in the input relation, so
  /// execution rebuilds the per-element relation positionally instead of looking names up again.
  ///
  /// `initial` is `list_reduce`'s written initial value; it is `None` for the other two forms.
  BHigherOrderList(
    HigherOrderKind,
    BoundExpr,
    Int32,
    BoundExpr,
    Array[Int32],
    BoundExpr?,
    LogicalType,
  )
  /// An aggregate marked EXPORT_STATE: bound for its TYPE (the AGGREGATE_STATE the selector
  /// produces), executed by the aggregate operator, never by eval_bound. The payload is the
  /// ordinary aggregate node and the state type.
  BExportedAggregate(BoundExpr, LogicalType)
  /// finalize(state): the aggregate's answer, from a state value.
  BFinalize(BoundExpr, LogicalType)
  /// combine(left, right): one state covering both inputs.
  BCombine(BoundExpr, BoundExpr, LogicalType)
  /// to_aggregate_state(data, name, signature): a state built from a value.
  BToAggregateState(BoundExpr, LogicalType)
}

///|
/// The type a bound expression produces.
fn BoundExpr::bound_type(self : BoundExpr) -> LogicalType {
  match self {
    BColumn(_, type_) => type_
    BLiteral(_, type_) => type_
    BUnary(_, _, type_) => type_
    BBinary(_, _, _, type_) => type_
    BCast(_, type_) => type_
    BTryCast(_, type_) => type_
    BTry(_, type_) => type_
    BIsNull(_, _) => Boolean
    BIsDistinct(_, _, _) => Boolean
    BNullIf(_, _, type_) => type_
    BCall(_, _, type_) => type_
    BCase(_, _, _, type_) => type_
    BList(_, type_) => type_
    BStruct(_, type_) => type_
    BStructField(_, _, type_) => type_
    BVariantField(_, _, type_) => type_
    BAggregate(_, _, _, _, _, type_) => type_
    BExportedAggregate(_, type_) => type_
    BFinalize(_, type_) => type_
    BCombine(_, _, type_) => type_
    BToAggregateState(_, type_) => type_
    BUnnest(_, _, type_) => type_
    BStructInsert(_, _, type_) => type_
    BSequenceNext(_, type_) => type_
    BSequenceCurrent(_, type_) => type_
    BHigherOrderList(_, _, _, _, _, _, type_) => type_
  }
}

///|
/// One bound call argument plus the constant it contributes at bind time.
///
/// The lexer keeps a sign separate from a number, so `-1` is a negation of the literal `1`. It is
/// folded back here; without it an explicit `decimal_division` scale of `-1` would be reported as
/// a non-constant expression instead of the out-of-range scale the oracle reports. Only a
/// literal (optionally signed) is a constant this engine can read: `2 + 0` is constant to DuckDB
/// because DuckDB folds arithmetic, but this binder does not evaluate expressions, and treating
/// one as a scale would mean reading a value it never computed.
fn bound_scalar_arg(expr : BoundExpr) -> ScalarCallArg {
  let literal = match expr {
    BLiteral(value, _) => Some(value)
    BUnary(Negate, BLiteral(Int(value), _), _) =>
      if value == -9223372036854775808L {
        None
      } else {
        Some(Scalar::Int(-value))
      }
    BUnary(Plus, inner, _) => bound_scalar_arg(inner).literal
    // A LIST of constants is itself a constant. The regexp group-name variant needs the list
    // at bind time (it decides the STRUCT's field names), and without this it could only see
    // a list literal as a non-constant call argument and refuse a legal query.
    BList(elements, _) => {
      let values : Array[Scalar] = []
      let mut constant = true
      for element in elements {
        match bound_scalar_arg(element).literal {
          Some(value) => values.push(value)
          None => constant = false
        }
      }
      if constant {
        Some(Scalar::List(values))
      } else {
        None
      }
    }
    _ => None
  }
  { type_: expr.bound_type(), literal, }
}

///|
/// Evaluate a constant bound expression at bind time, or answer None when it is not a constant
/// this binder can read.
///
/// STATS needs the VALUE of its argument, not only its type, and only a value decided before
/// execution has statistics independent of the scan. The accepted forms are the ones
/// bound_scalar_arg reads, plus a cast: a literal, a signed integer literal, a list of constants,
/// and a CAST of any of those -- the cast is what gives a NULL::INT[] argument the declared
/// element type its child statistics need. A non-constant expression answers None so the caller
/// can refuse it by name; nothing here guesses a value.
fn bound_constant_value(
  expr : BoundExpr,
) -> (Scalar, LogicalType)? raise EngineError {
  match expr {
    BLiteral(value, type_) => Some((value, type_))
    BCast(inner, target) =>
      match bound_constant_value(inner) {
        Some(pair) => {
          let (value, from) = pair
          Some((cast_scalar(value, from, target), target))
        }
        None => None
      }
    BList(elements, type_) => {
      let values : Array[Scalar] = []
      let mut constant = true
      for element in elements {
        match bound_constant_value(element) {
          Some(pair) => {
            let (value, _) = pair
            values.push(value)
          }
          None => constant = false
        }
      }
      if constant {
        Some((Scalar::List(values), type_))
      } else {
        None
      }
    }
    // The lexer keeps a sign separate from a number, so -3 is a negation of the literal 3 and
    // -1.5 of the DECIMAL 1.5. Folding the sign here uses the engine's own unary rule, so the
    // folded value is exactly the value the evaluator would produce (including an out-of-range
    // BIGINT refusal). Other unary operators are not folded: STATS over them is refused by name.
    BUnary(op, inner, type_) => {
      let signed = match op {
        Negate | Plus => true
        _ => false
      }
      if !signed {
        None
      } else {
        match bound_constant_value(inner) {
          Some(pair) => {
            let (value, _) = pair
            Some((eval_unary_scalar(op, value), type_))
          }
          None => None
        }
      }
    }
    _ => None
  }
}

///|
/// Resolve every name and decide every type, before anything executes.

///|
/// The operation a higher-order list function name stands for, or None for any other call.
///
/// DuckDB registers three spellings per operation: the `list_` form, the `array_` form, and a
/// short generic one (`apply`, `filter`, `reduce`). They are the same function, so resolving the
/// name here keeps one binder and one evaluator rule for all of them.
fn higher_order_kind_of(name : String) -> HigherOrderKind? {
  match name {
    "list_transform" | "array_transform" | "list_apply" | "apply" =>
      Some(HigherOrderKind::Transform)
    "list_filter" | "array_filter" | "filter" => Some(HigherOrderKind::Filter)
    "list_reduce" | "array_reduce" | "reduce" => Some(HigherOrderKind::Reduce)
    _ => None
  }
}

///|
/// Bind `list_transform` / `list_filter` / `list_reduce` (and their `array_`/generic spellings).
///
/// The lambda is bound ONCE, against a schema whose FRONT columns are its parameters. Putting
/// them first is what makes a parameter shadow an outer column of the same name -- DuckDB's rule
/// -- while the columns the parameters do not name stay visible, which is the capture rule.
///
/// Refusals are by name where the pin's behaviour is not reproduced exactly: a reduce whose
/// lambda changes the accumulator type is NOT guessed, because the pin casts the accumulated
/// value into a parameter bound at the initial type and re-deriving that rule from one probe
/// would be a guess.
fn bind_higher_order_list(
  schema : Schema,
  name : String,
  kind : HigherOrderKind,
  args : Array[Expr],
  named : Array[(String, Expr)],
) -> BoundExpr raise EngineError {
  let is_reduce = kind == HigherOrderKind::Reduce
  let min_args = 2
  let max_args = if is_reduce { 3 } else { 2 }
  if named.length() > 0 || args.length() < min_args || args.length() > max_args {
    raise EngineError::Binder(
      message="No function matches the given name and argument types '" +
        name +
        "(...)'. You might need to add explicit type casts.",
    )
  }
  let list_expr = bind_expr(schema, args[0])
  let list_type = list_expr.bound_type()
  let elem_type = match list_type {
    List(inner) => inner
    Null => LogicalType::Null
    _ =>
      raise EngineError::Binder(
        message="Invalid LIST argument during lambda function binding!",
      )
  }
  let (params, body_expr) = match args[1] {
    Lambda(params~, body~) => (params, body)
    _ => raise EngineError::Binder(message="Invalid lambda expression!")
  }
  if is_reduce {
    if params.length() > 3 {
      raise EngineError::Binder(
        message="This lambda function only supports up to three lambda parameters!",
      )
    }
    if params.length() < 2 {
      raise EngineError::Binder(
        message="list_reduce expects a function with 2 or 3 arguments",
      )
    }
  } else if params.length() > 2 {
    raise EngineError::Binder(
      message="This lambda function only supports up to two lambda parameters!",
    )
  }
  // `sum(1)` inside a lambda is an aggregate over the ENCLOSING query's group, exactly like an
  // aggregate anywhere else in a scalar expression: measured on 2.0.1, `list_transform([10],
  // lambda x: sum(1) + x)` over a three-row table answers [13] (sum(1) = 3), the result type is
  // the aggregate's own (HUGEINT[]), and under a GROUP BY it is the group's sum. The aggregate
  // operator lifts it to a placeholder column (see `lift_aggregates`) and the body reads that
  // constant per element. What the aggregate may NOT do is read a lambda parameter: DuckDB
  // answers `list_transform([10], lambda x: sum(x))` with the Binder error "aggregate functions
  // cannot reference lambda parameters".
  let body_aggregates : Array[Expr] = []
  collect_grouped_aggregates(body_expr, body_aggregates)
  for aggregate in body_aggregates {
    match aggregate {
      Aggregate(arg~, extra~, order_by~, filter~, ..) =>
        for param in params {
          let in_argument = match arg {
            Some(inner) => expr_mentions_column(inner, param)
            None => false
          }
          let in_extra = match extra {
            Some(inner) => expr_mentions_column(inner, param)
            None => false
          }
          let in_filter = match filter {
            Some(inner) => expr_mentions_column(inner, param)
            None => false
          }
          let in_order_by = order_by.any(fn(key) {
            expr_mentions_column(key.expr, param)
          })
          if in_argument || in_extra || in_filter || in_order_by {
            raise EngineError::Binder(
              message="aggregate functions cannot reference lambda parameters",
            )
          }
        }
      _ => ()
    }
  }
  // `unnest` in a lambda body is DuckDB's Binder Error ("UNNEST in lambda expressions is not
  // supported"): the body produces one value per element, and a row expansion there would
  // change the number of elements. Refused by name rather than left to the per-element
  // evaluator, which has no rows to expand.
  if contains_unnest(body_expr) {
    raise EngineError::Binder(
      message="UNNEST in lambda expressions is not supported",
    )
  }
  let initial : BoundExpr? = if is_reduce && args.length() == 3 {
    Some(bind_expr(schema, args[2]))
  } else {
    None
  }
  // The accumulator's type: the written initial value's, or the element type when there is
  // none (the first element seeds the fold, as DuckDB does).
  let acc_type = match initial {
    Some(init) => init.bound_type()
    None => elem_type
  }
  let param_types : Array[LogicalType] = []
  for k = 0; k < params.length(); k = k + 1 {
    param_types.push(
      if is_reduce {
        if k == 0 {
          acc_type
        } else if k == 1 {
          elem_type
        } else {
          LogicalType::BigInt
        }
      } else if k == 0 {
        elem_type
      } else {
        LogicalType::BigInt
      },
    )
  }
  // The extended schema: lambda parameters first, then every outer column whose NAME the
  // parameters do not shadow. A shadowed column is dropped rather than kept beside the
  // parameter, because `find_in_schema` rejects a duplicate name as ambiguous.
  let ext_names : Array[String] = []
  let ext_types : Array[LogicalType] = []
  for k = 0; k < params.length(); k = k + 1 {
    ext_names.push(params[k])
    ext_types.push(param_types[k])
  }
  let lower_params = params.map(fn(param) { param.to_lower() })
  let outer_indices : Array[Int32] = []
  for j = 0; j < schema.names.length(); j = j + 1 {
    if !lower_params.contains(schema.names[j].to_lower()) {
      outer_indices.push(j)
    }
  }
  let ext_origins : Array[String]? = match schema.origins {
    Some(origins) =>
      if origins.length() == schema.names.length() {
        let built : Array[String] = Array::make(params.length(), "")
        for index in outer_indices {
          built.push(origins[index])
        }
        Some(built)
      } else {
        None
      }
    None => None
  }
  for j in outer_indices {
    ext_names.push(schema.names[j])
    ext_types.push(schema.types[j])
  }
  let body = bind_expr(
    {
      names: ext_names,
      types: ext_types,
      origins: ext_origins,
      collations: None,
    },
    body_expr,
  )
  let body_type = body.bound_type()
  let result_type = if list_type == LogicalType::Null {
    // The untyped NULL list: the pin answers a NULL of the NULL type whatever the body's type
    // is (measured: `typeof(list_transform(NULL, lambda x: x::VARCHAR))` is NULL), so the
    // body's type does not become the result type here.
    LogicalType::Null
  } else {
    match kind {
      // One output value per input element, so the result is a LIST of the body's type.
      HigherOrderKind::Transform => LogicalType::List(body_type)
      HigherOrderKind::Filter => LogicalType::List(elem_type)
      HigherOrderKind::Reduce =>
        if body_type != acc_type {
          raise EngineError::NotSupported(
            feature="list_reduce whose lambda returns a type different from its accumulator",
            detail="the accumulator is bound at " +
              acc_type.sql_name() +
              " and this lambda returns " +
              body_type.sql_name() +
              "; the pin casts between them, and this engine would have to rebind the body",
          )
        } else {
          body_type
        }
    }
  }
  BHigherOrderList(
    kind,
    list_expr,
    params.length(),
    body,
    outer_indices,
    initial,
    result_type,
  )
}

///|
fn bind_expr(schema : Schema, expr : Expr) -> BoundExpr raise EngineError {
  bind_expr_rewritable(schema, expr, true)
}

///|
/// Bind an expression, optionally skipping the collation rewrite at the TOP of it.
///
/// The rewrite runs on a comparison (or LIKE) whose operands must be normalised through one
/// collation -- an explicit `COLLATE`, or the session's `default_collation`. It returns the
/// rewritten comparison, which is bound with the rewrite DISABLED at its top so the default
/// collation is not applied a second time on the already-normalised operands. The operands
/// themselves are bound with the rewrite ENABLED, so a comparison nested inside one is still
/// normalised on its own.
fn bind_expr_rewritable(
  schema : Schema,
  expr : Expr,
  allow_collation_rewrite : Bool,
) -> BoundExpr raise EngineError {
  // A comparison (or LIKE) that names a collation is rewritten FIRST: the collation decides
  // which operand values are compared, so both sides are normalised before the ordinary
  // comparison rules bind them. After the rewrite no COLLATE is left on those operands.
  if allow_collation_rewrite {
    match rewrite_collated_comparison(schema, expr) {
      Some(rewritten) => return bind_expr_rewritable(schema, rewritten, false)
      None => ()
    }
  }
  match expr {
    // A scalar subquery is folded into a literal by resolve_subqueries_in_select before anything
    // is bound. Reaching one here means that pass did not run on this route, which is an
    // invariant violation rather than a value this layer may invent.
    ScalarSubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved scalar subquery",
        detail="a scalar subquery must be folded into a literal before binding; reaching this layer with one means that pass did not run on this route",
      )
    // The same rule for `x IN (SELECT ...)`: the resolver folds it into a membership test.
    InSubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved IN subquery",
        detail="x IN (SELECT ...) must be folded into a membership test before binding; reaching this layer with one means that pass did not run on this route",
      )
    // The same rule for `ARRAY(SELECT ...)`: the resolver folds it into a LIST literal.
    ArraySubquery(..) =>
      raise EngineError::NotSupported(
        feature="unresolved ARRAY subquery",
        detail="ARRAY(SELECT ...) must be folded into a LIST before binding; reaching this layer with one means that pass did not run on this route",
      )
    // `*COLUMNS(<star>)` is expanded into its CALL's argument list before binding (`expand_star_items`).
    // Reaching here means it was written where no expansion runs, which is the root-level refusal
    // DuckDB reports for the same spelling.
    UnpackStar(..) =>
      raise EngineError::Binder(
        message="*COLUMNS not allowed at the root level, use COLUMNS instead",
      )
    Literal(value~, logical_type~) =>
      BLiteral(value, if logical_type == Null { Null } else { logical_type })
    Column(name~, qualifier~) => {
      // A qualified star that reached binding is nested in an expression. `count(a.*)` is the
      // one position where DuckDB accepts it, and the aggregate arm below handles that case
      // before calling back here, so reaching this point means a use DuckDB rejects.
      if name == "*" {
        raise EngineError::Binder(
          message="STAR expression is only allowed as the root element of an expression. Use COLUMNS(*) instead.",
        )
      }
      match find_in_schema(schema, name, qualifier~) {
        Some(index) => {
          let column = BColumn(index, schema.types[index])
          // A column whose type carries a collation binds to the marker its consumers apply
          // (comparisons, COUNT(DISTINCT), HASH) or refuse by name. The stored value is
          // unchanged; see `collated_column_node_name`.
          match schema.collations {
            Some(collations) =>
              if index < collations.length() {
                match collations[index] {
                  Some(collation) =>
                    BCall(
                      collated_column_node_name,
                      [column, BLiteral(Scalar::String(collation), Varchar)],
                      schema.types[index],
                    )
                  None => column
                }
              } else {
                column
              }
            None => column
          }
        }
        None =>
          // `s.child_stats`: when the name after the dot is not a column, DuckDB reads the name
          // BEFORE the dot as a value and the one after it as a STRUCT field. Trying the plain
          // column first is what keeps `t.col` meaning a qualified column reference.
          match qualify_struct_field(schema, qualifier, name) {
            Some(field) => field
            None =>
              // `rowid` resolves to the hidden per-table identity when the scope has one; the
              // earlier `find_in_schema` already tried that. Reaching here means this scope has
              // no table identity to report -- a VALUES list, a derived table, a range, or a
              // comma-separated FROM with no single table. DuckDB rejects most of those too, but
              // the shape is still refused by NAME rather than answered: a scan position would
              // look right on the first scan and change meaning after a DELETE.
              if name.to_lower() == "rowid" {
                raise EngineError::NotSupported(
                  feature="rowid",
                  detail="rowid is a table's stored row identity; this scope has no table whose identity it could report",
                )
              } else {
                raise EngineError::Binder(
                  message="column '" +
                    name +
                    "' does not exist in the current scope",
                )
              }
          }
      }
    }
    Unary(op~, operand~) => {
      let inner = bind_expr(schema, operand)
      let inner_type = inner.bound_type()
      let result_type = if op == Not {
        if inner_type == Boolean || inner_type == Null {
          Boolean
        } else {
          raise EngineError::Binder(message="NOT requires a BOOLEAN operand")
        }
      } else if op == BitNot {
        if integer_bit_width(inner_type) > 0 || inner_type == Null {
          inner_type
        } else {
          raise EngineError::NotSupported(
            feature="bitwise NOT over a non-integer",
            detail=inner_type.sql_name() + " has no bitwise representation here",
          )
        }
      } else if inner_type == LogicalType::Variant {
        // Unary + and - over a VARIANT are DuckDB's BIGINT functions: measured on 2.0.1,
        // typeof(+1::VARIANT), typeof(-1::VARIANT) and typeof(-(1.5::VARIANT)) are all BIGINT
        // (and -(TRUE::VARIANT) is -1), so the operand is converted to BIGINT and the ordinary
        // integer rule applies -- including its conversion errors, which -(('a')::VARIANT)
        // raises exactly like DuckDB.
        BigInt
      } else if op == Plus {
        if inner_type.is_numeric() ||
          inner_type == Bignum ||
          inner_type == Interval ||
          inner_type == Null {
          inner_type
        } else {
          raise EngineError::Binder(
            message="No function matches the given name and argument types '+(" +
              inner_type.sql_name() +
              ")'",
          )
        }
      } else {
        inner_type
      }
      BUnary(op, inner, result_type)
    }
    Binary(op~, left~, right~) =>
      // `expr = ANY(list)` and `expr <> ALL(list)` are DuckDB's quantified comparisons over a
      // LIST. Rewriting them BEFORE binding the operands matters: `any(...)` is not a callable
      // function, so binding it first would report a missing function instead of answering the
      // comparison.
      match quantified_list_comparison(op, left, right) {
        Some(rewritten) => bind_expr(schema, rewritten)
        None => {
          let l = bind_expr(schema, left)
          let r = bind_expr(schema, right)
          // A collated COLUMN compares through its normalised text; the AST-level rewrite above
          // cannot see a column's collation because it lives in the catalog.
          let (l, r) = match collation_comparison_op(op) {
            true =>
              match collated_comparison_operands(l, r) {
                Some((left, right)) => (left, right)
                None => (l, r)
              }
            false => (l, r)
          }
          // The result type is read from the ORIGINAL operand types plus one fact the types cannot
          // carry: whether an operand is an untyped integer literal. An untyped integer literal
          // beside an UHUGEINT keeps the UHUGEINT type (`'340...'::UHUGEINT + 1` is exact) while a
          // typed INTEGER operand widens the pair to DOUBLE. DECIMAL operands are likewise NOT
          // coerced to each other before the result type is decided: DuckDB's width/scale rule
          // combines the two original widths, so coercing 0.1::DECIMAL(2,1) and 10.0::DECIMAL(3,1)
          // to one of them first would report DECIMAL(4,2) instead of DECIMAL(5,2).
          let result_type = binary_result_type_with_literals(
            op,
            l.bound_type(),
            unsigned_integer_literal(l),
            integer_literal_bound(l),
            r.bound_type(),
            unsigned_integer_literal(r),
            integer_literal_bound(r),
          )
          let (left, right) = coerce_pair(op, l, r)
          BBinary(op, left, right, result_type)
        }
      }
    Cast(expr~, target~) => BCast(bind_expr(schema, expr), target)
    TryCast(expr~, target~) => BTryCast(bind_expr(schema, expr), target)
    IsNull(expr~, negated~) => BIsNull(bind_expr(schema, expr), negated)
    IsDistinct(expr~, other~, negated~) => {
      let l = bind_expr(schema, expr)
      let r = bind_expr(schema, other)
      // The operands are compared FOR EQUALITY, so they obey exactly the equality operator's
      // coercion and type rules -- including the LIST pair whose ELEMENT types differ, which is
      // the pair DuckDB accepts (an empty list has element type NULL and [1, 2] has INTEGER; the
      // answer only needs each side's length). Asking binary_result_type instead of inventing a
      // rule keeps this one witness to the operator: a pair it rejects is DuckDB's own rejection
      // (a Binder/Conversion error), not a missing feature, so a statement error step that writes
      // such a pair stays a correct rejection.
      let (l, r) = coerce_pair(BinaryOp::Eq, l, r)
      let lt = l.bound_type()
      let rt = r.bound_type()
      if lt != rt && lt != Null && rt != Null {
        // The one cross-type pair this change accepts is the LIST family (LIST beside LIST, or
        // ARRAY beside LIST): their values compare structurally with values_identical, and an
        // empty list's NULL element type is comparable with any element type. That is the pair
        // the corpus refuses today (`[]` IS [NOT] DISTINCT FROM [1, 2]). Every other different
        // pair keeps the named refusal, because DuckDB would COERCE some of them (INTEGER
        // beside a numeric string, DATE beside TIMESTAMP) and this engine has no such rule;
        // turning those into rejections would be a hidden pass. A LIST beside a NON-list is the
        // exception: the oracle rejects it too (`Unimplemented type for cast`), so it is a
        // rejection here rather than a claim that the feature is missing.
        let list_family = (
            lt is List(_) ||
            rt is List(_) ||
            lt is Array(_, _) ||
            rt is Array(_, _)
          ) &&
          comparable(lt, rt)
        if !list_family {
          // "A list beside a NON-list" is the pair the oracle rejects itself, with a
          // conversion error; two LIST-family operands that got here are a different case
          // (their ELEMENT types are not comparable) and DuckDB answers those by comparing
          // the rendered lists, so they stay a named refusal.
          let list_beside_non_list = match (lt, rt) {
            (List(_), other) => !(other is List(_) || other is Array(_, _))
            (other, List(_)) => !(other is List(_) || other is Array(_, _))
            (Array(_, _), other) => !(other is List(_) || other is Array(_, _))
            (other, Array(_, _)) => !(other is List(_) || other is Array(_, _))
            _ => false
          }
          if list_beside_non_list {
            raise EngineError::Binder(
              message="cannot compare " +
                lt.sql_name() +
                " with " +
                rt.sql_name(),
            )
          } else {
            raise EngineError::NotSupported(
              feature="IS DISTINCT FROM between different types",
              detail=lt.sql_name() +
                " and " +
                rt.sql_name() +
                " have no implemented comparison coercion",
            )
          }
        }
      }
      BIsDistinct(l, r, negated)
    }
    Case(conditions~, results~, else_~) => {
      let bound_conditions = conditions.map(fn(c) raise EngineError {
        let bound_cond = bind_expr(schema, c)
        let cond_ty = bound_cond.bound_type()
        if cond_ty == Boolean || cond_ty == Null {
          bound_cond
        } else if can_coerce_to_boolean(cond_ty) {
          BCast(bound_cond, Boolean)
        } else {
          raise EngineError::Binder(
            message="CASE condition must be BOOLEAN, got " + cond_ty.sql_name(),
          )
        }
      })
      let bound_results = results.map(r => bind_expr(schema, r))
      let bound_else = match else_ {
        Some(value) => Some(bind_expr(schema, value))
        None => None
      }
      let result_type = case_result_type(
        bound_results.map(fn(branch) { branch.bound_type() }),
        match bound_else {
          Some(value) => Some(value.bound_type())
          None => None
        },
      )
      // DuckDB casts every arm to the CASE's common type, and a widened arithmetic arm is
      // observable: the DECIMAL(2,1) arm 1.0 contributes 1.0 as a DOUBLE, and the INTEGER arm 1
      // contributes 1.00 in a DECIMAL(11,1). The cast is the ordinary implicit cast, and only an
      // arm whose type the rule accepted can differ, so no pair is coerced that `case_result_type`
      // did not name. Without it `column_from_scalars` would keep the arm's payload under the
      // widened type -- a DECIMAL unscaled integer in a DOUBLE column, which is a plausible wrong
      // value rather than the oracle's cast.
      let cast_arm = fn(arm : BoundExpr) {
        if arm.bound_type() == result_type {
          arm
        } else {
          BCast(arm, result_type)
        }
      }
      BCase(
        bound_conditions,
        bound_results.map(cast_arm),
        match bound_else {
          Some(arm) => Some(cast_arm(arm))
          None => None
        },
        result_type,
      )
    }
    ListLiteral(elements~) => {
      let bound = elements.map(e => bind_expr(schema, e))
      // DuckDB treats a STRING LITERAL as untyped in a list literal: it adopts the other
      // elements' common type instead of forcing VARCHAR (measured on 2.0.1: [1, '2', 3] is
      // INTEGER[] and [1, '2', 3]::INT[] is [1, 2, 3], while a TYPED varchar column beside an
      // integer is a refusal). Only a literal written as a string is adoptable; an expression
      // whose type happens to be VARCHAR is not.
      let literal_strings : Array[Bool] = elements.map(fn(e) {
        match e {
          Literal(value=String(_), ..) => true
          _ => false
        }
      })
      let typed_types : Array[LogicalType] = []
      for i = 0; i < bound.length(); i = i + 1 {
        if !literal_strings[i] {
          typed_types.push(bound[i].bound_type())
        }
      }
      let has_typed_value = typed_types.any(fn(type_) {
        type_ != LogicalType::Null && type_ != LogicalType::Unknown
      })
      let inner = if literal_strings.any(fn(is_string) { is_string }) &&
        !has_typed_value {
        // Every typed element is NULL (or there is none): the string literals decide VARCHAR.
        LogicalType::Varchar
      } else {
        list_element_type(typed_types)
      }
      // Elements whose type the common type widens are CAST, so the value and the declared
      // element type agree: `[1.33, 10.0]` must render 10.00, not 10.0. A NULL element and
      // a STRUCT/LIST element that only absorbed NULL fields need no cast, and forcing one
      // there would hit the separate STRUCT-cast refusal.
      let casted : Array[BoundExpr] = []
      for i = 0; i < bound.length(); i = i + 1 {
        let value = bound[i]
        let value_type = value.bound_type()
        if value_type == inner {
          casted.push(value)
        } else if literal_strings[i] && inner != LogicalType::Varchar {
          // The untyped string is cast to the adopted element type here; a value that cannot be
          // converted ('a' in an INTEGER list) raises the cast's own Conversion error.
          casted.push(BCast(value, inner))
        } else if value_type == LogicalType::Boolean && inner.is_numeric() {
          // A BOOLEAN element beside a numeric common type carries the cast, so the values and
          // the declared element type agree ([true, false, 1] holds INTEGER 1 and 0).
          casted.push(BCast(value, inner))
        } else if value_type.is_numeric() && inner.is_numeric() {
          // A DECIMAL element is rounded to the list's common scale by the CAST itself, which
          // implements DuckDB's half-away-from-zero rule (`cast_to_decimal`): the corpus's
          // decimal_automatic_cast list rounds 9.999... at scale 35 to 10.000 at scale 3.
          casted.push(BCast(value, inner))
        } else {
          casted.push(value)
        }
      }
      BList(casted, LogicalType::List(inner))
    }
    StructLiteral(fields~) => {
      // Duplicate names are refused here, which is where DuckDB refuses them and with the same
      // reason: two fields of one name would make rendering, typeof and field access disagree
      // about which value a name means.
      let seen : Array[String] = []
      let bound : Array[(String, BoundExpr)] = []
      let field_types : Array[StructField] = []
      for field in fields {
        let (name, expr) = field
        let lower = name.to_lower()
        if seen.contains(lower) {
          raise EngineError::Binder(
            message="Duplicate named argument \"" +
              name +
              "\" in function call to \"struct_pack\"",
          )
        }
        seen.push(lower)
        let value = bind_expr(schema, expr)
        field_types.push({ name, type_: value.bound_type(), })
        bound.push((name, value))
      }
      BStruct(bound, LogicalType::Struct(field_types))
    }
    FieldAccess(expr~, field~) => {
      let base = bind_expr(schema, expr)
      match base.bound_type() {
        Struct(fields) =>
          match struct_field_index(fields, field) {
            Some(index) => BStructField(base, index, fields[index].type_)
            None =>
              raise EngineError::Binder(
                message="Could not find key \"" + field + "\" in struct",
              )
          }
        // A VARIANT's field set is not in its type, so every name is bound and resolved against
        // the value at run time; a key the value does not have is NULL (measured against 2.0.1),
        // which is why this arm never raises for an unknown name.
        Variant => BVariantField(base, field, LogicalType::Variant)
        other =>
          raise EngineError::Binder(
            message="field access '.' requires a STRUCT value, got " +
              other.sql_name(),
          )
      }
    }
    Call(name~, args~, named~) => {
      // `expr COLLATE name`: the name is validated here (a Catalog error for a collation the
      // oracle does not have) and the operand's VALUE is the unchanged VARCHAR. The clause
      // itself is consumed by the comparison/grouping/ordering paths, which rewrite the
      // expression before binding; a collated value projected on its own is the original
      // string, which is exactly what 2.0.1 answers (`typeof` is still VARCHAR).
      if name == collate_node_name {
        let collation = if args.length() == 2 {
          match args[1] {
            Literal(value=String(text), ..) => text
            _ =>
              raise EngineError::Internal(
                message="collate node without a collation name",
              )
          }
        } else {
          raise EngineError::Internal(
            message="collate node without exactly two arguments",
          )
        }
        ignore(collation_steps(collation))
        let inner = bind_expr(schema, args[0])
        match inner.bound_type() {
          Varchar => ()
          _ =>
            raise EngineError::Binder(
              message="collations are only supported for type varchar",
            )
        }
        return inner
      }
      // The aggregate-state functions are scalar-shaped but their result type is decided by the
      // STATE's type, not by a fixed signature, so they bind here before the scalar registry.
      match name.to_lower() {
        "finalize" => return bind_finalize(schema, args)
        "combine" => return bind_combine(schema, args)
        "to_aggregate_state" => return bind_to_aggregate_state(schema, args)
        _ => ()
      }
      // `INTERVAL (expr) unit`, desugared by the parser into this internal call. The amount is
      // cast to DOUBLE here, which is the type DuckDB's transform uses: a DECIMAL stays exact
      // while it is truncated, and a VARCHAR must spell a number (the CAST raises the same
      // conversion error it would anywhere else). The unit is a literal the parser already
      // validated; re-reading it here keeps the parser from being the only place that knows it.
      if name == interval_amount_call() {
        if args.length() != 2 || named.length() != 0 {
          raise EngineError::Internal(
            message="the INTERVAL amount constructor was bound with the wrong shape",
          )
        }
        let unit_word = match args[1] {
          Literal(value=Scalar::String(word), ..) => word
          _ =>
            raise EngineError::Internal(
              message="the INTERVAL amount constructor needs a unit literal",
            )
        }
        match interval_amount_unit_of(unit_word.to_lower()) {
          Some(_) => ()
          None =>
            raise EngineError::Internal(
              message="the INTERVAL amount constructor carried an unknown unit '" +
                unit_word +
                "'",
            )
        }
        let amount = bind_expr(schema, args[0])
        return BCall(
          name,
          [BCast(amount, Double), BLiteral(Scalar::String(unit_word), Varchar)],
          Interval,
        )
      }
      match higher_order_kind_of(name.to_lower()) {
        Some(kind) =>
          return bind_higher_order_list(schema, name, kind, args, named)
        None => ()
      }
      // `struct_insert(base, name := value, ...)` is the one function whose named arguments are
      // DATA (the field names to add), not parameter names. Duplicate names are rejected the way
      // DuckDB rejects them: an added name that already exists is a duplicate ENTRY, and the same
      // name written twice is a duplicate ARGUMENT. Both are binder errors.
      if name.to_lower() == "struct_insert" {
        if named.length() == 0 {
          raise EngineError::InvalidInput(
            message="Can't insert nothing into a STRUCT",
          )
        }
        if args.length() != 1 {
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'struct_insert(...)': the first argument must be the STRUCT to insert into",
          )
        }
        let base = bind_expr(schema, args[0])
        let base_fields = match base.bound_type() {
          Struct(fields) => fields
          other =>
            raise EngineError::Binder(
              message="No function matches the given name and argument types 'struct_insert(" +
                other.sql_name() +
                ", ...)': the first argument must be a STRUCT",
            )
        }
        let additions : Array[(String, BoundExpr)] = []
        for entry in named {
          let (field_name, value_expr) = entry
          for existing in base_fields {
            if existing.name == field_name {
              raise EngineError::Binder(
                message="Duplicate struct entry name \"" + field_name + "\"",
              )
            }
          }
          for existing in additions {
            let (seen, _) = existing
            if seen == field_name {
              raise EngineError::Binder(
                message="Duplicate named argument \"" +
                  field_name +
                  "\" in function call to \"struct_insert\"",
              )
            }
          }
          additions.push((field_name, bind_expr(schema, value_expr)))
        }
        let fields : Array[StructField] = []
        for field in base_fields {
          fields.push(field)
        }
        for entry in additions {
          let (field_name, value) = entry
          fields.push({ name: field_name, type_: value.bound_type(), })
        }
        return BStructInsert(base, additions, LogicalType::Struct(fields))
      }
      // `union_value(tag := value)`: DuckDB's UNION constructor. The tag names the member and
      // the result type is UNION(tag <value's type>) -- measured: typeof(union_value(a := 1))
      // is UNION(a INTEGER).
      if name.to_lower() == "union_value" {
        if named.length() != 1 || args.length() != 0 {
          raise EngineError::Binder(
            message="union_value requires exactly one named argument",
          )
        }
        let (tag, value_expr) = named[0]
        let member_value = bind_expr(schema, value_expr)
        return BCall(
          "union_value",
          [BLiteral(Scalar::String(tag), Varchar), member_value],
          UnionType([(tag, member_value.bound_type())]),
        )
      }
      // `union_extract(u, 'tag')`: the active member's value. The tag must be a member of the
      // UNION type (measured Binder error otherwise: 'Could not find key "b" in union'), and a
      // NULL-constant union folds to an UNTYPED NULL -- which is what makes
      // typeof(union_extract(NULL::UNION(a DATE, b INT), 'a')) answer "NULL" on 2.0.1.
      if name.to_lower() == "union_extract" {
        if args.length() != 2 {
          raise EngineError::Binder(
            message="union_extract takes exactly two arguments",
          )
        }
        let base = bind_expr(schema, args[0])
        let tag = match args[1] {
          Literal(value=Scalar::String(text), ..) => text
          _ =>
            raise EngineError::Binder(
              message="union_extract requires a string literal tag",
            )
        }
        let member_type = match base.bound_type() {
          UnionType(tags) => {
            let mut found : LogicalType? = None
            for entry in tags {
              let (candidate, type_) = entry
              if candidate == tag {
                found = Some(type_)
              }
            }
            match found {
              Some(type_) => type_
              None =>
                raise EngineError::Binder(
                  message="Could not find key \"" + tag + "\" in union",
                )
            }
          }
          _ =>
            raise EngineError::Binder(
              message="union_extract requires a UNION-typed first argument",
            )
        }
        match bound_constant_value(base) {
          Some((Scalar::Null, _)) => return BLiteral(Scalar::Null, Null)
          _ =>
            return BCall(
              "union_extract",
              [base, BLiteral(Scalar::String(tag), Varchar)],
              member_type,
            )
        }
      } else {
        ()
      }
      if named.length() > 0 {
        // A named argument on any other function: this engine's function registry has no
        // parameter names to bind it to, and guessing a position would answer a different
        // question than the one written. Refused by name rather than as a binder error, because
        // DuckDB accepts several of these spellings (`abs(x := 3)`).
        raise EngineError::NotSupported(
          feature="named arguments for " + name,
          detail="f(name := value) names a function parameter; this engine's functions have no parameter names to bind it to",
        )
      }
      // `TRY(expr)` is an error-to-NULL wrapper, not a scalar function: it needs the inner
      // expression's runtime failures, which only an execution node can intercept. Catching
      // here also keeps the refusal for an unimplemented inner construct honest -- TRY must
      // never turn a missing feature into a plausible NULL.
      if name.to_lower() == "try" {
        if args.length() != 1 {
          raise EngineError::Binder(message="try takes exactly one argument")
        }
        let inner = bind_expr(schema, args[0])
        if inner.contains_sequence() {
          raise EngineError::NotSupported(
            feature="TRY(expr) over a sequence-advancing expression",
            detail="TRY evaluates its argument per row, and re-evaluating nextval/currval would advance the sequence a different number of times than DuckDB",
          )
        }
        return BTry(inner, inner.bound_type())
      }
      // `NULLIF(a, b)` is defined as `CASE WHEN a = b THEN NULL ELSE a END`, but the
      // comparison is the ordinary three-valued equality, so `NULLIF(1, NULL)` is 1 and
      // `NULLIF(NULL, 1)` is NULL without a second rule. Its result type is the FIRST
      // argument's, oracle-checked against 2.0.1 (`typeof(NULLIF(NULL, 'a'))` is `NULL`).
      // Bound as a dedicated node so each argument is evaluated once.
      if name.to_lower() == "nullif" {
        if args.length() != 2 {
          raise EngineError::Binder(
            message="nullif takes exactly two arguments",
          )
        }
        let first = bind_expr(schema, args[0])
        let second = bind_expr(schema, args[1])
        // NULLIF's equality is the ordinary `a = b` comparison, so the session default
        // collation decides it too. Measured on 2.0.1: with `default_collation='nocase'`,
        // `NULLIF('a', 'A')` is NULL. An explicit COLLATE inside an argument is not applied by
        // this node's equality, so that combination is refused rather than compared binary.
        match session_default_collation() {
          Some(name) => {
            let first_type = first.bound_type()
            let second_type = second.bound_type()
            if first_type == Varchar && second_type == Varchar {
              if expr_contains_collation(args[0]) ||
                expr_contains_collation(args[1]) {
                raise EngineError::NotSupported(
                  feature="NULLIF with COLLATE under SET default_collation",
                  detail="NULLIF's equality is the ordinary comparison, which this engine applies the session default to; an explicit COLLATE inside an argument would have to win over it, and that composition is not implemented",
                )
              }
              return BNullIf(
                bind_expr(schema, apply_collation(args[0], name)),
                bind_expr(schema, apply_collation(args[1], name)),
                Varchar,
              )
            }
          }
          None => ()
        }
        // The operands are compared AS BOUND, not through a promoted pair. Promoting `first`
        // and returning the promoted value under the original type is how `NULLIF(1, 2.0)`
        // once answered 0: the DECIMAL 1 was relabelled INTEGER and read as its default
        // value. The evaluator's equality already compares integers, decimals and floating
        // values exactly, and it refuses a pair it has no rule for rather than guessing.
        return BNullIf(first, second, first.bound_type())
      }
      // `typeof` is a property of the argument's TYPE, not of its data, so it is answered at bind
      // time from the type the binder already decided. Folding it to a literal keeps it exact for
      // every type the binder can name -- including DECIMAL(w,s), which has no Scalar to inspect --
      // and costs nothing per row. It also keeps `typeof` and the engine's own reported schema
      // from drifting apart, which is the point of the function.
      if name.to_lower() == "typeof" {
        if args.length() != 1 {
          raise EngineError::Binder(message="typeof takes exactly one argument")
        }
        let inner = bind_expr(schema, args[0])
        return BLiteral(Scalar::String(inner.bound_type().sql_name()), Varchar)
      }
      // STATS(expr) reports DuckDB's statistics for the expression as a VARIANT. DuckDB reads
      // them off the scan's zonemaps AFTER filter propagation, which this engine has no machinery
      // for; only a CONSTANT argument has statistics that are a property of the value itself, so
      // that is the one shape answered here. Everything else is refused by name rather than
      // answered with a plausible-looking guess.
      if name.to_lower() == "stats" {
        if args.length() != 1 {
          raise EngineError::Binder(message="stats takes exactly one argument")
        }
        let inner = bind_expr(schema, args[0])
        let constant = bound_constant_value(inner)
        return match constant {
          Some((value, type_)) =>
            BLiteral(stats_of_constant(value, type_), LogicalType::Variant)
          None =>
            // A non-constant argument is evaluated by `stats_of_bound_expression` against the
            // relation the projection reads (binder.mbt's BCall arm routes the name there). With
            // the optimizer disabled DuckDB's propagation does not run and STATS answers NULL,
            // measured on 2.0.1; the flag is part of the session channel.
            if optimizer_enabled() {
              BCall("stats", [inner], LogicalType::Variant)
            } else {
              BLiteral(Scalar::Null, LogicalType::Variant)
            }
        }
      }
      // `is_histogram_other_bin(x)`: whether x is the sentinel value histogram() uses for its
      // "other" bucket. Oracle-checked against DuckDB 2.0.1, the sentinel is the type's MAXIMUM
      // for the integral types and for DECIMAL(p,s) (10^p-1 at scale s); a LIST's sentinel is the
      // empty list; FLOAT/DOUBLE, DATE, TIMESTAMP, VARCHAR, BOOLEAN, BLOB, INTERVAL and STRUCT
      // have no sentinel and always answer false; a NULL value answers NULL. The rule is
      // DESUGARED into an equality against the sentinel rather than evaluated in the scalar
      // registry, because the registry sees boxed values (127 is an Int whether it came from a
      // TINYINT or a BIGINT) while the binder is where the argument's type is known.
      // Three-valued equality then gives the NULL answer for free instead of as a second rule.
      if name.to_lower() == "is_histogram_other_bin" {
        if args.length() != 1 {
          raise EngineError::Binder(
            message="is_histogram_other_bin takes exactly one argument",
          )
        }
        let inner = bind_expr(schema, args[0])
        return match inner.bound_type() {
          Null => BLiteral(Scalar::Null, Boolean)
          TinyInt =>
            BBinary(Eq, inner, BLiteral(Scalar::Int(127L), TinyInt), Boolean)
          SmallInt =>
            BBinary(Eq, inner, BLiteral(Scalar::Int(32767L), SmallInt), Boolean)
          Integer =>
            BBinary(
              Eq,
              inner,
              BLiteral(Scalar::Int(2147483647L), Integer),
              Boolean,
            )
          BigInt =>
            BBinary(
              Eq,
              inner,
              BLiteral(Scalar::Int(9223372036854775807L), BigInt),
              Boolean,
            )
          HugeInt =>
            BBinary(
              Eq,
              inner,
              BLiteral(
                Scalar::hugeint_of_text(
                  "170141183460469231731687303715884105727",
                ),
                HugeInt,
              ),
              Boolean,
            )
          // The unsigned types use their own maximum as the sentinel, oracle-checked:
          // is_histogram_other_bin(255::UTINYINT) is true.
          UTinyInt =>
            BBinary(Eq, inner, BLiteral(Scalar::Int(255L), UTinyInt), Boolean)
          USmallInt =>
            BBinary(
              Eq,
              inner,
              BLiteral(Scalar::Int(65535L), USmallInt),
              Boolean,
            )
          UInteger =>
            BBinary(
              Eq,
              inner,
              BLiteral(Scalar::Int(4294967295L), UInteger),
              Boolean,
            )
          UBigInt =>
            BBinary(
              Eq,
              inner,
              BLiteral(Scalar::UHugeInt(ubigint_max_value()), UBigInt),
              Boolean,
            )
          Decimal(width, scale) => {
            // The sentinel of DECIMAL(p,s) is the largest value the precision can hold: p
            // nines, read at scale s (DuckDB answers true for 999.9::DECIMAL(4,1)).
            let mut digits = ""
            for i = 0; i < width; i = i + 1 {
              let _ = i
              digits = digits + "9"
            }
            BBinary(
              Eq,
              inner,
              BLiteral(
                Scalar::decimal_of_text(digits, scale),
                Decimal(width, scale),
              ),
              Boolean,
            )
          }
          // A LIST's sentinel is the EMPTY LIST, at every nesting depth and whatever the element
          // type: measured on 2.0.1, `is_histogram_other_bin([]::INT[])`, `[]::INT[][]`,
          // `[]::INT[][][]` and `[]::VARCHAR[][]` are all true, while a list HOLDING the
          // element sentinel ([127::TINYINT]) is false. Desugared to `length(x) = 0`, whose
          // three-valued result gives NULL for a NULL list for free.
          List(_) =>
            BBinary(
              Eq,
              BCall("length", [inner], BigInt),
              BLiteral(Scalar::Int(0L), BigInt),
              Boolean,
            )
          // Every other type has no sentinel value, so no VALUE is the other bin -- but a NULL
          // value still answers NULL (DuckDB: is_histogram_other_bin(NULL::VARCHAR) is NULL),
          // which is why this is a CASE over NULL-ness rather than a plain `false`.
          _ =>
            BCase(
              [BIsNull(inner, true)],
              [BLiteral(Scalar::Bool(false), Boolean)],
              Some(BLiteral(Scalar::Null, Boolean)),
              Boolean,
            )
        }
      }
      // HASH under an explicit COLLATE: 2.0.1 pushes the collation into HASH and hashes the
      // NORMALISED text (measured: `hash('A' COLLATE NOCASE) = hash('a' COLLATE NOCASE)` is true,
      // and so is the struct form with a collated field). The argument is therefore rewritten to
      // its normalised form, which is the same value DuckDB hashes, instead of being refused.
      let args = match name.to_lower() {
        "hash" => {
          // All arguments of one HASH call must share ONE string collation: DuckDB's Binder
          // error for two different ones is `Cannot combine types with different collation`
          // (measured via the corpus step `hash('a' COLLATE NOCASE, 'b' COLLATE NOACCENT)`).
          let mut shared : String? = None
          let mut conflicting = false
          for arg in args {
            match collation_name_of(arg) {
              Some(one) =>
                match shared {
                  None => shared = Some(one)
                  Some(previous) =>
                    if previous.to_lower() != one.to_lower() {
                      conflicting = true
                    }
                }
              None => ()
            }
          }
          if conflicting {
            raise EngineError::Binder(
              message="Cannot combine types with different collation",
            )
          }
          let mut collated = false
          for arg in args {
            if expr_contains_collation(arg) {
              collated = true
            }
          }
          let args = if collated {
            let rewritten : Array[Expr] = []
            for arg in args {
              rewritten.push(collation_normalised_for_hash(arg))
            }
            rewritten
          } else {
            args
          }
          // A session DEFAULT collation normalises the string leaves that carry no explicit
          // collation (measured: with `default_collation='nocase'`, `hash('A') = hash('a')` and
          // the struct form are both true).
          match session_default_collation() {
            Some(collation) => {
              let rewritten : Array[Expr] = []
              for arg in args {
                rewritten.push(normalise_hash_argument_default(arg, collation))
              }
              rewritten
            }
            None => args
          }
        }
        _ => args
      }
      let bound = args.map(a => bind_expr(schema, a))
      // A collated COLUMN argument hashes its normalised text, exactly like an explicit COLLATE
      // (which the AST-level rewrite above cannot see, because a column's collation lives in the
      // catalog). Two DIFFERENT collations are DuckDB's Binder error.
      let bound = match name.to_lower() {
        "hash" => {
          let mut shared : String? = None
          let mut collated = false
          for argument in bound {
            match collated_column_top(argument) {
              Some((_, collation)) => {
                collated = true
                match shared {
                  None => shared = Some(collation)
                  Some(previous) =>
                    if previous.to_lower() != collation.to_lower() {
                      raise EngineError::Binder(
                        message="Cannot combine types with different collation",
                      )
                    }
                }
              }
              None => ()
            }
          }
          if collated {
            let rewritten : Array[BoundExpr] = []
            for argument in bound {
              match collated_column_top(argument) {
                Some((inner, collation)) =>
                  rewritten.push(
                    normalise_bound_with_collation(inner, collation),
                  )
                None => rewritten.push(argument)
              }
            }
            rewritten
          } else {
            bound
          }
        }
        _ => bound
      }
      // HASH under a session default collation hashes the NORMALISED text too (measured: with
      // `default_collation='nocase'`, `hash('A') = hash('a')` is true, and so is
      // `hash({'s':'A'}) = hash({'s':'a'})`). A VARCHAR argument therefore hashes the default's
      // normalisation; a STRUCT or LIST whose leaves are literals is rewritten by the same walk
      // the explicit-COLLATE case uses. A shape the walk cannot see (a column inside a struct,
      // say) stays refused by name rather than hashed raw.
      let bound = match session_default_collation() {
        Some(collation) =>
          if name.to_lower() == "hash" {
            let rewritten : Array[BoundExpr] = []
            for index = 0; index < bound.length(); index = index + 1 {
              let argument = bound[index]
              if argument.bound_type() == Varchar {
                rewritten.push(
                  normalise_bound_with_collation(argument, collation),
                )
              } else {
                rewritten.push(argument)
              }
            }
            rewritten
          } else {
            bound
          }
        None => bound
      }
      // The list-membership functions decide a VARCHAR equality INSIDE the function
      // (`list_contains(['a'],'A')` is true on 2.0.1), which a rewrite of the operands cannot
      // express without changing what the function returns. They are refused by name instead of
      // answered with the binary rule. (LEAST/GREATEST and the map lookups were measured to
      // stay binary on 2.0.1, so they are NOT on this list.)
      match session_default_collation() {
        Some(_) => {
          let arg_types = bound.map(fn(argument) { argument.bound_type() })
          if scalar_compares_varchar_values(name, arg_types) &&
            arg_types.iter().any(fn(type_) { type_contains_varchar(type_) }) {
            raise EngineError::NotSupported(
              feature="scalar function: " +
                name +
                " over VARCHAR under SET default_collation",
              detail="this function decides its answer by comparing values inside the function; this engine applies the session default collation to the comparison operators, GROUP BY, ORDER BY and DISTINCT, but not inside this function, so answering would use the binary rule",
            )
          }
        }
        None => ()
      }
      // DuckDB casts an argument to the type the function DECLARES for that parameter before it
      // matches an overload. That declaration is also the type an EXECUTE argument is cast to in
      // a function-argument position (measured on 2.0.1: `PREPARE q AS SELECT list_resize(?, ?)`
      // then `EXECUTE q([1, 2, 3], 1.4)` passes UINT64 1, so the answer is `[1]`, not a binder
      // error). The declarations modelled here are in `function_parameters.mbt`; everything else
      // keeps the ordinary type rule, and the prepared layer keeps refusing an inferred
      // parameter type it does not have by name rather than guessing one.
      let bound = coerce_declared_arguments(name, bound)
      let call_args = bound.map(bound_scalar_arg)
      BCall(name, bound, scalar_type_for_call(name, call_args))
    }
    // The call was already resolved against the catalog; binding only decides its type.
    // A lambda is meaningful only as a higher-order function's argument, which the arm above
    // handles before reaching here. Anywhere else the pin answers `invalid lambda expression`
    // (measured on 2.0.1), which is what this is.
    Lambda(..) => raise EngineError::Binder(message="invalid lambda expression")
    SequenceCall(sequence~, advance~) =>
      if advance {
        BSequenceNext(sequence, BigInt)
      } else {
        BSequenceCurrent(sequence, BigInt)
      }
    Unnest(operand~, recursive~, max_depth~) => {
      reject_nested_unnest(operand)
      let inner = bind_expr(schema, operand)
      let operand_type = inner.bound_type()
      // A STRUCT operand expands into COLUMNS, not rows: the select-list rewrite
      // (`expand_struct_unnest_items`) turns it into one field read per leaf before binding, so
      // reaching the binder with one means it sits somewhere that expansion cannot serve.
      // DuckDB refuses exactly that shape by name; the alternative would be a `BUnnest` whose
      // result is one column of structs, which is a different (and wrong) answer.
      if operand_type is Struct(_) {
        raise EngineError::Binder(
          message="UNNEST() on a struct column can only be applied as the root element of a SELECT expression",
        )
      }
      let depth = unnest_expansion_depth(operand_type, recursive, max_depth)
      BUnnest(inner, depth, unnest_type_at_depth(operand_type, depth))
    }
    // EXPORT_STATE marks an aggregate call. The aggregate operator is the only thing that can
    // produce a state, so the node binds for its TYPE here and is executed there; reaching
    // eval_bound with it is the aggregate-position refusal below.
    ExportState(expr~) => bind_export_state(schema, expr)
    // An UNRESOLVED `OVER <name>` reaching the binder means the parser's WINDOW clause
    // substitution did not run for this node (a path that builds a select without
    // `resolve_named_windows_in_select`). Treating the node as an empty window would compute
    // over every row instead of the named partition, so the reference is refused by name.
    Window(window_ref=Some(named), ..) =>
      raise EngineError::NotSupported(
        feature="a named window",
        detail="OVER " +
          named.name +
          " names a WINDOW clause entry that the parser did not substitute into this call; a named window is resolved while the select body is parsed, so this position is one the substitution does not reach",
      )
    // A window call is computed over the whole relation, not per input row, so it cannot be
    // bound as a scalar over the row it appears in. The planner lifts every window out of a
    // select list before binding; reaching this node means the call sits somewhere the operator
    // cannot serve, and it is refused by name rather than evaluated once per row.
    Window(..) =>
      raise EngineError::NotSupported(
        feature="a window function in this position",
        detail="window functions are implemented only in the select list of a query that does not group, where the planner computes them over the whole input once; in WHERE, GROUP BY or a grouped select list they would need a value per row or per group that no operator here produces",
      )
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
      // `list(DISTINCT x)` WITHOUT an aggregate ORDER BY is refused by name. DuckDB answers it
      // in its hash table's order -- `list(DISTINCT x)` over (1), (1), (2) is `[2, 1]`, not
      // `[1, 2]`, checked against 2.0.1 -- and that order is an artifact of the table, not a
      // defined ordering. Answering `[1, 2]` would be a plausible wrong value that no rule
      // produces.
      //
      // WITH an ORDER BY the order IS defined, and DuckDB states the rule for it: in a DISTINCT
      // aggregate the ORDER BY expressions must appear in the argument list
      // ("Binder Error: In a DISTINCT aggregate, ORDER BY expressions must appear in the
      // argument list", measured on the pinned lane). `list(DISTINCT cause ORDER BY cause
      // DESC)` over ('Health','Environmental','Environmental','Social') is
      // `[Social, Health, Environmental]`, so the distinct values are kept and then sorted by
      // the very expression they are values of. That case is implemented; an ORDER BY over
      // anything else keeps DuckDB's binder error rather than a guessed order.
      if distinct && func == AggFunc::List && order_by.length() == 0 {
        raise EngineError::NotSupported(
          feature="list(DISTINCT x)",
          detail="DuckDB returns the distinct values in its hash table's order, which is an artifact of that table rather than a defined ordering; with an aggregate ORDER BY the order is defined and that form is implemented",
        )
      }
      // DuckDB's rule for EVERY DISTINCT aggregate with an ORDER BY (measured message): the
      // ORDER BY expressions must appear in the argument list. That makes the two orders agree --
      // the values are deduplicated, then sorted by the value itself -- so the form is implemented
      // for any aggregate, MODE included; an ORDER BY over anything else keeps the Binder error.
      if distinct && order_by.length() > 0 {
        if !aggregate_order_by_is_argument(arg, order_by) {
          raise EngineError::Binder(
            message="In a DISTINCT aggregate, ORDER BY expressions must appear in the argument list",
          )
        }
      }
      // DuckDB rejects `COUNT(DISTINCT *)`: DISTINCT needs a value to be distinct about.
      if distinct && arg is None {
        raise EngineError::Binder(
          message="DISTINCT is not supported with *, supply a column",
        )
      }
      // `count(a.*)` is the ONE expression position where DuckDB accepts a qualified star, and it
      // answers exactly `count(*)`: measured on 2.0.1, `count(t.*)` over a 1x3 cross join is 3,
      // not 1, and over `(VALUES (1, NULL)) t(a, b)` it is 1 -- the row count, not a count of
      // non-NULL columns. The qualifier is still validated, so `count(z.*)` keeps DuckDB's
      // "Referenced table z not found!". Every other aggregate or modifier is DuckDB's binder
      // error for a nested star, which is what makes `sum(t.*)` and `count(DISTINCT t.*)` stay
      // rejected instead of quietly counting rows.
      let star_qualifier = match arg {
        Some(Column(name~, qualifier~)) =>
          if name == "*" {
            Some(qualifier)
          } else {
            None
          }
        _ => None
      }
      let bound_arg = match star_qualifier {
        Some(qualifier) =>
          if func == AggFunc::Count && !distinct {
            match qualifier {
              Some(_) =>
                // The qualifier is validated only where the scope still knows its source names.
                // The aggregate stage of the plan re-binds each item against a scope built from
                // the input's column list, which carries no origins, so a missing qualifier is not
                // observable there; the FROM-scope bind has already run and raised DuckDB's
                // "Referenced table ... not found!" for an unknown source.
                match schema.origins {
                  Some(_) =>
                    ignore(
                      star_candidates(schema.names, schema.origins, qualifier),
                    )
                  None => ()
                }
              None =>
                raise EngineError::Binder(
                  message="STAR expression is only allowed as the root element of an expression. Use COLUMNS(*) instead.",
                )
            }
            None
          } else {
            raise EngineError::Binder(
              message="STAR expression is only allowed as the root element of an expression. Use COLUMNS(*) instead.",
            )
          }
        None =>
          match arg {
            Some(inner) => Some(bind_expr(schema, inner))
            None => None
          }
      }
      // `count(DISTINCT collated_col)` counts the collation-equal values once, so the argument is
      // deduplicated through the normalised text. Any OTHER aggregate over a collated column keeps
      // the marker, which refuses by name at evaluation: its value would be the normalised text
      // rather than the row's own.
      let bound_arg = match bound_arg {
        Some(argument) =>
          match collated_column_top(argument) {
            Some((inner, collation)) =>
              if distinct && func == AggFunc::Count {
                Some(normalise_bound_with_collation(inner, collation))
              } else {
                Some(argument)
              }
            None => Some(argument)
          }
        None => None
      }
      let bound_extra = match extra {
        Some(inner) => Some(bind_expr(schema, inner))
        None => None
      }
      // Aggregates that compare VALUES are affected by a session default collation exactly as
      // a comparison is: measured on 2.0.1, with `default_collation='nocase'` over
      // ('a'),('A'),('B'), `count(DISTINCT s)` is 2, `min(s)` is 'a' and `max(s)` is 'B',
      // while this engine's aggregate comparisons are binary. The affected families are
      // refused by name rather than answered with a different value:
      // * DISTINCT (any aggregate): the kept values are decided by equality;
      // * MIN/MAX/MIN_N/MAX_N, HISTOGRAM, MODE and APPROX_TOP_K: the value is decided by
      //   ordering or by value equality;
      // * ARG_MIN/ARG_MAX: the chosen row is decided by the key's order.
      match session_default_collation() {
        Some(_) => {
          let arg_type = match bound_arg {
            Some(inner) => inner.bound_type()
            None => LogicalType::Null
          }
          let extra_type = match bound_extra {
            Some(inner) => inner.bound_type()
            None => LogicalType::Null
          }
          let compares_values = match func {
            AggFunc::Min
            | AggFunc::Max
            | AggFunc::MinN(_)
            | AggFunc::MaxN(_)
            | AggFunc::Histogram
            | AggFunc::Mode
            | AggFunc::ApproxTopK
            | AggFunc::ArgMin
            | AggFunc::ArgMax
            | AggFunc::ArgMinNullsLast
            | AggFunc::ArgMaxNullsLast
            | AggFunc::ArgMinN(_)
            | AggFunc::ArgMaxN(_)
            | AggFunc::ArgMinNullsLastN(_)
            | AggFunc::ArgMaxNullsLastN(_) => true
            _ => false
          }
          if (distinct && type_contains_varchar(arg_type)) ||
            (
              compares_values &&
              (
                type_contains_varchar(arg_type) ||
                type_contains_varchar(extra_type)
              )
            ) {
            raise EngineError::NotSupported(
              feature="aggregate over VARCHAR under SET default_collation",
              detail="DuckDB's default collation decides which values an aggregate treats as equal or ordered (DISTINCT, MIN/MAX, HISTOGRAM, MODE, APPROX_TOP_K, ARG_MIN/ARG_MAX); this engine's aggregate comparisons are binary, so the answer would be a different value",
            )
          }
        }
        None => ()
      }
      // combine_aggr's second argument is DuckDB's BIGINT multiplicity; an integer of any width
      // casts to it, and a non-integer is the binder error DuckDB answers for the call.
      if func == AggFunc::CombineAggr {
        match bound_extra {
          Some(multiplicities) =>
            match multiplicities.bound_type() {
              Null
              | Unknown
              | TinyInt
              | UTinyInt
              | SmallInt
              | USmallInt
              | Integer
              | UInteger
              | BigInt
              | UBigInt
              | HugeInt
              | UHugeInt => ()
              other =>
                raise EngineError::Binder(
                  message="No function matches the given name and argument types 'combine_aggr(AGGREGATE_STATE, " +
                    other.sql_name() +
                    ")'.",
                )
            }
          None => ()
        }
      }
      let bound_order = bind_aggregate_order_by(schema, func, order_by)
      // The FILTER predicate is bound against the same scope as the aggregate's ARGUMENT, not
      // against the grouped output: DuckDB evaluates it on the pre-grouping rows, so
      // `sum(x) FILTER (WHERE y > 0)` needs no GROUP BY on y. The coercion is the WHERE
      // condition's -- DuckDB accepts an INTEGER here and treats non-zero as TRUE (measured on
      // 2.0.1: `count(*) FILTER (WHERE i)` over range(5) is 4), and a VARCHAR must spell a
      // BOOLEAN, so the two clauses cannot disagree about what a condition is.
      //
      // The bound predicate is NOT stored in the BAggregate: the aggregate operator takes the
      // AST, like its argument and its ORDER BY, and re-binds it against the relation it
      // actually reads. Binding here is what makes an unknown column or a non-boolean predicate
      // fail BEFORE any row is read, which is where DuckDB reports it.
      match filter {
        Some(predicate) =>
          if contains_aggregate(predicate) {
            // DuckDB's own rejection (measured on 2.0.1): "aggregate functions are not allowed
            // in FILTER".
            raise EngineError::Binder(
              message="aggregate functions are not allowed in FILTER",
            )
          } else {
            let bound_filter = bind_expr(schema, predicate)
            ignore(coerce_to_boolean(bound_filter, "FILTER condition"))
          }
        None => ()
      }
      if func == AggFunc::ApproxTopK {
        // Bound here as well as checked at execution: the binder is where DuckDB reports a
        // non-constant `k`, and it fails before any row is read.
        ignore(approx_top_k_count(approx_top_k_literal(bound_extra)))
      }
      // lttb resolves by overload PAIR: x is an axis (FLOAT, DOUBLE or any TIMESTAMP) and y
      // is a measurement (FLOAT or DOUBLE). DuckDB answers "No function matches the given name
      // and argument types" for every other pair -- `lttb('a', 'b', 5)` and `lttb(x, ts, 3)`
      // are both that binder error -- and the pair is the unit of resolution, so no
      // single-argument rule can decide it.
      let is_lttb = match func {
        AggFunc::Lttb(_) => true
        _ => false
      }
      if is_lttb {
        let x_type = match bound_arg {
          Some(inner) => inner.bound_type()
          None => LogicalType::Null
        }
        let y_type = match bound_extra {
          Some(inner) => inner.bound_type()
          None => LogicalType::Null
        }
        if !lttb_axis_type_valid(x_type) || !lttb_measure_type_valid(y_type) {
          raise EngineError::Binder(
            message="No function matches the given name and argument types 'lttb(" +
              x_type.sql_name() +
              ", " +
              y_type.sql_name() +
              ")'. You might need to add explicit type casts.",
          )
        }
      }
      match bound_arg {
        Some(inner) => check_aggregate_argument_type(func, inner.bound_type())
        None => ()
      }
      // A two-argument statistics aggregate has TWO overloaded slots: `regr_slope(v, name)` is
      // the same Binder error as `regr_slope(name, v)` on 2.0.1. COVAR_POP/COVAR_SAMP take the
      // same numeric pair, so the rule covers them too. Without this the executor's
      // `numeric_to_double` would silently SKIP the row and answer a different value.
      if is_statistics_aggregate(func) ||
        func == AggFunc::CovarPop ||
        func == AggFunc::CovarSamp {
        match bound_extra {
          Some(inner) => check_aggregate_argument_type(func, inner.bound_type())
          None => ()
        }
      }
      let result_type = aggregate_result_type(func, bound_arg, bound_extra)
      BAggregate(
        func, bound_arg, bound_extra, distinct, bound_order, result_type,
      )
    }
  }
}

///|
/// The result type of a `CASE`: the common type DuckDB gives the arms, or an explicit refusal.
///
/// The untyped NULL adopts the one concrete type the other arms produce, which is exact because
/// a NULL arm contributes no value. Two INTEGER types widen with the SAME promotion the
/// arithmetic operators use, which is exact and is DuckDB's own implicit cast for the pair:
/// `typeof(CASE WHEN c THEN 0 ELSE 100000::BIGINT END)` is `BIGINT` on 2.0.1, as are
/// `TINYINT`/`SMALLINT` -> `SMALLINT` and `UINTEGER`/`INTEGER` -> `BIGINT`.
///
/// The other implemented pairs are the numeric common types the oracle was MEASURED to give
/// (typeof over a CASE on the local `duckdb` CLI, v2.0.0; the corpus steps that needed them are
/// the judged authority), and every arm is then cast to that type -- DuckDB does the same, and
/// that cast is the whole point: the DECIMAL arm contributes its decimal value, not its unscaled
/// integer, and the INTEGER arm contributes `1.00` in a DECIMAL:
///
/// - DOUBLE absorbs a DECIMAL, a FLOAT, or an integer of any width (signed or unsigned,
///   HUGEINT and UHUGEINT included): `1e16::DOUBLE` beside `1.0` is DOUBLE, and so are
///   DECIMAL(8,2), FLOAT, TINYINT, BIGINT and UHUGEINT beside DOUBLE.
/// - DECIMAL beside DECIMAL or an integer takes `decimal_common_type`'s width and scale: the
///   larger scale and the larger integer-digit count. Measured: DECIMAL(8,2) beside BIGINT is
///   DECIMAL(21,2), DECIMAL(8,2) beside UTINYINT is DECIMAL(8,2), and DECIMAL(8,2) beside
///   DECIMAL(22,2) is DECIMAL(22,2).
///
/// A pair whose DECIMAL width would exceed 38 digits stays refused by name. DuckDB's answer
/// there depends on which side carries the digits -- `DECIMAL(38,0)` beside `DECIMAL(2,1)` is
/// `DECIMAL(38,0)` (the scale is reduced), while `HUGEINT` beside `DECIMAL(2,1)` is
/// `DECIMAL(38,1)` (the scale is kept and the integer digits are clamped) -- so the capped pair
/// is not one rule this function can justify, and it refuses rather than pick one of the two.
///
/// The ELSE arm is included, which the previous check omitted: without it, `CASE WHEN c THEN 1
/// ELSE 'x' END` was labelled with the THEN type and the string was converted to 0 by
/// `column_from_scalars` -- a plausible wrong value rather than an error.
fn case_result_type(
  then_types : Array[LogicalType],
  else_type : LogicalType?,
) -> LogicalType raise EngineError {
  let arms : Array[LogicalType] = then_types.copy()
  match else_type {
    Some(type_) => arms.push(type_)
    None => ()
  }
  let mut found = LogicalType::Null
  for type_ in arms {
    if type_ == LogicalType::Null {
      continue
    }
    if found == LogicalType::Null {
      found = type_
    } else if found != type_ {
      match case_branch_widening(found, type_) {
        Some(widened) => found = widened
        None =>
          raise EngineError::NotSupported(
            feature="CASE branches of different types",
            detail="every branch must produce the same type; the implemented common types are" +
              " an untyped NULL over the other arm, integer widening, DOUBLE over a DECIMAL," +
              " FLOAT or integer arm, and DECIMAL over a DECIMAL or integer arm within 38" +
              " digits, and " +
              found.sql_name() +
              " and " +
              type_.sql_name() +
              " is not one of them, so the pair is refused rather than given an invented type" +
              " (DuckDB either coerces the pair or rejects it as mixed values)",
          )
      }
    }
  }
  found
}

///|
/// The common type two `CASE` arms of different types widen to, or `None` when there is no
/// common type this engine can justify.
///
/// The integer pair keeps `promote_numeric`'s result, which is the same implicit cast DuckDB
/// applies between the arms (oracle-verified above). The check that the promoted type is still
/// an integer matters because `promote_numeric` answers a FLOATING type for a mixed
/// signed/unsigned pair that has no exact integer home (`UHUGEINT` with `BIGINT` widens to
/// `DOUBLE`); such a pair stays refused rather than going through this integer arm.
///
/// The numeric pairs are then the measured ones: DOUBLE absorbs a numeric arm DuckDB calls
/// DOUBLE, and two DECIMAL-or-integer arms take the common width and scale when it fits in 38
/// digits. A capped decimal pair is refused by `case_result_type`'s rule above.
fn case_branch_widening(
  left : LogicalType,
  right : LogicalType,
) -> LogicalType? {
  if left.is_integer() && right.is_integer() {
    let promoted = promote_numeric(left, right)
    return if promoted.is_integer() { Some(promoted) } else { None }
  }
  if left == Double && is_case_double_operand(right) {
    return Some(Double)
  }
  if right == Double && is_case_double_operand(left) {
    return Some(Double)
  }
  match decimal_common_shape(left, right) {
    Some((width, scale)) =>
      // The uncapped rule is the oracle's; the cap is not (see `case_result_type`).
      if width <= 38 {
        Some(Decimal(width, scale))
      } else {
        None
      }
    None => None
  }
}

///|
/// Whether DuckDB's common type for this type beside DOUBLE is DOUBLE, through a cast this
/// engine already performs.
///
/// Every numeric width is included -- the signed and unsigned integers, HUGEINT/UHUGEINT, FLOAT
/// and DECIMAL -- because the oracle was measured to answer DOUBLE for each of them beside
/// DOUBLE. BOOLEAN is excluded: beside DOUBLE (and DECIMAL) DuckDB REFUSES the mix with a Binder
/// error (`Cannot mix values of type BOOLEAN and DOUBLE in CASE expression`), and its BOOLEAN
/// beside INTEGER rule (INTEGER, measured) is a different coercion this rule does not implement.
fn is_case_double_operand(type_ : LogicalType) -> Bool {
  match type_ {
    Decimal(_, _) | Float => true
    _ => type_.is_integer()
  }
}

///|
/// The DECIMAL shape DuckDB gives an integer type when the two meet in one list literal:
/// TINYINT is DECIMAL(3,0), SMALLINT DECIMAL(5,0), INTEGER DECIMAL(10,0), BIGINT
/// DECIMAL(19,0) and HUGEINT DECIMAL(38,0). Measured on 2.0.1 through `[1, 2.5]`, which is
/// DECIMAL(11,1)[]: INTEGER contributes 10 integer digits and DECIMAL(2,1) contributes the
/// one fractional digit.
fn integer_decimal_width(type_ : LogicalType) -> Int32? {
  match type_ {
    TinyInt | UTinyInt => Some(3)
    SmallInt | USmallInt => Some(5)
    Integer | UInteger => Some(10)
    BigInt => Some(19)
    UBigInt => Some(20)
    HugeInt => Some(38)
    UHugeInt => Some(39)
    _ => None
  }
}

///|
/// The common DECIMAL width and scale of two decimal-or-integer operand types, or `None` when
/// the pair is not one. DuckDB takes the larger scale and the larger integer-digit count, and
/// the caller decides what to do when the total exceeds 38 digits.
fn decimal_common_shape(
  left : LogicalType,
  right : LogicalType,
) -> (Int32, Int32)? {
  let left_shape = match left {
    Decimal(width, scale) => Some((width, scale))
    _ =>
      match integer_decimal_width(left) {
        Some(width) => Some((width, 0))
        None => None
      }
  }
  let right_shape = match right {
    Decimal(width, scale) => Some((width, scale))
    _ =>
      match integer_decimal_width(right) {
        Some(width) => Some((width, 0))
        None => None
      }
  }
  match (left_shape, right_shape) {
    (Some((left_width, left_scale)), Some((right_width, right_scale))) => {
      let scale = if left_scale > right_scale {
        left_scale
      } else {
        right_scale
      }
      let left_integer = left_width - left_scale
      let right_integer = right_width - right_scale
      let integer = if left_integer > right_integer {
        left_integer
      } else {
        right_integer
      }
      Some((integer + scale, scale))
    }
    _ => None
  }
}

///|
/// The common DECIMAL type of two decimal-or-integer operand types, or `None` when the pair
/// is not one. DuckDB caps the total at 38 digits and reduces the scale to keep the integer
/// digits: the corpus's `[99999999999999999999999999999999999.9, 9.99...9]` is DECIMAL(38,3)
/// because 35 integer digits leave 3 fractional ones.
fn decimal_common_type(left : LogicalType, right : LogicalType) -> LogicalType? {
  match decimal_common_shape(left, right) {
    Some((width, scale)) =>
      if width <= 38 {
        Some(Decimal(width, scale))
      } else {
        let reduced = 38 - (width - scale)
        Some(Decimal(38, if reduced < 0 { 0 } else { reduced }))
      }
    None => None
  }
}

///|
/// The element type of a LIST literal, or an explicit refusal.
///
/// DuckDB would coerce `[1, 2.5]` to a DECIMAL list. This engine has no coercion rule for list
/// literals and will not invent one, so a mixture of two non-NULL types is refused. NULL
/// elements adopt the other elements' type, which is what makes `[1, NULL]` well typed, and two
/// nested LIST types unify their own element types, which is what makes `[[1], [NULL]]` an
/// INTEGER[][] rather than a refusal (DuckDB 2.0.1 answers INTEGER[][]).
fn list_element_type(
  types : Array[LogicalType],
) -> LogicalType raise EngineError {
  let mut found = LogicalType::Null
  for type_ in types {
    if type_ == LogicalType::Null {
      continue
    }
    if found == LogicalType::Null {
      found = type_
    } else if found != type_ {
      match (found, type_) {
        (List(left_inner), List(right_inner)) =>
          found = LogicalType::List(
            list_element_type([left_inner, right_inner]),
          )
        // A TUPLE unifies POSITION by POSITION, with the same NULL-absorbs rule: a list of
        // ROW(1, 1) and ROW(NULL, 2) is TUPLE(INTEGER, INTEGER)[] on 2.0.1, not a mixed list.
        (Tuple(left_types), Tuple(right_types)) =>
          if left_types.length() == right_types.length() {
            found = LogicalType::Tuple(
              Array::makei(left_types.length(), fn(i) raise EngineError {
                list_element_type([left_types[i], right_types[i]])
              }),
            )
          } else {
            raise EngineError::NotSupported(
              feature="list literal with TUPLEs of different width",
              detail="DuckDB refuses a cast between tuples of different arity (Cannot cast STRUCTs of different size)",
            )
          }
        // Two ARRAYs unify to an ARRAY of the SAME SIZE with a unified element type. A size
        // mismatch is the oracle's Conversion error, not a refusal: a list literal cannot hold
        // arrays of two lengths in one element type.
        (Array(left_inner, left_size), Array(right_inner, right_size)) =>
          if left_size != right_size {
            raise EngineError::Conversion(
              message="Cannot cast array of size " +
                left_size.to_string() +
                " to array of size " +
                right_size.to_string(),
            )
          } else {
            found = LogicalType::Array(
              list_element_type([left_inner, right_inner]),
              left_size,
            )
          }
        // Two STRUCTs unify field by field, with the same NULL-absorbs rule: a list whose
        // rows differ only in a NULL field is one STRUCT list on 2.0.1, not a mixed list.
        (Struct(left_fields), Struct(right_fields)) =>
          found = unify_struct_types(left_fields, right_fields)
        // DOUBLE absorbs every numeric element type through the same measured set the CASE
        // common-type rule uses (is_case_double_operand): a DECIMAL, a FLOAT, or an integer of
        // any width -- and a pair that is not numeric stays refused. This is the shape
        // mode_rewrite.test needs: `['nan'::DOUBLE, ..., 1.0, 1.0]` mixes DOUBLE with the
        // DECIMAL literal 1.0 and DuckDB 2.0.1 coerces the list to DOUBLE[] (rendered
        // `[nan, nan, nan, 1.0, 1.0]`). Measured on the local CLI (v2.0.0): the same list is
        // DOUBLE[], so is `[1.0, 'nan'::DOUBLE]`, `[1::BIGINT, 2.5::DOUBLE]` and
        // `[1::HUGEINT, 2.5::DOUBLE]`. A DECIMAL/FLOAT pair without a DOUBLE is a different
        // question (DuckDB answers FLOAT[]) and is not modelled here, so it stays refused.
        (Double, other) | (other, Double) =>
          if is_case_double_operand(other) {
            found = LogicalType::Double
          } else {
            raise EngineError::NotSupported(
              feature="list literal with mixed element types",
              detail="every element must have the same type; DuckDB coerces " +
                found.sql_name() +
                " and " +
                type_.sql_name() +
                " to a common type and this engine refuses rather than coerce",
            )
          }
        // A DECIMAL beside an INTEGER or another DECIMAL uses DuckDB's decimal-width rule,
        // not the narrower `promote_numeric` one: `[1, 2.5]` is DECIMAL(11,1)[] on 2.0.1.
        (Decimal(_, _), _) | (_, Decimal(_, _)) =>
          match decimal_common_type(found, type_) {
            Some(decimal) => found = decimal
            None =>
              raise EngineError::NotSupported(
                feature="list literal with mixed element types",
                detail="every element must have the same type; DuckDB coerces " +
                  found.sql_name() +
                  " and " +
                  type_.sql_name() +
                  " to a common type and this engine refuses rather than coerce",
              )
          }
        // A BOOLEAN element beside an INTEGER one takes the integer type: DuckDB casts a
        // boolean to the numeric common type, which is what makes [true, false, 1] INTEGER[]
        // (measured: the corpus's list_intersect step over that literal answers [0, 1]).
        (Boolean, other) | (other, Boolean) =>
          if other.is_integer() {
            found = other
          } else {
            raise EngineError::NotSupported(
              feature="list literal with mixed element types",
              detail="every element must have the same type; DuckDB coerces " +
                found.sql_name() +
                " and " +
                type_.sql_name() +
                " to a common type and this engine refuses rather than coerce",
            )
          }
        // Two integer types widen to the wider one (INTEGER beside BIGINT is BIGINT), which is
        // what `[1] || NULL::BIGINT[]` needs on the pinned lane.
        _ =>
          if found.is_integer() && type_.is_integer() {
            found = promote_numeric(found, type_)
          } else {
            raise EngineError::NotSupported(
              feature="list literal with mixed element types",
              detail="every element must have the same type; DuckDB coerces " +
                found.sql_name() +
                " and " +
                type_.sql_name() +
                " to a common type and this engine refuses rather than coerce",
            )
          }
      }
    }
  }
  // A list of FLOAT is no longer refused: the renderer now has DuckDB's shortest-FLOAT rule
  // (`duckdb_float_string`), so a FLOAT element prints its own round-trip text (`[0.9]`, not
  // `[0.8999999761581421]`) and the refusal this replaced would only hide a working rule.
  found
}

///|
/// Refuse one `UNNEST` used as the argument of another, with DuckDB's own message.
///
/// DuckDB 2.0.1 raises a Binder Error here: `UNNEST(UNNEST([[1, 2, 3]]))` is "Nested UNNEST
/// calls are not supported - use UNNEST(x, recursive := true) to unnest multiple levels", and
/// `UNNEST(reverse(UNNEST(l)))` is refused the same way because the inner call sits anywhere in
/// the outer operand. This is a rejection, not a missing feature: DuckDB has no query whose
/// answer is a nested UNNEST, so the recursive form is the supported spelling.
///
/// It is checked before the operand is bound, and on the reference route too, so both routes
/// reject the shape with the same category.
fn reject_nested_unnest(operand : Expr) -> Unit raise EngineError {
  if contains_unnest(operand) {
    raise EngineError::Binder(
      message="Nested UNNEST calls are not supported - use UNNEST(x, recursive := true) to unnest multiple levels",
    )
  }
}

///|
/// The element type `unnest(list)` produces, or an explicit refusal.
///
/// Shared by the binder (which types the node) and the AST-walking reference path (which infers
/// the same type), because two copies of this rule would be two answers to one question.
///
/// `unnest(NULL)` is accepted and produces no rows, which is what DuckDB 2.0.1 answers for it.
/// A STRUCT operand is a COLUMN expansion rather than a row expansion, so it never reaches this
/// helper from a select-list item: `expand_struct_unnest_items` rewrites it into one field read
/// per leaf first. A struct that reaches here sits somewhere that rewrite cannot serve, and the
/// binder refuses it before calling this, so the `other` arm below keeps the refusal it had for
/// every non-LIST operand.
fn unnest_element_type(operand : LogicalType) -> LogicalType raise EngineError {
  match operand {
    List(inner) => inner
    // UNNEST over a fixed-size ARRAY yields its element type, one row per element.
    Array(inner, _) => inner
    Null => LogicalType::Null
    other =>
      raise EngineError::NotSupported(
        feature="unnest over " + other.sql_name(),
        detail="UNNEST() expands rows only over a LIST or an ARRAY; over a STRUCT it expands COLUMNS, which this engine implements as a top-level select-list item",
      )
  }
}

///|
/// How many LIST levels a value of this type has, or 0 when it is not a LIST at the top.
fn unnest_list_depth(type_ : LogicalType) -> Int32 {
  match type_ {
    List(inner) => 1 + unnest_list_depth(inner)
    Array(inner, _) => 1 + unnest_list_depth(inner)
    _ => 0
  }
}

///|
/// The LIST type reached by unwrapping `depth` levels, refusing when a level is not a LIST.
fn unnest_type_at_depth(
  type_ : LogicalType,
  depth : Int32,
) -> LogicalType raise EngineError {
  let mut current = type_
  for i = 0; i < depth; i = i + 1 {
    current = unnest_element_type(current)
  }
  current
}

///|
/// How many levels one `UNNEST` call unwraps, from its named arguments and the static type.
///
/// DuckDB's rule, measured on 2.0.1: an ordinary call unwraps exactly one level; `max_depth := k`
/// unwraps k levels; `recursive := true` unwraps until the element is no longer a LIST. The
/// static nesting is a ceiling, so `max_depth := 9999` over a two-level list unwraps two levels
/// rather than erroring, and `recursive := true` over a flat list is an ordinary unnest.
fn unnest_expansion_depth(
  operand : LogicalType,
  recursive : Bool,
  max_depth : Int32,
) -> Int32 raise EngineError {
  // An untyped NULL has no nesting to read, and UNNEST(NULL) expands to zero rows whatever the
  // named arguments say; one level is the identity here.
  if operand == LogicalType::Null {
    return 1
  }
  let static_depth = unnest_list_depth(operand)
  let requested = if max_depth > 0 {
    max_depth
  } else if recursive {
    static_depth
  } else {
    1
  }
  if static_depth == 0 {
    // Keep the refusal (and its name) for a non-LIST operand; the depth argument cannot make a
    // non-list expandable.
    let _ = unnest_element_type(operand)
  }
  let depth = if requested > static_depth { static_depth } else { requested }
  if depth < 1 {
    raise EngineError::Binder(message="UNNEST cannot have a max depth of 0")
  }
  depth
}

///|
/// The leaf groups one input value expands into under a recursive UNNEST.
///
/// A group is the list of values one FINAL parent unwraps. The grouping is what makes DuckDB's
/// recursive unnest zip a sibling UNNEST per parent: measured on 2.0.1,
/// `SELECT UNNEST([[1,2],[3]], recursive := true) AS a, UNNEST([10,20]) AS b` answers
/// `(1,10) (2,20) (3,10) (NULL,20)`, so the sibling restarts at each parent list, not once for
/// the whole input row. A NULL at an INTERMEDIATE level contributes no rows (oracle:
/// `UNNEST([[1,2],NULL,[3]], recursive := true)` is 1, 2, 3), while a NULL at the FINAL level is
/// an ordinary element.
fn unnest_leaf_groups(value : Scalar, depth : Int32) -> Array[Array[Scalar]] {
  let groups : Array[Array[Scalar]] = []
  if depth <= 1 {
    match value {
      List(elements) => groups.push(elements)
      _ => ()
    }
    return groups
  }
  match value {
    List(elements) =>
      for element in elements {
        match element {
          List(_) =>
            for group in unnest_leaf_groups(element, depth - 1) {
              groups.push(group)
            }
          _ => ()
        }
      }
    _ => ()
  }
  groups
}

///|
/// Resolve a column name in a scope, or refuse when more than one column has that name.
///
/// `FROM a, b` concatenates both sources' columns, so the same name can appear twice; DuckDB
/// then rejects an UNQUALIFIED reference with "Binder Error: Ambiguous reference to column name
/// \"x\" (use: 't.x' or 'u.x')", and resolves `t.x` through the FROM item that carries the
/// qualifier. The schema's `origins` array is what makes the qualified form possible: the
/// reference is looked for among the columns of that one source first, so `t2.col2` names a
/// single column even when `t1` has a column with the same name. A qualifier that matches no
/// source column falls back to the unqualified rule, which keeps `s.field` (a STRUCT field read)
/// working: `s` is not a FROM item there, it is a column.
fn find_in_schema(
  schema : Schema,
  name : String,
  qualifier~ : String? = None,
) -> Int32? raise EngineError {
  match qualifier {
    Some(wanted) =>
      match schema.origins {
        Some(origins) =>
          if origins.length() == schema.names.length() {
            match find_in_scope(schema, origins, name, wanted) {
              Some(index) => return Some(index)
              None => ()
            }
          }
        None => ()
      }
    None => ()
  }
  let target = name.to_lower()
  let mut found : Int32? = None
  for i = 0; i < schema.names.length(); i = i + 1 {
    if schema.names[i].to_lower() == target {
      match found {
        None => found = Some(i)
        Some(_) =>
          raise EngineError::Binder(
            message="Ambiguous reference to column name \"" + name + "\"",
          )
      }
    }
  }
  match found {
    Some(_) => found
    // `rowid` is the one name that can resolve to a column the scope does not list: the hidden
    // per-table row identity. A real column named `rowid` is found above and wins, which is what
    // DuckDB does (an explicit column shadows the virtual one).
    None =>
      if target == "rowid" {
        hidden_rowid_index(schema.names)
      } else {
        None
      }
  }
}

///|
/// Resolve `wanted.name` inside the FROM item whose qualifier is `wanted`.
///
/// Only columns whose `origins` entry matches that source are candidates, so the answer is the
/// column the query named even when another source has a column with the same name. A name that
/// is missing from that source, or present twice inside it, is left to the caller's ordinary
/// rules: DuckDB reports a missing column with the candidate list, and this engine's unqualified
/// rule reports it as a missing column, which is the same rejection.
fn find_in_scope(
  schema : Schema,
  origins : Array[String],
  name : String,
  wanted : String,
) -> Int32? raise EngineError {
  let target = name.to_lower()
  let mut found : Int32? = None
  for i = 0; i < schema.names.length(); i = i + 1 {
    // A USING / NATURAL join MERGES its key columns, and a merged column belongs to both
    // joined sources, so its origin records more than one qualifier. Matching is therefore a
    // membership test rather than an equality test.
    if origin_names_qualifier(origins[i], wanted) &&
      schema.names[i].to_lower() == target {
      match found {
        None => found = Some(i)
        Some(_) =>
          raise EngineError::Binder(
            message="Ambiguous reference to column name \"" + name + "\"",
          )
      }
    }
  }
  found
}

///|
/// The per-column qualifier list a FROM clause gives its sources, or `None` when the scope has no
/// FROM item that names its columns.
fn schema_with_origins(
  names : Array[String],
  types : Array[LogicalType],
  origins : Array[String],
  collations~ : Array[String?]? = None,
) -> Schema {
  if origins.length() == names.length() {
    { names, types, origins: Some(origins), collations, }
  } else {
    { names, types, origins: None, collations, }
  }
}

///|
/// The type an aggregate call produces, decided at bind time.
fn aggregate_result_type(
  func : AggFunc,
  arg : BoundExpr?,
  extra : BoundExpr?,
) -> LogicalType {
  aggregate_result_type_from(
    func,
    match arg {
      Some(inner) => Some(inner.bound_type())
      None => None
    },
    extra_type=match extra {
      Some(inner) => Some(inner.bound_type())
      None => None
    },
  )
}

///|
/// Whether every aggregate ORDER BY key is the aggregate's own argument.
///
/// DuckDB requires this for a DISTINCT aggregate -- an order key that is not a value of the
/// distinct set would not say which of several equal values was kept -- and states it as
/// `Binder Error: In a DISTINCT aggregate, ORDER BY expressions must appear in the argument
/// list`. The comparison is on the parsed expressions (`exprs_equivalent`), so whitespace and
/// identifier case do not matter.
fn aggregate_order_by_is_argument(
  arg : Expr?,
  order_by : Array[OrderKey],
) -> Bool {
  let argument = match arg {
    Some(expr) => expr
    None => return false
  }
  for key in order_by {
    if !exprs_equivalent(argument, key.expr) {
      return false
    }
  }
  true
}

///|
/// The one rule for an aggregate's result type, shared by the binder and by the reference
/// aggregate path.
///
/// Why shared: `execute_aggregate` carried a second copy of this match with a catch-all that used
/// the ARGUMENT's type. That is right for MIN/MAX/ARG_MAX and wrong for QUANTILE_CONT, whose
/// declared type is DOUBLE. Over an INTEGER column the reference path then labelled an
/// interpolated DOUBLE as INTEGER and the value was lost on the way out -- `quantile_cont(x, 0.5)`
/// over `(VALUES (5), (7), (9))` returned 0, and over DECIMAL returned NULL. Two switches that
/// must agree are one switch.
fn aggregate_result_type_from(
  func : AggFunc,
  arg_type : LogicalType?,
  extra_type~ : LogicalType? = None,
) -> LogicalType {
  match func {
    AggFunc::Count => BigInt
    // bitstring_agg answers a BIT whose length is the range it was given (or observed).
    AggFunc::BitstringAgg => Bit
    // DuckDB's `AVG` over an INTERVAL keeps the INTERVAL type, and so must this: the average
    // is DuckDB's fieldwise division (see `avg_interval`), not a DOUBLE the caller would then
    // have to reinterpret as months, days and microseconds.
    AggFunc::Avg =>
      match arg_type {
        Some(Interval) => Interval
        // Oracle-checked on 2.0.1: AVG over DATE or TIMESTAMP answers TIMESTAMP, and AVG over
        // TIMESTAMPTZ answers TIMESTAMPTZ. DuckDB's AVG function set has no DATE overload, so
        // a DATE argument is implicitly cast to TIMESTAMP before the aggregate runs; the
        // declared type has to say TIMESTAMP for that reason, not DATE.
        Some(Date) | Some(Timestamp) => Timestamp
        Some(TimestampTz) => TimestampTz
        // Oracle-checked on 2.0.1: AVG has TIME and TIMETZ overloads that keep the argument's
        // type. They are integer averages of time-of-day counts, not DOUBLE averages, so the
        // declared type is the temporal one (see `avg_time_of_day` / `avg_time_with_zone`).
        Some(Time) => Time
        Some(TimeTz) => TimeTz
        _ => Double
      }
    // DuckDB's `quantile_cont` over a DECIMAL keeps that DECIMAL type (verified: DECIMAL(4,1) in,
    // DECIMAL(4,1) out). Every other numeric argument is averaged in DOUBLE, which is what the
    // engine has always done. Keeping the exact type for DECIMAL is what lets the exact
    // interpolation run without turning the value into a DOUBLE.
    AggFunc::QuantileCont(_) =>
      match arg_type {
        Some(Decimal(width, scale)) => Decimal(width, scale)
        _ => Double
      }
    // The list form puts one scalar-form result per fraction into a LIST, so its element type is
    // the scalar form's result type, not the argument's: measured on 2.0.0,
    // `typeof(percentile_cont([0.25]) WITHIN GROUP (ORDER BY i))` is `DOUBLE[]` over a BIGINT
    // argument and `DECIMAL(10,2)[]` over a DECIMAL(10,2) one.
    AggFunc::QuantileContList(_) =>
      match arg_type {
        Some(Decimal(width, scale)) => List(Decimal(width, scale))
        _ => List(Double)
      }
    // `percentile_disc` returns the selected input VALUE, so its type is the argument's own; the
    // list form is a LIST of them (measured: `BIGINT[]` over a BIGINT argument).
    AggFunc::QuantileDisc(_) =>
      match arg_type {
        Some(type_) => type_
        None => BigInt
      }
    AggFunc::QuantileDiscList(_) =>
      match arg_type {
        Some(type_) => List(type_)
        None => List(BigInt)
      }
    // DuckDB's `approx_quantile` returns the argument's own type (a DECIMAL argument gives a
    // DECIMAL result), and this implementation keeps the exact value, so it does here too.
    AggFunc::ApproxQuantile(_) =>
      match arg_type {
        Some(type_) => type_
        None => BigInt
      }
    // The list form of `approx_quantile` returns a LIST whose element type is the argument's,
    // which is what DuckDB reports (`approx_quantile(DECIMAL, [0.5])` is `DECIMAL[]`).
    AggFunc::ApproxQuantileList(_) =>
      match arg_type {
        Some(type_) => List(type_)
        None => List(BigInt)
      }
    AggFunc::Sum =>
      match arg_type {
        // Oracle-checked on 2.0.1: SUM over any integer or BOOLEAN column is HUGEINT -- the
        // unsigned widths too (SUM(UBIGINT) is HUGEINT, not UBIGINT), and SUM(BOOLEAN)
        // counts TRUE as 1. Reporting the argument's own type for an unsigned argument made
        // the declared type disagree with the HUGEINT the executor produced, and the
        // conversion back into that narrow column stored 0.
        Some(type_) =>
          match type_ {
            TinyInt
            | SmallInt
            | Integer
            | BigInt
            | HugeInt
            | UTinyInt
            | USmallInt
            | UInteger
            | UBigInt
            | Boolean => HugeInt
            // Oracle-checked: SUM(DECIMAL(p,s)) is DECIMAL(38,s), not the argument's width.
            Decimal(_, scale) => Decimal(38, scale)
            // Oracle-checked: SUM(UHUGEINT) is DOUBLE, and the executor sums in DOUBLE.
            // SUM(BIGNUM) stays exact BIGNUM; SUM(FLOAT) is widened to DOUBLE.
            UHugeInt | Float | Double => Double
            Bignum => Bignum
            other => other
          }
        None => BigInt
      }
    // `approx_top_k` and the counted aggregates return a LIST of the argument's own type:
    // `INTEGER` in, `INTEGER[]` out. The element type comes from the argument, never from the
    // values that happened to win -- a group whose answer is the empty list still has a type.
    AggFunc::ApproxTopK
    | AggFunc::MinN(_)
    | AggFunc::MaxN(_)
    | AggFunc::ArgMaxN(_)
    | AggFunc::ArgMinN(_)
    | AggFunc::ArgMaxNullsLastN(_)
    | AggFunc::ArgMinNullsLastN(_)
    // `list(expr)` keeps the argument's exact type: `list(INTEGER)` is `INTEGER[]`, which is
    // what DuckDB reports, so a group whose answer is NULL still has a declared type.
    | AggFunc::List =>
      match arg_type {
        Some(type_) => List(type_)
        None => List(LogicalType::Null)
      }
    // `lttb(x, y, n)` answers a LIST of the buffered points, so its element type is
    // STRUCT(x <argument type>, y <second argument type>): measured on 2.0.1,
    // typeof(lttb(x::FLOAT, y::DOUBLE, 4 ORDER BY x)) is `STRUCT(x FLOAT, y DOUBLE)[]`. The y
    // type is the SECOND argument's, which is why callers that can see it pass it; the DOUBLE
    // fallback is only for a path that has no access to the second expression.
    AggFunc::Lttb(_) => {
      let x_type = match arg_type {
        Some(type_) => type_
        None => LogicalType::Null
      }
      let y_type = match extra_type {
        Some(type_) => type_
        None => Double
      }
      List(
        Struct([{ name: "x", type_: x_type, }, { name: "y", type_: y_type, }]),
      )
    }
    // DuckDB's sample standard deviation is declared DOUBLE, whatever the argument was:
    // `typeof(stddev_samp(INTEGER))` is DOUBLE, checked against 2.0.1.
    AggFunc::StddevSamp => Double
    // Every statistics aggregate is DOUBLE whatever its argument was (measured on 2.0.1:
    // typeof of var_pop/var_samp/sem/corr/regr_*/kurtosis/kurtosis_pop/skewness is DOUBLE).
    // `regr_count` is the one member of the family that is not: it stays UINTEGER above.
    AggFunc::VarPop
    | AggFunc::VarSamp
    | AggFunc::Sem
    | AggFunc::RegrAvgX
    | AggFunc::RegrAvgY
    | AggFunc::RegrSxx
    | AggFunc::RegrSyy
    | AggFunc::RegrSxy
    | AggFunc::RegrSlope
    | AggFunc::RegrIntercept
    | AggFunc::RegrR2
    | AggFunc::Corr
    | AggFunc::Kurtosis
    | AggFunc::KurtosisPop
    | AggFunc::Skewness => Double
    // The population deviation and both covariances are DOUBLE; regr_count is UINTEGER
    // (measured on 2.0.1, and deliberately not count's BIGINT).
    AggFunc::StddevPop | AggFunc::CovarPop | AggFunc::CovarSamp => Double
    AggFunc::RegrCount => UInteger
    // The AND/OR reductions are declared BOOLEAN whatever the group holds.
    AggFunc::BoolAnd | AggFunc::BoolOr => Boolean
    // The compensated sum and its average are DOUBLE, like DuckDB's.
    AggFunc::Fsum | AggFunc::Favg => Double
    // combine_aggr's value IS an aggregate state: its result type is the type of the states it
    // merges, which the binder has already checked is an AGGREGATE_STATE.
    AggFunc::CombineAggr =>
      match arg_type {
        Some(type_) => type_
        None => LogicalType::Null
      }
    // DuckDB declares product DOUBLE for every numeric argument, not the argument's width.
    AggFunc::Product => Double
    // `entropy` is declared DOUBLE for EVERY argument type (`entropy(x ANY) -> DOUBLE`,
    // measured on 2.0.0), so the argument's own type must not be reported here.
    AggFunc::Entropy => Double
    // GEOMEAN is DOUBLE for every numeric argument (measured: typeof(geomean(INTEGER)) is
    // DOUBLE), and HISTOGRAM is MAP(argument type, UBIGINT) -- the count is the 64-bit unsigned
    // width, not count's BIGINT (measured: typeof(histogram(INTEGER)) is MAP(INTEGER, UBIGINT)).
    AggFunc::Geomean => Double
    AggFunc::Histogram =>
      match arg_type {
        Some(type_) => Map(type_, UBigInt)
        None => Map(Unknown, UBigInt)
      }
    _ =>
      match arg_type {
        Some(type_) => type_
        None => BigInt
      }
  }
}

///|
/// Whether an aggregate accepts an argument of this type at all.
///
/// DuckDB resolves an aggregate by function-candidate lookup, so the argument type decides
/// whether the call exists: `avg` has overloads for the numeric types and for INTERVAL and no
/// others, which makes `AVG('hello')` a Binder error ("Could not choose a best candidate
/// function") and `AVG(TRUE)` a Binder error ("No function matches ... avg(BOOLEAN)"). Binding
/// a wide-open argument and letting the executor answer NULL or 1.0 turns a rejected query into
/// a value, which no later check can catch. Types this engine refuses for a different, named
/// reason (`AVG` over DATE/TIMESTAMP) are left to that refusal so its message is preserved.
fn aggregate_argument_type_valid(
  func : AggFunc,
  arg_type : LogicalType,
) -> Bool {
  match func {
    // bitstring_agg aggregates a group of INTEGERS into a bitstring; the argument is the value
    // whose position is set, so a non-integer is DuckDB's binder error.
    AggFunc::BitstringAgg =>
      match arg_type {
        Null | Unknown => true
        _ =>
          arg_type.is_integer() || arg_type == HugeInt || arg_type == UHugeInt
      }
    AggFunc::Avg =>
      match arg_type {
        Null | Unknown => true
        _ =>
          arg_type == Interval ||
          is_temporal_type(arg_type) ||
          arg_type.is_numeric()
      }
    // BIT_AND/BIT_OR/BIT_XOR have integer overloads in DuckDB (and a BIT one this engine's
    // type system does not have). A floating, DECIMAL or text argument is a binder error; the
    // 128-bit widths bind and are refused at execution, where the value's width is visible.
    // BOOL_AND/BOOL_OR have only the BOOLEAN overload: an INTEGER argument is a binder error.
    AggFunc::BoolAnd | AggFunc::BoolOr =>
      match arg_type {
        Boolean | Null | Unknown => true
        _ => false
      }
    AggFunc::BitwiseAnd | AggFunc::BitwiseOr | AggFunc::BitwiseXor =>
      match arg_type {
        // Over BIT the aggregate folds bitstrings instead of integers.
        Bit => true
        Null
        | Unknown
        | TinyInt
        | UTinyInt
        | SmallInt
        | USmallInt
        | Integer
        | UInteger
        | BigInt
        | UBigInt
        | HugeInt
        | UHugeInt => true
        _ => false
      }
    // COVAR_POP/COVAR_SAMP are declared DOUBLE and take the numeric types DuckDB casts to
    // DOUBLE; a VARCHAR pair is a binder error, as it is for AVG.
    AggFunc::CovarPop | AggFunc::CovarSamp =>
      match arg_type {
        Null | Unknown => true
        _ => arg_type.is_numeric()
      }
    // The statistics family binds the numeric types DuckDB casts to DOUBLE. A VARCHAR or a
    // temporal argument has no overload there, so it is a binder error rather than a NULL.
    AggFunc::VarPop
    | AggFunc::VarSamp
    | AggFunc::Sem
    | AggFunc::RegrAvgX
    | AggFunc::RegrAvgY
    | AggFunc::RegrSxx
    | AggFunc::RegrSyy
    | AggFunc::RegrSxy
    | AggFunc::RegrSlope
    | AggFunc::RegrIntercept
    | AggFunc::RegrR2
    | AggFunc::Corr
    | AggFunc::Kurtosis
    | AggFunc::KurtosisPop
    | AggFunc::Skewness =>
      match arg_type {
        Null | Unknown => true
        _ => arg_type.is_numeric()
      }
    // DECIMAL_AVERAGE has a DECIMAL overload only: the result keeps the argument's exact
    // DECIMAL(p,s) type, so an INTEGER, floating or text argument is not this function.
    AggFunc::DecimalAverage =>
      match arg_type {
        Null | Unknown | Decimal(_, _) => true
        _ => false
      }
    // combine_aggr consumes states, never plain values.
    AggFunc::CombineAggr =>
      match arg_type {
        AggregateState(..) => true
        _ => false
      }
    // FSUM/FAVG take the numeric types DuckDB converts to DOUBLE; a VARCHAR is a binder error.
    AggFunc::Fsum | AggFunc::Favg =>
      match arg_type {
        Null | Unknown => true
        _ => arg_type.is_numeric()
      }
    AggFunc::Product =>
      match arg_type {
        Null | Unknown => true
        _ => arg_type.is_numeric()
      }
    // GEOMEAN takes the numeric types, like PRODUCT. HISTOGRAM was measured over INTEGER,
    // DOUBLE, DECIMAL and VARCHAR keys; every other type is refused at bind time rather than
    // sorted by an order this engine has not established.
    AggFunc::Geomean =>
      match arg_type {
        Null | Unknown => true
        _ => arg_type.is_numeric()
      }
    AggFunc::Histogram =>
      match arg_type {
        Null | Unknown | Varchar | Float | Double | Decimal(_, _) => true
        _ => arg_type.is_integer() || arg_type == HugeInt
      }
    _ => true
  }
}

///|
/// Whether an lttb X axis has an overload: FLOAT, DOUBLE, and the TIMESTAMP family.
///
/// DuckDB 2.0.1's `AddLTTBFunctions` adds one x type at a time (FLOAT, DOUBLE, TIMESTAMP,
/// TIMESTAMP_S, TIMESTAMP_MS, TIMESTAMP_NS, TIMESTAMPTZ, TIMESTAMPTZ_NS) and each with the two
/// measurement overloads for y. Nothing else is an axis: a VARCHAR or an INTEGER x is "No
/// function matches".
fn lttb_axis_type_valid(type_ : LogicalType) -> Bool {
  match type_ {
    Float
    | Double
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs => true
    _ => false
  }
}

///|
/// Whether an lttb Y axis has an overload. The y axis is a measurement, so DuckDB defines only
/// the FLOAT and DOUBLE overloads -- a TIMESTAMP y is the binder error the corpus records.
fn lttb_measure_type_valid(type_ : LogicalType) -> Bool {
  type_ == Float || type_ == Double
}

///|
/// Reject an aggregate call whose argument type the aggregate has no overload for.
fn check_aggregate_argument_type(
  func : AggFunc,
  arg_type : LogicalType,
) -> Unit raise EngineError {
  if !aggregate_argument_type_valid(func, arg_type) {
    // DuckDB reports a non-DECIMAL decimal_average argument as Invalid Input, not a binder
    // candidate miss; its own message suggests the explicit cast.
    if func == AggFunc::DecimalAverage {
      raise EngineError::InvalidInput(
        message="decimal_average requires a DECIMAL argument, got " +
          arg_type.sql_name() +
          " -- cast the input explicitly, e.g. col::DECIMAL(18,2)",
      )
    }
    raise EngineError::Binder(
      message="No function matches the given name and argument types '" +
        aggregate_sql_name(func) +
        "(" +
        arg_type.sql_name() +
        ")'. You might need to add explicit type casts.",
    )
  }
}

///|
/// The largest `k` `approx_top_k` accepts, as DuckDB states it: `k` must be below 1,000,000.
///
/// Checked against DuckDB 2.0.0: 100000 and 100001 are accepted, 999999999999999 is refused with
/// "k value must be < 1000000". Matching the bound means this engine refuses the same queries for
/// the same reason instead of allocating a counter per requested slot.
let approx_top_k_max_k : Int64 = 999999L

///|
/// Read `approx_top_k`'s `k`, or refuse with the reason DuckDB gives.
///
/// Shared by the binder (which has the literal) and the aggregate path (which has the evaluated
/// column), so the bound and the three rejection rules exist once.
fn approx_top_k_count(value : Scalar) -> Int32 raise EngineError {
  match value {
    Int(count) => {
      if count <= 0L {
        raise EngineError::InvalidInput(
          message="Invalid input for approx_top_k: k value must be > 0",
        )
      }
      if count > approx_top_k_max_k {
        raise EngineError::InvalidInput(
          message="Invalid input for approx_top_k: k value must be < 1000000",
        )
      }
      count.to_int()
    }
    Null =>
      raise EngineError::InvalidInput(
        message="Invalid input for approx_top_k: k value cannot be NULL",
      )
    Double(_) | Float(_) | Decimal(_, _) =>
      raise EngineError::Binder(
        message="approx_top_k requires k to be an integer, not a decimal or floating value",
      )
    _ =>
      raise EngineError::Binder(
        message="approx_top_k requires k to be an integer",
      )
  }
}

///|
/// `approx_top_k`'s `k` as a scalar, folding `-1` back into a literal.
///
/// The parser represents a negative number as a negation of a positive literal, so without the
/// fold `approx_top_k(x, -1)` would report "k must be constant" instead of "k must be > 0".
fn approx_top_k_literal(extra : BoundExpr?) -> Scalar raise EngineError {
  match extra {
    Some(BLiteral(value, _)) => value
    Some(BUnary(Negate, BLiteral(Int(value), _), _)) => Scalar::Int(-value)
    Some(_) =>
      raise EngineError::Binder(
        message="approx_top_k requires a constant k, not a column or an expression",
      )
    None =>
      raise EngineError::Binder(
        message="approx_top_k requires a k argument, as in approx_top_k(value, 5)",
      )
  }
}

///|
/// Validate and bind an aggregate's own `ORDER BY`.
///
/// DuckDB accepts `ORDER BY` on every aggregate. This engine accepts it where the answer cannot
/// depend on it, HONOURS it where it changes the answer and can be applied exactly (SUM, AVG and
/// `approx_top_k`), and refuses it by name where honouring it is not implemented -- never
/// silently dropping a clause the user wrote:
///
/// - COUNT, MIN, MAX, QUANTILE_CONT and APPROX_QUANTILE are decided by the multiset alone, so the
///   clause is provably a no-op and is accepted for compatibility.
/// - SUM and AVG are HONOURED for every numeric type: the group's rows are sorted by the clause
///   and accumulated in that order. Floating-point addition is not associative, so the order is
///   part of the question rather than decoration -- `sum(n ORDER BY ABS(n))` over
///   (9007199254740992, 1, 1, 0) is 9007199254740994, where the scan order gives
///   9007199254740992. Ignoring the clause would answer a different query.
/// - ARG_MAX/ARG_MIN break ties by keeping the first row in scan order, so an ORDER BY would
///   change the answer. Refused.
fn bind_aggregate_order_by(
  schema : Schema,
  func : AggFunc,
  order_by : Array[OrderKey],
) -> Array[PlanSortKey] raise EngineError {
  if order_by.length() == 0 {
    return []
  }
  match func {
    AggFunc::ApproxTopK => ()
    AggFunc::CombineAggr => ()
    AggFunc::BitstringAgg => ()
    AggFunc::Count
    | AggFunc::Min
    | AggFunc::Max
    | AggFunc::MinN(_)
    | AggFunc::MaxN(_)
    | AggFunc::QuantileCont(_)
    | AggFunc::QuantileContList(_)
    | AggFunc::QuantileDisc(_)
    | AggFunc::QuantileDiscList(_)
    | AggFunc::ApproxQuantile(_)
    | AggFunc::ApproxQuantileList(_) => ()
    AggFunc::ArgMax | AggFunc::ArgMin =>
      raise EngineError::NotSupported(
        feature="ORDER BY inside arg_max/arg_min",
        detail="equal keys keep the first row in scan order, so an input ORDER BY would change which row is returned; that tie rule is not implemented",
      )
    // The NULLS LAST scalar forms keep the first row among equal keys too, so an input ORDER BY
    // would change the answer for the same reason as arg_max/arg_min.
    AggFunc::ArgMaxNullsLast | AggFunc::ArgMinNullsLast =>
      raise EngineError::NotSupported(
        feature="ORDER BY inside arg_max/arg_min",
        detail="equal keys keep the first row in scan order, so an input ORDER BY would change which row is returned; that tie rule is not implemented",
      )
    // The counted forms select by KEY, and the executor only answers a group whose n selected
    // keys are distinct. With distinct keys the input order cannot change which rows are kept
    // nor the order they are returned in, so the clause is provably a no-op here -- the same
    // reason COUNT/MIN/MAX above accept it. A group with a repeated key is refused at
    // execution, by name.
    AggFunc::ArgMaxN(_)
    | AggFunc::ArgMinN(_)
    | AggFunc::ArgMaxNullsLastN(_)
    | AggFunc::ArgMinNullsLastN(_) => ()
    // Honoured, not ignored: the group is sorted by these keys before it is accumulated, in
    // `eval_aggregate`. See `ordered_group_rows`.
    AggFunc::Sum | AggFunc::Avg => ()
    // The recurrence forms accumulate in the clause's order, exactly like STDDEV_SAMP, and
    // ANY_VALUE's answer IS the first row in that order; MODE's counts do not depend on it.
    AggFunc::StddevPop
    | AggFunc::CovarPop
    | AggFunc::CovarSamp
    | AggFunc::AnyValue
    | AggFunc::Mode => ()
    // The statistics family is a floating-point recurrence too: `var_pop(x ORDER BY x)` must
    // accumulate in the clause's order, exactly like STDDEV_SAMP. `corr`, `regr_*`, `kurtosis`
    // and `skewness` share that rule, and the binder accepts the clause as honoured rather than
    // as a no-op.
    AggFunc::VarPop
    | AggFunc::VarSamp
    | AggFunc::Sem
    | AggFunc::Kurtosis
    | AggFunc::KurtosisPop
    | AggFunc::Skewness
    | AggFunc::RegrAvgX
    | AggFunc::RegrAvgY
    | AggFunc::RegrSxx
    | AggFunc::RegrSyy
    | AggFunc::RegrSxy
    | AggFunc::RegrSlope
    | AggFunc::RegrIntercept
    | AggFunc::RegrR2
    | AggFunc::Corr => ()
    // ENTROPY is decided by the multiset of values (the bucket counts), so an input ORDER BY
    // cannot change its answer. Measured on 2.0.0: `entropy(v ORDER BY v DESC)` answers the
    // same as `entropy(v)`.
    AggFunc::Entropy => ()
    // Floating-point addition is not associative, so the compensated sum accumulates in the
    // clause's order exactly as SUM does.
    AggFunc::Fsum | AggFunc::Favg => ()
    // Multiplication is not associative in floating point either, so the clause is honoured.
    AggFunc::Product => ()
    // GEOMEAN sums logarithms, so the clause is honoured like SUM's. HISTOGRAM's answer is the
    // sorted key/count map, which the multiset decides, so the clause is provably a no-op.
    AggFunc::Geomean => ()
    AggFunc::Histogram => ()
    // These select no row and accumulate exactly, so an input ORDER BY cannot change the
    // answer: regr_count counts qualifying rows, decimal_average sums exact integers.
    AggFunc::RegrCount | AggFunc::DecimalAverage => ()
    // A bitwise reduction is commutative and associative, so the clause cannot change the
    // answer; it is accepted as the no-op it is.
    AggFunc::BitwiseAnd | AggFunc::BitwiseOr | AggFunc::BitwiseXor => ()
    // A boolean reduction is commutative and associative, so the clause cannot change the answer.
    AggFunc::BoolAnd | AggFunc::BoolOr => ()
    // `list(x ORDER BY x)` changes the ELEMENT order, which is part of the answer, so the clause
    // is honoured exactly like SUM's: the group's rows are sorted before they are collected.
    AggFunc::List => ()
    // lttb's answer IS a function of the point order: the buckets are taken in the clause's
    // order, and DuckDB's own documentation writes the call as `lttb(x, y, n ORDER BY x)`. The
    // clause is honoured by sorting the group's rows before the points are buffered.
    AggFunc::Lttb(_) => ()
    // Welford's recurrence is not associative in floating point, so an ordered STDDEV_SAMP
    // accumulates in the clause's order exactly as SUM does. Without the clause the input's
    // order is used, which is the order DuckDB's own single-threaded aggregate sees.
    AggFunc::StddevSamp => ()
    // FIRST/LAST honour the clause by sorting the group's rows before the boundary row is
    // chosen. Without it the boundary is the group's first/last row in input order; a tie
    // the clause does not break is refused at execution, where the rows are known.
    AggFunc::First | AggFunc::Last => ()
  }
  let keys : Array[PlanSortKey] = []
  for key in order_by {
    keys.push({
      // The aggregate's own ORDER BY orders its input; under a session default collation a
      // VARCHAR key compares the normalised text (the same rule the query-level ORDER BY uses).
      bound: default_collation_bound(
        Some(key.expr),
        bind_expr(schema, key.expr),
      ),
      descending: key.descending,
      // DuckDB's default, oracle-checked: NULLS LAST in both directions.
      nulls_first: match key.nulls_first {
        Some(value) => value
        None => false
      },
    })
  }
  keys
}

///|
/// Execute a bound expression over a relation.
///
/// No name resolution and no type inference happens here: both already ran, once. The remaining
/// per-row cost is the conversion this engine still pays for unary, cast and IS NULL, which are
/// not on the typed fast path.

///|
/// Evaluate `COALESCE(a, b, ...)` with per-row short-circuiting so trailing arguments are
/// evaluated only for rows where every earlier argument produced SQL NULL.
fn eval_coalesce_short_circuit(
  rel : Relation,
  args : Array[BoundExpr],
  result_type : LogicalType,
) -> Column raise EngineError {
  let rows = rel.row_count
  let out : Array[Scalar] = Array::make(rows, Scalar::Null)
  if rows == 0 || args.length() == 0 {
    return column_from_scalars(result_type, out)
  }
  let mut pending : Array[Int32] = Array::makei(rows, fn(i) { i })
  for arg in args {
    if pending.length() == 0 {
      break
    }
    let sub : Relation = if pending.length() == rows {
      rel
    } else {
      let cols : Array[Column] = rel.columns.map(fn(col) { col.gather(pending) })
      {
        names: rel.names,
        types: rel.types,
        columns: cols,
        row_count: pending.length(),
      }
    }
    let col = eval_bound(sub, arg)
    let next_pending : Array[Int32] = []
    for idx = 0; idx < pending.length(); idx = idx + 1 {
      if (idx & 2047) == 0 {
        check_active_cancel()
      }
      let orig_row = pending[idx]
      let value = col.value_at(idx)
      if value.is_null() {
        next_pending.push(orig_row)
      } else {
        out[orig_row.to_int()] = value
      }
    }
    pending = next_pending
  }
  column_from_scalars(result_type, out)
}

///|
fn eval_bound(rel : Relation, expr : BoundExpr) -> Column raise EngineError {
  if rel.row_count >= cancel_check_interval {
    check_active_cancel()
  }
  match expr {
    BNullIf(first, second, type_) => {
      let left = eval_bound(rel, first)
      let right = eval_bound(rel, second)
      let rows = rel.row_count
      let out : Array[Scalar] = Array::make(rows, Scalar::Null)
      for i = 0; i < rows; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let value = left.value_at(i)
        // `= b` is the evaluator's own equality, so three-valued logic gives the rule with no
        // second implementation: a NULL operand makes the comparison NULL, which is not TRUE,
        // and the answer is `a` (which may itself be NULL).
        out[i] = match
          eval_binary_scalar(Eq, value, right.value_at(i), Boolean) {
          Bool(true) => Scalar::Null
          _ => value
        }
      }
      column_from_scalars(type_, out)
    }
    BCase(conditions, results, else_, type_) => {
      let cond_columns = conditions.map(c => eval_bound(rel, c))
      let result_columns = results.map(r => eval_bound(rel, r))
      let else_column = match else_ {
        Some(expr) => Some(eval_bound(rel, expr))
        None => None
      }
      let rows = rel.row_count
      let out : Array[Scalar] = Array::make(rows, Scalar::Null)
      for i = 0; i < rows; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let mut chosen = match else_column {
          Some(column) => column.value_at(i)
          None => Scalar::Null
        }
        for k = 0; k < cond_columns.length(); k = k + 1 {
          match cond_columns[k].value_at(i) {
            Bool(true) => {
              chosen = result_columns[k].value_at(i)
              break
            }
            _ => ()
          }
        }
        out[i] = chosen
      }
      column_from_scalars(type_, out)
    }
    BList(elements, type_) => {
      let columns = elements.map(e => eval_bound(rel, e))
      let rows = rel.row_count
      let out : Array[Scalar] = Array::makei(rows, fn(i) {
        Scalar::List(columns.map(fn(column) { column.value_at(i) }))
      })
      column_from_scalars(type_, out)
    }
    BStruct(fields, type_) => {
      let columns = fields.map(fn(field) raise EngineError {
        let (_, expr) = field
        eval_bound(rel, expr)
      })
      let names = fields.map(fn(field) {
        let (name, _) = field
        name
      })
      let rows = rel.row_count
      let out : Array[Scalar] = Array::makei(rows, fn(i) {
        Scalar::Struct(
          Array::makei(names.length(), fn(k) {
            (names[k], columns[k].value_at(i))
          }),
        )
      })
      column_from_scalars(type_, out)
    }
    BStructField(base, index, type_) => {
      let column = eval_bound(rel, base)
      let values : Array[Scalar] = Array::makei(rel.row_count, fn(i) {
        // The field order in the value is the declared type's order, so the stored index is the
        // whole lookup. A non-struct value or a short row answers NULL rather than inventing a
        // field; neither can be produced by the binder.
        match column.value_at(i) {
          Struct(fields) =>
            if index < fields.length() {
              let (_, value) = fields[index]
              value
            } else {
              Scalar::Null
            }
          _ => Scalar::Null
        }
      })
      column_from_scalars(type_, values)
    }
    BStructInsert(base, additions, type_) => {
      let base_column = eval_bound(rel, base)
      let base_names = match base.bound_type() {
        Struct(fields) => fields.map(fn(field) { field.name })
        _ => []
      }
      let value_columns = additions.map(fn(entry) raise EngineError {
        let (_, expr) = entry
        eval_bound(rel, expr)
      })
      let added_names = additions.map(fn(entry) {
        let (name, _) = entry
        name
      })
      let values : Array[Scalar] = Array::makei(rel.row_count, fn(i) {
        let base_fields = match base_column.value_at(i) {
          Struct(fields) => fields
          _ => base_names.map(fn(name) { (name, Scalar::Null) })
        }
        let fields : Array[(String, Scalar)] = []
        for field in base_fields {
          fields.push(field)
        }
        for k = 0; k < added_names.length(); k = k + 1 {
          fields.push((added_names[k], value_columns[k].value_at(i)))
        }
        Scalar::Struct(fields)
      })
      column_from_scalars(type_, values)
    }
    BVariantField(base, field, type_) => {
      let column = eval_bound(rel, base)
      let values : Array[Scalar] = Array::makei(rel.row_count, fn(i) {
        // A field read on a VARIANT answers a VARIANT, at every depth; a missing key or a
        // non-STRUCT variant answers NULL rather than raising, which is what the oracle does.
        match column.value_at(i) {
          Variant(inner) => variant_field(inner, field)
          _ => Scalar::Null
        }
      })
      column_from_scalars(type_, values)
    }
    BColumn(index, _) => rel.columns[index]
    BExportedAggregate(_, _) =>
      raise EngineError::Internal(
        message="an exported aggregate reached scalar evaluation; the aggregate operator owns it",
      )
    BFinalize(inner, type_) => {
      let column = eval_bound(rel, inner)
      let (kind, arg) = match inner.bound_type() {
        AggregateState(kind~, arg~, ..) => (kind, arg)
        _ =>
          raise EngineError::Internal(
            message="finalize was bound without a state type",
          )
      }
      let out : Array[Scalar] = []
      for row = 0; row < rel.row_count; row = row + 1 {
        out.push(finalize_aggregate_state(column.value_at(row), kind, arg))
      }
      column_from_scalars(type_, out)
    }
    BCombine(left, right, type_) => {
      let left_column = eval_bound(rel, left)
      let right_column = eval_bound(rel, right)
      let out : Array[Scalar] = []
      for row = 0; row < rel.row_count; row = row + 1 {
        out.push(
          combine_aggregate_state(
            left_column.value_at(row),
            right_column.value_at(row),
          ),
        )
      }
      column_from_scalars(type_, out)
    }
    BToAggregateState(inner, type_) => {
      let column = eval_bound(rel, inner)
      let data_type = inner.bound_type()
      let (kind, arg) = match type_ {
        AggregateState(kind~, arg~, ..) => (kind, arg)
        _ =>
          raise EngineError::Internal(
            message="to_aggregate_state was bound without a state type",
          )
      }
      let out : Array[Scalar] = []
      for row = 0; row < rel.row_count; row = row + 1 {
        out.push(
          aggregate_state_from_data(column.value_at(row), data_type, kind, arg),
        )
      }
      column_from_scalars(type_, out)
    }
    // `STATS(expr)` is DuckDB's planner statistics as a VARIANT: the binder leaves it as a call
    // and this arm computes the value from the relation the projection reads, one value for every
    // row (measured: the same struct is repeated per input row).
    BCall(name, args, _) if name == "stats" => {
      if args.length() != 1 {
        raise EngineError::Internal(
          message="stats reached evaluation without exactly one argument",
        )
      }
      let statistics = stats_of_bound_expression(rel, args[0])
      column_from_scalars(
        LogicalType::Variant,
        Array::make(rel.row_count, statistics),
      )
    }
    BCall(name, args, type_) => {
      if name.to_lower() == "coalesce" {
        return eval_coalesce_short_circuit(rel, args, type_)
      }
      let columns = args.map(a => eval_bound(rel, a))
      // The argument types travel with the values because a few functions need the SOURCE type:
      // bit_count counts ones at the source width, and a boxed Int64 does not carry its width.
      let arg_types = args.map(a => a.bound_type())
      let rows = rel.row_count
      let out : Array[Scalar] = Array::make(rows, Scalar::Null)
      for i = 0; i < rows; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let values : Array[Scalar] = []
        for c in columns {
          values.push(c.value_at(i))
        }
        out[i] = scalar_apply_typed(name, values, type_, arg_types~)
      }
      column_from_scalars(type_, out)
    }
    BHigherOrderList(
      kind,
      list_expr,
      param_count,
      body,
      outer_indices,
      initial,
      type_,
    ) => {
      let list_column = eval_bound(rel, list_expr)
      let initial_column = match initial {
        Some(expr) => Some(eval_bound(rel, expr))
        None => None
      }
      let elem_type = match list_expr.bound_type() {
        List(inner) => inner
        _ => LogicalType::Null
      }
      let rows = rel.row_count
      let out : Array[Scalar] = Array::make(rows, Scalar::Null)
      for i = 0; i < rows; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        match list_column.value_at(i) {
          // A NULL list answers NULL, for all three operations. Measured on 2.0.1:
          // list_reduce(NULL, lambda x, y: x + y, 5) is NULL, not the initial value.
          Null => ()
          List(items) => {
            let n = items.length()
            match kind {
              Transform => {
                let sub = higher_order_element_relation(
                  rel, i, items, elem_type, param_count, outer_indices,
                )
                let result = eval_bound(sub, body)
                out[i] = Scalar::List(
                  Array::makei(n, fn(j) { result.value_at(j) }),
                )
              }
              Filter => {
                let sub = higher_order_element_relation(
                  rel, i, items, elem_type, param_count, outer_indices,
                )
                let result = eval_bound(sub, body)
                let kept : Array[Scalar] = []
                for j = 0; j < n; j = j + 1 {
                  // The predicate result is CAST to BOOLEAN before it is read, which is the
                  // pin's rule: list_filter([1, 2], lambda x: 1) keeps both elements, while a
                  // text that cannot convert raises the conversion error. NULL is not TRUE, so
                  // the element is dropped.
                  match
                    cast_scalar(
                      result.value_at(j),
                      result.logical_type,
                      Boolean,
                    ) {
                    Bool(true) => kept.push(items[j])
                    _ => ()
                  }
                }
                out[i] = Scalar::List(kept)
              }
              Reduce =>
                if n == 0 {
                  match initial_column {
                    Some(column) => out[i] = column.value_at(i)
                    None =>
                      raise EngineError::InvalidInput(
                        message="Cannot perform list_reduce on an empty input list",
                      )
                  }
                } else {
                  // Without an initial value the FIRST element seeds the fold; with one the
                  // fold starts at the first element. The index parameter is the 1-based
                  // position of the element being folded in (measured on 2.0.1).
                  let acc_type = match initial_column {
                    Some(column) => column.logical_type
                    None => elem_type
                  }
                  let mut start = 0
                  let mut acc = match initial_column {
                    Some(column) => column.value_at(i)
                    None => {
                      start = 1
                      items[0]
                    }
                  }
                  let mut j = start
                  while j < n {
                    let sub = higher_order_fold_relation(
                      rel,
                      i,
                      acc,
                      acc_type,
                      items[j],
                      elem_type,
                      j + 1,
                      param_count,
                      outer_indices,
                    )
                    acc = eval_bound(sub, body).value_at(0)
                    j = j + 1
                  }
                  out[i] = acc
                }
            }
          }
          _ => ()
        }
      }
      column_from_scalars(type_, out)
    }
    BSequenceNext(sequence, _) => {
      // One advance per evaluated row, which is what makes the value a sequence rather than a
      // constant: a 5-row projection produces five consecutive values.
      let rows = rel.row_count
      let out : Array[Scalar] = Array::make(rows, Scalar::Null)
      for i = 0; i < rows; i = i + 1 {
        out[i] = Scalar::Int(sequence.next())
      }
      column_from_scalars(BigInt, out)
    }
    BSequenceCurrent(sequence, _) => {
      // The value cannot change while the column is built, so the 'defined yet' check runs once
      // instead of once per row.
      let value = Scalar::Int(sequence.current())
      column_from_scalars(BigInt, Array::make(rel.row_count, value))
    }
    BLiteral(value, type_) =>
      column_from_scalars(type_, Array::make(rel.row_count, value))
    BIsNull(inner, negated) => {
      let column = eval_bound(rel, inner)
      let values = Array::makei(rel.row_count, fn(i) {
        Scalar::Bool(column.value_at(i).is_null() != negated)
      })
      column_from_scalars(Boolean, values)
    }
    BIsDistinct(left, right, negated) => {
      let l = eval_bound(rel, left)
      let r = eval_bound(rel, right)
      let values : Array[Scalar] = []
      for i = 0; i < rel.row_count; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let a = l.value_at(i)
        let b = r.value_at(i)
        // Two NULLs are not distinct from each other; exactly one NULL always is. Otherwise
        // the values are compared structurally, which is the only comparison LISTs have here.
        let distinct = match (a, b) {
          (Null, Null) => false
          (Null, _) | (_, Null) => true
          _ => !values_identical(a, b)
        }
        values.push(Scalar::Bool(if negated { !distinct } else { distinct }))
      }
      column_from_scalars(Boolean, values)
    }
    BCast(inner, target) => {
      let column = eval_bound(rel, inner)
      let inner_type = column.logical_type
      let values : Array[Scalar] = []
      for i = 0; i < rel.row_count; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        values.push(cast_scalar(column.value_at(i), inner_type, target))
      }
      column_from_scalars(target, values)
    }
    BTryCast(inner, target) => {
      let column = eval_bound(rel, inner)
      let inner_type = column.logical_type
      let values : Array[Scalar] = []
      for i = 0; i < rel.row_count; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        // Only a CONVERSION failure becomes NULL. A construct the engine does not implement is
        // still refused: DuckDB's TRY_CAST suppresses a cast failure, never a binder error, and
        // answering NULL for an unimplemented cast would dress a missing feature as a value.
        // The per-VALUE rule lives in try_cast_scalar because for a LIST the failure is confined
        // to the element: TRY_CAST('[1,2,X,2]' AS INT[]) is [1, 2, NULL, 2], not NULL.
        values.push(try_cast_scalar(column.value_at(i), inner_type, target))
      }
      column_from_scalars(target, values)
    }
    BTry(inner, type_) => {
      let rows = rel.row_count
      let out : Array[Scalar] = Array::make(rows, Scalar::Null)
      // Evaluate the inner expression ONE ROW AT A TIME so an error on one row does not NULL the
      // others: in test_try_filter the erroring BIGINT row must be filtered out while the NULL
      // rows remain NULL. A single-row relation reuses the ordinary evaluator instead of a
      // second per-row expression walker, which keeps TRY's value semantics identical to the
      // un-wrapped expression's.
      for i = 0; i < rows; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let columns : Array[Column] = Array::makei(rel.columns.length(), fn(c) {
          column_from_scalars(rel.types[c], [rel.columns[c].value_at(i)])
        })
        // Built as a struct rather than through Relation::from_columns: a query with no FROM
        // has no columns but still has one row, and from_columns would derive row_count 0.
        let single : Relation = {
          names: rel.names,
          types: rel.types,
          columns,
          row_count: 1,
        }
        // Only a runtime VALUE failure becomes NULL. NotSupported/Internal/Binder propagate:
        // answering NULL for an unimplemented construct would dress a missing feature as a
        // value, which is exactly what TRY_CAST already refuses to do.
        let value : Scalar? = Some(eval_bound(single, inner).value_at(0)) catch {
          EngineError::Conversion(_) => None
          EngineError::InvalidInput(_) => None
          error => raise error
        }
        match value {
          Some(v) => out[i] = v
          None => ()
        }
      }
      column_from_scalars(type_, out)
    }
    BUnary(op, operand, type_) => {
      // DuckDB refuses to negate an unsigned value even when it is zero: the result would leave
      // the type's range, and there is no negative zero in an integer type. This is a value
      // error (InvalidInput), not a missing feature.
      if op == Negate && is_unsigned_type(type_) {
        raise EngineError::InvalidInput(
          message="out of range: negation of an unsigned value",
        )
      }
      let column = eval_bound(rel, operand)
      let values : Array[Scalar] = []
      for i = 0; i < rel.row_count; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        values.push(eval_unary_scalar(op, column.value_at(i)))
      }
      column_from_scalars(type_, values)
    }
    BBinary(op, left, right, type_) => {
      // The literal check comes before either operand is evaluated. Evaluating a literal builds a
      // full column of copies -- `a > 50000` allocated 100 000 of them -- and that allocation was
      // most of the predicate's cost.
      let literal = match (left, right) {
        (_, BLiteral(Int(value), _)) => {
          let constant = arithmetic_column_int(
            op,
            eval_bound(rel, left),
            value,
            true,
            type_,
          )
          match constant {
            Some(column) => Some(column)
            None => compare_column_int(op, eval_bound(rel, left), value, true)
          }
        }
        (BLiteral(Int(value), _), _) =>
          compare_column_int(op, eval_bound(rel, right), value, false)
        _ => None
      }
      match literal {
        Some(column) => column
        None => {
          let l = eval_bound(rel, left)
          let r = eval_bound(rel, right)
          match binary_column_fast(op, l, r, type_) {
            Some(column) => column
            None => {
              let values : Array[Scalar] = []
              for i = 0; i < rel.row_count; i = i + 1 {
                if (i & 2047) == 0 {
                  check_active_cancel()
                }
                values.push(
                  eval_binary_scalar(op, l.value_at(i), r.value_at(i), type_),
                )
              }
              column_from_scalars(type_, values)
            }
          }
        }
      }
    }
    BAggregate(_, _, _, _, _, _) =>
      raise EngineError::Binder(
        message="aggregate functions are only allowed in the select list of an aggregated query",
      )
    BUnnest(_, _, _) =>
      raise EngineError::NotSupported(
        feature="unnest outside the select list",
        detail="unnest changes the NUMBER of result rows, so it is implemented only inside a select-list expression, where the projection expands rows; a predicate or an aggregate argument needs one value per row, and DuckDB rejects `unnest` there too",
      )
  }
}

///|
/// Coerce a bound expression to BOOLEAN, as DuckDB's implicit cast does in a boolean context.
///
/// DuckDB accepts any numeric value and any VARCHAR where a condition is required, and the
/// conversion is the ordinary CAST to BOOLEAN: a non-zero number is true (`WHERE 2` keeps the
/// row) and a string must be one of the BOOLEAN spellings (`WHERE 'x'` is a conversion error).
/// Requiring BOOLEAN outright refused `WHERE 1`, which is a legal query. An untyped NULL stays
/// NULL: the predicate is then NULL and no row is kept, which is what `WHERE NULL` answers.
fn coerce_to_boolean(
  bound : BoundExpr,
  context : String,
) -> BoundExpr raise EngineError {
  let ty = bound.bound_type()
  if ty == Boolean || ty == LogicalType::Null {
    return bound
  }
  if ty.is_numeric() || ty == Varchar {
    return BCast(bound, Boolean)
  }
  raise EngineError::Binder(message=context + " must be BOOLEAN")
}

///|
/// Cast operands to a common type when they differ.
///
/// Why bind-time: without it, `double_col > 1` leaves a Double and an Integer for the evaluator,
/// which coerces per row and defeats the typed columnar comparison path. Deciding once means the
/// operands share a type before execution starts.
///
/// This was attempted once and reverted: `select 1 < 2.5` failed because `2.5` binds as
/// DECIMAL(2,1), the common type was DECIMAL, and `CAST` to DECIMAL did not exist. It does now.
fn coerce_pair(
  op : BinaryOp,
  l : BoundExpr,
  r : BoundExpr,
) -> (BoundExpr, BoundExpr) {
  let lt = l.bound_type()
  let rt = r.bound_type()
  if op == And || op == Or {
    let cl = if lt == Boolean || lt == Null { l } else { BCast(l, Boolean) }
    let cr = if rt == Boolean || rt == Null { r } else { BCast(r, Boolean) }
    return (cl, cr)
  }
  if lt == rt || lt == Null || rt == Null {
    return (l, r)
  }
  // A VARIANT operand absorbs its partner for a COMPARISON: DuckDB casts the other side to
  // VARIANT and compares the two dynamically typed values (measured: 1::VARIANT = 1 is true).
  // Only the comparison operators take this rule -- arithmetic over a variant is a different,
  // unimplemented feature and is refused by name in binary_result_type rather than silently
  // turning into a variant-to-variant operator.
  let comparison = match op {
    Eq | NotEq | Lt | LtEq | Gt | GtEq => true
    _ => false
  }
  if comparison {
    if lt == LogicalType::Variant {
      return (l, BCast(r, LogicalType::Variant))
    }
    if rt == LogicalType::Variant {
      return (BCast(l, LogicalType::Variant), r)
    }
    // DuckDB compares an ARRAY with a LIST after casting the ARRAY to the LIST type (measured:
    // [1,2]::INT[2] = [1,2] is true). The cast drops only the size, and the element rule decides
    // whether the pair is comparable at all.
    match (lt, rt) {
      (Array(left_inner, _), List(right_inner)) =>
        if comparable(left_inner, right_inner) {
          return (BCast(l, rt), r)
        }
      (List(left_inner), Array(right_inner, _)) =>
        if comparable(left_inner, right_inner) {
          return (l, BCast(r, lt))
        }
      // DuckDB casts the VARCHAR side of an INTERVAL comparison to INTERVAL (measured:
      // `INTERVAL '1 day' = '1 day'` is true). The cast is the ordinary VARCHAR-to-INTERVAL
      // parse, so an unparseable text is the same conversion error it would be in a CAST.
      (Interval, Varchar) => return (l, BCast(r, Interval))
      (Varchar, Interval) => return (BCast(l, Interval), r)
      // The same rule for BIT: DuckDB casts the VARCHAR side (validating its digits).
      (Bit, Varchar) => return (l, BCast(r, Bit))
      (Varchar, Bit) => return (BCast(l, Bit), r)
      (Boolean, Varchar) => return (l, BCast(r, Boolean))
      (Varchar, Boolean) => return (BCast(l, Boolean), r)
      (Date, Varchar) => return (l, BCast(r, Date))
      (Varchar, Date) => return (BCast(l, Date), r)
      (Timestamp, Varchar) => return (l, BCast(r, Timestamp))
      (Varchar, Timestamp) => return (BCast(l, Timestamp), r)
      // An ENUM compared with a VARCHAR is compared as TEXT: DuckDB casts the ENUM to VARCHAR
      // (measured on 2.0.1: 'ok'::ENUM('sad','ok') < 'sad' is true, which the label-index order
      // would answer false). The cast renders the label.
      (Enum(_), Varchar) => return (BCast(l, Varchar), r)
      (Varchar, Enum(_)) => return (l, BCast(r, Varchar))
      (other, Varchar) if other.is_numeric() => return (l, BCast(r, other))
      (Varchar, other) if other.is_numeric() => return (BCast(l, other), r)
      // BIGNUM's floating partners, and the direction is MEASURED: a FLOAT is cast UP to BIGNUM
      // (2::BIGNUM = 1.5::FLOAT is true, which the DOUBLE direction would answer false, and a
      // BIGNUM beyond DOUBLE's range compares against a FLOAT with no error), while a DOUBLE
      // partner casts the BIGNUM down to DOUBLE (9007199254740993::BIGNUM =
      // 9007199254740992.0::DOUBLE is true, and an out-of-range BIGNUM raises the conversion
      // error the CAST itself raises). DECIMAL is not in this list: the oracle rejects it with
      // "Cannot compare values of type DECIMAL(2,1) and type BIGNUM".
      // A BIGNUM compared with a VARCHAR casts the VARCHAR side to BIGNUM: measured, '1' =
      // 1::BIGNUM is true and 'abc' = 1::BIGNUM is the conversion error the cast itself raises.
      (Bignum, Varchar) => return (l, BCast(r, Bignum))
      (Varchar, Bignum) => return (BCast(l, Bignum), r)
      (Bignum, Float) => return (l, BCast(r, Bignum))
      (Float, Bignum) => return (BCast(l, Bignum), r)
      (Bignum, Double) => return (BCast(l, Double), r)
      (Double, Bignum) => return (l, BCast(r, Double))
      _ => ()
    }
    // The pairs `comparison_common_type` names compare after casting BOTH sides to their common
    // type: the DATE / TIMESTAMP family compares at the finer resolution, and a LIST pair whose
    // element types differ compares at the common element type (text absorbs the other side).
    // Structs are deliberately not handled here -- their exact widening has its own rule below.
    match comparison_common_type(lt, rt) {
      Some(common) => return (BCast(l, common), BCast(r, common))
      None => ()
    }
  }
  // Two structs that differ only in a NULL field type compare after the narrower one adopts the
  // wider type. The cast changes no value (type_cast_is_exact), which is what makes the pair
  // comparable at all; any other struct pair falls through and the result type refuses it.
  match (lt, rt) {
    (Struct(_), Struct(_)) =>
      if type_cast_is_exact(lt, rt) {
        // The LEFT side is the narrower one, so it adopts the right's type.
        return (BCast(l, rt), r)
      } else if type_cast_is_exact(rt, lt) {
        return (l, BCast(r, lt))
      } else {
        // Two structs of DIFFERENT shape compare by casting both to the union of their fields,
        // which is DuckDB's common type for the pair (see `struct_comparison_union`). A field
        // pair with types that do not unify has no union, and the result type refuses it.
        return match comparison_common_type(lt, rt) {
          Some(common) => (BCast(l, common), BCast(r, common))
          None => (l, r)
        }
      }
    _ => ()
  }
  if !(lt.is_numeric() && rt.is_numeric()) {
    return (l, r)
  }
  // An untyped integer literal beside an UHUGEINT is bound AS UHUGEINT when it is non-negative,
  // which is DuckDB's literal rule and the reason `'340...'::UHUGEINT + 1` stays exact while
  // `1::INTEGER + 1::UHUGEINT` widens to DOUBLE.
  if lt == UHugeInt && unsigned_integer_literal(r) {
    return (l, BCast(r, UHugeInt))
  }
  if rt == UHugeInt && unsigned_integer_literal(l) {
    return (BCast(l, UHugeInt), r)
  }
  // DECIMAL arithmetic is decided by DuckDB's width/scale rule from the ORIGINAL operand
  // types, not by casting the pair to one common type; leave the operands alone. A floating
  // partner is excluded because a DECIMAL mixed with FLOAT/DOUBLE really does widen to it.
  let decimal_arithmetic = match op {
    Add | Subtract | Multiply | Modulo => true
    _ => false
  }
  if decimal_arithmetic &&
    !lt.is_floating() &&
    !rt.is_floating() &&
    (lt is Decimal(_, _) || rt is Decimal(_, _)) {
    return (l, r)
  }
  let common = match op {
    Divide =>
      if integer_division_enabled() && lt.is_integer() && rt.is_integer() {
        promote_numeric(lt, rt)
      } else if lt == Float && rt == Float {
        Float
      } else {
        (Double : LogicalType)
      }
    _ => promote_numeric(lt, rt)
  }
  let left = if lt == common { l } else { BCast(l, common) }
  let right = if rt == common { r } else { BCast(r, common) }
  (left, right)
}

///|
/// Whether a bound expression is an integer literal of any sign. The bitwise operators bind
/// such a literal as the other operand's integer type, so `1::TINYINT | 1` stays TINYINT.
fn integer_literal_bound(expr : BoundExpr) -> Bool {
  match expr {
    BLiteral(value, _) =>
      match value {
        Scalar::Int(_) => true
        Scalar::HugeInt(_) => true
        Scalar::UHugeInt(_) => true
        _ => false
      }
    _ => false
  }
}

///|
/// Whether a bound expression is an untyped, non-negative integer literal.
fn unsigned_integer_literal(expr : BoundExpr) -> Bool {
  match expr {
    BLiteral(Scalar::Int(v), type_) =>
      if v < 0L {
        false
      } else {
        match type_ {
          TinyInt | SmallInt | Integer | BigInt => true
          _ => false
        }
      }
    BLiteral(value, _) => value is UHugeInt(_)
    _ => false
  }
}

///|
/// Compare a typed column against an integer constant without materialising the constant.
///
/// Returns `None` for shapes this does not handle, so the general path still decides those.
fn compare_column_int(
  op : BinaryOp,
  column : Column,
  literal : Int64,
  literal_on_right : Bool,
) -> Column? {
  let apply = fn(left : Int64, right : Int64) -> Bool? {
    match op {
      Eq => Some(left == right)
      NotEq => Some(left != right)
      Lt => Some(left < right)
      LtEq => Some(left <= right)
      Gt => Some(left > right)
      GtEq => Some(left >= right)
      _ => None
    }
  }
  match column.kind {
    Flat(ColumnData::Int32(values)) => {
      let n = column.length
      let out = Array::makei(n, fn(_) { false })
      for i = 0; i < n; i = i + 1 {
        let cell = values[column.offset + i].to_int64()
        let verdict = if literal_on_right {
          apply(cell, literal)
        } else {
          apply(literal, cell)
        }
        match verdict {
          Some(b) => out[i] = b
          None => return None
        }
      }
      Some(
        Column::from_data_with_validity(
          Boolean,
          ColumnData::Bool(FixedArray::from_array(out)),
          window_validity(column, n),
        ),
      )
    }
    Flat(ColumnData::Int64(values)) => {
      let n = column.length
      let out = Array::makei(n, fn(_) { false })
      for i = 0; i < n; i = i + 1 {
        let cell = values[column.offset + i]
        let verdict = if literal_on_right {
          apply(cell, literal)
        } else {
          apply(literal, cell)
        }
        match verdict {
          Some(b) => out[i] = b
          None => return None
        }
      }
      Some(
        Column::from_data_with_validity(
          Boolean,
          ColumnData::Bool(FixedArray::from_array(out)),
          window_validity(column, n),
        ),
      )
    }
    _ => None
  }
}

///|
/// Apply an arithmetic operator between a typed integer column and an integer constant.
///
/// Same reason as `compare_column_int`: `a % 3` used to build a column of 100 000 threes first.
fn arithmetic_column_int(
  op : BinaryOp,
  column : Column,
  literal : Int64,
  literal_on_right : Bool,
  result_type : LogicalType,
) -> Column? raise EngineError {
  if !literal_on_right {
    // Integer subtraction, division and modulo are not commutative, and a left-hand literal is
    // rare enough that the general path can keep it.
    return None
  }
  // A TEMPORAL column is stored in the same Int32/Int64 payload as a plain integer (DATE is a day
  // count), so this constant shortcut would add the day field raw and wrap it instead of applying
  // the date rules -- DATE + 2147483647 came out as a date nobody computed. The generic path owns
  // every temporal operand.
  if is_temporal_type(column.logical_type) || is_temporal_type(result_type) {
    return None
  }
  if literal == 0L && (op == Divide || op == Modulo) {
    // Division by zero has its own error handling upstream.
    return None
  }
  match column.kind {
    Flat(ColumnData::Int32(values)) => {
      let n = column.length
      let out = Array::makei(n, fn(_) { 0 })
      for i = 0; i < n; i = i + 1 {
        if (i & 2047) == 0 {
          check_active_cancel()
        }
        let cell = values[column.offset + i].to_int64()
        // The constant path must apply the same range check as the general path: a wrapped
        // INT32 result here would be a plausible wrong value (and TRY would not see an error).
        let value = match op {
          Add => checked_add(cell, literal)
          Subtract => checked_sub(cell, literal)
          Multiply => checked_mul(cell, literal)
          Modulo => if literal == 0L { return None } else { cell % literal }
          _ => return None
        }
        out[i] = integer_range_checked(value, result_type).to_int()
      }
      Some(
        Column::from_data_with_validity(
          result_type,
          ColumnData::Int32(FixedArray::from_array(out)),
          window_validity(column, n),
        ),
      )
    }
    _ => None
  }
}

///|
/// Validity for a freshly built column of `n` rows taken from the front of `column`.
///
/// A view shares its payload validity, which is sized to the whole payload; reusing it directly
/// would read row i instead of offset + i and misalign every NULL after a slice.
fn window_validity(column : Column, n : Int32) -> ValidityBitmap {
  let validity = ValidityBitmap::new(n, true)
  for i = 0; i < n; i = i + 1 {
    if !column.validity.is_valid(column.offset + i) {
      validity.set(i, false)
    }
  }
  validity
}

///|
/// Whether evaluating this expression advances catalog state.
///
/// Two execution decisions depend on it, because both otherwise assume an expression can be
/// evaluated without changing anything: the LIMIT-over-projection rewrite would evaluate fewer
/// rows (and so advance the sequence fewer times) than the unrewritten plan, and the bounded
/// filter re-reads overlapping prefixes (and so would advance it more times than the input has
/// rows). Neither is wrong for a pure expression, and both are wrong for a volatile one.
fn BoundExpr::contains_sequence(self : BoundExpr) -> Bool {
  match self {
    BHigherOrderList(_, list, _, body, _, initial, _) => {
      let init_seq = match initial {
        Some(inner) => inner.contains_sequence()
        None => false
      }
      list.contains_sequence() || body.contains_sequence() || init_seq
    }
    BSequenceNext(_, _) | BSequenceCurrent(_, _) => true
    BExportedAggregate(inner, _) => inner.contains_sequence()
    BFinalize(inner, _) => inner.contains_sequence()
    BCombine(left, right, _) =>
      left.contains_sequence() || right.contains_sequence()
    BToAggregateState(inner, _) => inner.contains_sequence()
    BColumn(_, _) | BLiteral(_, _) => false
    BUnary(_, inner, _) => inner.contains_sequence()
    BBinary(_, left, right, _) =>
      left.contains_sequence() || right.contains_sequence()
    BCast(inner, _) | BTryCast(inner, _) => inner.contains_sequence()
    BTry(inner, _) => inner.contains_sequence()
    BIsNull(inner, _) => inner.contains_sequence()
    BIsDistinct(left, right, _) =>
      left.contains_sequence() || right.contains_sequence()
    BNullIf(left, right, _) =>
      left.contains_sequence() || right.contains_sequence()
    BCase(conditions, results, else_, _) => {
      let in_else = match else_ {
        Some(value) => value.contains_sequence()
        None => false
      }
      conditions.iter().any(fn(c) { c.contains_sequence() }) ||
      results.iter().any(fn(r) { r.contains_sequence() }) ||
      in_else
    }
    BList(elements, _) => elements.iter().any(fn(e) { e.contains_sequence() })
    BStruct(fields, _) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        value.contains_sequence()
      })
    BStructField(base, _, _) => base.contains_sequence()
    BStructInsert(base, additions, _) =>
      base.contains_sequence() ||
      additions
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        value.contains_sequence()
      })
    BVariantField(base, _, _) => base.contains_sequence()
    BCall(_, args, _) => args.iter().any(fn(a) { a.contains_sequence() })
    BUnnest(operand, _, _) => operand.contains_sequence()
    BAggregate(_, arg, extra, _, order_by, _) => {
      let in_arg = match arg {
        Some(value) => value.contains_sequence()
        None => false
      }
      let in_extra = match extra {
        Some(value) => value.contains_sequence()
        None => false
      }
      let in_order = order_by
        .iter()
        .any(fn(key) { key.bound.contains_sequence() })
      in_arg || in_extra || in_order
    }
  }
}

///|
/// Whether this expression contains a `STATS` call. A row-wise projection is safe to narrow under
/// a LIMIT, but STATS reports the statistics of its WHOLE input, so evaluating fewer rows would
/// answer different numbers: the limit pushdown and the budget-narrowed execution must not cross
/// it (the same reason `contains_sequence` stops the rewrite).
fn BoundExpr::contains_statistics(self : BoundExpr) -> Bool {
  match self {
    BCall(name, args, _) =>
      name == "stats" || args.iter().any(fn(a) { a.contains_statistics() })
    BHigherOrderList(_, list, _, body, _, initial, _) => {
      let init_contains = match initial {
        Some(inner) => inner.contains_statistics()
        None => false
      }
      list.contains_statistics() || body.contains_statistics() || init_contains
    }
    BColumn(_, _)
    | BLiteral(_, _)
    | BSequenceNext(_, _)
    | BSequenceCurrent(_, _) => false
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
    | BToAggregateState(inner, _) => inner.contains_statistics()
    BBinary(_, left, right, _)
    | BIsDistinct(left, right, _)
    | BNullIf(left, right, _)
    | BCombine(left, right, _) =>
      left.contains_statistics() || right.contains_statistics()
    BCase(conditions, results, else_, _) => {
      let in_else = match else_ {
        Some(value) => value.contains_statistics()
        None => false
      }
      conditions.iter().any(fn(c) { c.contains_statistics() }) ||
      results.iter().any(fn(r) { r.contains_statistics() }) ||
      in_else
    }
    BList(elements, _) => elements.iter().any(fn(e) { e.contains_statistics() })
    BStruct(fields, _) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        value.contains_statistics()
      })
    BStructInsert(base, additions, _) =>
      base.contains_statistics() ||
      additions
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        value.contains_statistics()
      })
    BAggregate(_, arg, extra, _, order_by, _) => {
      let in_arg = match arg {
        Some(value) => value.contains_statistics()
        None => false
      }
      let in_extra = match extra {
        Some(value) => value.contains_statistics()
        None => false
      }
      let in_order = order_by
        .iter()
        .any(fn(key) { key.bound.contains_statistics() })
      in_arg || in_extra || in_order
    }
  }
}

///|
/// The index of `name` among a struct type's fields, matched case-insensitively.
///
/// DuckDB matches identifiers case-insensitively, and a field name is an identifier for this
/// purpose: {'A': 1}.a reads the same field as .A (oracle-checked against 2.0.1). The index is
/// what the bound node stores, so execution never compares names per row.
fn struct_field_index(fields : Array[StructField], name : String) -> Int32? {
  let lower = name.to_lower()
  for i = 0; i < fields.length(); i = i + 1 {
    if fields[i].name.to_lower() == lower {
      return Some(i)
    }
  }
  None
}

///|
/// Resolve `base.field` as a STRUCT field read when `base` is a column of STRUCT type.
///
/// Answers None when `base` is not a column, or is a column of another type, so the caller can
/// report the ordinary missing-column error. A base that IS a struct but has no such field is a
/// different error -- the key is missing from a type that exists -- and it is raised here with
/// DuckDB's own wording rather than flattened into "no such column".
fn qualify_struct_field(
  schema : Schema,
  qualifier : String?,
  name : String,
) -> BoundExpr? raise EngineError {
  let base_name = match qualifier {
    Some(value) => value
    None => return None
  }
  let index = match find_in_schema(schema, base_name) {
    Some(found) => found
    None => return None
  }
  match schema.types[index] {
    // A VARIANT's field set lives in the VALUE, not in the type, so a name after the dot is
    // always a field read and never a missing-key error.
    Variant =>
      Some(
        BVariantField(
          BColumn(index, schema.types[index]),
          name,
          LogicalType::Variant,
        ),
      )
    Struct(fields) =>
      match struct_field_index(fields, name) {
        Some(field) =>
          Some(
            BStructField(
              BColumn(index, schema.types[index]),
              field,
              fields[field].type_,
            ),
          )
        None =>
          raise EngineError::Binder(
            message="Could not find key \"" + name + "\" in struct",
          )
      }
    _ => None
  }
}

///|
/// One input row's per-element relation for `list_transform` / `list_filter`.
///
/// The columns are the lambda parameters FIRST, matching the schema its body was bound against,
/// then the outer columns the parameters do not shadow, each broadcast to one row per element.
/// Rebuilding the relation per input row is what lets the body read BOTH its parameters and the
/// captured outer columns through the positional lookups the binder recorded.
fn higher_order_element_relation(
  rel : Relation,
  row : Int32,
  items : Array[Scalar],
  elem_type : LogicalType,
  param_count : Int32,
  outer_indices : Array[Int32],
) -> Relation {
  let n = items.length()
  let names : Array[String] = Array::make(param_count, "")
  let types : Array[LogicalType] = [elem_type]
  let columns : Array[Column] = [column_from_scalars(elem_type, items)]
  if param_count > 1 {
    types.push(BigInt)
    columns.push(
      column_from_scalars(
        BigInt,
        Array::makei(n, fn(j) { Scalar::Int((j + 1).to_int64()) }),
      ),
    )
  }
  for index in outer_indices {
    names.push("")
    types.push(rel.types[index])
    columns.push(
      column_from_scalars(
        rel.types[index],
        Array::make(n, rel.columns[index].value_at(row)),
      ),
    )
  }
  { names, types, columns, row_count: n, }
}

///|
/// The one-row relation for ONE step of `list_reduce`: the accumulator, the element being folded
/// in, and (when the lambda takes three parameters) the element's 1-based position.
///
/// A fold cannot be evaluated as one n-row column the way transform and filter are, because
/// each step's first parameter is the PREVIOUS step's result; this builds the single row the
/// ordinary evaluator then reads.
fn higher_order_fold_relation(
  rel : Relation,
  row : Int32,
  acc : Scalar,
  acc_type : LogicalType,
  item : Scalar,
  elem_type : LogicalType,
  index : Int32,
  param_count : Int32,
  outer_indices : Array[Int32],
) -> Relation {
  let names : Array[String] = Array::make(param_count, "")
  let types : Array[LogicalType] = [acc_type, elem_type]
  let columns : Array[Column] = [
    column_from_scalars(acc_type, [acc]),
    column_from_scalars(elem_type, [item]),
  ]
  if param_count > 2 {
    types.push(BigInt)
    columns.push(column_from_scalars(BigInt, [Scalar::Int(index.to_int64())]))
  }
  for outer in outer_indices {
    names.push("")
    types.push(rel.types[outer])
    columns.push(
      column_from_scalars(rel.types[outer], [rel.columns[outer].value_at(row)]),
    )
  }
  { names, types, columns, row_count: 1, }
}

///|
/// Rewrite a quantified comparison over a LIST into the call the evaluator answers, or `None`
/// when the expression is not one.
///
/// Measured on 2.0.1: `2 = ANY([1,2,3])` is TRUE, `4 = ANY([1,2,NULL])` is NULL (a NULL element
/// with no match), `4 = ANY([])` is FALSE, and `4 = ANY(NULL::INT[])` is FALSE as well -- a NULL
/// LIST is not a NULL answer here, so this is not `list_contains`, which answers FALSE for a NULL
/// element. `<> ALL` is that rule negated, which keeps the same three-valued result. Every other
/// operator/quantifier pair is refused by name instead of being answered with one of these.
fn quantified_list_comparison(
  op : BinaryOp,
  left : Expr,
  right : Expr,
) -> Expr? raise EngineError {
  let (word, list) = match right {
    Call(name~, args~, named~) =>
      if named.length() == 0 && args.length() == 1 {
        match name.to_lower() {
          "any" | "some" | "all" => (name.to_lower(), Some(args[0]))
          _ => ("", None)
        }
      } else {
        ("", None)
      }
    _ => ("", None)
  }
  match list {
    Some(list_expr) =>
      match (word, op) {
        ("any", Eq) | ("some", Eq) =>
          Some(quantified_any_eq_call(list_expr, left))
        ("all", NotEq) =>
          Some(Unary(op=Not, operand=quantified_any_eq_call(list_expr, left)))
        (_, _) =>
          raise EngineError::NotSupported(
            feature="quantified comparison " +
              comparison_operator_symbol(op) +
              " " +
              word.to_upper() +
              "(<list>)",
            detail="this engine implements the equality quantifiers (= ANY, = SOME and <> ALL) over a LIST; the other operator/quantifier pairs need a three-valued rule that was not measured",
          )
      }
    None => None
  }
}

///|
/// The internal call `expr = ANY(list)` is answered with.
fn quantified_any_eq_call(list : Expr, probe : Expr) -> Expr {
  Call(name="quantified_any_eq", args=[list, probe], named=[])
}

///|
/// The symbol of a comparison operator, used only in the quantified-comparison refusal below.
fn comparison_operator_symbol(op : BinaryOp) -> String {
  match op {
    Eq => "="
    NotEq => "<>"
    Lt => "<"
    LtEq => "<="
    Gt => ">"
    GtEq => ">="
    _ => "?"
  }
}
