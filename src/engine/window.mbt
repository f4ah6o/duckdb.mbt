///|
/// One window call lifted out of a select list, with its clauses still AST.
///
/// Why a separate type rather than the `Expr::Window` node: the node is the user's syntax, this
/// is what the planner carries to the operator once names are resolved. Lifting happens before
/// anything is bound, so the select list that remains refers to a placeholder column and binds
/// like any other projection.
pub(all) struct WindowCall {
  func : WindowFunc
  arg : Expr?
  /// `regr_count(x, y)`'s SECOND argument, when written. It is evaluated per input row as the
  /// frame aggregate's `key` column, exactly as the grouped aggregate path uses it.
  extra : Expr?
  /// Whether the aggregate call wrote DISTINCT; applied per frame.
  distinct : Bool
  /// The aggregate's own `ORDER BY`: it orders this frame's rows for the aggregate, and has
  /// nothing to do with the window's `order_by` below.
  aggregate_order_by : Array[OrderKey]
  filter : Expr?
  partition_by : Array[Expr]
  order_by : Array[OrderKey]
  frame : WindowFrame?
  /// `lag`/`lead`'s per-row offset expression, when written.
  offset : Expr?
  /// `lag`/`lead`'s per-row out-of-partition default, when written.
  default_value : Expr?
}

///|
/// One window call bound against its input schema.
///
/// The clauses stay SEPARATE FIELDS -- partition, ordering, frame, filter -- because each has
/// its own rule and its own refusal. Collapsing them into one "spec" blob during binding is how
/// a frame ends up being applied to the wrong rows without anything to point at.
pub(all) struct WindowSpec {
  func : WindowFunc
  arg : BoundExpr?
  /// The bound form of `WindowCall::extra`: the second value of a two-argument aggregate
  /// (`regr_count`'s pair), read per frame row by the aggregate executor.
  extra : BoundExpr?
  /// DISTINCT inside the window aggregate: dedupe the frame's rows by the argument's value
  /// before the aggregate reads them (NULL values are not values a DISTINCT aggregate counts).
  distinct : Bool
  /// The aggregate's own `ORDER BY`, already bound to whole columns: the frame's rows are
  /// sorted by these before the aggregate reads them, for the aggregates whose answer depends
  /// on the order (`list` above all).
  aggregate_order_by : Array[PlanSortKey]
  filter : BoundExpr?
  /// The expressions that decide which rows share a window. Empty means one window over the
  /// whole input, which is the same code path with one partition.
  partition_by : Array[BoundExpr]
  order_by : Array[PlanSortKey]
  frame : WindowFrame?
  out_type : LogicalType
  offset : BoundExpr?
  default_value : BoundExpr?
}

///|
/// The placeholder column name the k-th window call is lifted into.
///
/// The leading underscores keep it out of reach of a user-written identifier, the same way
/// `aggregate_placeholder` does for a lifted aggregate.
fn window_placeholder(index : Int32) -> String {
  "__window_" + index.to_string()
}

///|
/// The SQL name of an aggregate, for refusals only.
///
/// Used to name the function the user actually wrote: `arg_max(x, y) OVER (...)` must say
/// `arg_max`, not "an aggregate".
fn aggregate_sql_name(func : AggFunc) -> String {
  match func {
    AggFunc::Count => "count"
    AggFunc::Sum => "sum"
    AggFunc::Min => "min"
    AggFunc::Max => "max"
    AggFunc::Avg => "avg"
    AggFunc::MinN(_) => "min(v, n)"
    AggFunc::MaxN(_) => "max(v, n)"
    AggFunc::QuantileCont(_) => "quantile_cont"
    AggFunc::QuantileContList(_) => "percentile_cont"
    AggFunc::QuantileDisc(_) => "percentile_disc"
    AggFunc::QuantileDiscList(_) => "percentile_disc"
    AggFunc::ApproxQuantile(_) => "approx_quantile"
    AggFunc::ApproxQuantileList(_) => "approx_quantile"
    AggFunc::ArgMax => "arg_max"
    AggFunc::ArgMin => "arg_min"
    AggFunc::ArgMaxN(_) => "arg_max(v, k, n)"
    AggFunc::ArgMinN(_) => "arg_min(v, k, n)"
    AggFunc::ArgMaxNullsLast => "arg_max_nulls_last"
    AggFunc::ArgMinNullsLast => "arg_min_nulls_last"
    AggFunc::ArgMaxNullsLastN(_) => "arg_max_nulls_last(v, k, n)"
    AggFunc::ArgMinNullsLastN(_) => "arg_min_nulls_last(v, k, n)"
    AggFunc::ApproxTopK => "approx_top_k"
    AggFunc::List => "list"
    AggFunc::BitstringAgg => "bitstring_agg"
    AggFunc::StddevSamp => "stddev_samp"
    AggFunc::BitwiseAnd => "bit_and"
    AggFunc::BitwiseOr => "bit_or"
    AggFunc::BitwiseXor => "bit_xor"
    AggFunc::BoolAnd => "bool_and"
    AggFunc::BoolOr => "bool_or"
    AggFunc::StddevPop => "stddev_pop"
    AggFunc::CovarPop => "covar_pop"
    AggFunc::CovarSamp => "covar_samp"
    AggFunc::RegrCount => "regr_count"
    AggFunc::VarPop => "var_pop"
    AggFunc::VarSamp => "var_samp"
    AggFunc::Sem => "sem"
    AggFunc::RegrAvgX => "regr_avgx"
    AggFunc::RegrAvgY => "regr_avgy"
    AggFunc::RegrSxx => "regr_sxx"
    AggFunc::RegrSyy => "regr_syy"
    AggFunc::RegrSxy => "regr_sxy"
    AggFunc::RegrSlope => "regr_slope"
    AggFunc::RegrIntercept => "regr_intercept"
    AggFunc::RegrR2 => "regr_r2"
    AggFunc::Corr => "corr"
    AggFunc::Kurtosis => "kurtosis"
    AggFunc::KurtosisPop => "kurtosis_pop"
    AggFunc::Skewness => "skewness"
    AggFunc::DecimalAverage => "decimal_average"
    AggFunc::AnyValue => "any_value"
    AggFunc::Mode => "mode"
    AggFunc::Entropy => "entropy"
    AggFunc::Fsum => "fsum"
    AggFunc::Favg => "favg"
    AggFunc::Product => "product"
    AggFunc::Geomean => "geomean"
    AggFunc::Histogram => "histogram"
    AggFunc::First => "first"
    AggFunc::Last => "last"
    AggFunc::Lttb(_) => "lttb"
    AggFunc::CombineAggr => "combine_aggr"
  }
}

///|
/// Whether an expression contains a window call.
fn contains_window(expr : Expr) -> Bool {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => false
    InSubquery(..) => false
    ArraySubquery(..) => false
    UnpackStar(..) => false
    Lambda(body~, ..) => contains_window(body)
    ExportState(expr~) => contains_window(expr)
    Window(..) => true
    Unary(operand~, ..) => contains_window(operand)
    Binary(left~, right~, ..) => contains_window(left) || contains_window(right)
    Cast(expr~, ..) | TryCast(expr~, ..) => contains_window(expr)
    IsNull(expr~, ..) => contains_window(expr)
    IsDistinct(expr~, other~, ..) =>
      contains_window(expr) || contains_window(other)
    Call(args~, named~, ..) =>
      args.iter().any(fn(a) { contains_window(a) }) ||
      named
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        contains_window(value)
      })
    Case(conditions~, results~, else_~) => {
      let in_else = match else_ {
        Some(value) => contains_window(value)
        None => false
      }
      conditions.iter().any(fn(c) { contains_window(c) }) ||
      results.iter().any(fn(r) { contains_window(r) }) ||
      in_else
    }
    ListLiteral(elements~) => elements.iter().any(fn(e) { contains_window(e) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        contains_window(value)
      })
    FieldAccess(expr~, ..) => contains_window(expr)
    Unnest(operand~, ..) => contains_window(operand)
    Aggregate(arg~, extra~, order_by~, filter~, ..) => {
      let in_arg = match arg {
        Some(inner) => contains_window(inner)
        None => false
      }
      let in_extra = match extra {
        Some(inner) => contains_window(inner)
        None => false
      }
      let in_filter = match filter {
        Some(inner) => contains_window(inner)
        None => false
      }
      in_arg ||
      in_extra ||
      in_filter ||
      order_by.iter().any(fn(key) { contains_window(key.expr) })
    }
    Literal(..) | Column(..) | SequenceCall(..) => false
  }
}

///|
/// Whether any select-list item contains a window call.
fn items_have_window(items : Array[SelectItem]) -> Bool {
  for item in items {
    match item {
      Star | StarExpr(..) => ()
      Item(expr~, ..) => if contains_window(expr) { return true }
    }
  }
  false
}

///|
/// Rewrite a select list so that every window call becomes a placeholder column reference.
///
/// `found` collects the calls in first-appearance order, which is also the order of the columns
/// the window operator appends. This is the same interface as `lift_aggregates`: the operator
/// computes the values, and the enclosing expression keeps running through the ordinary
/// evaluator over a relation that now has those columns.
fn lift_windows(
  items : Array[SelectItem],
  found : Array[WindowCall],
) -> Array[SelectItem] {
  items.map(fn(item) {
    match item {
      Star | StarExpr(..) => item
      Item(expr~, as_name~) =>
        Item(expr=lift_window_expr(expr, found), as_name~)
    }
  })
}

///|
/// Resolve a QUALIFY predicate into the scope the post-window filter binds against.
///
/// The clause is evaluated over the WINDOW output, so two rewrites belong here:
///
/// - every window call IN the predicate joins the window stage (measured on 2.0.1:
///   `... QUALIFY row_number() OVER () > 3` is accepted), which appends it to the same
///   `window_calls` list the select list already populated, so the placeholder columns stay
///   contiguous with the ones the projection reads;
/// - select-list aliases stand for their expressions, since DuckDB accepts
///   `... QUALIFY rn > 1` beside `row_number() OVER () AS rn`. An alias that is shadowed by an
///   INPUT column loses: measured on 2.0.1, `SELECT i + 10 AS i ... QUALIFY i = 12` filters on
///   the input `i` and answers no rows, so the alias list skips a name the source already has.
///
/// `items` are the POST-LIFT items, so an alias that names a window call maps to the window
/// placeholder column, which is exactly the column the filter must read.
fn resolve_qualify_predicate(
  predicate : Expr,
  items : Array[SelectItem],
  source_names : Array[String],
  window_calls : Array[WindowCall],
) -> Expr {
  let lifted = lift_window_expr(predicate, window_calls)
  let aliases : Array[(String, Expr)] = []
  for item in items {
    match item {
      Star | StarExpr(..) => ()
      Item(expr~, as_name~) =>
        match as_name {
          Some(output_name) => {
            let target = output_name.to_lower()
            let mut shadowed = false
            for source_name in source_names {
              if source_name.to_lower() == target {
                shadowed = true
              }
            }
            if !shadowed {
              aliases.push((output_name, expr))
            }
          }
          None => ()
        }
    }
  }
  substitute_select_aliases(lifted, aliases)
}

///|
/// Rewrite one expression: every window call in it becomes a placeholder column.
fn lift_window_expr(expr : Expr, found : Array[WindowCall]) -> Expr {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    UnpackStar(..) => expr
    // A lambda body is left untouched so a window inside it keeps its named refusal.
    Lambda(..) => expr
    ExportState(expr~) => ExportState(expr=lift_window_expr(expr, found))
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
      ..
    ) => {
      found.push({
        func,
        arg,
        extra,
        filter,
        distinct,
        aggregate_order_by,
        partition_by,
        order_by,
        frame,
        offset,
        default_value,
      })
      Column(name=window_placeholder(found.length() - 1), qualifier=None)
    }
    Unary(op~, operand~) => Unary(op~, operand=lift_window_expr(operand, found))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=lift_window_expr(left, found),
        right=lift_window_expr(right, found),
      )
    Cast(expr~, target~) => Cast(expr=lift_window_expr(expr, found), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=lift_window_expr(expr, found), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=lift_window_expr(expr, found), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=lift_window_expr(expr, found),
        other=lift_window_expr(other, found),
        negated~,
      )
    Call(name~, args~, named~) =>
      Call(
        name~,
        args=args.map(fn(a) { lift_window_expr(a, found) }),
        named=named.map(fn(entry) {
          let (field_name, value) = entry
          (field_name, lift_window_expr(value, found))
        }),
      )
    Case(conditions~, results~, else_~) => {
      let lifted_else = match else_ {
        Some(value) => Some(lift_window_expr(value, found))
        None => None
      }
      Case(
        conditions=conditions.map(fn(c) { lift_window_expr(c, found) }),
        results=results.map(fn(r) { lift_window_expr(r, found) }),
        else_=lifted_else,
      )
    }
    ListLiteral(elements~) =>
      ListLiteral(elements=elements.map(fn(e) { lift_window_expr(e, found) }))
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(fn(field) {
          let (name, value) = field
          (name, lift_window_expr(value, found))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=lift_window_expr(expr, found), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(operand=lift_window_expr(operand, found), recursive~, max_depth~)
    Aggregate(func~, arg~, extra~, distinct~, order_by~, filter~) => {
      let lifted_arg = match arg {
        Some(inner) => Some(lift_window_expr(inner, found))
        None => None
      }
      let lifted_extra = match extra {
        Some(inner) => Some(lift_window_expr(inner, found))
        None => None
      }
      let lifted_filter = match filter {
        Some(inner) => Some(lift_window_expr(inner, found))
        None => None
      }
      let lifted_order : Array[OrderKey] = []
      for key in order_by {
        lifted_order.push({
          expr: lift_window_expr(key.expr, found),
          descending: key.descending,
          nulls_first: key.nulls_first,
        })
      }
      Aggregate(
        func~,
        arg=lifted_arg,
        extra=lifted_extra,
        distinct~,
        filter=lifted_filter,
        order_by=lifted_order,
      )
    }
    Literal(..) | Column(..) | SequenceCall(..) => expr
  }
}

///|
/// The column names the window operator appends.
fn window_names(specs : Array[WindowSpec]) -> Array[String] {
  Array::makei(specs.length(), fn(i) { window_placeholder(i) })
}

///|
/// The column types the window operator appends.
fn window_types(specs : Array[WindowSpec]) -> Array[LogicalType] {
  specs.map(fn(spec) { spec.out_type })
}

///|
/// Bind every lifted window call against the input schema.
///
/// Raises before execution, so an unknown column in a window's PARTITION BY or ORDER BY is
/// reported with the other binder errors rather than halfway through the operator.
fn bind_windows(
  schema : Schema,
  calls : Array[WindowCall],
) -> Array[WindowSpec] raise EngineError {
  let specs : Array[WindowSpec] = []
  for call in calls {
    specs.push(bind_window(schema, call))
  }
  specs
}

///|
/// Bind one window call, refusing by name every part this engine cannot compute correctly.
fn bind_window(
  schema : Schema,
  call : WindowCall,
) -> WindowSpec raise EngineError {
  // PARTITION BY: each expression decides which rows share a window. Bound against the INPUT
  // schema, like the ordering keys, because a window is computed before the select list exists.
  let partition_by : Array[BoundExpr] = []
  for expr in call.partition_by {
    // An explicit COLLATE in a window key would be consumed by the binder before the session
    // default is applied, so the two collations cannot be composed here; refuse by name.
    if session_default_collation() is Some(_) &&
      collation_name_of(expr) is Some(_) {
      raise EngineError::NotSupported(
        feature="explicit COLLATE in a window key under SET default_collation",
        detail="the explicit collation and the session default would both apply to one PARTITION BY or ORDER BY key; this engine will not silently apply one or combine both",
      )
    }
    partition_by.push(
      default_collation_bound(Some(expr), bind_expr(schema, expr)),
    )
  }
  let order_by : Array[PlanSortKey] = []
  for key in call.order_by {
    if session_default_collation() is Some(_) &&
      collation_name_of(key.expr) is Some(_) {
      raise EngineError::NotSupported(
        feature="explicit COLLATE in a window key under SET default_collation",
        detail="the explicit collation and the session default would both apply to one PARTITION BY or ORDER BY key; this engine will not silently apply one or combine both",
      )
    }
    order_by.push({
      // PARTITION BY and ORDER BY decide which rows share a window and their order; under a
      // session default collation both must compare the normalised text.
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
  // The frame is carried as written. Ranking functions (row_number, ntile, the rank family,
  // lag/lead and fill) ignore it by definition -- DuckDB accepts any frame there and answers the
  // same value, which was checked against 2.0.1 -- so validation belongs to the aggregate branch,
  // the only reader of a frame.
  let frame : WindowFrame? = call.frame
  match call.func {
    WindowFunc::RowNumber => {
      require_window_order(order_by, "row_number")
      if call.arg is Some(_) {
        raise EngineError::Binder(message="row_number() takes no arguments")
      }
      {
        func: WindowFunc::RowNumber,
        arg: None,
        extra: None,
        distinct: false,
        aggregate_order_by: [],
        filter: None,
        partition_by,
        order_by,
        // The frame is carried but never read for row_number: SQL defines a rank over the
        // ordering alone, and DuckDB answers a framed row_number exactly as an unframed one.
        frame,
        // DuckDB's row_number is BIGINT, and the corpus compares it as one.
        out_type: BigInt,
        offset: None,
        default_value: None,
      }
    }
    WindowFunc::Ntile => {
      require_window_order(order_by, "ntile")
      let bound_arg = match call.arg {
        Some(inner) => bind_expr(schema, inner)
        None =>
          raise EngineError::Binder(message="ntile() requires an argument")
      }
      // DuckDB has one ntile signature, ntile(BIGINT); integer literals and columns widen to it
      // exactly. A DECIMAL, DOUBLE or VARCHAR argument would need a cast rule this engine does
      // not implement, so it is refused by name instead of guessed at.
      match bound_arg.bound_type() {
        Null | TinyInt | SmallInt | Integer | BigInt => ()
        other =>
          raise EngineError::NotSupported(
            feature="ntile with a non-integer argument",
            detail="ntile takes DuckDB's BIGINT bucket count; this engine accepts the integer types and NULL, and refuses " +
              other.sql_name() +
              " rather than inventing a cast",
          )
      }
      match call.filter {
        Some(_) =>
          raise EngineError::NotSupported(
            feature="FILTER on ntile()",
            detail="ntile reads no rows, so a FILTER has nothing to exclude from it",
          )
        None => ()
      }
      {
        func: WindowFunc::Ntile,
        arg: Some(bound_arg),
        extra: None,
        distinct: false,
        aggregate_order_by: [],
        filter: None,
        partition_by,
        order_by,
        // Carried but never read: a bucket number cannot depend on which neighbours a frame
        // would have included, so a written frame is ignored exactly as DuckDB ignores it.
        frame,
        // DuckDB's ntile is BIGINT, and the corpus compares it as one.
        out_type: BigInt,
        offset: None,
        default_value: None,
      }
    }
    WindowFunc::Rank | WindowFunc::DenseRank =>
      bind_rank_window(call, partition_by, order_by, frame, BigInt)
    WindowFunc::PercentRank | WindowFunc::CumeDist =>
      bind_rank_window(call, partition_by, order_by, frame, Double)
    WindowFunc::Lag | WindowFunc::Lead => {
      let name = match call.func {
        WindowFunc::Lag => "lag"
        _ => "lead"
      }
      require_window_order(order_by, name)
      let bound_arg = match call.arg {
        Some(inner) => bind_expr(schema, inner)
        None =>
          raise EngineError::Binder(message=name + "() requires an argument")
      }
      let bound_offset = match call.offset {
        Some(inner) => Some(bind_expr(schema, inner))
        None => None
      }
      let bound_default = match call.default_value {
        Some(inner) => Some(bind_expr(schema, inner))
        None => None
      }
      match call.filter {
        Some(_) =>
          raise EngineError::Binder(
            message="FILTER is not implemented for the window function \"" +
              name +
              "\"",
          )
        None => ()
      }
      // The result type is the argument's own type, as DuckDB's lag/lead keep it: the default
      // is CAST to that type rather than widening the column.
      {
        func: call.func,
        arg: Some(bound_arg),
        extra: None,
        distinct: false,
        aggregate_order_by: [],
        filter: None,
        partition_by,
        order_by,
        frame,
        out_type: bound_arg.bound_type(),
        offset: bound_offset,
        default_value: bound_default,
      }
    }
    WindowFunc::Fill => {
      // DuckDB's FILL needs exactly one ORDER BY expression, because that value is the x
      // coordinate of the interpolation; zero or two is a binder error there too.
      if order_by.length() != 1 {
        raise EngineError::Binder(
          message="FILL functions must have only one ORDER BY expression",
        )
      }
      // Both the value and the ordering must support subtraction. DuckDB refuses the types that
      // do not with a binder error; the types it DOES support but this engine does not are
      // refused by name here, so nothing is approximated.
      let order_type = order_by[0].bound.bound_type()
      check_fill_type(order_type, "FILL ordering")
      let bound_arg = match call.arg {
        Some(inner) => bind_expr(schema, inner)
        None => raise EngineError::Binder(message="fill() requires an argument")
      }
      let value_type = bound_arg.bound_type()
      check_fill_type(value_type, "FILL argument")
      {
        func: WindowFunc::Fill,
        arg: Some(bound_arg),
        extra: None,
        distinct: false,
        aggregate_order_by: [],
        filter: None,
        partition_by,
        order_by,
        // The frame is carried but ignored: FILL scans the whole partition between the anchors,
        // which is what DuckDB answers for any frame written (checked against 2.0.1).
        frame,
        out_type: value_type,
        offset: None,
        default_value: None,
      }
    }
    WindowFunc::FrameAggregate(func) => {
      // lttb's frame aggregate would need its SECOND argument per frame, and the window
      // executor evaluates a frame with one argument column only; refusing by name keeps the
      // missing axis from becoming a wrong selection.
      let is_lttb = match func {
        AggFunc::Lttb(_) => true
        _ => false
      }
      if is_lttb {
        raise EngineError::NotSupported(
          feature="lttb in a window",
          detail="lttb downsamples the points of a whole group and needs both axes of each point; the window frame executor carries one argument column per frame, so the second axis has no value here",
        )
      }
      // The two-argument aggregates whose window form this engine implements are `regr_count`
      // and the statistics pair family (`corr`, `regr_avgx`...`regr_sxy`). Their second value is
      // `extra`, evaluated per input row exactly as the grouped path's key column. Only the
      // WHOLE-PARTITION default frame is measured (2.0.1 over the corpus's aggr table: every row
      // of a partition answers the same value), so an ORDER BY or a written frame keeps a NAMED
      // refusal instead of answering an interval whose pair selection has not been derived.
      let bound_extra = match call.extra {
        Some(inner) => {
          if func != AggFunc::RegrCount &&
            !(is_statistics_aggregate(func) && statistics_two_argument(func)) {
            raise EngineError::NotSupported(
              feature="a two-argument aggregate as a window function",
              detail="only the one-argument aggregates and regr_count/corr/regr_* are implemented over a window",
            )
          }
          if order_by.length() > 0 || call.frame is Some(_) {
            raise EngineError::NotSupported(
              feature="a two-argument aggregate over an ordered or framed window",
              detail="regr_count and the statistics pair aggregates are answered only over the whole-partition default frame; an ORDER BY or a written frame changes which pairs a row's frame holds, and that rule is not implemented here",
            )
          }
          Some(bind_expr(schema, inner))
        }
        None => None
      }
      // A window aggregate with an ORDER BY gets DuckDB's default frame:
      // RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, whose END is the end of the current
      // row's PEER GROUP -- the rows equal on the window's ORDER BY. That ONE interval is
      // implemented exactly (see `refuse_unimplemented_frame` and `window_peer_groups`), so the
      // default is answered rather than approximated with ROWS arithmetic, which would include
      // or exclude tied rows the user never asked about.
      //
      // WITHOUT an ORDER BY every row is a peer, so the same default frame is the WHOLE
      // partition. That is one interval with no order-dependent edge, so it is answered; a
      // written frame is refused there because it would count rows in an arbitrary scan order.
      let declared = match (order_by.length(), frame) {
        (0, None) =>
          {
            mode: WindowFrameMode::Rows,
            start: FrameBound::UnboundedPreceding,
            end: FrameBound::UnboundedFollowing,
            exclusion: WindowExclusion::NoOthers,
          }
        (0, Some(_)) =>
          raise EngineError::NotSupported(
            feature="a window aggregate with a frame but no ORDER BY",
            detail="a frame counts rows around the current one, and without an ORDER BY that order is whatever the scan returned; only the whole-partition default frame, written as OVER (), is answered here",
          )
        (_, Some(value)) => value
        (_, None) =>
          {
            mode: WindowFrameMode::Range,
            start: FrameBound::UnboundedPreceding,
            end: FrameBound::CurrentRow,
            exclusion: WindowExclusion::NoOthers,
          }
      }
      // The frame is validated once, here: an unimplemented mode or exclusion is refused by name
      // before any row is read, and a frame that survives is one the executor can turn into a
      // position range.
      let frame = refuse_unimplemented_frame(declared)
      // An aggregate inside a window aggregate would have to be computed per frame row, which
      // is a second level of aggregation this operator does not have.
      match call.arg {
        Some(inner) =>
          if contains_aggregate(inner) {
            raise EngineError::NotSupported(
              feature="an aggregate inside a window aggregate",
              detail="the window's argument is evaluated per input row; an aggregate there would need one more level of grouping",
            )
          }
        None => ()
      }
      // `count(*)` is the only supported aggregate without an argument.
      if call.arg is None && func != AggFunc::Count {
        raise EngineError::Binder(
          message="this window aggregate requires an argument",
        )
      }
      let bound_arg = match call.arg {
        Some(inner) => Some(bind_expr(schema, inner))
        None => None
      }
      // DuckDB resolves an aggregate's argument against the same overload set whether the call
      // is grouped or windowed, so a type the plain aggregate rejects is a Binder error here
      // too. Without this check `product('x') OVER ()` answered NULL while the plain
      // `product('x')` was refused, which is a value no computation produced.
      match bound_arg {
        Some(bound) => check_aggregate_argument_type(func, bound.bound_type())
        None => ()
      }
      match bound_extra {
        Some(bound) => check_aggregate_argument_type(func, bound.bound_type())
        None => ()
      }
      let bound_filter = match call.filter {
        Some(predicate) => {
          let bound = bind_expr(schema, predicate)
          // The same coercion a WHERE condition gets, and the same one the plain aggregate's
          // FILTER gets: DuckDB accepts an INTEGER here and treats non-zero as TRUE (measured
          // on 2.0.1: `count(*) FILTER (WHERE 0) OVER ()` is 0 and `WHERE 1` keeps the row),
          // and a VARCHAR must spell a BOOLEAN.
          Some(coerce_to_boolean(bound, "FILTER condition"))
        }
        None => None
      }
      // DISTINCT inside a window aggregate applies to the FRAME, not to the partition: the
      // executor deduplicates the frame's rows by the argument's value before the aggregate
      // reads them. The rules below are the grouped path's, restated here because a window
      // aggregate binds through this arm instead of `bind_aggregate`:
      //   * `DISTINCT *` is DuckDB's Binder error;
      //   * an ORDER BY combined with DISTINCT is only defined when the order IS the argument
      //     (DuckDB's own "In a DISTINCT aggregate, ORDER BY expressions must appear in the
      //     argument list"), which is what `list(DISTINCT x ORDER BY x)` needs;
      //   * `list(DISTINCT x)` WITHOUT an order is DuckDB's hash-table order, which this engine
      //     refuses by name rather than reproduce;
      //   * DISTINCT over a two-argument aggregate would have to dedupe by the PAIR, which this
      //     engine has not measured, so `regr_count(DISTINCT ...)` keeps a named refusal.
      if call.distinct {
        if call.arg is None {
          raise EngineError::Binder(
            message="DISTINCT is not supported with *, supply a column",
          )
        }
        if func == AggFunc::RegrCount ||
          (is_statistics_aggregate(func) && statistics_two_argument(func)) {
          raise EngineError::NotSupported(
            feature="DISTINCT inside regr_count over a window",
            detail="a two-argument window aggregate deduplicates by its whole argument pair, a rule this engine has not measured; only one-argument frame aggregates accept DISTINCT here",
          )
        }
        if call.aggregate_order_by.length() > 0 {
          if func != AggFunc::List {
            raise EngineError::NotSupported(
              feature="DISTINCT with an aggregate ORDER BY",
              detail="DISTINCT keeps rows by value in frame order; an aggregate ORDER BY would need a second order, and this engine will not silently drop one",
            )
          }
          if !aggregate_order_by_is_argument(call.arg, call.aggregate_order_by) {
            raise EngineError::Binder(
              message="In a DISTINCT aggregate, ORDER BY expressions must appear in the argument list",
            )
          }
        } else if func == AggFunc::List {
          raise EngineError::NotSupported(
            feature="list(DISTINCT x)",
            detail="DuckDB returns the distinct values in its hash table's order, which is an artifact of that table rather than a defined ordering; with an aggregate ORDER BY the order is defined and that form is implemented",
          )
        }
      }
      // The aggregate's own ORDER BY is bound against the input schema like the window's, and
      // honoured by the executor: the frame's rows are sorted by these keys before the
      // aggregate reads them. `bind_aggregate_order_by` is the same function the grouped path
      // uses, so the two paths accept and refuse the same clauses.
      let aggregate_order_by = bind_aggregate_order_by(
        schema,
        func,
        call.aggregate_order_by,
      )
      // The result type is the aggregate's own rule, shared with the grouped path: `count` is
      // BIGINT, `sum` over an integer is HUGEINT, `avg` is DOUBLE. A second switch here is what
      // once made quantile_cont return a value its declared type could not hold.
      let out_type = aggregate_result_type_from(
        func,
        match bound_arg {
          Some(inner) => Some(inner.bound_type())
          None => None
        },
      )
      {
        func: WindowFunc::FrameAggregate(func),
        arg: bound_arg,
        extra: bound_extra,
        distinct: call.distinct,
        aggregate_order_by,
        filter: bound_filter,
        partition_by,
        order_by,
        frame: Some(frame),
        out_type,
        offset: None,
        default_value: None,
      }
    }
  }
}

///|
/// Refuse a window function whose answer would follow an arbitrary row order.
///
/// `row_number`, `ntile` and `lag`/`lead` step through the partition in the window's order. With
/// no ORDER BY that order is "whatever the scan returned", which is a property of the execution,
/// not a rule the answer can be stated in, so the refusal is by name. `rank` and the frame
/// aggregates do not need this: without an ORDER BY all rows are peers, and the whole-partition
/// default frame is one interval.
fn require_window_order(
  order_by : Array[PlanSortKey],
  name : String,
) -> Unit raise EngineError {
  if order_by.length() == 0 {
    raise EngineError::NotSupported(
      feature="a window function without ORDER BY",
      detail=name +
        "() steps through the window's order, and without an explicit ORDER BY that order is whatever the scan returned; this engine refuses rather than numbering an arbitrary order",
    )
  }
}

///|
/// The SQL name of a ranking function, for a refusal message.
fn rank_sql_name(func : WindowFunc) -> String {
  match func {
    WindowFunc::Rank => "rank"
    WindowFunc::DenseRank => "dense_rank"
    WindowFunc::PercentRank => "percent_rank"
    WindowFunc::CumeDist => "cume_dist"
    _ => "rank"
  }
}

///|
/// Bind a ranking call: no argument, no FILTER, no frame reading, and the type its function
/// returns. Shared by the four ranking functions, which differ only in the rule the executor
/// applies and in whether the answer is BIGINT (rank, dense_rank) or DOUBLE (the two ratios).
fn bind_rank_window(
  call : WindowCall,
  partition_by : Array[BoundExpr],
  order_by : Array[PlanSortKey],
  frame : WindowFrame?,
  out_type : LogicalType,
) -> WindowSpec raise EngineError {
  if call.arg is Some(_) {
    raise EngineError::Binder(
      message=rank_sql_name(call.func) + "() takes no arguments",
    )
  }
  if call.offset is Some(_) || call.default_value is Some(_) {
    raise EngineError::Binder(
      message=rank_sql_name(call.func) + "() takes no offsets or defaults",
    )
  }
  match call.filter {
    Some(_) =>
      raise EngineError::Binder(
        message="FILTER is not implemented for the window function \"" +
          rank_sql_name(call.func) +
          "\"",
      )
    None => ()
  }
  {
    func: call.func,
    arg: None,
    extra: None,
    distinct: false,
    aggregate_order_by: [],
    filter: None,
    partition_by,
    order_by,
    frame,
    out_type,
    offset: None,
    default_value: None,
  }
}

///|
/// Whether `fill` can interpolate over this type, and a named refusal when it cannot.
///
/// DuckDB's rule is "numeric, or temporal except TIME WITH TIME ZONE", and it raises a binder
/// error for anything else ("FILL argument must support subtraction"). This engine implements
/// the signed integers, HUGEINT, FLOAT and DOUBLE; the numeric and temporal types it does NOT
/// implement are refused by name rather than interpolated through a rule it has not derived.
fn check_fill_type(ty : LogicalType, what : String) -> Unit raise EngineError {
  match ty {
    TinyInt | SmallInt | Integer | BigInt | HugeInt | Float | Double => ()
    // Not numeric and not temporal: DuckDB rejects these too, as a binder error.
    Null
    | Boolean
    | Varchar
    | Blob
    | Interval
    | Bit
    | Bignum
    | Uuid
    | Variant
    | Enum(_)
    | AggregateState(..)
    | List(_)
    | Array(_, _)
    | Struct(_)
    | Tuple(_)
    | Map(_, _)
    | Geometry
    | UnionType(_)
    | Unknown =>
      raise EngineError::Binder(message=what + " must support subtraction")
    UTinyInt | USmallInt | UInteger | UBigInt | UHugeInt =>
      raise EngineError::NotSupported(
        feature="fill over an unsigned integer",
        detail="DuckDB interpolates an unsigned column in its own width; this engine implements fill only for the signed integers, HUGEINT, FLOAT and DOUBLE",
      )
    Decimal(_, _) =>
      raise EngineError::NotSupported(
        feature="fill over DECIMAL",
        detail="DuckDB interpolates the unscaled integer and validates the decimal range afterwards; that rule is not implemented here",
      )
    // Every TEMPORAL type this engine has, not just the two the window branch knew:
    // the timestamp units, TIMESTAMP WITH TIME ZONE and the TIME family behave the same
    // way here -- DuckDB interpolates them with their own calendar/clock arithmetic, and
    // this engine refuses them by name instead of interpolating a rule it has not derived.
    Date
    | Timestamp
    | TimestampS
    | TimestampMs
    | TimestampNs
    | TimestampTz
    | TimestampTzNs
    | Time
    | TimeNs
    | TimeTz =>
      raise EngineError::NotSupported(
        feature="fill over a temporal type",
        detail="DuckDB interpolates a temporal value through its own physical arithmetic; this engine implements fill only for the signed integers, HUGEINT, FLOAT and DOUBLE",
      )
  }
}

///|
/// Refuse a frame this engine cannot compute, or pass it through unchanged.
///
/// The refusal happens at BIND time rather than at parse time so the frame is carried as data
/// all the way here: the parser's job is to read the clause, and the executor's precondition --
/// "a frame that can be turned into a position range" -- is checked once, in one place.
fn refuse_unimplemented_frame(
  frame : WindowFrame,
) -> WindowFrame raise EngineError {
  match frame.mode {
    WindowFrameMode::Rows => ()
    WindowFrameMode::Range => {
      // RANGE measures a frame in VALUES of the window's ORDER BY, so its ends are PEER GROUPS.
      // The one interval whose END needs no arithmetic is the whole prefix through the current
      // row's peer group; that is exactly DuckDB's default frame when an ORDER BY is written,
      // and it is implemented (see `window_peer_groups`). A RANGE bound that offsets from the
      // current row by a VALUE -- `RANGE 2 PRECEDING` -- would need an ordering arithmetic over
      // every key type this engine has not established, so it stays refused by name.
      let supported = frame.start == FrameBound::UnboundedPreceding &&
        frame.end == FrameBound::CurrentRow
      if !supported {
        raise EngineError::NotSupported(
          feature="window frame RANGE",
          detail="this engine implements only RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, whose END is the current row's PEER GROUP; a RANGE bound that adds or subtracts a value would need an ordering arithmetic over the ORDER BY key that this engine does not implement",
        )
      }
    }
    WindowFrameMode::Groups =>
      raise EngineError::NotSupported(
        feature="window frame GROUPS",
        detail="a GROUPS frame counts PEER GROUPS by number; this engine implements only ROWS, which counts rows, and the RANGE prefix that ends at the current row's peer group",
      )
  }
  match frame.exclusion {
    WindowExclusion::NoOthers | WindowExclusion::CurrentRow => ()
    WindowExclusion::Group =>
      raise EngineError::NotSupported(
        feature="window frame EXCLUDE GROUP",
        detail="EXCLUDE GROUP removes the current row's PEER GROUP, which this engine does not implement; only EXCLUDE CURRENT ROW (which removes exactly one row) is implemented",
      )
    WindowExclusion::Ties =>
      raise EngineError::NotSupported(
        feature="window frame EXCLUDE TIES",
        detail="EXCLUDE TIES removes the current row's peers but keeps the row, which needs peer groups; only EXCLUDE CURRENT ROW is implemented",
      )
  }
  frame
}

///|
/// Compute one column per window call, in call order.
///
/// The input columns are not touched: the caller appends these, in order, under
/// `window_names`. Both execution routes call this one operator -- the plan path through
/// `PhysicalWindow`, the AST-walking reference path through `execute_reference_relation` -- so
/// the two cannot disagree about a frame. What the reference path contributes is the RELATION
/// it built from its own FROM/WHERE and the row order it produced, which is what a witness
/// needs to compare.
fn compute_window_columns(
  rel : Relation,
  specs : Array[WindowSpec],
) -> Array[Column] raise EngineError {
  let columns : Array[Column] = []
  for spec in specs {
    columns.push(compute_window_column(rel, spec))
  }
  columns
}

///|
/// The rows of one partition, in the window's ordering.
priv struct WindowPartition {
  /// Input row indices, in window order.
  rows : Array[Int32]
}

///|
/// Split the relation into partitions, each in the window's ordering.
///
/// One partition per distinct PARTITION BY key; the whole input is one partition when the
/// clause is absent, which is the same code path rather than a special case. NULL keys group
/// together, as they do in GROUP BY. The ordering is the same stable merge sort the query's own
/// ORDER BY uses, so a tie keeps input order and the answer is a function of the rows.
fn window_partitions(
  rel : Relation,
  spec : WindowSpec,
) -> Array[WindowPartition] raise EngineError {
  check_active_cancel()
  let n = rel.row_count
  let key_columns : Array[Column] = []
  let descending : Array[Bool] = []
  let nulls_first : Array[Bool] = []
  for key in spec.order_by {
    key_columns.push(eval_bound(rel, key.bound))
    descending.push(key.descending)
    nulls_first.push(key.nulls_first)
  }
  let order = sort_row_indices(n, key_columns, descending, nulls_first)
  if spec.partition_by.length() == 0 {
    return [{ rows: order, }]
  }
  let partition_columns : Array[Column] = []
  for expr in spec.partition_by {
    partition_columns.push(eval_bound(rel, expr))
  }
  // The partition key is the canonical text of the key values joined with a separator that
  // cannot appear in a rendered scalar: the same rule `build_groups` uses for GROUP BY, so a
  // NULL key and the text "NULL" cannot end up in the same partition.
  let index : Map[String, Int32] = Map([], capacity=16)
  let partitions : Array[Array[Int32]] = []
  for position = 0; position < n; position = position + 1 {
    if (position & 2047) == 0 {
      check_active_cancel()
    }
    let row = order[position.to_int()]
    let parts : Array[String] = []
    for column in partition_columns {
      parts.push(column.value_at(row).to_canonical_string())
    }
    let key = parts.join("|")
    match index.get(key) {
      Some(found) =>
        // `position` ascends, so each partition's rows stay in window order.
        partitions[found.to_int()].push(row)
      None => {
        index.set(key, partitions.length())
        partitions.push([row])
      }
    }
  }
  partitions.map(fn(rows) { { rows, } })
}

///|
/// The frame of one row: the first and last LOCAL position it covers, inclusive.
///
/// Returns `(0, -1)` for an empty frame. This is the single place the four frame parts are
/// interpreted: the MODE has already been checked to be ROWS, or to be the one implemented
/// RANGE shape, at bind time; the two bounds are turned into positions relative to the current
/// row, and the partition's edges CLIP the result instead of being clamped into it -- `ROWS
/// BETWEEN 5 FOLLOWING AND 10 FOLLOWING` near the end of a partition is empty, not one row.
///
/// `peer_end` is the inclusive last position of the current row's peer group, passed only for a
/// RANGE frame; it replaces `CurrentRow`'s meaning for the END bound.
fn frame_positions(
  start : FrameBound,
  end : FrameBound,
  position : Int32,
  partition_size : Int32,
  peer_end : Int32?,
) -> (Int32, Int32) {
  if partition_size <= 0 {
    return (0, -1)
  }
  let size = partition_size.to_int64()
  let at = position.to_int64()
  let first = match start {
    FrameBound::UnboundedPreceding => 0L
    FrameBound::Preceding(offset) => at - offset.to_int64()
    FrameBound::CurrentRow => at
    FrameBound::Following(offset) => at + offset.to_int64()
    // Rejected by the parser (a frame cannot start at UNBOUNDED FOLLOWING); answering an empty
    // frame keeps this function total without inventing a row.
    FrameBound::UnboundedFollowing => size
  }
  let last = match end {
    FrameBound::UnboundedFollowing => size - 1L
    FrameBound::Following(offset) => at + offset.to_int64()
    // CURRENT ROW is this row in a ROWS frame, and the LAST row of this row's peer group in
    // the RANGE frame. `peer_end` is Some exactly for the one RANGE shape the binder accepts
    // (see `refuse_unimplemented_frame`), so a ROWS frame cannot accidentally read peers.
    FrameBound::CurrentRow =>
      match peer_end {
        Some(value) => value.to_int64()
        None => at
      }
    FrameBound::Preceding(offset) => at - offset.to_int64()
    // Rejected by the parser; see above.
    FrameBound::UnboundedPreceding => -1L
  }
  let clipped_first = if first < 0L { 0L } else { first }
  let clipped_last = if last > size - 1L { size - 1L } else { last }
  if clipped_first > clipped_last {
    (0, -1)
  } else {
    (clipped_first.to_int(), clipped_last.to_int())
  }
}

///|
/// The rows one row's frame reads, in window order.
///
/// The exclusion and the FILTER are separate steps on purpose: the exclusion removes POSITIONS
/// from the frame the bounds selected, and the filter then removes rows from the aggregate's
/// input. `EXCLUDE CURRENT ROW` therefore removes the current row even when the filter would
/// have removed it anyway, which is what DuckDB answers.
fn frame_rows(
  partition : Array[Int32],
  first : Int32,
  last : Int32,
  position : Int32,
  exclusion : WindowExclusion,
  keep : Array[Bool],
) -> Array[Int32] {
  let rows : Array[Int32] = []
  for offset = first; offset <= last; offset = offset + 1 {
    if offset < 0 || offset >= partition.length() {
      continue
    }
    match exclusion {
      WindowExclusion::CurrentRow => if offset == position { continue }
      _ => ()
    }
    let row = partition[offset.to_int()]
    if !keep[row.to_int()] {
      continue
    }
    rows.push(row)
  }
  rows
}

///|
/// Whether two scalars are equal for PEER GROUP purposes: NULL equals NULL, and every other
/// pair uses the comparison the window's own sort used.
fn window_peer_values_equal(left : Scalar, right : Scalar) -> Bool {
  match (left, right) {
    (Null, Null) => true
    (Null, _) | (_, Null) => false
    // A comparison this engine cannot make is not equality. The sort above has already
    // refused such a key, so this arm is unreachable for a query that got here.
    _ => (compare_scalars(left, right) catch { _ => 1 }) == 0
  }
}

///|
/// Whether two rows of one partition are peers: equal on every ORDER BY key.
fn window_rows_are_peers(
  key_columns : Array[Column],
  left : Int32,
  right : Int32,
) -> Bool {
  for column in key_columns {
    if !window_peer_values_equal(column.value_at(left), column.value_at(right)) {
      return false
    }
  }
  true
}

///|
/// The peer groups of one partition, as (first, past-the-last) position arrays.
///
/// Two adjacent rows are peers when they are equal on every ORDER BY key
/// (`window_rows_are_peers`: NULL equals NULL). The partition's sort is stable, so each peer
/// group is a contiguous run: `starts[position]` is the run's first position and
/// `ends[position]` the position AFTER its last row. The ranking family and the RANGE frame
/// aggregate both read these arrays, so the grouping rule is stated and implemented once.
fn window_peer_groups(
  partition : Array[Int32],
  key_columns : Array[Column],
) -> (Array[Int32], Array[Int32]) {
  let size = partition.length()
  let starts : Array[Int32] = Array::make(size, 0)
  let ends : Array[Int32] = Array::make(size, size)
  if size == 0 {
    return (starts, ends)
  }
  let mut start : Int32 = 0
  for position = 1; position < size; position = position + 1 {
    if !window_rows_are_peers(
        key_columns,
        partition[(position - 1).to_int()],
        partition[position.to_int()],
      ) {
      for p = start; p < position; p = p + 1 {
        ends[p.to_int()] = position
      }
      start = position
    }
    starts[position.to_int()] = start
  }
  (starts, ends)
}

///|
/// Compute a ranking column for one partition, in the window's order.
///
/// The peer groups are the runs of adjacent rows equal on every ORDER BY key; the sort is
/// stable, so they are contiguous. `rank` is the group's first position plus one (gaps after
/// a tie), `dense_rank` its ordinal, `percent_rank` the same rank scaled to [0, 1] and
/// `cume_dist` the fraction of the partition up to the END of the group. All four were
/// checked against 2.0.1 for ties and NULLs in both directions.
fn compute_rank_partition(
  rows : Array[Int32],
  key_columns : Array[Column],
  func : WindowFunc,
  values : Array[Scalar],
) -> Unit {
  let size = rows.length()
  if size == 0 {
    return
  }
  let (starts, ends) = window_peer_groups(rows, key_columns)
  let ordinals : Array[Int32] = Array::make(size, 0)
  let mut ordinal : Int32 = 0
  for position = 0; position < size; position = position + 1 {
    // `starts` is non-decreasing, so it changes exactly where a new peer group begins.
    if position > 0 &&
      starts[(position - 1).to_int()] != starts[position.to_int()] {
      ordinal = ordinal + 1
    }
    ordinals[position.to_int()] = ordinal
  }
  let n = size.to_double()
  for position = 0; position < size; position = position + 1 {
    let row = rows[position.to_int()].to_int()
    let first = starts[position.to_int()]
    values[row] = match func {
      WindowFunc::Rank => Scalar::Int(first.to_int64() + 1L)
      WindowFunc::DenseRank =>
        Scalar::Int(ordinals[position.to_int()].to_int64() + 1L)
      WindowFunc::PercentRank =>
        if size <= 1 {
          Scalar::Double(0.0)
        } else {
          Scalar::Double(first.to_double() / (size - 1).to_double())
        }
      // cume_dist: the number of rows up to and including this row's peer group, over the
      // partition's size. The last position counts, so a partition of 6 with a two-row peer
      // group at positions 1..2 answers 3/6 for both of them.
      _ => Scalar::Double(ends[position.to_int()].to_double() / n)
    }
  }
}

///|
/// One value of a `lag`/`lead` column.
///
/// `position` is the row's local position in `rows`, `row` its index in the relation. The
/// offset is evaluated for THIS row and may differ row by row (oracle-checked: `lag(x, i)`
/// over i = 1, 2, 3 answers NULL three times). A NULL offset answers NULL, even when a
/// default is written. Outside the partition the result is the default cast to the
/// argument's type, or NULL when no default was written.
fn lag_lead_scalar(
  argument : Column,
  offset_column : Column?,
  offset_type : LogicalType?,
  default_column : Column?,
  out_type : LogicalType,
  rows : Array[Int32],
  position : Int32,
  row : Int32,
  lead : Bool,
) -> Scalar raise EngineError {
  let raw_offset = match offset_column {
    Some(column) => column.value_at(row)
    None => Scalar::Int(1L)
  }
  let step = match raw_offset {
    Scalar::Null => return Scalar::Null
    Scalar::Int(value) => value
    // DuckDB casts the offset to BIGINT, so a DOUBLE or a numeric string is read through the
    // ordinary cast (0.5 rounds to 0/1 by the double-to-integer rule).
    other => {
      let from = match offset_type {
        Some(value) => value
        None => LogicalType::BigInt
      }
      match cast_scalar(other, from, LogicalType::BigInt) {
        Scalar::Int(value) => value
        Scalar::Null => return Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="the offset of lag/lead did not cast to BIGINT",
          )
      }
    }
  }
  let delta = if lead { step } else { -step }
  let target = position.to_int64() + delta
  let size = rows.length().to_int64()
  if target >= 0L && target < size {
    return argument.value_at(rows[target.to_int()])
  }
  match default_column {
    Some(column) =>
      cast_scalar(column.value_at(row), column.logical_type, out_type)
    None => Scalar::Null
  }
}

///|
/// Whether a value can anchor a `fill` interpolation: it must be non-NULL and FINITE.
///
/// DuckDB skips NaN and the infinities on purpose (they have no slope), and a NaN cell keeps
/// its NaN rather than being replaced.
fn fill_value_usable(value : Scalar) -> Bool {
  match value {
    Null => false
    Double(d) => fill_finite_double(d)
    Float(f) => fill_finite_double(Float::to_double(f))
    _ => true
  }
}

///|
/// Whether a double is finite (neither NaN nor an infinity).
fn fill_finite_double(value : Double) -> Bool {
  value == value && value != 1.0 / 0.0 && value != -1.0 / 0.0
}

///|
/// The interpolation coordinate of an ORDER BY value: the ordering expression's value as the
/// DOUBLE DuckDB computes the slope with. Integer and HUGEINT coordinates are cast to DOUBLE
/// exactly as `FillSlopeFunc` does, which is why a tie can round two distinct orders together.
fn fill_order_double(value : Scalar) -> Double raise EngineError {
  match value {
    Int(i) => i.to_double()
    HugeInt(h) => h.to_double()
    Float(f) => Float::to_double(f)
    Double(d) => d
    _ =>
      raise EngineError::Internal(
        message="a fill ordering value is not numeric",
      )
  }
}

///|
/// A numeric value as a DOUBLE, for the slope arithmetic.
fn fill_numeric_double(value : Scalar) -> Double raise EngineError {
  match value {
    Int(i) => i.to_double()
    HugeInt(h) => h.to_double()
    Float(f) => Float::to_double(f)
    Double(d) => d
    _ => raise EngineError::Internal(message="a fill value is not numeric")
  }
}

///|
/// DuckDB's FILL slope: `(x - x0) / (x1 - x0)`, with its two stated edge rules.
///
/// A zero denominator (two anchors with the same coordinate) answers 0, which makes the
/// interpolated value the lower anchor. A NON-FINITE denominator -- only reachable for FLOAT
/// or DOUBLE coordinates at the extreme of the range -- is rescaled by the larger magnitude so
/// the subtraction does not overflow, exactly as DuckDB does it.
fn fill_slope(x : Double, x0 : Double, x1 : Double) -> Double {
  let denominator = x1 - x0
  if denominator == 0.0 {
    return 0.0
  }
  let numerator = x - x0
  if !fill_finite_double(denominator) {
    let left = x0.abs()
    let right = x1.abs()
    let scale = if left > right { left } else { right }
    return (x / scale - x0 / scale) / (x1 / scale - x0 / scale)
  }
  numerator / denominator
}

///|
/// The exact integer a DOUBLE truncates to, toward zero.
///
/// DuckDB's `Hugeint::Convert(double)` splits the value into 64-bit halves without rounding,
/// so an interpolated HUGEINT drops its fraction toward zero -- unlike the INTEGRAL path,
/// whose extrapolation goes through the rounding cast and whose interpolation truncates.
fn bigint_of_double_truncated(value : Double) -> @big.BigInt raise EngineError {
  if !fill_finite_double(value) {
    raise EngineError::Conversion(
      message="cannot convert a non-finite DOUBLE to HUGEINT",
    )
  }
  let negative = value < 0.0
  let magnitude = if negative { -value } else { value }
  let bits = magnitude.reinterpret_as_uint64()
  let exponent_bits = ((bits >> 52) & 0x7FFUL).to_int()
  let fraction = bits & 0xFFFFFFFFFFFFFUL
  if exponent_bits == 0 {
    return @big.BigInt::from_int64(0L)
  }
  let mantissa = fraction | 0x10000000000000UL
  let exponent = exponent_bits - 1023 - 52
  let whole = if exponent >= 0 {
    @big.BigInt::from_uint64(mantissa).shl(exponent)
  } else {
    let shift = -exponent
    if shift >= 64 {
      @big.BigInt::from_int64(0L)
    } else {
      @big.BigInt::from_uint64(mantissa >> shift)
    }
  }
  if negative {
    whole.neg()
  } else {
    whole
  }
}

///|
/// Convert an interpolated DOUBLE to a HUGEINT, or NULL when it does not fit.
///
/// `out_of_range_is_error` distinguishes DuckDB's two paths: `TryExtrapolateOperator` returns
/// false (a NULL cell) when the conversion fails, while the fallback interpolation calls
/// `Hugeint::Convert`, which throws.
fn fill_hugeint_from_double(
  value : Double,
  out_of_range_is_error : Bool,
) -> Scalar raise EngineError {
  let minimum = integer_min_value(LogicalType::HugeInt)
  let maximum = integer_max_value(LogicalType::HugeInt)
  if !fill_finite_double(value) {
    if out_of_range_is_error {
      raise EngineError::Conversion(
        message="cannot convert a non-finite DOUBLE to HUGEINT",
      )
    }
    return Scalar::Null
  }
  let truncated = bigint_of_double_truncated(value)
  if truncated.compare(minimum) < 0 || truncated.compare(maximum) > 0 {
    if out_of_range_is_error {
      raise EngineError::Conversion(
        message="the interpolated value is out of range for HUGEINT",
      )
    }
    return Scalar::Null
  }
  Scalar::HugeInt(truncated)
}

///|
/// One interpolated value for a signed integer type.
///
/// Inside [0, 1] the integral path CLAMPS to the two neighbours and truncates toward zero;
/// outside it the extrapolation rounds half-to-even and fails to NULL when the offset or the
/// sum does not fit the destination type. Both were measured on 2.0.1: 0, NULL, NULL, 10 over
/// i = 1..4 answers 3 and 6 (not 3 and 7), while 0, 10, NULL, NULL over i = 1,4,5,6 answers 13
/// and 17 (not 16).
fn fill_interpolate_int(
  y0 : Scalar,
  y1 : Scalar,
  slope : Double,
  ty : LogicalType,
) -> Scalar raise EngineError {
  let a = match y0 {
    Scalar::Int(value) => value
    _ => raise EngineError::Internal(message="a fill anchor is not an integer")
  }
  let b = match y1 {
    Scalar::Int(value) => value
    _ => raise EngineError::Internal(message="a fill anchor is not an integer")
  }
  if slope < 0.0 || slope > 1.0 {
    // Interpolate BACKWARDS when the pair is written high-to-low, so the offset stays positive.
    let low = if a < b { a } else { b }
    let high = if a < b { b } else { a }
    let factor = if a < b { slope } else { 1.0 - slope }
    let delta = high.to_double() - low.to_double()
    let offset_value = delta * (if factor < 0.0 { -factor } else { factor })
    if !fill_finite_double(offset_value) {
      return Scalar::Null
    }
    let offset = bigint_of_double_rounded(offset_value)
    let minimum = integer_min_value(ty)
    let maximum = integer_max_value(ty)
    if offset.compare(minimum) < 0 || offset.compare(maximum) > 0 {
      return Scalar::Null
    }
    let low_exact = @big.BigInt::from_int64(low)
    let result = if factor < 0.0 {
      low_exact.sub(offset)
    } else {
      low_exact.add(offset)
    }
    if result.compare(minimum) < 0 || result.compare(maximum) > 0 {
      return Scalar::Null
    }
    return Scalar::Int(result.to_int64())
  }
  let interpolated = a.to_double() + (b.to_double() - a.to_double()) * slope
  let low = if a < b { a } else { b }
  let high = if a < b { b } else { a }
  if interpolated <= low.to_double() {
    Scalar::Int(low)
  } else if interpolated >= high.to_double() {
    Scalar::Int(high)
  } else {
    // The value lies strictly between the neighbours, so truncation lands inside the type.
    Scalar::Int(interpolated.to_int64())
  }
}

///|
/// One interpolated value for HUGEINT.
///
/// The delta is subtracted EXACTLY when it fits in 128 bits, then multiplied by the slope in
/// DOUBLE and truncated back; the final addition is DuckDB's checked HUGEINT add, so an
/// interpolated value one past the minimum raises "Overflow in HUGEINT addition" instead of
/// wrapping -- the third corpus case is exactly that. When the delta itself does not fit (the
/// two anchors are a whole 2^128 apart), the DOUBLE formula is used directly.
fn fill_interpolate_huge(
  y0 : Scalar,
  y1 : Scalar,
  slope : Double,
) -> Scalar raise EngineError {
  let low_value = match y0 {
    Scalar::HugeInt(value) => value
    _ => raise EngineError::Internal(message="a fill anchor is not a HUGEINT")
  }
  let high_value = match y1 {
    Scalar::HugeInt(value) => value
    _ => raise EngineError::Internal(message="a fill anchor is not a HUGEINT")
  }
  if slope < 0.0 || slope > 1.0 {
    let low = fill_numeric_double(y0)
    let high = fill_numeric_double(y1)
    return fill_hugeint_from_double(low * (1.0 - slope) + high * slope, false)
  }
  let delta = high_value.sub(low_value)
  let minimum = integer_min_value(LogicalType::HugeInt)
  let maximum = integer_max_value(LogicalType::HugeInt)
  if delta.compare(minimum) >= 0 && delta.compare(maximum) <= 0 {
    let product = delta.to_double() * slope
    let offset = bigint_of_double_truncated(product)
    let result = low_value.add(offset)
    if result.compare(minimum) < 0 || result.compare(maximum) > 0 {
      raise EngineError::InvalidInput(message="Overflow in HUGEINT addition")
    }
    Scalar::HugeInt(result)
  } else {
    let low = fill_numeric_double(y0)
    let high = fill_numeric_double(y1)
    fill_hugeint_from_double(low * (1.0 - slope) + high * slope, true)
  }
}

///|
/// One interpolated value, by the argument's type.
///
/// The three families are NOT one formula, which is why they are separate: FLOAT and DOUBLE
/// interpolate in floating point, the signed integers clamp and truncate inside [0, 1], and
/// HUGEINT goes through exact 128-bit subtraction.
fn fill_interpolate(
  y0 : Scalar,
  y1 : Scalar,
  slope : Double,
  ty : LogicalType,
) -> Scalar raise EngineError {
  match ty {
    TinyInt | SmallInt | Integer | BigInt =>
      fill_interpolate_int(y0, y1, slope, ty)
    HugeInt => fill_interpolate_huge(y0, y1, slope)
    Float => {
      let low = fill_numeric_double(y0)
      let high = fill_numeric_double(y1)
      // DuckDB's generic InterpolateOperator computes in DOUBLE and casts to FLOAT last.
      Scalar::Float(Float::from_double(low + (high - low) * slope))
    }
    Double => {
      let low = fill_numeric_double(y0)
      let high = fill_numeric_double(y1)
      Scalar::Double(low * (1.0 - slope) + high * slope)
    }
    _ =>
      raise EngineError::Internal(
        message="fill reached execution over a type its binder accepts but its executor does not",
      )
  }
}

///|
/// Compute one `fill` column for one partition.
///
/// This is DuckDB's `WindowFillExecutor` rule, restated: for every NULL value, find the
/// nearest usable anchor BACKWARDS (crossing to the first one FORWARDS when the gap is at the
/// start), then the next usable anchor after it, and interpolate with the ORDER BY value as x.
/// When no anchor follows, the scan goes backwards and swaps the pair, which is what makes a
/// trailing gap EXTRAPOLATE from the last two non-NULL values instead of repeating the last
/// one. A NULL ordering value is not a coordinate: such a row is never filled and the scan does
/// not cross it.
fn compute_fill_partition(
  rows : Array[Int32],
  order_column : Column,
  argument : Column,
  out_type : LogicalType,
  values : Array[Scalar],
) -> Unit raise EngineError {
  let size = rows.length()
  if size == 0 {
    return
  }
  // A valid value is never recomputed; only the NULL cells are filled below.
  for position = 0; position < size; position = position + 1 {
    let row = rows[position.to_int()].to_int()
    values[row] = argument.value_at(row)
  }
  // Runs of consecutive rows whose ORDER BY value is usable. The interpolation never looks
  // past a run, because the value there is not a coordinate.
  let segment_start : Array[Int32] = Array::make(size, -1)
  let segment_end : Array[Int32] = Array::make(size, -1)
  let order_values : Array[Double] = Array::make(size, 0.0)
  let mut scan = 0
  while scan < size {
    let row = rows[scan.to_int()].to_int()
    if !fill_value_usable(order_column.value_at(row)) {
      scan = scan + 1
      continue
    }
    let start = scan
    while scan < size {
      let candidate = rows[scan.to_int()].to_int()
      let coordinate = order_column.value_at(candidate)
      if !fill_value_usable(coordinate) {
        break
      }
      order_values[scan.to_int()] = fill_order_double(coordinate)
      scan = scan + 1
    }
    for p = start; p < scan; p = p + 1 {
      segment_start[p.to_int()] = start
      segment_end[p.to_int()] = scan
    }
  }
  let mut previous : Int32 = -1
  let mut position = 0
  while position < size {
    let start = segment_start[position.to_int()]
    if start < 0 {
      position = position + 1
      continue
    }
    let row = rows[position.to_int()].to_int()
    let current = argument.value_at(row)
    if !current.is_null() {
      if fill_value_usable(current) {
        previous = position
      }
      position = position + 1
      continue
    }
    if previous < 0 {
      // A gap at the start: the first anchor AFTER it becomes the lower endpoint, which is
      // how `(1, NULL), (3, 10), (5, 20)` answers 0 at i = 1.
      let mut probe = position - 1
      while probe >= start {
        if fill_value_usable(argument.value_at(rows[probe.to_int()].to_int())) {
          previous = probe
          break
        }
        probe = probe - 1
      }
    }
    if previous < 0 {
      let end = segment_end[position.to_int()]
      let mut probe = position + 1
      while probe < end {
        if fill_value_usable(argument.value_at(rows[probe.to_int()].to_int())) {
          previous = probe
          break
        }
        probe = probe + 1
      }
    }
    if previous < 0 {
      // No usable value anywhere in this partition: DuckDB leaves the rest of it untouched.
      position = size
      continue
    }
    let end = segment_end[position.to_int()]
    let mut next : Int32 = -1
    let mut probe = previous + 1
    while probe < end {
      if fill_value_usable(argument.value_at(rows[probe.to_int()].to_int())) {
        next = probe
        break
      }
      probe = probe + 1
    }
    if next < 0 {
      // Nothing after the anchor: scan BACKWARDS from it and swap the pair, so the last two
      // anchors are the endpoints and the answer extrapolates past them.
      let start_of_segment = segment_start[position.to_int()]
      let mut backwards = previous - 1
      while backwards >= start_of_segment {
        if fill_value_usable(
            argument.value_at(rows[backwards.to_int()].to_int()),
          ) {
          next = previous
          previous = backwards
          break
        }
        backwards = backwards - 1
      }
    }
    if next < 0 {
      // One anchor only: every gap takes its value.
      values[row] = argument.value_at(rows[previous.to_int()].to_int())
      position = position + 1
      continue
    }
    let slope = fill_slope(
      order_values[position.to_int()],
      order_values[previous.to_int()],
      order_values[next.to_int()],
    )
    let y0 = argument.value_at(rows[previous.to_int()].to_int())
    let y1 = argument.value_at(rows[next.to_int()].to_int())
    values[row] = fill_interpolate(y0, y1, slope, out_type)
    position = position + 1
  }
}

///|
/// A frame's rows with DISTINCT applied: one row per distinct NON-NULL value of the
/// aggregate's argument, in the frame's own order.
///
/// The keying is the grouped DISTINCT path's (`to_canonical_string`, the same equality GROUP BY
/// uses), and NULL rows are dropped exactly as they are there: a DISTINCT aggregate does not
/// count NULL as a value. Keeping the FIRST row of each value is enough because every supported
/// frame aggregate but `list` is order-insensitive, and `list(DISTINCT x)` is only admitted when
/// its ORDER BY key IS the argument (checked in `bind_window`), so the kept row and the sorted
/// row agree on the value.
fn distinct_frame_rows(argument : Column?, rows : Array[Int32]) -> Array[Int32] {
  let column = match argument {
    Some(value) => value
    None => return rows
  }
  let seen : Map[String, Unit] = Map([])
  let kept : Array[Int32] = []
  for row in rows {
    let value = column.value_at(row)
    if value.is_null() {
      continue
    }
    let key = value.to_canonical_string()
    if !seen.contains(key) {
      seen[key] = ()
      kept.push(row)
    }
  }
  kept
}

///|
/// Compute one window column.
///
/// The output is written back at each row's OWN index: a window function adds a column, it does
/// not reorder the relation. Frames are measured within a partition, so a partition's edges --
/// not the relation's -- decide where a frame is clipped.
fn compute_window_column(
  rel : Relation,
  spec : WindowSpec,
) -> Column raise EngineError {
  check_active_cancel()
  let n = rel.row_count
  let values : Array[Scalar] = Array::make(n, Scalar::Null)
  // The filter is one column for the whole relation, evaluated once, not once per frame.
  let keep : Array[Bool] = Array::make(n, true)
  match spec.filter {
    Some(predicate) => {
      let mask = eval_bound(rel, predicate)
      for r = 0; r < n; r = r + 1 {
        if (r & 2047) == 0 {
          check_active_cancel()
        }
        keep[r.to_int()] = match mask.value_at(r) {
          Bool(true) => true
          _ => false
        }
      }
    }
    None => ()
  }
  let argument = match spec.arg {
    Some(bound) => Some(eval_bound(rel, bound))
    None => None
  }
  // A two-argument frame aggregate's second value, evaluated once for the whole relation like
  // the first: the frame selects ROWS, and both columns are read at those rows.
  let extra_argument = match spec.extra {
    Some(bound) => Some(eval_bound(rel, bound))
    None => None
  }
  // The ordering keys are needed as COLUMNS only by the functions whose answer depends on
  // their values: the ranking family (peer groups), fill (the interpolation coordinate), and a
  // RANGE frame aggregate, whose frame END is the current row's peer group.
  let order_columns : Array[Column] = match spec.func {
    WindowFunc::Rank
    | WindowFunc::DenseRank
    | WindowFunc::PercentRank
    | WindowFunc::CumeDist
    | WindowFunc::Fill => spec.order_by.map(key => eval_bound(rel, key.bound))
    WindowFunc::FrameAggregate(_) =>
      match spec.frame {
        Some(frame) =>
          if frame.mode == WindowFrameMode::Range {
            spec.order_by.map(key => eval_bound(rel, key.bound))
          } else {
            []
          }
        None => []
      }
    _ => []
  }
  // The aggregate's OWN ORDER BY, as columns: the executor sorts each frame's rows by them
  // before the aggregate reads the frame. Evaluated once for the whole relation, like every
  // other key column, because the keys do not depend on the frame.
  let aggregate_order_columns : Array[Column] = match spec.func {
    WindowFunc::FrameAggregate(_) =>
      spec.aggregate_order_by.map(key => eval_bound(rel, key.bound))
    _ => []
  }
  let offset_column = match spec.offset {
    Some(bound) => Some(eval_bound(rel, bound))
    None => None
  }
  let offset_type : LogicalType? = match spec.offset {
    Some(bound) => Some(bound.bound_type())
    None => None
  }
  let default_column = match spec.default_value {
    Some(bound) => Some(eval_bound(rel, bound))
    None => None
  }
  let partitions = window_partitions(rel, spec)
  for partition in partitions {
    check_active_cancel()
    let rows = partition.rows
    let size = rows.length()
    match spec.func {
      WindowFunc::Rank
      | WindowFunc::DenseRank
      | WindowFunc::PercentRank
      | WindowFunc::CumeDist => {
        compute_rank_partition(rows, order_columns, spec.func, values)
        continue
      }
      WindowFunc::Fill => {
        let argument_column = match argument {
          Some(column) => column
          None =>
            raise EngineError::Internal(
              message="fill() without an argument reached execution",
            )
        }
        compute_fill_partition(
          rows,
          order_columns[0],
          argument_column,
          spec.out_type,
          values,
        )
        continue
      }
      _ => ()
    }
    // A RANGE frame's END is the end of the current row's peer group, so the group boundaries
    // are computed once per partition; the loop below then reads them positionally. A ROWS
    // frame counts rows and needs none.
    let peer_ends : Array[Int32] = match spec.func {
      WindowFunc::FrameAggregate(_) =>
        match spec.frame {
          Some(frame) =>
            if frame.mode == WindowFrameMode::Range {
              let (_, ends) = window_peer_groups(rows, order_columns)
              ends
            } else {
              []
            }
          None => []
        }
      _ => []
    }
    for position = 0; position < size; position = position + 1 {
      if (position & 2047) == 0 {
        check_active_cancel()
      }
      let row = rows[position.to_int()].to_int()
      match spec.func {
        WindowFunc::RowNumber =>
          // Partition-relative: row_number restarts at 1 in every partition.
          values[row] = Scalar::Int(position.to_int64() + 1L)
        WindowFunc::Ntile => {
          let buckets = match argument {
            Some(column) => column.value_at(row)
            None =>
              raise EngineError::Internal(
                message="ntile() without an argument reached execution",
              )
          }
          values[row] = match buckets {
            // A NULL bucket count makes the bucket unknown, which is NULL rather than an error.
            Scalar::Null => Scalar::Null
            Scalar::Int(count) => {
              if count < 1L {
                raise EngineError::InvalidInput(
                  message="Argument for ntile must be greater than zero",
                )
              }
              // The bucket count is per ROW, not per partition: DuckDB evaluates it like any
              // other argument, which is why the position's bucket can differ row by row.
              Scalar::Int(
                ntile_bucket(position.to_int64(), size.to_int64(), count),
              )
            }
            // The binder admits only integer types (and NULL, whose cells widen to Null), so a
            // different cell would be an invariant violation rather than a query.
            _ =>
              raise EngineError::Internal(
                message="ntile's argument is not an integer at execution",
              )
          }
        }
        WindowFunc::Lag | WindowFunc::Lead => {
          let argument_column = match argument {
            Some(column) => column
            None =>
              raise EngineError::Internal(
                message="lag/lead without an argument reached execution",
              )
          }
          values[row] = lag_lead_scalar(
            argument_column,
            offset_column,
            offset_type,
            default_column,
            spec.out_type,
            rows,
            position,
            row,
            spec.func == WindowFunc::Lead,
          )
        }
        WindowFunc::FrameAggregate(func) => {
          let frame = match spec.frame {
            Some(value) => value
            None =>
              raise EngineError::Internal(
                message="a window aggregate without a frame reached execution",
              )
          }
          let (first, last) = frame_positions(
            frame.start,
            frame.end,
            position,
            size,
            if frame.mode == WindowFrameMode::Range {
              // `peer_ends` is exclusive; the frame's bounds are inclusive positions.
              Some(peer_ends[position.to_int()] - 1)
            } else {
              None
            },
          )
          let mut frame_row_indices = frame_rows(
            rows,
            first,
            last,
            position,
            frame.exclusion,
            keep,
          )
          // DISTINCT is a per-FRAME modifier: one row per distinct non-NULL argument value,
          // in the frame's order (which the aggregate's own ORDER BY then reorders when one is
          // written). The rule is the grouped DISTINCT path's.
          if spec.distinct {
            frame_row_indices = distinct_frame_rows(argument, frame_row_indices)
          }
          // The aggregate's own ORDER BY orders the rows INSIDE the frame; it never changes
          // which rows the frame holds (the window's ORDER BY and frame do that).
          let group_order : GroupOrder? = if aggregate_order_columns.length() >
            0 {
            Some({
              columns: aggregate_order_columns,
              descending: spec.aggregate_order_by.map(key => key.descending),
              nulls_first: spec.aggregate_order_by.map(key => key.nulls_first),
            })
          } else {
            None
          }
          values[row] = eval_aggregate(
            argument,
            extra_argument,
            func,
            frame_row_indices,
            frame_row_indices.length(),
            group_order,
          )
        }
        WindowFunc::Rank
        | WindowFunc::DenseRank
        | WindowFunc::PercentRank
        | WindowFunc::CumeDist
        | WindowFunc::Fill =>
          raise EngineError::Internal(
            message="a whole-partition window function reached the per-row loop",
          )
      }
    }
  }
  column_from_scalars(spec.out_type, values)
}

///|
/// DuckDB's NTILE bucket for one row, stated once.
///
/// `position` is 0-based within the partition, `total` the partition's size and `buckets` the
/// bucket count for THIS row. The first `total % buckets` buckets hold `total / buckets + 1` rows
/// and the rest hold `total / buckets`; when `buckets >= total` every row gets its own bucket,
/// which is why 4 rows and 1000 buckets answer 1,2,3,4 rather than 1,251,501,751.
///
/// Oracle-checked against 2.0.1 for every total in 1..23 with every bucket count in 1..26, and
/// with a per-row bucket count over random combinations. The rule is NOT
/// `position * buckets / total + 1`: for 6 rows and 4 buckets the two disagree, and DuckDB answers
/// 1,1,2,2,3,4.
fn ntile_bucket(position : Int64, total : Int64, buckets : Int64) -> Int64 {
  if buckets >= total {
    return position + 1L
  }
  let base = total / buckets
  let remainder = total % buckets
  let large_boundary = remainder * (base + 1L)
  if position < large_boundary {
    position / (base + 1L) + 1L
  } else {
    remainder + (position - large_boundary) / base + 1L
  }
}

///|
/// Append one window column per call to a relation, named by their placeholders.
///
/// The input's columns keep their positions, which is what lets an ORDER BY key bound against
/// the input schema read the same column above this operator, and lets both execution routes
/// share the one implementation of the window rules.
fn with_window_columns(
  rel : Relation,
  specs : Array[WindowSpec],
) -> Relation raise EngineError {
  check_active_cancel()
  let computed = compute_window_columns(rel, specs)
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  let columns : Array[Column] = []
  for c = 0; c < rel.names.length(); c = c + 1 {
    names.push(rel.names[c])
    types.push(rel.types[c])
    columns.push(rel.columns[c])
  }
  for i = 0; i < specs.length(); i = i + 1 {
    names.push(window_placeholder(i))
    types.push(specs[i].out_type)
    columns.push(computed[i])
  }
  { names, types, columns, row_count: rel.row_count, }
}

///|
/// Whether an expression contains an aggregate call ANYWHERE, including inside a window call's
/// argument or clauses.
///
/// `contains_aggregate` deliberately stops at a window node, because a window is lifted before
/// the grouped path asks that question. This walker exists for the opposite question -- "does
/// this select list force grouping?" -- where `sum(sum(v)) OVER ()` must count as aggregated:
/// DuckDB answers it over the implicit single group, and this engine must too.
fn expr_contains_aggregate_everywhere(expr : Expr) -> Bool {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => false
    InSubquery(..) => false
    ArraySubquery(..) => false
    UnpackStar(..) => false
    // A lambda body's aggregate is computed from the enclosing query's group, so it forces
    // grouping exactly like an aggregate anywhere else in the select list.
    Lambda(body~, ..) => expr_contains_aggregate_everywhere(body)
    Aggregate(..) => true
    ExportState(expr~) => expr_contains_aggregate_everywhere(expr)
    Window(arg~, filter~, partition_by~, order_by~, offset~, default_value~, ..) =>
      option_has_aggregate(arg) ||
      option_has_aggregate(filter) ||
      partition_by
      .iter()
      .any(fn(value) { expr_contains_aggregate_everywhere(value) }) ||
      order_by
      .iter()
      .any(fn(key) { expr_contains_aggregate_everywhere(key.expr) }) ||
      option_has_aggregate(offset) ||
      option_has_aggregate(default_value)
    Unary(operand~, ..) => expr_contains_aggregate_everywhere(operand)
    Binary(left~, right~, ..) =>
      expr_contains_aggregate_everywhere(left) ||
      expr_contains_aggregate_everywhere(right)
    Cast(expr~, ..) | TryCast(expr~, ..) =>
      expr_contains_aggregate_everywhere(expr)
    IsNull(expr~, ..) => expr_contains_aggregate_everywhere(expr)
    IsDistinct(expr~, other~, ..) =>
      expr_contains_aggregate_everywhere(expr) ||
      expr_contains_aggregate_everywhere(other)
    Call(args~, named~, ..) =>
      args.iter().any(fn(value) { expr_contains_aggregate_everywhere(value) }) ||
      named
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        expr_contains_aggregate_everywhere(value)
      })
    Case(conditions~, results~, else_~) =>
      conditions
      .iter()
      .any(fn(value) { expr_contains_aggregate_everywhere(value) }) ||
      results
      .iter()
      .any(fn(value) { expr_contains_aggregate_everywhere(value) }) ||
      option_has_aggregate(else_)
    ListLiteral(elements~) =>
      elements
      .iter()
      .any(fn(value) { expr_contains_aggregate_everywhere(value) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        expr_contains_aggregate_everywhere(value)
      })
    FieldAccess(expr~, ..) => expr_contains_aggregate_everywhere(expr)
    Unnest(operand~, ..) => expr_contains_aggregate_everywhere(operand)
    Literal(..) | Column(..) | SequenceCall(..) => false
  }
}

///|
fn option_has_aggregate(value : Expr?) -> Bool {
  match value {
    Some(inner) => expr_contains_aggregate_everywhere(inner)
    None => false
  }
}

///|
/// Whether an expression binds a COLUMN that is not inside an aggregate call.
///
/// This is DuckDB's `HasBoundColumns()` for GROUP BY ALL: the argument of an aggregate is
/// aggregated, so a column there does not need to be a group key, while a column in a window's
/// own clauses (or its argument, when that is not an aggregate) does.
fn expr_has_column_outside_aggregate(expr : Expr) -> Bool {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => false
    InSubquery(..) => false
    ArraySubquery(..) => false
    UnpackStar(..) => false
    // A lambda body's captures are columns of the enclosing scope, so a mention there counts.
    Lambda(body~, ..) => expr_has_column_outside_aggregate(body)
    Column(..) => true
    // An aggregate's arguments are read before grouping, so they are not bound columns.
    Aggregate(..) => false
    ExportState(expr~) => expr_has_column_outside_aggregate(expr)
    Window(arg~, filter~, partition_by~, order_by~, offset~, default_value~, ..) =>
      option_has_column_outside(arg) ||
      option_has_column_outside(filter) ||
      partition_by
      .iter()
      .any(fn(value) { expr_has_column_outside_aggregate(value) }) ||
      order_by
      .iter()
      .any(fn(key) { expr_has_column_outside_aggregate(key.expr) }) ||
      option_has_column_outside(offset) ||
      option_has_column_outside(default_value)
    Unary(operand~, ..) => expr_has_column_outside_aggregate(operand)
    Binary(left~, right~, ..) =>
      expr_has_column_outside_aggregate(left) ||
      expr_has_column_outside_aggregate(right)
    Cast(expr~, ..) | TryCast(expr~, ..) =>
      expr_has_column_outside_aggregate(expr)
    IsNull(expr~, ..) => expr_has_column_outside_aggregate(expr)
    IsDistinct(expr~, other~, ..) =>
      expr_has_column_outside_aggregate(expr) ||
      expr_has_column_outside_aggregate(other)
    Call(args~, named~, ..) =>
      args.iter().any(fn(value) { expr_has_column_outside_aggregate(value) }) ||
      named
      .iter()
      .any(fn(entry) {
        let (_, value) = entry
        expr_has_column_outside_aggregate(value)
      })
    Case(conditions~, results~, else_~) =>
      conditions
      .iter()
      .any(fn(value) { expr_has_column_outside_aggregate(value) }) ||
      results.iter().any(fn(value) { expr_has_column_outside_aggregate(value) }) ||
      option_has_column_outside(else_)
    ListLiteral(elements~) =>
      elements
      .iter()
      .any(fn(value) { expr_has_column_outside_aggregate(value) })
    StructLiteral(fields~) =>
      fields
      .iter()
      .any(fn(field) {
        let (_, value) = field
        expr_has_column_outside_aggregate(value)
      })
    FieldAccess(expr~, ..) => expr_has_column_outside_aggregate(expr)
    Unnest(operand~, ..) => expr_has_column_outside_aggregate(operand)
    Literal(..) | SequenceCall(..) => false
  }
}

///|
fn option_has_column_outside(value : Expr?) -> Bool {
  match value {
    Some(inner) => expr_has_column_outside_aggregate(inner)
    None => false
  }
}

///|
/// Whether any select item contains an aggregate call anywhere, windows included.
fn items_have_aggregate_everywhere(items : Array[SelectItem]) -> Bool {
  for item in items {
    match item {
      Star | StarExpr(..) => ()
      Item(expr~, ..) =>
        if expr_contains_aggregate_everywhere(expr) {
          return true
        }
    }
  }
  false
}

///|
/// The group keys `GROUP BY ALL` infers from the select list.
///
/// The rule is DuckDB 2.0.1's, measured through `Cannot mix aggregates...` and `Cannot group on
/// a window clause`: every select item that binds a column OUTSIDE an aggregate becomes a key;
/// an item that binds columns AND contains an aggregate is the invalid mix; and a WINDOW item
/// with bound columns is refused because the window would be computed before the groups exist.
/// An item with no bound columns (an aggregate, a constant, or a window over aggregates) is
/// not a key, so `SELECT 1, count(*) ... GROUP BY ALL` answers one row.
fn group_by_all_keys(
  select_items : Array[SelectItem],
  having : Expr?,
) -> Array[Expr] raise EngineError {
  let groups : Array[Expr] = []
  for item in select_items {
    match item {
      Star | StarExpr(..) =>
        raise EngineError::NotSupported(
          feature="SELECT * with GROUP BY",
          detail="list the grouped columns explicitly",
        )
      Item(expr~, ..) => {
        // An inferred UNNEST key is refused by name rather than expanded. `GROUP BY ALL`
        // chooses its keys from the select list, so there is no written key to say whether the
        // expansion belongs before or after the aggregate; DuckDB answers the same rejection
        // (measured on 2.0.1), which makes this a query error, not a gap.
        if contains_unnest(expr) {
          raise EngineError::Binder(
            message="Cannot group on an UNNEST or UNLIST clause",
          )
        }
        if expr_has_column_outside_aggregate(expr) {
          if expr_contains_aggregate_everywhere(expr) {
            raise EngineError::Binder(
              message="Cannot mix aggregates with non-aggregated columns",
            )
          }
          if contains_window(expr) {
            raise EngineError::Binder(message="Cannot group on a window clause")
          }
          // The key is kept as WRITTEN (including a `COLLATE` node): the aggregate operator
          // normalises it for the hash -- explicit COLLATE first, else the session
          // `default_collation` -- and the select item keeps the original value for the
          // projection.
          groups.push(expr)
        }
      }
    }
  }
  // DuckDB also adds every input column HAVING names to the inferred grouping set: `SELECT c0
  // ... GROUP BY ALL HAVING c1 > 0` groups by both c0 and c1 (measured on 2.0.1, which says so
  // in the corpus comment). A column already present as a key is not added twice.
  match having {
    Some(predicate) => {
      let columns : Array[Expr] = []
      collect_ungrouped_columns(predicate, columns)
      for column in columns {
        let mut present = false
        for group in groups {
          if select_exprs_equivalent(column, group) {
            present = true
          }
        }
        if !present {
          groups.push(column)
        }
      }
    }
    None => ()
  }
  groups
}

///|
/// Collect the input columns an expression names OUTSIDE any aggregate, in first-appearance
/// order. An aggregate's arguments are read before grouping, so a column inside one is not a
/// grouping key; a scalar subquery is a separate scope and is left alone.
fn collect_ungrouped_columns(expr : Expr, found : Array[Expr]) -> Unit {
  match expr {
    Column(..) => found.push(expr)
    Aggregate(..) => ()
    ScalarSubquery(..) => ()
    InSubquery(..) => ()
    ArraySubquery(..) => ()
    UnpackStar(..) => ()
    Literal(..) | SequenceCall(..) => ()
    Lambda(body~, ..) => collect_ungrouped_columns(body, found)
    ExportState(expr~) => collect_ungrouped_columns(expr, found)
    Unary(operand~, ..) => collect_ungrouped_columns(operand, found)
    Binary(left~, right~, ..) => {
      collect_ungrouped_columns(left, found)
      collect_ungrouped_columns(right, found)
    }
    Cast(expr~, ..) | TryCast(expr~, ..) =>
      collect_ungrouped_columns(expr, found)
    IsNull(expr~, ..) => collect_ungrouped_columns(expr, found)
    IsDistinct(expr~, other~, ..) => {
      collect_ungrouped_columns(expr, found)
      collect_ungrouped_columns(other, found)
    }
    Call(args~, named~, ..) => {
      for arg in args {
        collect_ungrouped_columns(arg, found)
      }
      for entry in named {
        let (_, value) = entry
        collect_ungrouped_columns(value, found)
      }
    }
    Unnest(operand~, ..) => collect_ungrouped_columns(operand, found)
    Case(conditions~, results~, else_~) => {
      for condition in conditions {
        collect_ungrouped_columns(condition, found)
      }
      for result in results {
        collect_ungrouped_columns(result, found)
      }
      match else_ {
        Some(value) => collect_ungrouped_columns(value, found)
        None => ()
      }
    }
    ListLiteral(elements~) =>
      for element in elements {
        collect_ungrouped_columns(element, found)
      }
    StructLiteral(fields~) =>
      for field in fields {
        let (_, value) = field
        collect_ungrouped_columns(value, found)
      }
    FieldAccess(expr~, ..) => collect_ungrouped_columns(expr, found)
    Window(arg~, filter~, partition_by~, order_by~, offset~, default_value~, ..) => {
      match arg {
        Some(value) => collect_ungrouped_columns(value, found)
        None => ()
      }
      match filter {
        Some(value) => collect_ungrouped_columns(value, found)
        None => ()
      }
      for value in partition_by {
        collect_ungrouped_columns(value, found)
      }
      for key in order_by {
        collect_ungrouped_columns(key.expr, found)
      }
      match offset {
        Some(value) => collect_ungrouped_columns(value, found)
        None => ()
      }
      match default_value {
        Some(value) => collect_ungrouped_columns(value, found)
        None => ()
      }
    }
  }
}

///|
/// Bind every group key, and refuse the two shapes DuckDB refuses by category.
///
/// `GROUP BY DEFAULT` and `GROUP BY SUM(41)` are REJECTIONS, not unimplemented features: the
/// corpus records them as `statement error`. They are checked here, before a starred select
/// list is refused, so the error the user gets names the GROUP BY problem.
fn validate_group_keys(
  schema : Schema,
  groups : Array[Expr],
) -> Unit raise EngineError {
  // A struct unnest expands COLUMNS, and a group key is one expression: DuckDB refuses this
  // shape by name ("UNNEST of struct cannot be used in GROUP BY clause", measured on 2.0.1), so
  // it is a query error here rather than a missing feature.
  reject_struct_unnest_group_keys(schema, groups)
  for group in groups {
    if contains_aggregate(group) {
      raise EngineError::Binder(
        message="GROUP BY clause cannot contain aggregates",
      )
    }
    // A window in a group key is DuckDB's rejection, not a missing feature: measured on the
    // pinned 2.0.1 oracle, `GROUP BY unnest([row_number() OVER ()])` is the Binder error
    // "GROUP BY clause cannot contain window functions!" (the corpus's `statement error` step
    // in unnest_group_by.test). The grouped-with-unnest planner already raises this; the plain
    // grouped path left the window to `bind_expr`, whose refusal is NOT_SUPPORTED and would
    // report a query error as an unimplemented capability.
    if contains_window(group) {
      raise EngineError::Binder(
        message="GROUP BY clause cannot contain window functions",
      )
    }
    match group {
      Column(name~, ..) =>
        if name.to_lower() == "default" {
          raise EngineError::Binder(
            message="GROUP BY clause cannot contain DEFAULT",
          )
        }
      _ => ()
    }
    ignore(bind_expr(schema, group))
  }
}

///|
/// The aggregate stage of a grouped query that also has windows.
///
/// DuckDB evaluates windows AFTER grouping, over the grouped rows. This engine keeps that order
/// with the existing operators: the aggregate computes one value per group key and per
/// aggregate expression, and the window operator then runs over that relation. The names below
/// are internal -- they start with NUL, which no SQL identifier can contain -- so a user column
/// can never be mistaken for one of them.
priv struct GroupedStage {
  groups : Array[Expr]
  aggregates : Array[Expr]
  group_names : Array[String]
  aggregate_names : Array[String]
  items : Array[SelectItem]
  names : Array[String]
  types : Array[LogicalType]
}

///|
/// The internal name of the k-th group key or aggregate column.
fn grouped_internal_name(kind : String, index : Int32) -> String {
  "\u{0}__" + kind + "_" + index.to_string()
}

///|
/// Collect the aggregate expressions a select expression needs, in first-appearance order.
///
/// The arguments of an aggregate are walked too, only so that an invalid nested aggregate is
/// still collected (and then refused by the aggregate executor) rather than silently dropped.
fn collect_grouped_aggregates(expr : Expr, found : Array[Expr]) -> Unit {
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => ()
    InSubquery(..) => ()
    ArraySubquery(..) => ()
    UnpackStar(..) => ()
    // A lambda body's aggregate is computed from the enclosing grouped window stage, so it is
    // collected and substituted like one anywhere else in the expression.
    Lambda(body~, ..) => collect_grouped_aggregates(body, found)
    // The WRAPPER is collected, not the call inside it: the stage's item then computes the
    // state (execute_aggregate has an EXPORT_STATE arm), and substituting the expression finds
    // this exact node again.
    ExportState(..) =>
      if !found
        .iter()
        .any(fn(existing) { select_exprs_equivalent(existing, expr) }) {
        found.push(expr)
      }
    Aggregate(arg~, extra~, order_by~, filter~, ..) => {
      if !found
        .iter()
        .any(fn(existing) { select_exprs_equivalent(existing, expr) }) {
        found.push(expr)
      }
      match arg {
        Some(inner) => collect_grouped_aggregates(inner, found)
        None => ()
      }
      match extra {
        Some(inner) => collect_grouped_aggregates(inner, found)
        None => ()
      }
      // A nested aggregate in the filter is collected too, so the aggregate executor refuses it
      // rather than silently dropping it.
      match filter {
        Some(inner) => collect_grouped_aggregates(inner, found)
        None => ()
      }
      for key in order_by {
        collect_grouped_aggregates(key.expr, found)
      }
    }
    Unary(operand~, ..) => collect_grouped_aggregates(operand, found)
    Binary(left~, right~, ..) => {
      collect_grouped_aggregates(left, found)
      collect_grouped_aggregates(right, found)
    }
    Cast(expr~, ..) | TryCast(expr~, ..) =>
      collect_grouped_aggregates(expr, found)
    IsNull(expr~, ..) => collect_grouped_aggregates(expr, found)
    IsDistinct(expr~, other~, ..) => {
      collect_grouped_aggregates(expr, found)
      collect_grouped_aggregates(other, found)
    }
    Call(args~, named~, ..) => {
      args.each(fn(value) { collect_grouped_aggregates(value, found) })
      named.each(fn(entry) {
        let (_, value) = entry
        collect_grouped_aggregates(value, found)
      })
    }
    Case(conditions~, results~, else_~) => {
      conditions.each(fn(value) { collect_grouped_aggregates(value, found) })
      results.each(fn(value) { collect_grouped_aggregates(value, found) })
      match else_ {
        Some(value) => collect_grouped_aggregates(value, found)
        None => ()
      }
    }
    ListLiteral(elements~) =>
      elements.each(fn(value) { collect_grouped_aggregates(value, found) })
    StructLiteral(fields~) =>
      fields.each(fn(field) {
        let (_, value) = field
        collect_grouped_aggregates(value, found)
      })
    FieldAccess(expr~, ..) => collect_grouped_aggregates(expr, found)
    Unnest(operand~, ..) => collect_grouped_aggregates(operand, found)
    Window(arg~, filter~, partition_by~, order_by~, offset~, default_value~, ..) => {
      match arg {
        Some(inner) => collect_grouped_aggregates(inner, found)
        None => ()
      }
      match filter {
        Some(inner) => collect_grouped_aggregates(inner, found)
        None => ()
      }
      partition_by.each(fn(value) { collect_grouped_aggregates(value, found) })
      order_by.each(fn(key) { collect_grouped_aggregates(key.expr, found) })
      match offset {
        Some(inner) => collect_grouped_aggregates(inner, found)
        None => ()
      }
      match default_value {
        Some(inner) => collect_grouped_aggregates(inner, found)
        None => ()
      }
    }
    Literal(..) | Column(..) | SequenceCall(..) => ()
  }
}

///|
/// Collect the aggregate expressions one lifted window call needs.
fn collect_window_call_aggregates(
  call : WindowCall,
  found : Array[Expr],
) -> Unit {
  let collect_option = fn(value : Expr?) {
    match value {
      Some(inner) => collect_grouped_aggregates(inner, found)
      None => ()
    }
  }
  collect_option(call.arg)
  collect_option(call.filter)
  collect_option(call.offset)
  collect_option(call.default_value)
  call.partition_by.each(fn(value) { collect_grouped_aggregates(value, found) })
  call.order_by.each(fn(key) { collect_grouped_aggregates(key.expr, found) })
}

///|
/// Build the aggregate stage a grouped query with windows computes once per group.
fn build_grouped_stage(
  schema : Schema,
  groups : Array[Expr],
  select_items : Array[SelectItem],
  calls : Array[WindowCall],
) -> GroupedStage raise EngineError {
  let aggregates : Array[Expr] = []
  for item in select_items {
    match item {
      Star | StarExpr(..) => ()
      Item(expr~, ..) => collect_grouped_aggregates(expr, aggregates)
    }
  }
  for call in calls {
    collect_window_call_aggregates(call, aggregates)
  }
  let group_names : Array[String] = []
  let aggregate_names : Array[String] = []
  let items : Array[SelectItem] = []
  let names : Array[String] = []
  let types : Array[LogicalType] = []
  for i = 0; i < groups.length(); i = i + 1 {
    let name = grouped_internal_name("group", i)
    group_names.push(name)
    names.push(name)
    types.push(bind_expr(schema, groups[i]).bound_type())
    items.push(Item(expr=groups[i], as_name=Some(name)))
  }
  for j = 0; j < aggregates.length(); j = j + 1 {
    let name = grouped_internal_name("aggregate", j)
    aggregate_names.push(name)
    names.push(name)
    types.push(bind_expr(schema, aggregates[j]).bound_type())
    items.push(Item(expr=aggregates[j], as_name=Some(name)))
  }
  { groups, aggregates, group_names, aggregate_names, items, names, types, }
}

///|
/// Rewrite an expression to read the grouped rows: a group key becomes its column, an aggregate
/// becomes the column the aggregate stage computed, and everything else is rebuilt around them.
///
/// The arguments of an aggregate are NOT rewritten: they are read from the input rows before
/// grouping, so a group column there would not exist yet.
fn substitute_grouped_expr(expr : Expr, stage : GroupedStage) -> Expr {
  for i = 0; i < stage.groups.length(); i = i + 1 {
    if select_exprs_equivalent(expr, stage.groups[i]) {
      return Column(name=stage.group_names[i], qualifier=None)
    }
  }
  match expr {
    // A scalar subquery is a separate scope, and it has already been folded into a literal by
    // resolve_subqueries_in_select. It is a leaf here so this walker can never reach into
    // another query's scope, and so a construct inside it is judged by that query's own rules.
    ScalarSubquery(..) => expr
    InSubquery(..) => expr
    ArraySubquery(..) => expr
    UnpackStar(..) => expr
    // The body's aggregates are stage aggregates too, so rebuild it with the substitution.
    Lambda(params~, body~) =>
      Lambda(params~, body=substitute_grouped_expr(body, stage))
    // An exported aggregate is a stage aggregate like any other: the collector records the
    // EXPORT_STATE expression itself, so the match below finds it and the stage's item computes
    // the state.
    ExportState(..) => {
      for j = 0; j < stage.aggregates.length(); j = j + 1 {
        if select_exprs_equivalent(expr, stage.aggregates[j]) {
          return Column(name=stage.aggregate_names[j], qualifier=None)
        }
      }
      expr
    }
    Aggregate(..) => {
      for j = 0; j < stage.aggregates.length(); j = j + 1 {
        if select_exprs_equivalent(expr, stage.aggregates[j]) {
          return Column(name=stage.aggregate_names[j], qualifier=None)
        }
      }
      // The collector should have found every aggregate. Leaving one in place makes the binder
      // say what is wrong instead of this pass inventing a value for it.
      expr
    }
    Unary(op~, operand~) =>
      Unary(op~, operand=substitute_grouped_expr(operand, stage))
    Binary(op~, left~, right~) =>
      Binary(
        op~,
        left=substitute_grouped_expr(left, stage),
        right=substitute_grouped_expr(right, stage),
      )
    Cast(expr~, target~) =>
      Cast(expr=substitute_grouped_expr(expr, stage), target~)
    TryCast(expr~, target~) =>
      TryCast(expr=substitute_grouped_expr(expr, stage), target~)
    IsNull(expr~, negated~) =>
      IsNull(expr=substitute_grouped_expr(expr, stage), negated~)
    IsDistinct(expr~, other~, negated~) =>
      IsDistinct(
        expr=substitute_grouped_expr(expr, stage),
        other=substitute_grouped_expr(other, stage),
        negated~,
      )
    Call(name~, args~, named~) =>
      Call(
        name~,
        args=args.map(value => substitute_grouped_expr(value, stage)),
        named=named.map(fn(entry) {
          let (field_name, value) = entry
          (field_name, substitute_grouped_expr(value, stage))
        }),
      )
    Case(conditions~, results~, else_~) =>
      Case(
        conditions=conditions.map(value => substitute_grouped_expr(value, stage)),
        results=results.map(value => substitute_grouped_expr(value, stage)),
        else_=match else_ {
          Some(value) => Some(substitute_grouped_expr(value, stage))
          None => None
        },
      )
    ListLiteral(elements~) =>
      ListLiteral(
        elements=elements.map(value => substitute_grouped_expr(value, stage)),
      )
    StructLiteral(fields~) =>
      StructLiteral(
        fields=fields.map(fn(field) {
          let (name, value) = field
          (name, substitute_grouped_expr(value, stage))
        }),
      )
    FieldAccess(expr~, field~) =>
      FieldAccess(expr=substitute_grouped_expr(expr, stage), field~)
    Unnest(operand~, recursive~, max_depth~) =>
      Unnest(
        operand=substitute_grouped_expr(operand, stage),
        recursive~,
        max_depth~,
      )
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
    ) =>
      Window(
        func~,
        arg=match arg {
          Some(value) => Some(substitute_grouped_expr(value, stage))
          None => None
        },
        extra=match extra {
          Some(value) => Some(substitute_grouped_expr(value, stage))
          None => None
        },
        filter=match filter {
          Some(value) => Some(substitute_grouped_expr(value, stage))
          None => None
        },
        partition_by=partition_by.map(value => {
          substitute_grouped_expr(value, stage)
        }),
        order_by=order_by.map(fn(key) {
          {
            expr: substitute_grouped_expr(key.expr, stage),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
        }),
        aggregate_order_by=aggregate_order_by.map(fn(key) {
          {
            expr: substitute_grouped_expr(key.expr, stage),
            descending: key.descending,
            nulls_first: key.nulls_first,
          }
        }),
        distinct~,
        frame~,
        offset=match offset {
          Some(value) => Some(substitute_grouped_expr(value, stage))
          None => None
        },
        default_value=match default_value {
          Some(value) => Some(substitute_grouped_expr(value, stage))
          None => None
        },
        window_ref~,
      )
    Literal(..) | Column(..) | SequenceCall(..) => expr
  }
}

///|
/// Rewrite one lifted window call onto the grouped rows.
fn substitute_grouped_call(
  call : WindowCall,
  stage : GroupedStage,
) -> WindowCall {
  {
    func: call.func,
    arg: match call.arg {
      Some(value) => Some(substitute_grouped_expr(value, stage))
      None => None
    },
    extra: match call.extra {
      Some(value) => Some(substitute_grouped_expr(value, stage))
      None => None
    },
    distinct: call.distinct,
    aggregate_order_by: call.aggregate_order_by.map(fn(key) {
      {
        expr: substitute_grouped_expr(key.expr, stage),
        descending: key.descending,
        nulls_first: key.nulls_first,
      }
    }),
    filter: match call.filter {
      Some(value) => Some(substitute_grouped_expr(value, stage))
      None => None
    },
    partition_by: call.partition_by.map(value => {
      substitute_grouped_expr(value, stage)
    }),
    order_by: call.order_by.map(fn(key) {
      {
        expr: substitute_grouped_expr(key.expr, stage),
        descending: key.descending,
        nulls_first: key.nulls_first,
      }
    }),
    frame: call.frame,
    offset: match call.offset {
      Some(value) => Some(substitute_grouped_expr(value, stage))
      None => None
    },
    default_value: match call.default_value {
      Some(value) => Some(substitute_grouped_expr(value, stage))
      None => None
    },
  }
}

///|
/// Rewrite a select list onto the grouped rows.
fn substitute_grouped_items(
  items : Array[SelectItem],
  stage : GroupedStage,
) -> Array[SelectItem] {
  // The OUTPUT name is fixed from the ORIGINAL expression: after substitution the expression is
  // an internal column reference, and letting that become the output name would rename the
  // result and break the outer ORDER BY (which resolves against output names).
  let out : Array[SelectItem] = []
  let mut position = 0
  for item in items {
    match item {
      Star | StarExpr(..) => out.push(item)
      Item(expr~, as_name~) => {
        let name = match as_name {
          Some(value) => value
          None => default_output_name(expr, position)
        }
        out.push(
          Item(expr=substitute_grouped_expr(expr, stage), as_name=Some(name)),
        )
      }
    }
    position = position + 1
  }
  out
}

///|
/// The schema of the grouped rows, before the window columns are appended.
fn grouped_stage_schema(stage : GroupedStage) -> Schema {
  { names: stage.names, types: stage.types, origins: None, collations: None, }
}

///|
/// Bind the window calls of a grouped query against the grouped rows.
fn bind_grouped_windows(
  stage : GroupedStage,
  calls : Array[WindowCall],
) -> Array[WindowSpec] raise EngineError {
  let rewritten = calls.map(fn(call) { substitute_grouped_call(call, stage) })
  bind_windows(grouped_stage_schema(stage), rewritten)
}
