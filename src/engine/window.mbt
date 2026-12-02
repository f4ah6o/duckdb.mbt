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
  filter : Expr?
  partition_by : Array[Expr]
  order_by : Array[OrderKey]
  frame : WindowFrame?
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
  filter : BoundExpr?
  /// The expressions that decide which rows share a window. Empty means one window over the
  /// whole input, which is the same code path with one partition.
  partition_by : Array[BoundExpr]
  order_by : Array[PlanSortKey]
  frame : WindowFrame?
  out_type : LogicalType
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
    AggFunc::ApproxQuantile(_) => "approx_quantile"
    AggFunc::ApproxQuantileList(_) => "approx_quantile"
    AggFunc::ArgMax => "arg_max"
    AggFunc::ArgMin => "arg_min"
    AggFunc::ArgMaxN(_) => "arg_max(v, k, n)"
    AggFunc::ArgMinN(_) => "arg_min(v, k, n)"
    AggFunc::ApproxTopK => "approx_top_k"
    AggFunc::List => "list"
    AggFunc::StddevSamp => "stddev_samp"
    AggFunc::First => "first"
    AggFunc::Last => "last"
  }
}

///|
/// Whether an expression contains a window call.
fn contains_window(expr : Expr) -> Bool {
  match expr {
    Window(..) => true
    Unary(operand~, ..) => contains_window(operand)
    Binary(left~, right~, ..) => contains_window(left) || contains_window(right)
    Cast(expr~, ..) | TryCast(expr~, ..) => contains_window(expr)
    IsNull(expr~, ..) => contains_window(expr)
    IsDistinct(expr~, other~, ..) =>
      contains_window(expr) || contains_window(other)
    Call(args~, ..) => args.iter().any(fn(a) { contains_window(a) })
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
    Unnest(operand~) => contains_window(operand)
    Aggregate(arg~, extra~, order_by~, ..) => {
      let in_arg = match arg {
        Some(inner) => contains_window(inner)
        None => false
      }
      let in_extra = match extra {
        Some(inner) => contains_window(inner)
        None => false
      }
      in_arg ||
      in_extra ||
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
/// Rewrite one expression: every window call in it becomes a placeholder column.
fn lift_window_expr(expr : Expr, found : Array[WindowCall]) -> Expr {
  match expr {
    Window(func~, arg~, filter~, partition_by~, order_by~, frame~) => {
      found.push({ func, arg, filter, partition_by, order_by, frame, })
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
    Call(name~, args~) =>
      Call(name~, args=args.map(fn(a) { lift_window_expr(a, found) }))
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
    Unnest(operand~) => Unnest(operand=lift_window_expr(operand, found))
    Aggregate(func~, arg~, extra~, distinct~, order_by~) => {
      let lifted_arg = match arg {
        Some(inner) => Some(lift_window_expr(inner, found))
        None => None
      }
      let lifted_extra = match extra {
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
    partition_by.push(bind_expr(schema, expr))
  }
  let order_by : Array[PlanSortKey] = []
  for key in call.order_by {
    order_by.push({
      bound: bind_expr(schema, key.expr),
      descending: key.descending,
      // DuckDB's default, oracle-checked: NULLS LAST in both directions.
      nulls_first: match key.nulls_first {
        Some(value) => value
        None => false
      },
    })
  }
  // A window over unordered rows would take its frames, and row_number's numbering, from an
  // arbitrary row order. DuckDB accepts it and numbers in scan order; this engine refuses
  // instead, because "arbitrary" here means "whatever the scan happened to return", which is
  // not a rule to answer with.
  if order_by.length() == 0 {
    raise EngineError::NotSupported(
      feature="a window function without ORDER BY",
      detail="every window function here needs an explicit ORDER BY: without one the frame, and row_number's numbering, would be defined by an arbitrary row order rather than by a rule",
    )
  }
  // The frame is carried as written. Ranking functions (row_number, ntile) ignore it by
  // definition -- DuckDB accepts any frame there and answers the same ranks, which was checked
  // against 2.0.1 -- so validation belongs to the aggregate branch, the only reader of a frame.
  let frame : WindowFrame? = call.frame
  match call.func {
    WindowFunc::RowNumber => {
      if call.arg is Some(_) {
        raise EngineError::Binder(message="row_number() takes no arguments")
      }
      {
        func: WindowFunc::RowNumber,
        arg: None,
        filter: None,
        partition_by,
        order_by,
        // The frame is carried but never read for row_number: SQL defines a rank over the
        // ordering alone, and DuckDB answers a framed row_number exactly as an unframed one.
        frame,
        // DuckDB's row_number is BIGINT, and the corpus compares it as one.
        out_type: BigInt,
      }
    }
    WindowFunc::Ntile => {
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
        filter: None,
        partition_by,
        order_by,
        // Carried but never read: a bucket number cannot depend on which neighbours a frame
        // would have included, so a written frame is ignored exactly as DuckDB ignores it.
        frame,
        // DuckDB's ntile is BIGINT, and the corpus compares it as one.
        out_type: BigInt,
      }
    }
    WindowFunc::FrameAggregate(func) => {
      // A window aggregate must name its frame. DuckDB's default is
      // RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, whose END is the current row's PEER
      // GROUP -- rows equal on the window's ORDER BY. Peer groups are exactly what this engine
      // does not implement, so the default is refused by name rather than approximated with
      // ROWS arithmetic, which would include or exclude tied rows the user never asked about.
      let declared = match frame {
        Some(value) => value
        None =>
          raise EngineError::NotSupported(
            feature="a window aggregate without an explicit ROWS frame",
            detail="DuckDB's default frame ends at the current row's PEER GROUP; this engine does not implement peer groups, so a window aggregate must write the ROWS frame it means, as in `sum(x) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)`",
          )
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
      let bound_filter = match call.filter {
        Some(predicate) => {
          let bound = bind_expr(schema, predicate)
          if bound.bound_type() != Boolean {
            raise EngineError::Binder(
              message="FILTER condition must be BOOLEAN",
            )
          }
          Some(bound)
        }
        None => None
      }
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
        filter: bound_filter,
        partition_by,
        order_by,
        frame: Some(frame),
        out_type,
      }
    }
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
    WindowFrameMode::Range =>
      raise EngineError::NotSupported(
        feature="window frame RANGE",
        detail="a RANGE frame is measured in VALUES of the window's ORDER BY, so rows that tie with the current one are in the frame together -- that is a peer group, and this engine implements only ROWS, which counts rows",
      )
    WindowFrameMode::Groups =>
      raise EngineError::NotSupported(
        feature="window frame GROUPS",
        detail="a GROUPS frame counts PEER GROUPS, which this engine does not implement; only ROWS, which counts rows, is implemented",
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
/// interpreted: the MODE has already been checked to be ROWS at bind time, the two bounds are
/// turned into positions relative to the current row, and the partition's edges CLIP the result
/// instead of being clamped into it -- `ROWS BETWEEN 5 FOLLOWING AND 10 FOLLOWING` near the end
/// of a partition is empty, not one row.
fn frame_positions(
  start : FrameBound,
  end : FrameBound,
  position : Int32,
  partition_size : Int32,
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
    FrameBound::CurrentRow => at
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
/// Compute one window column.
///
/// The output is written back at each row's OWN index: a window function adds a column, it does
/// not reorder the relation. Frames are measured within a partition, so a partition's edges --
/// not the relation's -- decide where a frame is clipped.
fn compute_window_column(
  rel : Relation,
  spec : WindowSpec,
) -> Column raise EngineError {
  let n = rel.row_count
  let values : Array[Scalar] = Array::make(n, Scalar::Null)
  // The filter is one column for the whole relation, evaluated once, not once per frame.
  let keep : Array[Bool] = Array::make(n, true)
  match spec.filter {
    Some(predicate) => {
      let mask = eval_bound(rel, predicate)
      for r = 0; r < n; r = r + 1 {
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
  let partitions = window_partitions(rel, spec)
  for partition in partitions {
    let rows = partition.rows
    let size = rows.length()
    for position = 0; position < size; position = position + 1 {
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
          )
          let frame_row_indices = frame_rows(
            rows,
            first,
            last,
            position,
            frame.exclusion,
            keep,
          )
          values[row] = eval_aggregate(
            argument,
            None,
            func,
            frame_row_indices,
            frame_row_indices.length(),
            None,
          )
        }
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
