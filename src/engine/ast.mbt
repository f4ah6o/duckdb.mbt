///|
/// Unary operators.
#derive(Eq, Debug)
pub(all) enum UnaryOp {
  /// Numeric negation.
  Negate
  /// Unary plus: a no-op that keeps the operand's type.
  Plus
  /// SQL NOT.
  Not
}

///|
/// Binary operators.
#derive(Eq, Debug)
pub(all) enum BinaryOp {
  /// `+`
  Add
  /// `-`
  Subtract
  /// `*`
  Multiply
  /// `/`
  Divide
  /// `//`: DuckDB's integer division. Integer operands truncate toward zero and keep an
  /// integer type; a non-integer operand is refused rather than silently treated as `/`.
  IntDivide
  /// `%`
  Modulo
  /// `=`
  Eq
  /// `<>` / `!=`
  NotEq
  /// `<`
  Lt
  /// `<=`
  LtEq
  /// `>`
  Gt
  /// `>=`
  GtEq
  /// SQL AND (three-valued).
  And
  /// SQL OR (three-valued).
  Or
}

///|
/// Aggregate functions implemented so far.
#derive(Eq, Debug)
pub(all) enum AggFunc {
  /// `COUNT(*)` or `COUNT(expr)`.
  Count
  /// `SUM(expr)`.
  Sum
  /// `MIN(expr)`.
  Min
  /// `MAX(expr)`.
  Max
  /// `min(value, n)`: a LIST of the `n` smallest values.
  ///
  /// The output order is DuckDB's and was checked against it: ascending for `min`, descending
  /// for `max`, and every value when the group holds fewer than `n`.
  MinN(Int32)
  /// `max(value, n)`: a LIST of the `n` largest values.
  MaxN(Int32)
  /// `AVG(expr)`.
  Avg
  /// `quantile_cont(expr, p)`, exact: sort the group and interpolate at `p`.
  QuantileCont(Double)
  /// `approx_quantile(expr, p)`.
  ///
  /// DuckDB's `approx_quantile` is a t-digest sketch and returns an APPROXIMATE quantile. This
  /// engine returns the EXACT quantile instead -- the same definition `quantile_cont` uses -- and
  /// keeps the argument's type rather than forcing DOUBLE, so `approx_quantile(decimal_col, 0.5)`
  /// is exact rather than a sketch estimate. That is a deliberate semantic deviation, recorded in
  /// docs/HANDOFF.md: the name promises an approximation, and this returns the precise answer.
  ApproxQuantile(Double)
  /// `approx_quantile(expr, [p1, p2, ...])`: one exact quantile per percentile, as a LIST.
  ///
  /// DuckDB returns a LIST from the list form, with the argument's type as the element type. The
  /// same semantic deviation as the scalar form applies and is stated again on purpose: this is
  /// the EXACT quantile for every percentile, not a t-digest sketch. The returned list has one
  /// element per percentile in the order the percentiles were written.
  ApproxQuantileList(Array[Double])
  /// `arg_max(value, key)`: the `value` from the row whose `key` is greatest.
  ArgMax
  /// `arg_min(value, key)`: the `value` from the row whose `key` is least.
  ArgMin
  /// `arg_max(value, key, n)`: a LIST of the `value`s from the `n` rows whose keys rank
  /// highest.
  ///
  /// The count lives in the function, like `quantile_cont`'s percentile, because DuckDB
  /// requires it to be a constant. The `key` stays in the expression's `extra` slot, so this
  /// shape keeps one expression per SQL argument.
  ArgMaxN(Int32)
  /// `arg_min(value, key, n)`: a LIST of the `value`s from the `n` rows whose keys rank
  /// lowest.
  ArgMinN(Int32)
  /// `approx_top_k(value, k)`: the `k` most frequent values of `value`, as a LIST.
  ///
  /// SEMANTIC DEVIATION, stated loudly on purpose. DuckDB's `approx_top_k` is a SpaceSaving
  /// sketch: its contract is an APPROXIMATE answer, and its tie order follows the sketch's
  /// internal table. This implementation is EXACT -- every value in the group is counted, none
  /// is evicted, and no error term exists -- so the name over-promises and the answer is better
  /// than the name. Ties are broken by first occurrence in the input (or in the aggregate's own
  /// `ORDER BY`, when one is given), never by the sketch's table order, so the result is a
  /// function of the input rows alone. A caller depending on DuckDB's sketch values, or on its
  /// tie order, must not assume they match. Recorded in docs/HANDOFF.md.
  ApproxTopK
  /// `list(expr)`: every value in the group, as a LIST in the group's row order.
  ///
  /// Oracle-checked against DuckDB 2.0.1: a NULL row contributes a NULL ELEMENT (it is not
  /// skipped), the element order is the group's row order (or the aggregate's own `ORDER BY`
  /// when one is given), and an empty group answers NULL rather than an empty list.
  ///
  /// `list(DISTINCT x)` is refused by name rather than implemented: DuckDB answers it in its
  /// hash table's order (`list(DISTINCT x)` over (1),(1),(2) is `[2, 1]`, not `[1, 2]`), and
  /// that is an artifact of its internal table, not a defined ordering to reproduce.
  List
}

///|
/// The function a window call computes.
///
/// Only two shapes are implemented, deliberately: `row_number()`, and the aggregates that can
/// be recomputed over an arbitrary frame (`count`, `sum`, `min`, `max`, `avg`). Everything
/// else that DuckDB accepts after `OVER` is refused by name at parse time, because a window
/// function that silently computes over the wrong frame is worse than one that says no.
#derive(Eq, Debug)
pub(all) enum WindowFunc {
  /// `row_number()`: the 1-based position of the row in the window's ordering.
  ///
  /// DuckDB returns BIGINT, and the frame clause is ignored by definition (it cannot change a
  /// rank), which is why a frame may be written on it and has no effect.
  RowNumber
  /// An aggregate recomputed over each row's frame instead of over a whole group.
  ///
  /// Named `FrameAggregate` rather than `Aggregate` because an enum constructor and
  /// `Expr::Aggregate` in one package make every bare `Aggregate(...)` ambiguous.
  FrameAggregate(AggFunc)
}

///|
/// One bound of a ROWS window frame.
#derive(Eq, Debug)
pub(all) enum FrameBound {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding
  /// `<n> PRECEDING`.
  Preceding(Int32)
  /// `CURRENT ROW`.
  CurrentRow
  /// `<n> FOLLOWING`.
  Following(Int32)
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing
}

///|
/// What a frame leaves out of its bounds.
#derive(Eq, Debug)
pub(all) enum WindowExclusion {
  /// No `EXCLUDE` clause (SQL's default, `EXCLUDE NO OTHERS`).
  NoOthers
  /// `EXCLUDE CURRENT ROW`: the frame keeps its bounds but drops the row being computed.
  CurrentRow
}

///|
/// A window frame.
///
/// The mode is fixed to ROWS. A RANGE frame is defined by PEER GROUPS -- rows equal on the
/// window's ORDER BY -- and that is a different rule, so it is refused by name rather than
/// approximated with ROWS arithmetic.
#derive(Eq, Debug)
pub(all) struct WindowFrame {
  start : FrameBound
  end : FrameBound
  exclusion : WindowExclusion
}

///|
/// A parsed expression, before types are known.
pub(all) enum Expr {
  /// A literal. `Null` carries `LogicalType::Null`.
  Literal(value~ : Scalar, logical_type~ : LogicalType)
  /// A column reference with an optional table qualifier.
  Column(name~ : String, qualifier~ : String?)
  /// Unary application.
  Unary(op~ : UnaryOp, operand~ : Expr)
  /// Binary application.
  Binary(op~ : BinaryOp, left~ : Expr, right~ : Expr)
  /// `CAST(expr AS type)` and `expr::type`.
  Cast(expr~ : Expr, target~ : LogicalType)
  /// `expr IS NULL` / `expr IS NOT NULL`.
  IsNull(expr~ : Expr, negated~ : Bool)
  /// `a IS DISTINCT FROM b` / `a IS NOT DISTINCT FROM b`: a total, never-NULL comparison.
  ///
  /// It is its own node rather than a desugaring: the SQL definition treats NULLs as equal to
  /// each other and returns a value for every row, and expressing that with the existing
  /// three-valued operators needs a boolean `IS TRUE` test the AST does not have. Keeping it
  /// explicit also lets the evaluator compare LISTs structurally, which `=` refuses to do.
  IsDistinct(expr~ : Expr, other~ : Expr, negated~ : Bool)
  /// A scalar function call. Names are resolved by the binder, so an unknown one is an explicit
  /// error rather than a column reference with a stray parenthesis.
  Call(name~ : String, args~ : Array[Expr])
  /// `unnest(list)`: a set-returning function that expands a LIST into rows.
  ///
  /// It is its own node rather than a scalar `Call` because it changes the SHAPE of the result,
  /// not only a value inside it: `SELECT unnest([1,2])` is two rows. A scalar registry that
  /// returns one value per input row cannot express that, and pretending it can would be a
  /// plausible wrong answer. It is valid only as a top-level select-list item; anywhere else the
  /// binder refuses it by name, which is what DuckDB does too ("UNNEST not supported here").
  Unnest(operand~ : Expr)
  /// `CASE WHEN cond THEN result ... [ELSE expr] END`, searched form.
  Case(conditions~ : Array[Expr], results~ : Array[Expr], else_~ : Expr?)
  /// `[a, b, c]`: a LIST literal.
  ///
  /// Elements are expressions rather than literal scalars so that `[v]` can list a column's
  /// value. The binder decides the element type; a mixture of non-NULL element types is
  /// refused there rather than coerced, because DuckDB would coerce and this engine does not.
  ListLiteral(elements~ : Array[Expr])
  /// An aggregate call. `arg` is `None` only for `COUNT(*)`; `extra` is the second
  /// argument of a two-argument aggregate (`arg_max`/`arg_min`'s key, `approx_top_k`'s `k`) and
  /// is `None` otherwise.
  ///
  /// `order_by` is the aggregate's OWN `ORDER BY`, parsed from inside the parentheses
  /// (`agg(args ORDER BY expr)`), not the query's. It is empty when the call has none, and it
  /// never reaches the enclosing SELECT's sort: the two are separate lists on purpose, because
  /// one orders the aggregate's input and the other orders the result rows.
  Aggregate(
    func~ : AggFunc,
    arg~ : Expr?,
    extra~ : Expr?,
    distinct~ : Bool,
    order_by~ : Array[OrderKey],
  )
  /// A window call: `func(...) [FILTER (WHERE ...)] OVER (...)`.
  ///
  /// It is its own node rather than a flag on `Aggregate` because it changes what the
  /// expression is computed over: an aggregate reduces a GROUP to one value, while a window
  /// call reads, for every row, a FRAME of the whole relation. The planner lifts every window
  /// call out of the select list into a window node that appends one column per call, and the
  /// select list then refers to that column; `bind_expr` refuses the node anywhere else, so a
  /// window in WHERE, GROUP BY or ORDER BY is a named error rather than a per-row evaluation.
  ///
  /// `PARTITION BY` and named windows are refused at parse time rather than carried here: this
  /// engine computes every window over the whole input, and a field that only ever said "no
  /// partitioning" would invite a later partial implementation.
  Window(
    func~ : WindowFunc,
    arg~ : Expr?,
    filter~ : Expr?,
    order_by~ : Array[OrderKey],
    frame~ : WindowFrame?,
  )
  /// A sequence call resolved against the catalog: `nextval('name')` when `advance` is true,
  /// `currval('name')` when it is false.
  ///
  /// The catalog entry is carried, not its value: a sequence advances once per evaluated row and
  /// the next statement must see that advance, so a copy would be a different sequence.
  SequenceCall(sequence~ : Sequence, advance~ : Bool)
}

///|
/// One entry in a SELECT list.
pub(all) enum SelectItem {
  /// `*`: every column of the source.
  Star
  /// An expression with an optional output alias.
  Item(expr~ : Expr, as_name~ : String?)
}

///|
/// A FROM source.
pub(all) enum FromSource {
  /// A named table with an optional alias.
  TableRef(name~ : String, as_name~ : String?)
  /// An inline VALUES list with an optional alias and optional column names.
  ValuesRef(
    rows~ : Array[Array[Expr]],
    as_name~ : String?,
    column_names~ : Array[String],
  )
  /// A derived table: `( SELECT ... ) [AS] alias [(column, ...)]`.
  ///
  /// The inner query is planned and executed once, and its relation is exposed to the outer
  /// query under `as_name` and `column_names`. It is deliberately **not** correlated: the inner
  /// query cannot see the outer scope, so a reference to an outer column fails during binding
  /// rather than being evaluated per outer row. `LATERAL` is refused at parse time by name.
  SubqueryRef(
    query~ : SelectStmt,
    as_name~ : String?,
    column_names~ : Array[String],
  )
}

///|
/// One ORDER BY key.
pub(all) struct OrderKey {
  /// The sort expression, evaluated in the projected scope.
  expr : Expr
  /// Descending when true.
  descending : Bool
  /// Explicit NULL placement; `None` means the DuckDB default, which is NULLS LAST for
  /// both directions (oracle-checked against DuckDB 2.0).
  nulls_first : Bool?
}

///|
/// Which set operation joins two SELECT bodies.
pub(all) enum SetOpKind {
  /// `UNION`: concatenate and remove duplicate rows.
  Union
  /// `UNION ALL`: concatenate and keep every row.
  UnionAll
}

///|
/// One `UNION [ALL] <select body>` term, left-associative with the body before it.
///
/// `INTERSECT` and `EXCEPT` are refused by name in the parser rather than parsed into a kind
/// this engine cannot execute: their semantics differ in more than the join step (duplicate
/// treatment is per-operator in SQL), and a kind enum that pretends otherwise would invite a
/// wrong answer later.
pub(all) struct SetOp {
  kind : SetOpKind
  /// The right-hand SELECT body. It carries no ORDER BY or LIMIT of its own: those belong to
  /// the combined result, which is how the grammar reads them.
  query : SelectStmt
}

///|
/// A SELECT statement.
pub(all) struct SelectStmt {
  /// `DISTINCT` requested. P1 reports this as not supported rather than ignoring it.
  distinct : Bool
  /// Projection list.
  items : Array[SelectItem]
  /// Optional FROM source; `SELECT 1` has none.
  from : FromSource?
  /// Optional WHERE predicate.
  where_ : Expr?
  /// ORDER BY keys, in priority order.
  order_by : Array[OrderKey]
  /// GROUP BY expressions. Only plain column references are supported in P2.
  group_by : Array[Expr]
  /// Optional LIMIT expression (must evaluate to a non-negative integer).
  limit : Expr?
  /// Optional OFFSET expression.
  offset : Expr?
  /// `UNION` / `UNION ALL` terms applied, left to right, after this SELECT body. Empty for an
  /// ordinary query. The body's own ORDER BY and LIMIT apply to the combined result, not to
  /// this body alone, which is why they stay on the outer `SelectStmt`.
  set_ops : Array[SetOp]
}

///|
/// A parsed statement.
pub(all) enum Statement {
  /// SELECT.
  Select(SelectStmt)
  /// CREATE TABLE.
  CreateTable(
    name~ : String,
    columns~ : Array[(String, LogicalType)],
    if_not_exists~ : Bool,
    /// `OR REPLACE`: drop an existing table of the same name before creating this one.
    or_replace~ : Bool,
  )
  /// CREATE TABLE ... AS SELECT.
  CreateTableAs(name~ : String, query~ : SelectStmt, or_replace~ : Bool)
  /// INSERT INTO ... SELECT ....
  InsertSelect(table~ : String, columns~ : Array[String], query~ : SelectStmt)
  /// DROP TABLE.
  DropTable(name~ : String, if_exists~ : Bool)
  /// INSERT INTO ... VALUES ....
  Insert(table~ : String, columns~ : Array[String], rows~ : Array[Array[Expr]])
  /// CREATE SEQUENCE.
  CreateSequence(name~ : String)
  /// `SET <name> = <value>`.
  ///
  /// The name and value are kept rather than acted on here: which settings this engine
  /// accepts is a semantics decision, and it belongs in the executor next to the reason.
  /// `threads` is a documented no-op; every other setting is refused by name, because
  /// ignoring a setting that could change a result would answer a different question.
  Set(name~ : String, value~ : Expr)
}
