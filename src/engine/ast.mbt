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
  /// `~`: bitwise NOT. DuckDB keeps the operand's width — `~0::TINYINT` is -1 — so the
  /// operator is typed by the operand's logical type, not always as BIGINT.
  BitNot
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
  /// `||`: string concatenation, and LIST concatenation when both operands are LISTs.
  Concat
  /// `&`: bitwise AND. Integer operands only.
  BitAnd
  /// `|`: bitwise OR. Integer operands only.
  BitOr
  /// `<<`: left shift, refused where DuckDB refuses it: a negative operand, a count outside
  /// the operand's width, or a result that does not fit the operand's type.
  ShiftLeft
  /// `>>`: arithmetic right shift. A count outside the operand width answers 0, as DuckDB does.
  ShiftRight
  /// `@>`: the left LIST contains every non-NULL element of the right LIST.
  ListContains
  /// `<@`: every non-NULL element of the left LIST is in the right LIST.
  ListContainedBy
  /// `&&`: the two LISTs have a common non-NULL element.
  ListOverlaps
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
  /// `geomean(expr)`: the geometric mean, `exp(sum(ln(x)) / count)` over the non-NULL
  /// numeric values. Declared DOUBLE by DuckDB whatever the argument type is (measured on
  /// 2.0.1: typeof(geomean(INTEGER)) is DOUBLE).
  Geomean
  /// `histogram(expr)`: a MAP from each distinct non-NULL value to how many rows held it,
  /// with the keys in ascending order. DuckDB declares it MAP(T, UBIGINT) for an argument type T
  /// (measured: typeof(histogram(INTEGER)) is MAP(INTEGER, UBIGINT)).
  Histogram
  /// `quantile_cont(expr, p)`, exact: sort the group and interpolate at `p`.
  QuantileCont(Double)
  /// `percentile_cont([p1, p2, ...]) WITHIN GROUP (ORDER BY x)`: one interpolated percentile
  /// per fraction, as a LIST in the order the fractions were written.
  ///
  /// DuckDB returns `DOUBLE[]` for the scalar form's `DOUBLE` result -- the argument's own
  /// DECIMAL type when it is a DECIMAL -- so the element type is the scalar form's result type,
  /// not the argument's type. Measured on 2.0.0: `percentile_cont([0.25])` over a BIGINT
  /// argument is `DOUBLE[]`, and over DECIMAL(10,2) it is `DECIMAL(10,2)[]`. An empty group
  /// answers NULL, like every other aggregate.
  QuantileContList(Array[Double])
  /// `percentile_disc(expr, p) WITHIN GROUP (ORDER BY x)`: the value at the discrete rank
  /// `ceil(p * n) - 1` of the ordered group (clamped to the first/last value), at the
  /// argument's own type.
  ///
  /// The rank rule is DuckDB 2.0.0's, measured for every `p` in 0.1..0.9 across n in 3..20 and
  /// checked against the corpus's `percentile_disc(0.25|0.5|0.75)` expected values. It is NOT
  /// `floor(p * (n - 1))`: for six values that formula answers 2800 where DuckDB answers 2900
  /// at p = 0.5 and 2600 at p = 0.75.
  QuantileDisc(Double)
  /// `percentile_disc([p1, p2, ...]) WITHIN GROUP (ORDER BY x)`: one discrete-rank value per
  /// fraction, as a LIST whose element type is the argument's own type (measured: `BIGINT[]`
  /// for a BIGINT argument).
  QuantileDiscList(Array[Double])
  /// `approx_quantile(expr, p)`.
  ///
  /// DuckDB's `approx_quantile` is a t-digest sketch. This engine has no sketch and does not
  /// invent one: it computes the quantile from the sorted group with the position rule measured
  /// from DuckDB's answers (`p * n - 0.5`, clamped, interpolating between the neighbours and
  /// rounding an exact type's result with ties to even; see `approx_quantile_sorted`), keeping
  /// the argument's type rather than forcing DOUBLE. Above the sketch's threshold the two
  /// diverge, so a caller depending on DuckDB's sketch output must not assume a match.
  ApproxQuantile(Double)
  /// `approx_quantile(expr, [p1, p2, ...])`: one exact quantile per percentile, as a LIST.
  ///
  /// DuckDB returns a LIST from the list form, with the argument's type as the element type. The
  /// same rule as the scalar form applies (see `ApproxQuantile`): the measured position rule per
  /// percentile, not a t-digest sketch. The returned list has one element per percentile in the
  /// order the percentiles were written.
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
  /// `arg_max_nulls_last(value, key)`: `arg_max` with NULL keys sorting after every value.
  ///
  /// Measured on 2.0.1: rows whose key is NULL are considered only after every non-NULL key, so
  /// a group with at least one non-NULL key answers the value of its greatest non-NULL key even
  /// when that value is itself NULL. When EVERY key is NULL the value of the first row in scan
  /// order is returned.
  ArgMaxNullsLast
  /// `arg_min_nulls_last(value, key)`: `arg_min` with NULL keys sorting after every value.
  ArgMinNullsLast
  /// `arg_max_nulls_last(value, key, n)`: the LIST form; NULL-key rows sort last and
  /// contribute their own value as the final entries.
  ArgMaxNullsLastN(Int32)
  /// `arg_min_nulls_last(value, key, n)`: the LIST form of `arg_min_nulls_last`.
  ArgMinNullsLastN(Int32)
  /// `approx_top_k(value, k)`: the `k` most frequent values of `value`, as a LIST.
  ///
  /// SEMANTIC DEVIATION, stated loudly on purpose. DuckDB's `approx_top_k` is a SpaceSaving
  /// sketch: its contract is an APPROXIMATE answer, and its tie order follows the sketch's
  /// internal table. This implementation is EXACT -- every value in the group is counted, none
  /// is evicted, and no error term exists -- so the name over-promises and the answer is better
  /// than the name. Ties are broken by first occurrence in the input (or in the aggregate's own
  /// `ORDER BY`, when one is given), never by the sketch's table order, so the result is a
  /// function of the input rows alone. A caller depending on DuckDB's sketch values, or on its
  /// tie order, must not assume they match.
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
  /// `lttb(x, y, n ORDER BY x)`: Largest-Triangle-Three-Buckets downsampling.
  ///
  /// The points are buffered in the aggregate's own `ORDER BY` order (the clause is part of
  /// the question, not decoration) and `n` of them are selected at finalize time: the first
  /// point, the last point, and one point per bucket chosen by the largest triangle area
  /// between the previously selected point, the next bucket's average point, and the
  /// candidate. Transcribed from DuckDB 2.0.1's
  /// `extension/core_functions/aggregate/holistic/lttb.cpp`; see `lttb_select` for the exact
  /// arithmetic.
  ///
  /// `n` lives in the function, like `arg_max`'s count, because DuckDB requires it to be a
  /// constant. The `x` axis is the argument and the `y` axis is `extra`, so the two columns
  /// keep one expression slot each.
  ///
  /// The result is `LIST(STRUCT(x <x type>, y <y type>))`, or NULL for a group with no
  /// non-NULL point. `x` may be FLOAT, DOUBLE or any of the TIMESTAMP types; `y` is a
  /// measurement and only FLOAT/DOUBLE overloads exist.
  Lttb(Int64)
  /// `bitstring_agg(arg [, min, max])`: a BIT whose left-most bit is `min` and right-most bit is
  /// `max`, with a set bit for every argument value. The default range is the observed min/max
  /// of the group (DuckDB reads it from scan statistics).
  BitstringAgg
  /// `stddev_samp(expr)`: the sample standard deviation, computed with Welford's online
  /// algorithm exactly as DuckDB 2.0.1 computes it.
  ///
  /// The result type is DOUBLE, every input is converted to DOUBLE, NULLs are skipped, and a
  /// group with fewer than two non-NULL rows answers NULL (one row's sample deviation is
  /// undefined, not zero). Verified against libduckdb 2.0.1 rather than derived from the name.
  StddevSamp
  /// `bit_and(expr)`: the bitwise AND of every non-NULL integer value in the group.
  ///
  /// The result keeps the argument's integer type (measured: typeof(bit_and(INTEGER)) is
  /// INTEGER), NULL rows are skipped, and an empty or all-NULL group answers NULL. Every
  /// integer width through UHUGEINT binds; a wider value (HUGEINT/UHUGEINT) is refused at
  /// execution by name rather than truncated, because 128-bit bitwise arithmetic is not
  /// implemented here.
  BitwiseAnd
  /// `bit_or(expr)`: the bitwise OR of every non-NULL integer value in the group. Same type,
  /// NULL and empty-group rules as `BitwiseAnd`.
  BitwiseOr
  /// `bit_xor(expr)`: the bitwise XOR of every non-NULL integer value in the group. Same type,
  /// NULL and empty-group rules as `BitwiseAnd`.
  BitwiseXor
  /// `bool_and(expr)` / `bool_or(expr)`: the AND / OR reduction of the BOOLEAN
  /// values in a group. NULLs are ignored (measured on 2.0.1: bool_and over true, true, NULL
  /// is true), and an empty or all-NULL group answers NULL. The argument must be BOOLEAN:
  /// DuckDB refuses an INTEGER argument rather than casting it.
  BoolAnd
  BoolOr
  /// `stddev_pop(expr)`: the population standard deviation, Welford's online recurrence over
  /// the non-NULL DOUBLE values divided by n. DOUBLE; a group with no non-NULL row is NULL and
  /// a one-row group is 0, because a population deviation needs only one observation.
  StddevPop
  /// `covar_pop(x, y)` / `covar_samp(x, y)`: the population/sample covariance of the pairs whose
  /// BOTH sides are non-NULL. DOUBLE. Population divides the co-moment by n, sample by n-1 and
  /// is NULL for fewer than two pairs.
  CovarPop
  CovarSamp
  /// `regr_count(x, y)`: the number of rows where both arguments are non-NULL. DuckDB declares
  /// it UINTEGER (measured: typeof(regr_count(1,2)) is UINTEGER), unlike count's BIGINT.
  RegrCount
  /// `decimal_average(expr)`: the exact DECIMAL mean, keeping the argument's own DECIMAL(p,s)
  /// type. The unscaled integers are summed exactly in 128 bits (an intermediate sum outside
  /// HUGEINT's range is DuckDB's overflow error) and the quotient is rounded HALF TO EVEN at
  /// the argument's scale (measured: DECIMAL(5,0) over 2 and 3 answers 2, over 3 and 4 answers
  /// 4). NULL rows are skipped; an empty or all-NULL group answers NULL.
  DecimalAverage
  /// `any_value(expr)`: the FIRST non-NULL value in the group's row order (an ORDER BY on the
  /// aggregate orders that input). Keeps the argument's type; an all-NULL group is NULL.
  AnyValue
  /// `mode(expr)`: the most frequent non-NULL value, keeping the argument's type. DuckDB breaks
  /// a tie by its hash table's order, which is an artifact rather than a rule (measured: over
  /// ('a'),('b') it answers 'b', and over ('b'),('a') also 'b'), so a tied group is REFUSED by
  /// name here instead of picking one.
  Mode
  /// `entropy(expr)`: the base-2 Shannon entropy of the group's value frequencies,
  /// `-sum(p * log2(p))` over the bucket probabilities `p = count / (number of non-NULL rows)`.
  /// The buckets are the SAME frequency stage MODE uses (non-NULL values keyed by the engine's
  /// canonical value text, so every NaN is one bucket and `-0.0` shares 0.0's), which is what
  /// makes the two aggregates agree about what a distinct value is. Measured on 2.0.0: counts
  /// {3,2} answer 0.9709505944546686, one distinct value answers 0, and an EMPTY or all-NULL
  /// group answers 0 rather than NULL. Declared DOUBLE for every argument type (`entropy(x ANY)`).
  Entropy
  /// `fsum(expr)` (aliases `kahan_sum`, `sumkahan`) and `favg(expr)`: a Kahan-Babuska-Neumaier
  /// compensated sum, which returns the correctly rounded sum of the group's DOUBLE values
  /// rather than the plain left-to-right sum. The compensation is added once at the end; an
  /// infinite running sum returns that infinity instead of infinity-compensation (NaN)
  /// because DuckDB's own contract says an overflowing sum is infinity.
  Fsum
  /// `favg(expr)`: `fsum(expr) / count(expr)` as one compensated pass. DOUBLE.
  Favg
  /// `product(expr)`: the product of the group's non-NULL numeric values. DuckDB declares it
  /// DOUBLE for every numeric argument (measured: typeof(product(INTEGER)) is DOUBLE), skips
  /// NULLs, and answers NULL for an empty or all-NULL group. An overflow yields infinity, as
  /// the DOUBLE arithmetic itself does.
  Product
  /// `first(expr)`: the value of the first row of the group, or of the first row in the
  /// aggregate's own `ORDER BY` when one is written.
  ///
  /// This is an ORDER-SENSITIVE aggregate: with the clause the group is sorted and the
  /// boundary row is taken; without it the answer is the group's first row in the input's
  /// row order. Measured on 2.0.1, that order is reproducible -- `first` over
  /// (VALUES (3),(1),(2)) is 3, and NULL is a value a row can carry, so it is not skipped.
  /// An empty group answers NULL under either form, because there is no row to choose.
  First
  /// `last(expr)`: the value of the last row of the group, or of the last row in the
  /// aggregate's own `ORDER BY` when one is written. Same order rules as `First`: the
  /// unordered answer is the input order's last row, and NULLs are not skipped.
  Last
  /// combine_aggr(state [, multiplicities]): an aggregate over EXPORTED STATES that merges
  /// them into one state. arg is the state expression and extra the multiplicity (BIGINT),
  /// which repeats that row's state that many times; without it each state counts once.
  ///
  /// It is an aggregate rather than a scalar because its input is a COLUMN of states, one per
  /// row -- the corpus's form combines a CTE's per-group states in a second query:
  ///   WITH s AS (SELECT avg(x) EXPORT_STATE st FROM ...) SELECT finalize(combine_aggr(st, 200000000)) FROM s
  /// DuckDB refuses a NESTED aggregate, so the state argument is always a plain expression
  /// over one row's state. Measured on 2.0.1: a multiplicity of 0 answers the NULL state, a
  /// negative one is "combine_aggr multiplicity must be non-negative", and the result type is
  /// AGGREGATE_STATE of the same kind as the argument.
  CombineAggr
  /// `var_pop(expr)`: the population variance, DOUBLE, over the non-NULL values. Welford's
  /// online recurrence is the same one `stddev_pop` uses, divided by n instead of square-rooted;
  /// a one-row group answers 0 and an empty or all-NULL group answers NULL.
  VarPop
  /// `var_samp(expr)` (alias `variance`): the sample variance, DOUBLE, divided by n-1. Fewer
  /// than two non-NULL rows is undefined and answers NULL (measured on 2.0.1: `var_samp(1)`
  /// is NULL while `var_pop(1)` is 0).
  VarSamp
  /// `sem(expr)`: the standard error of the mean, `stddev_pop(expr) / sqrt(n)`. DOUBLE; an empty
  /// or all-NULL group is NULL and a one-row group is 0 (measured: `sem(1)` is 0.0).
  Sem
  /// `regr_avgx(y, x)`: the mean of x over the rows where BOTH arguments are non-NULL. DOUBLE.
  ///
  /// The FIRST argument is the dependent variable y and the second is x, as in the SQL standard
  /// and in DuckDB's own signature (`regr_avgx(y, x)`). The corpus's extreme-value steps depend
  /// on that order: `regr_sxx(0, 2e230*i)` is inf (x is huge) while `regr_sxx(2e230*i, 0)` is 0.
  RegrAvgX
  /// `regr_avgy(y, x)`: the mean of y over the rows where both arguments are non-NULL. DOUBLE.
  RegrAvgY
  /// `regr_sxx(y, x)`: `regr_count(y, x) * var_pop(x)`. DOUBLE. A one-pair group is 0 and no
  /// pair is NULL.
  RegrSxx
  /// `regr_syy(y, x)`: `regr_count(y, x) * var_pop(y)`. DOUBLE. Same empty/one-pair rules as
  /// `RegrSxx`.
  RegrSyy
  /// `regr_sxy(y, x)`: `regr_count(y, x) * covar_pop(y, x)`. DOUBLE. No pair is NULL; one pair is
  /// 0 (measured: `regr_sxy(1,1)` is 0).
  RegrSxy
  /// `regr_slope(y, x)`: `covar_pop(y, x) / var_pop(x)`. DOUBLE. No pair is NULL; a group whose x
  /// is constant has var_pop(x) == 0 and answers NaN, which is a VALUE in the corpus (measured:
  /// `regr_slope(1,1)` is NaN, not NULL).
  RegrSlope
  /// `regr_intercept(y, x)`: `avg(y) - regr_slope(y, x) * avg(x)`. DOUBLE. No pair is NULL, and
  /// a NaN slope (constant x) makes the intercept NULL (measured: `regr_intercept(1,1)` is NULL).
  RegrIntercept
  /// `regr_r2(y, x)`: the coefficient of determination. DOUBLE. NULL when var_pop(x) == 0, 1 when
  /// var_pop(x) != 0 and var_pop(y) == 0, and `corr(y, x)^2` otherwise (measured:
  /// `regr_r2(1,1)` is NULL, `regr_r2(0, 1e230*i)` is 1.0).
  RegrR2
  /// `corr(y, x)`: the Pearson correlation coefficient, `covar_pop(y,x) / (stddev_pop(x) *
  /// stddev_pop(y))`. DOUBLE. No pair is NULL; a constant side has a zero deviation and answers
  /// NaN, which the corpus writes as an expected value (measured: `corr(1,1)` is NaN).
  Corr
  /// `kurtosis(expr)`: the bias-corrected sample excess kurtosis, DOUBLE, computed with the
  /// online central moments of Terriberry/Pebay (the same accumulator DuckDB 2.0.1 uses, so a
  /// constant input has M2 EXACTLY 0 and answers NULL instead of rounding noise). Fewer than four
  /// non-NULL rows, or M2 == 0, answer NULL; a non-finite result is the oracle's Out of Range
  /// error (measured: kurtosis of (2e304..2e307) errors, and `kurtosis(10)` over five identical
  /// rows is NULL).
  Kurtosis
  /// `kurtosis_pop(expr)`: the population excess kurtosis (`m4/m2^2 - 3`). DOUBLE. Fewer than two
  /// non-NULL rows, or M2 == 0, answer NULL; a non-finite result is the same Out of Range error.
  KurtosisPop
  /// `skewness(expr)`: the bias-corrected sample skewness. DOUBLE; the same central-moment
  /// accumulator as `kurtosis`. Fewer than three non-NULL rows, or M2 == 0, answer NULL; a
  /// non-finite result is the oracle's Out of Range error.
  Skewness
}

///|
/// The function a window call computes.
///
/// Every shape here is computed by one operator with one rule per function: `row_number()`,
/// `ntile(n)`, the ranking family (`rank`, `dense_rank`, `percent_rank`, `cume_dist`),
/// the positional family (`lag`, `lead`), `fill`, and the aggregates that can be recomputed
/// over an arbitrary frame (`count`, `sum`, `min`, `max`, `avg`). Every other function
/// DuckDB accepts after `OVER` is refused by name at parse time, because a window function that
/// silently computes over the wrong frame is worse than one that says no.
#derive(Eq, Debug)
pub(all) enum WindowFunc {
  /// `row_number()`: the 1-based position of the row within its PARTITION, in the window's
  /// ordering. DuckDB returns BIGINT, and the frame clause is ignored by definition: a rank
  /// cannot depend on which neighbours a frame would have included.
  RowNumber
  /// `ntile(n)`: which of `n` equal buckets the row falls in within its PARTITION, in the
  /// window's ordering. DuckDB returns BIGINT and, like row_number, ignores the frame clause.
  ///
  /// `n` is evaluated PER ROW, not required to be constant (oracle-checked: `ntile(i + 1)`
  /// over five rows answers 1,1,2,3,5); a NULL `n` answers NULL for that row and `n < 1` is an
  /// InvalidInput error. The bucket rule is stated and implemented once in `ntile_bucket`.
  Ntile
  /// `rank()`: the 1-based position of this row's PEER GROUP in the window ordering, where a
  /// peer group is the run of rows equal on every ORDER BY key (NULLs are equal to each other).
  /// Gaps follow ties: values (10, 20, 20, 30) rank 1, 2, 2, 4.
  Rank
  /// `dense_rank()`: the peer group's 1-based ordinal with no gaps; the same values answer
  /// 1, 2, 2, 3. BIGINT, like `rank`.
  DenseRank
  /// `percent_rank()`: `(rank - 1) / (rows in the partition - 1)`, DOUBLE; a one-row partition
  /// answers 0 rather than dividing by zero.
  PercentRank
  /// `cume_dist()`: the number of rows up to and including this row's peer group, divided by
  /// the partition's size, DOUBLE. Measured on 2.0.1 for every row of (10, 20, 20, NULL, 30):
  /// 1/6, 3/6, 3/6, 6/6, 5/6 -- the sort's NULL placement decides which end the peer group
  /// lands on, and the row's position is counted, not the number of distinct values.
  CumeDist
  /// `lag(expr [, offset [, default]])`: the `expr` value `offset` rows BEFORE this row in the
  /// window ordering. `offset` defaults to 1 and is evaluated per row; a negative offset reads
  /// forward, a NULL offset answers NULL, and outside the partition the result is `default`
  /// (when written) or NULL. The other two arguments are carried in `Expr::Window`'s
  /// `offset`/`default_value` fields, the same way a frame's parts are data.
  Lag
  /// `lead(...)`: the same rule with the sign of `offset` reversed.
  Lead
  /// `fill(expr)`: fills NULLs of `expr` by linear interpolation between the surrounding
  /// non-NULL values, with the window's single ORDER BY expression as x. The whole rule -- what
  /// happens at a partition's edges (extrapolation), how a tie in x behaves, and how the
  /// interpolated DOUBLE converts back to the argument's type -- is derived from DuckDB's own
  /// implementation and stated in `window.mbt`.
  Fill
  /// An aggregate recomputed over each row's frame instead of over a whole group.
  ///
  /// Named `FrameAggregate` rather than `Aggregate` because an enum constructor and
  /// `Expr::Aggregate` in one package make every bare `Aggregate(...)` ambiguous.
  FrameAggregate(AggFunc)
}

///|
/// How a frame's bounds are measured.
///
/// The mode is DATA rather than a parse-time decision so a refusal can name exactly what is
/// missing, and so implementing RANGE later cannot accidentally change what ROWS means.
#derive(Eq, Debug)
pub(all) enum WindowFrameMode {
  /// `ROWS`: the bounds count ROWS before and after the current row. Implemented.
  Rows
  /// `RANGE`: the bounds are VALUES of the window's ORDER BY expression, so rows that tie with
  /// the current one are in the frame together. ONE interval is implemented -- the prefix that
  /// ends at the current row's peer group (`RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`,
  /// DuckDB's default frame when an ORDER BY is written); a RANGE bound that offsets by a value
  /// is refused by name, because it needs an arithmetic over the key that this engine has not
  /// established.
  Range
  /// `GROUPS`: the bounds count PEER GROUPS. Implemented as a refusal: it needs peer groups.
  Groups
}

///|
/// One bound of a window frame.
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
/// Which rows a frame leaves out of the bounds it computed.
#derive(Eq, Debug)
pub(all) enum WindowExclusion {
  /// `EXCLUDE NO OTHERS`, and the default when no EXCLUDE clause is written: nothing is
  /// removed.
  NoOthers
  /// `EXCLUDE CURRENT ROW`: the frame keeps its bounds but drops the row being computed.
  CurrentRow
  /// `EXCLUDE GROUP`: the current row and its PEER GROUP (the rows equal to it on the window's
  /// ORDER BY) are removed. Refused: it needs peer groups.
  Group
  /// `EXCLUDE TIES`: the current row's peers are removed but the current row stays. Refused:
  /// it needs peer groups.
  Ties
}

///|
/// A window frame, as data: how the bounds are measured, where they start and end, and what
/// the frame then excludes.
///
/// Keeping the four parts separate is what lets the executor have ONE frame rule: it turns
/// (mode, start, end) into a position range and then applies the exclusion. A frame mode this
/// engine does not implement is refused by name before execution rather than approximated
/// with another mode's arithmetic.
#derive(Eq, Debug)
pub(all) struct WindowFrame {
  mode : WindowFrameMode
  start : FrameBound
  end : FrameBound
  exclusion : WindowExclusion
}

///|
/// A written reference to a `WINDOW` clause entry: `OVER <name>`.
///
/// The reference is a NAMING device, so it never survives parsing: `parse_select_core` substitutes
/// the named definition's PARTITION BY, ORDER BY and frame into the call once the whole body --
/// including its trailing `WINDOW` clause -- has been read. Keeping the reference as data until
/// then is what lets one pass over the select list fill every call in, and the name is kept
/// verbatim (with the offset it was written at) so an unknown name is the parser error DuckDB
/// reports at the place the writer wrote it.
#derive(Eq, Debug)
pub(all) struct WindowRef {
  /// The name as written. Lookup folds case: `OVER W` may name `w`, as in DuckDB.
  name : String
  /// Byte offset of the name's token in the submitted SQL, for the error position.
  offset : Int32
  /// Whether the reference was written in the COPYING spelling `OVER (<name> ...)` rather than
  /// the bare one `OVER <name>`.
  ///
  /// The two spellings obey different rules in DuckDB (measured on 2.0.1): `OVER w` uses the
  /// definition as written, while `OVER (w ...)` COPIES it and may only add what it does not
  /// already have -- a copied definition that carries a frame clause is
  /// `cannot copy window "w" because it has a frame clause`, and an existing ORDER BY or
  /// PARTITION BY may not be overridden. `OVER w` on a framed definition is legal, which is why
  /// the distinction has to travel with the reference.
  copy : Bool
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
  /// `TRY_CAST(expr AS type)`: a CAST whose conversion failure answers NULL instead of raising.
  ///
  /// A separate node, not a flag on Cast, because the two have different error contracts: CAST
  /// must surface a conversion error, TRY_CAST must swallow it per row. Both still refuse a
  /// construct the engine does not implement -- DuckDB's `TRY_CAST` suppresses a cast failure,
  /// not a binder error.
  TryCast(expr~ : Expr, target~ : LogicalType)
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
  ///
  /// `named` carries DuckDB's `f(name := value)` arguments in written order. They are kept
  /// beside the positional arguments rather than appended to them because the two have different
  /// rules: a positional argument may not follow a named one, and a function binds a named one by
  /// its PARAMETER name, not by position.
  Call(name~ : String, args~ : Array[Expr], named~ : Array[(String, Expr)])
  /// `unnest(list)`: a set-returning function that expands a LIST into rows.
  ///
  /// It is its own node rather than a scalar `Call` because it changes the SHAPE of the result,
  /// not only a value inside it: `SELECT unnest([1,2])` is two rows. A scalar registry that
  /// returns one value per input row cannot express that, and pretending it can would be a
  /// plausible wrong answer. It is valid only as a top-level select-list item; anywhere else the
  /// binder refuses it by name, which is what DuckDB does too ("UNNEST not supported here").
  ///
  /// `recursive` and `max_depth` are the two named arguments DuckDB's UNNEST takes. They are
  /// resolved by the parser, which evaluates the literal they are written with: both must be
  /// constants, so there is no per-row value to bind. A non-literal argument is refused by name
  /// there rather than approximated here.
  Unnest(operand~ : Expr, recursive~ : Bool, max_depth~ : Int32)
  /// `CASE WHEN cond THEN result ... [ELSE expr] END`, searched form.
  Case(conditions~ : Array[Expr], results~ : Array[Expr], else_~ : Expr?)
  /// `[a, b, c]`: a LIST literal.
  ///
  /// Elements are expressions rather than literal scalars so that `[v]` can list a column's
  /// value. The binder decides the element type; a mixture of non-NULL element types is
  /// refused there rather than coerced, because DuckDB would coerce and this engine does not.
  ListLiteral(elements~ : Array[Expr])
  /// A STRUCT literal: {'a': 1, 'b': 'x'}, and struct_pack(a := 1) which DuckDB treats as the
  /// same constructor.
  ///
  /// The field order is the written order and it is part of the VALUE's type, because DuckDB's
  /// typeof and its rendering both print the fields in that order. Duplicate names are refused
  /// at bind time, which is where DuckDB refuses them too.
  StructLiteral(fields~ : Array[(String, Expr)])
  /// `s.field`: read one field out of a STRUCT value.
  ///
  /// A node rather than a call because it is the only syntax whose meaning depends on the
  /// operand's TYPE: the binder turns the name into a field index, so execution never searches
  /// for a name per row, and a missing field is a binder error rather than a NULL.
  FieldAccess(expr~ : Expr, field~ : String)
  /// An aggregate call. `arg` is `None` only for `COUNT(*)`; `extra` is the second
  /// argument of a two-argument aggregate (`arg_max`/`arg_min`'s key, `approx_top_k`'s `k`) and
  /// is `None` otherwise.
  ///
  /// `order_by` is the aggregate's OWN `ORDER BY`, parsed from inside the parentheses
  /// (`agg(args ORDER BY expr)`), not the query's. It is empty when the call has none, and it
  /// never reaches the enclosing SELECT's sort: the two are separate lists on purpose, because
  /// one orders the aggregate's input and the other orders the result rows.
  ///
  /// `filter` is the call's FILTER clause: `agg(x) FILTER (WHERE p)` feeds the aggregate only
  /// the rows for which `p` is TRUE. It is DATA here rather than a desugared WHERE because the
  /// predicate belongs to the AGGREGATE, not to the query: the query still sees every row
  /// (a non-filtered aggregate in the same select list reads them all), and the aggregate's own
  /// ORDER BY orders the surviving rows. `None` means no clause was written, which is the
  /// ordinary aggregate and NOT the same as `WHERE true` when a volatile predicate is involved.
  Aggregate(
    func~ : AggFunc,
    arg~ : Expr?,
    extra~ : Expr?,
    distinct~ : Bool,
    order_by~ : Array[OrderKey],
    filter~ : Expr?,
  )
  /// An aggregate call marked EXPORT_STATE: its value is the aggregate's intermediate state
  /// rather than its final answer, so finalize(state) recovers the answer and
  /// combine_aggr/combine merge states from different row sets.
  ///
  /// Written POSTFIX, after the call's closing parenthesis and (when present) its FILTER clause:
  /// sum(x) EXPORT_STATE, avg(x) FILTER (WHERE ...) EXPORT_STATE. DuckDB's parser accepts the
  /// marker after ANY call and ignores it for a non-aggregate (upper(x) EXPORT_STATE is
  /// accepted there), but this engine refuses a marker whose call is not an aggregate by name:
  /// silently dropping it would make an expression mean something other than what it says.
  ExportState(expr~ : Expr)
  /// A window call: `func(...) [FILTER (WHERE ...)] OVER (...)`.
  ///
  /// It is its own node rather than a flag on `Aggregate` because it changes what the
  /// expression is computed over: an aggregate reduces a GROUP to one value, while a window
  /// call reads, for every row, a FRAME of the whole relation. The planner lifts every window
  /// call out of the select list into a window node that appends one column per call, and the
  /// select list then refers to that column; `bind_expr` refuses the node anywhere else, so a
  /// window in WHERE, GROUP BY or ORDER BY is a named error rather than a per-row evaluation.
  ///
  /// Every part of the clause is DATA here, so execution has one rule per part: `partition_by`
  /// (which rows share a window), `order_by` (the order frames are measured in), `frame`
  /// (mode, bounds and exclusion), and `filter` (which of a frame's rows the aggregate reads).
  Window(
    func~ : WindowFunc,
    arg~ : Expr?,
    /// `regr_count(x, y)`'s SECOND argument. The window executor evaluates it per row as the
    /// aggregate's `key` column, exactly as the grouped path does, so it stays an expression on
    /// the node like `arg`. `None` for every window function that takes one argument, and the
    /// parser only fills it for the two-argument aggregates whose window form this engine
    /// implements.
    extra~ : Expr?,
    filter~ : Expr?,
    /// Whether the aggregate call wrote DISTINCT. In a window aggregate DuckDB applies the
    /// modifier PER FRAME: `avg(DISTINCT x) OVER (...)` averages the distinct values the
    /// frame holds, not the distinct values of the whole partition.
    distinct~ : Bool,
    /// The aggregate's own `ORDER BY`, which is a DIFFERENT clause from the window's
    /// `order_by`: the window's order decides the frame, this one orders the rows INSIDE the
    /// frame before the aggregate reads them (`list(v ORDER BY ord) OVER ()` collects the
    /// partition's values in `ord` order).
    aggregate_order_by~ : Array[OrderKey],
    partition_by~ : Array[Expr],
    order_by~ : Array[OrderKey],
    frame~ : WindowFrame?,
    /// `lag`/`lead`'s second argument: how many rows away to read. `None` means 1. Carried as
    /// an expression because DuckDB evaluates it PER ROW (`lag(x, i)` over rows numbered 1..3
    /// answers NULL for all three). Every other function refuses a written offset.
    offset~ : Expr?,
    /// `lag`/`lead`'s third argument: the value outside the partition. `None` means NULL. It is
    /// cast to the argument's type per row, as DuckDB does (`lag(x, 1, 0.5)` over an INTEGER x
    /// answers 1 for 0.5).
    default_value~ : Expr?,
    /// The `WINDOW` clause entry this call names, when it was written as `OVER <name>` or
    /// `OVER (<name> ...)`.
    ///
    /// `None` in every PARSED statement: the parser resolves the reference into this call's
    /// own `partition_by` / `order_by` / `frame` once it has read the body's `WINDOW` clause
    /// (see `resolve_named_windows_in_select`). It is data until then because the clause comes
    /// AFTER the select list, and it is kept on the node -- rather than left to a side table --
    /// so the binder can refuse an unresolved reference by name instead of treating it as an
    /// empty window, which would compute over every row of the relation.
    window_ref~ : WindowRef?,
  )
  /// A sequence call resolved against the catalog: `nextval('name')` when `advance` is true,
  /// `currval('name')` when it is false.
  ///
  /// The catalog entry is carried, not its value: a sequence advances once per evaluated row and
  /// the next statement must see that advance, so a copy would be a different sequence.
  SequenceCall(sequence~ : Sequence, advance~ : Bool)
  /// `lambda x, i: body` -- DuckDB's lambda expression.
  ///
  /// A node of its own rather than a desugaring because its meaning depends on the CALL it is
  /// an argument of: the parameter names are bound to the ELEMENT and INDEX of the list the
  /// higher-order function supplies, so the body's schema is decided by that function and not
  /// by the enclosing query. Outside such a call it is `Binder Error: invalid lambda expression`
  /// (measured on 2.0.1), which is what the binder raises for a Lambda it reaches directly.
  ///
  /// `params` is written order and holds one or two names: `x` for the element and `i` for the
  /// 1-based position, both of which DuckDB accepts. The 2.0.1 pin REFUSES the older arrow
  /// spelling `x -> body` with a deprecation error, so the parser emits that error rather than a
  /// working lambda; the corpus's own lambda steps all use this keyword form.
  Lambda(params~ : Array[String], body~ : Expr)
  /// `*COLUMNS(<star expression>)` inside a function's argument list: expand the selected columns
  /// into the CALL's argument list.
  ///
  /// Measured on 2.0.1: `COALESCE(*COLUMNS(lambda c: c IN ('a', 'c')))` over `t(a, b, c)` becomes
  /// `COALESCE(t.a, t.c)`, while the same expression at the ROOT of a select list is
  /// "Binder Error: *COLUMNS not allowed at the root level, use COLUMNS instead". It is DATA until
  /// the FROM schema exists, like a star expression, so the parser cannot expand it; expansion
  /// happens in `expand_star_items` together with the other star expressions. It is spliced into
  /// the argument list of the call it is written in, wherever that call sits inside the select
  /// item; a marker written outside a select item's expression cannot be expanded and is refused
  /// by name rather than approximated.
  UnpackStar(spec~ : StarSpec)
  /// `(SELECT ...)` used where a single VALUE is expected.
  ///
  /// Kept as an expression node, not desugared in the parser, because what it means needs the
  /// catalog: the inner query has to be executed before its value exists. It is therefore
  /// resolved by `resolve_subqueries_in_select` on both execution routes, before binding, and
  /// this node never reaches the binder or the evaluator -- they refuse it by name if it ever
  /// does, rather than treating it as a constant.
  ///
  /// The body is the subquery's own SOURCE TEXT, and the resolver parses it again. The reason is
  /// a type-level one: `Expr` derives `Eq` and `Debug` for the whole AST, while `SelectStmt`
  /// holds `Expr` values, so a `SelectStmt` here would ask the compiler for two mutually recursive
  /// derives -- and hand-writing either side does not help, because the obligation is mutual.
  /// Text breaks the recursion where a wrapper with a hand-written `Eq` would have to lie about
  /// equality. Parsing is pure and total over a text the parser has already accepted once, so the
  /// second parse is exact; it costs one pass over the subquery, once per statement.
  ///
  /// `ctes` is the enclosing statement's `WITH` list as SOURCE TEXT, in scope order, captured at
  /// the point the subquery was written. The parser substitutes a CTE reference while it parses
  /// the body, but the resolver re-parses the TEXT later, where those names are not in scope; it
  /// pre-registers these definitions so the body is parsed with the same bindings. A definition
  /// that cannot be re-parsed on its own (a `WITH RECURSIVE` body, which only the recursive scope
  /// recognises) keeps the named refusal instead.
  /// The rules DuckDB states for it, measured on 2.0.1 and implemented by that resolver: zero
  /// rows answer NULL at the inner query's column type (`typeof((SELECT 1 WHERE false))` is
  /// INTEGER, not NULL); one row answers that row's value; more than one row is an error
  /// ("Invalid Input Error: More than one row returned by a subquery used as an expression")
  /// unless `scalar_subquery_error_on_multiple_rows` is off; and more than one COLUMN is a
  /// binder error ("Subquery returns 2 columns - expected 1").
  ScalarSubquery(text~ : String, ctes~ : Array[(String, Array[String], String)])
  /// `x IN (SELECT ...)`, `x NOT IN (SELECT ...)`: membership in a subquery's column.
  ///
  /// A separate node from `ScalarSubquery` because the VALUE is not one cell: the subquery
  /// returns a COLUMN of values and the test is membership in that set. It is resolved before
  /// binding, like the scalar form: the resolver runs the inner query once and folds the
  /// result into `x = v1 OR x = v2 OR ...`, which reproduces SQL's three-valued rule without
  /// special cases (`x = NULL` is NULL, and OR follows the three-valued table). An empty
  /// subquery is FALSE (and NOT IN of one is TRUE), which is SQL's rule for an empty set.
  ///
  /// The body is the subquery's own source text for the same type-level reason as
  /// `ScalarSubquery`: `Expr` derives `Eq` and `Debug` while `SelectStmt` holds `Expr`.
  ///
  /// A CORRELATED body is implemented by evaluating the body once per DISTINCT outer binding and
  /// selecting the result by matching the outer row's values; the fold above is the value for
  /// ONE binding (see `resolve_subquery_value`). The uncorrelated form is one execution, exactly
  /// as before.
  InSubquery(expr~ : Expr, text~ : String, negated~ : Bool)
  /// `ARRAY(SELECT ...)`: the LIST of the subquery's single column, one element per row.
  ///
  /// DuckDB desugars it -- visible in its own EXPLAIN output -- into
  /// `CASE WHEN array_agg(x) IS NULL THEN list_value() ELSE array_agg(x) END` over the body, which
  /// is why an EMPTY body is an empty LIST rather than NULL and why the element type is the
  /// body's column type even when that type is NULL (`typeof(array(SELECT NULL))` is "NULL"[]).
  /// `array(...)` accepts ONLY a subquery on 2.0.1: `array(1, 2)` and `array()` are syntax errors,
  /// and the `list(...)` spelling of the constructor does not exist.
  ///
  /// The body is the subquery's own source text for the same type-level reason as
  /// `ScalarSubquery`. It may read the outer row; the resolver implements that correlation the
  /// same way the `IN` form does.
  ArraySubquery(text~ : String)
}

///|
/// One entry in a SELECT list.
pub(all) enum SelectItem {
  /// `*`: every column of the source.
  Star
  /// `*` with modifiers: a column filter (`LIKE`/`ILIKE`/`SIMILAR TO`/`COLUMNS(lambda ...)`),
  /// `EXCLUDE`, `REPLACE`, `RENAME`, and an optional alias applied to every expanded column.
  ///
  /// It is DATA until the source schema is known: which columns `* LIKE 'col%'` selects cannot
  /// be decided by the parser, so expansion happens once the FROM clause has been built (see
  /// `expand_star_items`). A plain `*` stays the `Star` node above, so its existing rules --
  /// including the GROUP BY refusal -- are untouched.
  StarExpr(spec~ : StarSpec)
  /// An expression with an optional output alias.
  Item(expr~ : Expr, as_name~ : String?)
}

///|
/// How a star expression chooses the source columns it expands to.
pub(all) enum StarFilter {
  /// `* LIKE pattern [ESCAPE escape]`, plus its ILIKE and NOT variants.
  StarLike(
    pattern~ : String,
    escape~ : String?,
    case_insensitive~ : Bool,
    negated~ : Bool,
  )
  /// `* SIMILAR TO pattern`. Kept as data rather than refused in the parser so the parse-time
  /// conflicts (`* REPLACE ... SIMILAR TO ...`) are reported as the parser errors DuckDB
  /// reports. It matches the column name with the FULL regular-expression semantics DuckDB
  /// gives `SIMILAR TO`.
  StarSimilarTo(pattern~ : String, negated~ : Bool)
  /// `* ~ pattern`, `* ~* pattern`, `* !~ pattern`, `* !~* pattern`: a column-name filter with
  /// DuckDB's regex-match operators. `full` records the `regex_match_operator_semantics`
  /// setting at parse time, because the operator is desugared then.
  StarRegex(
    pattern~ : String,
    case_insensitive~ : Bool,
    negated~ : Bool,
    full~ : Bool,
  )
  /// `COLUMNS(lambda x: predicate)`: the predicate is evaluated once per column with `x` bound
  /// to the column NAME as a VARCHAR, which is what DuckDB's star lambda receives.
  StarColumns(parameter~ : String, predicate~ : Expr)
}

///|
/// The modifiers written on a star expression, in one value.
pub(all) struct StarSpec {
  /// The qualifier written before the star (`t.*`), or None for a bare star. Expansion keeps
  /// only the columns whose FROM item carries this name, and the expanded references keep it, so
  /// `t.col` names one column even when another FROM item has a column with the same name.
  qualifier : String?
  filter : StarFilter?
  /// `EXCLUDE (name, ...)`: each entry is the column name and the OPTIONAL FROM-item qualifier
  /// written before its dot (`EXCLUDE (i1.i)`). DuckDB accepts a qualified name here and it means
  /// "the column `name` that belongs to source `qualifier`", which is how one half of a USING
  /// join's duplicated key column is addressed. An unqualified entry removes every column with
  /// that name; a qualified one removes only the columns whose origin names the qualifier.
  exclude : Array[(String, String?)]
  /// `REPLACE (expr AS name, ...)`: the expression replaces the named column's value. The name
  /// is the OUTPUT name DuckDB reports, not the source column's spelling.
  replace : Array[(String, Expr)]
  /// `RENAME (name AS new_name, ...)`: a rename whose target does not exist is ignored by
  /// DuckDB rather than being an error.
  rename : Array[(String, String)]
  as_name : String?
}

///|
/// A FROM source.
pub(all) enum FromSource {
  /// A named table with an optional qualifier path (`[catalog, schema, table]` / `[catalog, table]`
  /// / `[table]`) and optional alias. Empty `path` defaults to `[name]`.
  TableRef(name~ : String, path~ : Array[String], as_name~ : String?)
  /// An inline VALUES list with an optional alias and optional column names.
  ValuesRef(
    rows~ : Array[Array[Expr]],
    as_name~ : String?,
    column_names~ : Array[String],
  )
  /// A generated `range(start, stop[, step])` source.
  ///
  /// It is NOT desugared into `ValuesRef` rows: turning every value into an AST literal made a
  /// million-row range a million expression nodes before planning started, which is why the
  /// parser used to cap it at 100000 rows. Here the source carries the parameters and the row
  /// COUNT (computed exactly, and bounded by the engine's 32-bit row counter), and rows are
  /// generated when the scan asks for them.
  ///
  /// The row count is part of the node so an empty range still has a schema: `range(0) t(i)`
  /// has zero rows but column `i` of type BIGINT, and `SELECT i` must still bind.
  ///
  /// `start` and `step` are in the unit `value_type` names: BIGINT for the integer overloads,
  /// TIMESTAMP (microseconds) for `range(DATE, DATE, INTERVAL step)`, whose rows DuckDB answers
  /// as TIMESTAMP (`measured: typeof(range) over DATE bounds is TIMESTAMP`). Steps that are not
  /// a fixed number of microseconds -- an interval with a MONTH field, or a bound that is not a
  /// constant DATE -- are refused by the parser by name, so this node never has to know them.
  RangeRef(
    start~ : Int64,
    step~ : Int64,
    count~ : Int32,
    value_type~ : LogicalType,
    as_name~ : String?,
    column_names~ : Array[String],
  )
  /// A generated `generate_series(start, stop[, step])` source.
  ///
  /// Separate from `RangeRef` only in the default column name and in the END rule: `range`
  /// excludes `stop` while `generate_series` includes it. DuckDB 2.0.1 folds the whole
  /// inclusive sequence into a row count here, so the source carries `start`, `step` and the
  /// exact count and streams rows exactly like `range` does (a LIMIT or `count(*)` never
  /// materialises; a blocking operator still hits the same named bound).
  GenerateSeriesRef(
    start~ : Int64,
    step~ : Int64,
    count~ : Int32,
    as_name~ : String?,
    column_names~ : Array[String],
  )
  /// A FROM-clause table function this engine builds as a row producer: `UNNEST(expr)` and
  /// `histogram_values(tbl, expr [, named arguments])`.
  ///
  /// The call is kept as its own node rather than desugared at parse time because the
  /// planner is where a table function's exact row set is decided: `UNNEST` expands the
  /// evaluated list, `histogram_values` reads one column of a stored table and runs the
  /// ported `equi_width_bins`. A function this engine has no exact definition for is refused
  /// BY NAME in `table_fn_relation` instead of being reported as generic trailing input, so
  /// the report keeps naming the missing row producer rather than the parser's surprise.
  TableFnRef(
    name~ : String,
    args~ : Array[Expr],
    named~ : Array[(String, Expr)],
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
  /// `FROM (DESCRIBE <query>)`: DuckDB's DESCRIBE relation as a FROM source.
  ///
  /// The relation is NOT the query's rows: it is one row per column of the query's result, with
  /// the six VARCHAR columns `column_name`, `column_type`, `null`, `key`, `default`, `extra`.
  /// Only the query's SCHEMA is read, which is why the node carries a SELECT body rather than a
  /// materialised relation: the schema is decided by planning, not by executing, and the rows
  /// are the engine's own description of that schema.
  ///
  /// `DESCRIBE <table name>` is a different shape (it reports key/default/extra from the
  /// catalogue) and is refused by name in the parser.
  DescribeRef(
    query~ : SelectStmt,
    as_name~ : String?,
    column_names~ : Array[String],
  )
  /// `FROM (SUMMARIZE <query>)`: DuckDB's per-column statistics relation as a FROM source.
  ///
  /// The relation is NOT the query's rows: it has one row per column of the query's result, with
  /// the twelve statistics columns of `summarize_relation`. The inner query is MATERIALISED,
  /// because the statistics are computed from its values rather than its schema. `SUMMARIZE
  /// <table>` parses as `SUMMARIZE (SELECT * FROM <table>)`, so both spellings reach this node.
  SummarizeRef(
    query~ : SelectStmt,
    as_name~ : String?,
    column_names~ : Array[String],
  )
  /// `FROM a, b, ...`: SQL's comma-separated FROM, which is the CROSS JOIN of its items.
  ///
  /// It is a node of its own rather than a `JoinRef` because nothing about it is conditional:
  /// every combination of one row from each item is produced, in FROM order, and the output
  /// columns are the items' columns in that same order, a repeated name kept twice. A reference
  /// to such a repeated name is then ambiguous, which DuckDB rejects and so does this engine.
  /// `ON`/`USING` have no meaning here, so `JOIN ... ON` stays unimplemented and is not
  /// silently parsed as this.
  CrossRef(items~ : Array[FromSource])
  /// `FROM a <join> b ...`: an explicit join chain.
  ///
  /// The chain is flat — the first source plus the clauses applied left to right — because SQL
  /// joins associate to the left and a flat chain makes that order structural rather than
  /// implied by nesting.
  JoinRef(base~ : FromSource, clauses~ : Array[JoinClause])
  /// `WITH RECURSIVE <name>[(<columns>)] AS (<seed> UNION [ALL] <step>)`: the fixpoint.
  ///
  /// The two terms are kept apart because they answer different questions. `seed` runs ONCE and
  /// fixes the column names and types; `step` runs once per iteration against the rows the
  /// PREVIOUS iteration produced -- the working table -- and names that table through a
  /// `RecursiveStepRef`, which an ordinary FROM reference to a table of the same name cannot
  /// express.
  ///
  /// `all` is the duplicate rule, not decoration: UNION ALL keeps every produced row and stops
  /// when an iteration produces none, while UNION keeps only rows not produced before and stops
  /// when an iteration adds none. The corpus's own recursion is UNION ALL.
  RecursiveCteRef(
    name~ : String,
    /// The declared output column names, empty when the CTE declares none. They are the names
    /// the recursive term binds against, which is why they have to reach the execution.
    columns~ : Array[String],
    seed~ : SelectStmt,
    step~ : SelectStmt,
    all~ : Bool,
    as_name~ : String?,
    column_names~ : Array[String],
  )
  /// A reference to the working table of the recursive CTE being evaluated.
  ///
  /// The parser emits it exactly where a `WITH RECURSIVE` body names its own CTE. Only the
  /// recursion driver creates a relation for it, so a reference that escapes that driver is
  /// refused by name rather than read as a table.
  RecursiveStepRef(
    name~ : String,
    as_name~ : String?,
    column_names~ : Array[String],
  )
}

///|
/// The join operators this engine implements.
///
/// `SEMI`, `ANTI` and `ASOF` are not here: they are real DuckDB operators with their own row
/// rules (a semi join projects only the left side, an ASOF join matches on an inequality with
/// nearest-match semantics), and the parser refuses them by name rather than mapping them onto
/// one of these.
#derive(Eq)
pub(all) enum JoinType {
  /// `[INNER] JOIN`: matching pairs only.
  JoinInner
  /// `LEFT [OUTER] JOIN`: every left row, with NULLs where the right side has no match.
  JoinLeft
  /// `RIGHT [OUTER] JOIN`: every right row, with NULLs where the left side has no match.
  JoinRight
  /// `FULL [OUTER] JOIN`: every row from both sides, NULL-padded on the unmatched side.
  JoinFull
  /// `CROSS JOIN`: every pair, with no condition.
  JoinCross
  /// `POSITIONAL JOIN`: row `k` of the left against row `k` of the right, padded with NULL.
  JoinPositional
}

///|
/// One JOIN clause of a FROM source.
///
/// `condition` (the `ON` expression) and `using` (the `USING` column names) are mutually
/// exclusive and both empty for `NATURAL`, `CROSS` and `POSITIONAL` joins; the parser
/// enforces that, so the planner never has to choose between two written conditions.
pub(all) struct JoinClause {
  kind : JoinType
  /// `NATURAL JOIN`: use the column names both sides share, in the left side's order.
  natural : Bool
  /// `USING (a, b, ...)` column names, in written order. Empty when the join has no USING.
  using_columns : Array[String]
  /// The `ON` condition, bound against the combined scope. `None` when the join has none.
  condition : Expr?
  /// The source on the right of this join.
  right : FromSource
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
  /// `INTERSECT`: the distinct left rows that also occur in the right branch. Like UNION this
  /// is a set, not a bag: the result holds each row once, and NULL matches NULL.
  Intersect
  /// `EXCEPT`: the distinct left rows that do not occur in the right branch.
  Except
  /// `INTERSECT ALL`: bag semantics. A row occurs `min(left count, right count)` times, which
  /// is why it cannot be expressed as plain deduplication.
  IntersectAll
  /// `EXCEPT ALL`: bag semantics. A row occurs `max(left count - right count, 0)` times.
  ExceptAll
}

///|
/// One `UNION [ALL] | EXCEPT [ALL] | INTERSECT [ALL] <select body>` term, left-associative with
/// the body before it.
///
/// The four kinds differ in their DUPLICATE rule, not only in the join step, so the rule is
/// carried as data and applied once in `execute_set_op`: UNION/INTERSECT/EXCEPT remove
/// duplicates, while the ALL forms keep multiplicity (a row appears `min(l, r)` times for
/// INTERSECT ALL and `max(l - r, 0)` times for EXCEPT ALL).
///
/// `INTERSECT` binds tighter than `UNION` and `EXCEPT`, which share one precedence level and
/// associate to the left (oracle-checked against DuckDB 2.0.1). The parser represents that by
/// letting this term's `query` carry its own INTERSECT chain: the flat list here is the
/// UNION/EXCEPT level, and a right operand that itself intersects arrives with `set_ops` set.
pub(all) struct SetOp {
  kind : SetOpKind
  /// The right-hand SELECT body. It carries no ORDER BY or LIMIT of its own: those belong to
  /// the combined result, which is how the grammar reads them.
  query : SelectStmt
}

///|
/// The modifiers on `ORDER BY ALL`.
///
/// DuckDB reads `ORDER BY ALL` as "order by every output column in projection order"; a
/// direction or NULL placement written after ALL applies to all of them, and ALL may not be
/// mixed with other keys. Kept as data rather than expanded in the parser because the output
/// width is only known after binding (`SELECT *`), so the expansion belongs where the output
/// schema exists.
pub(all) struct OrderAll {
  /// Descending applies to every output column.
  descending : Bool
  /// Explicit NULL placement for every key; `None` is DuckDB's default, NULLS LAST.
  nulls_first : Bool?
}

///|
/// A SELECT statement.
pub(all) struct SelectStmt {
  /// `DISTINCT` requested. The planner turns it into a deduplication operator over the
  /// projected rows, so the rows a query returns are the distinct ones, not one per input row.
  distinct : Bool
  /// Projection list.
  items : Array[SelectItem]
  /// Optional FROM source; `SELECT 1` has none.
  from : FromSource?
  /// Optional WHERE predicate.
  where_ : Expr?
  /// Optional HAVING predicate, applied to grouped rows after the aggregate stage.
  ///
  /// It is kept on the SELECT rather than desugared because its scope is the GROUPED relation:
  /// it may name group keys and aggregate calls but not raw input columns. The planner derives
  /// the filter from it above the aggregate; `GROUP BY ALL` also adds the columns HAVING names
  /// to its inferred grouping set, which is DuckDB's rule (measured on 2.0.1).
  having : Expr?
  /// Optional QUALIFY predicate: a filter over the WINDOW stage.
  ///
  /// DuckDB's evaluation order, measured on 2.0.1 rather than assumed: WHERE filters input rows
  /// BEFORE the windows run (so `WHERE i > 1 QUALIFY row_number() OVER (ORDER BY i) = 1` numbers
  /// the surviving rows from 1), then the windows compute, then QUALIFY filters, then DISTINCT /
  /// ORDER BY / LIMIT apply to the remaining rows (so a QUALIFY can drop a row DISTINCT would
  /// have kept, and LIMIT counts the rows QUALIFY left).
  ///
  /// Its scope is that post-window relation: it may name input columns, window calls (measured:
  /// both `QUALIFY rn > 1` beside `row_number() OVER () AS rn` and `QUALIFY row_number() OVER ()
  /// > 1` work), and select-list aliases. An input column wins over an alias of the same name
  /// (measured: `SELECT i + 10 AS i ... QUALIFY i = 12` filters on the INPUT i and answers no
  /// rows). DuckDB requires at least one window function in the SELECT list or the QUALIFY
  /// clause and answers the Binder error "at least one window function must appear in the SELECT
  /// column or QUALIFY clause" otherwise.
  qualify : Expr?
  /// ORDER BY keys, in priority order.
  order_by : Array[OrderKey]
  /// `ORDER BY ALL`, when written. Mutually exclusive with `order_by`; the planner expands it
  /// to one key per output column once the output width is known.
  order_by_all : OrderAll?
  /// GROUP BY expressions. Only plain column references are supported in P2.
  group_by : Array[Expr]
  /// `GROUP BY ALL`: the group keys are inferred from the select list instead of written.
  ///
  /// A flag rather than a sentinel expression because the inference is a rule over the whole
  /// list (every select item that binds input columns and contains no aggregate becomes a key)
  /// and it must be distinguishable from a column named `all`, which the grammar never produces
  /// unquoted. When this is true `group_by` is empty.
  group_by_all : Bool
  /// Optional LIMIT expression (must evaluate to a non-negative integer).
  limit : Expr?
  /// Whether `limit` is the PERCENT form, `LIMIT <expr> %`.
  ///
  /// The percentage is a different clause from the row count: the oracle reads it as
  /// `floor(input rows * percent / 100)`, refuses a percentage outside 0..100, and applies
  /// OFFSET after the computed count rather than before it. Keeping it as a flag on the same
  /// expression means the parser records the spelling and the planner evaluates it with the
  /// rule the clause actually has, instead of a row count the writer never asked for.
  limit_percent : Bool
  /// Optional OFFSET expression.
  offset : Expr?
  /// Set-operation terms applied, left to right, after this SELECT body. Empty for an
  /// ordinary query. The body's own ORDER BY and LIMIT apply to the combined result, not to
  /// this body alone, which is why they stay on the outer `SelectStmt`.
  set_ops : Array[SetOp]
}

///|
/// The column constraints `CREATE TABLE` records.
///
/// Only the forms the corpus writes are modelled. They are RECORDED rather than parsed and
/// dropped: the executor enforces every one on INSERT and on UPDATE, so a table created with
/// them cannot later hold a row DuckDB would reject.
#derive(Eq)
pub(all) enum ColumnConstraintKind {
  /// `NOT NULL`: a NULL in this column is a constraint violation.
  NotNull
  /// `UNIQUE`: no two non-NULL values in this column may be equal.
  Unique
  /// `PRIMARY KEY`: a column-level PRIMARY KEY is NOT NULL plus UNIQUE, with its own message.
  ///
  /// Measured on 2.0.1: `INSERT INTO t VALUES (NULL)` into `b INTEGER PRIMARY KEY` is the
  /// NOT NULL constraint failure, and a duplicate is `Duplicate key "b: 1" violates primary key
  /// constraint.` -- the same two rules as the separate constraints, but the duplicate's
  /// sentence says "primary key". One kind rather than expanding into NotNull + Unique keeps the
  /// message attributable: a PRIMARY KEY duplicate must not be reported as a UNIQUE one.
  ///
  /// A TABLE-level PRIMARY KEY (`PRIMARY KEY (a, b)`) is a column SET and stays refused by name
  /// in the parser; this variant is only ever produced by the column-level spelling.
  PrimaryKey
}

///|
/// One constraint attached to one column of a created table.
#derive(Eq)
pub(all) struct ColumnConstraint {
  column : String
  kind : ColumnConstraintKind
}

///|
/// A parsed statement.
pub(all) enum Statement {
  /// SELECT.
  Select(SelectStmt)
  /// `CREATE [OR REPLACE] [TEMP] TABLE`.
  CreateTable(
    name~ : String,
    /// The declared columns. A GENERATED column also appears here, with the type its
    /// expression binds to; `generated` carries the expression for it.
    columns~ : Array[(String, LogicalType)],
    /// Per-column COLLATE name, or `None`. DuckDB stores it in the column's type; this catalog
    /// records it beside the column and keeps the LogicalType VARCHAR.
    collations~ : Array[String?],
    /// The generated columns: (column index, expression), in written order.
    ///
    /// DuckDB computes a generated column's value from the row on every read and refuses to
    /// accept one from an INSERT, and the expression is therefore kept beside the schema rather
    /// than materialised at CREATE. An expression that reads another generated column is
    /// refused by name (see `execute_statement`), which is the measured subset.
    generated~ : Array[(Int32, Expr)],
    /// Column DEFAULT expressions: (column index, expression), in written order.
    ///
    /// DuckDB binds the expression against the table's schema and requires it to be a constant;
    /// the cast to the column type happens at bind time, so a default of the wrong type is a
    /// Conversion error at CREATE rather than at the INSERT that would use it.
    defaults~ : Array[(Int32, Expr)],
    /// Column constraints written in the definition, in written order.
    constraints~ : Array[ColumnConstraint],
    if_not_exists~ : Bool,
    /// `OR REPLACE`: drop an existing table of the same name before creating this one.
    or_replace~ : Bool,
    /// `TEMP`/`TEMPORARY`: the session's own schema. A temp table shadows the persistent table
    /// of the same name (measured on 2.0.1), so the flag is carried to the catalog.
    temp~ : Bool,
  )
  /// `CREATE [OR REPLACE] [TEMP] TABLE ... AS SELECT`.
  CreateTableAs(
    name~ : String,
    query~ : SelectStmt,
    or_replace~ : Bool,
    temp~ : Bool,
    /// Per-output-column COLLATE name, or `None` for a plain column.
    ///
    /// DuckDB stores the collation in the column's TYPE, so later comparisons, DISTINCT and HASH
    /// use it while a plain projection still answers the original text. This catalog records the
    /// name beside the column instead; the column's LogicalType stays VARCHAR.
    collations~ : Array[String?],
  )
  /// `CREATE [OR REPLACE] [TEMP] VIEW <name>[(<columns>)] AS <query>`.
  ///
  /// The query is kept as PARSED, not materialised: DuckDB re-binds a view on every reference
  /// (measured on 2.0.1 -- dropping the base table turns the reference into a Catalog error, and
  /// a column added to the base appears in the view's `SELECT *`), so `FROM <view>` executes the
  /// stored query at the point the view is named.
  CreateView(
    name~ : String,
    /// The CREATE's column alias list, applied positionally to the query's output. Empty when
    /// the statement named no columns; DuckDB allows FEWER aliases than columns.
    columns~ : Array[String],
    query~ : SelectStmt,
    query_sql~ : String,
    or_replace~ : Bool,
    if_not_exists~ : Bool,
    temp~ : Bool,
  )
  /// INSERT INTO ... SELECT ....
  ///
  /// `by_name` is `INSERT ... BY NAME`: the query's output columns are matched to the table's
  /// columns by NAME instead of by position, and a table column the query does not name is
  /// filled with NULL. `BY POSITION` is the default, so it carries no flag. `INSERT INTO t
  /// FROM <source>` is desugared by the parser into this statement with a `SELECT *` query,
  /// which is the same statement DuckDB reads it as.
  InsertSelect(
    table~ : String,
    path~ : Array[String],
    columns~ : Array[String],
    by_name~ : Bool,
    query~ : SelectStmt,
    /// `OR REPLACE`: a row whose UNIQUE/PRIMARY KEY collides with an inserted row is deleted
    /// before the insert, which is DuckDB's rule for this statement.
    or_replace~ : Bool,
  )
  /// DROP TABLE.
  DropTable(name~ : String, path~ : Array[String], if_exists~ : Bool)
  /// DROP VIEW.
  DropView(name~ : String, path~ : Array[String], if_exists~ : Bool)
  /// INSERT INTO ... VALUES ....
  Insert(
    table~ : String,
    path~ : Array[String],
    columns~ : Array[String],
    rows~ : Array[Array[Expr]],
    or_replace~ : Bool,
  )
  /// `UPDATE <table> [AS <alias>] SET <column> = <expr> [, ...] [FROM <source>] [WHERE <expr>]`.
  ///
  /// The assignments are kept as written, in written order, so the executor can reject a second
  /// assignment to the same column (DuckDB's Binder error) instead of silently letting the last
  /// one win. A `FROM` source turns the statement into a join: the target row is paired with
  /// every source row, and the predicate and the right-hand sides are evaluated over that pair.
  Update(
    table~ : String,
    path~ : Array[String],
    /// The table's alias, when written. Qualified names in the assignments and the predicate
    /// resolve through it, exactly as they do in a SELECT's FROM item.
    table_alias~ : String?,
    assignments~ : Array[(String, Expr)],
    from~ : FromSource?,
    where_~ : Expr?,
  )
  /// `DELETE FROM <table> [WHERE <expr>]`.
  Delete(table~ : String, path~ : Array[String], where_~ : Expr?)
  /// CREATE SEQUENCE.
  ///
  /// `start` is the FIRST value `nextval` produces, not a counter already advanced. It defaults
  /// to 1, which is DuckDB's default for an ascending sequence, and every other option is
  /// refused by the parser rather than parsed and dropped: a sequence that silently starts at 1
  /// when the statement asked for 10 would be a plausible number with no basis.
  CreateSequence(name~ : String, start~ : Int64, temp~ : Bool)
  /// `BEGIN [TRANSACTION]` / `START [TRANSACTION]`.
  BeginTransaction
  /// `COMMIT [TRANSACTION]` / `END [TRANSACTION]`.
  CommitTransaction
  /// `ROLLBACK [TRANSACTION]` / `ABORT [TRANSACTION]`.
  RollbackTransaction
  /// `CREATE [OR REPLACE] TYPE <name> AS ENUM (<labels>)`.
  ///
  /// The labels are kept in DECLARATION order because that order is the value's comparison order,
  /// not a display detail.
  CreateEnum(name~ : String, labels~ : Array[String], or_replace~ : Bool)
  /// `CREATE [OR REPLACE] TYPE <name> AS <non-ENUM type>`: DuckDB's ALIAS type.
  ///
  /// The BASE type is resolved while the statement is parsed, and it is the only thing a value of
  /// the alias ever is: `typeof(1::no_modifiers)` is INTEGER in the oracle and a cast to the alias
  /// is the base type's cast. Keeping the base rather than the alias name in the AST is what makes
  /// that identity hold everywhere instead of only in the paths that remember to look it up.
  CreateTypeAlias(name~ : String, base~ : LogicalType, or_replace~ : Bool)
  /// `ALTER TABLE <table> ALTER [COLUMN] <column> TYPE <type> USING (<expr>)`.
  ///
  /// This is the USING spelling only, and it is a distinct AST node so the executor cannot
  /// silently treat it as the plain `TYPE` rewrite, whose conversion rule set this engine has not
  /// measured. The expression is evaluated against each row's OLD values -- including the old
  /// type of the column being altered -- and its result is cast to the declared new type.
  AlterColumnTypeUsing(
    table~ : String,
    path~ : Array[String],
    column~ : String,
    type_~ : LogicalType,
    using_~ : Expr,
    using_sql~ : String,
  )
  /// `SET <name> = <value>`.
  ///
  /// The name and value are kept rather than acted on here: which settings this engine
  /// accepts is a semantics decision, and it belongs in the executor next to the reason.
  /// The settings that cannot change a computed value (execution strategy, resource limits,
  /// verification passes, profiling output) are accepted as documented no-ops; a setting that
  /// could change a result is refused by name, because ignoring it would answer a different
  /// question.
  Set(name~ : String, value~ : Expr)
  /// `PRAGMA <name>[= <value>]`: a session/diagnostic toggle in DuckDB's older spelling.
  ///
  /// It is a separate statement from `SET` because DuckDB's grammar differs (a bare name is
  /// allowed and means TRUE) and because the accepted set is judged separately: a PRAGMA that
  /// only selects an execution strategy, a verification pass or a profiling output channel cannot
  /// change a value this engine computes, while one that changes a query's meaning is refused by
  /// name just like a `SET`.
  Pragma(name~ : String, value~ : Expr?)
  /// `RESET <name>`: restore a session setting's default.
  Reset(name~ : String)
  /// `CHECKPOINT`: flush the database's write-ahead log to durable storage.
  ///
  /// This engine keeps a session's data in memory and has no WAL or database file to flush, so
  /// the statement is a documented no-op: DuckDB prints nothing and its only observable effect
  /// is durable storage, which does not exist here.
  Checkpoint
  /// `CREATE [UNIQUE] INDEX [IF NOT EXISTS] <name> ON <table> (<expr>, ...)`.
  ///
  /// An index is a physical access path: it changes no query's rows, only how they are found.
  /// This engine has no access paths to build, so the statement is validated (the table must
  /// exist, the expressions must bind) and otherwise records nothing -- the same rule the
  /// in-memory CHECKPOINT follows. A UNIQUE index WOULD change which rows are accepted, so that
  /// form is refused by name rather than accepted as a no-op.
  CreateIndex(
    name~ : String,
    table~ : String,
    path~ : Array[String],
    columns~ : Array[Expr],
    if_not_exists~ : Bool,
  )
  /// `CREATE [OR REPLACE] [TEMP] MACRO <name>(<params>) AS [TABLE] <body>`.
  ///
  /// The body is the source TEXT written after `AS`, not a parsed expression. A macro is
  /// expanded by substituting the argument expressions into the parameter positions and
  /// re-reading the result -- the same text-splice model `PREPARE` uses -- and keeping the body
  /// as text is what makes that substitution exact for every body, including one that hides its
  /// parameters inside a subquery.
  CreateMacro(
    name~ : String,
    params~ : Array[String],
    body~ : String,
    /// `AS TABLE <query>`: the body is a whole query and the macro stands in FROM position.
    is_table~ : Bool,
    /// `OR REPLACE`: replace a macro of the same name instead of raising.
    or_replace~ : Bool,
  )
}
