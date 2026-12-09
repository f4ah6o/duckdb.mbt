///|
/// DuckDB 2.0.1's statistics aggregates: the variance family, the regression family, corr, and
/// the sample/population central moments.
///
/// Every one of them is a single pass over the group's qualifying rows:
///   * VAR_POP / VAR_SAMP / SEM and the regression family share Welford's online mean and
///     squared deviation (extension/core_functions/aggregate/algebraic/stddev.hpp) and the
///     co-moment (algebraic/covar.hpp, Schubert and Gertz SSDBM 2018 4.3);
///   * KURTOSIS / KURTOSIS_POP / SKEWNESS use Terriberry/Pebay's online central moments
///     (extension/core_functions/aggregate/distributive/kurtosis.cpp and skew.cpp), which keep a
///     constant input's M2 exactly 0 instead of the rounding noise of power sums.
///
/// The finalize rules -- NULL thresholds, NaN for a zero deviation, and Out of Range for a
/// non-finite moment -- are transcribed from those files, not derived from the names. The
/// corpus's `test_regression` / `test_stddev` / `test_kurtosis` / `test_skewness` / `test_corr`
/// / `test_sem` steps are the authority on the values.

///|
/// Whether `func` is one of the statistics family these accumulators serve.
fn is_statistics_aggregate(func : AggFunc) -> Bool {
  match func {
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
    | AggFunc::Corr => true
    _ => false
  }
}

///|
/// Whether `func` reads a SECOND argument. The parser puts the pair in the AST's `arg` (y, the
/// dependent variable) and `extra` (x), which is DuckDB's own signature order.
fn statistics_two_argument(func : AggFunc) -> Bool {
  match func {
    AggFunc::RegrAvgX
    | AggFunc::RegrAvgY
    | AggFunc::RegrSxx
    | AggFunc::RegrSyy
    | AggFunc::RegrSxy
    | AggFunc::RegrSlope
    | AggFunc::RegrIntercept
    | AggFunc::RegrR2
    | AggFunc::Corr => true
    _ => false
  }
}

///|
/// Welford's online mean and squared deviation: the accumulator STDDEV_POP and STDDEV_SAMP
/// already use in aggregate.mbt.
priv struct WelfordState {
  mut count : Double
  mut mean : Double
  mut dsquared : Double
}

///|
fn welford_new() -> WelfordState {
  { count: 0.0, mean: 0.0, dsquared: 0.0, }
}

///|
/// One update of `STDDevBaseOperation::Execute` (algebraic/stddev.hpp), in that order: the count
/// grows first, then the mean moves, and the deviation is accumulated from the NEW mean and the
/// OLD one. The argument order is visible because the recurrence is not associative.
fn welford_add(state : WelfordState, input : Double) -> Unit {
  state.count = state.count + 1.0
  let differential = (input - state.mean) / state.count
  let new_mean = state.mean + differential
  state.dsquared = state.dsquared + (input - new_mean) * (input - state.mean)
  state.mean = new_mean
}

///|
/// One pass over a group's qualifying PAIRS: DuckDB's CovarState plus the two StddevStates that
/// `corr`, `regr_r2`, `regr_slope` and `regr_intercept` keep beside it.
priv struct RegressionState {
  mut count : Double
  mut sum_x : Double
  mut sum_y : Double
  mut mean_x : Double
  mut mean_y : Double
  mut co_moment : Double
  mut dsquared_x : Double
  mut dsquared_y : Double
}

///|
fn regression_new() -> RegressionState {
  {
    count: 0.0,
    sum_x: 0.0,
    sum_y: 0.0,
    mean_x: 0.0,
    mean_y: 0.0,
    co_moment: 0.0,
    dsquared_x: 0.0,
    dsquared_y: 0.0,
  }
}

///|
/// One row of `CovarOperation::Operation(y, x)` followed by `STDDevBaseOperation::Execute` over
/// x and then over y, which is the order `CorrOperation` and `RegrR2Operation` use.
///
/// The co-moment's mean update is Welford's recurrence, so the means below ARE the deviation
/// states' new means; only the old mean is still needed for the squared increments. DuckDB keeps
/// duplicate accumulators for the same two means, and this single copy is bit-identical because
/// the formula and the operands are the same.
fn regression_add(state : RegressionState, y : Double, x : Double) -> Unit {
  let old_mean_x = state.mean_x
  let old_mean_y = state.mean_y
  state.count = state.count + 1.0
  let n = state.count
  let dx = x - old_mean_x
  state.mean_x = old_mean_x + dx / n
  let dy = y - old_mean_y
  state.mean_y = old_mean_y + dy / n
  state.co_moment = state.co_moment + dx * (y - state.mean_y)
  state.dsquared_x = state.dsquared_x + (x - state.mean_x) * (x - old_mean_x)
  state.dsquared_y = state.dsquared_y + (y - state.mean_y) * (y - old_mean_y)
  state.sum_x = state.sum_x + x
  state.sum_y = state.sum_y + y
}

///|
/// Terriberry/Pebay's online central moments (kurtosis.cpp, skew.cpp). `m2` is Welford's
/// squared deviation, so a constant input leaves every central moment exactly zero.
priv struct MomentState {
  mut count : Double
  mut mean : Double
  mut m2 : Double
  mut m3 : Double
  mut m4 : Double
}

///|
fn moment_new() -> MomentState {
  { count: 0.0, mean: 0.0, m2: 0.0, m3: 0.0, m4: 0.0, }
}

///|
/// One `KurtosisOperation::Operation` / `SkewnessOperation::Operation`. The HIGHER moment is
/// updated first from the OLD lower moments: DuckDB's code writes `m4 += ... m2 ... m3` before
/// `m3 += ... m2` and before `m2 += term1`, and that order is what makes a two-value group's M3
/// exactly zero instead of -0.75.
fn moment_add(state : MomentState, input : Double) -> Unit {
  let n1 = state.count
  state.count = state.count + 1.0
  let n = state.count
  let delta = input - state.mean
  let delta_n = delta / n
  let delta_n2 = delta_n * delta_n
  let term1 = delta * delta_n * n1
  state.mean = state.mean + delta_n
  state.m4 = state.m4 +
    term1 * delta_n2 * (n * n - 3.0 * n + 3.0) +
    6.0 * delta_n2 * state.m2 -
    4.0 * delta_n * state.m3
  state.m3 = state.m3 + term1 * delta_n * (n - 2.0) - 3.0 * delta_n * state.m2
  state.m2 = state.m2 + term1
}

///|
/// The variance family's finalize: STDDevBaseOperation's subclasses with the square root
/// removed (algebraic/stddev.hpp).
fn variance_finalize(func : AggFunc, state : WelfordState) -> Scalar {
  match func {
    AggFunc::VarPop =>
      if state.count == 0.0 {
        Scalar::Null
      } else if state.count > 1.0 {
        Scalar::Double(state.dsquared / state.count)
      } else {
        // One observation has population variance exactly 0.
        Scalar::Double(0.0)
      }
    AggFunc::VarSamp =>
      if state.count <= 1.0 {
        Scalar::Null
      } else {
        Scalar::Double(state.dsquared / (state.count - 1.0))
      }
    // StandardErrorOfTheMeanOperation: sqrt(dsquared/n) / sqrt(n). An empty group is NULL.
    _ =>
      if state.count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double(
          (state.dsquared / state.count).sqrt() / state.count.sqrt(),
        )
      }
  }
}

///|
/// The regression family's and `corr`'s finalize, transcribed from regr_*.cpp and corr.hpp.
///
/// The corpus pins the corner cases this function exists for: `corr(1,1)` and `regr_slope(1,1)`
/// are NaN (a zero deviation divides 0 by 0), `regr_intercept(1,1)` and `regr_r2(1,1)` are NULL,
/// and `regr_sxx(2e230*i, 0)` is 0 while `regr_sxx(0, 2e230*i)` is inf.
fn regression_finalize(func : AggFunc, state : RegressionState) -> Scalar {
  let count = state.count
  // var_pop of a side that has one pair is 0, exactly as VarPopOperation answers.
  let var_pop_x = if count > 1.0 { state.dsquared_x / count } else { 0.0 }
  let var_pop_y = if count > 1.0 { state.dsquared_y / count } else { 0.0 }
  let cov = if count == 0.0 { 0.0 } else { state.co_moment / count }
  let corr_value = if count == 0.0 {
    0.0
  } else {
    let std_x = if count > 1.0 { var_pop_x.sqrt() } else { 0.0 }
    let std_y = if count > 1.0 { var_pop_y.sqrt() } else { 0.0 }
    if std_x * std_y != 0.0 {
      cov / (std_x * std_y)
    } else {
      0.0 / 0.0
    }
  }
  match func {
    AggFunc::RegrAvgX =>
      if count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double(state.sum_x / count)
      }
    AggFunc::RegrAvgY =>
      if count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double(state.sum_y / count)
      }
    AggFunc::RegrSxx =>
      if count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double(count * var_pop_x)
      }
    AggFunc::RegrSyy =>
      if count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double(count * var_pop_y)
      }
    AggFunc::RegrSxy =>
      if count == 0.0 {
        Scalar::Null
      } else {
        Scalar::Double(count * cov)
      }
    AggFunc::RegrSlope =>
      if count == 0.0 {
        Scalar::Null
      } else if var_pop_x != 0.0 {
        Scalar::Double(cov / var_pop_x)
      } else {
        // A constant x has a zero variance; DuckDB divides by it and answers NaN, a value its
        // own runner accepts (measured: regr_slope(1,1) is NaN, not NULL).
        Scalar::Double(0.0 / 0.0)
      }
    AggFunc::RegrIntercept =>
      if count == 0.0 {
        Scalar::Null
      } else {
        let slope = if var_pop_x != 0.0 { cov / var_pop_x } else { 0.0 / 0.0 }
        // RegrInterceptOperation: a NaN slope makes the answer NULL, not NaN.
        if slope != slope {
          Scalar::Null
        } else {
          Scalar::Double(state.sum_y / count - slope * (state.sum_x / count))
        }
      }
    AggFunc::RegrR2 =>
      if var_pop_x == 0.0 {
        Scalar::Null
      } else if var_pop_y == 0.0 {
        Scalar::Double(1.0)
      } else {
        // RegrR2Operation: pow(corr, 2), with corr's own NaN rule (zero deviation).
        Scalar::Double(@math.pow(corr_value, 2.0))
      }
    // CorrOperation: a zero deviation on either side makes the answer NaN.
    _ =>
      if count == 0.0 {
        Scalar::Null
      } else {
        let std_x = if count > 1.0 { var_pop_x.sqrt() } else { 0.0 }
        let std_y = if count > 1.0 { var_pop_y.sqrt() } else { 0.0 }
        if std_x * std_y != 0.0 {
          Scalar::Double(cov / (std_x * std_y))
        } else {
          Scalar::Double(0.0 / 0.0)
        }
      }
  }
}

///|
/// The moment family's finalize (kurtosis.cpp, skew.cpp): NULL thresholds first, then the
/// population/sample formula, then the oracle's Out of Range error when the result is not
/// finite.
fn moment_finalize(
  func : AggFunc,
  state : MomentState,
) -> Scalar raise EngineError {
  let count = state.count
  // `kurtosis` needs four observations for its bias correction; `kurtosis_pop` two; `skewness`
  // three. Every one of them also requires a non-zero variance, and M2 is exactly 0 for a
  // constant input.
  let enough = match func {
    AggFunc::Kurtosis => count > 3.0
    AggFunc::KurtosisPop => count > 1.0
    _ => count > 2.0
  }
  if !enough || state.m2 <= 0.0 {
    return Scalar::Null
  }
  let n = count
  let m4_over_m2_sqr = n * (state.m4 / state.m2) / state.m2
  let value = match func {
    AggFunc::Kurtosis =>
      (n - 1.0) *
      ((n + 1.0) * m4_over_m2_sqr - 3.0 * (n - 1.0)) /
      ((n - 2.0) * (n - 3.0))
    AggFunc::KurtosisPop => m4_over_m2_sqr - 3.0
    _ => {
      let g1 = n.sqrt() * (state.m3 / state.m2) / state.m2.sqrt()
      (n * (n - 1.0)).sqrt() / (n - 2.0) * g1
    }
  }
  if !value.is_finite() {
    // DuckDB's own messages (measured): "Kurtosis is out of range!" and "SKEW is out of range!".
    let message = match func {
      AggFunc::Kurtosis | AggFunc::KurtosisPop => "Kurtosis is out of range!"
      _ => "SKEW is out of range!"
    }
    raise EngineError::InvalidInput(message~)
  }
  Scalar::Double(value)
}

///|
/// Evaluate one statistics aggregate over one group.
///
/// Two-argument aggregates read `key` as x and `argument` as y, and drop a row unless BOTH
/// sides are non-NULL -- DuckDB's binary aggregate has `IgnoreNull`, which is what makes
/// `regr_count` and every regression function count PAIRS. One-argument aggregates drop only
/// their own NULL rows.
fn statistics_aggregate_value(
  func : AggFunc,
  argument : Column,
  key : Column?,
  rows : Array[Int32],
  order : GroupOrder?,
) -> Scalar raise EngineError {
  let ordered = ordered_group_rows(rows, order)
  if statistics_two_argument(func) {
    let x_column = match key {
      Some(column) => column
      None =>
        raise EngineError::Binder(
          message=aggregate_sql_name(func) + " requires two arguments",
        )
    }
    let state = regression_new()
    for row in ordered {
      match
        (
          numeric_to_double(argument.value_at(row)),
          numeric_to_double(x_column.value_at(row)),
        ) {
        (Some(y), Some(x)) => regression_add(state, y, x)
        _ => ()
      }
    }
    regression_finalize(func, state)
  } else {
    match func {
      AggFunc::Kurtosis | AggFunc::KurtosisPop | AggFunc::Skewness => {
        let state = moment_new()
        for row in ordered {
          match numeric_to_double(argument.value_at(row)) {
            Some(input) => moment_add(state, input)
            None => ()
          }
        }
        moment_finalize(func, state)
      }
      _ => {
        let state = welford_new()
        for row in ordered {
          match numeric_to_double(argument.value_at(row)) {
            Some(input) => welford_add(state, input)
            None => ()
          }
        }
        variance_finalize(func, state)
      }
    }
  }
}
