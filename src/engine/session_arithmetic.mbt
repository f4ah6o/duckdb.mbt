///|
/// The arithmetic session settings that change how a VALUE is computed, as the expression
/// evaluators see them.
///
/// The `Database` OWNS these values: they are fields of it, written by `SET`/`RESET`, and they
/// are what a statement of that session reads back. This cell is only the CHANNEL that carries
/// them under the evaluation layer, which takes no session: `eval_expr` (the AST route),
/// `eval_bound` (the bound-expression route) and the typed columnar fast path are recursive
/// code whose call sites pass a `Relation` and an expression, and threading a fourth value
/// through every one of them would rewrite the whole evaluation layer to carry three booleans.
///
/// The codebase's usual pattern for a session flag that affects a BINDING decision
/// (`order_by_non_integer_literal`) is an explicit parameter at the two places it is read.
/// That works there because the read sites are shallow. These three are read at the bottom of
/// two recursive evaluators, which is why they take the channel instead.
///
/// Why this cannot leak a value into another statement or session:
/// * every statement starts with `install_session_arithmetic`, which OVERWRITES the cell from
///   the database that is about to run, so no later statement ever reads an earlier one's value;
/// * one statement never runs inside another and the engine is single-threaded per call, so the
///   cell never holds two sessions' values at once;
/// * `Database::new` and `RESET` restore the defaults, so a session that never sets a value
///   evaluates exactly as it did before these settings existed.
priv struct SessionArithmetic {
  mut integer_division : Bool
  mut ieee_floating_point_ops : Bool
  mut error_on_division_by_zero : Bool
  /// Whether the planner's statistics propagation runs. `STATS(expr)` reports those statistics,
  /// so with the optimizer disabled it answers NULL (measured on 2.0.1), which is why the flag
  /// travels through this channel rather than staying only on `Database`.
  mut optimizer_enabled : Bool
}

///|
/// The defaults are DuckDB 2.0.1's: `/` is floating point division, IEEE 754 behaviour is on,
/// and dividing by zero raises.
let session_arithmetic : Ref[SessionArithmetic] = {
  val: {
    integer_division: false,
    ieee_floating_point_ops: true,
    error_on_division_by_zero: true,
    optimizer_enabled: true,
  },
}

///|
/// Install the owning database's arithmetic settings for the statement that is about to run.
///
/// Called at the top of both statement entry points, before anything is parsed or evaluated.
fn install_session_arithmetic(db : Database) -> Unit {
  session_arithmetic.val.integer_division = db.integer_division
  session_arithmetic.val.ieee_floating_point_ops = db.ieee_floating_point_ops
  session_arithmetic.val.error_on_division_by_zero = db.error_on_division_by_zero
  session_arithmetic.val.optimizer_enabled = db.optimize
}

///|
/// Whether the planner's statistics propagation runs. `STATS(expr)` reports its result, so a
/// disabled optimizer answers NULL (measured on 2.0.1).
fn optimizer_enabled() -> Bool {
  session_arithmetic.val.optimizer_enabled
}

///|
/// Whether `/` between two integers truncates instead of producing a DOUBLE.
fn integer_division_enabled() -> Bool {
  session_arithmetic.val.integer_division
}

///|
/// Whether IEEE 754 behaviour is on for the floating point operations that can be configured:
/// division and modulo by zero, and zero raised to a negative power. With it OFF those raise
/// instead of answering infinity or NaN, which is what DuckDB 2.0.1 does (measured: with
/// `ieee_floating_point_ops=false`, `7.5/0`, `7.5%0` and `power(0.0,-2.0)` are errors, while
/// `1e308*1e308` still answers `inf` -- the setting is not a blanket finite-result check, and
/// this engine does not pretend it is).
fn ieee_floating_point_ops_enabled() -> Bool {
  session_arithmetic.val.ieee_floating_point_ops
}

///|
/// Whether a division or modulo by a zero divisor RAISES rather than answering.
///
/// DuckDB 2.0.1's rule, measured: with the setting on (the default) integer `//`, `%`,
/// `divide()` and `mod()` raise, and so does a floating point operation that is already denied
/// by `ieee_floating_point_ops=false`; with it off those answer NULL. With
/// `ieee_floating_point_ops=true` and `integer_division=false` it does not make a floating
/// point `/` by zero raise, because that operation answers an infinity under IEEE 754.
fn division_by_zero_raises() -> Bool {
  session_arithmetic.val.error_on_division_by_zero
}
