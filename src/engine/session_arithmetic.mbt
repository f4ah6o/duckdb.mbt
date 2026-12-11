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

///|
/// Install the owning database's arithmetic settings into the active execution context.
fn install_session_arithmetic(db : Database) -> Unit {
  let cur = active_exec_context.val
  active_exec_context.val = {
    ..cur,
    integer_division: db.integer_division,
    ieee_floating_point_ops: db.ieee_floating_point_ops,
    error_on_division_by_zero: db.error_on_division_by_zero,
    optimizer_enabled: db.optimize,
  }
}

///|
/// Whether the planner's statistics propagation runs. `STATS(expr)` reports its result, so a
/// disabled optimizer answers NULL (measured on 2.0.1).
fn optimizer_enabled() -> Bool {
  active_exec_context.val.optimizer_enabled
}

///|
/// Whether `/` between two integers truncates instead of producing a DOUBLE.
fn integer_division_enabled() -> Bool {
  active_exec_context.val.integer_division
}

///|
/// Whether IEEE 754 behaviour is on for the floating point operations that can be configured.
fn ieee_floating_point_ops_enabled() -> Bool {
  active_exec_context.val.ieee_floating_point_ops
}

///|
/// Whether a division or modulo by a zero divisor RAISES rather than answering.
fn division_by_zero_raises() -> Bool {
  active_exec_context.val.error_on_division_by_zero
}
