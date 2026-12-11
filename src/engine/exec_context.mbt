///|
/// Unified per-execution context snapshot replacing the three separate module-level Refs
/// (`cancel_context`, `session_arithmetic`, `session_collation`).
///
/// Every entry point and pull-based stream step installs a snapshot via `with_exec_context`
/// and restores the previous snapshot with `defer`, so interleaved streams or nested calls
/// across databases with different session settings or cancellation tokens never leak state.
priv struct ExecContext {
  integer_division : Bool
  ieee_floating_point_ops : Bool
  error_on_division_by_zero : Bool
  /// Whether the planner's statistics propagation runs. `STATS(expr)` reports its result, so
  /// a disabled optimizer answers NULL (measured on 2.0.1). It is carried here because the
  /// binder reads it below the statement entry point, where only the context is in scope.
  optimizer_enabled : Bool
  default_collation : String
  cancel_token : CancelToken?
  stream_token : CancelToken?
}

///|
fn ExecContext::default() -> ExecContext {
  {
    integer_division: false,
    ieee_floating_point_ops: true,
    error_on_division_by_zero: true,
    optimizer_enabled: true,
    default_collation: "",
    cancel_token: None,
    stream_token: None,
  }
}

///|
fn ExecContext::from_database(
  db : Database,
  cancel_token~ : CancelToken? = active_exec_context.val.cancel_token,
  stream_token~ : CancelToken? = active_exec_context.val.stream_token,
) -> ExecContext {
  {
    integer_division: db.integer_division,
    ieee_floating_point_ops: db.ieee_floating_point_ops,
    error_on_division_by_zero: db.error_on_division_by_zero,
    optimizer_enabled: db.optimize,
    default_collation: db.default_collation,
    cancel_token,
    stream_token,
  }
}

///|
fn ExecContext::from_settings(
  settings : SessionSettings,
  cancel_token~ : CancelToken? = active_exec_context.val.cancel_token,
  stream_token~ : CancelToken? = active_exec_context.val.stream_token,
) -> ExecContext {
  {
    integer_division: settings.integer_division,
    ieee_floating_point_ops: settings.ieee_floating_point_ops,
    error_on_division_by_zero: settings.error_on_division_by_zero,
    optimizer_enabled: settings.optimize,
    default_collation: settings.default_collation,
    cancel_token,
    stream_token,
  }
}

///|
fn ExecContext::from_default_connection(
  db : Database,
  cancel_token~ : CancelToken? = active_exec_context.val.cancel_token,
  stream_token~ : CancelToken? = active_exec_context.val.stream_token,
) -> ExecContext {
  match db.default_conn {
    Some(conn) =>
      ExecContext::from_settings(conn.settings, cancel_token~, stream_token~)
    None => ExecContext::from_database(db, cancel_token~, stream_token~)
  }
}

///|
let active_exec_context : Ref[ExecContext] = { val: ExecContext::default(), }

///|
fn[T] with_exec_context(
  ctx : ExecContext,
  body : () -> T raise EngineError,
) -> T raise EngineError {
  let prev = active_exec_context.val
  active_exec_context.val = ctx
  defer {
    active_exec_context.val = prev
  }
  body()
}

///|
fn[T] with_exec_context_result(
  ctx : ExecContext,
  body : () -> Result[T, EngineError],
) -> Result[T, EngineError] {
  let prev = active_exec_context.val
  active_exec_context.val = ctx
  defer {
    active_exec_context.val = prev
  }
  body()
}
