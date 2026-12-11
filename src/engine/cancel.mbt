///|
/// Cooperative cancellation token checked periodically during query execution and streaming.
///
/// Designed for pure MoonBit execution across js, wasm-gc, and native targets without native
/// threads or atomics. Callers request cancellation with `cancel()`, and engine operators check
/// `check()` / `check_active_cancel()` at statement, chunk, and 2048-row block boundaries.
pub struct CancelToken {
  priv mut cancelled : Bool
}

///|
/// Create a new uncancelled token.
pub fn CancelToken::new() -> CancelToken {
  { cancelled: false, }
}

///|
/// Request cooperative cancellation on this token.
pub fn CancelToken::cancel(self : CancelToken) -> Unit {
  self.cancelled = true
}

///|
/// Return whether cancellation has been requested.
pub fn CancelToken::is_cancelled(self : CancelToken) -> Bool {
  self.cancelled
}

///|
/// Raise `EngineError::Interrupted` if cancellation has been requested.
pub fn CancelToken::check(self : CancelToken) -> Unit raise EngineError {
  if self.cancelled {
    raise EngineError::Interrupted(message="Query interrupted")
  }
}

///|
/// Check interval (in rows/iterations) for cooperative cancellation inside tight loops.
let cancel_check_interval : Int32 = 2048

///|
/// Scoped active cancellation state for the query currently executing on this thread.
///
/// Mirrors `session_arithmetic.mbt` and `session_collation.mbt`: internal helpers and operator
/// loops read this channel instead of threading a token through every expression and operator
/// signature. Every entry point saves and restores the previous state with `defer`, so a failed,
/// cancelled, or interleaved query can never leak cancelled state into subsequent queries.

///|
/// Separate Ref so test-only mutation never triggers `unused_mut` in non-test builds.
let cancel_test_hook : Ref[(() -> Unit)?] = { val: None, }

///|
/// Check the active cancellation tokens (and optional whitebox test hook).
fn check_active_cancel() -> Unit raise EngineError {
  match cancel_test_hook.val {
    Some(hook) => hook()
    None => ()
  }
  match active_exec_context.val.stream_token {
    Some(token) => token.check()
    None => ()
  }
  match active_exec_context.val.cancel_token {
    Some(token) => token.check()
    None => ()
  }
}

///|
/// Run a `Result`-returning `body` with `token` active, restoring previous context on exit.
fn[T] with_cancel_token_result(
  token : CancelToken?,
  body : () -> Result[T, EngineError],
) -> Result[T, EngineError] {
  let cur = active_exec_context.val
  with_exec_context_result(
    { ..cur, cancel_token: token, stream_token: None, },
    body,
  )
}
