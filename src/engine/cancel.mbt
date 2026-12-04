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
priv struct CancelContext {
  mut token : CancelToken?
  mut stream_token : CancelToken?
}

///|
let cancel_context : Ref[CancelContext] = {
  val: { token: None, stream_token: None, },
}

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
  match cancel_context.val.stream_token {
    Some(token) => token.check()
    None => ()
  }
  match cancel_context.val.token {
    Some(token) => token.check()
    None => ()
  }
}

///|
/// Run `body` with `token` and `stream_token` active, restoring previous tokens on exit.
fn[T] with_cancel_tokens(
  token : CancelToken?,
  stream_token : CancelToken?,
  body : () -> T raise EngineError,
) -> T raise EngineError {
  let prev_token = cancel_context.val.token
  let prev_stream = cancel_context.val.stream_token
  cancel_context.val.token = token
  cancel_context.val.stream_token = stream_token
  defer {
    cancel_context.val.token = prev_token
    cancel_context.val.stream_token = prev_stream
  }
  body()
}

///|
/// Run a `Result`-returning `body` with `token` active, restoring previous tokens on exit.
fn[T] with_cancel_token_result(
  token : CancelToken?,
  body : () -> Result[T, EngineError],
) -> Result[T, EngineError] {
  let prev_token = cancel_context.val.token
  let prev_stream = cancel_context.val.stream_token
  cancel_context.val.token = token
  cancel_context.val.stream_token = None
  defer {
    cancel_context.val.token = prev_token
    cancel_context.val.stream_token = prev_stream
  }
  body()
}
