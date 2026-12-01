///|
/// The outcome of one statement that is not the final observation.
///
/// Setup statements are part of what a database does. One that is meant to fail must fail on
/// both engines, and with the same error class -- otherwise "the table is unchanged for the
/// wrong reason" passes silently. Errors compare by category, never by message text.
#derive(Eq)
pub(all) enum StepOutcome {
  Succeeded
  Failed(@engine.ErrorCategory)
}
