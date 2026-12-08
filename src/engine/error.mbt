///|
/// Error categories the comparator and the conformance dashboard compare on.
///
/// Errors are compared by category, never by message text: message wording is not a
/// stable part of DuckDB's observable contract, and asserting on it would produce
/// spurious mismatches across versions without catching real bugs.
///
/// The names map onto DuckDB's own error classes so the oracle adapter can classify
/// DuckDB failures and engine failures the same way.
#derive(Eq)
pub(all) enum ErrorCategory {
  /// Lexer or parser rejection.
  Parser
  /// Statement is valid SQL but semantically invalid (unknown column, type error).
  Binder
  /// Missing table or other catalog object.
  Catalog
  /// An explicit CAST or implicit conversion failed or overflowed.
  Conversion
  /// Invalid argument to an operation, including division by zero.
  InvalidInput
  /// A stored row would violate a declared constraint (NOT NULL, UNIQUE).
  Constraint
  /// The construct is valid SQL that this engine does not implement yet.
  NotSupported
  /// An internal invariant was violated. Always a bug.
  Internal
  /// Query execution was interrupted by a cancellation request.
  Interrupted
  /// A transaction lifecycle or conflict error (nested BEGIN, COMMIT/ROLLBACK without tx, conflict).
  Transaction
}

///|
/// A structured engine failure.
///
/// Declared as a `suberror` so internal helpers propagate with `raise` and the public
/// boundary converts to `Result` exactly once. Every variant carries a human-readable
/// message; `category()` is the part that is part of the observable contract.
pub suberror EngineError {
  /// Lexical or syntactic failure at `offset` in the submitted SQL.
  Parse(message~ : String, offset~ : Int32)
  /// The statement could not be bound.
  Binder(message~ : String)
  /// A catalog object is missing.
  Catalog(message~ : String)
  /// A value could not be converted to the requested type.
  Conversion(message~ : String)
  /// An argument was invalid for the operation.
  InvalidInput(message~ : String)
  /// A row would violate a declared constraint.
  Constraint(message~ : String)
  /// The feature is not implemented.
  NotSupported(feature~ : String, detail~ : String)
  /// An internal invariant was violated.
  Internal(message~ : String)
  /// Query execution was interrupted by a cancellation request.
  Interrupted(message~ : String)
  /// A transaction lifecycle or conflict error.
  Transaction(message~ : String)
}

///|
/// Build a parse error positioned at `offset`.
pub fn EngineError::parse_at(message : String, offset : Int32) -> EngineError {
  Parse(message~, offset~)
}

///|
/// The comparable category of this error.
pub fn EngineError::category(self : EngineError) -> ErrorCategory {
  match self {
    Parse(..) => Parser
    Binder(..) => Binder
    Catalog(..) => Catalog
    Conversion(..) => Conversion
    InvalidInput(..) => InvalidInput
    Constraint(..) => Constraint
    NotSupported(..) => NotSupported
    Internal(..) => Internal
    Interrupted(..) => Interrupted
    Transaction(..) => Transaction
  }
}

///|
/// A stable name for the category, used in observation reports and snapshots.
pub fn ErrorCategory::name(self : ErrorCategory) -> String {
  match self {
    Parser => "parser"
    Binder => "binder"
    Catalog => "catalog"
    Conversion => "conversion"
    InvalidInput => "invalid_input"
    Constraint => "constraint"
    NotSupported => "not_supported"
    Internal => "internal"
    Interrupted => "interrupted"
    Transaction => "transaction"
  }
}

///|
/// The diagnostic text.
pub fn EngineError::message(self : EngineError) -> String {
  match self {
    Parse(message~, offset~) => "\{message} at offset \{offset}"
    Binder(message~) => message
    Catalog(message~) => message
    Conversion(message~) => message
    InvalidInput(message~) => message
    Constraint(message~) => message
    NotSupported(feature~, detail~) => "\{feature} is not supported: \{detail}"
    Internal(message~) => "internal error: \{message}"
    Interrupted(message~) => message
    Transaction(message~) => message
  }
}
