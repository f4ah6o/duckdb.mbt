///|
/// Parse one statement and require the input to be exhausted.
fn parse_sql(sql : String) -> Result[Statement, EngineError] {
  parse_sql_with(sql, false)
}

///|
/// Result type of a scalar call from argument TYPES alone, or an explicit refusal.
///
/// This is the entry point for callers that know only the types. It is exactly
/// `scalar_type_for_call` with no literals, so a function that needs one refuses by name rather
/// than inventing a result type.
fn scalar_type(
  name : String,
  arg_types : Array[LogicalType],
) -> LogicalType raise EngineError {
  scalar_type_for_call(
    name,
    arg_types.map(fn(type_) { { type_, literal: None, } }),
  )
}
