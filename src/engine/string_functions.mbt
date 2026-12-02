///|
/// String scalar functions whose contract is a string transform rather than a type rule.

///|
/// CONCAT_WS(separator, arg...) -- join the arguments with the separator, skipping NULLs.
///
/// DuckDB 2.0.1 semantics, checked on the oracle:
/// - a NULL separator answers NULL; a NULL argument is SKIPPED, not written as an empty field;
/// - a LIST argument is flattened into its elements (a nested LIST is refused, as DuckDB does);
/// - a NULL list element is skipped too; an empty list contributes nothing;
/// - the remaining values are rendered with CAST(value AS VARCHAR), so TRUE is 'true' and
///   1.5::DOUBLE is '1.5';
/// - if every argument is NULL or an empty list the answer is the empty string.
///
/// The separator's declared type is checked by scalar_type: 2.0.1 has
/// concat_ws(separator VARCHAR, string ANY, *args ANY) and does not cast an INTEGER separator.
fn concat_ws_value(separator : Scalar, args : Array[Scalar]) -> Scalar raise EngineError {
  match separator {
    Null => Scalar::Null
    String(sep) => {
      let pieces : Array[String] = []
      for arg in args {
        match arg {
          Null => ()
          List(values) =>
            for value in values {
              match value {
                Null => ()
                List(_) =>
                  raise EngineError::NotSupported(
                    feature="scalar function: concat_ws",
                    detail="concat_ws flattens one level of LIST; 2.0.1 refuses a nested LIST",
                  )
                other => pieces.push(other.to_duckdb_string())
              }
            }
          other => pieces.push(other.to_duckdb_string())
        }
      }
      Scalar::String(pieces.join(sep))
    }
    // Unreachable through the binder, which only admits VARCHAR or NULL separators.
    _ => Scalar::Null
  }
}
