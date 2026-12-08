///|
/// Native DuckDB oracle adapter.
///
/// Native DuckDB is the primary semantic oracle. This adapter runs SQL through the
/// existing native binding and converts the result into the same `Observation` shape the
/// Pure engine produces, so the comparator can treat them identically.
///
/// Only `query_chunks` is used: it returns `Array[VectorChunk]`, which is public API.
/// Reaching into `QueryResult`'s private fields would couple verification to internals.
///
/// The native binding calls its callbacks synchronously, which is why collecting into
/// refs is sound here.

///|
/// Map a DuckDB column type onto the engine's logical type.
///
/// Types the engine does not implement map to `Unknown`; the comparator ignores types
/// unless a policy asks for them, so this cannot silently manufacture agreement about a
/// type the engine never claimed.
fn logical_type_of(column_type : @duckdb.ColumnType) -> @engine.LogicalType {
  match column_type {
    @duckdb.ColumnType::Boolean => @engine.LogicalType::Boolean
    @duckdb.ColumnType::TinyInt => @engine.LogicalType::TinyInt
    @duckdb.ColumnType::SmallInt => @engine.LogicalType::SmallInt
    @duckdb.ColumnType::Integer => @engine.LogicalType::Integer
    @duckdb.ColumnType::BigInt => @engine.LogicalType::BigInt
    @duckdb.ColumnType::Float => @engine.LogicalType::Float
    @duckdb.ColumnType::Double => @engine.LogicalType::Double
    @duckdb.ColumnType::Varchar => @engine.LogicalType::Varchar
    @duckdb.ColumnType::Blob => @engine.LogicalType::Blob
    @duckdb.ColumnType::Date => @engine.LogicalType::Date
    @duckdb.ColumnType::Timestamp => @engine.LogicalType::Timestamp
    @duckdb.ColumnType::HugeInt => @engine.LogicalType::HugeInt
    // DECIMAL needs its width and scale, which ColumnType does not carry, so it stays UNKNOWN
    // and the case is reported UNSUPPORTED rather than compared as if it were exact.
    _ => @engine.LogicalType::Unknown
  }
}

///|
/// Map one DuckDB value onto an engine scalar.
///
/// Unsupported payloads return `None` so the case is reported as UNSUPPORTED rather than
/// compared approximately.
fn scalar_of(value : @duckdb.Value) -> @engine.Scalar? {
  match value {
    @duckdb.Value::Null => Some(@engine.Scalar::Null)
    @duckdb.Value::Bool(b) => Some(@engine.Scalar::Bool(b))
    @duckdb.Value::Int(i) => Some(@engine.Scalar::Int(i.to_int64()))
    @duckdb.Value::Int64(i) => Some(@engine.Scalar::Int(i))
    @duckdb.Value::Double(d) => Some(@engine.Scalar::Double(d))
    @duckdb.Value::String(s) => Some(@engine.Scalar::String(s))
    @duckdb.Value::Date(d) => Some(@engine.Scalar::Date(d))
    @duckdb.Value::Timestamp(t) => Some(@engine.Scalar::Timestamp(t))
    _ => None
  }
}

///|
/// Map the binding's normalized DuckDB error type onto an engine category.
///
/// An unrecognised type maps to `Internal`, which is deliberately pessimistic: if the
/// oracle and the engine disagree about an error, the comparison must fail loudly rather
/// than silently agree.
fn category_of_duckdb(error_type : String?) -> @engine.ErrorCategory {
  match error_type {
    Some(name) =>
      if name == "parser" {
        @engine.ErrorCategory::Parser
      } else if name == "binder" {
        @engine.ErrorCategory::Binder
      } else if name == "catalog" {
        @engine.ErrorCategory::Catalog
      } else if name == "conversion" {
        @engine.ErrorCategory::Conversion
      } else if name == "invalid_input" {
        @engine.ErrorCategory::InvalidInput
      } else if name == "constraint" {
        @engine.ErrorCategory::Constraint
      } else if name == "transaction" || name == "transaction_context" {
        @engine.ErrorCategory::Transaction
      } else {
        @engine.ErrorCategory::Internal
      }
    None => @engine.ErrorCategory::Internal
  }
}

///|
/// Collect a DuckDB result chunk stream into an observation.
pub fn observation_of_chunks(
  chunks : Array[@duckdb.VectorChunk],
) -> Result[@differential.Observation, String] {
  if chunks.length() == 0 {
    return Ok({ names: [], types: [], type_names: [], rows: [], error: None, })
  }
  let first = chunks[0]
  let names = first.columns
  let types : Array[@engine.LogicalType] = []
  for vector in first.vectors {
    types.push(logical_type_of(vector.logical_type))
  }
  let rows : Array[Array[@engine.Scalar]] = []
  for chunk in chunks {
    let width = chunk.vectors.length()
    let height = if width == 0 { 0 } else { chunk.vectors[0].len().to_int() }
    for r = 0; r < height; r = r + 1 {
      let cells : Array[@engine.Scalar] = []
      for c = 0; c < width; c = c + 1 {
        let vector = chunk.vectors[c]
        if vector.is_null(r) {
          cells.push(@engine.Scalar::Null)
        } else {
          match scalar_of(vector.value_at(r)) {
            Some(value) => cells.push(value)
            None =>
              // Reported as UNSUPPORTED, not as a failure and not approximated: the
              // comparator refuses to compare a value it cannot represent exactly.
              return Err(
                "UNSUPPORTED: the oracle produced a value type the comparator cannot represent exactly (for example DECIMAL)",
              )
          }
        }
      }
      rows.push(cells)
    }
  }
  // The type identity comes from DuckDB's own vector metadata, through logical_type_of, so a
  // wrong mapping shows up as a mismatch rather than being defined to agree.
  Ok({
    names,
    types,
    type_names: types.map(fn(t) { t.sql_name() }),
    rows,
    error: None,
  })
}

///|
/// The major version of the DuckDB the oracle is linked against.
///
/// Used only to classify documented version differences. It never changes what the engine
/// is expected to do, which stays pinned to the primary lane in manifests/oracle.json.
pub fn oracle_major_version() -> Result[Int32, String] {
  match observe_duckdb([], "select version() as v") {
    Ok(observation) => {
      if observation.rows.length() != 1 || observation.rows[0].length() != 1 {
        return Err("could not read the oracle version")
      }
      match observation.rows[0][0] {
        @engine.Scalar::String(text) => {
          let digits = StringBuilder()
          let mut seen = false
          for c in text {
            if c >= '0' && c <= '9' {
              digits.write_char(c)
              seen = true
            } else if seen {
              break
            }
          }
          if !seen {
            return Err("unrecognised oracle version '" + text + "'")
          }
          match try_parse_int64_simple(digits.to_string()) {
            Some(value) => Ok(value)
            None => Err("unrecognised oracle version '" + text + "'")
          }
        }
        _ => Err("oracle version was not text")
      }
    }
    Err(message) => Err(message)
  }
}

///|
/// Parse a non-negative decimal integer, returning `None` on malformed input.
fn try_parse_int64_simple(text : String) -> Int32? {
  let mut value = 0
  for c in text {
    if c < '0' || c > '9' {
      return None
    }
    value = value * 10 + (c.to_int() - '0'.to_int())
  }
  Some(value)
}

///|
/// Run one statement against native DuckDB and observe it.
///
/// Setup statements are executed on the same connection before the query, mirroring the
/// corpus notion of an initial state.
pub fn observe_duckdb(
  setup : Array[String],
  query : String,
) -> Result[@differential.Observation, String] {
  let chunks_ref : Ref[Array[@duckdb.VectorChunk]?] = Ref(None)
  let error_ref : Ref[String?] = Ref(None)
  let category_ref : Ref[@engine.ErrorCategory?] = Ref(None)
  @duckdb.connect(on_ready=fn(ready) {
    match ready {
      Ok(conn) => {
        // Setup is state establishment, not an assertion: a statement may be *meant* to fail
        // (a rejected insert must leave the table unchanged). The observation is the final
        // query, so a divergence in the resulting state still shows up as a mismatch.
        for statement in setup {
          conn.query(statement, on_done=fn(_) { () })
        }
        conn.query_chunks(query, on_done=fn(done) {
          match done {
            Ok(chunks) => chunks_ref.val = Some(chunks)
            Err(error) => {
              error_ref.val = Some(error.message())
              category_ref.val = Some(category_of_duckdb(error.error_type()))
            }
          }
        })
        conn.close(on_done=fn(_) { () })
      }
      Err(error) => error_ref.val = Some("connect failed: " + error.message())
    }
  })
  match error_ref.val {
    Some(message) =>
      match category_ref.val {
        Some(category) =>
          Ok({
            names: [],
            types: [],
            type_names: [],
            rows: [],
            error: Some(category),
          })
        None => Err(message)
      }
    None =>
      match chunks_ref.val {
        Some(chunks) => observation_of_chunks(chunks)
        None => Err("the oracle produced no result")
      }
  }
}
