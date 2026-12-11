///|
// Handles are slots so a closed database can be reopened without growing the table.
// A slot is never reused while its `Some` is live, which is what keeps a stale id from
// addressing another database.
let handles : Array[@engine.Database?] = []

///|
#export_name("open_db")
pub fn open_db() -> Int32 {
  let db = @engine.Database::new()
  for i = 0; i < handles.length(); i = i + 1 {
    if handles[i] is None {
      handles[i] = Some(db)
      return i
    }
  }
  let id = handles.length()
  handles.push(Some(db))
  id
}

///|
#export_name("close_db")
pub fn close_db(id : Int32) -> Unit {
  if id >= 0 && id < handles.length() {
    handles[id] = None
  }
}

///|
#export_name("in_transaction")
pub fn in_transaction(id : Int32) -> Bool {
  if id < 0 || id >= handles.length() {
    return false
  }
  match handles[id] {
    Some(db) => db.in_transaction()
    None => false
  }
}

///|
/// The JSON envelope is parsed by `JSON.parse`, so a value a JS number cannot hold exactly
/// crosses as text instead of being silently rounded: integers beyond 2^53 and decimals
/// beyond 15 significant digits. Everything else keeps the shape DuckDB's `to_json` uses
/// (measured on 2.0.1: `to_json(1.5::DECIMAL(2,1))` is `1.5` and `to_json(SUM(x))` over
/// integers is a bare number).
fn scalar_to_json(v : @engine.Scalar) -> Json {
  match v {
    Null => Json::null()
    Bool(b) => Json::boolean(b)
    Int(n) =>
      if n >= -9007199254740991L && n <= 9007199254740991L {
        Json::number(n.to_double())
      } else {
        Json::string(n.to_string())
      }
    Float(f) => finite_double_json(f.to_double())
    Double(d) => finite_double_json(d)
    String(s) => Json::string(s)
    HugeInt(n) | UHugeInt(n) | Bignum(n) => exact_integer_json(n)
    Decimal(unscaled, scale) => exact_decimal_json(unscaled, scale)
    List(items) => Json::array(items.map(scalar_to_json))
    Struct(fields) => {
      let obj : Map[String, Json] = Map([])
      for pair in fields {
        obj[pair.0] = scalar_to_json(pair.1)
      }
      Json::object(obj)
    }
    other => Json::string(other.to_duckdb_string())
  }
}

///|
fn exact_integer_json(n : @big.BigInt) -> Json {
  if n.compare_int64(-9007199254740991L) >= 0 &&
    n.compare_int64(9007199254740991L) <= 0 {
    Json::number(n.to_double())
  } else {
    Json::string(n.to_string())
  }
}

///|
fn exact_decimal_json(unscaled : @big.BigInt, scale : Int32) -> Json {
  let mut divisor = 1.0
  let mut i = 0
  while i < scale {
    divisor = divisor * 10.0
    i = i + 1
  }
  let mut multiplier = 1.0
  let mut j = 0
  while j < -scale {
    multiplier = multiplier * 10.0
    j = j + 1
  }
  let value = unscaled.to_double() / divisor * multiplier
  let text = @engine.Scalar::Decimal(unscaled, scale).to_duckdb_string()
  if !value.is_nan() && !value.is_inf() && significant_digits(text) <= 15 {
    Json::number(value)
  } else {
    Json::string(text)
  }
}

///|
/// JSON has no NaN or Infinity literal, so a non-finite value crosses as the string DuckDB's
/// `to_json` writes (`NaN`, `Infinity`, `-Infinity`; measured on 2.0.1 for FLOAT, DOUBLE and
/// negative NaN). This is explicit rather than left to the JSON encoder, whose non-finite
/// treatment is not part of the measured contract.
fn finite_double_json(d : Double) -> Json {
  if d.is_nan() {
    Json::string("NaN")
  } else if d.is_inf() {
    if d > 0.0 {
      Json::string("Infinity")
    } else {
      Json::string("-Infinity")
    }
  } else {
    Json::number(d)
  }
}

///|
/// Count significant digits after leading zeros and excluding trailing fractional zeros,
/// so `0.0001` and `1.000000000000000` stay numbers while a 38-digit DECIMAL crosses as text.
/// The decimal renderer never writes an exponent.
fn significant_digits(text : String) -> Int32 {
  let chars = text.to_array()
  let mut has_dot = false
  for ch in chars {
    if ch == '.' {
      has_dot = true
      break
    }
  }
  let mut end = chars.length()
  if has_dot {
    while end > 0 && chars[end - 1] == '0' {
      end = end - 1
    }
  }
  let mut count = 0
  let mut seen_nonzero = false
  for i = 0; i < end; i = i + 1 {
    let ch = chars[i]
    if ch == '-' || ch == '.' {
      continue
    }
    if ch == '0' && !seen_nonzero {
      continue
    }
    seen_nonzero = true
    count = count + 1
  }
  count
}

///|
fn error_envelope(code : String, message : String) -> String {
  let obj : Map[String, Json] = Map([])
  obj["ok"] = Json::boolean(false)
  obj["code"] = Json::string(code)
  obj["message"] = Json::string(message)
  Json::object(obj).stringify()
}

///|
#export_name("exec_sql")
pub fn exec_sql(id : Int32, sql : String) -> String {
  if id < 0 || id >= handles.length() {
    return error_envelope(
      "invalid_handle", "Database handle is closed or invalid",
    )
  }
  guard handles[id] is Some(db) else {
    return error_envelope("invalid_handle", "Database handle is closed")
  }
  match db.execute(sql) {
    Err(err) => error_envelope(err.category().name(), err.message())
    Ok(output) => {
      let cols = output.names.map(Json::string)
      let rows : Array[Json] = []
      for chunk in output.chunks {
        let col_count = chunk.columns.length()
        for r = 0; r < chunk.row_count; r = r + 1 {
          let row : Array[Json] = Array(capacity=col_count)
          for c = 0; c < col_count; c = c + 1 {
            row.push(scalar_to_json(chunk.value_at(r, c)))
          }
          rows.push(Json::array(row))
        }
      }
      let obj : Map[String, Json] = Map([])
      obj["ok"] = Json::boolean(true)
      obj["columns"] = Json::array(cols)
      obj["rows"] = Json::array(rows)
      Json::object(obj).stringify()
    }
  }
}
