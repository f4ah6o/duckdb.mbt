///|
/// DuckDB's `format`: a brace format string over already-evaluated arguments.
fn format_apply(
  format : String,
  raw_args : Array[Scalar],
) -> String raise EngineError {
  let args = raw_args.map(fmt_coerce)
  let chars = format.to_array()
  let n = chars.length()
  let mut out = ""
  let cursor = fmt_cursor_new()
  let mut i = 0
  while i < n {
    let c = chars[i]
    if c == '{' {
      if i + 1 < n && chars[i + 1] == '{' {
        out = out + "{"
        i = i + 2
        continue
      }
      let mut close = i + 1
      while close < n && chars[close] != '}' {
        close = close + 1
      }
      if close >= n {
        raise EngineError::InvalidInput(message="missing '}' in format string")
      }
      let mut colon = -1
      let mut k = i + 1
      while k < close {
        if chars[k] == ':' {
          colon = k
          break
        }
        k = k + 1
      }
      let id_end = if colon >= 0 { colon } else { close }
      let spec_start = if colon >= 0 { colon + 1 } else { close }
      let manual = if id_end == i + 1 {
        -1
      } else if chars[i + 1].is_ascii_digit() {
        // fmt's `parse_nonnegative_int` stops after a leading zero, so `{01}` leaves a digit
        // behind and is an invalid format string rather than argument 1.
        let (value, next) = fmt_parse_nonneg_int(chars, i + 1, id_end)
        if next != id_end {
          raise EngineError::InvalidInput(message="invalid format string")
        }
        value
      } else {
        let name = fmt_slice(chars, i + 1, id_end)
        raise EngineError::InvalidInput(
          message="Argument with name \"" +
            name +
            "\" not found, did you mean to use it as a format specifier (e.g. {:" +
            name +
            "})",
        )
      }
      let value = fmt_take_arg(args, cursor, manual)
      let (specs, stop) = fmt_parse_specs(chars, spec_start, args, cursor)
      if stop >= n || chars[stop] != '}' {
        raise EngineError::InvalidInput(message="missing '}' in format string")
      }
      out = out + fmt_format_value(specs, value)
      i = stop + 1
      continue
    }
    if c == '}' {
      if i + 1 < n && chars[i + 1] == '}' {
        out = out + "}"
        i = i + 2
        continue
      }
      raise EngineError::InvalidInput(message="unmatched '}' in format string")
    }
    out = out + c.to_string()
    i = i + 1
  }
  out
}
