///|
/// The `printf` and `format` drivers.
///
/// Both walk a format string and hand each conversion to the specifier engine in
/// `format_spec.mbt`. `printf` uses fmt's C-style parser (flags, width, `.precision`, length
/// modifiers, a conversion character) while `format` uses its brace parser (`{}`, `{1}`,
/// `{:spec}`); the value formatting is shared, exactly as DuckDB shares it.

///|
/// An argument used as a width or precision must be an integer.
fn fmt_arg_as_int(arg : FmtArg, purpose : String) -> Int32 raise EngineError {
  match arg {
    FmtArgBool(b) => if b { 1 } else { 0 }
    FmtArgInt(v) => {
      if v > 2147483647L || v < -2147483648L {
        raise EngineError::InvalidInput(message=purpose + " is too big")
      }
      v.to_int()
    }
    FmtArgHuge(v) => {
      if v.compare_int(2147483647) > 0 || v.compare_int(-2147483648) < 0 {
        raise EngineError::InvalidInput(message=purpose + " is too big")
      }
      v.to_int()
    }
    _ => raise EngineError::InvalidInput(message=purpose + " is not integer")
  }
}

///|
/// Render one conversion of a `printf` format string.
fn fmt_printf_value(
  specs : FmtSpecs,
  value : FmtArg,
  len_mod : String,
) -> String raise EngineError {
  match value {
    FmtArgString(s) =>
      if specs.type_char != 's' {
        raise EngineError::InvalidInput(
          message="Invalid type specifier \"" +
            specs.type_char.to_string() +
            "\" for formatting a value of type string",
        )
      } else {
        fmt_render_string(specs, s, FmtAlignRight)
      }
    FmtArgBool(b) =>
      if specs.type_char == 's' {
        fmt_render_string(
          specs,
          if b {
            "true"
          } else {
            "false"
          },
          FmtAlignRight,
        )
      } else if specs.type_char == 'c' {
        fmt_render_char(specs, value)
      } else {
        fmt_render_int(
          specs,
          fmt_int_core(value, len_mod, specs.type_char),
          true,
        )
      }
    FmtArgInt(_) | FmtArgHuge(_) =>
      if specs.type_char == 'c' {
        fmt_render_char(specs, value)
      } else {
        fmt_render_int(
          specs,
          fmt_int_core(value, len_mod, specs.type_char),
          true,
        )
      }
    FmtArgDouble(_) =>
      match value {
        FmtArgDouble(d) => fmt_render_float(specs, d)
        // Unreachable: the outer match already established the variant.
        other =>
          raise EngineError::Internal(
            message="printf argument changed variant during formatting: " +
              other.kind_name(),
          )
      }
  }
}

///|
/// `%c`: one byte, and the byte must leave the result valid UTF-8.
///
/// DuckDB converts the argument to `char` (the low eight bits) and then validates the whole
/// result; a lone byte above 0x7F is never valid UTF-8 on its own, which is why
/// `printf('%c', 255)` is an error while `printf('%c', 65)` is `A`.
fn fmt_render_char(
  specs : FmtSpecs,
  value : FmtArg,
) -> String raise EngineError {
  let core = fmt_int_core(value, "", 'c')
  let byte = match core {
    FmtIntU64(v) => (v & 0xFFUL).to_int()
    FmtIntS64(v) => (v.reinterpret_as_uint64() & 0xFFUL).to_int()
    FmtIntU128(v) => (v % @big.BigInt::from_int(256)).to_int()
    FmtIntS128(v) =>
      (fmt_huge_unsigned(v) % @big.BigInt::from_int(256)).to_int()
  }
  if byte >= 128 {
    raise EngineError::InvalidInput(
      message="Invalid UTF8 produced by format string \"" +
        "%c\" - note that %c writes a single byte, use chr(...) to write a Unicode code point",
    )
  }
  // The C `%c` path clears the sign and alternate flags and always right-aligns.
  let char_specs = { ..specs, sign: fmt_nul, alt: false, align: FmtAlignRight, }
  fmt_pad_text(char_specs, byte.unsafe_to_char().to_string(), FmtAlignRight)
}

///|
/// DuckDB's `printf`: a C-style format string over already-evaluated arguments.
fn printf_apply(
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
    if chars[i] != '%' {
      out = out + chars[i].to_string()
      i = i + 1
      continue
    }
    if i + 1 < n && chars[i + 1] == '%' {
      out = out + "%"
      i = i + 2
      continue
    }
    let mut specs = fmt_specs_new()
    specs = { ..specs, align: FmtAlignRight, }
    let mut j = i + 1
    let mut arg_index = -1
    let mut width_taken = false
    if j < n && chars[j].is_ascii_digit() {
      let first = chars[j]
      let (value, next) = fmt_parse_nonneg_int(chars, j, n)
      j = next
      if j < n && chars[j] == '$' {
        j = j + 1
        arg_index = value
      } else if value != 0 {
        // A nonzero width ends the header: the flag loop is not entered afterwards, which is
        // why `%08,d` treats `,` as the conversion character and fails.
        specs = { ..specs, width: value, }
        width_taken = true
      } else if first == '0' {
        specs = { ..specs, fill: '0', }
      }
    }
    if !width_taken {
      let mut parsing = true
      while parsing && j < n {
        match chars[j] {
          '-' => {
            specs = { ..specs, align: FmtAlignLeft, }
            j = j + 1
          }
          '+' => {
            specs = { ..specs, sign: '+', }
            j = j + 1
          }
          '0' => {
            specs = { ..specs, fill: '0', }
            j = j + 1
          }
          ' ' => {
            specs = { ..specs, sign: ' ', }
            j = j + 1
          }
          '#' => {
            specs = { ..specs, alt: true, }
            j = j + 1
          }
          ',' => {
            specs = { ..specs, thousands: ',', }
            j = j + 1
          }
          '\'' => {
            specs = { ..specs, thousands: '\'', }
            j = j + 1
          }
          '_' => {
            specs = { ..specs, thousands: '_', }
            j = j + 1
          }
          _ => parsing = false
        }
      }
      if j < n && chars[j].is_ascii_digit() {
        let (width, next) = fmt_parse_nonneg_int(chars, j, n)
        specs = { ..specs, width, }
        j = next
      } else if j < n && chars[j] == '*' {
        j = j + 1
        let width_arg = fmt_take_arg(args, cursor, -1)
        let width = fmt_arg_as_int(width_arg, "width")
        if width < 0 {
          specs = { ..specs, align: FmtAlignLeft, width: -width, }
        } else {
          specs = { ..specs, width, }
        }
      }
    }
    let mut empty_precision = false
    if j < n && chars[j] == '.' {
      j = j + 1
      let c = if j < n { chars[j] } else { fmt_nul }
      if c.is_ascii_digit() {
        let (precision, next) = fmt_parse_nonneg_int(chars, j, n)
        specs = { ..specs, precision, }
        j = next
      } else if c == '*' {
        j = j + 1
        let raw = fmt_arg_as_int(fmt_take_arg(args, cursor, -1), "precision")
        specs = { ..specs, precision: if raw < 0 { 0 } else { raw }, }
      } else {
        specs = { ..specs, precision: 0, }
        empty_precision = true
      }
    }
    let manual = if arg_index == 0 {
      raise EngineError::InvalidInput(message="argument index out of range")
    } else if arg_index < 0 {
      -1
    } else {
      arg_index - 1
    }
    let value = fmt_take_arg(args, cursor, manual)
    if specs.alt && value.is_zero_int() {
      specs = { ..specs, alt: false, }
    }
    if specs.fill == '0' {
      if value.is_arithmetic() {
        specs = { ..specs, align: FmtAlignNumeric, }
      } else {
        specs = { ..specs, fill: ' ', }
      }
    }
    let mut len_mod = ""
    if j < n {
      match chars[j] {
        'h' => {
          j = j + 1
          if j < n && chars[j] == 'h' {
            j = j + 1
            len_mod = "hh"
          } else {
            len_mod = "h"
          }
        }
        'l' => {
          j = j + 1
          if j < n && chars[j] == 'l' {
            j = j + 1
            len_mod = "ll"
          } else {
            len_mod = "l"
          }
        }
        'j' => {
          j = j + 1
          len_mod = "j"
        }
        'z' => {
          j = j + 1
          len_mod = "z"
        }
        't' => {
          j = j + 1
          len_mod = "t"
        }
        'L' => {
          j = j + 1
          len_mod = "L"
        }
        _ => ()
      }
    }
    if j >= n {
      raise EngineError::InvalidInput(message="invalid format string")
    }
    specs = { ..specs, type_char: chars[j], }
    j = j + 1
    // DuckDB's extension: an empty precision on `%d` means "group with dots", and because the
    // separator changes the decimal point too, `%.d` on an integer groups with '.'.
    if empty_precision &&
      (
        specs.type_char == 'd' ||
        specs.type_char == 'i' ||
        specs.type_char == 'u'
      ) {
      specs = { ..specs, thousands: '.', }
    }
    out = out + fmt_printf_value(specs, value, len_mod)
    i = j
  }
  out
}
