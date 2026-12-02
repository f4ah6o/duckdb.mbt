///|
/// DuckDB's regular-expression scalar functions and operators, on top of the compact RE2-
/// compatible engine in regex_engine.mbt.
///
/// Semantics were pinned against DuckDB 2.0.1: its own regexp.cpp, regexp_util.cpp,
/// regexp_extract_all.cpp and string_split.cpp, and the pinned oracle. In particular:
/// - options `c i l m n p s g k` with whitespace ignored and an unknown character rejected;
/// - `regexp_extract` group index is constant and must be 0..9 (a NULL group answers empty, or
///   the input under `k`); a group index past the pattern's captures is NOT an error and
///   answers empty (or the input under `k`);
/// - `regexp_extract_all` throws only when a MATCH exists and the requested group exceeds the
///   pattern's capture count; no match answers the empty list;
/// - a replacement is a RE2 rewrite string: `\\1`..`\\9` and `\\0` are submatch references and
///   `$` is literal, unlike PCRE;
/// - `regexp_replace`'s global loop is RE2's GlobalReplace, including its rule that an empty
///   match at the end of the previous match copies one rune instead of inserting a replacement;
/// - `string_split_regex` is DuckDB's exact split loop, whose special case advances one UTF-8
///   code point on a zero-length match at the split position.

///|
fn re_varchar_like(t : LogicalType) -> Bool {
  match t {
    Varchar | Null | Unknown => true
    _ => false
  }
}

///|
/// Parse DuckDB's regex option string into (case-insensitive, literal, dot-matches-newline,
/// global-replace, keep-input-on-no-match).
///
/// `g` and `k` are accepted only by the function that owns them; the others are shared by
/// every regex function. Whitespace is ignored exactly as in 2.0.1.
fn re_parse_options(
  text : String,
  allow_global : Bool,
  allow_keep : Bool,
) -> (Bool, Bool, Bool, Bool, Bool) raise EngineError {
  let mut case_insensitive = false
  let mut literal = false
  let mut dot_nl = false
  let mut global = false
  let mut keep = false
  for c in text.to_array() {
    match c {
      'c' => case_insensitive = false
      'i' => case_insensitive = true
      'l' => literal = true
      'm' | 'n' | 'p' => dot_nl = false
      's' => dot_nl = true
      'g' =>
        if allow_global {
          global = true
        } else {
          raise EngineError::InvalidInput(
            message="Option 'g' (global replace) is only valid for regexp_replace",
          )
        }
      'k' =>
        if allow_keep {
          keep = true
        } else {
          raise EngineError::InvalidInput(
            message="Option 'k' (keep input on no match) is only valid for regexp_extract",
          )
        }
      ' ' | '\t' | '\n' => ()
      _ =>
        raise EngineError::InvalidInput(
          message="Unrecognized Regex option " + c.to_string(),
        )
    }
  }
  (case_insensitive, literal, dot_nl, global, keep)
}

///|
fn re_options_text(value : Scalar) -> String raise EngineError {
  match value {
    String(s) => s
    Null =>
      raise EngineError::InvalidInput(
        message="Regex options field must not be NULL",
      )
    _ =>
      raise EngineError::Internal(
        message="a regex options argument reached evaluation without a VARCHAR value",
      )
  }
}

///|
/// Validate a constant options argument at bind time, as DuckDB's ParseRegexOptions does.
fn re_validate_options_literal(
  value : Scalar?,
  allow_global : Bool,
  allow_keep : Bool,
  name : String,
) -> Unit raise EngineError {
  match value {
    // DuckDB reads the options with GetConstant at bind time, so a per-row options column is a
    // binder error rather than a value silently compiled once per row.
    None =>
      raise EngineError::Binder(message=name + " options must be a constant")
    Some(v) => {
      let text = match v {
        String(s) => s
        Null =>
          raise EngineError::InvalidInput(
            message="Regex options field must not be NULL",
          )
        _ =>
          raise EngineError::Binder(message=name + " options must be a string")
      }
      ignore(re_parse_options(text, allow_global, allow_keep))
    }
  }
}

///|
/// A replacement string broken into literal chunks and submatch references.
priv enum ReRewritePart {
  ReRwLiteral(String)
  ReRwGroup(Int32)
}

///|
/// Parse a RE2 rewrite string (`regexp_replace`'s replacement).
///
/// RE2 recognises `\\0`..`\\9` as submatch references and `\\\\` as a literal backslash; `$` has
/// no special meaning. A reference past the pattern's groups is rejected before any row is
/// evaluated, exactly as RE2's CheckRewriteString does.
fn re_parse_rewrite(
  text : String,
  ngroups : Int32,
) -> Array[ReRewritePart] raise EngineError {
  let chars = text.to_array()
  let parts : Array[ReRewritePart] = []
  let mut literal = StringBuilder()
  let mut max_group = 0
  let mut i = 0
  while i < chars.length() {
    let c = chars[i]
    if c == '\\' {
      if i + 1 >= chars.length() {
        raise EngineError::InvalidInput(
          message="Invalid replacement string for regexp_replace: Rewrite schema error: '\\' not allowed at end.",
        )
      }
      let next = chars[i + 1]
      if next == '\\' {
        literal.write_char('\\')
        i = i + 2
      } else {
        let code = next.to_int().to_int()
        if code < 48 || code > 57 {
          raise EngineError::InvalidInput(
            message="Invalid replacement string for regexp_replace: Rewrite schema error: '\\' must be followed by a digit or '\\'.",
          )
        }
        let chunk = literal.to_string()
        if chunk.length() > 0 {
          parts.push(ReRwLiteral(chunk))
        }
        literal = StringBuilder()
        let group = code - 48
        if group > max_group {
          max_group = group
        }
        parts.push(ReRwGroup(group))
        i = i + 2
      }
    } else {
      literal.write_char(c)
      i = i + 1
    }
  }
  let chunk = literal.to_string()
  if chunk.length() > 0 {
    parts.push(ReRwLiteral(chunk))
  }
  if max_group > ngroups {
    raise EngineError::InvalidInput(
      message="Invalid replacement string for regexp_replace: Rewrite schema request " +
        max_group.to_string() +
        " matches, but the regexp only has " +
        ngroups.to_string() +
        " parenthesized subexpressions.",
    )
  }
  parts
}

///|
fn re_append_rewrite(
  out : Array[Int32],
  bytes : Array[Int32],
  parts : Array[ReRewritePart],
  caps : Array[Int32],
) -> Unit {
  for part in parts {
    match part {
      ReRwLiteral(text) =>
        for b in re_utf8_bytes(text) {
          out.push(b)
        }
      ReRwGroup(index) => {
        let start = caps[index * 2]
        let stop = caps[index * 2 + 1]
        if start >= 0 && stop >= start {
          for i = start; i < stop; i = i + 1 {
            out.push(bytes[i])
          }
        }
      }
    }
  }
}

///|
/// Apply `regexp_replace`'s replacement policy to a byte text.
fn re_replace_bytes(
  prog : ReProgram,
  bytes : Array[Int32],
  parts : Array[ReRewritePart],
  global : Bool,
) -> Array[Int32] raise EngineError {
  let n = bytes.length()
  let out : Array[Int32] = []
  if !global {
    match re_search(prog, bytes, 0) {
      None => return bytes.copy()
      Some((start, stop, caps)) => {
        for i = 0; i < start; i = i + 1 {
          out.push(bytes[i])
        }
        re_append_rewrite(out, bytes, parts, caps)
        for i = stop; i < n; i = i + 1 {
          out.push(bytes[i])
        }
        return out
      }
    }
  }
  let mut p = 0
  let mut last_end = -1
  let mut count = 0
  while p <= n {
    match re_search(prog, bytes, p) {
      None => break
      Some((start, stop, caps)) => {
        if p < start {
          for i = p; i < start; i = i + 1 {
            out.push(bytes[i])
          }
        }
        if start == last_end && start == stop {
          let step = re_advance_one_utf8(bytes, p)
          let limit = if p + step > n { n } else { p + step }
          for i = p; i < limit; i = i + 1 {
            out.push(bytes[i])
          }
          p = p + step
          continue
        }
        re_append_rewrite(out, bytes, parts, caps)
        p = stop
        last_end = stop
        count = count + 1
      }
    }
  }
  if count == 0 {
    return bytes.copy()
  }
  if p < n {
    for i = p; i < n; i = i + 1 {
      out.push(bytes[i])
    }
  }
  out
}

///|
/// `regexp_matches(string, pattern [, options])` (partial) and
/// `regexp_full_match(string, pattern [, options])` (full).
fn re_matches_apply(
  full : Bool,
  args : Array[Scalar],
) -> Scalar raise EngineError {
  let text = match args[0] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_matches reached evaluation without a VARCHAR input",
      )
  }
  let pattern = match args[1] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_matches reached evaluation without a VARCHAR pattern",
      )
  }
  let mut case_insensitive = false
  let mut literal = false
  let mut dot_nl = false
  if args.length() > 2 {
    let options = re_options_text(args[2])
    let (ci, lit, dot, _, _) = re_parse_options(options, false, false)
    case_insensitive = ci
    literal = lit
    dot_nl = dot
  }
  let bytes = re_utf8_bytes(text)
  let prog = re_compile(pattern, case_insensitive, literal, dot_nl)
  re_check_input(prog, bytes)
  let matched = if full {
    match re_full_match(prog, bytes) {
      Some(_) => true
      None => false
    }
  } else {
    re_partial_match(prog, bytes)
  }
  Scalar::Bool(matched)
}

///|
/// `regexp_replace(string, pattern, replacement [, options])`.
fn re_replace_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  let text = match args[0] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_replace reached evaluation without a VARCHAR input",
      )
  }
  let pattern = match args[1] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_replace reached evaluation without a VARCHAR pattern",
      )
  }
  let replacement = match args[2] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_replace reached evaluation without a VARCHAR replacement",
      )
  }
  let mut case_insensitive = false
  let mut literal = false
  let mut dot_nl = false
  let mut global = false
  if args.length() > 3 {
    let options = re_options_text(args[3])
    let (ci, lit, dot, glob, _) = re_parse_options(options, true, false)
    case_insensitive = ci
    literal = lit
    dot_nl = dot
    global = glob
  }
  let bytes = re_utf8_bytes(text)
  let prog = re_compile(pattern, case_insensitive, literal, dot_nl)
  re_check_input(prog, bytes)
  let parts = re_parse_rewrite(replacement, prog.ngroups)
  let out = re_replace_bytes(prog, bytes, parts, global)
  re_verify_utf8(out, 0, out.length())
  Scalar::String(re_bytes_to_string(out, 0, out.length()))
}

///|
/// Read the group index and options of a `regexp_extract` call. The binder has already
/// validated constness and the 0..9 range, so this only maps the values.
fn re_extract_group_options(
  args : Array[Scalar],
) -> (Int32, Bool, Bool, Bool, Bool) raise EngineError {
  let mut group = 0
  let mut case_insensitive = false
  let mut literal = false
  let mut dot_nl = false
  let mut keep = false
  if args.length() >= 3 {
    match args[2] {
      Int(value) => group = value.to_int()
      Null => group = -1
      String(options) => {
        let (ci, lit, dot, _, kept) = re_parse_options(options, false, true)
        case_insensitive = ci
        literal = lit
        dot_nl = dot
        keep = kept
      }
      _ =>
        raise EngineError::Internal(
          message="regexp_extract group argument has an unexpected type",
        )
    }
  }
  if args.length() >= 4 {
    let options = re_options_text(args[3])
    let (ci, lit, dot, _, kept) = re_parse_options(options, false, true)
    case_insensitive = ci
    literal = lit
    dot_nl = dot
    keep = kept
  }
  (group, case_insensitive, literal, dot_nl, keep)
}

///|
/// `regexp_extract(string, pattern [, group] [, options])` and its group-name-list STRUCT
/// variant.
fn re_extract_apply(
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  let text = match args[0] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_extract reached evaluation without a VARCHAR input",
      )
  }
  let pattern = match args[1] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_extract reached evaluation without a VARCHAR pattern",
      )
  }
  let is_struct = args.length() >= 3 &&
    (match args[2] {
      List(_) => true
      _ => false
    })
  if is_struct {
    let fields = match result_type {
      Struct(fields) => fields
      _ =>
        raise EngineError::Internal(
          message="regexp_extract group-name variant has a non-STRUCT result type",
        )
    }
    let mut case_insensitive = false
    let mut literal = false
    let mut dot_nl = false
    if args.length() >= 4 {
      let options = re_options_text(args[3])
      let (ci, lit, dot, _, _) = re_parse_options(options, false, false)
      case_insensitive = ci
      literal = lit
      dot_nl = dot
    }
    let bytes = re_utf8_bytes(text)
    let prog = re_compile(pattern, case_insensitive, literal, dot_nl)
    re_check_input(prog, bytes)
    let (caps, matched) = match re_search(prog, bytes, 0) {
      Some((_, _, captures)) => (captures, true)
      None => (Array::make(2 * (prog.ngroups + 1), -1), false)
    }
    let values : Array[(String, Scalar)] = []
    let mut index = 0
    while index < fields.length() {
      let field = fields[index]
      let group = index + 1
      let value = if matched && group <= prog.ngroups {
        let start = caps[group * 2]
        let stop = caps[group * 2 + 1]
        if start >= 0 && stop >= start {
          Scalar::String(re_bytes_to_string(bytes, start, stop - start))
        } else {
          Scalar::String("")
        }
      } else {
        Scalar::String("")
      }
      values.push((field.name, value))
      index = index + 1
    }
    return Scalar::Struct(values)
  }
  let (group, case_insensitive, literal, dot_nl, keep) = re_extract_group_options(
    args,
  )
  let bytes = re_utf8_bytes(text)
  let prog = re_compile(pattern, case_insensitive, literal, dot_nl)
  re_check_input(prog, bytes)
  if group < 0 || group > prog.ngroups {
    return if keep { Scalar::String(text) } else { Scalar::String("") }
  }
  match re_search(prog, bytes, 0) {
    None => if keep { Scalar::String(text) } else { Scalar::String("") }
    Some((_, _, caps)) => {
      let start = caps[group * 2]
      let stop = caps[group * 2 + 1]
      if start < 0 || stop < start {
        Scalar::String("")
      } else {
        Scalar::String(re_bytes_to_string(bytes, start, stop - start))
      }
    }
  }
}

///|
/// `regexp_extract_all(string, pattern [, group] [, options])` and its group-name-list
/// variant, which returns a LIST of STRUCTs.
fn re_extract_all_apply(
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  let text = match args[0] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_extract_all reached evaluation without a VARCHAR input",
      )
  }
  let pattern = match args[1] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="regexp_extract_all reached evaluation without a VARCHAR pattern",
      )
  }
  let is_struct = args.length() >= 3 &&
    (match args[2] {
      List(_) => true
      _ => false
    })
  let mut case_insensitive = false
  let mut literal = false
  let mut dot_nl = false
  let mut group = 0
  if is_struct {
    if args.length() >= 4 {
      let options = re_options_text(args[3])
      let (ci, lit, dot, _, _) = re_parse_options(options, false, false)
      case_insensitive = ci
      literal = lit
      dot_nl = dot
    }
  } else {
    if args.length() >= 3 {
      match args[2] {
        Int(value) => group = value.to_int()
        Null => return Scalar::Null
        _ =>
          raise EngineError::Internal(
            message="regexp_extract_all group has an unexpected type",
          )
      }
    }
    if args.length() >= 4 {
      let options = re_options_text(args[3])
      let (ci, lit, dot, _, _) = re_parse_options(options, false, false)
      case_insensitive = ci
      literal = lit
      dot_nl = dot
    }
  }
  let bytes = re_utf8_bytes(text)
  let n = bytes.length()
  let prog = re_compile(pattern, case_insensitive, literal, dot_nl)
  re_check_input(prog, bytes)
  if !is_struct && group < 0 {
    return Scalar::List([])
  }
  let fields = match result_type {
    List(Struct(fields)) => fields
    _ => []
  }
  let mut startpos = 0
  let out : Array[Scalar] = []
  let mut iteration = 0
  while startpos <= n {
    match re_search(prog, bytes, startpos) {
      None => break
      Some((start, stop, caps)) => {
        if iteration == 0 && !is_struct && group > prog.ngroups {
          raise EngineError::InvalidInput(
            message="Pattern has " +
              prog.ngroups.to_string() +
              " groups. Cannot access group " +
              group.to_string(),
          )
        }
        if is_struct {
          let values : Array[(String, Scalar)] = []
          let mut index = 0
          while index < fields.length() {
            let field = fields[index]
            let capture = index + 1
            let value = if capture <= prog.ngroups {
              let cap_start = caps[capture * 2]
              let cap_stop = caps[capture * 2 + 1]
              if cap_start < 0 || cap_stop < cap_start {
                Scalar::Null
              } else {
                Scalar::String(
                  re_bytes_to_string(bytes, cap_start, cap_stop - cap_start),
                )
              }
            } else {
              Scalar::Null
            }
            values.push((field.name, value))
            index = index + 1
          }
          out.push(Scalar::Struct(values))
        } else if group <= prog.ngroups {
          let cap_start = caps[group * 2]
          let cap_stop = caps[group * 2 + 1]
          if cap_start < 0 || cap_stop < cap_start {
            out.push(Scalar::Null)
          } else {
            out.push(
              Scalar::String(
                re_bytes_to_string(bytes, cap_start, cap_stop - cap_start),
              ),
            )
          }
        }
        iteration = iteration + 1
        startpos = stop
        if start == stop {
          startpos = startpos + re_advance_one_utf8(bytes, startpos)
        }
        if startpos > n {
          break
        }
      }
    }
  }
  Scalar::List(out)
}

///|
/// `string_split_regex(string, pattern [, options])` and its `regexp_split_to_array` alias.
fn re_split_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  let text = match args[0] {
    String(s) => s
    Null => return Scalar::Null
    _ =>
      raise EngineError::Internal(
        message="string_split_regex reached evaluation without a VARCHAR input",
      )
  }
  let pattern = match args[1] {
    String(s) => s
    Null => return Scalar::List([Scalar::String(text)])
    _ =>
      raise EngineError::Internal(
        message="string_split_regex reached evaluation without a VARCHAR pattern",
      )
  }
  let mut case_insensitive = false
  let mut literal = false
  let mut dot_nl = false
  if args.length() > 2 {
    let options = re_options_text(args[2])
    let (ci, lit, dot, _, _) = re_parse_options(options, false, false)
    case_insensitive = ci
    literal = lit
    dot_nl = dot
  }
  let bytes = re_utf8_bytes(text)
  let n = bytes.length()
  if n == 0 && pattern.length() == 0 {
    return Scalar::List([])
  }
  let prog = re_compile(pattern, case_insensitive, literal, dot_nl)
  re_check_input(prog, bytes)
  let out : Array[Scalar] = []
  let mut start = 0
  while start < n {
    match re_search(prog, bytes, start) {
      None => break
      Some((pos, stop, _)) => {
        let match_size = stop - pos
        let mut split_pos = pos
        if match_size == 0 && pos == start {
          split_pos = split_pos + 1
          while split_pos < n && (bytes[split_pos] & 0xC0) == 0x80 {
            split_pos = split_pos + 1
          }
          if split_pos == n {
            break
          }
        }
        out.push(
          Scalar::String(re_bytes_to_string(bytes, start, split_pos - start)),
        )
        start = split_pos + match_size
      }
    }
  }
  out.push(Scalar::String(re_bytes_to_string(bytes, start, n - start)))
  Scalar::List(out)
}

///|
/// The desugared `~`/`~*`/`!~`/`!~*` ANY/ALL form. The parser encodes the four flags that
/// cannot be seen from the two value arguments: case-insensitivity, full-match mode, ALL vs
/// ANY, and negated match.
fn re_quantifier_apply(args : Array[Scalar]) -> Scalar raise EngineError {
  let value = args[0]
  let case_insensitive = match args[2] {
    Bool(b) => b
    _ => false
  }
  let full = match args[3] {
    Bool(b) => b
    _ => false
  }
  let all = match args[4] {
    Bool(b) => b
    _ => false
  }
  let negated = match args[5] {
    Bool(b) => b
    _ => false
  }
  match args[1] {
    Null => Scalar::Bool(all)
    List(patterns) => {
      let mut unknown = false
      for entry in patterns {
        let outcome : Bool? = match entry {
          Null => None
          String(pattern) =>
            match value {
              Null => None
              String(text) => {
                let bytes = re_utf8_bytes(text)
                let prog = re_compile(pattern, case_insensitive, false, false)
                re_check_input(prog, bytes)
                let matched = if full {
                  match re_full_match(prog, bytes) {
                    Some(_) => true
                    None => false
                  }
                } else {
                  re_partial_match(prog, bytes)
                }
                Some(if negated { !matched } else { matched })
              }
              _ =>
                raise EngineError::Internal(
                  message="a regex quantifier value is not a VARCHAR",
                )
            }
          _ =>
            raise EngineError::Internal(
              message="a regex quantifier list element is not a VARCHAR",
            )
        }
        match outcome {
          Some(true) => if !all { return Scalar::Bool(true) }
          Some(false) => if all { return Scalar::Bool(false) }
          None => unknown = true
        }
      }
      if unknown {
        Scalar::Null
      } else {
        Scalar::Bool(all)
      }
    }
    _ =>
      raise EngineError::Internal(
        message="a regex quantifier list is not a LIST",
      )
  }
}

///|
/// Resolve the result type of a regex call, refusing by name where DuckDB would bind a
/// different signature. Options and group arguments that must be constants are validated here,
/// which is where DuckDB's own binder reads them.
fn re_scalar_result_type(
  name : String,
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let arity = args.length()
  let types = args.map(fn(arg) { arg.type_ })
  match name {
    "regexp_matches" | "regexp_full_match" => {
      if arity != 2 && arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'",
        )
      }
      if !re_varchar_like(types[0]) || !re_varchar_like(types[1]) {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "': the string and pattern must be VARCHAR",
        )
      }
      if arity == 3 {
        if !re_varchar_like(types[2]) {
          raise EngineError::Binder(message=name + " options must be a VARCHAR")
        }
        re_validate_options_literal(args[2].literal, false, false, name)
      }
      Boolean
    }
    "regexp_replace" => {
      if arity != 3 && arity != 4 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'",
        )
      }
      let mut i = 0
      while i < 3 {
        if !re_varchar_like(types[i]) {
          raise EngineError::Binder(
            message=name + " requires VARCHAR arguments",
          )
        }
        i = i + 1
      }
      if arity == 4 {
        if !re_varchar_like(types[3]) {
          raise EngineError::Binder(message=name + " options must be a VARCHAR")
        }
        re_validate_options_literal(args[3].literal, true, false, name)
      }
      Varchar
    }
    "regexp_extract" => re_extract_result_type(args)
    "regexp_extract_all" => re_extract_all_result_type(args)
    "regex quantifier operator" => {
      if arity != 6 {
        raise EngineError::Internal(
          message="a regex quantifier call reached binding with the wrong arity",
        )
      }
      if !re_varchar_like(types[0]) {
        raise EngineError::Binder(
          message="a regex quantifier requires a VARCHAR left operand",
        )
      }
      match types[1] {
        List(inner) =>
          if !re_varchar_like(inner) {
            raise EngineError::Binder(
              message="a regex quantifier requires a LIST of VARCHAR patterns",
            )
          }
        _ =>
          raise EngineError::Binder(
            message="a regex quantifier requires a LIST of VARCHAR patterns",
          )
      }
      let mut i = 2
      while i < 6 {
        if types[i] != Boolean && types[i] != Null && types[i] != Unknown {
          raise EngineError::Internal(
            message="a regex quantifier flag is not BOOLEAN",
          )
        }
        i = i + 1
      }
      Boolean
    }
    "string_split_regex" | "regexp_split_to_array" => {
      if arity != 2 && arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types '" +
            name +
            "'",
        )
      }
      if !re_varchar_like(types[0]) || !re_varchar_like(types[1]) {
        raise EngineError::Binder(message=name + " requires VARCHAR arguments")
      }
      if arity == 3 {
        if !re_varchar_like(types[2]) {
          raise EngineError::Binder(message=name + " options must be a VARCHAR")
        }
        re_validate_options_literal(args[2].literal, false, false, name)
      }
      List(Varchar)
    }
    _ =>
      raise EngineError::Internal(
        message="re_scalar_result_type called for a non-regex function",
      )
  }
}

///|
fn re_extract_result_type(
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let arity = args.length()
  if arity < 2 || arity > 4 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'regexp_extract'",
    )
  }
  if !re_varchar_like(args[0].type_) || !re_varchar_like(args[1].type_) {
    raise EngineError::Binder(
      message="regexp_extract requires a VARCHAR string and pattern",
    )
  }
  if arity == 2 {
    return Varchar
  }
  match args[2].type_ {
    List(inner) => {
      if !re_varchar_like(inner) {
        raise EngineError::Binder(
          message="regexp_extract group names must be a LIST of VARCHAR",
        )
      }
      if arity == 4 {
        if !re_varchar_like(args[3].type_) {
          raise EngineError::Binder(
            message="regexp_extract options must be a VARCHAR",
          )
        }
        re_validate_options_literal(
          args[3].literal,
          false,
          true,
          "regexp_extract",
        )
      }
      Struct(re_group_name_fields(args))
    }
    Varchar => {
      if arity != 3 {
        raise EngineError::Binder(
          message="No function matches the given name and argument types 'regexp_extract'",
        )
      }
      re_validate_options_literal(
        args[2].literal,
        false,
        true,
        "regexp_extract",
      )
      Varchar
    }
    Null | Unknown | TinyInt | SmallInt | Integer => {
      match args[2].literal {
        Some(Int(value)) =>
          if value < 0L || value > 9L {
            raise EngineError::InvalidInput(
              message="Group index must be between 0 and 9!",
            )
          }
        Some(Null) => ()
        Some(_) =>
          raise EngineError::Binder(
            message="regexp_extract group must be an INTEGER",
          )
        None =>
          raise EngineError::Binder(
            message="regexp_extract group must be a constant",
          )
      }
      if arity == 4 {
        if !re_varchar_like(args[3].type_) {
          raise EngineError::Binder(
            message="regexp_extract options must be a VARCHAR",
          )
        }
        re_validate_options_literal(
          args[3].literal,
          false,
          true,
          "regexp_extract",
        )
      }
      Varchar
    }
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types 'regexp_extract'",
      )
  }
}

///|
fn re_extract_all_result_type(
  args : Array[ScalarCallArg],
) -> LogicalType raise EngineError {
  let arity = args.length()
  if arity < 2 || arity > 4 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'regexp_extract_all'",
    )
  }
  if !re_varchar_like(args[0].type_) || !re_varchar_like(args[1].type_) {
    raise EngineError::Binder(
      message="regexp_extract_all requires a VARCHAR string and pattern",
    )
  }
  if arity == 2 {
    return List(Varchar)
  }
  match args[2].type_ {
    List(inner) => {
      if !re_varchar_like(inner) {
        raise EngineError::Binder(
          message="regexp_extract_all group names must be a LIST of VARCHAR",
        )
      }
      if arity == 4 {
        if !re_varchar_like(args[3].type_) {
          raise EngineError::Binder(
            message="regexp_extract_all options must be a VARCHAR",
          )
        }
        re_validate_options_literal(
          args[3].literal,
          false,
          false,
          "regexp_extract_all",
        )
      }
      List(Struct(re_group_name_fields(args)))
    }
    Null | Unknown | TinyInt | SmallInt | Integer => {
      if arity == 4 {
        if !re_varchar_like(args[3].type_) {
          raise EngineError::Binder(
            message="regexp_extract_all options must be a VARCHAR",
          )
        }
        re_validate_options_literal(
          args[3].literal,
          false,
          false,
          "regexp_extract_all",
        )
      }
      List(Varchar)
    }
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types 'regexp_extract_all'",
      )
  }
}

///|
/// Build the STRUCT field list of the group-name-list variant. DuckDB requires a constant
/// pattern and a constant, non-empty, duplicate-free name list, and at most as many names as
/// the pattern has capturing groups.
fn re_group_name_fields(
  args : Array[ScalarCallArg],
) -> Array[StructField] raise EngineError {
  let pattern = match args[1].literal {
    Some(String(text)) => text
    _ =>
      raise EngineError::Binder(
        message="regexp_extract with LIST of group names requires a constant pattern",
      )
  }
  let names = match args[2].literal {
    Some(List(values)) => values
    _ =>
      raise EngineError::Binder(
        message="regexp_extract group name list must be a constant LIST",
      )
  }
  if names.length() == 0 {
    raise EngineError::Binder(message="Group name list must be non-empty")
  }
  let mut case_insensitive = false
  let mut literal = false
  let mut dot_nl = false
  if args.length() >= 4 {
    let options = match args[3].literal {
      Some(String(text)) => text
      _ =>
        raise EngineError::Binder(
          message="regexp_extract options must be a constant",
        )
    }
    let (ci, lit, dot, _, _) = re_parse_options(options, false, true)
    case_insensitive = ci
    literal = lit
    dot_nl = dot
  }
  let prog = re_compile(pattern, case_insensitive, literal, dot_nl)
  if names.length() > prog.ngroups {
    raise EngineError::Binder(
      message="Not enough capturing groups (" +
        prog.ngroups.to_string() +
        ") for provided names (" +
        names.length().to_string() +
        ")",
    )
  }
  let fields : Array[StructField] = []
  let seen : Map[String, Unit] = Map([])
  for entry in names {
    let name = match entry {
      String(text) => text
      Null =>
        raise EngineError::Binder(message="NULL group name in regexp_extract")
      _ =>
        raise EngineError::Binder(
          message="regexp_extract group names must be VARCHAR",
        )
    }
    if name.length() == 0 {
      raise EngineError::Binder(message="Empty group name in regexp_extract")
    }
    if seen.contains(name) {
      raise EngineError::Binder(
        message="Duplicate group name '" + name + "' in regexp_extract",
      )
    }
    seen.set(name, ())
    fields.push({ name, type_: Varchar, })
  }
  fields
}

///|
/// Apply a regex call after the binder has fixed its result type.
fn re_scalar_apply(
  name : String,
  args : Array[Scalar],
  result_type : LogicalType,
) -> Scalar raise EngineError {
  match name {
    "regexp_matches" => re_matches_apply(false, args)
    "regexp_full_match" => re_matches_apply(true, args)
    "regexp_replace" => re_replace_apply(args)
    "regexp_extract" => re_extract_apply(args, result_type)
    "regexp_extract_all" => re_extract_all_apply(args, result_type)
    "string_split_regex" | "regexp_split_to_array" => re_split_apply(args)
    "regex quantifier operator" => re_quantifier_apply(args)
    _ =>
      raise EngineError::Internal(
        message="re_scalar_apply called for a non-regex function",
      )
  }
}

///|
/// Match a column name for a star-expression regex filter.
fn re_star_match(
  name : String,
  pattern : String,
  case_insensitive : Bool,
  full : Bool,
) -> Bool raise EngineError {
  let bytes = re_utf8_bytes(name)
  let prog = re_compile(pattern, case_insensitive, false, false)
  re_check_input(prog, bytes)
  if full {
    match re_full_match(prog, bytes) {
      Some(_) => true
      None => false
    }
  } else {
    re_partial_match(prog, bytes)
  }
}

///|
/// The capture texts of a FULL `SIMILAR TO` match of `name` against `pattern`.
///
/// Index 0 is the whole match and 1.. are the parenthesised groups. An unmatched group is the
/// empty string, which is how DuckDB renders a `\N` the pattern does not have: measured on
/// 2.0.1, `* SIMILAR TO 'col\d' AS 'c\1'` names the column `c` (no group 1 in the
/// pattern, so the substitution is empty). A name that does not match at all answers None; the
/// caller only asks for columns the same filter already selected.
pub fn re_star_alias_captures(
  name : String,
  pattern : String,
) -> Array[String]? raise EngineError {
  let bytes = re_utf8_bytes(name)
  let prog = re_compile(pattern, false, false, false)
  re_check_input(prog, bytes)
  match re_full_match(prog, bytes) {
    None => None
    Some((_, _, caps)) => {
      let out : Array[String] = []
      let mut group = 0
      while group <= prog.ngroups {
        let start = caps[group * 2]
        let stop = caps[group * 2 + 1]
        if start >= 0 && stop >= start {
          out.push(re_bytes_to_string(bytes, start, stop - start))
        } else {
          out.push("")
        }
        group = group + 1
      }
      Some(out)
    }
  }
}
