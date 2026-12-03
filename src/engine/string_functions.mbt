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
fn concat_ws_value(
  separator : Scalar,
  args : Array[Scalar],
) -> Scalar raise EngineError {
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

///|
/// Strip every character of `characters` from the given ends of `text`.
///
/// DuckDB's one-argument TRIM/LTRIM/RTRIM strips SPACES only, not general whitespace: checked
/// on the 2.0.1 oracle, TRIM(chr(9) || ' x ' || chr(9)) keeps both tabs. The two-argument form
/// trims a SET of characters, not a substring: TRIM('xyx','xy') is the empty string.
fn trim_ends(
  text : String,
  characters : String,
  left : Bool,
  right : Bool,
) -> String {
  let s = text.to_array()
  let trim_set : Map[Char, Unit] = Map([])
  for c in characters.to_array() {
    trim_set.set(c, ())
  }
  let n = s.length()
  let mut start = 0
  let mut end = n
  if left {
    while start < end && trim_set.contains(s[start]) {
      start = start + 1
    }
  }
  if right {
    while end > start && trim_set.contains(s[end - 1]) {
      end = end - 1
    }
  }
  let sb = StringBuilder()
  for i = start; i < end; i = i + 1 {
    sb.write_char(s[i])
  }
  sb.to_string()
}

///|
/// TRIM/LTRIM/RTRIM over already-evaluated arguments. NULL on either side answers NULL.
fn trim_value(args : Array[Scalar], left : Bool, right : Bool) -> Scalar {
  match args[0] {
    String(text) => {
      let characters = if args.length() == 1 {
        " "
      } else {
        match args[1] {
          String(chars) => chars
          _ => return Scalar::Null
        }
      }
      Scalar::String(trim_ends(text, characters, left, right))
    }
    _ => Scalar::Null
  }
}

///|
/// The largest padded string this engine will materialise, in code points.
///
/// DuckDB's own limit is 1 GiB of UTF-8 bytes; a padded result above that is an Out of Range
/// error there, and the corpus asserts that for 1100000000 and 1073741824. This bound is
/// deliberately smaller and the refusal says so: materialising a billion code points is not
/// something this engine can do without exhausting memory, and a REFUSAL is honest where an
/// allocation failure or a truncated answer would not be.
let max_padded_string_length : Int64 = 100000000L

///|
/// LPAD/RPAD(string, count, fill): pad to `count` code points, or truncate to them.
///
/// DuckDB 2.0.1 semantics, oracle-checked:
/// - count < 1 answers the empty string; count <= the string's length truncates to the FIRST
///   count code points (padding is ignored, even an empty fill);
/// - otherwise the fill is repeated and its PREFIX is used, so LPAD('Base',7,'-|') is
///   '-|-Base' and RPAD('Base',7,'-|') is 'Base-|-';
/// - a NULL string, count or fill answers NULL;
/// - an empty fill when padding is needed is an Invalid Input error, as in 2.0.1
///   ('Insufficient padding in LPAD').
fn pad_value(
  name : String,
  args : Array[Scalar],
  left : Bool,
) -> Scalar raise EngineError {
  let text = match args[0] {
    String(value) => value
    _ => return Scalar::Null
  }
  let count = match args[1] {
    Int(value) => value
    _ => return Scalar::Null
  }
  let fill = match args[2] {
    String(value) => value
    _ => return Scalar::Null
  }
  if count > max_padded_string_length {
    raise EngineError::InvalidInput(
      message=name +
        ": result length " +
        count.to_string() +
        " exceeds this engine's maximum materialised string size (" +
        max_padded_string_length.to_string() +
        " code points)",
    )
  }
  if count <= 0L {
    return Scalar::String("")
  }
  let chars = text.to_array()
  let length = chars.length().to_int64()
  if count <= length {
    let sb = StringBuilder()
    let kept = count.to_int()
    for i = 0; i < kept; i = i + 1 {
      sb.write_char(chars[i])
    }
    return Scalar::String(sb.to_string())
  }
  let fill_chars = fill.to_array()
  if fill_chars.length() == 0 {
    raise EngineError::InvalidInput(
      message="Insufficient padding in " + name.to_upper() + ".",
    )
  }
  let needed = (count - length).to_int()
  let padding = StringBuilder()
  for i = 0; i < needed; i = i + 1 {
    padding.write_char(fill_chars[i % fill_chars.length()])
  }
  let pad = padding.to_string()
  Scalar::String(if left { pad + text } else { text + pad })
}

///|
/// TRANSLATE(string, from, to): map each character of `from` to the same position in `to`.
///
/// DuckDB 2.0.1 semantics, oracle-checked:
/// - a character with no counterpart in `to` (because `to` is shorter) is DELETED;
/// - characters in `from` beyond the end of `to` are deleted, and characters in `to` beyond
///   the end of `from` are ignored;
/// - a duplicated `from` character uses its FIRST mapping (translate('abcde','aabcc','14235')
///   is '123de', so a->1 and c->3, not a->4 and c->5);
/// - everything is counted in Unicode code points;
/// - NULL in any position answers NULL.
fn translate_value(args : Array[Scalar]) -> Scalar {
  match (args[0], args[1], args[2]) {
    (String(text), String(from), String(to)) => {
      let from_chars = from.to_array()
      let to_chars = to.to_array()
      let mapping : Map[Char, Int32] = Map([])
      for i = 0; i < from_chars.length(); i = i + 1 {
        // First mapping wins; a later duplicate must not overwrite it.
        if !mapping.contains(from_chars[i]) {
          mapping.set(from_chars[i], i)
        }
      }
      let sb = StringBuilder()
      for c in text.to_array() {
        match mapping.get(c) {
          None => sb.write_char(c)
          Some(index) =>
            if index < to_chars.length() {
              sb.write_char(to_chars[index])
            }
        }
      }
      Scalar::String(sb.to_string())
    }
    (_, _, _) => Scalar::Null
  }
}

///|
/// JACCARD(s1, s2): |intersection| / |union| of the two strings' CHARACTER SETS.
///
/// DuckDB 2.0.1 (extension/core_functions/scalar/string/jaccard.cpp) builds a set of the
/// characters -- code points for non-ASCII, bytes for pure-ASCII strings, which is the same
/// set -- and answers a DOUBLE. It refuses an empty argument with Invalid Input
/// ('Jaccard Function: An argument too short!'), and NULL on either side answers NULL. The
/// oracle values are checked in the tests: jaccard('hello','hallo') = 0.6,
/// jaccard('ab','aabbcc') = 2/3, jaccard('日本','本') = 0.5.
fn jaccard_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match (args[0], args[1]) {
    (String(left), String(right)) => {
      let left_chars = left.to_array()
      let right_chars = right.to_array()
      if left_chars.length() == 0 || right_chars.length() == 0 {
        raise EngineError::InvalidInput(
          message="Jaccard Function: An argument too short!",
        )
      }
      let left_set : Map[Char, Unit] = Map([])
      let right_set : Map[Char, Unit] = Map([])
      for c in left_chars {
        left_set.set(c, ())
      }
      for c in right_chars {
        right_set.set(c, ())
      }
      let mut intersection = 0
      for entry in left_set {
        if right_set.contains(entry.0) {
          intersection = intersection + 1
        }
      }
      let union = left_set.length() + right_set.length() - intersection
      Scalar::Double(intersection.to_double() / union.to_double())
    }
    (_, _) => Scalar::Null
  }
}

///|
/// BAR(x, min, max[, width]) -- DuckDB's Unicode bar chart.
///
/// Algorithm taken from the pinned v2.0.1 source (extension/core_functions/scalar/string/
/// bar.cpp), not approximated:
/// - width defaults to 80 and must be finite, >= 1 and <= 1000;
/// - width is 0 when x/min/max is NaN or x <= min, max_width when x >= max, and
///   max_width * (x - min) / (max - min) otherwise (so a reversed range still answers);
/// - the bar is floor(width * 8) eighths, written as full blocks plus one partial block,
///   then padded with spaces to trunc(width);
/// - a non-finite computed width is an Invalid Input error.
/// NULL in any position answers NULL.
fn bar_value(args : Array[Scalar]) -> Scalar raise EngineError {
  let x = match numeric_to_double(args[0]) {
    Some(value) => value
    None => return Scalar::Null
  }
  let min = match numeric_to_double(args[1]) {
    Some(value) => value
    None => return Scalar::Null
  }
  let max = match numeric_to_double(args[2]) {
    Some(value) => value
    None => return Scalar::Null
  }
  let max_width = if args.length() == 4 {
    match numeric_to_double(args[3]) {
      Some(value) => value
      None => return Scalar::Null
    }
  } else {
    80.0
  }
  if !max_width.is_finite() {
    raise EngineError::InvalidInput(
      message="Max bar width must not be NaN or infinity",
    )
  }
  if max_width < 1.0 {
    raise EngineError::InvalidInput(message="Max bar width must be >= 1")
  }
  if max_width > 1000.0 {
    raise EngineError::InvalidInput(message="Max bar width must be <= 1000")
  }
  let width = if x.is_nan() || min.is_nan() || max.is_nan() || x <= min {
    0.0
  } else if x >= max {
    max_width
  } else {
    max_width * (x - min) / (max - min)
  }
  if !width.is_finite() {
    raise EngineError::InvalidInput(
      message="Bar width must not be NaN or infinity",
    )
  }
  // LossyNumericCast<uint32_t> truncates toward zero; width is non-negative here, so this is
  // floor. width <= 1000 keeps the scaled value far inside Int32.
  let eighths = (width * 8.0).to_int()
  let full_blocks = eighths / 8
  let remaining = eighths % 8
  let sb = StringBuilder()
  for i = 0; i < full_blocks; i = i + 1 {
    sb.write_string("█")
  }
  if remaining > 0 {
    sb.write_string(partial_block(remaining))
  }
  let integer_max_width = max_width.to_int()
  let mut used = full_blocks
  if remaining > 0 {
    used = used + 1
  }
  while used < integer_max_width {
    sb.write_char(' ')
    used = used + 1
  }
  Scalar::String(sb.to_string())
}

///|
/// The 1/8..7/8 block for a remainder of 1..7 eighths (U+258F .. U+2589).
fn partial_block(remaining : Int32) -> String {
  match remaining {
    1 => "▏"
    2 => "▎"
    3 => "▍"
    4 => "▌"
    5 => "▋"
    6 => "▊"
    7 => "▉"
    _ => "█"
  }
}

///|
/// LIST_MODE(list): the most frequent non-NULL element of the list.
///
/// Measured on DuckDB 2.0.0: ties are broken by FIRST OCCURRENCE in the list, not by DuckDB's
/// hash table -- `list_mode([1, 2])` is 1 and `list_mode([2, 1])` is 2, `list_mode([1,1,2,2])`
/// is 1, and with DOUBLE NaN the first element wins the tie (`[1.0, 1.0, NaN, NaN]` is 1.0).
/// NULL elements never count, an all-NULL or empty list answers NULL, and a NULL list answers
/// NULL. The element type is the result type, so the value is returned as stored.
fn list_mode_value(args : Array[Scalar]) -> Scalar {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let keys : Array[String] = []
      let counts : Map[String, Int32] = Map([])
      let first_value : Map[String, Scalar] = Map([])
      for value in values {
        if value.is_null() {
          continue
        }
        let key = value.to_canonical_string()
        if !counts.contains(key) {
          keys.push(key)
          first_value[key] = value
        }
        counts[key] = counts.get(key).unwrap_or(0) + 1
      }
      if keys.is_empty() {
        return Scalar::Null
      }
      // Strict `>` keeps the EARLIEST key on a tie, which is the first-occurrence rule above.
      let mut best = 0
      let mut best_count = 0
      for i = 0; i < keys.length(); i = i + 1 {
        let seen = counts.get(keys[i]).unwrap()
        if seen > best_count {
          best = i
          best_count = seen
        }
      }
      first_value.get(keys[best]).unwrap()
    }
    _ => Scalar::Null
  }
}

///|
/// LIST_UNIQUE / ARRAY_UNIQUE: the number of DISTINCT non-NULL elements, as BIGINT.
///
/// DuckDB 2.0.1 semantics, oracle-checked: a NULL list answers NULL; an empty list and a list
/// of only NULLs answer 0; NULL elements never count. Distinctness is the engine's canonical
/// value key, the same one DISTINCT and set operations use, so NaN equals NaN and nested
/// lists compare structurally.
fn list_unique_value(args : Array[Scalar]) -> Scalar {
  match args[0] {
    Null => Scalar::Null
    List(values) => {
      let seen : Map[String, Unit] = Map([])
      for value in values {
        match value {
          Null => ()
          _ => seen.set(value.to_canonical_string(), ())
        }
      }
      Scalar::Int(seen.length().to_int64())
    }
    _ => Scalar::Null
  }
}

///|
/// STRING_SPLIT / STR_SPLIT: a VARCHAR split on a literal separator, as a VARCHAR LIST.
///
/// Oracle-checked against DuckDB 2.0.1: an empty separator splits into characters, a NULL
/// separator returns the whole string as the only element (it does not answer NULL), a NULL
/// string answers NULL, and consecutive or trailing separators produce empty elements
/// (`string_split('a,,b', ',')` is `[a, '', b]`: an empty element is quoted inside a list, which is DuckDB's nested rendering rule for VARCHAR).
fn string_split_apply(args : Array[Scalar]) -> Scalar {
  match (args[0], args[1]) {
    (String(text), String(separator)) =>
      if separator == "" {
        Scalar::List(
          text.to_array().map(fn(c) { Scalar::String(c.to_string()) }),
        )
      } else {
        let parts : Array[Scalar] = []
        let mut rest = text
        let mut done = false
        while !done {
          match rest.find(separator) {
            Some(index) => {
              parts.push(Scalar::String(rest[:index].to_owned()))
              rest = rest[index + separator.length():].to_owned()
            }
            None => {
              parts.push(Scalar::String(rest))
              done = true
            }
          }
        }
        Scalar::List(parts)
      }
    (String(text), Null) => Scalar::List([Scalar::String(text)])
    _ => Scalar::Null
  }
}
