///|
/// Path parsing and joining: parse_path, parse_filename, parse_dirname, parse_dirpath and
/// path_join.
///
/// The rules are transcribed from the pinned oracle's own source at DuckDB v2.0.1 (commit
/// 8d78114e90a5), never inferred from examples:
///   * extension/core_functions/scalar/string/parse_path.cpp -- the separator option sets,
///     Find/FindLast/SplitPath, and the three trim rules;
///   * src/common/path.cpp -- the Path parse/normalise/join algorithm path_join calls.
/// Each rule is then checked twice against recorded 2.0.1 output: DuckDB's own SQLLogicTest
/// files parse_path.test and path_join.test, and path_wbtest.mbt, whose expectations were
/// recorded from libduckdb 2.0.1 rather than written by hand.
///
/// PLATFORM. "system" is the file system's own separator, i.e. a property of the build. This
/// engine implements the POSIX platform, so "system" is "/". That is not a guess: the pinned
/// oracle is a POSIX build, and DuckDB's runner does not even run parse_path_windows.test
/// there (require windows), so the Windows spelling of "system" is not evidence this corpus
/// can produce. The Windows-only file is skipped for the same reason.
///
/// An unrecognised separator option -- the empty string, NULL, "@", the upper-case "SYSTEM",
/// anything else -- means BOTH_SLASH. That is GetSeparator's final else branch, and it is the
/// reason parse_path('a\b/c', '@') splits on both slashes (oracle-checked).

///|
/// The separator SET a separator argument names.
///
/// "system" is "/" because this engine's platform is POSIX (see the note above); NULL reaches
/// DuckDB as the literal string "default", which is not one of the four names and so takes the
/// BOTH_SLASH branch.
fn path_separator_set(option : String?) -> String {
  match option {
    Some(name) =>
      if name == "forward_slash" {
        "/"
      } else if name == "backslash" {
        "\\"
      } else if name == "system" {
        "/"
      } else {
        "/\\"
      }
    None => "/\\"
  }
}

///|
/// DuckDB's IsPathSeparator: BOTH slash kinds, independent of the chosen separator set.
fn is_path_separator(ch : Char) -> Bool {
  ch == '/' || ch == '\\'
}

///|
/// Build a string from a half-open range of a code-point array.
fn path_chars_text(chars : Array[Char], begin : Int32, end : Int32) -> String {
  let sb = StringBuilder()
  let mut i = begin
  while i < end {
    sb.write_char(chars[i])
    i = i + 1
  }
  sb.to_string()
}

///|
/// Index of the first character equal to target at or after from, or -1.
fn path_find_char(chars : Array[Char], from : Int32, target : Char) -> Int32 {
  let mut i = from
  while i < chars.length() {
    if chars[i] == target {
      return i
    }
    i = i + 1
  }
  -1
}

///|
/// Index of the last character equal to target in the whole array, or -1.
fn path_find_last_char(chars : Array[Char], target : Char) -> Int32 {
  let mut found = -1
  let mut i = 0
  while i < chars.length() {
    if chars[i] == target {
      found = i
    }
    i = i + 1
  }
  found
}

///|
/// Whether ch is in the separator set (one or two characters).
fn path_in_separator_set(ch : Char, separator : String) -> Bool {
  for candidate in separator.to_array() {
    if candidate == ch {
      return true
    }
  }
  false
}

///|
/// Index of the first separator in chars[from, limit), or -1.
///
/// DuckDB's Find takes the leftmost of the set's characters, which for a one- or two-character
/// set is the first position whose character is in the set.
fn path_find_separator(
  chars : Array[Char],
  from : Int32,
  limit : Int32,
  separator : String,
) -> Int32 {
  let mut i = from
  while i < limit {
    if path_in_separator_set(chars[i], separator) {
      return i
    }
    i = i + 1
  }
  -1
}

///|
/// Index of the LAST separator anywhere in chars, or -1 (DuckDB's FindLast).
fn path_find_last_separator(chars : Array[Char], separator : String) -> Int32 {
  let n = chars.length()
  let mut found = -1
  let mut i = 0
  while i < n {
    if path_in_separator_set(chars[i], separator) {
      found = i
    }
    i = i + 1
  }
  found
}

///|
/// Index of the first occurrence of needle in chars, or -1.
fn path_find_sequence(chars : Array[Char], needle : String) -> Int32 {
  let pattern = needle.to_array()
  let n = chars.length()
  let m = pattern.length()
  let mut i = 0
  while i + m <= n {
    let mut k = 0
    let mut same = true
    while k < m {
      if chars[i + k] != pattern[k] {
        same = false
        break
      }
      k = k + 1
    }
    if same {
      return i
    }
    i = i + 1
  }
  -1
}

///|
/// SplitPath: the components parse_path answers.
///
/// The rules, transcribed from the oracle's SplitPath, are not "split and drop empties":
///   * the FIRST component is the separator itself when the path starts with one (/a is
///     [/, a]), and a path that is nothing but separators answers exactly one element, the
///     separator (/// is [/]);
///   * a LATER separator never contributes an element, so consecutive separators collapse and a
///     trailing separator contributes nothing (a//b// is [a, b]);
///   * a path with no separator at all is one element, and the empty path is no elements.
fn path_split(path : String, separator : String) -> Array[String] {
  let chars = path.to_array()
  let n = chars.length()
  let parts : Array[String] = []
  if n == 0 {
    return parts
  }
  let mut start : Int32 = 0
  let mut size : Int32 = n
  let mut count : Int32 = 0
  while size > 0 {
    let found = path_find_separator(chars, start, start + size, separator)
    if found < 0 {
      break
    }
    let position = found - start
    if position == 0 {
      if count == 0 {
        // The path begins with a separator: that separator is the first element.
        parts.push(path_chars_text(chars, start, start + 1))
        count = count + 1
        if size == 1 {
          return parts
        }
      }
    } else {
      parts.push(path_chars_text(chars, start, start + position))
      count = count + 1
    }
    start = start + position + 1
    size = size - position - 1
  }
  if size > 0 {
    parts.push(path_chars_text(chars, start, start + size))
  }
  parts
}

///|
/// parse_filename: the last component, optionally with its extension trimmed.
///
/// begin is just past the last separator; the extension trim then looks for the last '.'
/// ANYWHERE in the argument and cuts there only when it is not before begin. That ordering is
/// what makes a.b/c answer c (the dot is in an earlier component) and a.b.c answer a.b with
/// trimming on.
fn parse_filename_text(
  path : String,
  trim_extension : Bool,
  separator : String,
) -> String {
  let chars = path.to_array()
  let n = chars.length()
  let mut begin : Int32 = 0
  let mut new_size : Int32 = n
  let last_separator = path_find_last_separator(chars, separator)
  if last_separator >= 0 {
    begin = last_separator + 1
  }
  if trim_extension {
    let last_dot = path_find_last_char(chars, '.')
    if last_dot >= 0 && begin <= last_dot {
      new_size = last_dot
    }
  }
  path_chars_text(chars, begin, new_size)
}

///|
/// parse_dirname: the FIRST component (DuckDB's left trim).
///
/// Despite the name this is not the parent directory: parse_dirname('path/to/file.csv') is
/// path, not to. A path that starts with a separator answers that separator, and a path with no
/// separator answers the empty string.
fn parse_dirname_text(path : String, separator : String) -> String {
  let chars = path.to_array()
  let n = chars.length()
  let mut first = path_find_separator(chars, 0, n, separator)
  if first == 0 {
    // The path starts with a separator, so the directory name is that separator.
    first = 1
  }
  let new_size = if first >= 0 { first } else { 0 }
  path_chars_text(chars, 0, new_size)
}

///|
/// parse_dirpath: everything before the LAST separator, as written.
///
/// No normalisation happens here -- consecutive separators are preserved -- and a path that is
/// exactly one separator answers that separator rather than the empty string.
fn parse_dirpath_text(path : String, separator : String) -> String {
  let chars = path.to_array()
  let n = chars.length()
  let mut last = path_find_last_separator(chars, separator)
  if last == 0 && n == 1 {
    last = 1
  }
  let new_size = if last >= 0 { last } else { 0 }
  path_chars_text(chars, 0, new_size)
}

///|
/// The optional path arguments: the evaluated scalars and a position.
///
/// A missing argument and a NULL argument both mean "take the default", which is what DuckDB's
/// ExecutePathFunction does (separator.IsValid() ? ... : "default").
fn path_option(args : Array[Scalar], index : Int32) -> String? {
  if index >= args.length() {
    return None
  }
  match args[index] {
    String(text) => Some(text)
    _ => None
  }
}

///|
/// The trim_extension argument of parse_filename(path, trim_extension, separator).
///
/// In the three-argument form the second parameter is BOOLEAN, so a VARCHAR there is resolved
/// through an implicit VARCHAR -> BOOLEAN cast: 'true' is accepted and 'system' is a CONVERSION
/// error (oracle-checked). This engine's own VARCHAR -> BOOLEAN rule is reused, so the accepted
/// spellings are exactly CAST(... AS BOOLEAN)'s -- narrower than DuckDB's, and a spelling
/// outside it fails loudly instead of being guessed.
fn path_trim_extension(
  args : Array[Scalar],
  index : Int32,
) -> Bool raise EngineError {
  if index >= args.length() {
    return false
  }
  match args[index] {
    Null => false
    Bool(flag) => flag
    String(text) =>
      match cast_to_bool(Scalar::String(text)) {
        Bool(flag) => flag
        _ => false
      }
    _ =>
      raise EngineError::Internal(
        message="parse_filename was bound with a non-BOOLEAN trim_extension",
      )
  }
}

///|
/// parse_path(path[, separator]) -- a VARCHAR LIST of the path's components.
fn parse_path_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(path) => {
      let separator = path_separator_set(path_option(args, 1))
      let parts = path_split(path, separator)
      Scalar::List(parts.map(fn(part) { Scalar::String(part) }))
    }
    _ =>
      raise EngineError::Internal(
        message="parse_path was bound without a VARCHAR path",
      )
  }
}

///|
/// parse_filename over its four overloads.
///
/// Which optional argument the SECOND argument is depends on its type, not its value: a BOOLEAN
/// is trim_extension, a VARCHAR is the separator (oracle-checked: parse_filename('p/f.csv',
/// 'true') is f.csv, because 'true' binds as the separator, while parse_filename('p/f.csv',
/// TRUE) is f).
fn parse_filename_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(path) => {
      let trim = if args.length() == 3 {
        path_trim_extension(args, 1)
      } else if args.length() == 2 {
        match args[1] {
          Bool(flag) => flag
          _ => false
        }
      } else {
        false
      }
      // A BOOLEAN second argument leaves no separator argument; reading past the end answers
      // the default, which is what DuckDB does when the option vector is absent.
      let separator_index : Int32 = if args.length() == 3 {
        2
      } else if args.length() == 2 && !(args[1] is Bool(_)) {
        1
      } else {
        2
      }
      let separator = path_separator_set(path_option(args, separator_index))
      Scalar::String(parse_filename_text(path, trim, separator))
    }
    _ =>
      raise EngineError::Internal(
        message="parse_filename was bound without a VARCHAR path",
      )
  }
}

///|
/// parse_dirname(path[, separator]).
fn parse_dirname_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(path) => {
      let separator = path_separator_set(path_option(args, 1))
      Scalar::String(parse_dirname_text(path, separator))
    }
    _ =>
      raise EngineError::Internal(
        message="parse_dirname was bound without a VARCHAR path",
      )
  }
}

///|
/// parse_dirpath(path[, separator]).
fn parse_dirpath_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    String(path) => {
      let separator = path_separator_set(path_option(args, 1))
      Scalar::String(parse_dirpath_text(path, separator))
    }
    _ =>
      raise EngineError::Internal(
        message="parse_dirpath was bound without a VARCHAR path",
      )
  }
}

///|
/// One parsed path: the pieces DuckDB's Path keeps and re-emits.
///
/// path_join is not string concatenation with a bit of tidying: it parses each argument into
/// scheme / authority / anchor / segments, drops "." components, applies ".." to the previous
/// component, refuses to join two paths that do not agree on their scheme and authority, and
/// re-renders the result. That is why path_join('a//b/', './c') is a/b/c while
/// path_join('/a', '/b') is an error rather than /b.
priv struct ParsedPath {
  mut scheme : String
  mut authority : String
  mut anchor : String
  mut segments : Array[String]
  separator : Char
  mut trailing_separator : Bool
  mut absolute : Bool
}

///|
/// Parse one path argument the way Path::FromString does on POSIX.
///
/// The Windows branches of the oracle's parser (drive letters, UNC shares) are absent on
/// purpose: on POSIX they do not run, and a drive-looking string is an ordinary component.
/// Oracle-checked: path_join('C:', 'x') is C:/x.
fn path_from_string(raw : String) -> ParsedPath raise EngineError {
  let chars = raw.to_array()
  let n = chars.length()
  let first_slash = path_find_char(chars, 0, '/')
  let scheme_position = path_find_sequence(chars, "://")
  let parsed : ParsedPath = {
    scheme: "",
    authority: "",
    anchor: "",
    segments: [],
    separator: if first_slash >= 0 {
      chars[first_slash]
    } else {
      '/'
    },
    trailing_separator: false,
    absolute: false,
  }
  let path_offset = if raw.has_prefix("file:/") {
    path_parse_file_schemes(chars, parsed)
  } else if scheme_position > 1 &&
    (first_slash < 0 || scheme_position < first_slash) {
    path_parse_uri_scheme(chars, parsed)
  } else {
    path_parse_file_tail(chars, 0, parsed)
  }
  path_normalize_segments(chars, path_offset, parsed)
  if n > 0 && is_path_separator(chars[n - 1]) {
    parsed.trailing_separator = true
  }
  parsed
}

///|
/// Path::ParseFilePathTail on POSIX: at most a leading separator (the anchor). The Windows
/// drive-letter prefix is not parsed because POSIX has no drive letters.
fn path_parse_file_tail(
  chars : Array[Char],
  start : Int32,
  parsed : ParsedPath,
) -> Int32 {
  let n = chars.length()
  let mut position = start
  if n > position && is_path_separator(chars[position]) {
    parsed.anchor = parsed.anchor + parsed.separator.to_string()
    parsed.absolute = true
    position = position + 1
  }
  position
}

///|
/// Path::ParseURIScheme: proto://authority/path, where the path is always absolute.
fn path_parse_uri_scheme(chars : Array[Char], parsed : ParsedPath) -> Int32 {
  let n = chars.length()
  parsed.absolute = true
  let authority_begin = path_find_sequence(chars, "://") + 3
  parsed.scheme = path_chars_text(chars, 0, authority_begin)
  let path_begin = path_find_char(chars, authority_begin, '/')
  parsed.authority = if path_begin < 0 {
    path_chars_text(chars, authority_begin, n)
  } else {
    path_chars_text(chars, authority_begin, path_begin)
  }
  parsed.anchor = "/"
  if path_begin < 0 {
    n
  } else {
    path_begin + 1
  }
}

///|
/// Path::ParseFileSchemes: the three file: spellings, and the localhost-only authority.
fn path_parse_file_schemes(
  chars : Array[Char],
  parsed : ParsedPath,
) -> Int32 raise EngineError {
  let n = chars.length()
  parsed.absolute = true
  let path_begin = if n >= 8 && chars[6] == '/' && chars[7] == '/' {
    // file:///path -- empty authority.
    parsed.scheme = "file://"
    parsed.anchor = "/"
    8
  } else if n >= 7 && chars[6] == '/' {
    // file://host/path -- the authority must be localhost.
    let begin = path_parse_uri_scheme(chars, parsed)
    if parsed.authority.to_lower() != "localhost" {
      raise EngineError::InvalidInput(
        message="Path: file:// scheme only supports localhost authority, got: " +
          parsed.authority,
      )
    }
    begin
  } else {
    // file:/path -- no authority at all.
    parsed.scheme = "file:"
    parsed.anchor = "/"
    6
  }
  path_parse_file_tail(chars, path_begin, parsed)
}

///|
/// Path::MaybeAppendSegment: push a component, skipping "." and applying "..".
fn path_append_segment(segments : Array[String], segment : String) -> Unit {
  if segment == "" || segment == "." {
    return
  }
  if segment == ".." &&
    segments.length() > 0 &&
    segments[segments.length() - 1] != ".." {
    let _ = segments.pop()
  } else {
    segments.push(segment)
  }
}

///|
/// Path::SegmentAndNormalizePath over chars from start.
fn path_segment_and_normalize(
  chars : Array[Char],
  start : Int32,
) -> Array[String] {
  let n = chars.length()
  let segments : Array[String] = []
  let mut previous = start
  let mut position = start
  while position < n {
    if is_path_separator(chars[position]) {
      path_append_segment(segments, path_chars_text(chars, previous, position))
      previous = position + 1
    }
    position = position + 1
  }
  path_append_segment(segments, path_chars_text(chars, previous, n))
  segments
}

///|
/// Path::NormalizeSegments: lowercase the scheme, normalise the anchor, then split and
/// normalise the components, dropping a leading ".." on an absolute path because it cannot go
/// above the root.
fn path_normalize_segments(
  chars : Array[Char],
  path_offset : Int32,
  parsed : ParsedPath,
) -> Unit {
  if parsed.scheme != "" && !is_path_separator(parsed.scheme.to_array()[0]) {
    parsed.scheme = parsed.scheme.to_lower()
  }
  if parsed.anchor != "" {
    // On POSIX the anchor this parser produces is "" or one separator, so the oracle's
    // drive-letter normalisation has nothing to act on; its first step is the whole step.
    parsed.anchor = parsed.separator.to_string()
  }
  let raw_segments = path_segment_and_normalize(chars, path_offset)
  let segments : Array[String] = []
  for segment in raw_segments {
    if parsed.absolute && segments.length() == 0 && segment == ".." {
      continue
    }
    segments.push(segment)
  }
  parsed.segments = segments
}

///|
/// Path::ToString: scheme + authority + anchor + components + the trailing separator, with the
/// empty path spelled ".".
fn parsed_path_text(path : ParsedPath) -> String {
  let sb = StringBuilder()
  sb.write_string(path.scheme)
  sb.write_string(path.authority)
  sb.write_string(path.anchor)
  let mut i = 0
  while i < path.segments.length() {
    if i > 0 {
      sb.write_char(path.separator)
    }
    sb.write_string(path.segments[i])
    i = i + 1
  }
  if path.trailing_separator && path.segments.length() > 0 {
    sb.write_char(path.separator)
  }
  let text = sb.to_string()
  if text == "" {
    "."
  } else {
    text
  }
}

///|
/// Path::Join.
///
/// A relative right-hand side is appended and re-normalised, so ".." can consume a component the
/// left-hand side contributed. An ABSOLUTE right-hand side is instead accepted only when the left
/// side is its own prefix with the same scheme, anchor and authority -- which is what makes
/// path_join('/', '/abs') answer /abs and path_join('/a/b', '/a/c') an "incompatible paths"
/// error. The left side inherits the right side's trailing-separator flag either way.
fn parsed_path_join(
  left : ParsedPath,
  right : ParsedPath,
) -> ParsedPath raise EngineError {
  let joined = left
  let authority_equal = left.authority == right.authority
  let mut prefix = right.segments.length() >= left.segments.length()
  if prefix {
    let mut i = 0
    while i < left.segments.length() {
      if left.segments[i] != right.segments[i] {
        prefix = false
        break
      }
      i = i + 1
    }
  }
  // POSIX has no drive letter, so the oracle's "and not rhs.HasDrive()" has nothing to exclude.
  if !right.absolute {
    let concatenated : Array[String] = []
    for segment in left.segments {
      concatenated.push(segment)
    }
    for segment in right.segments {
      concatenated.push(segment)
    }
    let stack : Array[String] = []
    for segment in concatenated {
      if segment == ".." &&
        stack.length() > 0 &&
        stack[stack.length() - 1] != ".." {
        let _ = stack.pop()
      } else {
        stack.push(segment)
      }
    }
    let mut begin : Int32 = 0
    if left.absolute {
      while begin < stack.length() && stack[begin] == ".." {
        begin = begin + 1
      }
    }
    let kept : Array[String] = []
    let mut i = begin
    while i < stack.length() {
      kept.push(stack[i])
      i = i + 1
    }
    joined.segments = kept
  } else if authority_equal &&
    prefix &&
    left.scheme == right.scheme &&
    left.anchor == right.anchor {
    if left.segments.length() < right.segments.length() {
      joined.segments = right.segments.copy()
    }
  } else {
    raise EngineError::InvalidInput(
      message="Path: cannot join incompatible paths: \"" +
        parsed_path_text(right) +
        "\" onto \"" +
        parsed_path_text(left) +
        "\"",
    )
  }
  joined.trailing_separator = right.trailing_separator
  joined
}

///|
/// path_join(path, ...) -- left to right, one Path::Join per argument.
///
/// path_join is registered with DEFAULT_NULL_HANDLING, so a NULL argument makes the whole row
/// NULL BEFORE any join happens: path_join('a', '/abs/path', NULL) is NULL, not an
/// "incompatible paths" error (oracle-checked).
fn path_join_value(args : Array[Scalar]) -> Scalar raise EngineError {
  let paths : Array[String] = []
  for value in args {
    match value {
      Null => return Scalar::Null
      String(text) => paths.push(text)
      _ =>
        raise EngineError::Internal(
          message="path_join was bound without VARCHAR arguments",
        )
    }
  }
  let mut joined = path_from_string(paths[0])
  let mut i = 1
  while i < paths.length() {
    joined = parsed_path_join(joined, path_from_string(paths[i]))
    i = i + 1
  }
  Scalar::String(parsed_path_text(joined))
}

///|
/// Refuse a path function call whose argument is not VARCHAR (or the untyped NULL).
///
/// 2.0.1 has no implicit cast to VARCHAR in function binding, so parse_path(1) and
/// path_join(true) are BINDER errors there, and so is a wrong arity. Both are a user error about
/// the call rather than a missing capability, which is why the refusal is a Binder error and not
/// a NotSupported one.
fn path_require_varchar(
  type_ : LogicalType,
  name : String,
  position : Int32,
) -> Unit raise EngineError {
  match type_ {
    Varchar | Null | Unknown => ()
    other =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types '" +
          name +
          "': argument " +
          position.to_string() +
          " is " +
          other.sql_name() +
          ", and there is no implicit cast to VARCHAR",
      )
  }
}

///|
/// Refuse a wrong argument count the way DuckDB's binder does.
fn path_require_arity(
  name : String,
  arity : Int32,
  minimum : Int32,
  maximum : Int32,
) -> Unit raise EngineError {
  if arity < minimum || arity > maximum {
    raise EngineError::Binder(
      message="No function matches the given name and argument types '" +
        name +
        "': it takes " +
        minimum.to_string() +
        " to " +
        maximum.to_string() +
        " arguments and was called with " +
        arity.to_string(),
    )
  }
}
