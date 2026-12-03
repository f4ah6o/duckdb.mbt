///|
/// A compact regular-expression engine, written against the semantics of the RE2 that
/// DuckDB 2.0.1 vendors: Perl syntax, leftmost-first (backtracking-order) matches, no
/// backreferences, and matching over UTF-8 BYTES so that `\\C` can consume one byte of a
/// multi-byte character.
///
/// It is a Thompson-NFA program executed by an explicit-stack, memoised depth-first search.
/// Memoising `(pc, byte offset)` makes the search polynomial in text times program size, so
/// nested quantifiers such as `(a*)*` cannot blow up exponentially. The stack is explicit
/// rather than the MoonBit call stack, so a long text cannot exhaust it.
///
/// The engine deliberately refuses constructs it does not implement (Unicode property
/// classes, `\\Q...\\E`, named-group syntax beyond `(?P<name>...)`, and case-insensitive
/// matching that would need Unicode case folding). Inline flag groups `(?imsU)` and
/// `(?imsU:...)` are implemented; the `^`/`$` anchors and `.` follow the flags in effect where
/// they appear. A refusal is never a plausible wrong match.

///|
/// One code-point range set, optionally negated.
///
/// A class is matched against a decoded RUNE, not against a byte: `.` and `[a-z]` consume one
/// whole UTF-8 character, which is what DuckDB counts.
priv struct ReRuneClass {
  negated : Bool
  ranges : Array[(Int32, Int32)]
}

///|
/// Zero-width assertions. `^`/`$` are text boundaries unless an inline `(?m)` group turned
/// multiline mode on: DuckDB's `m`, `n` and `p` OPTIONS only clear `dot_nl`, so only the
/// inline flag selects line boundaries.
priv enum ReAssert {
  AStart
  AEnd
  ALineStart
  ALineEnd
  AWord
  ANotWord
}

///|
/// One NFA instruction.
priv enum ReInst {
  /// Consume one UTF-8 rune that this class accepts.
  IChar(ReRuneClass)
  /// `\\C`: consume exactly one byte, even a continuation byte.
  IByte
  /// Try `first`, then `second`. The order IS the priority order.
  ISplit(Int32, Int32)
  /// Unconditional jump.
  IJmp(Int32)
  /// Record the current byte offset into a capture slot.
  ISave(Int32)
  /// Zero-width assertion.
  IAssert(ReAssert)
  /// A match. Acceptance also depends on the requested end offset.
  IMatch
}

///|
/// A compiled pattern plus the properties the caller must know before matching.
priv struct ReProgram {
  insts : Array[ReInst]
  /// Number of capturing groups, excluding group 0 (the whole match).
  ngroups : Int32
  case_insensitive : Bool
  /// Whether ASCII case folding can affect this pattern. A case-insensitive match over
  /// non-ASCII TEXT is refused only when this is true (a pattern of punctuation cannot see
  /// the difference between ASCII and Unicode folding).
  fold_ascii : Bool
}

///|
/// The parsed pattern form, internal to the compiler.
priv enum ReNode {
  NEmpty
  NRune(ReRuneClass)
  NByte
  NAssert(ReAssert)
  NSeq(Array[ReNode])
  NAlt(Array[ReNode])
  /// min, max (-1 = unbounded), lazy_.
  NRepeat(ReNode, Int32, Int32, Bool)
  NGroup(Int32, ReNode)
}

///|
/// The item one `\\` escape inside a character class contributes.
priv enum ReClassEscape {
  ReClassSingle(Int32)
  ReClassRanges(Array[(Int32, Int32)])
}

///|
/// A bound on the compiled program, so a hostile `{1000}{1000}` expansion is refused by name
/// rather than exhausting memory.
let re_max_program_instructions : Int32 = 100000

///|
/// A bound on executed NFA states per top-level call. The search is polynomial already; this
/// keeps a pathological text/pattern pair from spending minutes inside one query. Exceeding it
/// is an explicit refusal, never a partial or guessed match.
let re_max_steps : Int32 = 2000000

///|
/// The largest repetition count RE2 accepts (`{n}` with n > 1000 is an invalid repetition).
let re_max_repeat : Int32 = 1000

///|
/// Maximum Unicode scalar value, for complementing a class range set.
let re_max_code_point : Int32 = 1114111

///|
/// Parser state for one pattern.
priv struct RePatternParser {
  source : String
  chars : Array[Char]
  mut pos : Int32
  mut ngroups : Int32
  mut case_insensitive : Bool
  mut dot_nl : Bool
  mut multiline : Bool
  mut ungreedy : Bool
  /// Whether any atom was parsed under case-insensitive mode. This (rather than the option
  /// alone) is what makes the program case-insensitive, so an inline `(?i)` is accounted for.
  mut saw_insensitive : Bool
  /// Whether the atom just parsed was a flag-setting group `(?flags)` with no body. A
  /// repetition operator may not follow one, exactly as in RE2.
  mut last_atom_flag_only : Bool
  mut has_non_ascii : Bool
  mut fold_ascii : Bool
}

///|
fn re_is_ascii_letter(c : Int32) -> Bool {
  (c >= 65 && c <= 90) || (c >= 97 && c <= 122)
}

///|
fn re_is_word_code_point(c : Int32) -> Bool {
  (c >= 48 && c <= 57) ||
  (c >= 65 && c <= 90) ||
  c == 95 ||
  (c >= 97 && c <= 122)
}

///|
/// The ASCII case-fold partner of a code point, or the code point itself.
fn re_fold_ascii_code_point(c : Int32) -> Int32 {
  if c >= 65 && c <= 90 {
    c + 32
  } else if c >= 97 && c <= 122 {
    c - 32
  } else {
    c
  }
}

///|
/// The complement of a range set within the Unicode scalar range.
fn re_complement_ranges(
  ranges : Array[(Int32, Int32)],
) -> Array[(Int32, Int32)] {
  let sorted = ranges.copy()
  sorted.sort_by(fn(a, b) {
    let (alo, _) = a
    let (blo, _) = b
    if alo < blo {
      -1
    } else if alo > blo {
      1
    } else {
      0
    }
  })
  let out : Array[(Int32, Int32)] = []
  let mut next = 0
  for entry in sorted {
    let (lo, hi) = entry
    if lo > next {
      out.push((next, lo - 1))
    }
    if hi + 1 > next {
      next = hi + 1
    }
  }
  if next <= re_max_code_point {
    out.push((next, re_max_code_point))
  }
  out
}

///|
/// Add the ASCII case-fold partners of every range, preserving the original ranges.
fn re_fold_ranges(ranges : Array[(Int32, Int32)]) -> Array[(Int32, Int32)] {
  let out : Array[(Int32, Int32)] = []
  for entry in ranges {
    let (lo, hi) = entry
    out.push(entry)
    let lower_lo = if lo < 97 { 97 } else { lo }
    let lower_hi = if hi > 122 { 122 } else { hi }
    if lower_lo <= lower_hi {
      out.push((lower_lo - 32, lower_hi - 32))
    }
    let upper_lo = if lo < 65 { 65 } else { lo }
    let upper_hi = if hi > 90 { 90 } else { hi }
    if upper_lo <= upper_hi {
      out.push((upper_lo + 32, upper_hi + 32))
    }
  }
  out
}

///|
fn re_range_has_non_ascii(ranges : Array[(Int32, Int32)]) -> Bool {
  for entry in ranges {
    let (_, hi) = entry
    if hi > 127 {
      return true
    }
  }
  false
}

///|
fn re_range_has_ascii_letter(ranges : Array[(Int32, Int32)]) -> Bool {
  for entry in ranges {
    let (lo, hi) = entry
    if lo <= 122 && hi >= 97 {
      return true
    }
    if lo <= 90 && hi >= 65 {
      return true
    }
  }
  false
}

///|
fn RePatternParser::at_end(self : RePatternParser) -> Bool {
  self.pos >= self.chars.length()
}

///|
fn RePatternParser::advance(self : RePatternParser) -> Char {
  let c = self.chars[self.pos]
  self.pos = self.pos + 1
  c
}

///|
fn re_fail(message : String) -> Unit raise EngineError {
  raise EngineError::InvalidInput(message~)
}

///|
/// Record one produced rune for the case-folding/Unicode checks.
fn RePatternParser::note_code_point(self : RePatternParser, c : Int32) -> Unit {
  if self.case_insensitive {
    self.saw_insensitive = true
    if c > 127 {
      self.has_non_ascii = true
    }
    if re_is_ascii_letter(c) {
      self.fold_ascii = true
    }
  }
}

///|
/// Build a one-rune class, folding ASCII case when requested.
fn RePatternParser::single_rune_class(
  self : RePatternParser,
  c : Int32,
) -> ReRuneClass {
  self.note_code_point(c)
  let ranges : Array[(Int32, Int32)] = [(c, c)]
  let folded = if self.case_insensitive {
    let other = re_fold_ascii_code_point(c)
    if other == c {
      ranges
    } else {
      [(c, c), (other, other)]
    }
  } else {
    ranges
  }
  { negated: false, ranges: folded, }
}

///|
/// Build a class from ranges, folding ASCII case and noting Unicode content.
fn RePatternParser::class_from_ranges(
  self : RePatternParser,
  ranges : Array[(Int32, Int32)],
) -> ReRuneClass {
  if self.case_insensitive {
    self.saw_insensitive = true
    if re_range_has_non_ascii(ranges) {
      self.has_non_ascii = true
    }
    if re_range_has_ascii_letter(ranges) {
      self.fold_ascii = true
    }
  }
  let final_ranges = if self.case_insensitive {
    re_fold_ranges(ranges)
  } else {
    ranges
  }
  { negated: false, ranges: final_ranges, }
}

///|
/// Parse alternation: `concat ('|' concat)*`.
fn RePatternParser::parse_alt(
  self : RePatternParser,
) -> ReNode raise EngineError {
  let branches : Array[ReNode] = []
  branches.push(self.parse_concat())
  while !self.at_end() && self.chars[self.pos] == '|' {
    self.pos = self.pos + 1
    branches.push(self.parse_concat())
  }
  if branches.length() == 1 {
    branches[0]
  } else {
    NAlt(branches)
  }
}

///|
/// Parse a concatenation: repeat atoms until `|`, `)` or end.
fn RePatternParser::parse_concat(
  self : RePatternParser,
) -> ReNode raise EngineError {
  let nodes : Array[ReNode] = []
  while !self.at_end() &&
        self.chars[self.pos] != ')' &&
        self.chars[self.pos] != '|' {
    nodes.push(self.parse_repeat())
  }
  if nodes.length() == 0 {
    NEmpty
  } else if nodes.length() == 1 {
    nodes[0]
  } else {
    NSeq(nodes)
  }
}

///|
/// Parse one atom followed by at most one quantifier.
fn RePatternParser::parse_repeat(
  self : RePatternParser,
) -> ReNode raise EngineError {
  let atom = self.parse_atom()
  if self.at_end() {
    return atom
  }
  let c = self.chars[self.pos]
  let mut spec : (Int32, Int32, Bool)? = None
  if c == '*' {
    self.pos = self.pos + 1
    let explicit_lazy = !self.at_end() && self.chars[self.pos] == '?'
    if explicit_lazy {
      self.pos = self.pos + 1
    }
    // RE2's `U` flag swaps the meaning of every quantifier's greedy and lazy form.
    let lazy_ = explicit_lazy != self.ungreedy
    spec = Some((0, -1, lazy_))
  } else if c == '+' {
    self.pos = self.pos + 1
    let explicit_lazy = !self.at_end() && self.chars[self.pos] == '?'
    if explicit_lazy {
      self.pos = self.pos + 1
    }
    let lazy_ = explicit_lazy != self.ungreedy
    spec = Some((1, -1, lazy_))
  } else if c == '?' {
    self.pos = self.pos + 1
    let explicit_lazy = !self.at_end() && self.chars[self.pos] == '?'
    if explicit_lazy {
      self.pos = self.pos + 1
    }
    let lazy_ = explicit_lazy != self.ungreedy
    spec = Some((0, 1, lazy_))
  } else if c == '{' {
    let saved = self.pos
    self.pos = self.pos + 1
    if self.at_end() || !self.chars[self.pos].is_ascii_digit() {
      self.pos = saved
    } else {
      let mut min = 0
      while !self.at_end() && self.chars[self.pos].is_ascii_digit() {
        min = min * 10 + self.chars[self.pos].to_int().to_int() - 48
        self.pos = self.pos + 1
      }
      let mut max = min
      if !self.at_end() && self.chars[self.pos] == ',' {
        self.pos = self.pos + 1
        if !self.at_end() && self.chars[self.pos] == '}' {
          max = -1
        } else {
          max = 0
          while !self.at_end() && self.chars[self.pos].is_ascii_digit() {
            max = max * 10 + self.chars[self.pos].to_int().to_int() - 48
            self.pos = self.pos + 1
          }
        }
      }
      if self.at_end() || self.chars[self.pos] != '}' {
        re_fail(
          "invalid repetition size: " + self.source[saved:self.pos].to_owned(),
        )
      }
      self.pos = self.pos + 1
      if min > re_max_repeat || (max >= 0 && max > re_max_repeat) {
        re_fail(
          "invalid repetition size: " + self.source[saved:self.pos].to_owned(),
        )
      }
      if max >= 0 && max < min {
        re_fail(
          "invalid repetition size: " + self.source[saved:self.pos].to_owned(),
        )
      }
      let explicit_lazy = !self.at_end() && self.chars[self.pos] == '?'
      if explicit_lazy {
        self.pos = self.pos + 1
      }
      let lazy_ = explicit_lazy != self.ungreedy
      spec = Some((min, max, lazy_))
    }
  }
  match spec {
    None => atom
    Some((min, max, lazy_)) => {
      // A flag-setting group `(?flags)` has no body, so RE2 rejects a quantifier after it
      // instead of treating it as an empty expression.
      if self.last_atom_flag_only {
        raise EngineError::InvalidInput(
          message="no argument for repetition operator: " + c.to_string(),
        )
      }
      if !self.at_end() {
        let next = self.chars[self.pos]
        if next == '*' || next == '+' || next == '?' || next == '{' {
          re_fail("invalid nested repetition operator")
        }
      }
      NRepeat(atom, min, max, lazy_)
    }
  }
}

///|
/// Parse an inline flag group after `(?`, leaving `self.pos` on the closing `)` or on the `:`
/// of a scoped group. Returns true for `(?flags)`, which applies the flags to the rest of the
/// enclosing group; false for `(?flags:...)`, whose flags the caller restores after the body.
///
/// The accepted alphabet is RE2's `i`, `m`, `s` and `U`, with a single `-` clearing the letters
/// that follow it. Everything else is an invalid Perl operator, including a `-` with no flag
/// after it and a second `-`.
fn RePatternParser::parse_inline_flags(
  self : RePatternParser,
) -> Bool raise EngineError {
  let begin = self.pos - 2
  let mut clearing = false
  let mut cleared_flag = false
  // The first index after the last valid character, or -1 while the group is still valid.
  // Building the error position instead of raising inside the loop keeps every exit below a
  // single `raise`, whose message is the consumed prefix DuckDB reports.
  let mut bad = -1
  while !self.at_end() && bad < 0 {
    let c = self.chars[self.pos]
    if c == ')' || c == ':' {
      if clearing && !cleared_flag {
        bad = self.pos + 1
      }
      break
    }
    if c == '-' {
      if clearing {
        bad = self.pos + 1
      } else {
        clearing = true
        cleared_flag = false
        self.pos = self.pos + 1
      }
      continue
    }
    let target = match c {
      'i' => Some(0)
      'm' => Some(1)
      's' => Some(2)
      'U' => Some(3)
      _ => None
    }
    match target {
      None => bad = self.pos + 1
      Some(which) => {
        if clearing {
          cleared_flag = true
        }
        if which == 0 {
          self.case_insensitive = !clearing
        } else if which == 1 {
          self.multiline = !clearing
        } else if which == 2 {
          self.dot_nl = !clearing
        } else {
          self.ungreedy = !clearing
        }
        self.pos = self.pos + 1
      }
    }
  }
  if bad < 0 && self.at_end() {
    bad = self.pos
  }
  if bad >= 0 {
    raise EngineError::InvalidInput(
      message="invalid perl operator: " + self.source[begin:bad].to_owned(),
    )
  }
  self.chars[self.pos] == ')'
}

///|
/// Parse one atom.
fn RePatternParser::parse_atom(
  self : RePatternParser,
) -> ReNode raise EngineError {
  if self.at_end() {
    re_fail("unexpected end of pattern")
  }
  let c = self.chars[self.pos]
  self.last_atom_flag_only = false
  if c == '(' {
    self.pos = self.pos + 1
    // Inline flags set inside a group apply to the rest of THAT group. Restoring the state
    // when the group closes is what keeps `((?i)a)b` case-sensitive in the `b`.
    let saved = (
      self.case_insensitive,
      self.dot_nl,
      self.multiline,
      self.ungreedy,
    )
    let mut capture = true
    if !self.at_end() && self.chars[self.pos] == '?' {
      self.pos = self.pos + 1
      if self.at_end() {
        raise EngineError::InvalidInput(
          message="invalid perl operator: " +
            self.source[self.pos - 2:self.pos].to_owned(),
        )
      }
      let kind = self.chars[self.pos]
      if kind == ':' {
        self.pos = self.pos + 1
        capture = false
      } else if kind == 'P' {
        self.pos = self.pos + 1
        if self.at_end() || self.chars[self.pos] != '<' {
          re_fail("invalid named capture group")
        }
        self.pos = self.pos + 1
        let name_start = self.pos
        while !self.at_end() && self.chars[self.pos] != '>' {
          self.pos = self.pos + 1
        }
        if self.at_end() || self.pos == name_start {
          re_fail("invalid named capture group")
        }
        self.pos = self.pos + 1
      } else {
        let flag_only = self.parse_inline_flags()
        if flag_only {
          // `(?flags)` is not a group: the flags stay in effect for the enclosing group, so
          // return before the restore below.
          self.pos = self.pos + 1
          self.last_atom_flag_only = true
          return NEmpty
        }
        // `(?flags:...)`: the flags apply only inside this group.
        self.pos = self.pos + 1
        capture = false
      }
    }
    let mut index = -1
    if capture {
      self.ngroups = self.ngroups + 1
      index = self.ngroups
    }
    let inner = self.parse_alt()
    if self.at_end() || self.chars[self.pos] != ')' {
      re_fail("missing ): " + self.source)
    }
    self.pos = self.pos + 1
    let (ci, dot_nl, multiline, ungreedy) = saved
    self.case_insensitive = ci
    self.dot_nl = dot_nl
    self.multiline = multiline
    self.ungreedy = ungreedy
    // A flag-only group parsed inside this group must not make the closing group itself
    // unquantifiable: `((?i))*` is a valid empty group repeated.
    self.last_atom_flag_only = false
    if capture {
      NGroup(index, inner)
    } else {
      inner
    }
  } else if c == '[' {
    self.parse_class()
  } else if c == '.' {
    self.pos = self.pos + 1
    let class_ = if self.dot_nl {
      { negated: false, ranges: [(0, re_max_code_point)], }
    } else {
      { negated: true, ranges: [(10, 10)], }
    }
    NRune(class_)
  } else if c == '^' {
    self.pos = self.pos + 1
    NAssert(if self.multiline { ALineStart } else { AStart })
  } else if c == '$' {
    self.pos = self.pos + 1
    NAssert(if self.multiline { ALineEnd } else { AEnd })
  } else if c == '\\' {
    self.parse_escape()
  } else if c == '*' || c == '+' || c == '?' {
    raise EngineError::InvalidInput(
      message="invalid repeat operator: " + c.to_string(),
    )
  } else if c == '{' || c == '}' {
    self.pos = self.pos + 1
    NRune(self.single_rune_class(c.to_int().to_int()))
  } else {
    self.pos = self.pos + 1
    NRune(self.single_rune_class(c.to_int().to_int()))
  }
}

///|
/// The ASCII range set of one POSIX named character class, or `None` for a name RE2 does not
/// define. These are RE2's `posix_groups` (the engine DuckDB vendors), measured against the
/// local DuckDB 2.0.0: exactly these fourteen names, matched case-sensitively, and every set is
/// ASCII-only.
fn re_posix_class_ranges(name : String) -> Array[(Int32, Int32)]? {
  match name {
    "alnum" => Some([(48, 57), (65, 90), (97, 122)])
    "alpha" => Some([(65, 90), (97, 122)])
    "ascii" => Some([(0, 127)])
    "blank" => Some([(9, 9), (32, 32)])
    "cntrl" => Some([(0, 31), (127, 127)])
    "digit" => Some([(48, 57)])
    "graph" => Some([(33, 126)])
    "lower" => Some([(97, 122)])
    "print" => Some([(32, 126)])
    "punct" => Some([(33, 47), (58, 64), (91, 96), (123, 126)])
    "space" => Some([(9, 13), (32, 32)])
    "upper" => Some([(65, 90)])
    "word" => Some([(48, 57), (65, 90), (95, 95), (97, 122)])
    "xdigit" => Some([(48, 57), (65, 70), (97, 102)])
    _ => None
  }
}

///|
/// Try to parse a `[:name:]` / `[:^name:]` POSIX class whose `[` is at `self.pos`. On success
/// the returned ranges are pushed by the caller and `self.pos` moves past the closing `:]`.
///
/// Two RE2 rules matter here:
/// - without a closing `:]` this is not an error; the `[` is an ordinary class character, so
///   `[[:lower]]` means the literal characters `[ : l o w e r` (and a following literal `]`);
/// - an unknown name (including the wrong case, `[[:LOWER:]]`) is the InvalidInput error RE2
///   reports as `invalid character class range: [:name:]`.
fn RePatternParser::parse_posix_class(
  self : RePatternParser,
) -> Array[(Int32, Int32)]? raise EngineError {
  // self.chars[self.pos] == '[' and self.chars[self.pos + 1] == ':'
  let mut name_end = self.pos + 2
  while name_end + 1 < self.chars.length() &&
        !(self.chars[name_end] == ':' && self.chars[name_end + 1] == ']') {
    name_end = name_end + 1
  }
  if name_end + 1 >= self.chars.length() {
    return None
  }
  let mut name_start = self.pos + 2
  let mut element_negated = false
  if name_start < name_end && self.chars[name_start] == '^' {
    element_negated = true
    name_start = name_start + 1
  }
  let sb = StringBuilder()
  for i = name_start; i < name_end; i = i + 1 {
    sb.write_char(self.chars[i])
  }
  let name = sb.to_string()
  match re_posix_class_ranges(name) {
    None => {
      let caret = if element_negated { "^" } else { "" }
      re_fail("invalid character class range: [:" + caret + name + ":]")
      None
    }
    Some(base) => {
      self.pos = name_end + 2
      // RE2 resolves a negated class against the FOLDED set (`(?i)[[:^lower:]]` does not
      // match `a` or `A`), so the complement has to be taken after folding.
      let ranges = if element_negated {
        let positive = if self.case_insensitive {
          re_fold_ranges(base)
        } else {
          base
        }
        re_complement_ranges(positive)
      } else {
        base
      }
      if self.case_insensitive {
        self.saw_insensitive = true
        // A negated element is already resolved against the folded set; only a positive
        // element can need the ASCII-only folding/refusal bookkeeping.
        if !element_negated {
          if re_range_has_non_ascii(ranges) {
            self.has_non_ascii = true
          }
          if re_range_has_ascii_letter(ranges) {
            self.fold_ascii = true
          }
        }
      }
      Some(ranges)
    }
  }
}

///|
/// Parse one character class. `]` immediately after `[` or `[^` is a literal `]`.
fn RePatternParser::parse_class(
  self : RePatternParser,
) -> ReNode raise EngineError {
  self.pos = self.pos + 1
  let mut negated = false
  if !self.at_end() && self.chars[self.pos] == '^' {
    negated = true
    self.pos = self.pos + 1
  }
  let ranges : Array[(Int32, Int32)] = []
  let mut first = true
  let mut closed = false
  while !self.at_end() {
    let c = self.chars[self.pos]
    if c == ']' && !first {
      self.pos = self.pos + 1
      closed = true
      break
    }
    first = false
    // A POSIX named class ([[:alpha:]], [[:^digit:]]) is a different class language.
    if c == '[' &&
      self.pos + 1 < self.chars.length() &&
      self.chars[self.pos + 1] == ':' {
      match self.parse_posix_class() {
        Some(items) => {
          for entry in items {
            ranges.push(entry)
          }
          continue
        }
        None => ()
      }
    }
    // A nested collating element ([[.x.]]) or equivalence class ([[=x=]]) is a different class
    // language. Reading it as literal characters would be a plausible but WRONG match, and it
    // is unrelated to the POSIX named classes, so it stays refused.
    if c == '[' &&
      self.pos + 1 < self.chars.length() &&
      (self.chars[self.pos + 1] == '.' || self.chars[self.pos + 1] == '=') {
      raise EngineError::NotSupported(
        feature="regex POSIX collating element syntax",
        detail="[.name.] and [=name=] class syntax is not implemented; ordinary ranges, the POSIX named classes ([[:name:]], [[:^name:]]) and the Perl \\d/\\s/\\w classes are",
      )
    }
    let item = if c == '\\' {
      self.parse_class_escape()
    } else {
      self.pos = self.pos + 1
      ReClassSingle(c.to_int().to_int())
    }
    match item {
      ReClassSingle(lo) =>
        if !self.at_end() &&
          self.chars[self.pos] == '-' &&
          self.pos + 1 < self.chars.length() &&
          self.chars[self.pos + 1] != ']' {
          self.pos = self.pos + 1
          let hi_item = if self.chars[self.pos] == '\\' {
            self.parse_class_escape()
          } else {
            ReClassSingle(self.advance().to_int().to_int())
          }
          match hi_item {
            ReClassSingle(hi) => {
              if hi < lo {
                re_fail("invalid character class range")
              }
              ranges.push((lo, hi))
              self.note_code_point(lo)
              self.note_code_point(hi)
            }
            ReClassRanges(_) => re_fail("invalid character class range")
          }
        } else {
          ranges.push((lo, lo))
          self.note_code_point(lo)
        }
      ReClassRanges(items) => {
        for entry in items {
          ranges.push(entry)
        }
        if self.case_insensitive {
          self.saw_insensitive = true
          if re_range_has_non_ascii(items) {
            self.has_non_ascii = true
          }
          if re_range_has_ascii_letter(items) {
            self.fold_ascii = true
          }
        }
      }
    }
  }
  if !closed {
    re_fail("missing ]: " + self.source)
  }
  let final_ranges = if self.case_insensitive {
    re_fold_ranges(ranges)
  } else {
    ranges
  }
  NRune({ negated, ranges: final_ranges, })
}

///|
/// Parse one escape sequence (outside a class).
fn RePatternParser::parse_escape(
  self : RePatternParser,
) -> ReNode raise EngineError {
  self.pos = self.pos + 1
  if self.at_end() {
    re_fail("trailing backslash at end of expression")
  }
  let c = self.advance()
  let code = c.to_int().to_int()
  if code >= 48 && code <= 57 {
    if code == 48 {
      let mut value = 0
      let mut digits = 0
      let mut p = self.pos - 1
      while digits < 3 && p < self.chars.length() {
        let d = self.chars[p].to_int().to_int()
        if d < 48 || d > 55 {
          break
        }
        value = value * 8 + (d - 48)
        digits = digits + 1
        p = p + 1
      }
      if digits == 0 {
        value = 0
      }
      self.pos = p
      return NRune(self.single_rune_class(value))
    }
    re_fail("invalid escape sequence: \\" + c.to_string())
  }
  match c {
    'd' => NRune(self.class_from_ranges([(48, 57)]))
    'D' => NRune({ negated: true, ranges: re_complement_ranges([(48, 57)]), })
    'w' =>
      NRune(self.class_from_ranges([(48, 57), (65, 90), (95, 95), (97, 122)]))
    'W' =>
      NRune({
        negated: true,
        ranges: re_complement_ranges([(48, 57), (65, 90), (95, 95), (97, 122)]),
      })
    's' => NRune(self.class_from_ranges([(9, 10), (12, 13), (32, 32)]))
    'S' =>
      NRune({
        negated: true,
        ranges: re_complement_ranges([(9, 10), (12, 13), (32, 32)]),
      })
    'b' => NAssert(AWord)
    'B' => NAssert(ANotWord)
    'A' => NAssert(AStart)
    'z' => NAssert(AEnd)
    'Z' => NAssert(AEnd)
    'C' => NByte
    'n' => NRune(self.single_rune_class(10))
    'r' => NRune(self.single_rune_class(13))
    't' => NRune(self.single_rune_class(9))
    'f' => NRune(self.single_rune_class(12))
    'v' => NRune(self.single_rune_class(11))
    'a' => NRune(self.single_rune_class(7))
    'x' => NRune(self.single_rune_class(self.parse_hex_escape()))
    'Q' =>
      raise EngineError::NotSupported(
        feature="regex literal quoting \\Q...\\E",
        detail="this engine does not implement \\Q...\\E; writing the literal characters escaped is the supported spelling",
      )
    'p' | 'P' =>
      raise EngineError::NotSupported(
        feature="regex Unicode property class",
        detail="this engine has no Unicode property tables, so \\p{...} and \\P{...} are refused rather than guessed",
      )
    _ => {
      if code >= 128 || c.is_ascii_alphabetic() || c.is_ascii_digit() {
        re_fail("invalid escape sequence: \\" + c.to_string())
      }
      NRune(self.single_rune_class(code))
    }
  }
}

///|
/// Parse `\\xHH` or `\\x{...}` into a code point.
fn RePatternParser::parse_hex_escape(
  self : RePatternParser,
) -> Int32 raise EngineError {
  if !self.at_end() && self.chars[self.pos] == '{' {
    self.pos = self.pos + 1
    let mut value = 0
    let mut digits = 0
    while !self.at_end() && self.chars[self.pos] != '}' {
      let d = re_hex_digit(self.chars[self.pos])
      match d {
        None => re_fail("invalid escape sequence: \\x")
        Some(digit) => {
          value = value * 16 + digit
          digits = digits + 1
        }
      }
      if digits > 8 {
        re_fail("invalid escape sequence: \\x")
      }
      // The range is checked as the digits accumulate, not after the loop: eight hexadecimal
      // digits overflow Int32, so \x{FFFFFFFF} wrapped to -1 and passed a check made on the
      // final value, and a regular expression DuckDB rejects was accepted here. The first
      // excess digit is well below the wrap point, so checking inside the loop cannot overflow.
      if value > re_max_code_point {
        re_fail("invalid escape sequence: \\x")
      }
      self.pos = self.pos + 1
    }
    if self.at_end() || digits == 0 {
      re_fail("invalid escape sequence: \\x")
    }
    self.pos = self.pos + 1
    if value > re_max_code_point {
      re_fail("invalid escape sequence: \\x")
    }
    value
  } else {
    let mut value = 0
    let mut digits = 0
    while digits < 2 && !self.at_end() {
      let d = re_hex_digit(self.chars[self.pos])
      match d {
        None => break
        Some(digit) => {
          value = value * 16 + digit
          digits = digits + 1
          self.pos = self.pos + 1
        }
      }
    }
    if digits != 2 {
      re_fail("invalid escape sequence: \\x")
    }
    value
  }
}

///|
fn re_hex_digit(c : Char) -> Int32? {
  let code = c.to_int().to_int()
  if code >= 48 && code <= 57 {
    Some(code - 48)
  } else if code >= 65 && code <= 70 {
    Some(code - 55)
  } else if code >= 97 && code <= 102 {
    Some(code - 87)
  } else {
    None
  }
}

///|
/// Parse one escape inside a character class. `\\b` is a backspace there, as in RE2.
fn RePatternParser::parse_class_escape(
  self : RePatternParser,
) -> ReClassEscape raise EngineError {
  self.pos = self.pos + 1
  if self.at_end() {
    re_fail("trailing backslash at end of expression")
  }
  let c = self.advance()
  let code = c.to_int().to_int()
  if code >= 48 && code <= 55 {
    let mut value = 0
    let mut digits = 0
    let mut p = self.pos - 1
    while digits < 3 && p < self.chars.length() {
      let d = self.chars[p].to_int().to_int()
      if d < 48 || d > 55 {
        break
      }
      value = value * 8 + (d - 48)
      digits = digits + 1
      p = p + 1
    }
    self.pos = p
    ReClassSingle(value)
  } else {
    match c {
      'd' => ReClassRanges([(48, 57)])
      'D' => ReClassRanges(re_complement_ranges([(48, 57)]))
      'w' => ReClassRanges([(48, 57), (65, 90), (95, 95), (97, 122)])
      'W' =>
        ReClassRanges(
          re_complement_ranges([(48, 57), (65, 90), (95, 95), (97, 122)]),
        )
      's' => ReClassRanges([(9, 10), (12, 13), (32, 32)])
      'S' => ReClassRanges(re_complement_ranges([(9, 10), (12, 13), (32, 32)]))
      'b' => ReClassSingle(8)
      'n' => ReClassSingle(10)
      'r' => ReClassSingle(13)
      't' => ReClassSingle(9)
      'f' => ReClassSingle(12)
      'v' => ReClassSingle(11)
      'a' => ReClassSingle(7)
      'x' => ReClassSingle(self.parse_hex_escape())
      'C' =>
        raise EngineError::NotSupported(
          feature="regex \\C inside a character class",
          detail="\\C matches one byte; a class of runes cannot express that, so it is refused",
        )
      'Q' =>
        raise EngineError::NotSupported(
          feature="regex literal quoting \\Q...\\E",
          detail="this engine does not implement \\Q...\\E",
        )
      'p' | 'P' =>
        raise EngineError::NotSupported(
          feature="regex Unicode property class",
          detail="this engine has no Unicode property tables",
        )
      _ => {
        if code >= 128 || c.is_ascii_alphabetic() || c.is_ascii_digit() {
          re_fail("invalid escape sequence: \\" + c.to_string())
        }
        ReClassSingle(code)
      }
    }
  }
}

///|
/// Parse and compile a pattern.
fn re_compile(
  pattern : String,
  case_insensitive : Bool,
  literal : Bool,
  dot_nl : Bool,
) -> ReProgram raise EngineError {
  let chars = pattern.to_array()
  let parser = {
    source: pattern,
    chars,
    pos: 0,
    ngroups: 0,
    case_insensitive,
    dot_nl,
    multiline: false,
    ungreedy: false,
    saw_insensitive: false,
    last_atom_flag_only: false,
    has_non_ascii: false,
    fold_ascii: false,
  }
  let node = if literal {
    let nodes : Array[ReNode] = []
    for c in chars {
      nodes.push(NRune(parser.single_rune_class(c.to_int().to_int())))
    }
    if nodes.length() == 1 {
      nodes[0]
    } else {
      NSeq(nodes)
    }
  } else {
    let node = parser.parse_alt()
    if !parser.at_end() {
      re_fail("unexpected ): " + pattern)
    }
    node
  }
  if parser.has_non_ascii {
    raise EngineError::NotSupported(
      feature="regex case-insensitive matching over non-ASCII characters",
      detail="this engine folds ASCII case only; a pattern containing a non-ASCII character under the i option needs Unicode case folding, and answering it with an ASCII fold could be a wrong match",
    )
  }
  let insts : Array[ReInst] = []
  insts.push(ISave(0))
  re_compile_node(node, insts)
  insts.push(ISave(1))
  insts.push(IMatch)
  {
    insts,
    ngroups: parser.ngroups,
    case_insensitive: parser.saw_insensitive,
    fold_ascii: parser.fold_ascii,
  }
}

///|
fn re_program_too_large(insts : Array[ReInst]) -> Unit raise EngineError {
  if insts.length() > re_max_program_instructions {
    raise EngineError::NotSupported(
      feature="regex program size",
      detail="the repetition expansion exceeds this engine's compiled-program bound",
    )
  }
}

///|
fn re_compile_node(
  node : ReNode,
  insts : Array[ReInst],
) -> Unit raise EngineError {
  re_program_too_large(insts)
  match node {
    NEmpty => ()
    NRune(class_) => insts.push(IChar(class_))
    NByte => insts.push(IByte)
    NAssert(kind) => insts.push(IAssert(kind))
    NSeq(nodes) =>
      for item in nodes {
        re_compile_node(item, insts)
      }
    NAlt(branches) => re_compile_alt(branches, 0, insts)
    NGroup(index, inner) => {
      insts.push(ISave(index * 2))
      re_compile_node(inner, insts)
      insts.push(ISave(index * 2 + 1))
    }
    NRepeat(inner, min, max, lazy_) => {
      if max == 0 {
        return
      }
      for i = 0; i < min; i = i + 1 {
        re_compile_node(inner, insts)
      }
      if max < 0 {
        let loop_start = insts.length()
        insts.push(ISplit(0, 0))
        let body = insts.length()
        re_compile_node(inner, insts)
        insts.push(IJmp(loop_start))
        let after = insts.length()
        insts[loop_start] = if lazy_ {
          ISplit(after, body)
        } else {
          ISplit(body, after)
        }
      } else {
        let extra = max - min
        for i = 0; i < extra; i = i + 1 {
          let split_at = insts.length()
          insts.push(ISplit(0, 0))
          let body = insts.length()
          re_compile_node(inner, insts)
          let after = insts.length()
          insts[split_at] = if lazy_ {
            ISplit(after, body)
          } else {
            ISplit(body, after)
          }
        }
      }
    }
  }
}

///|
fn re_compile_alt(
  branches : Array[ReNode],
  start : Int32,
  insts : Array[ReInst],
) -> Unit raise EngineError {
  re_program_too_large(insts)
  if start == branches.length() - 1 {
    re_compile_node(branches[start], insts)
  } else {
    let split_at = insts.length()
    insts.push(ISplit(0, 0))
    let first = insts.length()
    re_compile_node(branches[start], insts)
    let jump_at = insts.length()
    insts.push(IJmp(0))
    let rest = insts.length()
    re_compile_alt(branches, start + 1, insts)
    let end = insts.length()
    insts[split_at] = ISplit(first, rest)
    insts[jump_at] = IJmp(end)
  }
}

///|
/// Encode a MoonBit string as UTF-8 bytes. MoonBit strings are Unicode code points, so this
/// is the one place the byte view is produced.
fn re_utf8_bytes(text : String) -> Array[Int32] {
  let out : Array[Int32] = []
  for c in text.to_array() {
    let cp = c.to_int().to_int()
    if cp < 0x80 {
      out.push(cp)
    } else if cp < 0x800 {
      out.push(0xC0 + (cp >> 6))
      out.push(0x80 + (cp & 0x3F))
    } else if cp < 0x10000 {
      out.push(0xE0 + (cp >> 12))
      out.push(0x80 + ((cp >> 6) & 0x3F))
      out.push(0x80 + (cp & 0x3F))
    } else {
      out.push(0xF0 + (cp >> 18))
      out.push(0x80 + ((cp >> 12) & 0x3F))
      out.push(0x80 + ((cp >> 6) & 0x3F))
      out.push(0x80 + (cp & 0x3F))
    }
  }
  out
}

///|
/// Whether any byte is outside ASCII.
fn re_bytes_have_non_ascii(bytes : Array[Int32]) -> Bool {
  for b in bytes {
    if b > 127 {
      return true
    }
  }
  false
}

///|
/// Decode one strictly valid UTF-8 sequence at `pos`, or `None` for an invalid or truncated
/// sequence. Strictness matters because a `\\C` slice can split a character: such a slice must
/// be rejected, not decoded with a replacement character.
fn re_decode_rune(bytes : Array[Int32], pos : Int32) -> (Int32, Int32)? {
  let n = bytes.length()
  if pos < 0 || pos >= n {
    return None
  }
  let b0 = bytes[pos]
  if b0 < 0x80 {
    return Some((b0, 1))
  }
  let len = if b0 >= 0xC2 && b0 <= 0xDF {
    2
  } else if b0 >= 0xE0 && b0 <= 0xEF {
    3
  } else if b0 >= 0xF0 && b0 <= 0xF4 {
    4
  } else {
    return None
  }
  if pos + len > n {
    return None
  }
  let mut i = 1
  while i < len {
    let b = bytes[pos + i]
    if b < 0x80 || b > 0xBF {
      return None
    }
    i = i + 1
  }
  let cp = match len {
    2 => ((b0 & 0x1F) << 6) | (bytes[pos + 1] & 0x3F)
    3 =>
      ((b0 & 0x0F) << 12) |
      ((bytes[pos + 1] & 0x3F) << 6) |
      (bytes[pos + 2] & 0x3F)
    _ =>
      ((b0 & 0x07) << 18) |
      ((bytes[pos + 1] & 0x3F) << 12) |
      ((bytes[pos + 2] & 0x3F) << 6) |
      (bytes[pos + 3] & 0x3F)
  }
  if len == 3 && cp < 0x800 {
    return None
  }
  if len == 4 && cp < 0x10000 {
    return None
  }
  if cp >= 0xD800 && cp <= 0xDFFF {
    return None
  }
  if cp > re_max_code_point {
    return None
  }
  Some((cp, len))
}

///|
/// Decode the rune that ENDS at `pos`, or `None` when the byte before is a continuation byte.
fn re_decode_rune_before(bytes : Array[Int32], pos : Int32) -> Int32? {
  if pos <= 0 {
    return None
  }
  let mut start = pos - 1
  let mut steps = 0
  while start > 0 && steps < 3 && (bytes[start] & 0xC0) == 0x80 {
    start = start - 1
    steps = steps + 1
  }
  match re_decode_rune(bytes, start) {
    Some((cp, len)) => if start + len == pos { Some(cp) } else { None }
    None => None
  }
}

///|
fn re_class_matches(class_ : ReRuneClass, code_point : Int32) -> Bool {
  let mut inside = false
  for entry in class_.ranges {
    let (lo, hi) = entry
    if code_point >= lo && code_point <= hi {
      inside = true
      break
    }
  }
  inside != class_.negated
}

///|
fn re_assert_holds(kind : ReAssert, bytes : Array[Int32], pos : Int32) -> Bool {
  match kind {
    AStart => pos == 0
    AEnd => pos == bytes.length()
    ALineStart => pos == 0 || bytes[pos - 1] == 10
    ALineEnd => pos == bytes.length() || bytes[pos] == 10
    AWord => {
      let before = match re_decode_rune_before(bytes, pos) {
        Some(cp) => re_is_word_code_point(cp)
        None => false
      }
      let after = match re_decode_rune(bytes, pos) {
        Some((cp, _)) => re_is_word_code_point(cp)
        None => false
      }
      before != after
    }
    ANotWord => {
      let before = match re_decode_rune_before(bytes, pos) {
        Some(cp) => re_is_word_code_point(cp)
        None => false
      }
      let after = match re_decode_rune(bytes, pos) {
        Some((cp, _)) => re_is_word_code_point(cp)
        None => false
      }
      before == after
    }
  }
}

///|
/// One pending NFA state. Captures are copied whenever a state branches, so an alternative
/// can never observe a capture written by a path that was already abandoned.
priv struct ReFrame {
  pc : Int32
  pos : Int32
  caps : Array[Int32]
}

///|
/// Run the program anchored at `start`. `require_end` is -1 for a partial match, or the text
/// length for a full match. Returns the capture slots of the first (highest-priority) match.
fn re_run(
  prog : ReProgram,
  bytes : Array[Int32],
  start : Int32,
  require_end : Int32,
  budget : Ref[Int32],
) -> Array[Int32]? raise EngineError {
  let n = bytes.length()
  // The state key is 64-bit: `pc * (text length + 1) + pos` overflows Int32 for a long text,
  // and a wrapped key would collide two different states -- which could silently skip a
  // reachable match. The budget bounds the work, not the key's width.
  let width = (n + 1).to_int64()
  let seen : Map[Int64, Unit] = Map([])
  let slots = 2 * (prog.ngroups + 1)
  let caps0 : Array[Int32] = Array::make(slots, -1)
  let stack : Array[ReFrame] = [{ pc: 0, pos: start, caps: caps0, }]
  while stack.length() > 0 {
    let frame = stack.pop().unwrap()
    budget.val = budget.val - 1
    if budget.val <= 0 {
      raise EngineError::NotSupported(
        feature="regex evaluation budget",
        detail="the pattern and text need more NFA states than this engine will evaluate in one call; the search is memoised, so this is a hard bound rather than a backtracking blow-up",
      )
    }
    let key = frame.pc.to_int64() * width + frame.pos.to_int64()
    if seen.contains(key) {
      continue
    }
    seen.set(key, ())
    match prog.insts[frame.pc] {
      IMatch =>
        if require_end < 0 || frame.pos == require_end {
          return Some(frame.caps)
        }
      IJmp(target) =>
        stack.push({ pc: target, pos: frame.pos, caps: frame.caps, })
      ISplit(first, second) => {
        let caps_second = frame.caps.copy()
        stack.push({ pc: second, pos: frame.pos, caps: caps_second, })
        stack.push({ pc: first, pos: frame.pos, caps: frame.caps, })
      }
      ISave(slot) => {
        let caps = frame.caps.copy()
        caps[slot] = frame.pos
        stack.push({ pc: frame.pc + 1, pos: frame.pos, caps, })
      }
      IAssert(kind) =>
        if re_assert_holds(kind, bytes, frame.pos) {
          stack.push({ pc: frame.pc + 1, pos: frame.pos, caps: frame.caps, })
        }
      IChar(class_) =>
        match re_decode_rune(bytes, frame.pos) {
          Some((code_point, len)) =>
            if re_class_matches(class_, code_point) {
              stack.push({
                pc: frame.pc + 1,
                pos: frame.pos + len,
                caps: frame.caps,
              })
            }
          None => ()
        }
      IByte =>
        if frame.pos < n {
          stack.push({ pc: frame.pc + 1, pos: frame.pos + 1, caps: frame.caps, })
        }
    }
  }
  None
}

///|
/// Refuse a case-insensitive match whose TEXT contains non-ASCII characters when ASCII folding
/// could matter. DuckDB's RE2 folds Unicode case; this engine folds ASCII only.
fn re_check_input(
  prog : ReProgram,
  bytes : Array[Int32],
) -> Unit raise EngineError {
  if prog.case_insensitive && prog.fold_ascii && re_bytes_have_non_ascii(bytes) {
    raise EngineError::NotSupported(
      feature="regex case-insensitive match over non-ASCII text",
      detail="this engine folds ASCII case only; DuckDB's RE2 also folds Unicode case, so answering a non-ASCII text with an ASCII-only fold could be a wrong match",
    )
  }
}

///|
/// Find the leftmost partial match at or after `from`.
fn re_search(
  prog : ReProgram,
  bytes : Array[Int32],
  from : Int32,
) -> (Int32, Int32, Array[Int32])? raise EngineError {
  let n = bytes.length()
  let budget = Ref(re_max_steps)
  let mut start = from
  while start <= n {
    match re_run(prog, bytes, start, -1, budget) {
      Some(caps) => return Some((caps[0], caps[1], caps))
      None => ()
    }
    start = start + 1
  }
  None
}

///|
/// Match the whole text.
fn re_full_match(
  prog : ReProgram,
  bytes : Array[Int32],
) -> (Int32, Int32, Array[Int32])? raise EngineError {
  let budget = Ref(re_max_steps)
  match re_run(prog, bytes, 0, bytes.length(), budget) {
    Some(caps) => Some((caps[0], caps[1], caps))
    None => None
  }
}

///|
/// Whether the text contains a partial match.
fn re_partial_match(
  prog : ReProgram,
  bytes : Array[Int32],
) -> Bool raise EngineError {
  match re_search(prog, bytes, 0) {
    Some(_) => true
    None => false
  }
}

///|
/// Throw unless `[start, start+len)` is valid UTF-8. This is DuckDB's `VerifyUTF8Result`: a
/// match that splits a multi-byte character under `\\C` is an invalid-input error, not a
/// replacement-character string.
fn re_verify_utf8(
  bytes : Array[Int32],
  start : Int32,
  len : Int32,
) -> Unit raise EngineError {
  let mut pos = start
  let end = start + len
  while pos < end {
    match re_decode_rune(bytes, pos) {
      Some((_, rune_len)) =>
        if pos + rune_len > end {
          raise EngineError::InvalidInput(
            message="Regular expression result is not valid UTF-8 - \\C matched part of a character",
          )
        } else {
          pos = pos + rune_len
        }
      None =>
        raise EngineError::InvalidInput(
          message="Regular expression result is not valid UTF-8 - \\C matched part of a character",
        )
    }
  }
}

///|
/// Decode a verified UTF-8 slice into a MoonBit string.
fn re_bytes_to_string(
  bytes : Array[Int32],
  start : Int32,
  len : Int32,
) -> String raise EngineError {
  re_verify_utf8(bytes, start, len)
  let sb = StringBuilder()
  let end = start + len
  let mut pos = start
  while pos < end {
    match re_decode_rune(bytes, pos) {
      Some((code_point, rune_len)) => {
        sb.write_char(code_point.unsafe_to_char())
        pos = pos + rune_len
      }
      None =>
        raise EngineError::Internal(
          message="a verified UTF-8 slice failed to decode",
        )
    }
  }
  sb.to_string()
}

///|
/// Advance one UTF-8 rune from `base`, matching DuckDB's `AdvanceOneUTF8Basic`: an out-of-range
/// position or an invalid lead byte advances one byte.
fn re_advance_one_utf8(bytes : Array[Int32], base : Int32) -> Int32 {
  let n = bytes.length()
  if base >= n {
    return 1
  }
  let first = bytes[base]
  let len = if (first & 0x80) == 0 {
    1
  } else if (first & 0xE0) == 0xC0 {
    2
  } else if (first & 0xF0) == 0xE0 {
    3
  } else if (first & 0xF8) == 0xF0 {
    4
  } else {
    1
  }
  if base + len > n {
    1
  } else {
    len
  }
}
