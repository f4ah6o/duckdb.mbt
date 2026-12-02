///|
/// The canonical text form of a UUID: lowercase hex digits, grouped 8-4-4-4-12.
///
/// The VALUE this renders is the NATURAL 128-bit unsigned integer of the identifier, which is
/// exactly what DuckDB's `UUID::UHUGEINT` yields: measured on the pinned 2.0.1 oracle,
/// `'ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID::UHUGEINT` is 340282366920938463463374607431768211455
/// and the all-zero UUID is 0. DuckDB's own storage flips the top bit so that an UNSIGNED
/// comparison of the stored bits is the UUID order; that flip is a storage detail that the
/// bit cast to UHUGEINT undoes, so this engine stores the natural value and flips nothing.
/// Ordering by the natural value is therefore the oracle's ordering, and the bit cast is the
/// identity in both directions.
fn uuid_text(value : @big.BigInt) -> String {
  let hex = value.to_string(radix=16)
  let mut padded = hex
  while padded.length() < 32 {
    padded = "0" + padded
  }
  padded[0:8].to_owned() +
  "-" +
  padded[8:12].to_owned() +
  "-" +
  padded[12:16].to_owned() +
  "-" +
  padded[16:20].to_owned() +
  "-" +
  padded[20:32].to_owned()
}

///|
/// Parse the UUID spellings DuckDB 2.0.1 accepts into the natural 128-bit value.
///
/// All three measured forms are accepted: the canonical hyphenated 8-4-4-4-12 text, the same
/// text wrapped in one matched `{...}` pair, and the bare 32 hex digits. Two details are the
/// oracle's rather than a guess: hyphens are skipped ANYWHERE inside the body (measured:
/// `'0011223344556-677-8899-aabbccddeeff'::UUID` is accepted) and hex digits are
/// case-insensitive, while anything else -- whitespace, an unmatched or inner brace, a wrong
/// digit count -- is a conversion failure. Returning `None` (not a zero UUID) is what lets the
/// CAST path raise DuckDB's `Could not convert string ... to UUID` and the TRY_CAST path answer
/// NULL instead of inventing a value.
fn uuid_parse(text : String) -> @big.BigInt? {
  let body = if text.length() >= 2 &&
    text[0] == '{' &&
    text[text.length() - 1] == '}' {
    text[1:text.length() - 1].to_owned()
  } else {
    text
  }
  let digits = StringBuilder()
  for ch in body {
    if ch == '-' {
      continue
    }
    match hex_digit_value(ch) {
      Some(_) => digits.write_char(ch)
      None => return None
    }
  }
  let hex = digits.to_string()
  // A 128-bit identifier is exactly 32 hex digits. Padding a short one would silently turn a
  // typo into a different UUID, so a wrong length is a refused conversion, never a value.
  if hex.length() != 32 {
    return None
  }
  match (Some(@str.parse_bigint(hex, radix=16)) catch { _ => None }) {
    Some(value) => Some(value)
    None => None
  }
}
