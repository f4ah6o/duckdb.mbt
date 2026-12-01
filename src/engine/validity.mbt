///|
/// A per-row validity bitmap. A **set** bit means the row is a non-NULL value;
/// a **clear** bit means SQL NULL.
///
/// Bits beyond `length` are kept cleared so that word-wise operations never read
/// meaningful data past the logical end. NULL is deliberately not represented by a
/// sentinel value, so a NULL is never confusable with `''`, `0`, or `NaN`.
pub(all) struct ValidityBitmap {
  words : FixedArray[UInt64]
  length : Int32
}

///|
/// Number of 64-bit words needed to store `length` bits.
fn bitmap_word_count(length : Int32) -> Int32 {
  (length + 63) / 64
}

///|
/// All bits set for the low `n` bits of a word (`n` in `0..=64`).
fn low_bits(n : Int32) -> UInt64 {
  if n <= 0 {
    0UL
  } else if n >= 64 {
    18446744073709551615UL
  } else {
    (1UL << n) - 1UL
  }
}

///|
/// A bitmap where every row is valid.
pub fn ValidityBitmap::all_valid(length : Int32) -> ValidityBitmap {
  ValidityBitmap::new(length, true)
}

///|
/// A bitmap with the given uniform initial validity.
pub fn ValidityBitmap::new(length : Int32, valid : Bool) -> ValidityBitmap {
  let words = bitmap_word_count(length)
  let fill = if valid { 18446744073709551615UL } else { 0UL }
  let bits = FixedArray::make(words, fill)
  // Keep the tail bits clear so word-wise scans cannot observe phantom rows.
  if words > 0 && length % 64 != 0 {
    let tail = low_bits(length % 64)
    bits[words - 1] = bits[words - 1] & tail
  }
  { words: bits, length, }
}

///|
/// Whether row `index` holds a non-NULL value. Out-of-range indices read as
/// invalid rather than panicking, so a bounds bug surfaces as NULL instead of
/// corrupting memory.
pub fn ValidityBitmap::is_valid(self : ValidityBitmap, index : Int32) -> Bool {
  if index < 0 || index >= self.length {
    false
  } else {
    let word : UInt64 = self.words[index / 64]
    let shifted = word >> (index % 64)
    (shifted & 1UL) == 1UL
  }
}

///|
/// Set or clear the validity of row `index`. Out-of-range writes are ignored.
pub fn ValidityBitmap::set(
  self : ValidityBitmap,
  index : Int32,
  valid : Bool,
) -> Unit {
  if index < 0 || index >= self.length {
    return
  }
  let word = index / 64
  let bit = 1UL << (index % 64)
  let current : UInt64 = self.words[word]
  if valid {
    self.words[word] = current | bit
  } else {
    let cleared = 18446744073709551615UL ^ bit
    self.words[word] = current & cleared
  }
}

///|
/// Number of NULL rows.
pub fn ValidityBitmap::count_nulls(self : ValidityBitmap) -> Int32 {
  let mut nulls = 0
  for i = 0; i < self.length; i = i + 1 {
    if !self.is_valid(i) {
      nulls = nulls + 1
    }
  }
  nulls
}

///|
/// Whether no row is NULL.
pub fn ValidityBitmap::all_rows_valid(self : ValidityBitmap) -> Bool {
  self.count_nulls() == 0
}

///|
/// Set every row to the same validity.
pub fn ValidityBitmap::set_all(self : ValidityBitmap, valid : Bool) -> Unit {
  for i = 0; i < self.length; i = i + 1 {
    self.set(i, valid)
  }
}
