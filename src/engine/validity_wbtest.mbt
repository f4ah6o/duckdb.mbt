///|
test "validity: uniform construction" {
  let bits = ValidityBitmap::all_valid(5)
  inspect(bits.is_valid(0), content="true")
  inspect(bits.is_valid(4), content="true")
  inspect(bits.count_nulls(), content="0")
  let none = ValidityBitmap::new(5, false)
  inspect(none.count_nulls(), content="5")
}

///|
test "validity: word boundaries" {
  // 0, 1, 63, 64, 65 and 2048 exercise every tail/word transition.
  for length in [0, 1, 63, 64, 65, 127, 128, 2048] {
    let bits = ValidityBitmap::all_valid(length)
    inspect(bits.count_nulls(), content="0")
    if length > 0 {
      bits.set(length - 1, false)
      inspect(bits.is_valid(length - 1), content="false")
      inspect(bits.count_nulls(), content="1")
      bits.set(length - 1, true)
      inspect(bits.count_nulls(), content="0")
    }
  }
}

///|
test "validity: out-of-range access is defined, not a panic" {
  let bits = ValidityBitmap::all_valid(3)
  inspect(bits.is_valid(-1), content="false")
  inspect(bits.is_valid(3), content="false")
  bits.set(-1, true)
  bits.set(3, true)
  inspect(bits.count_nulls(), content="0")
}

///|
test "validity: tail bits stay clear so scans cannot see phantom rows" {
  let bits = ValidityBitmap::all_valid(65)
  // One full word plus one bit; the second word must expose exactly one row.
  inspect(bits.is_valid(64), content="true")
  inspect(bits.is_valid(65), content="false")
}
