///|
/// `md5(string)`: DuckDB's MD5 digest, as 32 lowercase hex characters.
///
/// MD5 is a fixed algorithm (RFC 1321), so there is no oracle-derived table here: the
/// constants below are the standard ones, and the recorded cases in md5_oracle_wbtest.mbt check
/// the implementation against the pin on ASCII, multi-byte UTF-8, the block-boundary lengths
/// and the padding edges.

///|
/// `floor(2^32 * abs(sin(i + 1)))`, the RFC 1321 table.
let md5_constants : Array[Int32] = [
  0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
  0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
  0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
  0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
  0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
  0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
  0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
  0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
  0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
  0xeb86d391,
]

///|
/// The per-round left-rotation counts, in RFC 1321 order.
let md5_shifts : Array[Int32] = [
  7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9,
  14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
  4, 11, 16, 23, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
]

///|
/// A 32-bit left rotation. The mask makes the result correct whether `Int` is 32 or 64 bits.
fn md5_rotate_left(value : Int32, count : Int32) -> Int32 {
  let other = 32 - count
  // `value >> other` is an ARITHMETIC shift, so its top `count` bits are the sign fill;
  // keeping the low `count` bits drops exactly that and leaves the logical shift. It works
  // whether Int is 32 or 64 bits wide.
  let wrapped = (value >> other) & ((1 << count) - 1)
  ((value << count) | wrapped) & 0xFFFFFFFF
}

///|
/// The UTF-8 bytes of a MoonBit string.
fn md5_utf8_bytes(text : String) -> Array[Byte] {
  let out : Array[Byte] = []
  for c in text.to_array() {
    let code = c.to_int()
    if code < 0x80 {
      out.push(code.to_byte())
    } else if code < 0x800 {
      out.push((0xC0 | (code >> 6)).to_byte())
      out.push((0x80 | (code & 0x3F)).to_byte())
    } else if code < 0x10000 {
      out.push((0xE0 | (code >> 12)).to_byte())
      out.push((0x80 | ((code >> 6) & 0x3F)).to_byte())
      out.push((0x80 | (code & 0x3F)).to_byte())
    } else {
      out.push((0xF0 | (code >> 18)).to_byte())
      out.push((0x80 | ((code >> 12) & 0x3F)).to_byte())
      out.push((0x80 | ((code >> 6) & 0x3F)).to_byte())
      out.push((0x80 | (code & 0x3F)).to_byte())
    }
  }
  out
}

///|
/// One 32-bit word as eight lowercase hex characters, LEAST significant byte first, which is
/// MD5's output byte order.
fn md5_word_hex(out : StringBuilder, value : Int32) -> Unit {
  let digits = "0123456789abcdef"
  let mut byte_index = 0
  while byte_index < 4 {
    let byte = (value >> (byte_index * 8)) & 0xFF
    out.write_string(digits[byte / 16:byte / 16 + 1].to_owned())
    out.write_string(digits[byte % 16:byte % 16 + 1].to_owned())
    byte_index = byte_index + 1
  }
}

///|
/// The MD5 digest of a byte string, as 32 lowercase hex characters.
fn md5_digest(data : Array[Byte]) -> String {
  let message : Array[Byte] = []
  for byte in data {
    message.push(byte)
  }
  let bit_length = data.length().to_int64() * 8L
  message.push(b'\x80')
  while message.length() % 64 != 56 {
    message.push(b'\x00')
  }
  let mut shift = 0
  while shift < 8 {
    message.push(((bit_length >> (shift * 8)) & 0xFFL).to_int().to_byte())
    shift = shift + 1
  }
  let mut a = 0x67452301
  let mut b = 0xefcdab89
  let mut c = 0x98badcfe
  let mut d = 0x10325476
  let mut offset = 0
  while offset < message.length() {
    let words : Array[Int32] = []
    let mut w = 0
    while w < 16 {
      let base = offset + w * 4
      words.push(
        message[base].to_int() |
        (message[base + 1].to_int() << 8) |
        (message[base + 2].to_int() << 16) |
        (message[base + 3].to_int() << 24),
      )
      w = w + 1
    }
    let mut saved_a = a
    let mut saved_b = b
    let mut saved_c = c
    let mut saved_d = d
    let mut i = 0
    while i < 64 {
      let mut f = 0
      let mut g = 0
      if i < 16 {
        f = (saved_b & saved_c) | ((saved_b ^ 0xFFFFFFFF) & saved_d)
        g = i
      } else if i < 32 {
        f = (saved_d & saved_b) | ((saved_d ^ 0xFFFFFFFF) & saved_c)
        g = (5 * i + 1) % 16
      } else if i < 48 {
        f = saved_b ^ saved_c ^ saved_d
        g = (3 * i + 5) % 16
      } else {
        f = saved_c ^ (saved_b | (saved_d ^ 0xFFFFFFFF))
        g = 7 * i % 16
      }
      f = f & 0xFFFFFFFF
      let combined = (saved_a + f + md5_constants[i] + words[g]) & 0xFFFFFFFF
      let rotated = md5_rotate_left(combined, md5_shifts[i])
      let next_b = (saved_b + rotated) & 0xFFFFFFFF
      saved_a = saved_d
      saved_d = saved_c
      saved_c = saved_b
      saved_b = next_b
      i = i + 1
    }
    a = (a + saved_a) & 0xFFFFFFFF
    b = (b + saved_b) & 0xFFFFFFFF
    c = (c + saved_c) & 0xFFFFFFFF
    d = (d + saved_d) & 0xFFFFFFFF
    offset = offset + 64
  }
  let out = StringBuilder()
  md5_word_hex(out, a)
  md5_word_hex(out, b)
  md5_word_hex(out, c)
  md5_word_hex(out, d)
  out.to_string()
}

///|
/// The measured `md5` of a string.
fn md5_string(text : String) -> String {
  md5_digest(md5_utf8_bytes(text))
}

///|
/// The scalar application of `md5`, with SQL's NULL propagation.
fn md5_value(args : Array[Scalar]) -> Scalar raise EngineError {
  match args[0] {
    Null => Scalar::Null
    // The pin also hashes a BLOB as its raw bytes.
    Blob(source) => {
      let bytes : Array[Byte] = []
      for i = 0; i < source.length(); i = i + 1 {
        bytes.push(source[i])
      }
      Scalar::String(md5_digest(bytes))
    }
    String(source) => Scalar::String(md5_string(source))
    _ =>
      raise EngineError::Internal(
        message="md5 was bound with a non-VARCHAR argument",
      )
  }
}
