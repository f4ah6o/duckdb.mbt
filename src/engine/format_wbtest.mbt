///|
/// `printf`/`format` behaviour, pinned against the libduckdb 2.0.1 oracle.
///
/// Every expected string below came from the pinned library, not from reading the
/// implementation. The cases are grouped by the rule they protect: the C-style grammar,
/// integer conversion and grouping, float layouts and rounding, the brace grammar, and the
/// refusals.

///|
/// Run `printf` and return the text, or `ERR` when it refuses.
fn fmt_test_printf(format : String, args : Array[Scalar]) -> String {
  printf_apply(format, args) catch {
    _ => "ERR"
  }
}

///|
/// Run `format` and return the text, or `ERR` when it refuses.
fn fmt_test_format(format : String, args : Array[Scalar]) -> String {
  format_apply(format, args) catch {
    _ => "ERR"
  }
}

///|
/// Run `format` and return its outcome as `ok` or the error category.
///
/// The corpus's `statement error` steps count any rejection except a refusal, so the category
/// is the part of a failure that is part of the contract: the precision cap, a negative
/// precision and a non-integer precision must all be Invalid Inputs, not refusals.
fn fmt_test_format_outcome(format : String, args : Array[Scalar]) -> String {
  let failure = try {
    ignore(format_apply(format, args))
    None
  } catch {
    error => Some(error)
  }
  match failure {
    None => "ok"
    Some(EngineError::InvalidInput(_)) => "invalid_input"
    Some(EngineError::NotSupported(..)) => "not_supported"
    Some(EngineError::Parse(..)) => "parser"
    Some(EngineError::Binder(_)) => "binder"
    Some(EngineError::Catalog(_)) => "catalog"
    Some(EngineError::Conversion(_)) => "conversion"
    Some(EngineError::Constraint(_)) => "constraint"
    Some(EngineError::Internal(_)) => "internal"
    Some(EngineError::Interrupted(_)) => "interrupted"
    Some(EngineError::Transaction(_)) => "transaction"
  }
}

///|
/// The text of a scalar result, or `ERR` when it is not one.
fn fmt_scalar_text(value : Scalar) -> String {
  match value {
    String(text) => text
    Null => "NULL"
    _ => "ERR"
  }
}

///|
/// A quiet NaN whose sign bit is stated instead of inherited from the host.
///
/// `0.0 / 0.0` is not a portable spelling of a NaN: IEEE 754 leaves the sign of the
/// invalid-operation result unspecified, and the architectures this project runs on disagree.
/// x86-64's default quiet NaN is `0xFFF8000000000000` ("real indefinite", sign bit set), while
/// AArch64's is `0x7FF8000000000000`. `printf` prints that sign bit exactly as the oracle does
/// (`printf('%F', -('nan'::DOUBLE))` is `-NAN` there, and `%08f` is `-nan0000|`), so a case that
/// pins the unsigned word has to name the bits it means rather than divide zero by zero and
/// depend on the hardware's choice.
fn fmt_test_nan(negative : Bool) -> Double {
  let bits = if negative { 0xFFF8000000000000UL } else { 0x7FF8000000000000UL }
  bits.reinterpret_as_double()
}

///|
/// The C-style grammar: literals, `%%`, width, flags, precision, and argument order.
test "format: printf grammar" {
  inspect(fmt_test_printf("hello", []), content="hello")
  inspect(fmt_test_printf("100%%", []), content="100%")
  inspect(
    fmt_test_printf("%s %02d:%02d:%02d %s", [
      Scalar::String("time"),
      Scalar::Int(12L),
      Scalar::Int(3L),
      Scalar::Int(16L),
      Scalar::String("AM"),
    ]),
    content="time 12:03:16 AM",
  )
  inspect(fmt_test_printf("%5d|", [Scalar::Int(10L)]), content="   10|")
  inspect(fmt_test_printf("%-5d|", [Scalar::Int(10L)]), content="10   |")
  inspect(fmt_test_printf("%05d", [Scalar::Int(33L)]), content="00033")
  inspect(fmt_test_printf("%+d", [Scalar::Int(33L)]), content="+33")
  inspect(fmt_test_printf("% d", [Scalar::Int(33L)]), content=" 33")
  inspect(fmt_test_printf("%05d", [Scalar::Int(-33L)]), content="-0033")
  inspect(fmt_test_printf("%.5d", [Scalar::Int(-42L)]), content="-00042")
  inspect(fmt_test_printf("%08.5d", [Scalar::Int(42L)]), content="00000042")
  inspect(fmt_test_printf("%8.5d", [Scalar::Int(42L)]), content="   00042")
  inspect(
    fmt_test_printf("%*d", [Scalar::Int(5L), Scalar::Int(10L)]),
    content="   10",
  )
  inspect(
    fmt_test_printf("%*d", [Scalar::Int(-5L), Scalar::Int(10L)]),
    content="10   ",
  )
  // `.*` takes the precision from the next argument, in the same order as `*` takes the width.
  inspect(
    fmt_test_printf("%.*f", [Scalar::Int(3L), Scalar::Double(1.5)]),
    content="1.500",
  )
  inspect(
    fmt_test_printf("%*.*f", [
      Scalar::Int(10L),
      Scalar::Int(2L),
      Scalar::Double(1.5),
    ]),
    content="      1.50",
  )
  // printf's `*` reads a negative precision as zero (measured; C would treat it as omitted and
  // fall back to the conversion's default), while format's `{:.{}}` rejects it by name.
  inspect(
    fmt_test_printf("%.*f|%.*f", [
      Scalar::Int(-1L),
      Scalar::Double(1.5),
      Scalar::Int(0L),
      Scalar::Double(2.5),
    ]),
    content="2|2",
  )
  // A BOOLEAN width/precision argument is accepted by printf's `*` (measured), even though a
  // BOOLEAN is not an integer argument in the brace grammar.
  inspect(
    fmt_test_printf("%.*f", [Scalar::Bool(true), Scalar::Double(1.5)]),
    content="1.5",
  )
  inspect(
    fmt_test_printf("%3$s", [
      Scalar::String("a"),
      Scalar::String("b"),
      Scalar::String("c"),
    ]),
    content="c",
  )
  // A trailing '%' is an error, and so is an unconsumed conversion character.
  inspect(fmt_test_printf("%", []), content="ERR")
  inspect(fmt_test_printf("%", [Scalar::Int(1L)]), content="ERR")
}

///|
/// Integer conversions: signed decimal, unsigned bases, the alternate form, and grouping.
test "format: printf integers" {
  inspect(fmt_test_printf("%d", [Scalar::Int(33L)]), content="33")
  inspect(fmt_test_printf("%d", [Scalar::Bool(true)]), content="1")
  inspect(fmt_test_printf("%d", [Scalar::Bool(false)]), content="0")
  inspect(
    fmt_test_printf("%d %x %o %#x %#o", [
      Scalar::Int(100L),
      Scalar::Int(100L),
      Scalar::Int(100L),
      Scalar::Int(100L),
      Scalar::Int(100L),
    ]),
    content="100 64 144 0x64 0144",
  )
  // A `%x` conversion is unsigned, so a negative argument prints its two's complement.
  inspect(fmt_test_printf("%x", [Scalar::Int(-1L)]), content="ffffffffffffffff")
  inspect(
    fmt_test_printf("%u", [Scalar::Int(-1L)]),
    content="18446744073709551615",
  )
  inspect(fmt_test_printf("%b", [Scalar::Int(100L)]), content="1100100")
  inspect(fmt_test_printf("%#b", [Scalar::Int(5L)]), content="0b101")
  inspect(fmt_test_printf("%#X", [Scalar::Int(255L)]), content="0XFF")
  inspect(fmt_test_printf("%#o", [Scalar::Int(0L)]), content="0")
  inspect(fmt_test_printf("%#x", [Scalar::Int(0L)]), content="0")
  // Length modifiers truncate the argument before it is formatted.
  inspect(fmt_test_printf("%hhd", [Scalar::Int(200L)]), content="-56")
  inspect(fmt_test_printf("%hd", [Scalar::Int(40000L)]), content="-25536")
  inspect(fmt_test_printf("%hhu", [Scalar::Int(200L)]), content="200")
  inspect(
    fmt_test_printf("%hhd %hd %d %lld", [
      Scalar::Int(33L),
      Scalar::Int(12L),
      Scalar::Int(40L),
      Scalar::Int(80L),
    ]),
    content="33 12 40 80",
  )
  inspect(fmt_test_printf("%Ld", [Scalar::Int(100L)]), content="100")
  // Grouping, including DuckDB's `%.d` extension: an empty precision means a dot group.
  inspect(
    fmt_test_printf("%,d", [Scalar::Int(123456789L)]),
    content="123,456,789",
  )
  inspect(
    fmt_test_printf("%,d", [Scalar::Int(-1234567L)]),
    content="-1,234,567",
  )
  inspect(
    fmt_test_printf("%_d", [Scalar::Int(123456789L)]),
    content="123_456_789",
  )
  inspect(
    fmt_test_printf("%'d", [Scalar::Int(123456789L)]),
    content="123'456'789",
  )
  inspect(
    fmt_test_printf("%.d", [Scalar::Int(123456789L)]),
    content="123.456.789",
  )
  inspect(
    fmt_test_printf("%.0d", [Scalar::Int(123456789L)]),
    content="123456789",
  )
  // A nonzero width ends the header, so a flag written after it is the conversion character.
  inspect(fmt_test_printf("%08,d", [Scalar::Int(1234L)]), content="ERR")
}

///|
/// HUGEINT keeps its 128 bits: decimal, hexadecimal, binary and grouping.
test "format: printf HUGEINT" {
  let big = @str.parse_bigint("120381902481294715712") catch {
    _ => @big.BigInt::from_int(0)
  }
  inspect(
    fmt_test_printf("%d", [Scalar::HugeInt(big)]),
    content="120381902481294715712",
  )
  let negative = @str.parse_bigint("-170141183460469231731687303715884105728") catch {
    _ => @big.BigInt::from_int(0)
  }
  inspect(
    fmt_test_printf("%d", [Scalar::HugeInt(negative)]),
    content="-170141183460469231731687303715884105728",
  )
  let minus_one = @big.BigInt::from_int(-1)
  inspect(
    fmt_test_printf("%x", [Scalar::HugeInt(minus_one)]),
    content="ffffffffffffffffffffffffffffffff",
  )
  inspect(
    fmt_test_printf("%o", [Scalar::HugeInt(minus_one)]),
    content="3777777777777777777777777777777777777777777",
  )
  inspect(
    fmt_test_printf("%b", [Scalar::HugeInt(minus_one)]),
    content="11111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111",
  )
  inspect(
    fmt_test_printf("%,d", [Scalar::HugeInt(big)]),
    content="120,381,902,481,294,715,712",
  )
  inspect(fmt_test_printf("%.d", [Scalar::HugeInt(minus_one)]), content="-1")
}

///|
/// Float layouts: fixed, exponent, general, half-to-even rounding, and sign handling.
test "format: printf floats" {
  inspect(fmt_test_printf("%f", [Scalar::Double(2.0)]), content="2.000000")
  inspect(fmt_test_printf("%e", [Scalar::Double(2.0)]), content="2.000000e+00")
  inspect(fmt_test_printf("%g", [Scalar::Double(2.0)]), content="2")
  inspect(fmt_test_printf("%.2f", [Scalar::Double(10.0)]), content="10.00")
  inspect(fmt_test_printf("%.4f", [Scalar::Double(0.5)]), content="0.5000")
  inspect(fmt_test_printf("%4.2f", [Scalar::Double(3.1416)]), content="3.14")
  inspect(fmt_test_printf("%+.0e", [Scalar::Double(3.1416)]), content="+3e+00")
  inspect(
    fmt_test_printf("%E", [Scalar::Double(3.1416)]),
    content="3.141600E+00",
  )
  // Round half to even on the exact binary value.
  inspect(fmt_test_printf("%.0f", [Scalar::Double(2.5)]), content="2")
  inspect(fmt_test_printf("%.0f", [Scalar::Double(3.5)]), content="4")
  inspect(fmt_test_printf("%.0f", [Scalar::Double(0.5)]), content="0")
  inspect(fmt_test_printf("%.0f", [Scalar::Double(-0.5)]), content="-0")
  // The exact decimal expansion, not an approximation through the shortest text.
  inspect(
    fmt_test_printf("%.20f", [Scalar::Double(0.1)]),
    content="0.10000000000000000555",
  )
  inspect(
    fmt_test_printf("%.17g", [Scalar::Double(0.1)]),
    content="0.10000000000000001",
  )
  inspect(
    fmt_test_printf("%g", [Scalar::Double(1234567890.0)]),
    content="1.23457e+09",
  )
  inspect(
    fmt_test_printf("%.10g", [Scalar::Double(1234567890.0)]),
    content="1234567890",
  )
  inspect(
    fmt_test_printf("%08.3f", [Scalar::Double(3.14159)]),
    content="0003.142",
  )
  inspect(
    fmt_test_printf("%+08.3f", [Scalar::Double(3.14159)]),
    content="+003.142",
  )
  inspect(
    fmt_test_printf("%08.3f", [Scalar::Double(-3.14159)]),
    content="-003.142",
  )
  inspect(fmt_test_printf("%#.0f", [Scalar::Double(1.0)]), content="1.")
  inspect(fmt_test_printf("%#g", [Scalar::Double(3.0)]), content="3.00000")
  inspect(fmt_test_printf("%f", [Scalar::Double(0.0)]), content="0.000000")
  inspect(fmt_test_printf("%e", [Scalar::Double(0.0)]), content="0.000000e+00")
  inspect(fmt_test_printf("%g", [Scalar::Double(0.0)]), content="0")
  inspect(fmt_test_printf("%f", [Scalar::Double(1.0 / 0.0)]), content="inf")
  inspect(
    fmt_test_printf("%F", [Scalar::Double(fmt_test_nan(false))]),
    content="NAN",
  )
  // A DECIMAL is cast to DOUBLE first, exactly as the oracle resolves the argument.
  inspect(
    fmt_test_printf("%.3f", [Scalar::Decimal(@big.BigInt::from_int(1234), 3)]),
    content="1.234",
  )
  // A grouped integer conversion ignores the conversion character.
  inspect(fmt_test_printf("%,.3g", [Scalar::Int(-5L)]), content="-005")
  inspect(fmt_test_printf("%,.0a", [Scalar::Int(-5L)]), content="-5")
  // The thousand separator also switches the decimal point away from '.'.
  inspect(
    fmt_test_printf("%,.3f", [Scalar::Double(123456.789)]),
    content="123,456.789",
  )
  inspect(fmt_test_printf("%c", [Scalar::Int(65L)]), content="A")
  inspect(fmt_test_printf("%c", [Scalar::Int(321L)]), content="A")
  inspect(fmt_test_printf("%5c|", [Scalar::Int(65L)]), content="    A|")
  // A single byte above 0x7F is not valid UTF-8, so `%c` refuses it.
  inspect(fmt_test_printf("%c", [Scalar::Int(255L)]), content="ERR")
}

///|
/// Padding around values that are not finite, and around strings.
test "format: non-finite and string padding" {
  // A non-finite value is padded before fmt adjusts alignment, so a zero flag pads on the
  // right rather than between a sign and the word.
  inspect(
    fmt_test_printf("%8f|", [Scalar::Double(1.0 / 0.0)]),
    content="     inf|",
  )
  inspect(
    fmt_test_printf("%-8f|", [Scalar::Double(1.0 / 0.0)]),
    content="inf     |",
  )
  inspect(
    fmt_test_printf("%08f|", [Scalar::Double(fmt_test_nan(false))]),
    content="nan00000|",
  )
  inspect(
    fmt_test_printf("%+8f|", [Scalar::Double(1.0 / 0.0)]),
    content="    +inf|",
  )
  inspect(
    fmt_test_format("{:8}|", [Scalar::Double(1.0 / 0.0)]),
    content="inf     |",
  )
  inspect(
    fmt_test_format("{:>8}|", [Scalar::Double(1.0 / 0.0)]),
    content="     inf|",
  )
  inspect(
    fmt_test_format("{:08}|", [Scalar::Double(fmt_test_nan(false))]),
    content="nan00000|",
  )
  // A NaN keeps its sign bit, and the sign is written first: `-nan` is then padded with the
  // fill, so a `0` flag puts the zeros after the word rather than after the sign. Every
  // expected string here is the oracle's answer to the same bit pattern.
  inspect(
    fmt_test_printf("%F", [Scalar::Double(fmt_test_nan(true))]),
    content="-NAN",
  )
  inspect(
    fmt_test_printf("%08f|", [Scalar::Double(fmt_test_nan(true))]),
    content="-nan0000|",
  )
  inspect(
    fmt_test_printf("%+8f|", [Scalar::Double(fmt_test_nan(true))]),
    content="    -nan|",
  )
  inspect(
    fmt_test_format("{:08}|", [Scalar::Double(fmt_test_nan(true))]),
    content="-nan0000|",
  )
  // Strings right-align in printf and left-align in format; precision truncates by code
  // point.
  inspect(fmt_test_printf("%5s", [Scalar::String("a")]), content="    a")
  inspect(fmt_test_printf("%-5s|", [Scalar::String("a")]), content="a    |")
  inspect(fmt_test_printf("%.0s|", [Scalar::String("abc")]), content="|")
  inspect(fmt_test_format("{:.0s}|", [Scalar::String("abc")]), content="|")
  inspect(
    fmt_test_format("{:5.1s}|", [Scalar::String("abc")]),
    content="a    |",
  )
  // A FLOAT argument is widened to DOUBLE before formatting, exactly as the oracle resolves
  // it, so the digits are the double's, not the float's own shortest text.
  inspect(
    fmt_test_printf("%.10f", [Scalar::Float(0.1F)]),
    content="0.1000000015",
  )
  inspect(
    fmt_test_printf("%.17g", [Scalar::Double(1.0 / 3.0)]),
    content="0.33333333333333331",
  )
  // The locale conversions `L`, `l` and `n` keep the general layout with a default precision
  // of six significant digits.
  inspect(fmt_test_format("{:L}", [Scalar::Double(1.0e20)]), content="1e+20")
  inspect(fmt_test_format("{:.0L}", [Scalar::Double(5.0)]), content="5")
  inspect(fmt_test_printf("%Lf", [Scalar::Double(3.5)]), content="3.500000")
}

///|
/// Width and precision count Unicode code points, not bytes and not UTF-16 units.
test "format: multi-byte width and precision" {
  // `a🦆` is two code points, so a width of five pads with three spaces.
  inspect(
    fmt_test_printf("%5s|", [Scalar::String("a🦆")]),
    content="   a🦆|",
  )
  inspect(
    fmt_test_printf("%-5s|", [Scalar::String("a🦆")]),
    content="a🦆   |",
  )
  inspect(fmt_test_printf("%5s|", [Scalar::String("éé")]), content="   éé|")
  // A precision of one keeps one code point, not one byte.
  inspect(fmt_test_printf("%.1s", [Scalar::String("🦆ab")]), content="🦆")
  inspect(
    fmt_test_printf("%.2s|", [Scalar::String("🦆ab")]),
    content="🦆a|",
  )
  inspect(
    fmt_test_format("{:5}|", [Scalar::String("a🦆")]),
    content="a🦆   |",
  )
  inspect(
    fmt_test_format("{:.1s}|", [Scalar::String("🦆ab")]),
    content="🦆|",
  )
}

///|
/// The brace grammar: automatic and manual indexes, escaping, and the specifier forms.
test "format: brace grammar" {
  inspect(fmt_test_format("hello", []), content="hello")
  inspect(
    fmt_test_format("{}: {}", [Scalar::String("hello"), Scalar::String("world")]),
    content="hello: world",
  )
  // DATE and TIMESTAMP become VARCHAR, so `{}` prints their display text.
  inspect(
    fmt_test_format("{} = {}", [
      Scalar::Date(8035),
      Scalar::Timestamp(694267260000000L),
    ]),
    content="1992-01-01 = 1992-01-01 12:01:00",
  )
  inspect(
    fmt_test_format("{1} {1} {0} {0}", [Scalar::Int(1L), Scalar::Int(2L)]),
    content="2 2 1 1",
  )
  inspect(fmt_test_format("{{}}", []), content="{}")
  inspect(fmt_test_format("{:04d}", [Scalar::Int(33L)]), content="0033")
  inspect(fmt_test_format("{:10d}", [Scalar::Int(1992L)]), content="      1992")
  inspect(
    fmt_test_format("{} + {} = {}", [
      Scalar::Int(3L),
      Scalar::Int(5L),
      Scalar::Int(8L),
    ]),
    content="3 + 5 = 8",
  )
  inspect(
    fmt_test_format("{} {} ", [Scalar::Bool(true), Scalar::Bool(false)]),
    content="true false ",
  )
  inspect(fmt_test_format("{:x}", [Scalar::Int(123456789L)]), content="75bcd15")
  inspect(
    fmt_test_format("{:b}", [Scalar::Int(123456789L)]),
    content="111010110111100110100010101",
  )
  inspect(
    fmt_test_format("{:d}", [Scalar::Int(123456789L)]),
    content="123456789",
  )
  inspect(
    fmt_test_format("{:,}", [Scalar::Int(123456789L)]),
    content="123,456,789",
  )
  inspect(
    fmt_test_format("{:_}", [Scalar::Int(123456789L)]),
    content="123_456_789",
  )
  inspect(
    fmt_test_format("{:''}", [Scalar::Int(123456789L)]),
    content="123'456'789",
  )
  inspect(
    fmt_test_format("{:t }", [Scalar::Int(123456789L)]),
    content="123 456 789",
  )
  inspect(
    fmt_test_format("{:t|}", [Scalar::Int(123456789L)]),
    content="123|456|789",
  )
  inspect(
    fmt_test_format("{:tss}", [Scalar::Int(123456789L)]),
    content="123s456s789",
  )
  inspect(
    fmt_test_format("{:,}", [Scalar::Double(123456789.123)]),
    content="123,456,789.123",
  )
  inspect(
    fmt_test_format("{:10s}|", [Scalar::String("hi")]),
    content="hi        |",
  )
  inspect(fmt_test_format("{:5s}|", [Scalar::String("ab")]), content="ab   |")
  inspect(fmt_test_format("{:5}", [Scalar::Int(33L)]), content="   33")
  inspect(fmt_test_format("{:05}", [Scalar::Int(33L)]), content="00033")
  inspect(fmt_test_format("{:=+5d}|", [Scalar::Int(42L)]), content="+  42|")
  // The no-type precision is a significant-digit count, and zero writes one per precision.
  inspect(
    fmt_test_format("{:.2}", [Scalar::Double(0.00023404094995959)]),
    content="0.00023",
  )
  inspect(fmt_test_format("{:.3}", [Scalar::Double(0.0)]), content="0.00")
  inspect(fmt_test_format("{:.2}", [Scalar::Double(0.0)]), content="0.0")
  inspect(fmt_test_format("{:.0}", [Scalar::Double(0.0)]), content="0")
  inspect(
    fmt_test_format("{:.3f}", [Scalar::Decimal(@big.BigInt::from_int(1234), 3)]),
    content="1.234",
  )
  inspect(fmt_test_format("{:.3}", [Scalar::Double(1.5)]), content="1.50")
  inspect(
    fmt_test_format("{:.2e}", [Scalar::Double(1234.5)]),
    content="1.23e+03",
  )
  inspect(
    fmt_test_format("{:.3g}", [Scalar::Double(0.00023404094995959)]),
    content="0.000234",
  )
  inspect(
    fmt_test_format("{:L}", [Scalar::Int(123456789L)]),
    content="123456789",
  )
  inspect(
    fmt_test_format("{0:d} {0:L}", [Scalar::Int(123456789L)]),
    content="123456789 123456789",
  )
}

///|
/// The refusals: unknown conversions, wrong types, bad indexes, and malformed strings.
test "format: refusals" {
  inspect(fmt_test_format("{:q}", [Scalar::Int(1L)]), content="ERR")
  inspect(fmt_test_format("{:s}", [Scalar::Int(42L)]), content="ERR")
  inspect(fmt_test_format("{:d}", [Scalar::String("hello")]), content="ERR")
  inspect(fmt_test_format("{:u}", [Scalar::Int(5L)]), content="ERR")
  inspect(fmt_test_format("{}", []), content="ERR")
  inspect(fmt_test_format("{1}", [Scalar::Int(7L)]), content="ERR")
  inspect(fmt_test_format("{01}", [Scalar::Int(7L)]), content="ERR")
  inspect(fmt_test_format("{L}", [Scalar::Int(7L)]), content="ERR")
  inspect(fmt_test_format("{:t}", [Scalar::Int(123456789L)]), content="ERR")
  inspect(fmt_test_format("{:.3d}", [Scalar::Int(42L)]), content="ERR")
  inspect(fmt_test_format("{:.2}", [Scalar::Bool(true)]), content="ERR")
  inspect(fmt_test_format("{:05s}", [Scalar::String("ab")]), content="ERR")
  inspect(fmt_test_format("{} {0}", [Scalar::Int(1L)]), content="ERR")
  inspect(fmt_test_format("{:+}", [Scalar::Bool(true)]), content="ERR")
  inspect(fmt_test_printf("%s", [Scalar::Int(42L)]), content="ERR")
  inspect(fmt_test_printf("%d", [Scalar::String("hello")]), content="ERR")
  inspect(fmt_test_printf("%q", [Scalar::Int(1L)]), content="ERR")
  inspect(fmt_test_printf("%s", []), content="ERR")
  inspect(fmt_test_printf("%s %s", [Scalar::String("hello")]), content="ERR")
  inspect(fmt_test_printf("%d", [Scalar::Double(3.5)]), content="ERR")
  inspect(fmt_test_printf("%f", [Scalar::Int(1L)]), content="ERR")
  // Excess arguments are ignored, exactly as DuckDB ignores them.
  inspect(
    fmt_test_printf("%s", [Scalar::String("hello"), Scalar::String("world")]),
    content="hello",
  )
  inspect(
    fmt_test_format("{}", [Scalar::String("hello"), Scalar::String("world")]),
    content="hello",
  )
}

///|
/// A dynamic precision: the value argument is taken first, the precision argument second.
///
/// fmt shares one argument cursor between a replacement field and its specifier, so
/// `format('{:.{}f}', 1.5, 3)` reads the value from argument 0 and the precision from
/// argument 1, and the next `{}` continues at argument 2. The inner braces are consumed with
/// their own closing `}`, which is why `{:.{}}f` is precision 3 followed by a literal `f`.
test "format: dynamic precision" {
  inspect(
    fmt_test_format("{:.{}f}", [Scalar::Double(1.5), Scalar::Int(3L)]),
    content="1.500",
  )
  inspect(
    fmt_test_format("{:.{}f}", [Scalar::Double(1.5), Scalar::Int(0L)]),
    content="2",
  )
  inspect(
    fmt_test_format("{:.{}e}", [Scalar::Double(1.5), Scalar::Int(3L)]),
    content="1.500e+00",
  )
  // A precision on a string argument truncates by code point, exactly as a static one does.
  inspect(
    fmt_test_format("{:.{}}", [Scalar::String("hello"), Scalar::Int(3L)]),
    content="hel",
  )
  inspect(
    fmt_test_format("{0:.{1}f}", [Scalar::Double(1.5), Scalar::Int(3L)]),
    content="1.500",
  )
  // The precision argument advances the shared cursor, so the next `{}` is argument 2.
  inspect(
    fmt_test_format("{:.{}f} {}", [
      Scalar::Double(1.5),
      Scalar::Int(3L),
      Scalar::Int(4L),
    ]),
    content="1.500 4",
  )
  inspect(
    fmt_test_format("{:.{}}f", [Scalar::Double(1.5), Scalar::Int(3L)]),
    content="1.50f",
  )
  // A HUGEINT is an integer argument too, so it works inside the `int` range.
  inspect(
    fmt_test_format("{:.{}f}", [
      Scalar::Double(1.5),
      Scalar::HugeInt(@big.BigInt::from_int(3)),
    ]),
    content="1.500",
  )
}

///|
/// The 1,000,000 precision cap, and every way a dynamic precision can be rejected.
///
/// The cap is on the precision the specifier names, before an exponent layout adds its own
/// leading digit (`%.1000000e` is accepted, `%.1000001e` is the error), and it is float-only:
/// an integer precision only zero-pads and a string precision only truncates. Every rejection
/// below is an Invalid Input, which is what lets the corpus's `statement error` steps count
/// them as rejections instead of refusals.
test "format: dynamic precision cap" {
  let capped = fmt_test_format("{:.{}f}", [
    Scalar::Double(1.5),
    Scalar::Int(1000000L),
  ])
  // 1.5 at one million decimals is "1." plus one million digits.
  inspect(capped.length(), content="1000002")
  inspect(
    fmt_test_format_outcome("{:.{}f}", [
      Scalar::Double(1.5),
      Scalar::Int(1000000L),
    ]),
    content="ok",
  )
  inspect(
    fmt_test_format_outcome("{:.{}f}", [
      Scalar::Double(1.5),
      Scalar::Int(1000001L),
    ]),
    content="invalid_input",
  )
  inspect(
    fmt_test_format_outcome("{:.{}f}", [
      Scalar::Double(1.5),
      Scalar::Int(200000000L),
    ]),
    content="invalid_input",
  )
  // The static forms share the same cap and the same boundary.
  inspect(
    fmt_test_format_outcome("{:.1000001f}", [Scalar::Double(1.5)]),
    content="invalid_input",
  )
  inspect(fmt_test_printf("%.1000001f", [Scalar::Double(1.5)]), content="ERR")
  // The same boundary through printf's `*` precision: 1000000 fits, 1000001 does not.
  inspect(
    fmt_test_printf("%.*f", [Scalar::Int(1000000L), Scalar::Double(1.5)]).length(),
    content="1000002",
  )
  inspect(
    fmt_test_printf("%.*f", [Scalar::Int(1000001L), Scalar::Double(1.5)]),
    content="ERR",
  )
  inspect(
    fmt_test_printf("%.*f", [Scalar::Int(200000000L), Scalar::Double(1.5)]),
    content="ERR",
  )
  inspect(
    fmt_test_printf("%.1000000e", [Scalar::Double(1.5)]).length(),
    content="1000006",
  )
  inspect(fmt_test_printf("%.1000001e", [Scalar::Double(1.5)]), content="ERR")
  // Only a float precision is capped: an integer precision zero-pads, a string one truncates.
  inspect(
    fmt_test_printf("%.1000001d", [Scalar::Int(5L)]).length(),
    content="1000001",
  )
  inspect(fmt_test_printf("%.1000001s", [Scalar::String("abc")]), content="abc")
  // A negative dynamic precision is a rejection in the brace grammar, while printf's `*`
  // reads it as zero. See the printf grammar test for the `*` side.
  inspect(
    fmt_test_format_outcome("{:.{}f}", [Scalar::Double(1.5), Scalar::Int(-1L)]),
    content="invalid_input",
  )
  // A dynamic precision must be an integer argument. BOOLEAN, DOUBLE and VARCHAR are not,
  // even though printf's `*` accepts a BOOLEAN.
  inspect(
    fmt_test_format_outcome("{:.{}f}", [Scalar::Double(1.5), Scalar::Bool(true)]),
    content="invalid_input",
  )
  inspect(
    fmt_test_format_outcome("{:.{}f}", [
      Scalar::Double(1.5),
      Scalar::Double(3.9),
    ]),
    content="invalid_input",
  )
  inspect(
    fmt_test_format_outcome("{:.{}f}", [
      Scalar::Double(1.5),
      Scalar::String("3"),
    ]),
    content="invalid_input",
  )
  // A value that does not fit fmt's `int` is too big rather than a wrapped precision.
  inspect(
    fmt_test_format_outcome("{:.{}f}", [
      Scalar::Double(1.5),
      Scalar::Int(2147483648L),
    ]),
    content="invalid_input",
  )
  // A missing precision argument, a mixed indexing style, and a malformed id.
  inspect(
    fmt_test_format_outcome("{:.{}f}", [Scalar::Double(1.5)]),
    content="invalid_input",
  )
  inspect(
    fmt_test_format_outcome("{:.{1}f}", [Scalar::Double(1.5), Scalar::Int(3L)]),
    content="invalid_input",
  )
  inspect(
    fmt_test_format_outcome("{1:.{}f}", [Scalar::Double(1.5), Scalar::Int(3L)]),
    content="invalid_input",
  )
  inspect(
    fmt_test_format_outcome("{:.{01}f}", [Scalar::Double(1.5), Scalar::Int(3L)]),
    content="invalid_input",
  )
  // The dynamic width stays refused by name: it is a separate grammar path whose negative
  // width and argument-order rules have not been measured here.
  inspect(
    fmt_test_format_outcome("{:{}d}", [Scalar::Int(5L), Scalar::Int(3L)]),
    content="not_supported",
  )
}

///|
/// The registry path: NULL propagation and the argument coercion `PrintfResolveTypes` does.
test "format: registry coercion and NULL" {
  // A NULL format string or a NULL argument makes the whole value NULL, which is why
  // `format('{}', NULL)` is SQL NULL rather than the text "NULL".
  inspect(
    scalar_apply_typed("printf", [Scalar::String("%s"), Scalar::Null], Varchar).is_null(),
    content="true",
  )
  inspect(
    scalar_apply_typed("format", [Scalar::String("{}"), Scalar::Null], Varchar).is_null(),
    content="true",
  )
  inspect(
    scalar_apply_typed("printf", [Scalar::Null], Varchar).is_null(),
    content="true",
  )
  // DATE and TIMESTAMP become VARCHAR before formatting.
  inspect(
    fmt_scalar_text(
      scalar_apply_typed(
        "printf",
        [Scalar::String("%s"), Scalar::Date(8035)],
        Varchar,
      ),
    ),
    content="1992-01-01",
  )
  inspect(
    fmt_scalar_text(
      scalar_apply_typed(
        "format",
        [
          Scalar::String("{} {} = {}"),
          Scalar::Date(8035),
          Scalar::Int(1L),
          Scalar::Bool(true),
        ],
        Varchar,
      ),
    ),
    content="1992-01-01 1 = true",
  )
}
