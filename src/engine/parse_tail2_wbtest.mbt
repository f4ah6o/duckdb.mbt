///|
/// The small grammar gaps at the tail of the parse buckets: DuckDB's width-numbered integer
/// aliases, schema-qualified type names, non-ASCII unquoted identifiers, `=>` named arguments,
/// `values` as a column reference, and the `WITHIN GROUP` ordered-set spelling.
///
/// Every expected string below was measured on libduckdb 2.0.0 through the CLI (the corpus was
/// recorded on 2.0.1 and is the judged authority for the cases it contains); the error
/// CATEGORY, not the message, is what the differential harness compares, so rejections are
/// pinned by category.

///|
/// INT32 and INT64 are INTEGER and BIGINT. The neighbour spellings keep their own types:
/// INT8 is BIGINT and INT16 is HUGEINT, so the width numbers are not a uniform shift.
test "parse tail2: INT32/INT64 type aliases" {
  let db = Database::new()
  inspect(
    list_run(db, "SELECT typeof(NULL::INT32), typeof(NULL::INT64)"),
    content="INTEGER | BIGINT",
  )
  inspect(
    list_run(db, "SELECT typeof(NULL::INT8), typeof(NULL::INT16)"),
    content="BIGINT | HUGEINT",
  )
  inspect(list_run(db, "SELECT NULL::INT32"), content="NULL")
}

///|
/// A qualified type name resolves its LAST component as the built-in type. DuckDB's catalog
/// lookup accepts the main/temp schemas and the memory catalog's main schema; anything else is
/// a Catalog Error, not a syntax error, because the SQL itself is valid DuckDB.
test "parse tail2: schema-qualified type names" {
  let db = Database::new()
  inspect(
    list_run(
      db, "SELECT 'abc'::main.text, 'abc'::main.char, 'abc'::memory.text, 'abc'::temp.text",
    ),
    content="abc | abc | abc | abc",
  )
  inspect(
    list_run(db, "SELECT typeof(cast(1 as main.decimal(4,1)))"),
    content="DECIMAL(4,1)",
  )
  inspect(
    list_run(db, "SELECT typeof(cast(1 as main.integer))"),
    content="INTEGER",
  )
  inspect(list_run(db, "SELECT 'abc'::memory.main.text"), content="abc")
  // A type name under a schema/catalog that does not hold it is DuckDB's Catalog Error:
  // "Type with name text does not exist!" for pg_catalog.text, and a missing-schema error for
  // a deeper path.
  inspect(
    list_run(db, "SELECT 'abc'::pg_catalog.text"),
    content="ERROR[catalog]",
  )
  inspect(
    list_run(db, "SELECT cast(1 as memory.main.bla.text)"),
    content="ERROR[catalog]",
  )
  inspect(list_run(db, "SELECT 'abc'::scratch.text"), content="ERROR[catalog]")
  // Only a dotted name changes the rule: a bare unknown word is still a parse error.
  inspect(list_run(db, "SELECT 'abc'::not_a_type"), content="ERROR[parser]")
}

///|
/// DuckDB's lexer treats every non-ASCII character as an identifier character, which is why the
/// corpus's STRUCT(🦆 VARCHAR, 🦤 VARCHAR) parses. The identifiers are ordinary names, so they
/// can also be aliases and struct field names.
test "parse tail2: non-ASCII unquoted identifiers" {
  let db = Database::new()
  inspect(
    list_run(
      db, "SELECT '{🦆: Quack, 🦤: ....}'::STRUCT(🦆 VARCHAR, 🦤 VARCHAR)",
    ),
    content="{'🦆': Quack, '🦤': ....}",
  )
  inspect(list_run(db, "SELECT 1 AS 🦆"), content="1")
  inspect(
    list_run(db, "SELECT typeof(cast('x' as STRUCT(🦆 VARCHAR)))"),
    content="STRUCT(🦆 VARCHAR)",
  )
}

///|
/// `=>` is the other spelling of `:=`. Both name a function parameter, including struct_pack's
/// field names, which are DATA rather than parameters.
test "parse tail2: => named-argument spelling" {
  let db = Database::new()
  inspect(
    list_run(
      db, "SELECT struct_pack(key_A=>'42'::double, key_B=>'DuckDB'::string)",
    ),
    content="{'key_A': 42.0, 'key_B': DuckDB}",
  )
  // The two spellings agree exactly.
  inspect(
    list_run(
      db, "SELECT struct_pack(a := 1, b := 2) = struct_pack(a => 1, b => 2)",
    ),
    content="true",
  )
  // It is a named-argument separator only: a positional use is still a parse error.
  inspect(list_run(db, "SELECT 1 => 2"), content="ERROR[parser]")
}

///|
/// `values` is a statement keyword but not a reserved identifier: DuckDB accepts it as a column
/// reference, and the corpus reads a column named `values` through `t(values)`.
test "parse tail2: values as a column reference" {
  let db = Database::new()
  inspect(
    list_run(db, "SELECT values FROM (VALUES (1)) t(values)"),
    content="1",
  )
  inspect(list_run(db, "SELECT 1 AS values"), content="1")
  inspect(list_run(db, "SELECT values"), content="ERROR[binder]")
}

///|
/// `mode() WITHIN GROUP (ORDER BY x)` is the ordered-set spelling of MODE(x): the sort
/// expression is the aggregated value. DuckDB's rejections for the neighbouring spellings are
/// kept as rejections, and the ordered-set aggregates this engine does not implement are
/// refused BY NAME instead of becoming a phantom parser rejection.
test "parse tail2: WITHIN GROUP ordered-set aggregates" {
  let db = Database::new()
  inspect(
    list_run(
      db, "SELECT mode() WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (1), (2)) t(x)",
    ),
    content="1",
  )
  inspect(
    list_run(
      db, "SELECT mode() WITHIN GROUP (ORDER BY x) FILTER (WHERE x > 1) FROM (VALUES (1), (1), (2)) t(x)",
    ),
    content="2",
  )
  // Two sort keys are DuckDB's own Parser error.
  inspect(
    list_run(
      db, "SELECT mode() WITHIN GROUP (ORDER BY x, x DESC) FROM (VALUES (1)) t(x)",
    ),
    content="ERROR[parser]",
  )
  // Only ordered-set aggregate names take the spelling; COUNT does not.
  inspect(
    list_run(
      db, "SELECT count() WITHIN GROUP (ORDER BY x) FROM (VALUES (1)) t(x)",
    ),
    content="ERROR[parser]",
  )
  // A direct argument is not allowed in the ordered-set spelling.
  inspect(
    list_run(
      db, "SELECT mode(x) WITHIN GROUP (ORDER BY x) FROM (VALUES (1)) t(x)",
    ),
    content="ERROR[parser]",
  )
  // `percentile_cont(fraction)` is the one other ordered-set aggregate this engine implements:
  // the ORDER BY expression is the aggregated value, so (1), (2) at 0.5 interpolates to 1.5.
  // Its fraction-list form (pinned in quantile_wbtest.mbt) parses to the LIST-returning
  // aggregate, and `percentile_disc` shares the same clause.
  inspect(
    list_run(
      db, "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (2)) t(x)",
    ),
    content="1.5",
  )
  // The ordered-set spelling keeps the clause's direction: 0.5 over (1), (2) is 1.5 either
  // way, but 0.0 DESC picks the greatest value, which a sort-blind implementation would miss.
  inspect(
    list_run(
      db, "SELECT percentile_cont(0.0) WITHIN GROUP (ORDER BY x DESC) FROM (VALUES (1), (2)) t(x)",
    ),
    content="2",
  )
  inspect(
    list_run(
      db, "SELECT percentile_cont([0.5]) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (2)) t(x)",
    ),
    content="[1.5]",
  )
  inspect(
    list_run(
      db, "SELECT duck(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1)) t(x)",
    ),
    content="ERROR[parser]",
  )
}

///|
/// A leading-dot numeric literal is DuckDB's own spelling: `.5` is DECIMAL(1,1) because the
/// leading zero is not written and so cannot be counted in the width, while `0.5` is
/// DECIMAL(2,1). Measured on 2.0.0. The lexer accepts it only where a number can start, so a
/// `.` field access is unaffected.
test "parse tail2: leading-dot numeric literals" {
  let db = Database::new()
  inspect(
    list_run(db, "SELECT typeof(.5), .5, typeof(.25), .25"),
    content="DECIMAL(1,1) | 0.5 | DECIMAL(2,2) | 0.25",
  )
  inspect(
    list_run(db, "SELECT typeof(.5 + .5), .5 + .5"),
    content="DECIMAL(2,1) | 1.0",
  )
}

///|
/// `histogram_values`'s nice-rounding flag follows the SPELLING of the technique, measured on
/// 2.0.0: the implicit default rounds the boundaries, while an explicit
/// `technique := 'equi-width'` does not. Both shapes are in the corpus.
test "parse tail2: histogram technique decides nice rounding" {
  let db = Database::new()
  inspect(list_run(db, "create table integers(i int)"), content="(no rows)")
  inspect(list_run(db, "insert into integers values (42)"), content="(no rows)")
  inspect(list_run(db, "insert into integers values (84)"), content="(no rows)")
  inspect(
    list_run(db, "INSERT INTO integers FROM range(127)"),
    content="(no rows)",
  )
  // Explicit technique: the raw equi-width bins.
  inspect(
    list_run(
      db, "SELECT * FROM histogram_values(integers, i, bin_count => 10, technique => 'equi-width')",
    ),
    content="12 | 13\n25 | 13\n37 | 12\n50 | 14\n63 | 13\n75 | 12\n88 | 14\n100 | 12\n113 | 13\n126 | 13",
  )
  // Implicit technique: the nice-rounded bins.
  inspect(
    list_run(db, "SELECT * FROM histogram_values(integers, i, bin_count := 10)"),
    content="10 | 11\n20 | 10\n30 | 10\n40 | 10\n50 | 11\n60 | 10\n70 | 10\n80 | 10\n90 | 11\n100 | 10\n110 | 10\n120 | 10\n130 | 6",
  )
}

///|
/// TIME and TIMETZ also accept a date or timestamp string and keep its time part; a written
/// zone rebases TIMETZ onto the session zone (fixed UTC here). The bare clock spellings keep
/// their own rule, and infinity is not a time.
test "parse tail2: TIME/TIMETZ from a datetime string" {
  let db = Database::new()
  inspect(list_run(db, "SELECT cast('2026-01-01' as TIME)"), content="00:00:00")
  inspect(
    list_run(db, "SELECT cast('2026-01-01 12:34:56' as TIME)"),
    content="12:34:56",
  )
  inspect(
    list_run(db, "SELECT cast('2026-01-01 12:34:56+05' as TIME)"),
    content="12:34:56",
  )
  inspect(
    list_run(db, "SELECT cast('2026-01-01 00:00:00.123456' as TIME)"),
    content="00:00:00.123456",
  )
  inspect(
    list_run(db, "SELECT cast('2026-01-01' as TIMETZ)"),
    content="00:00:00+00",
  )
  inspect(
    list_run(db, "SELECT cast('2026-01-01 12:34:56+05' as TIMETZ)"),
    content="07:34:56+00",
  )
  // The bare clock spelling is unchanged, including its written offset.
  inspect(
    list_run(db, "SELECT cast('12:34:56+05' as TIMETZ)"),
    content="12:34:56+05",
  )
  // Infinity and non-temporal text stay Conversion errors.
  inspect(
    list_run(db, "SELECT cast('infinity' as TIME)"),
    content="ERROR[conversion]",
  )
  inspect(
    list_run(db, "SELECT cast('notatime' as TIME)"),
    content="ERROR[conversion]",
  )
}
