///|
/// One row of `duckdb_types()`, DuckDB's catalogue of type metadata: a type NAME together with
/// one constructor SIGNATURE.
///
/// A type can appear more than once: DuckDB registers a bare entry and one entry per parameter
/// list it can take (`decimal` is both `[]`/`[]` and `[width, scale]`/`[UTINYINT, UTINYINT]`).
/// The columns that are the same on every built-in row -- `comment` (NULL), `tags` (`{}`),
/// `internal` (true), `extension_name` (NULL) and `labels` (NULL) -- are not carried here; the
/// relation builder fills them from the single measurement.
priv struct DuckdbTypeEntry {
  name : String
  size : Int64?
  logical_type : String
  category : String?
  parameters : Array[String]
  parameter_types : Array[String]
  varargs : String?
}

///|
/// The engine's type catalogue, measured row by row on the pinned DuckDB 2.0.1 oracle
/// (`/tmp/ddlib/2.0.1/libduckdb.dylib`, via the C API):
///
///     SELECT type_name, type_size, logical_type, type_category, parameters,
///            parameter_types, varargs
///       FROM duckdb_types() WHERE database_name = 'memory';
///
/// The row set is the corpus's three names (`decimal`, `struct`, `integer`) plus every type this
/// engine has a `LogicalType` for, in DuckDB's own spelling, with each constructor signature
/// DuckDB registers. It is the `memory` catalogue's rows: this engine is a single in-memory
/// database with one `main` schema, so it has no `system` or `temp` catalogue to duplicate them
/// into.
///
/// Omitted, deliberately and reported rather than approximated:
///   * ALIAS spellings (`INT`, `INT4`, `TEXT`, `DEC`, `NUMERIC`, ...). They name the same
///     `LogicalType`, and listing them would claim this engine keeps DuckDB's alias catalogue.
///   * Types this engine does not model: `JSON`, `GEOMETRY`, `UNION`, `TYPE` (and
///     `PARQUET_VARIANT`, which only the extension-loaded 2.0.1 system catalogue has). A
///     `WHERE type_name = 'geometry'` therefore answers no rows where DuckDB answers rows; the
///     engine refuses those type names by name elsewhere, so the catalogue does not pretend to
///     have them.
///   * `AGGREGATE_STATE` and `UNKNOWN` have no `duckdb_types()` row on the oracle either.
///
/// Every field was measured twice -- on 2.0.0 and on 2.0.1 -- and none of the values below
/// differ between the two releases.
let duckdb_type_entries : Array[DuckdbTypeEntry] = [
  {
    name: "array",
    size: Some(0L),
    logical_type: "ARRAY",
    category: Some("COMPOSITE"),
    parameters: ["child", "size"],
    parameter_types: ["TYPE", "BIGINT"],
    varargs: None,
  },
  {
    name: "bigint",
    size: Some(8L),
    logical_type: "BIGINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "bignum",
    size: Some(16L),
    logical_type: "BIGNUM",
    category: None,
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "bit",
    size: Some(16L),
    logical_type: "BIT",
    category: None,
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "bit",
    size: Some(16L),
    logical_type: "BIT",
    category: None,
    parameters: ["length"],
    parameter_types: ["BIGINT"],
    varargs: None,
  },
  {
    name: "blob",
    size: Some(16L),
    logical_type: "BLOB",
    category: None,
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "boolean",
    size: Some(1L),
    logical_type: "BOOLEAN",
    category: Some("BOOLEAN"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "date",
    size: Some(4L),
    logical_type: "DATE",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "decimal",
    size: None,
    logical_type: "DECIMAL",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "decimal",
    size: None,
    logical_type: "DECIMAL",
    category: Some("NUMERIC"),
    parameters: ["width", "scale"],
    parameter_types: ["UTINYINT", "UTINYINT"],
    varargs: None,
  },
  {
    name: "double",
    size: Some(8L),
    logical_type: "DOUBLE",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "enum",
    size: None,
    logical_type: "ENUM",
    category: None,
    parameters: [],
    parameter_types: [],
    varargs: Some("VARCHAR"),
  },
  {
    name: "float",
    size: Some(4L),
    logical_type: "FLOAT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "float",
    size: Some(4L),
    logical_type: "FLOAT",
    category: Some("NUMERIC"),
    parameters: ["precision"],
    parameter_types: ["BIGINT"],
    varargs: None,
  },
  {
    name: "hugeint",
    size: Some(16L),
    logical_type: "HUGEINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "integer",
    size: Some(4L),
    logical_type: "INTEGER",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "interval",
    size: Some(16L),
    logical_type: "INTERVAL",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "interval",
    size: Some(16L),
    logical_type: "INTERVAL",
    category: Some("DATETIME"),
    parameters: ["precision"],
    parameter_types: ["UTINYINT"],
    varargs: None,
  },
  {
    name: "list",
    size: Some(16L),
    logical_type: "LIST",
    category: Some("COMPOSITE"),
    parameters: ["child"],
    parameter_types: ["TYPE"],
    varargs: None,
  },
  {
    name: "map",
    size: Some(16L),
    logical_type: "MAP",
    category: Some("COMPOSITE"),
    parameters: ["key", "value"],
    parameter_types: ["TYPE", "TYPE"],
    varargs: None,
  },
  {
    name: "null",
    size: Some(4L),
    logical_type: "NULL",
    category: None,
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "smallint",
    size: Some(2L),
    logical_type: "SMALLINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "struct",
    size: Some(0L),
    logical_type: "STRUCT",
    category: Some("COMPOSITE"),
    parameters: [],
    parameter_types: [],
    varargs: Some("TYPE"),
  },
  {
    name: "time",
    size: Some(8L),
    logical_type: "TIME",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "time with time zone",
    size: Some(8L),
    logical_type: "TIME WITH TIME ZONE",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "time_ns",
    size: Some(8L),
    logical_type: "TIME_NS",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "timestamp",
    size: Some(8L),
    logical_type: "TIMESTAMP",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "timestamp",
    size: Some(8L),
    logical_type: "TIMESTAMP",
    category: Some("DATETIME"),
    parameters: ["precision"],
    parameter_types: ["UTINYINT"],
    varargs: None,
  },
  {
    name: "timestamp with time zone",
    size: Some(8L),
    logical_type: "TIMESTAMP WITH TIME ZONE",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "timestamp_ms",
    size: Some(8L),
    logical_type: "TIMESTAMP_MS",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "timestamp_ns",
    size: Some(8L),
    logical_type: "TIMESTAMP_NS",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "timestamp_s",
    size: Some(8L),
    logical_type: "TIMESTAMP_S",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "timestamptz_ns",
    size: Some(8L),
    logical_type: "TIMESTAMPTZ_NS",
    category: Some("DATETIME"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "tinyint",
    size: Some(1L),
    logical_type: "TINYINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "tuple",
    size: Some(0L),
    logical_type: "TUPLE",
    category: None,
    parameters: [],
    parameter_types: [],
    varargs: Some("TYPE"),
  },
  {
    name: "ubigint",
    size: Some(8L),
    logical_type: "UBIGINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "uhugeint",
    size: Some(16L),
    logical_type: "UHUGEINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "uinteger",
    size: Some(4L),
    logical_type: "UINTEGER",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "usmallint",
    size: Some(2L),
    logical_type: "USMALLINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "utinyint",
    size: Some(1L),
    logical_type: "UTINYINT",
    category: Some("NUMERIC"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "uuid",
    size: Some(16L),
    logical_type: "UUID",
    category: None,
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "varchar",
    size: Some(16L),
    logical_type: "VARCHAR",
    category: Some("STRING"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
  {
    name: "varchar",
    size: Some(16L),
    logical_type: "VARCHAR",
    category: Some("STRING"),
    parameters: ["collation"],
    parameter_types: ["VARCHAR"],
    varargs: None,
  },
  {
    name: "varchar",
    size: Some(16L),
    logical_type: "VARCHAR",
    category: Some("STRING"),
    parameters: ["length"],
    parameter_types: ["BIGINT"],
    varargs: None,
  },
  {
    name: "variant",
    size: Some(0L),
    logical_type: "VARIANT",
    category: Some("VARIANT"),
    parameters: [],
    parameter_types: [],
    varargs: None,
  },
]

///|
/// `duckdb_types()`'s output columns, in DuckDB's own order (measured with
/// `DESCRIBE SELECT * FROM duckdb_types()` on 2.0.1).
let duckdb_types_column_names : Array[String] = [
  "database_name", "database_oid", "schema_name", "schema_oid", "type_oid", "type_name",
  "type_size", "logical_type", "type_category", "comment", "tags", "internal", "extension_name",
  "labels", "parameters", "parameter_types", "varargs",
]

///|
/// The column types of `duckdb_types()`, measured with
/// `SELECT typeof(database_name), typeof(database_oid), ... FROM duckdb_types()` on 2.0.1.
/// The nested two are what the corpus checks: `parameters` and `parameter_types` are
/// `VARCHAR[]`, not `VARCHAR`, which is why the expected cells render as `[width, scale]`.
let duckdb_types_column_types : Array[LogicalType] = [
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::Varchar,
  LogicalType::Varchar,
  LogicalType::Map(LogicalType::Varchar, LogicalType::Varchar),
  LogicalType::Boolean,
  LogicalType::Varchar,
  LogicalType::List(LogicalType::Varchar),
  LogicalType::List(LogicalType::Varchar),
  LogicalType::List(LogicalType::Varchar),
  LogicalType::Varchar,
]

///|
/// `duckdb_types()`: the engine's catalogue of type metadata as a FROM-clause relation.
///
/// The row set is `duckdb_type_entries`, measured on the pinned 2.0.1 oracle; see that table for
/// what is deliberately absent. Two whole-column rules are NOT measurement and are stated as a
/// limit instead of answered with a plausible number:
///
///   * `database_oid`, `schema_oid` and `type_oid` are DuckDB CATALOG ALLOCATIONS, and they move
///     between releases: a fresh in-memory connection reports `20738`/`20736` on 2.0.0 and
///     `20746`/`20744` on 2.0.1 for the memory catalogue (and the per-type `type_oid` values
///     move with the catalogue's allocation order). This engine's catalogue hands out no such
///     ids, so these three columns are NULL. They are NULL rather than copied from the oracle
///     because copying would be a plausible wrong row set -- the same reason `duckdb_columns()`
///     and `duckdb_sequences()` are refused by name.
///   * `database_name` and `schema_name` are stable, and this engine's single catalogue is
///     DuckDB's own in-memory database in its `main` schema, so they answer `memory` and `main`.
///
/// A column alias list renames positionally and is allowed to be shorter or longer than the
/// output width, the same rule DuckDB applies to a table function (measured on 2.0.1): `t(a)`
/// renames only the first column and `t(...18 names)` ignores the extra name. A bare table
/// alias does not rename a multi-column output.
fn duckdb_types_relation(
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  if named.length() > 0 {
    let (key, _) = named[0]
    raise EngineError::Binder(
      message="Invalid named parameter \"" +
        key +
        "\" for function duckdb_types\nFunction does not accept any named parameters.",
    )
  }
  if args.length() > 0 {
    let rendered : Array[String] = []
    for arg in args {
      rendered.push(duckdb_types_argument_name(arg))
    }
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'duckdb_types(" +
        rendered.join(", ") +
        ")'. You might need to add explicit type casts.",
    )
  }
  let names = Array::makei(duckdb_types_column_names.length(), fn(i) {
    if i < column_names.length() {
      column_names[i]
    } else {
      duckdb_types_column_names[i]
    }
  })
  let database_name : Array[Scalar] = []
  let database_oid : Array[Scalar] = []
  let schema_name : Array[Scalar] = []
  let schema_oid : Array[Scalar] = []
  let type_oid : Array[Scalar] = []
  let type_name : Array[Scalar] = []
  let type_size : Array[Scalar] = []
  let logical_type : Array[Scalar] = []
  let type_category : Array[Scalar] = []
  let comment : Array[Scalar] = []
  let tags : Array[Scalar] = []
  let internal : Array[Scalar] = []
  let extension_name : Array[Scalar] = []
  let labels : Array[Scalar] = []
  let parameters : Array[Scalar] = []
  let parameter_types : Array[Scalar] = []
  let varargs : Array[Scalar] = []
  let empty_tags : Array[(Scalar, Scalar)] = []
  for entry in duckdb_type_entries {
    database_name.push(Scalar::String("memory"))
    database_oid.push(Scalar::Null)
    schema_name.push(Scalar::String("main"))
    schema_oid.push(Scalar::Null)
    type_oid.push(Scalar::Null)
    type_name.push(Scalar::String(entry.name))
    type_size.push(
      match entry.size {
        Some(size) => Scalar::Int(size)
        None => Scalar::Null
      },
    )
    logical_type.push(Scalar::String(entry.logical_type))
    type_category.push(
      match entry.category {
        Some(category) => Scalar::String(category)
        None => Scalar::Null
      },
    )
    comment.push(Scalar::Null)
    tags.push(Scalar::Map(empty_tags))
    internal.push(Scalar::Bool(true))
    extension_name.push(Scalar::Null)
    labels.push(Scalar::Null)
    parameters.push(
      Scalar::List(entry.parameters.map(fn(name) { Scalar::String(name) })),
    )
    parameter_types.push(
      Scalar::List(entry.parameter_types.map(fn(name) { Scalar::String(name) })),
    )
    varargs.push(
      match entry.varargs {
        Some(name) => Scalar::String(name)
        None => Scalar::Null
      },
    )
  }
  Relation::from_columns(names, duckdb_types_column_types, [
    database_name, database_oid, schema_name, schema_oid, type_oid, type_name, type_size,
    logical_type, type_category, comment, tags, internal, extension_name, labels,
    parameters, parameter_types, varargs,
  ])
}

///|
/// The argument name DuckDB prints in `duckdb_types(...)`'s no-overload message.
///
/// DuckDB names a literal by its parse-time kind (`INTEGER_LITERAL`, `STRING_LITERAL`, ...
/// measured on 2.0.1) and an untyped `NULL` as `"NULL"`. Everything else falls back to the
/// engine's own type name rather than inventing a literal spelling.
fn duckdb_types_argument_name(arg : Expr) -> String {
  match arg {
    Expr::Literal(value=Scalar::Int(_), ..) => "INTEGER_LITERAL"
    Expr::Literal(value=Scalar::String(_), ..) => "STRING_LITERAL"
    Expr::Literal(value=Scalar::Bool(_), ..) => "BOOLEAN_LITERAL"
    Expr::Literal(value=Scalar::Null, ..) => "\"NULL\""
    Expr::Literal(logical_type~, ..) => logical_type.sql_name()
    _ => "UNKNOWN"
  }
}
