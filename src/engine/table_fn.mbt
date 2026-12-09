///|
/// Names of a table function's output columns, following DuckDB 2.0.1.
///
/// An explicit column alias list wins positionally; then the table alias, which renames a
/// SINGLE-column output (`FROM UNNEST([1, 2, 3]) t` reports column `t`); then the function's own
/// name. A table alias cannot rename a multi-column output: measured on the oracle,
/// `histogram_values(...) t` still reports `bin` and `count`, while `t(x, y)` renames both.
fn table_fn_column_name(
  base : String,
  as_name : String?,
  column_names : Array[String],
) -> String {
  if column_names.length() >= 1 {
    return column_names[0]
  }
  match as_name {
    Some(name) => name
    None => base
  }
}

///|
/// The relation a FROM-clause table function produces, or an explicit refusal by name.
///
/// Each implemented function below is a row producer whose exact row set was measured against
/// the pinned oracle (DuckDB 2.0.1). A function whose rows this engine cannot establish exactly
/// is refused with the function IN its feature name, never approximated: a wrong row set is a
/// wrong answer, and one wrong answer is worse than a named gap.
///
/// `run` is the calling route's own SELECT executor. Only `query()` needs it: it executes SQL
/// text at the point the FROM item is built, so the plan path must run it through the plan and
/// the AST-walking reference path through the walker. Delegating to one route would make the
/// reference path stop being an independent witness for the text's rows.
fn table_fn_relation(
  db : Database,
  name : String,
  args : Array[Expr],
  named : Array[(String, Expr)],
  as_name : String?,
  column_names : Array[String],
  run~ : (SelectStmt) -> Relation raise EngineError,
) -> Relation raise EngineError {
  match name {
    "unnest" => unnest_table_relation(args, as_name, column_names)
    "histogram_values" =>
      histogram_values_relation(db, args, named, column_names)
    "histogram" => histogram_table_relation(db, args, named, column_names)
    "repeat" => repeat_table_relation(args, column_names)
    "query" => query_table_relation(db, args, as_name, column_names, run~)
    "duckdb_types" => duckdb_types_relation(args, named, column_names)
    "duckdb_schemas" => duckdb_schemas_relation(db, args, named, column_names)
    "duckdb_tables" => duckdb_tables_relation(db, args, named, column_names)
    "duckdb_views" => duckdb_views_relation(db, args, named, column_names)
    "duckdb_columns" => duckdb_columns_relation(db, args, named, column_names)
    "duckdb_sequences" =>
      duckdb_sequences_relation(db, args, named, column_names)
    "test_all_types" => test_all_types_table_relation(args, named, column_names)
    _ => raise refuse_table_fn(name)
  }
}

///|
/// `FROM test_all_types([use_large_bignum := bool])`: DuckDB's own fixture, three rows of every
/// type. The named argument is `use_large_bignum`; any other named argument is DuckDB's Binder
/// error for an unknown parameter, and a column alias list renames the columns positionally.
fn test_all_types_table_relation(
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  // DuckDB accepts the parameter with `=` as well as `:=` (`test_all_types(use_large_bignum =
  // true)`): the parser reads `name = value` as a comparison, and the name matches this
  // function's only parameter, so the pair is the named-argument spelling rather than a value.
  let mut use_large_bignum = false
  let mut positional = args
  if args.length() == 1 {
    match args[0] {
      Binary(
        op=Eq,
        left=Column(name="use_large_bignum", qualifier=None),
        right~,
      ) => {
        use_large_bignum = match right {
          Literal(value=Bool(flag), ..) => flag
          _ =>
            raise EngineError::Binder(
              message="test_all_types() use_large_bignum must be a boolean constant",
            )
        }
        positional = []
      }
      _ => ()
    }
  }
  if positional.length() > 0 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'test_all_types(...)'.",
    )
  }
  for pair in named {
    let (key, value) = pair
    match key {
      "use_large_bignum" =>
        use_large_bignum = match value {
          Literal(value=Bool(flag), ..) => flag
          _ =>
            raise EngineError::Binder(
              message="test_all_types() use_large_bignum must be a boolean constant",
            )
        }
      other =>
        raise EngineError::Binder(
          message="test_all_types() does not support the named argument '" +
            other +
            "'",
        )
    }
  }
  let relation = test_all_types_relation(use_large_bignum)
  if column_names.length() == 0 {
    relation
  } else if column_names.length() != relation.names.length() {
    raise EngineError::Binder(
      message="table has " +
        relation.names.length().to_string() +
        " columns available but " +
        column_names.length().to_string() +
        " columns specified",
    )
  } else {
    {
      names: column_names,
      types: relation.types,
      columns: relation.columns,
      row_count: relation.row_count,
    }
  }
}

///|
/// A structured refusal for a table function this engine does not implement exactly.
fn refuse_table_fn(name : String) -> EngineError {
  match name {
    "test_vector_types" =>
      EngineError::NotSupported(
        feature="table function in FROM: test_vector_types()",
        detail="its rows are DuckDB's internal vector-layout test data -- constant, dictionary and sequence vector payloads over the requested type -- so the row values are an artifact of DuckDB's execution engine rather than a defined table this engine can reproduce",
      )
    _ =>
      EngineError::NotSupported(
        feature="table function in FROM: " + name + "()",
        detail="this engine has no exact row producer for this table function; implemented here: generate_series(), unnest(), histogram_values() and histogram() (both equi-width only), repeat(), query(), duckdb_types(), duckdb_schemas(), duckdb_tables(), and duckdb_views()",
      )
  }
}

///|
priv struct CatalogSchemaEntry {
  oid : Int64
  database_name : String
  database_oid : Int64
  schema_name : String
  internal : Bool
  external_catalog : ExternalCatalog?
}

///|
/// Enumerate `memory.main`, `temp.main`, plus every schema of every attached `ExternalCatalog`,
/// assigning stable distinct positive OIDs shared across `duckdb_schemas()`, `duckdb_tables()`,
/// and `duckdb_views()`.
fn catalog_schema_entries(
  db : Database,
) -> Array[CatalogSchemaEntry] raise EngineError {
  let entries : Array[CatalogSchemaEntry] = [
    {
      oid: 1L,
      database_name: "memory",
      database_oid: 1L,
      schema_name: "main",
      internal: true,
      external_catalog: None,
    },
    {
      oid: 2L,
      database_name: "temp",
      database_oid: 2L,
      schema_name: "main",
      internal: true,
      external_catalog: None,
    },
  ]
  let mut next_schema_oid = 3L
  let mut next_db_oid = 3L
  for catalog in db.external_catalogs {
    let db_oid = next_db_oid
    next_db_oid = next_db_oid + 1L
    let schemas = match (catalog.list_schemas)() {
      Ok(list) => list
      Err(err) => raise err
    }
    for schema_name in schemas {
      let sch_oid = next_schema_oid
      next_schema_oid = next_schema_oid + 1L
      entries.push({
        oid: sch_oid,
        database_name: catalog.name,
        database_oid: db_oid,
        schema_name,
        internal: schema_name.to_lower() == "main",
        external_catalog: Some(catalog),
      })
    }
  }
  entries
}

///|
fn validate_zero_arg_introspection_fn(
  fn_name : String,
  args : Array[Expr],
  named : Array[(String, Expr)],
) -> Unit raise EngineError {
  if named.length() > 0 {
    let (key, _) = named[0]
    raise EngineError::Binder(
      message="Invalid named parameter \"" +
        key +
        "\" for function " +
        fn_name +
        "\nFunction does not accept any named parameters.",
    )
  }
  if args.length() > 0 {
    let rendered : Array[String] = []
    for arg in args {
      rendered.push(duckdb_types_argument_name(arg))
    }
    raise EngineError::Binder(
      message="No function matches the given name and argument types '" +
        fn_name +
        "(" +
        rendered.join(", ") +
        ")'. You might need to add explicit type casts.",
    )
  }
}

///|
fn apply_introspection_column_names(
  defaults : Array[String],
  column_names : Array[String],
) -> Array[String] {
  Array::makei(defaults.length(), fn(i) {
    if i < column_names.length() {
      column_names[i]
    } else {
      defaults[i]
    }
  })
}

///|
fn is_simple_sql_ident(name : String) -> Bool {
  if name.length() == 0 {
    return false
  }
  let mut first = true
  for c in name {
    let is_alpha = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
    let is_digit = c >= '0' && c <= '9'
    if first {
      if !is_alpha {
        return false
      }
      first = false
    } else if !is_alpha && !is_digit {
      return false
    }
  }
  match name.to_lower() {
    "abort"
    | "all"
    | "alter"
    | "analyze"
    | "and"
    | "any"
    | "array"
    | "as"
    | "asc"
    | "asymmetric"
    | "begin"
    | "between"
    | "both"
    | "by"
    | "case"
    | "cast"
    | "check"
    | "collate"
    | "column"
    | "commit"
    | "constraint"
    | "create"
    | "cross"
    | "current_catalog"
    | "current_date"
    | "current_role"
    | "current_schema"
    | "current_time"
    | "current_timestamp"
    | "current_user"
    | "default"
    | "delete"
    | "desc"
    | "describe"
    | "distinct"
    | "do"
    | "drop"
    | "else"
    | "end"
    | "enum"
    | "except"
    | "exists"
    | "false"
    | "fetch"
    | "for"
    | "foreign"
    | "from"
    | "full"
    | "generated"
    | "grant"
    | "group"
    | "having"
    | "ilike"
    | "in"
    | "index"
    | "initially"
    | "inner"
    | "insert"
    | "intersect"
    | "into"
    | "is"
    | "isnull"
    | "join"
    | "key"
    | "lateral"
    | "leading"
    | "left"
    | "like"
    | "limit"
    | "localtime"
    | "localtimestamp"
    | "name"
    | "natural"
    | "not"
    | "notnull"
    | "null"
    | "offset"
    | "on"
    | "only"
    | "or"
    | "order"
    | "outer"
    | "over"
    | "partition"
    | "placing"
    | "primary"
    | "qualify"
    | "references"
    | "returning"
    | "right"
    | "rollback"
    | "row"
    | "select"
    | "sequence"
    | "session_user"
    | "similar"
    | "some"
    | "sql"
    | "start"
    | "symmetric"
    | "table"
    | "temp"
    | "temporary"
    | "then"
    | "to"
    | "trailing"
    | "true"
    | "type"
    | "union"
    | "unique"
    | "update"
    | "user"
    | "using"
    | "values"
    | "variadic"
    | "view"
    | "when"
    | "where"
    | "window"
    | "with" => false
    _ => true
  }
}

///|
fn quote_sql_ident(name : String) -> String {
  if is_simple_sql_ident(name) {
    name
  } else {
    "\"" + name.replace_all(old="\"", new="\"\"") + "\""
  }
}

///|
fn format_scalar_sql(scalar : Scalar, logical_type : LogicalType) -> String {
  match scalar {
    Null => "NULL"
    String(text) => "'" + text.replace_all(old="'", new="''") + "'"
    Bool(flag) => if flag { "true" } else { "false" }
    Int(v) => v.to_string()
    Double(v) => v.to_string()
    _ =>
      match logical_type {
        Varchar =>
          "'" + scalar.to_duckdb_string().replace_all(old="'", new="''") + "'"
        _ =>
          "CAST('" +
          scalar.to_duckdb_string().replace_all(old="'", new="''") +
          "' AS " +
          logical_type.nested_name() +
          ")"
      }
  }
}

///|
fn format_bound_expr_sql(columns : Array[String], expr : BoundExpr) -> String {
  match expr {
    BColumn(idx, _) =>
      if idx >= 0 && idx < columns.length() {
        quote_sql_ident(columns[idx])
      } else {
        "NULL"
      }
    BLiteral(scalar, ty) => format_scalar_sql(scalar, ty)
    BUnary(op, inner, _) => {
      let s = format_bound_expr_sql(columns, inner)
      match op {
        Negate => "(-" + s + ")"
        Plus => "(+" + s + ")"
        Not => "(NOT " + s + ")"
        BitNot => "(~" + s + ")"
      }
    }
    BBinary(op, left, right, _) => {
      let ls = format_bound_expr_sql(columns, left)
      let rs = format_bound_expr_sql(columns, right)
      let sym = match op {
        Add => "+"
        Subtract => "-"
        Multiply => "*"
        Divide => "/"
        IntDivide => "//"
        Modulo => "%"
        Eq => "="
        NotEq => "<>"
        Lt => "<"
        LtEq => "<="
        Gt => ">"
        GtEq => ">="
        And => "AND"
        Or => "OR"
        Concat => "||"
        BitAnd => "&"
        BitOr => "|"
        ShiftLeft => "<<"
        ShiftRight => ">>"
        ListContains => "@>"
        ListContainedBy => "<@"
        ListOverlaps => "&&"
      }
      "(" + ls + " " + sym + " " + rs + ")"
    }
    BCast(inner, ty) =>
      "CAST(" +
      format_bound_expr_sql(columns, inner) +
      " AS " +
      ty.nested_name() +
      ")"
    BTryCast(inner, ty) =>
      "TRY_CAST(" +
      format_bound_expr_sql(columns, inner) +
      " AS " +
      ty.nested_name() +
      ")"
    BTry(inner, _) => "TRY(" + format_bound_expr_sql(columns, inner) + ")"
    BIsNull(inner, negated) =>
      "(" +
      format_bound_expr_sql(columns, inner) +
      (if negated { " IS NOT NULL)" } else { " IS NULL)" })
    BIsDistinct(left, right, negated) =>
      "(" +
      format_bound_expr_sql(columns, left) +
      (if negated { " IS NOT DISTINCT FROM " } else { " IS DISTINCT FROM " }) +
      format_bound_expr_sql(columns, right) +
      ")"
    BNullIf(left, right, _) =>
      "NULLIF(" +
      format_bound_expr_sql(columns, left) +
      ", " +
      format_bound_expr_sql(columns, right) +
      ")"
    BCall(name, args, _) =>
      name +
      "(" +
      args.map(fn(a) { format_bound_expr_sql(columns, a) }).join(", ") +
      ")"
    BCase(conds, results, else_, _) => {
      let sb = StringBuilder()
      sb.write_string("CASE")
      for i = 0; i < conds.length(); i = i + 1 {
        sb.write_string(" WHEN ")
        sb.write_string(format_bound_expr_sql(columns, conds[i]))
        sb.write_string(" THEN ")
        sb.write_string(format_bound_expr_sql(columns, results[i]))
      }
      match else_ {
        Some(e) => {
          sb.write_string(" ELSE ")
          sb.write_string(format_bound_expr_sql(columns, e))
        }
        None => ()
      }
      sb.write_string(" END")
      sb.to_string()
    }
    BList(elems, _) =>
      "[" +
      elems.map(fn(e) { format_bound_expr_sql(columns, e) }).join(", ") +
      "]"
    _ => "NULL"
  }
}

///|
fn format_create_table_sql(
  name : String,
  columns : Array[String],
  types : Array[LogicalType],
  constraints : Array[ColumnConstraint],
  temp~ : Bool = false,
  generated~ : Array[(Int32, BoundExpr)] = [],
) -> String {
  let col_defs : Array[String] = []
  for i = 0; i < columns.length(); i = i + 1 {
    let col_name = columns[i]
    let mut def = quote_sql_ident(col_name) + " " + types[i].nested_name()
    for entry in generated {
      if entry.0 == i {
        def = def +
          " GENERATED ALWAYS AS((" +
          format_bound_expr_sql(columns, entry.1) +
          "))"
      }
    }
    let mut has_pk = false
    let mut has_unique = false
    let mut has_not_null = false
    for c in constraints {
      if c.column.to_lower() == col_name.to_lower() {
        match c.kind {
          PrimaryKey => has_pk = true
          Unique => has_unique = true
          NotNull => has_not_null = true
        }
      }
    }
    if has_pk {
      def = def + " PRIMARY KEY"
    } else {
      if has_unique {
        def = def + " UNIQUE"
      }
      if has_not_null {
        def = def + " NOT NULL"
      }
    }
    col_defs.push(def)
  }
  let kw = if temp { "CREATE TEMP TABLE " } else { "CREATE TABLE " }
  kw + quote_sql_ident(name) + "(" + col_defs.join(", ") + ");"
}

///|
fn is_sql_space_or_semi(c : Char) -> Bool {
  c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == ';'
}

///|
fn trim_trailing_sql_space_and_semi(s : String) -> String {
  let chars = s.to_array()
  let mut end = chars.length()
  while end > 0 && is_sql_space_or_semi(chars[end - 1]) {
    end = end - 1
  }
  let sb = StringBuilder()
  for i = 0; i < end; i = i + 1 {
    sb.write_char(chars[i])
  }
  sb.to_string()
}

///|
/// Strip trailing `-- ...` comments (that would otherwise comment out the appended `;`) while
/// leaving string literals, quoted identifiers, and non-trailing comments untouched.
fn clean_view_query_sql(raw : String) -> String {
  let trimmed = trim_trailing_sql_space_and_semi(raw)
  let chars = trimmed.to_array()
  let n = chars.length()
  let mut i = 0
  let mut in_single = false
  let mut in_double = false
  let mut block_depth = 0
  let mut cut = n
  while i < n {
    let ch = chars[i]
    if in_single {
      if ch == '\'' {
        if i + 1 < n && chars[i + 1] == '\'' {
          i = i + 2
          continue
        }
        in_single = false
      }
      i = i + 1
    } else if in_double {
      if ch == '"' {
        if i + 1 < n && chars[i + 1] == '"' {
          i = i + 2
          continue
        }
        in_double = false
      }
      i = i + 1
    } else if block_depth > 0 {
      if ch == '/' && i + 1 < n && chars[i + 1] == '*' {
        block_depth = block_depth + 1
        i = i + 2
      } else if ch == '*' && i + 1 < n && chars[i + 1] == '/' {
        block_depth = block_depth - 1
        i = i + 2
      } else {
        i = i + 1
      }
    } else if ch == '\'' {
      in_single = true
      i = i + 1
    } else if ch == '"' {
      in_double = true
      i = i + 1
    } else if ch == '/' && i + 1 < n && chars[i + 1] == '*' {
      block_depth = 1
      i = i + 2
    } else if ch == '-' && i + 1 < n && chars[i + 1] == '-' {
      // Check if only whitespace/semicolons or further `--` comments follow to EOF.
      let mut j = i + 2
      let mut only_trailing_comments = true
      while j < n {
        while j < n && chars[j] != '\n' {
          j = j + 1
        }
        if j < n && chars[j] == '\n' {
          j = j + 1
        }
        while j < n && is_sql_space_or_semi(chars[j]) {
          j = j + 1
        }
        if j < n {
          if chars[j] == '-' && j + 1 < n && chars[j + 1] == '-' {
            j = j + 2
            continue
          }
          only_trailing_comments = false
          break
        }
      }
      if only_trailing_comments {
        cut = i
        break
      }
      while i < n && chars[i] != '\n' {
        i = i + 1
      }
    } else {
      i = i + 1
    }
  }
  let sb = StringBuilder()
  for k = 0; k < cut; k = k + 1 {
    sb.write_char(chars[k])
  }
  trim_trailing_sql_space_and_semi(sb.to_string())
}

///|
fn format_create_view_sql(view : View) -> String {
  let col_clause = if view.columns.length() > 0 {
    " (" + view.columns.map(quote_sql_ident).join(", ") + ")"
  } else {
    ""
  }
  let kw = if view.temp { "CREATE TEMP VIEW " } else { "CREATE VIEW " }
  kw +
  quote_sql_ident(view.name) +
  col_clause +
  " AS " +
  clean_view_query_sql(view.query_sql) +
  ";"
}

///|
let duckdb_schemas_column_names : Array[String] = [
  "oid", "database_name", "database_oid", "schema_name", "comment", "tags", "internal",
  "sql", "parent_schema", "parent_schema_oid",
]

///|
let duckdb_schemas_column_types : Array[LogicalType] = [
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::Varchar,
  LogicalType::Map(LogicalType::Varchar, LogicalType::Varchar),
  LogicalType::Boolean,
  LogicalType::Varchar,
  LogicalType::Varchar,
  LogicalType::BigInt,
]

///|
/// `duckdb_schemas()`: DuckDB v2.0.1 schema introspection table function.
fn duckdb_schemas_relation(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  validate_zero_arg_introspection_fn("duckdb_schemas", args, named)
  let names = apply_introspection_column_names(
    duckdb_schemas_column_names, column_names,
  )
  let entries = catalog_schema_entries(db)
  let oids : Array[Scalar] = []
  let database_names : Array[Scalar] = []
  let database_oids : Array[Scalar] = []
  let schema_names : Array[Scalar] = []
  let comments : Array[Scalar] = []
  let tags : Array[Scalar] = []
  let internals : Array[Scalar] = []
  let sqls : Array[Scalar] = []
  let parent_schemas : Array[Scalar] = []
  let parent_schema_oids : Array[Scalar] = []
  let empty_tags : Array[(Scalar, Scalar)] = []
  for entry in entries {
    oids.push(Scalar::Int(entry.oid))
    database_names.push(Scalar::String(entry.database_name))
    database_oids.push(Scalar::Int(entry.database_oid))
    schema_names.push(Scalar::String(entry.schema_name))
    comments.push(Scalar::Null)
    tags.push(Scalar::Map(empty_tags))
    internals.push(Scalar::Bool(entry.internal))
    sqls.push(Scalar::Null)
    parent_schemas.push(Scalar::Null)
    parent_schema_oids.push(Scalar::Null)
  }
  Relation::from_columns(names, duckdb_schemas_column_types, [
    oids, database_names, database_oids, schema_names, comments, tags, internals,
    sqls, parent_schemas, parent_schema_oids,
  ])
}

///|
let duckdb_tables_column_names : Array[String] = [
  "database_name", "database_oid", "schema_name", "schema_oid", "table_name", "table_oid",
  "comment", "tags", "internal", "temporary", "has_primary_key", "estimated_size",
  "column_count", "index_count", "check_constraint_count", "sql",
]

///|
let duckdb_tables_column_types : Array[LogicalType] = [
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::Map(LogicalType::Varchar, LogicalType::Varchar),
  LogicalType::Boolean,
  LogicalType::Boolean,
  LogicalType::Boolean,
  LogicalType::BigInt,
  LogicalType::BigInt,
  LogicalType::BigInt,
  LogicalType::BigInt,
  LogicalType::Varchar,
]

///|
/// `duckdb_tables()`: DuckDB v2.0.1 table introspection table function.
fn duckdb_tables_relation(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  validate_zero_arg_introspection_fn("duckdb_tables", args, named)
  let names = apply_introspection_column_names(
    duckdb_tables_column_names, column_names,
  )
  let schemas = catalog_schema_entries(db)
  let database_names : Array[Scalar] = []
  let database_oids : Array[Scalar] = []
  let schema_names : Array[Scalar] = []
  let schema_oids : Array[Scalar] = []
  let table_names : Array[Scalar] = []
  let table_oids : Array[Scalar] = []
  let comments : Array[Scalar] = []
  let tags : Array[Scalar] = []
  let internals : Array[Scalar] = []
  let temporaries : Array[Scalar] = []
  let has_pks : Array[Scalar] = []
  let estimated_sizes : Array[Scalar] = []
  let column_counts : Array[Scalar] = []
  let index_counts : Array[Scalar] = []
  let check_counts : Array[Scalar] = []
  let sqls : Array[Scalar] = []
  let empty_tags : Array[(Scalar, Scalar)] = []
  let mut next_table_oid = 1000L
  for table in db.tables {
    let table_oid = next_table_oid
    next_table_oid = next_table_oid + 1L
    let mut has_pk = false
    let mut idx_count = 0L
    for c in table.constraints {
      match c.kind {
        PrimaryKey => {
          has_pk = true
          idx_count = idx_count + 1L
        }
        Unique => idx_count = idx_count + 1L
        NotNull => ()
      }
    }
    let db_name = if table.temp { "temp" } else { "memory" }
    let db_oid = if table.temp { 2L } else { 1L }
    database_names.push(Scalar::String(db_name))
    database_oids.push(Scalar::Int(db_oid))
    schema_names.push(Scalar::String("main"))
    schema_oids.push(Scalar::Int(db_oid))
    table_names.push(Scalar::String(table.name))
    table_oids.push(Scalar::Int(table_oid))
    comments.push(Scalar::Null)
    tags.push(Scalar::Map(empty_tags))
    internals.push(Scalar::Bool(false))
    temporaries.push(Scalar::Bool(table.temp))
    has_pks.push(Scalar::Bool(has_pk))
    estimated_sizes.push(Scalar::Int(table.row_count().to_int64()))
    column_counts.push(Scalar::Int(table.columns.length().to_int64()))
    index_counts.push(Scalar::Int(idx_count))
    check_counts.push(Scalar::Int(0L))
    sqls.push(
      Scalar::String(
        format_create_table_sql(
          table.name,
          table.columns,
          table.types,
          table.constraints,
          temp=table.temp,
          generated=table.generated,
        ),
      ),
    )
  }
  for entry in schemas {
    match entry.external_catalog {
      Some(catalog) => {
        let ext_tables = match (catalog.list_tables)(entry.schema_name) {
          Ok(list) => list
          Err(err) => raise err
        }
        for ext in ext_tables {
          validate_external_table_schema(ext)
          let table_oid = next_table_oid
          next_table_oid = next_table_oid + 1L
          database_names.push(Scalar::String(entry.database_name))
          database_oids.push(Scalar::Int(entry.database_oid))
          schema_names.push(Scalar::String(entry.schema_name))
          schema_oids.push(Scalar::Int(entry.oid))
          table_names.push(Scalar::String(ext.name))
          table_oids.push(Scalar::Int(table_oid))
          comments.push(Scalar::Null)
          tags.push(Scalar::Map(empty_tags))
          internals.push(Scalar::Bool(false))
          temporaries.push(Scalar::Bool(false))
          has_pks.push(Scalar::Bool(false))
          estimated_sizes.push(Scalar::Int(0L))
          column_counts.push(Scalar::Int(ext.columns.length().to_int64()))
          index_counts.push(Scalar::Int(0L))
          check_counts.push(Scalar::Int(0L))
          sqls.push(
            Scalar::String(
              format_create_table_sql(ext.name, ext.columns, ext.types, []),
            ),
          )
        }
      }
      None => ()
    }
  }
  Relation::from_columns(names, duckdb_tables_column_types, [
    database_names, database_oids, schema_names, schema_oids, table_names, table_oids,
    comments, tags, internals, temporaries, has_pks, estimated_sizes, column_counts,
    index_counts, check_counts, sqls,
  ])
}

///|
let duckdb_views_column_names : Array[String] = [
  "database_name", "database_oid", "schema_name", "schema_oid", "view_name", "view_oid",
  "comment", "tags", "internal", "temporary", "column_count", "sql", "is_bound",
]

///|
let duckdb_views_column_types : Array[LogicalType] = [
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::Map(LogicalType::Varchar, LogicalType::Varchar),
  LogicalType::Boolean,
  LogicalType::Boolean,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::Boolean,
]

///|
/// `duckdb_views()`: DuckDB v2.0.1 view introspection table function.
fn duckdb_views_relation(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  validate_zero_arg_introspection_fn("duckdb_views", args, named)
  let names = apply_introspection_column_names(
    duckdb_views_column_names, column_names,
  )
  let database_names : Array[Scalar] = []
  let database_oids : Array[Scalar] = []
  let schema_names : Array[Scalar] = []
  let schema_oids : Array[Scalar] = []
  let view_names : Array[Scalar] = []
  let view_oids : Array[Scalar] = []
  let comments : Array[Scalar] = []
  let tags : Array[Scalar] = []
  let internals : Array[Scalar] = []
  let temporaries : Array[Scalar] = []
  let column_counts : Array[Scalar] = []
  let sqls : Array[Scalar] = []
  let is_bounds : Array[Scalar] = []
  let empty_tags : Array[(Scalar, Scalar)] = []
  // Allocate view_oids strictly above every table_oid (1000L + table_count) so table_oid and
  // view_oid never collide.
  let mut table_count = db.tables.length().to_int64()
  for entry in catalog_schema_entries(db) {
    match entry.external_catalog {
      Some(catalog) =>
        match (catalog.list_tables)(entry.schema_name) {
          Ok(list) => table_count = table_count + list.length().to_int64()
          Err(err) => raise err
        }
      None => ()
    }
  }
  let mut next_view_oid = 1000L + table_count
  for view in db.views {
    let view_oid = next_view_oid
    next_view_oid = next_view_oid + 1L
    let col_count : Int64 = plan_output_names(plan_select(db, view.query))
      .length()
      .to_int64() catch {
        _ => view.columns.length().to_int64()
      }
    let db_name = if view.temp { "temp" } else { "memory" }
    let db_oid = if view.temp { 2L } else { 1L }
    database_names.push(Scalar::String(db_name))
    database_oids.push(Scalar::Int(db_oid))
    schema_names.push(Scalar::String("main"))
    schema_oids.push(Scalar::Int(db_oid))
    view_names.push(Scalar::String(view.name))
    view_oids.push(Scalar::Int(view_oid))
    comments.push(Scalar::Null)
    tags.push(Scalar::Map(empty_tags))
    internals.push(Scalar::Bool(false))
    temporaries.push(Scalar::Bool(view.temp))
    column_counts.push(Scalar::Int(col_count))
    sqls.push(Scalar::String(format_create_view_sql(view)))
    is_bounds.push(Scalar::Bool(true))
  }
  Relation::from_columns(names, duckdb_views_column_types, [
    database_names, database_oids, schema_names, schema_oids, view_names, view_oids,
    comments, tags, internals, temporaries, column_counts, sqls, is_bounds,
  ])
}

///|
let duckdb_columns_column_names : Array[String] = [
  "database_name", "database_oid", "schema_name", "schema_oid", "table_name", "table_oid",
  "column_name", "column_index", "comment", "internal", "column_default", "is_nullable",
  "data_type", "data_type_id", "character_maximum_length", "numeric_precision", "numeric_precision_radix",
  "numeric_scale", "tags", "is_generated", "generation_expression",
]

///|
let duckdb_columns_column_types : Array[LogicalType] = [
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::Integer,
  LogicalType::Varchar,
  LogicalType::Boolean,
  LogicalType::Varchar,
  LogicalType::Boolean,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Integer,
  LogicalType::Integer,
  LogicalType::Integer,
  LogicalType::Integer,
  LogicalType::Map(LogicalType::Varchar, LogicalType::Varchar),
  LogicalType::Boolean,
  LogicalType::Varchar,
]

///|
/// DuckDB's LogicalTypeId number, which `duckdb_columns().data_type_id` reports. The values are
/// the pinned 2.0.1 enum (`src/include/duckdb/common/types.hpp`), read back through the oracle.
fn duckdb_column_type_id(type_ : LogicalType) -> Int64 {
  match type_ {
    Boolean => 10L
    TinyInt => 11L
    SmallInt => 12L
    Integer => 13L
    BigInt => 14L
    Date => 15L
    Time => 16L
    TimestampS => 17L
    TimestampMs => 18L
    Timestamp => 19L
    TimestampNs => 20L
    Decimal(_, _) => 21L
    Float => 22L
    Double => 23L
    Varchar => 25L
    Blob => 26L
    Interval => 27L
    UTinyInt => 28L
    USmallInt => 29L
    UInteger => 30L
    UBigInt => 31L
    TimestampTz => 32L
    TimestampTzNs => 33L
    TimeTz => 34L
    TimeNs => 35L
    Bit => 36L
    Bignum => 39L
    UHugeInt => 49L
    HugeInt => 50L
    Uuid => 54L
    Struct(_) => 100L
    List(_) => 101L
    Map(_, _) => 102L
    Enum(_) => 104L
    Array(_, _) => 108L
    Variant => 109L
    Tuple(_) => 110L
    _ => 0L
  }
}

///|
/// `(numeric_precision, numeric_precision_radix, numeric_scale)`, as the oracle reports them for
/// a column's type: the integer and floating families have a bit precision and radix 2, a DECIMAL
/// has its declared width/scale and radix 10, and every other type answers NULL in all three.
fn duckdb_column_precision(type_ : LogicalType) -> (Scalar, Scalar, Scalar) {
  let bits = match type_ {
    TinyInt | UTinyInt => Some(8L)
    SmallInt | USmallInt => Some(16L)
    Integer | UInteger => Some(32L)
    BigInt | UBigInt => Some(64L)
    HugeInt | UHugeInt => Some(128L)
    Float => Some(24L)
    Double => Some(53L)
    _ => None
  }
  match (bits, type_) {
    (Some(precision), _) =>
      (Scalar::Int(precision), Scalar::Int(2L), Scalar::Int(0L))
    (None, Decimal(width, scale)) =>
      (
        Scalar::Int(width.to_int64()),
        Scalar::Int(10L),
        Scalar::Int(scale.to_int64()),
      )
    _ => (Scalar::Null, Scalar::Null, Scalar::Null)
  }
}

///|
/// Whether a column accepts NULL: every column does unless a NOT NULL (or PRIMARY KEY) constraint
/// names it.
fn duckdb_column_is_nullable(table : Table, column : String) -> Bool {
  for constraint in table.constraints {
    if constraint.column == column {
      match constraint.kind {
        NotNull | PrimaryKey => return false
        Unique => ()
      }
    }
  }
  true
}

///|
/// `duckdb_columns()`: DuckDB v2.0.1 column introspection over the catalog's tables and views.
///
/// A generated column's `generation_expression` is its SQL text in DuckDB, and this catalog keeps
/// only the bound expression, so a catalog that contains one is refused rather than described
/// with a missing (and therefore wrong) expression.
fn duckdb_columns_relation(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  validate_zero_arg_introspection_fn("duckdb_columns", args, named)
  let names = apply_introspection_column_names(
    duckdb_columns_column_names, column_names,
  )
  for table in db.tables {
    if table.generated.length() > 0 {
      raise EngineError::NotSupported(
        feature="table function in FROM: duckdb_columns()",
        detail="DuckDB's generation_expression is the generated column's SQL text, and this catalog keeps only the bound expression; a catalog with a generated column is refused rather than described without it",
      )
    }
  }
  let empty_tags : Array[(Scalar, Scalar)] = []
  let database_names : Array[Scalar] = []
  let database_oids : Array[Scalar] = []
  let schema_names : Array[Scalar] = []
  let schema_oids : Array[Scalar] = []
  let table_names : Array[Scalar] = []
  let table_oids : Array[Scalar] = []
  let column_names_out : Array[Scalar] = []
  let column_indexes : Array[Scalar] = []
  let comments : Array[Scalar] = []
  let internals : Array[Scalar] = []
  let column_defaults : Array[Scalar] = []
  let nullables : Array[Scalar] = []
  let data_types : Array[Scalar] = []
  let data_type_ids : Array[Scalar] = []
  let character_lengths : Array[Scalar] = []
  let precisions : Array[Scalar] = []
  let radixes : Array[Scalar] = []
  let scales : Array[Scalar] = []
  let tags : Array[Scalar] = []
  let generated_flags : Array[Scalar] = []
  let generation_expressions : Array[Scalar] = []
  let mut next_oid = 1000L
  for table in db.tables {
    let table_oid = next_oid
    next_oid = next_oid + 1L
    let db_name = if table.temp { "temp" } else { "memory" }
    let db_oid = if table.temp { 2L } else { 1L }
    for index = 0; index < table.columns.length(); index = index + 1 {
      let column = table.columns[index]
      let type_ = table.types[index]
      let (precision, radix, scale) = duckdb_column_precision(type_)
      database_names.push(Scalar::String(db_name))
      database_oids.push(Scalar::Int(db_oid))
      schema_names.push(Scalar::String("main"))
      schema_oids.push(Scalar::Int(db_oid))
      table_names.push(Scalar::String(table.name))
      table_oids.push(Scalar::Int(table_oid))
      column_names_out.push(Scalar::String(column))
      column_indexes.push(Scalar::Int(index.to_int64()))
      comments.push(Scalar::Null)
      internals.push(Scalar::Bool(false))
      column_defaults.push(Scalar::Null)
      nullables.push(Scalar::Bool(duckdb_column_is_nullable(table, column)))
      data_types.push(Scalar::String(type_.sql_name()))
      data_type_ids.push(Scalar::Int(duckdb_column_type_id(type_)))
      character_lengths.push(Scalar::Null)
      precisions.push(precision)
      radixes.push(radix)
      scales.push(scale)
      tags.push(Scalar::Map(empty_tags))
      generated_flags.push(Scalar::Bool(false))
      generation_expressions.push(Scalar::Null)
    }
  }
  for view in db.views {
    let view_oid = next_oid
    next_oid = next_oid + 1L
    let db_name = if view.temp { "temp" } else { "memory" }
    let db_oid = if view.temp { 2L } else { 1L }
    let plan = plan_select(db, view.query)
    let view_names = plan_output_names(plan)
    let view_types = plan_output_types(plan)
    for index = 0; index < view_names.length(); index = index + 1 {
      let column = if index < view.columns.length() {
        view.columns[index]
      } else {
        view_names[index]
      }
      let type_ = if index < view_types.length() {
        view_types[index]
      } else {
        LogicalType::Null
      }
      let (precision, radix, scale) = duckdb_column_precision(type_)
      database_names.push(Scalar::String(db_name))
      database_oids.push(Scalar::Int(db_oid))
      schema_names.push(Scalar::String("main"))
      schema_oids.push(Scalar::Int(db_oid))
      table_names.push(Scalar::String(view.name))
      table_oids.push(Scalar::Int(view_oid))
      column_names_out.push(Scalar::String(column))
      column_indexes.push(Scalar::Int(index.to_int64()))
      comments.push(Scalar::Null)
      internals.push(Scalar::Bool(false))
      column_defaults.push(Scalar::Null)
      nullables.push(Scalar::Bool(true))
      data_types.push(Scalar::String(type_.sql_name()))
      data_type_ids.push(Scalar::Int(duckdb_column_type_id(type_)))
      character_lengths.push(Scalar::Null)
      precisions.push(precision)
      radixes.push(radix)
      scales.push(scale)
      tags.push(Scalar::Map(empty_tags))
      generated_flags.push(Scalar::Bool(false))
      generation_expressions.push(Scalar::Null)
    }
  }
  Relation::from_columns(names, duckdb_columns_column_types, [
    database_names, database_oids, schema_names, schema_oids, table_names, table_oids,
    column_names_out, column_indexes, comments, internals, column_defaults, nullables,
    data_types, data_type_ids, character_lengths, precisions, radixes, scales, tags,
    generated_flags, generation_expressions,
  ])
}

///|
let duckdb_sequences_column_names : Array[String] = [
  "database_name", "database_oid", "schema_name", "schema_oid", "sequence_name",
  "sequence_oid", "comment", "tags", "temporary", "start_value", "min_value", "max_value",
  "increment_by", "cycle", "last_value", "sql",
]

///|
let duckdb_sequences_column_types : Array[LogicalType] = [
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::BigInt,
  LogicalType::Varchar,
  LogicalType::Map(LogicalType::Varchar, LogicalType::Varchar),
  LogicalType::Boolean,
  LogicalType::BigInt,
  LogicalType::BigInt,
  LogicalType::BigInt,
  LogicalType::BigInt,
  LogicalType::Boolean,
  LogicalType::BigInt,
  LogicalType::Varchar,
]

///|
/// The `sql` text DuckDB's `SequenceCatalogEntry::ToSQL` reports: the sequence's declared options,
/// with START being the value the NEXT `nextval` will produce (measured on 2.0.1: after two
/// `nextval` calls on a sequence started at 5, START is 7 and the start_value column is still 5).
fn duckdb_sequence_sql(sequence : Sequence) -> String {
  let name = if is_simple_sql_ident(sequence.name) {
    sequence.name
  } else {
    "\"" + sequence.name + "\""
  }
  let next_start = if sequence.started {
    sequence.last_value + 1L
  } else {
    sequence.start
  }
  "CREATE SEQUENCE " +
  name +
  " INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START " +
  next_start.to_string() +
  " NO CYCLE;"
}

///|
/// `duckdb_sequences()`: DuckDB v2.0.1 sequence introspection.
///
/// The catalog ids are this engine's own allocation numbers (the same convention `duckdb_tables`
/// and `duckdb_views` already use); the corpus reads the name and last_value, and last_value is
/// NULL until the sequence has produced a value, which is the oracle's rule (`usage_count == 0`
/// in `duckdb_sequences.cpp`).
fn duckdb_sequences_relation(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  validate_zero_arg_introspection_fn("duckdb_sequences", args, named)
  let names = apply_introspection_column_names(
    duckdb_sequences_column_names, column_names,
  )
  let empty_tags : Array[(Scalar, Scalar)] = []
  let database_names : Array[Scalar] = []
  let database_oids : Array[Scalar] = []
  let schema_names : Array[Scalar] = []
  let schema_oids : Array[Scalar] = []
  let sequence_names : Array[Scalar] = []
  let sequence_oids : Array[Scalar] = []
  let comments : Array[Scalar] = []
  let tags : Array[Scalar] = []
  let temporaries : Array[Scalar] = []
  let start_values : Array[Scalar] = []
  let min_values : Array[Scalar] = []
  let max_values : Array[Scalar] = []
  let increments : Array[Scalar] = []
  let cycles : Array[Scalar] = []
  let last_values : Array[Scalar] = []
  let sqls : Array[Scalar] = []
  let mut next_oid = 1000L +
    db.tables.length().to_int64() +
    db.views.length().to_int64()
  for sequence in db.sequences {
    let sequence_oid = next_oid
    next_oid = next_oid + 1L
    let db_name = if sequence.temp { "temp" } else { "memory" }
    let db_oid = if sequence.temp { 2L } else { 1L }
    database_names.push(Scalar::String(db_name))
    database_oids.push(Scalar::Int(db_oid))
    schema_names.push(Scalar::String("main"))
    schema_oids.push(Scalar::Int(db_oid))
    sequence_names.push(Scalar::String(sequence.name))
    sequence_oids.push(Scalar::Int(sequence_oid))
    comments.push(Scalar::Null)
    tags.push(Scalar::Map(empty_tags))
    temporaries.push(Scalar::Bool(sequence.temp))
    start_values.push(Scalar::Int(sequence.start))
    min_values.push(Scalar::Int(1L))
    max_values.push(Scalar::Int(9223372036854775807L))
    increments.push(Scalar::Int(1L))
    cycles.push(Scalar::Bool(false))
    last_values.push(
      if sequence.started {
        Scalar::Int(sequence.last_value)
      } else {
        Scalar::Null
      },
    )
    sqls.push(Scalar::String(duckdb_sequence_sql(sequence)))
  }
  Relation::from_columns(names, duckdb_sequences_column_types, [
    database_names, database_oids, schema_names, schema_oids, sequence_names, sequence_oids,
    comments, tags, temporaries, start_values, min_values, max_values, increments,
    cycles, last_values, sqls,
  ])
}

///|
/// `FROM UNNEST(expr)`: one row per element of the LIST or fixed-size ARRAY, in element order.
///
/// Measured on 2.0.1: a NULL list and an empty list both produce zero rows but keep the element
/// type, a NULL element stays a NULL row, and an argument that is not a list or array is a
/// BINDER error ("UNNEST requires a single list or array as input") -- a rejection, not a
/// missing feature.
///
/// This is the LONE form, evaluated against an empty scope: `FROM UNNEST([1, 2, 3])`. A column
/// reference in the operand names a column of an EARLIER FROM item, which DuckDB reads
/// LATERALLY -- `FROM lists, UNNEST(l)` reads `l` once per row of `lists`. That shape is
/// implemented by `unnest_lateral_relation`; a lone `UNNEST(l)` has no row to read, and the
/// binder's "column does not exist" would blame the name when the missing piece is the earlier
/// source, so it is refused BY NAME instead.
fn unnest_table_relation(
  args : Array[Expr],
  as_name : String?,
  column_names : Array[String],
) -> Relation raise EngineError {
  if args.length() != 1 {
    raise EngineError::Binder(
      message="UNNEST requires a single list or array as input",
    )
  }
  let column = eval_expr(Relation::unit(1), args[0]) catch {
    EngineError::Binder(message~) =>
      if message.contains("does not exist in the current scope") {
        raise EngineError::NotSupported(
          feature="unnest() over a column of another FROM item (the LATERAL form)",
          detail="the operand is evaluated against an empty scope because every FROM item is" +
            " built before the join, so a column reference in it has no row to read; a" +
            " comma-separated FROM now implements that LATERAL form, but a LONE UNNEST has no" +
            " earlier item to read the row from (the binder reported: " +
            message +
            ")",
        )
      } else {
        raise EngineError::Binder(message~)
      }
    error => raise error
  }
  unnest_column_rows(Relation::unit(1), column, as_name, column_names)
}

///|
/// `FROM <earlier item>, UNNEST(<expr over that item>)`: DuckDB's implicit LATERAL unnest.
///
/// Measured on 2.0.1: the argument is read once per row of the earlier source, and every element
/// of that row's list becomes a row built from the earlier row plus the element.
///   * an EMPTY list and a NULL list contribute NO row (the source row is dropped), while a NULL
///     ELEMENT stays one NULL row -- `FROM lists, UNNEST(l)` over `[1,2,3]`, `[4,5]`, `[]`,
///     `[NULL]` and `[7,8]` answers the eight elements `1, 2, 3, 4, 5, NULL, 7, 8`, in exactly
///     that FROM-major order;
///   * MULTIPLE laterals are a CARTESIAN product, not a zip: with `a = [1,2,3]` and
///     `b = [10,20]` on one row, `FROM t, UNNEST(a) x, UNNEST(b) y` answers the six pairs, and a
///     row whose list is empty drops out of the product;
///   * a later lateral may read the earlier lateral's output: `FROM t, UNNEST(a) x,
///     UNNEST([x, x * 10]) y` answers the pairs (x, x) and (x, 10x) per element of `a`;
///   * the output is the earlier source's columns followed by the unnested one, so the caller
///     can keep folding the comma list against it;
///   * an operand that is not a list or array keeps the ordinary Binder rejection, and a column
///     that no earlier item supplies is the binder's own "column does not exist" -- DuckDB
///     rejects it too, so it must not become a named refusal.
///
/// `origins` is the per-column qualifier list of the earlier source: a QUALIFIED argument
/// (`UNNEST(lists.l)`) has to resolve inside the source it names, and an unqualified one that
/// two earlier sources both supply is DuckDB's ambiguous-reference Binder error, so the argument
/// is bound against a schema that keeps those qualifiers rather than against the bare names.
fn unnest_lateral_relation(
  scope : Relation,
  origins : Array[String],
  args : Array[Expr],
  as_name : String?,
  column_names : Array[String],
) -> Relation raise EngineError {
  if args.length() != 1 {
    raise EngineError::Binder(
      message="UNNEST requires a single list or array as input",
    )
  }
  let schema = schema_with_origins(scope.names, scope.types, origins)
  let column = eval_bound(scope, bind_expr(schema, args[0]))
  unnest_column_rows(scope, column, as_name, column_names)
}

///|
/// One row per element of `column`, with each output row carrying its scope row's columns.
///
/// The row count is bounded by the same `max_cross_join_rows` the comma-list product uses: a
/// lateral unnest IS part of that product, so an expansion that would allocate a huge relation is
/// refused by name here instead of at an allocation.
fn unnest_column_rows(
  scope : Relation,
  column : Column,
  as_name : String?,
  column_names : Array[String],
) -> Relation raise EngineError {
  let element = match column.logical_type {
    List(inner) => inner
    Array(inner, _) => inner
    _ =>
      raise EngineError::Binder(
        message="UNNEST requires a single list or array as input",
      )
  }
  let names = scope.names +
    [table_fn_column_name("unnest", as_name, column_names)]
  let types = scope.types + [element]
  let data : Array[Array[Scalar]] = Array::makei(scope.columns.length(), fn(_) {
    []
  })
  let elements : Array[Scalar] = []
  let mut total : Int64 = 0L
  for i = 0; i < scope.row_count; i = i + 1 {
    if (i & 2047) == 0 {
      check_active_cancel()
    }
    let values : Array[Scalar] = match column.value_at(i) {
      List(items) => items
      // A NULL list has no rows but still has a schema, which is why the element type comes
      // from the declared type rather than from a value.
      _ => []
    }
    if values.length() > 0 {
      total = total + values.length().to_int64()
      if total > max_cross_join_rows {
        raise EngineError::NotSupported(
          feature="cross join row count",
          detail="the lateral unnest of a comma-separated FROM produces " +
            total.to_string() +
            " rows, above this engine's bound of " +
            max_cross_join_rows.to_string() +
            "; every combination is materialised",
        )
      }
      for c = 0; c < scope.columns.length(); c = c + 1 {
        let value = scope.columns[c].value_at(i)
        for j = 0; j < values.length(); j = j + 1 {
          data[c].push(value)
        }
      }
      for value in values {
        elements.push(value)
      }
    }
  }
  data.push(elements)
  Relation::from_columns(names, types, data)
}

///|
/// Whether these comma-list items contain an `unnest` table function after the first item, which
/// is the shape that has an earlier source to read: the implicit LATERAL form.
fn from_items_need_lateral_unnest(items : Array[FromSource]) -> Bool {
  if items.length() < 2 {
    return false
  }
  for i = 1; i < items.length(); i = i + 1 {
    match items[i] {
      TableFnRef(name~, ..) => if name == "unnest" { return true }
      _ => ()
    }
  }
  false
}

///|
/// Fold a comma-separated FROM left to right, expanding an `unnest` over the rows built so far.
///
/// The ordinary cross product is left-major order with the later item varying fastest, and this
/// fold produces exactly the same order: one scope row at a time, its elements in list order.
/// The output columns stay in FROM order because each lateral appends its column to the
/// accumulated relation. `build` is the caller's materialiser for every non-lateral item, so
/// this fold shares one row rule between the plan path and the AST-walking reference path.
fn cross_with_lateral_unnest(
  items : Array[FromSource],
  build : (FromSource) -> (Relation, Array[String]) raise EngineError,
) -> (Relation, Array[String]) raise EngineError {
  let mut accumulated : Relation? = None
  let origins : Array[String] = []
  for item in items {
    match accumulated {
      None => {
        let (relation, item_origins) = build(item)
        accumulated = Some(relation)
        for origin in item_origins {
          origins.push(origin)
        }
      }
      Some(scope) =>
        match item {
          TableFnRef(name~, args~, as_name~, column_names~, ..) =>
            if name == "unnest" {
              accumulated = Some(
                unnest_lateral_relation(
                  scope, origins, args, as_name, column_names,
                ),
              )
              for origin in star_origins_for_width(1, as_name) {
                origins.push(origin)
              }
            } else {
              let (relation, item_origins) = build(item)
              ignore(
                cross_join_row_count([scope.row_count, relation.row_count]),
              )
              accumulated = Some(cross_relations([scope, relation]))
              for origin in item_origins {
                origins.push(origin)
              }
            }
          _ => {
            let (relation, item_origins) = build(item)
            ignore(cross_join_row_count([scope.row_count, relation.row_count]))
            accumulated = Some(cross_relations([scope, relation]))
            for origin in item_origins {
              origins.push(origin)
            }
          }
        }
    }
  }
  match accumulated {
    Some(relation) => (relation, origins)
    None => (Relation::unit(1), origins)
  }
}

///|
/// The bins a histogram table function reads: the boundary values' element type, the boundaries
/// themselves, and how many values fall in each bin.
///
/// Shared by `histogram_values()` and `histogram()` because DuckDB's two table functions bin the
/// SAME way -- measured on 2.0.1 against a table holding 42 and 84, `histogram_values(t, i,
/// bin_count := 2)` answers the boundaries 60, 80, 100 with counts 1, 0, 1, and `histogram(t, i,
/// bin_count := 2)` prints the ranges ending at exactly those boundaries.
///
/// Two techniques are ported:
///
///   * `equi-width` (the default for a numeric, DATE and TIMESTAMP column) is
///     `equi_width_bins(min, max, n, nice_rounding)` -- the function this engine ports from
///     DuckDB's binning.cpp -- and a value is counted in the first bin whose boundary is >= it,
///     which makes each bin (previous, boundary];
///   * `equi-height` is DuckDB's nearest-rank quantile split, measured on 2.0.1 and spelled out
///     in `histogram_equi_height_bins`; it works from the column's ORDER rather than its width,
///     so an explicit `technique := 'equi-height'` also bins a VARCHAR column.
///
/// NULLs are ignored, and a column with no non-NULL value produces no bins. The `sample`
/// technique, DuckDB's implicit per-type default for a VARCHAR column, and its special bins for
/// BOOLEAN and LIST are refused by name instead of being answered from another rule.
fn histogram_bins(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  function_name : String,
) -> (LogicalType, Array[Scalar], Array[Int64], Bool) raise EngineError {
  if args.length() != 2 {
    raise EngineError::Binder(
      message=function_name +
        "() takes a table and a column: " +
        function_name +
        "(tbl, column [, bin_count := n])",
    )
  }
  let table_name = match args[0] {
    Column(name~, qualifier=None) => name
    _ =>
      raise EngineError::NotSupported(
        feature="table function in FROM: " + function_name + "()",
        detail="the first argument must be a table name",
      )
  }
  // DuckDB's defaults, measured on 2.0.1: 10 bins and the `equi-width` technique.
  let mut bin_count = 10L
  let mut technique = "equi-width"
  // Whether the WRITER named the technique. The distinction matters for a type the equi-width
  // rule cannot bin: DuckDB's default is not the same as an explicit `equi-width`. Measured on
  // 2.0.1, `histogram_values(t, v)` over a VARCHAR column returns value bins, while
  // `histogram_values(t, v, technique := 'equi-width')` is the Binder error "Unsupported type
  // \"VARCHAR\" for equi_width_bins". So the implicit technique resolves per type (a rule this
  // engine does not have for VARCHAR) and the explicit one is a real rejection.
  let mut technique_named = false
  for pair in named {
    let (key, value) = pair
    match key {
      "bin_count" =>
        bin_count = match folded_int_literal(value) {
          Some(count) => count
          None =>
            raise EngineError::Binder(
              message=function_name + "() bin_count must be an integer constant",
            )
        }
      "technique" =>
        technique = match value {
          Literal(value=String(label), ..) => {
            technique_named = true
            label.to_lower()
          }
          _ =>
            raise EngineError::Binder(
              message=function_name + "() technique must be a string constant",
            )
        }
      other =>
        raise EngineError::Binder(
          message=function_name +
            "() does not support the named argument '" +
            other +
            "'",
        )
    }
  }
  // The explicit techniques this engine ports. `sample` is a real DuckDB technique whose
  // boundaries come from a reservoir sample of the values, so it stays refused by name rather
  // than answered from a different bin rule.
  if technique != "equi-width" && technique != "equi-height" {
    raise EngineError::NotSupported(
      feature="table function in FROM: " +
        function_name +
        "() with technique '" +
        technique +
        "'",
      detail="only equi-width and equi-height bins are ported; DuckDB's sample technique draws its boundaries from a reservoir sample, which is not implemented",
    )
  }
  let table = match db.find_table(table_name) {
    Some(found) => found
    None =>
      raise EngineError::Catalog(
        message="table '" + table_name + "' does not exist",
      )
  }
  let relation = materialise_source(SourceTable(table), 2147483647)
  let column = eval_expr(relation, args[1])
  let column_type = column.logical_type
  // Whether the IMPLICIT technique keeps the values themselves as bins. DuckDB resolves its
  // default technique per type; a type equi_width_bins cannot bin keeps the value (measured: a
  // BOOLEAN column answers false/true bins, a LIST expression [i%2] answers [0]/[1] bins and a
  // VARCHAR expression keeps its strings). The explicit `equi-width` over such a type stays the
  // Binder rejection DuckDB reports.
  let mut value_bins = false
  let element = if technique == "equi-height" {
    // Equi-height works from the column's ORDER, not its width, so the bin type is the column's
    // own type: measured on 2.0.1, an INTEGER column answers INTEGER bins, a VARCHAR column
    // VARCHAR bins, a DATE column DATE bins, and LIST and BOOLEAN columns keep their own type.
    column_type
  } else {
    // The element type follows equi_width_bins: the maximum argument's type. A VARCHAR column is
    // a BINDER error there too ("Unsupported type \"VARCHAR\" for equi_width_bins"), which is
    // the rejection DuckDB answers, so it is kept as one.
    equi_width_bins_element_type(column_type, column_type) catch {
      error =>
        match error {
          // An explicit `equi-width` over a type it cannot bin is DuckDB's own Binder
          // rejection. The IMPLICIT technique is not the same question: DuckDB resolves it per
          // type, and this engine has no rule for those types, so it refuses by name instead of
          // answering the explicit-technique error for a query that does not ask for it.
          EngineError::Binder(..) =>
            if technique_named {
              raise error
            } else {
              value_bins = true
              column_type
            }
          // The equi-width rule answers a NOT-SUPPORTED rather than a Binder error for some
          // types (BOOLEAN and LIST among them); the IMPLICIT technique still keeps the values
          // for those, which is the rule the oracle uses (measured: boolean bins are
          // false/true, list bins are the lists themselves).
          _ =>
            if technique_named {
              raise error
            } else {
              value_bins = true
              column_type
            }
        }
    }
  }
  let values : Array[Scalar] = []
  for i = 0; i < column.row_count(); i = i + 1 {
    let value = column.value_at(i)
    if !value.is_null() {
      values.push(value)
    }
  }
  if values.length() == 0 {
    return (element, [], [], value_bins)
  }
  if value_bins {
    // One bin per distinct value, ascending. The values are the keys, so a LIST or VARCHAR key
    // keeps its own type instead of being cast to a binnable number.
    let ordered = values.copy()
    // Ascending by the engine's own comparison (the sort_by callback cannot raise, and the
    // comparison can). Insertion sort keeps the order exact for every type instead of falling
    // back to a display-text order; the bin sets are small (one per distinct value).
    for i = 1; i < ordered.length(); i = i + 1 {
      let current = ordered[i]
      let mut j = i - 1
      while j >= 0 && compare_scalars(ordered[j], current) > 0 {
        ordered[j + 1] = ordered[j]
        j = j - 1
      }
      ordered[j + 1] = current
    }
    let boundaries : Array[Scalar] = []
    let counts : Array[Int64] = []
    let mut i = 0
    while i < ordered.length() {
      let value = ordered[i]
      let mut count = 0L
      while i < ordered.length() && compare_scalars(ordered[i], value) == 0 {
        count = count + 1L
        i = i + 1
      }
      boundaries.push(value)
      counts.push(count)
    }
    return (element, boundaries, counts, true)
  }
  if technique == "equi-height" {
    let (boundaries, counts) = histogram_equi_height_bins(values, bin_count)
    return (element, boundaries, counts, false)
  }
  let mut minimum = values[0]
  let mut maximum = values[0]
  for i = 1; i < values.length(); i = i + 1 {
    if compare_scalars(values[i], minimum) < 0 {
      minimum = values[i]
    }
    if compare_scalars(values[i], maximum) > 0 {
      maximum = values[i]
    }
  }
  let boundaries = match
    equi_width_bins_apply(element, [
      minimum,
      maximum,
      Scalar::Int(bin_count),
      // The nice-rounding flag follows the SPELLING of the technique, measured on 2.0.1: the
      // implicit default rounds the boundaries (over rows 0 and 126 with bin_count 10 the
      // bins are 10..130), while an explicit `technique := 'equi-width'` does not (12, 25,
      // ..., 126). Passing `true` unconditionally gave the corpus's explicit-technique query
      // thirteen bins where it expects ten.
      Scalar::Bool(!technique_named),
    ]) {
    List(items) => items
    _ =>
      raise EngineError::Internal(
        message="equi_width_bins did not return a LIST",
      )
  }
  let counts : Array[Int64] = []
  let mut previous : Scalar? = None
  for boundary in boundaries {
    let mut count = 0L
    for value in values {
      let above_previous = match previous {
        Some(lower) => compare_scalars(value, lower) > 0
        None => true
      }
      if above_previous && compare_scalars(value, boundary) <= 0 {
        count = count + 1
      }
    }
    counts.push(count)
    previous = Some(boundary)
  }
  (element, boundaries, counts, false)
}

///|
/// DuckDB's equi-height bins: the nearest-rank quantiles at 1/n, 2/n, ..., 1, with the count of
/// the values in each (previous, boundary] range.
///
/// Measured on 2.0.1, the rule is one sentence: with `N` non-NULL values and `n` requested bins,
/// boundary `i` is the value at 1-based rank `ceil(i * N / n)` in sorted order, duplicate
/// boundaries are dropped, and the counts are the upper-inclusive ranges between the kept
/// boundaries. Every measured row set agrees with that:
///
///   * 0..126 plus 42, 84 and 99999999 with the default 10 bins answers exactly the ten
///     boundaries 12, 25, 38, 50, 63, 76, 88, 101, 114, 99999999, each with 13 values;
///   * the same values as VARCHAR sort lexicographically and answer 109, 120, 19, 30, 42, 53,
///     65, 77, 88, 99999999 with counts 13, 13, 13, 13, 14, 12, 13, 13, 13, 13 (the duplicated
///     '42' and '84' straddle their boundaries, which is the upper-inclusive count rule);
///   * 1..7 with 3 bins answers 3, 5, 7 with counts 3, 2, 2, and 1..10 with 3 bins answers
///     4, 7, 10 with counts 4, 3, 3;
///   * ten copies of 7 with 10 bins collapse to ONE bin (7, 10), because every quantile is the
///     same value;
///   * three distinct values with 10 bins answer three bins, one per value.
///
/// A `bin_count` below 1 is DuckDB's Invalid Input Error ("there must be > 0 bins"), raised
/// before the integer rank computation could divide by zero.
fn histogram_equi_height_bins(
  values : Array[Scalar],
  bin_count : Int64,
) -> (Array[Scalar], Array[Int64]) raise EngineError {
  if bin_count <= 0L {
    raise EngineError::InvalidInput(
      message="Invalid input for bin function - there must be > 0 bins",
    )
  }
  let sorted = values.copy()
  scalar_sort(sorted)
  let n = sorted.length().to_int64()
  let boundaries : Array[Scalar] = []
  let mut i = 1L
  while i <= bin_count {
    // Nearest-rank quantile: the 1-based rank ceil(i * N / bin_count), computed in integers so
    // no boundary depends on a floating-point round-trip.
    let rank = (i * n + bin_count - 1L) / bin_count
    let candidate = sorted[rank.to_int() - 1]
    let duplicate = match boundaries.length() {
      0 => false
      _ => compare_scalars(boundaries[boundaries.length() - 1], candidate) == 0
    }
    if !duplicate {
      boundaries.push(candidate)
    }
    i = i + 1L
  }
  let counts : Array[Int64] = []
  let mut previous : Scalar? = None
  for boundary in boundaries {
    let mut count = 0L
    for value in sorted {
      let above_previous = match previous {
        Some(lower) => compare_scalars(value, lower) > 0
        None => true
      }
      if above_previous && compare_scalars(value, boundary) <= 0 {
        count = count + 1
      }
    }
    counts.push(count)
    previous = Some(boundary)
  }
  (boundaries, counts)
}

///|
/// `FROM histogram_values(tbl, expr [, bin_count := n] [, technique := 'equi-width'])`: one row
/// per bin, holding the bin's upper boundary and the number of values in it.
///
/// Measured on 2.0.1 against a table holding 42 and 84: `histogram_values(t, i, bin_count := 2)`
/// answers (60, 1), (80, 0), (100, 1). The binning itself is in `histogram_bins`.
fn histogram_values_relation(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  let (element, boundaries, counts, _) = histogram_bins(
    db, args, named, "histogram_values",
  )
  let names : Array[String] = [
    if column_names.length() >= 1 {
      column_names[0]
    } else {
      "bin"
    },
    if column_names.length() >= 2 {
      column_names[1]
    } else {
      "count"
    },
  ]
  let count_values : Array[Scalar] = counts.map(fn(count) { Scalar::Int(count) })
  {
    names,
    types: [element, BigInt],
    columns: [
      column_from_scalars(element, boundaries),
      column_from_scalars(BigInt, count_values),
    ],
    row_count: boundaries.length(),
  }
}

///|
/// `FROM histogram(tbl, expr [, bin_count := n] [, technique := 'equi-width'])`: DuckDB's
/// DISPLAYED histogram -- one row per bin holding the bin's range as text, its count, and a bar
/// chart.
///
/// Measured on 2.0.1, the same table holding 42 and 84 with `bin_count := 2`:
/// ```
/// x <= 60        1  <80 full blocks>
/// 60 < x <= 80   0  <80 spaces>
/// 80 < x <= 100  1  <80 full blocks>
/// ```
/// The output columns are `bin` VARCHAR, `count` UBIGINT and `bar` VARCHAR. The corpus's
/// histogram_table_function.test selects only `bin, count`, but the bar is a real column of
/// DuckDB's table function, and answering without it would give `SELECT *` a different shape
/// than the oracle's, so it is implemented too.
///
/// The `bin` text is DuckDB's value text for the boundary, so a DATE bin reads
/// `x <= 2020-02-04` and a DECIMAL(4,1) bin `x <= 2.0` (measured on the local CLI, v2.0.0). The
/// `bar` column is DuckDB's own `bar()` rendering at the fixed default width 80, scaled to the
/// largest count in the histogram: measured counts 6, 5, 5, 4 give 80 full blocks,
/// 66 full + `▋`, 66 full + `▋` and 53 full + `▎`, each padded to 80 CHARACTERS, which is
/// exactly what `bar(count, 0, max_count, 80)` answers.
///
/// The bin rule is `histogram_bins`, so both the equi-width and the equi-height technique work
/// here; a VARCHAR equi-height bin's range is the two boundary TEXTS joined (`120 < x <= 19`),
/// which is what DuckDB prints even though the text order is not the VARCHAR order.
fn histogram_table_relation(
  db : Database,
  args : Array[Expr],
  named : Array[(String, Expr)],
  column_names : Array[String],
) -> Relation raise EngineError {
  let (_, boundaries, counts, value_bins) = histogram_bins(
    db, args, named, "histogram",
  )
  let names : Array[String] = [
    if column_names.length() >= 1 {
      column_names[0]
    } else {
      "bin"
    },
    if column_names.length() >= 2 {
      column_names[1]
    } else {
      "count"
    },
    if column_names.length() >= 3 {
      column_names[2]
    } else {
      "bar"
    },
  ]
  // The range text: the first bin is `x <= boundary`, every later one is
  // `previous < x <= boundary`.
  let bins : Array[Scalar] = []
  let mut previous : String? = None
  for boundary in boundaries {
    let text = boundary.to_duckdb_string()
    // An implicit VALUE-bin technique labels the bin with the value itself (measured: a VARCHAR
    // column over '0'/'1' shows '0' and '1'; a boolean column shows 'false'/'true').
    let label = if value_bins {
      text
    } else {
      match previous {
        Some(lower) => lower + " < x <= " + text
        None => "x <= " + text
      }
    }
    bins.push(Scalar::String(label))
    previous = Some(text)
  }
  let mut maximum = 0L
  for count in counts {
    if count > maximum {
      maximum = count
    }
  }
  let bars : Array[Scalar] = []
  let count_values : Array[Scalar] = []
  for count in counts {
    count_values.push(Scalar::Int(count))
    // `bar(count, 0, max, 80)`: the same renderer as the scalar function, so the two cannot
    // disagree about a block character or the padding.
    bars.push(
      if maximum == 0L {
        Scalar::String(" ".repeat(80))
      } else {
        bar_value([
          Scalar::Int(count),
          Scalar::Int(0L),
          Scalar::Int(maximum),
          Scalar::Int(80L),
        ])
      },
    )
  }
  {
    names,
    // DuckDB's `describe` of this table function: bin VARCHAR, count UBIGINT, bar VARCHAR.
    types: [Varchar, UBigInt, Varchar],
    columns: [
      column_from_scalars(Varchar, bins),
      column_from_scalars(UBigInt, count_values),
      column_from_scalars(Varchar, bars),
    ],
    row_count: boundaries.length(),
  }
}

///|
/// `FROM repeat(value, count)`: `count` rows, each holding `value`.
///
/// Measured on 2.0.1, and every rule below is a row set or an error the oracle produces:
///   * the output column is the FIRST ARGUMENT'S VALUE with its own type, so
///     `repeat(',', 3)` is a VARCHAR column of ',' and `repeat(1, 2)` is an INTEGER column of
///     1 -- the value is not cast to VARCHAR;
///   * its NAME is that value's text (',', '1', a literal NULL names it "NULL"), and an
///     explicit column alias list still renames it (`repeat('ab', 2) t(k)` names it `k`) while a
///     bare table alias does not (`repeat('ab', 2) t` stays `ab`);
///   * count 0 answers zero rows, a NULL count is the Binder error "Repeat second parameter
///     cannot be NULL", a negative count is "Repeat second parameter cannot be be less than 0"
///     (DuckDB's own doubled "be"), and a non-integer count has no overload at all.
fn repeat_table_relation(
  args : Array[Expr],
  column_names : Array[String],
) -> Relation raise EngineError {
  if args.length() != 2 {
    raise EngineError::Binder(
      message="No function matches the given name and argument types 'repeat'. You might need to add explicit type casts.",
    )
  }
  let column = eval_expr(Relation::unit(1), args[0])
  let count_column = eval_expr(Relation::unit(1), args[1])
  let count = match count_column.value_at(0) {
    Null =>
      raise EngineError::Binder(
        message="Repeat second parameter cannot be NULL",
      )
    Int(value) =>
      if value < 0L {
        raise EngineError::Binder(
          message="Repeat second parameter cannot be be less than 0",
        )
      } else {
        value.to_int()
      }
    _ =>
      raise EngineError::Binder(
        message="No function matches the given name and argument types 'repeat(" +
          column.logical_type.sql_name() +
          ", " +
          count_column.logical_type.sql_name() +
          ")'. You might need to add explicit type casts.",
      )
  }
  let value = column.value_at(0)
  let name = if column_names.length() >= 1 {
    column_names[0]
  } else {
    match args[0] {
      Literal(value=String(text), ..) => text
      Literal(value=Int(number), ..) => number.to_string()
      Literal(value=Null, ..) => "NULL"
      _ => "repeat"
    }
  }
  {
    names: [name],
    types: [column.logical_type],
    columns: [
      column_from_scalars(column.logical_type, Array::make(count, value)),
    ],
    row_count: count,
  }
}

///|
/// `FROM query('<sql>')`: the relation the text's single query produces.
///
/// Measured on 2.0.1, the pinned oracle:
///   * the text is executed when the FROM item is built and the relation IS the inner query's
///     result -- its column names are the inner SELECT's own output names (`query('SELECT 1')`
///     reports the column `1`), its types the inner types, its rows in the inner order;
///   * a TABLE alias does not rename those columns (`query('SELECT 1 AS a') t` still reports
///     `a`), while an explicit column list renames them positionally (`t(x)`), and a list whose
///     length differs from the result's width is the Binder error `table "t" has 1 columns
///     available but 2 columns specified`;
///   * the text must hold exactly ONE query statement: an empty or blank text, a non-query
///     statement, and two statements are all the Parser error "Expected a single SELECT
///     statement". A `VALUES (...)` list is accepted, because DuckDB parses it as a query;
///   * `NULL` as the argument is the Binder error "Cannot use NULL as function argument", and a
///     non-VARCHAR argument has no overload at all.
///
/// Refused BY NAME: a non-constant argument. DuckDB tries to read a column-shaped argument as a
/// TABLE name at bind time, which is a different question than executing a computed string; this
/// engine executes the text once, before any row exists, so an argument that reads a row cannot
/// produce that text.
fn query_table_relation(
  db : Database,
  args : Array[Expr],
  as_name : String?,
  column_names : Array[String],
  run~ : (SelectStmt) -> Relation raise EngineError,
) -> Relation raise EngineError {
  if args.length() != 1 {
    let types : Array[String] = []
    for arg in args {
      types.push(query_argument_type(arg))
    }
    raise EngineError::Binder(message=no_query_overload(types.join(", ")))
  }
  let column = eval_expr(Relation::unit(1), args[0]) catch {
    EngineError::Binder(message~) =>
      if message.contains("does not exist in the current scope") {
        raise EngineError::NotSupported(
          feature="table function in FROM: query() over a non-constant argument",
          detail="the text to execute must be an expression this engine can evaluate before " +
            "the FROM item has a row; the argument reads a column, so it has none (the binder " +
            "reported: " +
            message +
            ")",
        )
      } else {
        raise EngineError::Binder(message~)
      }
    error => raise error
  }
  let text = match column.value_at(0) {
    Null =>
      raise EngineError::Binder(message="Cannot use NULL as function argument")
    String(value) => value
    _ =>
      raise EngineError::Binder(
        message=no_query_overload([column.logical_type.sql_name()].join(", ")),
      )
  }
  let query = parse_query_function_body(db, text)
  let inner = run(query)
  let width = inner.names.length()
  let names = if column_names.length() == 0 {
    inner.names
  } else if column_names.length() == width {
    column_names
  } else {
    let display = match as_name {
      Some(name) => name
      None => "query"
    }
    raise EngineError::Binder(
      message="table \"" +
        display +
        "\" has " +
        width.to_string() +
        " columns available but " +
        column_names.length().to_string() +
        " columns specified",
    )
  }
  {
    names,
    types: inner.types,
    columns: inner.columns,
    row_count: inner.row_count,
  }
}

///|
/// `query()`'s overload text, which names the argument types the way DuckDB's binder does.
fn no_query_overload(arguments : String) -> String {
  "No function matches the given name and argument types 'query(" +
  arguments +
  ")'. You might need to add explicit type casts."
}

///|
/// The SQL type name of a `query()` argument, for the no-overload message.
///
/// The argument is not bound here (binding is what `query()` refuses to do), so a column
/// reference reports `COLUMN` rather than being resolved: the caller already refuses that shape
/// BY NAME when the argument is evaluated, and the message only has to tell the writer which
/// argument was wrong.
fn query_argument_type(arg : Expr) -> String {
  match arg {
    Literal(logical_type~, ..) => logical_type.sql_name()
    _ => "UNKNOWN"
  }
}

///|
/// Parse `query()`'s text into the one SELECT it must hold.
///
/// The batch splitter is the statement splitter the rest of the engine uses, so a `;` inside a
/// string literal or a parenthesis does not divide the text. Empty and blank text produce no
/// statements, which is the same rejection as two statements: DuckDB's "Expected a single SELECT
/// statement" (measured on 2.0.1).
fn parse_query_function_body(
  db : Database,
  text : String,
) -> SelectStmt raise EngineError {
  let statements = match split_sql_statements(text) {
    Ok(parts) => parts
    Err(_) =>
      raise EngineError::parse_at("Expected a single SELECT statement", 0)
  }
  if statements.length() != 1 {
    raise EngineError::parse_at("Expected a single SELECT statement", 0)
  }
  match
    parse_sql_with(
      statements[0],
      db.regex_match_operator_full,
      default_order_descending=db.default_order_descending,
      max_expression_depth=db.max_expression_depth,
      enum_types=db.enums,
      alias_types=db.alias_types,
    ) {
    Ok(Select(query)) => query
    // A text that parses but is not a query statement is DuckDB's "Expected a single SELECT
    // statement"; a text that does not parse keeps its OWN syntax error, which is what the
    // oracle reports for a malformed inner query.
    Ok(_) =>
      raise EngineError::parse_at("Expected a single SELECT statement", 0)
    Err(error) => raise error
  }
}
