///|
/// Run one statement and render its result as canonical text, or its error category.
fn alter_run(db : Database, sql : String) -> String {
  match db.execute(sql) {
    Ok(output) => {
      let rows : Array[String] = []
      for chunk in output.chunks {
        for r = 0; r < chunk.row_count; r = r + 1 {
          let cells : Array[String] = []
          for c = 0; c < chunk.columns.length(); c = c + 1 {
            cells.push(chunk.value_at(r, c).to_canonical_string())
          }
          rows.push(cells.join(" | "))
        }
      }
      rows.join(" ; ")
    }
    Err(error) => "ERROR[" + error.category().name() + "]"
  }
}

///|
/// `ALTER TABLE ... ALTER COLUMN ... TYPE <type> USING (<expr>)` rewrites every stored row.
///
/// The expression runs against the OLD row (the column keeps its old type while it is read), and
/// its result is cast to the declared type. The first statement is the corpus shape from
/// test_lambda_with_struct_aliases.test; every expected answer below is DuckDB 2.0.1's.
test "alter column type using: rewrites every row with the expression" {
  let db = Database::new()
  inspect(alter_run(db, "create table test (a varchar[])"), content="")
  inspect(
    alter_run(
      db, "insert into test values (null), ([]), (['asdf']), (['qwer', 'CXZASDF'])",
    ),
    content="",
  )
  inspect(
    alter_run(
      db, "alter table test alter column a type struct(title varchar)[] using (list_transform(a, lambda x: {'title': x}))",
    ),
    content="",
  )
  inspect(
    alter_run(db, "select a from test order by all"),
    content="[] ; [{'title': asdf}] ; [{'title': qwer}, {'title': CXZASDF}] ; NULL",
  )
  // The expression may name other columns of the same row, and the declared target type is what
  // the result is cast to.
  inspect(alter_run(db, "create table tt (a varchar, b integer)"), content="")
  inspect(
    alter_run(db, "insert into tt values ('1', 10), ('2', 20)"),
    content="",
  )
  inspect(
    alter_run(
      db, "alter table tt alter column a type integer using (a::integer)",
    ),
    content="",
  )
  inspect(
    alter_run(db, "select typeof(a), a, b from tt order by b"),
    content="INTEGER | 1 | 10 ; INTEGER | 2 | 20",
  )
  inspect(
    alter_run(
      db, "alter table tt alter column b type varchar using (b::varchar || '-')",
    ),
    content="",
  )
  inspect(
    alter_run(db, "select typeof(b), b from tt order by b"),
    content="VARCHAR | 10- ; VARCHAR | 20-",
  )
}

///|
/// A failed rewrite leaves the stored rows and the declared type untouched, a UNIQUE column cannot
/// be retyped at all, and the forms this engine has not measured are refused by name.
///
/// Measured on 2.0.1: a conversion failure reports the Conversion error and the column keeps its
/// old type; a UNIQUE (or PRIMARY KEY) column is the Binder error "Cannot change the type of a
/// column that has a UNIQUE or PRIMARY KEY constraint specified"; a NOT NULL violation during the
/// rewrite is a Constraint error with the table unchanged; and an unknown column is the Binder
/// error `Table "ff" does not have a column with name "z"`.
test "alter column type using: failures and refused forms" {
  let db = Database::new()
  inspect(alter_run(db, "create table ff (s varchar)"), content="")
  inspect(alter_run(db, "insert into ff values ('1'), ('x')"), content="")
  inspect(
    alter_run(
      db, "alter table ff alter column s type integer using (s::integer)",
    ),
    content="ERROR[conversion]",
  )
  inspect(
    alter_run(db, "select typeof(s), s from ff order by s"),
    content="VARCHAR | 1 ; VARCHAR | x",
  )
  // NOT NULL is allowed on the column, and the rewritten rows are checked against it.
  inspect(alter_run(db, "create table nn (v varchar not null)"), content="")
  inspect(alter_run(db, "insert into nn values ('a'), ('b')"), content="")
  inspect(
    alter_run(db, "alter table nn alter column v type integer using (null)"),
    content="ERROR[constraint]",
  )
  inspect(
    alter_run(db, "select typeof(v), v from nn order by v"),
    content="VARCHAR | a ; VARCHAR | b",
  )
  // UNIQUE is refused before anything is read.
  inspect(alter_run(db, "create table uu (v varchar unique)"), content="")
  inspect(alter_run(db, "insert into uu values ('a')"), content="")
  inspect(
    alter_run(db, "alter table uu alter column v type integer using (1)"),
    content="ERROR[binder]",
  )
  // An empty table still takes the new type: the rewrite binds the expression even with no rows.
  inspect(alter_run(db, "create table ee (a varchar)"), content="")
  inspect(
    alter_run(
      db, "alter table ee alter column a type integer using (a::integer)",
    ),
    content="",
  )
  inspect(alter_run(db, "insert into ee values (5)"), content="")
  inspect(alter_run(db, "select typeof(a), a from ee"), content="INTEGER | 5")
  // Unknown column and unknown table are the oracle's own rejections.
  inspect(
    alter_run(db, "alter table ff alter column z type integer using (1)"),
    content="ERROR[binder]",
  )
  inspect(
    alter_run(db, "alter table nope alter column a type integer using (1)"),
    content="ERROR[catalog]",
  )
  // The plain TYPE rewrite and the other ALTER TABLE forms are refused BY NAME rather than
  // approximated: their conversion/catalog rules were not measured here.
  inspect(
    alter_run(db, "alter table ff alter column s type integer"),
    content="ERROR[not_supported]",
  )
  inspect(
    alter_run(db, "alter table ff add column c integer"),
    content="ERROR[not_supported]",
  )
  inspect(
    alter_run(db, "alter table ff rename to gg"),
    content="ERROR[not_supported]",
  )
}
