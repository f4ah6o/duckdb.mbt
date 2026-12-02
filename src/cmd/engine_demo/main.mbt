///|
/// Render one result as `name = value | ...` lines, with NULL spelled out so it can
/// never be mistaken for an empty string.
fn render(names : Array[String], output : @engine.QueryOutput) -> String {
  let lines : Array[String] = []
  for chunk in output.chunks {
    for r = 0; r < chunk.row_count; r = r + 1 {
      let cells : Array[String] = []
      for c = 0; c < chunk.columns.length(); c = c + 1 {
        cells.push(names[c] + "=" + chunk.value_at(r, c).to_canonical_string())
      }
      lines.push(cells.join(" | "))
    }
  }
  lines.join("\n")
}

///|
/// Run one statement and print either its rows or its structured error category.
fn run(db : @engine.Database, sql : String) -> Unit {
  println("sql: " + sql)
  match db.execute(sql) {
    Ok(output) =>
      if output.chunks.length() == 0 {
        println("  ok (no rows)")
      } else {
        println("  schema: " + output.names.join(", "))
        let body = render(output.names, output)
        println("  " + body.replace_all(old="\n", new="\n  "))
      }
    Err(error) =>
      println("  error [" + error.category().name() + "] " + error.message())
  }
}

///|
/// A fixed workload, chosen to show off the P1 subset and its explicit limits.
fn main {
  let db = @engine.Database::new()
  println("pure engine demo (no duckdb, no wasm, no network)")
  run(db, "select 1 as a, 2 + 3 * 4 as b, 10 / 4 as c")
  run(
    db, "select id, label from (values (1, 'a'), (2, NULL), (3, 'c')) as t(id, label) where id >= 2",
  )
  run(db, "select null and false as a, null and true as b, null = null as c")
  run(db, "create table t (id integer, name varchar)")
  run(db, "insert into t values (1, 'one'), (2, 'two')")
  run(db, "select id, name from t where id > 1")
  run(db, "select cast(2.9 as integer) as rounded")
  // A derived table: the inner query is executed and its result is read under the alias. This
  // used to be the "subquery in FROM" refusal.
  run(db, "select s.x from (select 1 as x) as s")
  // DISTINCT is a real operator: the rows below are deduplicated, not one per input row.
  run(db, "select distinct id from t")
  // The regex operators are real operators over the compact in-engine RE2-compatible matcher.
  run(db, "select 'abc' ~ 'b' as a, 'abc' similar to 'a.*' as b")
  // Explicit refusals, so the demo cannot be mistaken for full DuckDB compatibility.
  run(db, "select * from lateral (select 1) as s")
  run(db, "select 1 % 0 as a")
}
