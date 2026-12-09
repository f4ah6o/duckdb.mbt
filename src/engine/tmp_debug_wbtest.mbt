///|
test "debug quoted date" {
  let db = Database::new()
  let sqls = [
    "CREATE TABLE uc (user_id INT, cause VARCHAR, \"date\" DATE)", "INSERT INTO uc VALUES (1, 'a', '2024-03-18'), (1, 'b', '2024-01-18')",
    "SELECT \"date\" FROM uc ORDER BY \"date\" DESC", "SELECT list(cause ORDER BY \"date\" DESC) FROM uc",
    "SELECT list(cause ORDER BY date DESC) FROM uc",
  ]
  for sql in sqls {
    match db.execute(sql) {
      Ok(output) => println("OK " + text_of(output))
      Err(error) =>
        println("ERR[" + error.category().name() + "] " + error.message())
    }
  }
}
