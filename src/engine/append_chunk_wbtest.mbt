///|
test "append_chunk validates before mutation and copies sliced storage" {
  let db = Database::new()
  guard db.execute("CREATE TABLE capture (v BIGINT)") is Ok(_) else {
    fail("could not create test table")
  }
  guard db.execute("INSERT INTO capture VALUES (11)") is Ok(_) else {
    fail("could not seed pending rows")
  }
  let data = FixedArray::from_array([10L, 20L, 30L])
  let validity = ValidityBitmap::new(3, true)
  validity.set(2, false)
  let valid = Column::from_data_with_validity(BigInt, Int64(data), validity).slice(
    1, 2,
  )
  let malformed = { ..valid, validity: { words: [], length: 3, }, }
  let bad : Chunk = { types: [BigInt], columns: [malformed], row_count: 2, }
  assert_true(db.append_chunk("capture", ["v"], bad) is Err(_))
  let chunk : Chunk = { types: [BigInt], columns: [valid], row_count: 2, }
  assert_eq(db.append_chunk("capture", ["v"], chunk), Ok(2))
  data[1] = 999L
  validity.set(2, true)
  guard db.execute("SELECT rowid, v FROM capture ORDER BY rowid") is Ok(output) else {
    fail("could not query appended rows")
  }
  let result = output.chunks[0]
  assert_true(result.value_at(0, 0) is Int(0L))
  assert_true(result.value_at(0, 1) is Int(11L))
  assert_true(result.value_at(1, 0) is Int(1L))
  assert_true(result.value_at(1, 1) is Int(20L))
  assert_true(result.value_at(2, 0) is Int(2L))
  assert_true(result.value_at(2, 1) is Null)
}

///|
test "discard_table_prefix releases rows without reusing IDs" {
  let db = Database::new()
  ignore(db.execute("CREATE TABLE capture (v BIGINT)"))
  ignore(db.execute("INSERT INTO capture VALUES (1), (2), (3)"))
  assert_true(db.discard_table_prefix("capture", 4) is Err(_))
  assert_eq(db.discard_table_prefix("capture", 2), Ok(()))
  ignore(db.execute("INSERT INTO capture VALUES (4)"))
  guard db.execute("SELECT rowid, v FROM capture ORDER BY rowid") is Ok(output) else {
    fail("could not query retained rows")
  }
  let result = output.chunks[0]
  assert_eq(result.row_count, 2)
  assert_true(result.value_at(0, 0) is Int(2L))
  assert_true(result.value_at(0, 1) is Int(3L))
  assert_true(result.value_at(1, 0) is Int(3L))
  assert_true(result.value_at(1, 1) is Int(4L))
}
