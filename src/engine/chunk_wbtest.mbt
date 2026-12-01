///|
test "chunk: construction checks its invariants" {
  let a = Column::from_data(LogicalType::Integer, ColumnData::Int32([1, 2, 3]))
  let b = Column::from_data(
    LogicalType::Varchar,
    ColumnData::Varchar(["a", "b", "c"]),
  )
  let chunk = Chunk::make([LogicalType::Integer, LogicalType::Varchar], [a, b])
  match chunk {
    Ok(c) => {
      inspect(c.row_count, content="3")
      inspect(c.value_at(1, 1).to_canonical_string(), content="b")
    }
    Err(message) => fail(message)
  }
  // A declared type that disagrees with the stored column must be rejected, not coerced.
  let bad = Chunk::make([LogicalType::BigInt], [a])
  inspect(bad is Err(_), content="true")
  let mismatched = Chunk::make([LogicalType::Integer], [a, b])
  inspect(mismatched is Err(_), content="true")
}

///|
test "chunk: reslice is lossless and chunk-size independent" {
  let values = FixedArray::makei(10, fn(i) { i.to_int64() })
  let column = Column::from_data(LogicalType::BigInt, ColumnData::Int64(values))
  let chunk = Chunk::make([LogicalType::BigInt], [column])
  match chunk {
    Ok(c) =>
      for size in [1, 3, 10, 11] {
        let parts = c.reslice(size)
        let mut seen = 0
        let values_out : Array[Int64] = []
        for part in parts {
          inspect(part.row_count <= size, content="true")
          seen = seen + part.row_count
          for r = 0; r < part.row_count; r = r + 1 {
            match part.value_at(r, 0) {
              Int(v) => values_out.push(v)
              _ => fail("unexpected non-integer value")
            }
          }
        }
        inspect(seen, content="10")
        inspect(values_out.length(), content="10")
        inspect(values_out[9], content="9")
      }
    Err(message) => fail(message)
  }
}

///|
test "chunk: config validation" {
  inspect(EngineConfig::default().vector_size, content="2048")
  inspect(EngineConfig::default().validate() is Ok(_), content="true")
  inspect({ vector_size: 0, }.validate() is Err(_), content="true")
}
