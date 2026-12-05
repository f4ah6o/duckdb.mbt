///|
/// `entropy(expr)`, pinned against DuckDB 2.0.0.
///
/// Every expectation below was MEASURED on the 2.0.0 CLI first and then reproduced here; none
/// was copied from this engine's own output. The aggregate is the base-2 Shannon entropy of the
/// group's value frequencies, over the SAME buckets `mode` counts (non-NULL values keyed by the
/// engine's canonical value text), and the group's own ORDER BY cannot change it.
///
/// The arithmetic is DuckDB's arrangement of the identity, not the textbook
/// `-sum(p * log2(p))`: it sums `p * log2(count)` per bucket and subtracts that from
/// `log2(total)`. The two arrangements differ in the last bit, and the measured answers follow
/// DuckDB's (`printf('%.17g', ...)` pins the exact DOUBLE).
test "entropy: the base-2 Shannon entropy of the frequency buckets" {
  let db = Database::new()
  // The corpus's measured case: counts {3,2} answer 0.9709505944546686, rounded to 0.970951.
  inspect(
    text_of(
      run(
        db, "select entropy(v), round(entropy(v), 6) from (values (1),(1),(1),(2),(2)) t(v)",
      ),
    ),
    content="0.9709505944546686|0.970951",
  )
  // The last-bit witness: counts {2,1}. The textbook arrangement answers ...956 here, while
  // DuckDB and this engine answer ...945, so the formula really is the measured one.
  inspect(
    text_of(
      run(
        db, "select printf('%.17g', entropy(v)) from (values (1),(1),(2)) t(v)",
      ),
    ),
    content="0.91829583405448945",
  )
  // Base 2, not nats: three equiprobable values are log2(3) and five are log2(5).
  inspect(
    text_of(
      run(
        db, "select printf('%.17g', entropy(v)) from (values (1),(2),(3)) t(v)",
      ),
    ),
    content="1.5849625007211561",
  )
  inspect(
    text_of(
      run(
        db, "select printf('%.17g', entropy(v)) from (values (1),(2),(3),(4),(5)) t(v)",
      ),
    ),
    content="2.3219280948873622",
  )
  // One distinct value has no uncertainty, so the answer is 0 -- and so is an EMPTY group and
  // an all-NULL group (measured: DuckDB answers 0.0, not NULL, for all three).
  inspect(
    text_of(run(db, "select entropy(v) from (values (7),(7)) t(v)")),
    content="0",
  )
  inspect(
    text_of(run(db, "select entropy(v) from (select 1 v where false) t(v)")),
    content="0",
  )
  inspect(
    text_of(
      run(
        db, "select entropy(v) from (values (NULL::INTEGER),(NULL::INTEGER)) t(v)",
      ),
    ),
    content="0",
  )
  // Two distinct values, one each: one full bit.
  inspect(
    text_of(run(db, "select entropy(v) from (values ('a'),('b')) t(v)")),
    content="1",
  )
}

///|
/// The bucket equality is MODE's rule, not a second one: every NaN is one bucket, `-0.0` shares
/// 0.0's bucket, and the bucket key is the canonical value text so VARCHAR, BOOLEAN and DATE
/// arguments count the same way.
test "entropy: bucket equality follows the mode bucket rule" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select mode(v)::varchar, printf('%.17g', entropy(v)) from (values ('nan'::double), ('nan'::double), ('nan'::double), (1.0), (1.0)) t(v)",
      ),
    ),
    content="nan|0.97095059445466858",
  )
  // FLOAT: the same three NaN values are one bucket, and the CAST to VARCHAR says `nan`
  // (measured: DuckDB writes lowercase `nan` for both widths).
  inspect(
    text_of(
      run(
        db, "select mode(v)::varchar, printf('%.17g', entropy(v)) from (values ('nan'::float), ('nan'::float), ('nan'::float), (1.0), (1.0)) t(v)",
      ),
    ),
    content="nan|0.97095059445466858",
  )
  // -0.0 and 0.0 are one SQL value, so they are one bucket and the answer is 0.
  inspect(
    text_of(
      run(
        db, "select entropy(v) from (values (0.0::double), (-0.0::double)) t(v)",
      ),
    ),
    content="0",
  )
  // Non-float arguments are bucketed by value too, exactly as MODE counts them.
  inspect(
    text_of(run(db, "select entropy(v) from (values (true),(false)) t(v)")),
    content="1",
  )
  inspect(
    text_of(
      run(
        db, "select entropy(v) from (values (date '2020-01-01'),(date '2020-01-02')) t(v)",
      ),
    ),
    content="1",
  )
}

///|
/// DISTINCT, the aggregate's OWN ORDER BY, and the declared type.
///
/// `entropy(DISTINCT v)` keeps one row per distinct value, so the buckets become one-per-value:
/// two distinct values out of any repetition count answer 1. The ORDER BY is provably a no-op
/// (the multiset decides the answer), and the result is DOUBLE for every argument type.
test "entropy(distinct ...) and entropy's declared type" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select entropy(DISTINCT v), entropy(v) from (values (1),(1),(2)) t(v)",
      ),
    ),
    content="1|0.9182958340544894",
  )
  inspect(
    text_of(
      run(
        db, "select printf('%.17g', entropy(DISTINCT v)) from (select i % 3 v from range(6) t(i)) t(v)",
      ),
    ),
    content="1.5849625007211561",
  )
  inspect(
    text_of(
      run(
        db, "select typeof(entropy(i)), typeof(entropy(v)) from (values (1, 'a')) t(i, v)",
      ),
    ),
    content="DOUBLE|DOUBLE",
  )
  // The aggregate ORDER BY is accepted as the no-op it is (measured on 2.0.0: both spellings
  // answer 0.9182958340544894 for this group).
  inspect(
    text_of(
      run(
        db, "select entropy(v ORDER BY v DESC), entropy(v) from (values (1),(1),(2)) t(v)",
      ),
    ),
    content="0.9182958340544894|0.9182958340544894",
  )
  // DuckDB's parameter name for the one argument is `x` (`entropy(x ANY) -> DOUBLE`), so the
  // named-argument spelling binds.
  inspect(
    text_of(run(db, "select entropy(x := v) from (values (1),(1),(2)) t(v)")),
    content="0.9182958340544894",
  )
}

///|
/// ENTROPY as a window aggregate reads the frame's buckets, exactly as the grouped form reads a
/// group's; the whole-partition `OVER ()` frame is the whole input.
///
/// Measured on 2.0.0, matching the `mode_rewrite.test` corpus step for the whole-partition form.
/// The frame values are DuckDB's: 0, 0, 1, 0 over the two-row frames below.
test "window: entropy reads the frame's frequency buckets" {
  let db = Database::new()
  inspect(
    text_of(
      run(
        db, "select mode(v) over ()::varchar, round(entropy(v) over (), 6) from (values ('nan'::double), ('nan'::double), ('nan'::double), (1.0), (1.0)) t(v) limit 1",
      ),
    ),
    content="nan|0.970951",
  )
  inspect(
    text_of(
      run(
        db, "select i, entropy(v) over (order by i rows between 1 preceding and current row) from (values (1, 1), (2, 1), (3, 2), (4, 2)) t(i, v) order by i",
      ),
    ),
    content="1|0 ; 2|0 ; 3|1 ; 4|0",
  )
}
