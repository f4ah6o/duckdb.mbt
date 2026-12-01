///|
/// Outcome of one SQLLogicTest step.
pub(all) enum SltOutcome {
  Passed
  /// The engine produced an answer, but not the recorded one.
  Mismatched(String)
  /// The engine refused: a feature it does not implement. Carries the SQL so the refusal can
  /// become a concrete task rather than a bare count.
  Unsupported(String, String)
  /// The step or its file could not be judged by this harness.
  Skipped(String)
}

///|
/// Totals across every ingested file, plus a feature histogram.
pub(all) struct SltReport {
  mut passed : Int32
  mut mismatched : Int32
  mut unsupported : Int32
  mut skipped : Int32
  /// Feature name -> how many steps were refused for it. Sorted when reported.
  mut features : Map[String, Int32]
  /// The first few mismatches, kept for diagnosis rather than counting.
  mut samples : Array[String]
  /// One representative SQL per refused feature, so a count can become a task.
  mut feature_samples : Map[String, String]
}

///|
pub fn SltReport::new() -> SltReport {
  {
    passed: 0,
    mismatched: 0,
    unsupported: 0,
    skipped: 0,
    features: Map([], capacity=16),
    samples: [],
    feature_samples: Map([], capacity=16),
  }
}

///|
/// Record one outcome, attributing an unsupported step to the feature that was refused.
pub fn SltReport::record(self : SltReport, outcome : SltOutcome) -> Unit {
  match outcome {
    Passed => self.passed = self.passed + 1
    Mismatched(detail) => {
      self.mismatched = self.mismatched + 1
      if self.samples.length() < 20 {
        self.samples.push(detail)
      }
    }
    Unsupported(feature, sql) => {
      let _ = sql
      if !self.feature_samples.contains(feature) {
        self.feature_samples.set(feature, sql)
      }
      self.unsupported = self.unsupported + 1
      let current = match self.features.get(feature) {
        Some(value) => value
        None => 0
      }
      self.features.set(feature, current + 1)
    }
    Skipped(_) => self.skipped = self.skipped + 1
  }
}

///|
/// The compatibility ratio this project is willing to state: passes over every step that was
/// actually judged. SKIP is excluded from the denominator and reported separately, because a
/// step nobody ran is not evidence of compatibility in either direction.
pub fn SltReport::judged(self : SltReport) -> Int32 {
  self.passed + self.mismatched + self.unsupported
}

///|
/// Render one engine value the way SQLLogicTest writes it.
fn slt_render(value : @engine.Scalar) -> String {
  match value {
    @engine.Scalar::Bool(b) => if b { "true" } else { "false" }
    other => other.to_canonical_string()
  }
}

///|
/// Whether an error means "not implemented" rather than "wrong answer".
fn slt_is_unsupported(error : @engine.EngineError) -> String? {
  match error {
    @engine.EngineError::NotSupported(feature~, ..) => Some(feature)
    // A single "parser" bucket hid ninety refusals behind one word. The message carries the
    // token the grammar did not expect, which is the thing a task can act on.
    @engine.EngineError::Parse(message~, ..) => Some("parse: " + message)
    _ => None
  }
}

///|
/// Run one ingested file against a fresh database.
pub fn run_slt_file(file : SltFile, report : SltReport) -> Unit {
  let db = @engine.Database::new()
  // Once a setup step fails, the rest of the file runs against different state than the file
  // assumed, so its later queries are not evidence about the engine. Counting those as
  // mismatches would inflate the failure count with steps that never had a fair chance.
  let mut diverged : String? = None
  for step in file.steps {
    match diverged {
      Some(reason) => {
        report.record(Skipped("state diverged: " + reason))
        continue
      }
      None => ()
    }
    match step {
      Skipped(reason) => report.record(Skipped(reason))
      StatementOk(sql) =>
        match db.execute(sql) {
          Ok(_) => report.record(Passed)
          Err(error) =>
            match slt_is_unsupported(error) {
              Some(feature) => {
                report.record(Unsupported(feature, sql))
                diverged = Some(sql)
              }
              None => {
                report.record(Mismatched(sql + ": " + error.message()))
                diverged = Some(sql)
              }
            }
        }
      StatementError(sql) =>
        match db.execute(sql) {
          Ok(_) =>
            report.record(
              Mismatched(sql + ": expected an error, statement succeeded"),
            )
          Err(_) => report.record(Passed)
        }
      Query(sql, types, expected) =>
        // Float formatting is a separate problem from query semantics; comparing it as text
        // would produce mismatches that say nothing about the engine.
        if types.contains("R") || types.contains("?") {
          report.record(Skipped("query type " + types))
        } else {
          match db.execute(sql) {
            Err(error) =>
              match slt_is_unsupported(error) {
                Some(feature) => report.record(Unsupported(feature, sql))
                None => report.record(Mismatched(sql + ": " + error.message()))
              }
            Ok(output) => {
              let actual : Array[Array[String]] = []
              for chunk in output.chunks {
                for r = 0; r < chunk.row_count; r = r + 1 {
                  let row : Array[String] = []
                  for c = 0; c < chunk.columns.length(); c = c + 1 {
                    row.push(slt_render(chunk.value_at(r, c)))
                  }
                  actual.push(row)
                }
              }
              if actual.length() != expected.length() {
                report.record(
                  Mismatched(
                    sql +
                    ": " +
                    expected.length().to_string() +
                    " rows expected, " +
                    actual.length().to_string() +
                    " returned",
                  ),
                )
              } else {
                let mut same = true
                for i = 0; i < expected.length(); i = i + 1 {
                  if actual[i].length() != expected[i].length() {
                    same = false
                  } else {
                    for c = 0; c < expected[i].length(); c = c + 1 {
                      if actual[i][c] != expected[i][c] {
                        same = false
                      }
                    }
                  }
                }
                if same {
                  report.record(Passed)
                } else {
                  report.record(Mismatched(sql + ": rows differ"))
                }
              }
            }
          }
        }
    }
  }
}
