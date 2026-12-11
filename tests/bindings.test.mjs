// Behavioural tests for the npm entry points. Run after `bash scripts/build-bindings.sh`:
//   node --test tests/bindings.test.mjs
//
// These assert the boundary the README promises: synchronous queries, DuckDB-shaped numbers,
// and errors that carry a category instead of throwing strings.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

const here = dirname(fileURLToPath(import.meta.url));
const dist = resolve(here, "../packages/duckdb/dist/bindings");
const { Database, DuckDBError } = await import(resolve(dist, "js.mjs"));

test("query returns objects keyed by column name", () => {
  const db = new Database();
  const rows = db.query("SELECT 1 AS a, 'x' AS b, NULL AS c");
  assert.deepEqual(rows, [{ a: 1, b: "x", c: null }]);
  db.close();
});

test("queryResult reports columns and rowCount", () => {
  const db = new Database();
  const result = db.queryResult("SELECT 1 AS a UNION ALL SELECT 2");
  assert.deepEqual(result.columns, ["a"]);
  assert.equal(result.rowCount, 2);
  assert.deepEqual(result.rows, [{ a: 1 }, { a: 2 }]);
  db.close();
});

test("integer aggregates and decimals cross as numbers", () => {
  const db = new Database();
  db.register("sales", [
    { region: "Aichi", amount: 1200 },
    { region: "Tokyo", amount: 1800 },
    { region: "Aichi", amount: 900 },
  ]);
  assert.deepEqual(
    db.query("SELECT region, SUM(amount) AS total FROM sales GROUP BY region ORDER BY region"),
    [
      { region: "Aichi", total: 2100 },
      { region: "Tokyo", total: 1800 },
    ],
  );
  assert.deepEqual(db.query("SELECT 1.5 AS d, 0.1 AS e"), [{ d: 1.5, e: 0.1 }]);
  db.close();
});

test("values a JS number cannot hold exactly stay text", () => {
  const db = new Database();
  const [row] = db.query(
    "SELECT 9007199254740993::BIGINT AS big, 1.2345678901234567890123456789::DECIMAL(38,28) AS exact",
  );
  assert.equal(row.big, "9007199254740993");
  assert.equal(row.exact, "1.2345678901234567890123456789");
  db.close();
});

test("non-finite floats keep DuckDB's to_json spelling", () => {
  const db = new Database();
  const [row] = db.query(
    "SELECT 'nan'::DOUBLE AS n, 'inf'::DOUBLE AS p, '-inf'::DOUBLE AS m, 1.000000000000000::DECIMAL(16,15) AS one",
  );
  assert.deepEqual([row.n, row.p, row.m], ["NaN", "Infinity", "-Infinity"]);
  assert.equal(row.one, 1);
  db.close();
});

test("registerCsv handles quotes, CRLF and a custom delimiter", () => {
  const db = new Database();
  db.registerCsv("people", 'name,note\r\n"Ada","a, ""b"""\r\nGrace,plain\r\n');
  assert.deepEqual(
    db.query("SELECT name, note FROM people ORDER BY name"),
    [
      { name: "Ada", note: 'a, "b"' },
      { name: "Grace", note: "plain" },
    ],
  );
  db.registerCsv("pairs", "1:one\n2:two\n", { header: false, delimiter: ":" });
  assert.deepEqual(db.query("SELECT * FROM pairs ORDER BY column0"), [
    { column0: 1, column1: "one" },
    { column0: 2, column1: "two" },
  ]);
  db.close();
});

test("a mid-field quote is literal instead of swallowing the rest of the file", () => {
  const db = new Database();
  db.registerCsv("q", 'a,b\nx"y,z\n');
  assert.deepEqual(db.query("SELECT * FROM q"), [{ a: 'x"y', b: "z" }]);
  db.close();
});

test("errors carry the engine category and a closed handle is rejected", () => {
  const db = new Database();
  assert.throws(
    () => db.query("SELECT * FROM missing_table"),
    (err) =>
      err instanceof DuckDBError &&
      err.code === "catalog" &&
      /missing_table/.test(err.message),
  );
  db.close();
  assert.throws(() => db.query("SELECT 1"), { code: "invalid_handle" });
  assert.throws(
    () => db.register("t", [{ a: 1 }]),
    { code: "invalid_handle" },
  );
});

test("an empty register does not drop the existing table", () => {
  const db = new Database();
  db.register("t", [{ a: 1 }]);
  assert.throws(() => db.register("t", []), { code: "invalid_input" });
  assert.throws(
    () => db.register("t", [{ a: 1 }, { b: 2 }]),
    { code: "invalid_input" },
  );
  assert.deepEqual(db.query("SELECT a FROM t"), [{ a: 1 }]);
  db.close();
});

test("a failed register restores the previous table", () => {
  const db = new Database();
  db.register("t", [{ a: 1 }]);
  assert.throws(
    () => db.register("t", [{ a: 1 }, { a: 2n ** 70n }]),
    { code: "conversion" },
  );
  assert.deepEqual(db.query("SELECT a FROM t"), [{ a: 1 }]);
  // The rollback leaves no open transaction behind, so the next register can start its own.
  db.register("t", [{ a: 3 }]);
  assert.deepEqual(db.query("SELECT a FROM t"), [{ a: 3 }]);
  db.close();
});

test("register inside an open transaction does not abort it", () => {
  const db = new Database();
  db.execute("BEGIN");
  db.register("t", [{ a: 7 }]);
  assert.deepEqual(db.query("SELECT a FROM t"), [{ a: 7 }]);
  db.execute("ROLLBACK");
  assert.throws(() => db.query("SELECT a FROM t"), { code: "catalog" });
  db.close();
});

test("duplicate column names are refused instead of silently merged", () => {
  const db = new Database();
  assert.throws(
    () => db.query("SELECT 1 AS a, 2 AS a"),
    { code: "duplicate_column" },
  );
  db.close();
});

test("the wasm-gc loader serves the same Database API", async () => {
  const { loadDuckDB } = await import(resolve(dist, "wasm.mjs"));
  const bytes = readFileSync(resolve(dist, "core.wasm"));
  const module = await loadDuckDB(bytes);
  const db = new module.Database();
  assert.deepEqual(db.query("SELECT 2 + 2 AS n"), [{ n: 4 }]);
  db.close();
});
