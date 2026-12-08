import { test } from "node:test";
import assert from "node:assert/strict";
import { parseImports, stripComments } from "./moon_pkg.mjs";

const paths = (text) => parseImports(text).map((entry) => entry.path);

test("plain import block: aliases and comments are not imports", () => {
  const text = [
    "// comment with a quoted \"/fake/path\" that must be ignored",
    "import {",
    "  \"moonbitlang/core/string\" @str,",
    "  \"moonbitlang/core/bigint\" @big, // trailing comment",
    "}",
  ].join("\n");
  assert.deepEqual(paths(text), ["moonbitlang/core/string", "moonbitlang/core/bigint"]);
});

test("test-import and wbtest-import blocks are scanned", () => {
  const text = [
    "test-import {",
    "  \"moonbitlang/core/test\",",
    "}",
    "wbtest-import {",
    "  \"moonbitlang/core/debug\",",
    "}",
  ].join("\n");
  assert.deepEqual(paths(text), ["moonbitlang/core/test", "moonbitlang/core/debug"]);
});

test("a for \"test\" marker is not a dependency", () => {
  const text = [
    "import {",
    "  \"moonbitlang/core/string\" @str,",
    "} for \"test\"",
    "import {",
    "  \"moonbitlang/core/bigint\" @big,",
    "} for \"wbtest\"",
  ].join("\n");
  assert.deepEqual(paths(text), ["moonbitlang/core/string", "moonbitlang/core/bigint"]);
});

test("brace on the next line and CRLF endings are handled", () => {
  const text = "import\r\n{\r\n  \"f4ah6o/duckdb\" @duckdb,\r\n}\r\n";
  assert.deepEqual(paths(text), ["f4ah6o/duckdb"]);
});

test("an import outside a block is still collected", () => {
  assert.deepEqual(paths("import \"f4ah6o/duckdb\"\n"), ["f4ah6o/duckdb"]);
});

test("stripComments keeps string literals and drops both comment forms", () => {
  const text = "a // tail\nb /* block\nstill */ c \"// kept\"";
  const stripped = stripComments(text);
  assert.ok(!stripped.includes("tail"));
  assert.ok(!stripped.includes("block"));
  assert.ok(stripped.includes("\"// kept\""));
});
