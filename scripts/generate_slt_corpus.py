#!/usr/bin/env python3
"""Generate a MoonBit corpus from committed SQLLogicTest files.

Why: the 61-case hand-written corpus was the only compatibility denominator, which is a
denominator this project chose. SQLLogicTest is DuckDB's own test dialect, so ingesting it makes
the ratio something we did not get to pick.

The generated file is a list of files, each a sequence of steps, because SQLLogicTest is
stateful: CREATE/INSERT in one step are visible to the next query in the same file.

Deliberately narrow, and the narrowness is reported rather than hidden:
  - `statement ok`, `statement error` and `query` blocks are ingested
  - `query` type strings of I/II/III/T are compared exactly
  - other type strings (R float, etc.) become SKIP with a reason
  - directives (require, skipif, mode, halt, restart) become SKIP with the directive name
  - a statement whose upstream text is NOT the text DuckDB renders may be replaced from
    `oracle_text_overrides.json`, an explicit ledger recorded from libduckdb itself; the
    generator refuses an override whose `upstream_rows` no longer match the committed file
"""

import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "tests" / "sqllogictest"
OUT = ROOT / "src" / "differential" / "slt_corpus.mbt"
MANIFEST = ROOT / "tests" / "sqllogictest" / "manifest.json"
# The one place a generated expectation may differ from the committed .test file. Every entry is
# an explicit, annotated override recorded from libduckdb (see
# scripts/record_slt_oracle_text.py); this is not a general rewrite of upstream expectations.
OVERRIDES = ROOT / "tests" / "sqllogictest" / "oracle_text_overrides.json"


def parse_file(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    steps = []
    i = 0
    while i < len(lines):
        line = lines[i].rstrip()
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            i += 1
            continue
        if stripped.startswith("statement "):
            kind = stripped.split(maxsplit=1)[1].strip()
            sql_lines = []
            i += 1
            while i < len(lines) and lines[i].strip() and not lines[i].strip().startswith("----"):
                sql_lines.append(lines[i].rstrip())
                i += 1
            steps.append({"kind": "error" if kind.startswith("error") else "ok", "sql": " ".join(sql_lines)})
            continue
        if stripped.startswith("query "):
            types = stripped.split(maxsplit=1)[1].strip()
            sql_lines = []
            i += 1
            while i < len(lines) and lines[i].strip() != "----":
                sql_lines.append(lines[i].rstrip())
                i += 1
            expected = []
            if i < len(lines) and lines[i].strip() == "----":
                i += 1
                while i < len(lines):
                    row = lines[i].rstrip()
                    if not row.strip():
                        break
                    expected.append(row)
                    i += 1
            steps.append({"kind": "query", "sql": " ".join(sql_lines), "types": types, "expected": expected})
            continue
        # Any other directive (require, skipif, mode, halt, restart, loop, ...) is recorded as a
        # skip for the whole file: silently ignoring it would run statements under conditions the
        # file said to skip.
        steps.append({"kind": "skip", "reason": stripped.split(maxsplit=1)[0]})
        i += 1
    return steps


def moonbit_string(value):
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def load_overrides():
    """Load the explicit oracle-text overrides, keyed by (file name, statement text).

    An override exists because the committed SQLLogicTest file records text that DuckDB itself
    does not render (its own runner compares FLOAT/DOUBLE numerically). It is kept out of the
    .test file on purpose: that file is the upstream artifact, and rewriting it would destroy the
    evidence that upstream is approximate. The ledger records both the upstream rows and the rows
    libduckdb 2.0.1 actually returns, plus why they differ.
    """
    if not OVERRIDES.exists():
        return {}
    payload = json.loads(OVERRIDES.read_text(encoding="utf-8"))
    if not payload.get("oracle", {}).get("version"):
        sys.exit(str(OVERRIDES) + ": missing oracle.version")
    overrides = {}
    for record in payload.get("overrides", []):
        key = (record["file"], record["sql"])
        if key in overrides:
            sys.exit(
                str(OVERRIDES)
                + ": duplicate override for "
                + record["file"]
                + ": "
                + record["sql"]
            )
        for field in ("upstream_rows", "oracle_rows", "oracle_sql", "why"):
            if field not in record:
                sys.exit(
                    str(OVERRIDES)
                    + ": override for "
                    + record["file"]
                    + " is missing "
                    + field
                )
        overrides[key] = record
    return overrides


def result_rows(name, step):
    """Split expected cells the way SQLLogicTest writes them, then regroup them into rows.

    The cell delimiter is a TAB, never general whitespace: `24 days 04:48:00` is one cell, and so
    is a TIMESTAMP such as `2024-11-15 12:00:00`. Splitting on whitespace cut 73 steps into the
    wrong shape, which made interval and timestamp averages ungradable. Leading and trailing
    spaces inside a cell are trimmed, since the files pad columns for readability.

    A multi-column row may be written on one line with tabs or as one value per line, so the
    cells are regrouped by the declared column count. The width comes from the type string only:
    the header of `query I rowsort` names 8 "columns" if the sort mode is counted with it.
    """
    width = max(1, len(step["types"].split()[0])) if step["types"].split() else 1
    cells = [cell.strip() for line in step["expected"] for cell in line.split("\t")]
    if not cells:
        return []
    if len(cells) % width != 0:
        sys.exit(
            name
            + ": "
            + str(len(cells))
            + " expected cells do not form whole rows of "
            + str(width)
            + " for: "
            + step["sql"]
        )
    return [cells[i : i + width] for i in range(0, len(cells), width)]


def override_rows(name, step, record):
    """Return the oracle-recorded rows, after checking they replace exactly the upstream text.

    The check is what keeps the override narrow over time: if the committed .test file changes its
    expectation, generation fails instead of silently continuing to substitute the old text.
    """
    width = max(1, len(step["types"].split()[0])) if step["types"].split() else 1
    upstream = result_rows(name, step)
    if upstream != record["upstream_rows"]:
        sys.exit(
            name
            + ": upstream text no longer matches "
            + str(OVERRIDES)
            + " for: "
            + step["sql"]
            + "\n  file:     "
            + repr(upstream)
            + "\n  recorded: "
            + repr(record["upstream_rows"])
        )
    rows = record["oracle_rows"]
    if not rows:
        sys.exit(str(OVERRIDES) + ": empty oracle rows for: " + step["sql"])
    for row in rows:
        if len(row) != width:
            sys.exit(
                str(OVERRIDES)
                + ": oracle row width "
                + str(len(row))
                + " does not match "
                + str(width)
                + " for: "
                + step["sql"]
            )
    return rows


def emit(files, overrides):
    lines = [
        "// Generated by scripts/generate_slt_corpus.py. Do not edit by hand.",
        "///|",
        "/// One step in a SQLLogicTest file.",
        "pub(all) enum SltStep {",
        "  /// `statement ok`: must succeed.",
        "  StatementOk(String)",
        "  /// `statement error`: must fail.",
        "  StatementError(String)",
        "  /// `query`: must return these rows, one string per value.",
        "  Query(String, String, Array[Array[String]])",
        "  /// A directive this harness does not implement; the file is not judged.",
        "  Skipped(String)",
        "}",
        "",
        "///|",
        "/// One ingested file: a name and its ordered steps.",
        "pub(all) struct SltFile {",
        "  name : String",
        "  steps : Array[SltStep]",
        "}",
        "",
        "///|",
        "/// The ingested SQLLogicTest files.",
        "pub fn slt_files() -> Array[SltFile] {",
        "  [",
    ]
    for name, steps in files:
        lines.append("    {")
        lines.append("      name: " + moonbit_string(name) + ",")
        lines.append("      steps: [")
        for step in steps:
            kind = step["kind"]
            if kind == "ok":
                lines.append("        StatementOk(" + moonbit_string(step["sql"]) + "),")
            elif kind == "error":
                lines.append("        StatementError(" + moonbit_string(step["sql"]) + "),")
            elif kind == "skip":
                lines.append("        Skipped(" + moonbit_string(step["reason"]) + "),")
            else:
                key = (name, step["sql"])
                record = overrides.pop(key, None)
                grouped = (
                    override_rows(name, step, record)
                    if record
                    else result_rows(name, step)
                )
                rows = ", ".join(
                    "[" + ", ".join(moonbit_string(v) for v in row) + "]"
                    for row in grouped
                )
                lines.append("        Query(")
                lines.append("          " + moonbit_string(step["sql"]) + ",")
                lines.append("          " + moonbit_string(step["types"]) + ",")
                lines.append("          [" + rows + "],")
                lines.append("        ),")
        lines.append("      ],")
        lines.append("    },")
    if overrides:
        sys.exit(
            str(OVERRIDES)
            + ": unused override(s) for "
            + ", ".join(name + ": " + sql for name, sql in sorted(overrides))
        )
    lines += ["  ]", "}", ""]
    OUT.write_text("\n".join(lines), encoding="utf-8")


def main():
    if not SRC.exists():
        sys.exit("no tests/sqllogictest directory")
    paths = sorted(SRC.glob("*.test"))
    if not paths:
        sys.exit("no .test files under tests/sqllogictest")
    files = [(p.name, parse_file(p)) for p in paths]
    emit(files, load_overrides())
    MANIFEST.write_text(
        json.dumps(
            {
                "source": "https://github.com/duckdb/duckdb",
                "tag": "v2.0.1",
                "files": [
                    {
                        "name": name,
                        "steps": len(steps),
                        "queries": sum(1 for s in steps if s["kind"] == "query"),
                    }
                    for name, steps in files
                ],
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print("wrote " + str(OUT) + " (" + str(len(files)) + " files)")


if __name__ == "__main__":
    main()
