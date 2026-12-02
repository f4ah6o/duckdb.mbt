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

The corpus is version-pinned and cumulative:
  - `provenance.json` records the DuckDB tag and commit, each file's upstream path, and the
    sha256 of its bytes; generation refuses a file that no longer matches
  - `cumulative.json` records every file ever ingested and its step count; generation refuses a
    removal or a step-count reduction, so additions accumulate instead of replacing history
"""

import hashlib
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "tests" / "sqllogictest"
OUT = ROOT / "src" / "differential" / "slt_corpus.mbt"
MANIFEST = ROOT / "tests" / "sqllogictest" / "manifest.json"
# Where every ingested file came from: the pinned tag, its upstream path, and the sha256 of the
# bytes. Generation refuses a file whose bytes no longer match, so a local edit cannot be mistaken
# for the upstream artifact.
PROVENANCE = ROOT / "tests" / "sqllogictest" / "provenance.json"
# Append-only record of every file ever ingested and its step count. Generation refuses to run if
# a file disappears or loses steps: the corpus accumulates, it never shrinks.
CUMULATIVE = ROOT / "tests" / "sqllogictest" / "cumulative.json"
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
                    # Keep the row verbatim: a trailing space is part of the value, not padding.
                    # DuckDB's runner compares expected lines without trimming, and
                    # test_trim.test expects LTRIM(' Both ') to answer 'Both '.
                    row = lines[i]
                    # Only a truly EMPTY line ends the result block. A line of spaces is a row
                    # whose value is spaces (test_bar.test expects 80-space bars), and
                    # ExtractExpectedResult checks for an empty line, not a blank-looking one.
                    if row == "":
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


def load_provenance():
    """Load the pin and the per-file origin record, and require an exact covering.

    Every .test in the directory must have one entry and every entry must have one .test. A
    missing entry would make a file's origin unknown; an extra entry would let a dropped file
    hide. The sha256 is checked against the committed bytes so a local edit of an upstream
    artifact fails generation instead of silently changing what the corpus claims to contain.
    """
    if not PROVENANCE.exists():
        sys.exit(str(PROVENANCE) + ": missing; every ingested file needs an origin record")
    payload = json.loads(PROVENANCE.read_text(encoding="utf-8"))
    for field in ("source", "tag", "commit", "files"):
        if not payload.get(field):
            sys.exit(str(PROVENANCE) + ": missing " + field)
    entries = {}
    for record in payload["files"]:
        name = record.get("name")
        if not name or not record.get("upstream") or not record.get("sha256"):
            sys.exit(str(PROVENANCE) + ": entry is missing name/upstream/sha256")
        if name in entries:
            sys.exit(str(PROVENANCE) + ": duplicate entry for " + name)
        entries[name] = record
    return payload, entries


def check_provenance(paths, entries):
    """Fail when the directory and the origin record do not describe exactly the same set."""
    names = {path.name for path in paths}
    missing = sorted(names - set(entries))
    extra = sorted(set(entries) - names)
    if missing:
        sys.exit(str(PROVENANCE) + ": no origin for " + ", ".join(missing))
    if extra:
        sys.exit(str(PROVENANCE) + ": origin entry without a file: " + ", ".join(extra))
    for path in paths:
        expected = entries[path.name]["sha256"]
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual != expected:
            sys.exit(
                str(PROVENANCE)
                + ": "
                + path.name
                + " does not match the pinned upstream bytes (expected "
                + expected
                + ", got "
                + actual
                + ")"
            )


def check_cumulative(files):
    """Refuse to shrink the corpus, then extend the append-only record.

    `cumulative.json` is the history a diff cannot recover: it says a file was once ingested and
    how many steps it had. Removing the file, or re-vendoring an upstream file with fewer steps,
    is a deliberate act that this generator rejects. Adding files is the normal path and simply
    extends the record.
    """
    current = {name: steps for name, steps in files}
    previous = {}
    if CUMULATIVE.exists():
        payload = json.loads(CUMULATIVE.read_text(encoding="utf-8"))
        for record in payload.get("files", []):
            previous[record["name"]] = record
    for name, record in sorted(previous.items()):
        if name not in current:
            sys.exit(
                "corpus shrank: "
                + name
                + " is in "
                + str(CUMULATIVE)
                + " but no longer ingested"
            )
        steps = len(current[name])
        if steps < record["steps"]:
            sys.exit(
                "corpus shrank: "
                + name
                + " had "
                + str(record["steps"])
                + " steps, now has "
                + str(steps)
            )
    merged = []
    for name, steps in sorted(current.items()):
        merged.append(
            {
                "name": name,
                "steps": len(steps),
                "queries": sum(1 for step in steps if step["kind"] == "query"),
            }
        )
    CUMULATIVE.write_text(
        json.dumps(
            {
                "note": "Append-only record of every ingested SQLLogicTest file. The generator "
                "refuses to remove a file or reduce its step count; additions extend this list.",
                "files": merged,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )


def result_rows(name, step):
    """Split expected cells the way SQLLogicTest writes them, then regroup them into rows.

    The cell delimiter is a TAB, never general whitespace: `24 days 04:48:00` is one cell, and so
    is a TIMESTAMP such as `2024-11-15 12:00:00`. Splitting on whitespace cut 73 steps into the
    wrong shape, which made interval and timestamp averages ungradable.

    Spaces inside a cell are DATA. An earlier version stripped every cell, on the theory that
    the files pad columns for readability; the oracle does not agree. DuckDB's own runner reads
    expected lines verbatim (test/sqlite/sqllogic_parser.cpp: ExtractExpectedResult) and compares
    them without trimming (test/sqlite/result_helper.cpp), and test_trim.test needs
    LTRIM('Trailing   ') to answer 'Trailing   ' and LTRIM(' Both ') to answer 'Both '. Stripping
    turned those correct answers into mismatches, so cells are kept exactly as the file writes
    them. Only the tab is a delimiter.

    A multi-column row may be written on one line with tabs or as one value per line, so the
    cells are regrouped by the declared column count. The width comes from the type string only:
    the header of `query I rowsort` names 8 "columns" if the sort mode is counted with it.
    """
    width = max(1, len(step["types"].split()[0])) if step["types"].split() else 1
    cells = [cell for line in step["expected"] for cell in line.split("\t")]
    # DuckDB's SQLLogicTest writer spells an EMPTY STRING as "(empty)" on the result side
    # (test/sqlite/result_helper.cpp), so an upstream expected cell that is exactly "(empty)"
    # denotes the empty string, not those seven characters. Translating it here -- once, at
    # intake -- keeps the generated corpus's data truthful instead of leaving every consumer to
    # special-case the spelling, and it preserves provenance: the upstream .test files are not
    # modified, this is the same kind of documented format rule as "a tab is the cell delimiter".
    cells = ["" if cell == "(empty)" else cell for cell in cells]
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
    provenance, entries = load_provenance()
    check_provenance(paths, entries)
    files = [(p.name, parse_file(p)) for p in paths]
    check_cumulative(files)
    emit(files, load_overrides())
    MANIFEST.write_text(
        json.dumps(
            {
                "source": provenance["source"],
                "tag": provenance["tag"],
                "commit": provenance["commit"],
                "retrievedFrom": provenance.get("retrievedFrom", provenance["source"]),
                "files": [
                    {
                        "name": name,
                        "upstream": entries[name]["upstream"],
                        "sha256": entries[name]["sha256"],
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
