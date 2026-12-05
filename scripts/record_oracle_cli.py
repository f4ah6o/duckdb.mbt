#!/usr/bin/env python3
"""Record DuckDB observations for the differential corpus using the duckdb CLI.

Why: the native binding recorder (issue 0004) needs libduckdb, which is not available
on every machine. The CLI produces the same engine's answers, so a recording made here
is the same oracle observation, and it can be regenerated without building anything.

Re-recording is an explicit act: it rewrites files under tests/differential/recorded/
and should be reviewed as a compatibility migration, never done implicitly by tests.
"""
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
CASES = ROOT / "tests" / "differential" / "cases.json"
OUT_DIR = ROOT / "tests" / "differential" / "recorded"


def version() -> str:
    duckdb = shutil.which("duckdb")
    if not duckdb:
        sys.exit("duckdb CLI not found on PATH")
    out = subprocess.run(
        [duckdb, "-noheader", "-list", "-c", "select version()"],
        capture_output=True,
        text=True,
        check=True,
    )
    return out.stdout.strip()


def json_safe(value):
    # Python writes bare Infinity/NaN, which are not valid JSON and break every other
    # consumer, including this project's own pin checker. Non-finite doubles become an
    # object so a VARCHAR reading "Infinity" can never be mistaken for a number.
    if isinstance(value, float):
        if value != value:
            return {"__nonfinite__": "nan"}
        if value == float("inf"):
            return {"__nonfinite__": "inf"}
        if value == float("-inf"):
            return {"__nonfinite__": "-inf"}
        return value
    if isinstance(value, dict):
        return {k: json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [json_safe(v) for v in value]
    return value

def run_sql(sql: str, dbpath: str = None, json_output: bool = False):
    args = ["duckdb"]
    if json_output:
        args.append("-json")
    if dbpath:
        args.append(dbpath)
    args += ["-c", sql]
    return subprocess.run(args, capture_output=True, text=True)

def main() -> None:
    text = version()
    payload = json.loads(CASES.read_text(encoding="utf-8"))
    recorded = []
    for case in payload["cases"]:
        # Setup statements establish state and are allowed to fail: a rejected insert must
        # leave the table unchanged, and `duckdb -c "a; b"` aborts at the first error, so the
        # statements run one at a time against a temporary database file whose state is what
        # the final query observes.
        setup = list(case.get("setup", []))
        setup_outcomes = []
        tmpdir = tempfile.mkdtemp(prefix="duckdb-oracle-") if setup else None
        try:
            dbpath = os.path.join(tmpdir, "oracle.db") if setup else None
            if setup:
                # Setup statements establish state and are allowed to fail: a rejected insert
                # must leave the table unchanged, and `duckdb -c "a; b"` aborts at the first
                # error, so each statement runs on its own against one database file.
                for statement in setup:
                    # Each setup statement is an observation: a statement that is meant to
                    # fail must fail on both engines, and with the same error class.
                    res = run_sql(statement, dbpath)
                    if res.returncode == 0:
                        setup_outcomes.append({"ok": True})
                    else:
                        setup_outcomes.append({
                            "error": res.stderr.strip().splitlines()[0]
                            if res.stderr
                            else "error"
                        })
            proc = run_sql(case["sql"], dbpath, json_output=True)
            if proc.returncode != 0:
                recorded.append({
                    "name": case["name"],
                    "sql": case["sql"],
                    "columns": [],
                    "setupOutcomes": setup_outcomes,
                    "error": proc.stderr.strip().splitlines()[0] if proc.stderr else "error",
                })
                continue
            # The schema is part of the answer. DESCRIBE reports it without depending on the
            # JSON encoding, and it still works when the result set is empty.
            described = run_sql("describe " + case["sql"], dbpath, json_output=True)
            columns = []
            if described.returncode == 0 and described.stdout.strip():
                columns = [
                    {"name": entry["column_name"], "type": entry["column_type"]}
                    for entry in json.loads(described.stdout)
                ]
            else:
                raise SystemExit(
                    "cannot describe " + case["name"] + ": " + described.stderr.strip()
                )
            recorded.append({
                "name": case["name"],
                "sql": case["sql"],
                "columns": columns,
                "setupOutcomes": setup_outcomes,
                "rows": json_safe(json.loads(proc.stdout)) if proc.stdout.strip() else [],
            })
        finally:
            if tmpdir is not None:
                shutil.rmtree(tmpdir, ignore_errors=True)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    target = OUT_DIR / ("duckdb-" + text.replace("v", "") + "-cli.json")
    target.write_text(
        json.dumps(
            {
                "oracle": "duckdb " + text + " (CLI)",
                "locale": "C",
                "timezone": "UTC",
                "cases": recorded,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print("wrote", target.relative_to(ROOT), "(", len(recorded), "cases )")


if __name__ == "__main__":
    main()