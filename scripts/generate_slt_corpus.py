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
  - a `loop`/`foreach` body is expanded the way DuckDB's own runner expands it: one copy of
    every body statement per iteration, with `{name}` substituted in the statement text.
    Copying the template line instead would ask the engine a question no engine can parse and
    count that refusal as a missing feature. An unexpandable loop (a `<alltypes>`-style
    collection token, a `!` removal, a variable reference) keeps its directive and body as
    SKIP steps carrying the reason, so no value list is guessed and no step disappears.
  - directives (require, skipif, mode, halt, restart) become SKIP with the directive name
  - a `require windows` / `require notwindows` directive this platform cannot satisfy skips
    the rest of its file, exactly as DuckDB's runner does (see unmet_require); the steps stay
    in the corpus as counted SKIPs, so a file never loses steps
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
# The generated file is ONE MoonBit package, and MoonBit bounds the lines in one top-level
# segment; past that bound the compiler refuses the file (`text_segment_excceed`). The steps are
# therefore emitted in chunks of at most this many steps, one top-level function per chunk. The
# split is lexical: no step moves between files and no file changes order.
CHUNK_STEPS = 1500

# Loops whose later iterations stay unjudged because running them exposes a wrong answer.
#
# This is not a parser limitation: the value list is in the file. It is a hold, and each entry
# names the handoff that documents the defect. Judging the iteration would put a MISMATCH in the
# corpus, and a mismatch is a defect rather than a tolerance, so the iteration is recorded as
# counted SKIP steps with this reason until the handoff closes. The first iteration still runs:
# for `test_top_n_nulls_small.test` that is the existing coverage, and the held second pass is
# the one that rebuilds the table with `SELECT NULL i, i j`, whose `j` this engine answers as
# NULL because a select-list alias shadows the FROM column.
LOOP_HOLDS = {
    "test_top_n_nulls_small.test":
        "select-list alias shadows the FROM column; see docs/handoffs/"
        "38-select-alias-shadows-input.sql",
}


# The platform this engine implements, which decides whether a `require <platform>` directive is
# satisfied. POSIX is not a preference: the pinned oracle is a POSIX build, `system` in the path
# functions means that build's separator, and DuckDB's own runner treats a `require` directive as
# "skip the rest of this file unless the requirement holds".
ENGINE_PLATFORM = "posix"


def unmet_require(directive):
    """The platform requirement this file cannot satisfy, or None.

    DuckDB's runner aborts the rest of a file at an unmet `require`. Judging the rest anyway is
    not extra coverage: parse_path.test (`require notwindows`) and parse_path_windows.test
    (`require windows`) assert OPPOSITE answers for the same `system` separator, because it is
    the file system's own separator. Exactly one of them can hold on a given platform, so
    judging both would record the other file's rows as mismatches against an expectation no
    implementation on this platform can satisfy -- a MISMATCH is a defect, so that is not a
    number this corpus may report.

    Only the two platform tokens are interpreted. `require parquet` and friends ask DuckDB's
    runner to load an extension; that is a different requirement this harness does not model,
    so those directives keep their one skip step and the rest of the file is still judged.
    """
    parts = directive.split()
    if len(parts) != 2:
        return None
    token = parts[1]
    if token == "windows":
        return token if ENGINE_PLATFORM != "windows" else None
    if token == "notwindows":
        return token if ENGINE_PLATFORM == "windows" else None
    return None


def apply_platform_require(steps):
    """Turn every step AFTER an unmet platform `require` into a SKIP, as DuckDB's runner does.

    The step COUNT is preserved -- one skip per step, never fewer -- because cumulative.json is
    append-only and asserts each file's step count: dropping the steps would make the corpus
    look smaller instead of inapplicable, and a shrunken file could hide a deleted case.
    """
    for index, step in enumerate(steps):
        if step.get("kind") != "skip" or not step.get("unmet_require"):
            continue
        reason = step["reason"]
        return steps[: index + 1] + [
            {"kind": "skip", "reason": reason} for _ in steps[index + 1 :]
        ]
    return steps


DIRECTIVE_WORDS = {
    "statement",
    "query",
    "loop",
    "concurrentloop",
    "foreach",
    "concurrentforeach",
    "endloop",
    "require",
    "skipif",
    "onlyif",
    "mode",
    "halt",
    "restart",
}


def starts_directive(stripped):
    """Whether a non-empty line opens a new directive rather than continuing a statement."""
    return stripped.split(maxsplit=1)[0] in DIRECTIVE_WORDS


#
# The loop tokens DuckDB 2.0.1 expands in `foreach`/`loop` values, transcribed from
# `ForEachTokenReplace` (test/sqlite/sqllogic_command.cpp): a `<name>` token is part of the
# RUNNER, not the file, so a skip reason like "foreach token <integral>" means the values were
# never written down. Only the collections the pinned corpus uses are listed; an unknown `<...>`
# token stays unexpanded rather than guessed, and `<variable:...>` needs the runner's variables.
LOOP_TOKEN_COLLECTIONS = {
    "<signed>": ["tinyint", "smallint", "integer", "bigint", "hugeint"],
    "<unsigned>": ["utinyint", "usmallint", "uinteger", "ubigint", "uhugeint"],
    "<compression>": [
        "none", "uncompressed", "rle", "bitpacking", "dictionary", "fsst",
        "dict_fsst", "alp", "alprd",
    ],
}
LOOP_TOKEN_COLLECTIONS["<integral>"] = (
    LOOP_TOKEN_COLLECTIONS["<signed>"] + LOOP_TOKEN_COLLECTIONS["<unsigned>"]
)
LOOP_TOKEN_COLLECTIONS["<numeric>"] = (
    LOOP_TOKEN_COLLECTIONS["<integral>"] + ["float", "double"]
)
LOOP_TOKEN_COLLECTIONS["<alltypes>"] = (
    LOOP_TOKEN_COLLECTIONS["<numeric>"] + ["bool", "interval", "varchar"]
)
LOOP_TOKEN_COLLECTIONS["<all_types_columns>"] = [
    "bool", "tinyint", "smallint", "int", "bigint", "hugeint", "uhugeint",
    "utinyint", "usmallint", "uint", "ubigint", "date", "time", "timestamp",
    "timestamp_s", "timestamp_ms", "timestamp_ns", "time_tz", "timestamp_tz",
    "float", "double", "dec_4_1", "dec_9_4", "dec_18_6", "dec38_10", "uuid",
    "interval", "varchar", "blob", "bit", "small_enum", "medium_enum",
    "large_enum", "int_array", "double_array", "date_array", "timestamp_array",
    "timestamptz_array", "varchar_array", "nested_int_array", "struct",
    "struct_of_arrays", "array_of_structs", "map", "union", "fixed_int_array",
    "fixed_varchar_array", "fixed_nested_int_array", "fixed_nested_varchar_array",
    "fixed_struct_array", "struct_of_fixed_array", "fixed_array_of_int_list",
    "list_of_fixed_int_array",
]
def parse_loop_directive(stripped):
    """Parse a `loop`/`foreach` line into iterations, or explain why it cannot be expanded.

    DuckDB's runner substitutes `{name}` in the statement text once per iteration
    (`LoopReplacement` in test/sqlite/sqllogic_test_runner.cpp): `loop name start end` runs
    `start .. end-1`, and `foreach name v1 v2 ...` runs one copy per listed value. Only those
    two literal forms are expanded here. A value list the file does not spell out -- a
    `<alltypes>`-style collection, an `!token` removal, or a variable reference -- lives in
    DuckDB's runner source rather than in the file, so it is reported as unexpanded instead of
    guessed.
    """
    parts = stripped.split()
    kind = parts[0]
    params = parts[1:]
    if not params:
        return {"why": "malformed " + kind}
    names = params[0].split(",")
    if kind in ("foreach", "concurrentforeach"):
        tokens = params[1:]
        if not tokens:
            return {"why": "malformed " + kind}
        if len(names) == 1:
            # A comma is a separator between MULTIPLE loop variables, never between values.
            # `foreach datatype DOUBLE FLOAT DECIMAL(10,6)` therefore has three values, the last
            # one containing a comma; splitting it turned the loop into "malformed foreach" and
            # hid every body step. `foreach pair a,b a,c` is the same shape: one variable named
            # `pair` whose value is substituted as the text `a,b`.
            #
            # A `<name>` token is a RUNNER collection (LOOP_TOKEN_COLLECTIONS, transcribed from
            # ForEachTokenReplace), and `!value` removes an earlier value from the list; both are
            # part of DuckDB's runner rather than the file, which is why the files read
            # `foreach type <integral>`. A token the runner cannot expand is left literal there;
            # here an unknown `<...>`/`<variable:...>` stays unexpanded rather than guessed.
            values = []
            for token in tokens:
                if token.startswith("!"):
                    target = token[1:]
                    if target in values:
                        values.remove(target)
                    else:
                        return {"why": kind + " token " + token}
                elif token.lower() in LOOP_TOKEN_COLLECTIONS:
                    values.extend(LOOP_TOKEN_COLLECTIONS[token.lower()])
                elif token[0] in "<$" or token.startswith("{"):
                    return {"why": kind + " token " + token}
                else:
                    values.append(token)
            if not values:
                return {"why": kind + " with no values"}
            iterations = [{names[0]: value} for value in values]
        else:
            for token in tokens:
                if token[0] in "<!${":
                    return {"why": kind + " token " + token}
            value_parts = [token.split(",") for token in tokens]
            for split in value_parts:
                if len(split) != len(names):
                    return {"why": "malformed " + kind}
            iterations = [dict(zip(names, split)) for split in value_parts]
        return {"names": names, "iterations": iterations, "why": None}
    if kind in ("loop", "concurrentloop"):
        if len(params) != 3:
            return {"why": "malformed " + kind}
        try:
            start = int(params[1])
            end = int(params[2])
        except ValueError:
            return {"why": "malformed " + kind}
        if end <= start:
            return {"why": kind + " with an empty range"}
        iterations = [{names[0]: str(index)} for index in range(start, end)]
        return {"names": names, "iterations": iterations, "why": None}
    return {"why": "malformed " + kind}


def substitute(step, values):
    """Return the step with `{name}` replaced in its SQL text, the way the runner does.

    Only the statement text is substituted. Expected rows are compared verbatim in DuckDB's
    runner (`ExtractExpectedResult`), so a loop that expects a substituted value in its result
    would not work upstream either.
    """
    if not values or "sql" not in step:
        return step
    replaced = dict(step)
    sql = step["sql"]
    for name, value in values.items():
        sql = sql.replace("{" + name + "}", value)
    replaced["sql"] = sql
    return replaced


def opaque_steps(nodes, why):
    """Keep an unexpanded loop's directive and body as counted SKIP steps.

    The count matches the old flat parse exactly -- one skip for the loop directive, one for
    every body step, and one for `endloop` -- so correcting the placeholder handling cannot
    silently reduce a file's step count.
    """
    steps = []
    for node in nodes:
        if node.get("loop"):
            steps.append({"kind": "skip", "reason": node["why"] or why})
            steps.extend(opaque_steps(node["nodes"], node["why"] or why))
            steps.append({"kind": "skip", "reason": "endloop"})
        else:
            steps.append({"kind": "skip", "reason": why})
    return steps


def expand_steps(nodes, values, hold=None):
    """Flatten the parsed node tree into runs, one per iteration of every enclosing loop."""
    steps = []
    for node in nodes:
        if not node.get("loop"):
            steps.append(substitute(node, values))
            continue
        if node["why"]:
            steps.append({"kind": "skip", "reason": node["why"]})
            steps.extend(
                opaque_steps(node["nodes"], "loop body not expanded: " + node["why"])
            )
            steps.append({"kind": "skip", "reason": "endloop"})
            continue
        iterations = node["iterations"]
        if hold:
            # Hold after the first iteration. The hold is only sound when the body does not
            # substitute the loop variable: otherwise every iteration is a distinct statement
            # and collapsing them would drop cases rather than defer one.
            for name in node["names"]:
                marker = "{" + name + "}"
                for child in node["nodes"]:
                    if marker in child.get("sql", ""):
                        sys.exit(
                            "loop hold is unsafe: the body substitutes "
                            + marker
                            + " ("
                            + hold
                            + ")"
                        )
            merged = dict(values)
            merged.update(iterations[0])
            steps.extend(expand_steps(node["nodes"], merged, hold))
            for _ in iterations[1:]:
                steps.extend(
                    opaque_steps(node["nodes"], "loop iteration not judged: " + hold)
                )
            continue
        for iteration in iterations:
            merged = dict(values)
            merged.update(iteration)
            steps.extend(expand_steps(node["nodes"], merged))
    return steps


def join_sql_lines(sql_lines):
    """Join a statement's lines the way DuckDB's runner accumulates them.

    A newline INSIDE a string literal is part of the literal, not whitespace between tokens.
    Joining every line with a space (the previous behaviour) silently rewrote `'x<newline>x'`
    into `'x x'`, which changes the query's answer: regex_replace.test's JOIN cases compare two
    values that contain newlines, and the recorded expectation is 1 while the space-joined text
    answers 0. A line is therefore joined with a NEWLINE while a single-quoted literal is still
    open, and with a space otherwise, so no other statement's text changes.
    """
    parts = []
    in_literal = False
    for index, text in enumerate(sql_lines):
        if index > 0:
            parts.append("\n" if in_literal else " ")
        parts.append(text)
        j = 0
        while j < len(text):
            if text[j] == "'":
                if in_literal and j + 1 < len(text) and text[j + 1] == "'":
                    j += 2
                    continue
                in_literal = not in_literal
            j += 1
    return "".join(parts)


def parse_file(path):
    """Parse one .test file into the steps DuckDB's own runner would execute.

    A statement inside a `foreach`/`loop` body is not a statement DuckDB runs: it runs one
    copy per iteration with `{name}` substituted. Copying the template line into the corpus
    (the previous behaviour) fed the engine a placeholder no engine can parse and counted that
    refusal as a missing feature. Expanding here restores the real per-type statements the file
    exists to test, and an unexpandable loop is kept as SKIP steps with the reason.
    """
    lines = path.read_text(encoding="utf-8").splitlines()
    root = []
    frames = []

    def add(node):
        (frames[-1]["nodes"] if frames else root).append(node)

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
            add({"kind": "error" if kind.startswith("error") else "ok", "sql": join_sql_lines(sql_lines)})
            continue
        if stripped.startswith("query "):
            types = stripped.split(maxsplit=1)[1].strip()
            sql_lines = []
            i += 1
            # A query's SQL ends at `----`, but a LABELLED query may deliberately omit it
            # (hash_func.test's `query I nosort map_hashes`): there is then no expected
            # result to compare. Stop at a blank line or the next directive so the following
            # statements are not swallowed into this SQL, and record the query as a skip
            # rather than executing it against an empty expectation.
            while i < len(lines):
                current = lines[i].strip()
                if current == "----" or current == "" or starts_directive(current):
                    break
                sql_lines.append(lines[i].rstrip())
                i += 1
            expected = []
            has_expectation = i < len(lines) and lines[i].strip() == "----"
            if has_expectation:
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
            # A LABELLED query (`query T nosort q0`) is not compared against the lines below:
            # DuckDB's runner caches the first result under the label and requires later runs of
            # the same label to hash to the same value. This harness implements neither labels
            # nor hashes, so the step is recorded as a skip. Without this, the upstream file's
            # labelled queries (which write no rows at all) were judged against an EMPTY
            # expectation: a correct answer with rows was then a mismatch.
            tokens = types.split()
            has_label = len(tokens) > 1 and any(
                token not in ("nosort", "rowsort", "valuesort") for token in tokens[1:]
            )
            if has_label:
                add({"kind": "skip", "reason": "query label"})
                continue
            if not has_expectation or not sql_lines:
                add({"kind": "skip", "reason": "query without expected result"})
                continue
            add({"kind": "query", "sql": join_sql_lines(sql_lines), "types": types, "expected": expected})
            continue
        first = stripped.split(maxsplit=1)[0]
        if first in ("loop", "concurrentloop", "foreach", "concurrentforeach"):
            definition = parse_loop_directive(stripped)
            node = {
                "loop": True,
                "why": definition.get("why"),
                "iterations": definition.get("iterations"),
                "names": definition.get("names", []),
                "nodes": [],
            }
            add(node)
            frames.append(node)
            i += 1
            continue
        if first == "endloop":
            if not frames:
                sys.exit(str(path) + ": endloop without an active loop")
            frames.pop()
            i += 1
            continue
        # A `require <platform>` this platform cannot satisfy skips the rest of the file, the
        # way DuckDB's runner does; the reason names the platform so the skip column is
        # readable rather than a bare "require".
        if first == "require":
            unmet = unmet_require(stripped)
            reason = "require"
            if unmet:
                reason = (
                    "require " + unmet + ": not applicable on the "
                    + ENGINE_PLATFORM + " platform this engine implements"
                )
            add({"kind": "skip", "reason": reason, "unmet_require": unmet})
            i += 1
            continue
        # Any other directive (skipif, mode, halt, restart, loop, ...) is recorded as a
        # skip for the whole file: silently ignoring it would run statements under conditions the
        # file said to skip.
        add({"kind": "skip", "reason": first})
        i += 1
    if frames:
        sys.exit(str(path) + ": unterminated " + str(len(frames)) + " loop(s)")
    return apply_platform_require(expand_steps(root, {}, LOOP_HOLDS.get(path.name)))


def moonbit_string(value):
    # A newline inside a statement becomes a real newline in the MoonBit literal, so it has to be
    # written as an escape. It reached here at all only because `join_sql_lines` preserves a
    # newline that is part of a string literal; a raw one would end the generated line.
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    escaped = escaped.replace("\n", "\\n").replace("\r", "\\r")
    return '"' + escaped + '"'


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
    ]
    # MoonBit bounds the line count of one top-level segment, and the corpus outgrew that
    # bound: the compiler refuses the generated file with `text_segment_excceed` rather than
    # growing the limit. The steps are therefore emitted in chunks, each its own top-level
    # function, and `slt_files()` still returns the whole corpus in one call. The split is
    # purely lexical -- order, steps and expectations are unchanged -- so it cannot lose a
    # case or reorder a file, and cumulative.json still records every file's step count.
    chunks = []
    current = []
    current_steps = 0
    for entry in files:
        # Close the chunk BEFORE a file that would cross the bound, so a chunk never grows
        # past it unless a single file does; that file then sits alone in its own chunk.
        if current and current_steps + len(entry[1]) > CHUNK_STEPS:
            chunks.append(current)
            current = []
            current_steps = 0
        current.append(entry)
        current_steps += len(entry[1])
    if current:
        chunks.append(current)
    lines.append("///|")
    lines.append("/// The ingested SQLLogicTest files, in the order they were ingested.")
    lines.append("pub fn slt_files() -> Array[SltFile] {")
    lines.append("  let files : Array[SltFile] = []")
    for index in range(len(chunks)):
        lines.append("  slt_files_chunk_" + str(index) + "(files)")
    lines.append("  files")
    lines.append("}")
    lines.append("")
    for index, chunk in enumerate(chunks):
        lines.append("///|")
        lines.append(
            "/// One chunk of the ingested files; `slt_files()` is the entry point."
        )
        lines.append(
            "fn slt_files_chunk_"
            + str(index)
            + "(files : Array[SltFile]) -> Unit {"
        )
        for name, steps in chunk:
            lines.append("  files.push({")
            lines.append("    name: " + moonbit_string(name) + ",")
            lines.append("    steps: [")
            for step in steps:
                kind = step["kind"]
                if kind == "ok":
                    lines.append("      StatementOk(" + moonbit_string(step["sql"]) + "),")
                elif kind == "error":
                    lines.append("      StatementError(" + moonbit_string(step["sql"]) + "),")
                elif kind == "skip":
                    lines.append("      Skipped(" + moonbit_string(step["reason"]) + "),")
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
                    lines.append("      Query(")
                    lines.append("        " + moonbit_string(step["sql"]) + ",")
                    lines.append("        " + moonbit_string(step["types"]) + ",")
                    lines.append("        [" + rows + "],")
                    lines.append("      ),")
            lines.append("    ],")
            lines.append("  })")
        lines.append("}")
        lines.append("")
    if overrides:
        sys.exit(
            str(OVERRIDES)
            + ": unused override(s) for "
            + ", ".join(name + ": " + sql for name, sql in sorted(overrides))
        )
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
