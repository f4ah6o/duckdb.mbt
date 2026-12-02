#!/usr/bin/env python3
"""Validate or re-record the SQLLogicTest text overrides against pinned libduckdb.

Why: `scripts/generate_slt_corpus.py` ingests DuckDB's committed test files. For one binning
step the file's recorded text is not the text DuckDB renders -- DuckDB's own runner compares
numeric results numerically, while this harness compares an `I` column as exact text. The
corpus therefore needs DuckDB's own rendering, and that rendering must come from DuckDB itself,
never from this repository's engine.

This script talks to libduckdb's C API directly through ctypes, so no MoonBit code and no engine
build participates. It reads `tests/sqllogictest/oracle_text_overrides.json`, runs each
`oracle_sql`, and compares the rows with the recorded `oracle_rows`. Validation is the default;
`--write` rewrites the rows. Re-recording is an explicit act, like
`scripts/record_oracle_cli.py`, and is reviewed as a compatibility migration.

The library is pinned: the ledger stores the version the rows were recorded from and this
script refuses to validate against a different one.
"""

import argparse
import ctypes
import json
import os
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
LEDGER = ROOT / "tests" / "sqllogictest" / "oracle_text_overrides.json"


def default_library() -> str:
    cache = os.environ.get("DUCKDB_MB_CACHE", os.path.expanduser("~/.cache/duckdb-mb"))
    version = os.environ.get("DUCKDB_MB_ORACLE_VERSION", "2.0.1")
    name = "libduckdb.dylib" if sys.platform == "darwin" else "libduckdb.so"
    return os.path.join(cache, version, name)


class Oracle:
    """A libduckdb connection that returns every cell as DuckDB's own VARCHAR text."""

    def __init__(self, library: str):
        self.library = ctypes.CDLL(library)
        lib = self.library
        lib.duckdb_open.restype = ctypes.c_int
        lib.duckdb_open.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]
        lib.duckdb_connect.restype = ctypes.c_int
        lib.duckdb_connect.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)]
        lib.duckdb_query.restype = ctypes.c_int
        lib.duckdb_query.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p]
        lib.duckdb_row_count.restype = ctypes.c_uint64
        lib.duckdb_row_count.argtypes = [ctypes.c_void_p]
        lib.duckdb_column_count.restype = ctypes.c_uint64
        lib.duckdb_column_count.argtypes = [ctypes.c_void_p]
        lib.duckdb_value_varchar.restype = ctypes.c_void_p
        lib.duckdb_value_varchar.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint64]
        lib.duckdb_result_error.restype = ctypes.c_char_p
        lib.duckdb_result_error.argtypes = [ctypes.c_void_p]
        lib.duckdb_free.argtypes = [ctypes.c_void_p]
        lib.duckdb_destroy_result.argtypes = [ctypes.c_void_p]
        lib.duckdb_disconnect.argtypes = [ctypes.POINTER(ctypes.c_void_p)]
        lib.duckdb_close.argtypes = [ctypes.POINTER(ctypes.c_void_p)]
        self.database = ctypes.c_void_p()
        self.connection = ctypes.c_void_p()
        if lib.duckdb_open(None, ctypes.byref(self.database)) != 0:
            sys.exit("could not open an in-memory DuckDB database")
        if lib.duckdb_connect(self.database, ctypes.byref(self.connection)) != 0:
            sys.exit("could not connect to the in-memory DuckDB database")

    def rows(self, sql: str):
        # duckdb_result is an opaque value here; a generous zeroed buffer is enough for the C
        # API to write it, and destroy_result below releases everything it owns.
        result = ctypes.create_string_buffer(1024)
        address = ctypes.addressof(result)
        if self.library.duckdb_query(self.connection, sql.encode(), address) != 0:
            message = self.library.duckdb_result_error(address)
            raise RuntimeError(message.decode() if message else "query failed")
        rows = []
        for r in range(self.library.duckdb_row_count(address)):
            row = []
            for c in range(self.library.duckdb_column_count(address)):
                value = self.library.duckdb_value_varchar(address, c, r)
                if not value:
                    row.append("NULL")
                else:
                    row.append(ctypes.string_at(value).decode("utf-8"))
                    self.library.duckdb_free(value)
            rows.append(row)
        self.library.duckdb_destroy_result(address)
        return rows

    def close(self):
        self.library.duckdb_disconnect(ctypes.byref(self.connection))
        self.library.duckdb_close(ctypes.byref(self.database))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--library",
        default=default_library(),
        help="path to the pinned libduckdb shared library",
    )
    parser.add_argument(
        "--ledger",
        default=str(LEDGER),
        help="override ledger to validate or rewrite",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="replace oracle_rows with what the library returns",
    )
    args = parser.parse_args()

    ledger_path = pathlib.Path(args.ledger)
    ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    pinned = ledger["oracle"]["version"]
    oracle = Oracle(args.library)
    try:
        actual_version = oracle.rows("select version()")[0][0]
        if actual_version != pinned:
            sys.exit(
                "oracle version is " + actual_version + ", but the ledger pins " + pinned
            )
        failures = 0
        for record in ledger["overrides"]:
            rows = oracle.rows(record["oracle_sql"])
            label = record["file"] + ": " + record["sql"]
            if args.write:
                record["oracle_rows"] = rows
                print("WROTE " + label)
            elif rows == record["oracle_rows"]:
                print("OK    " + label)
            else:
                failures = failures + 1
                print("STALE " + label)
                print("  recorded: " + repr(record["oracle_rows"]))
                print("  oracle:   " + repr(rows))
        if args.write:
            ledger_path.write_text(
                json.dumps(ledger, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
            )
            print("wrote " + str(ledger_path))
        elif failures:
            sys.exit(str(failures) + " override(s) disagree with the pinned oracle")
    finally:
        oracle.close()


if __name__ == "__main__":
    main()
