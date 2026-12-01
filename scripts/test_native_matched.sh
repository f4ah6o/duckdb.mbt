#!/usr/bin/env bash
# Run the native suite against libduckdb headers that match the installed library.
#
# Why: a distro or Homebrew libduckdb can ship a 2.x dylib together with 1.x-era headers that
# have no duckdb_v2.h. The shim then compiles in 1.x mode against a 2.x library, and four tests
# that assert 2.0 behaviour fail -- correctly, because the build really is mismatched. That was
# recorded for a long time as "four pre-existing failures". It is not a mystery and it is not a
# shim bug: with the official 2.0.1 headers the suite is 317/317.
#
# This script fetches the pinned headers into a cache and runs the suite with CPATH and
# LIBRARY_PATH pointing at them, so the claim is reproducible instead of being a note.
set -euo pipefail
cd "$(dirname "$0")/.."

version="${DUCKDB_MB_HEADERS_VERSION:-2.0.1}"
cache="${DUCKDB_MB_CACHE:-$HOME/.cache/duckdb-mb}"
prefix="$cache/$version"

if [ ! -f "$prefix/duckdb_v2.h" ]; then
  case "$(uname -s)" in
    Darwin) asset="duckdb-shared-libs-osx-universal.tar.gz" ;;
    Linux)
      case "$(uname -m)" in
        arm64 | aarch64) asset="duckdb-shared-libs-linux-arm64.tar.gz" ;;
        *) asset="duckdb-shared-libs-linux-amd64.tar.gz" ;;
      esac
      ;;
    *) echo "unsupported platform" >&2; exit 1 ;;
  esac
  echo "fetching libduckdb $version headers into $prefix" >&2
  mkdir -p "$prefix"
  tmp="$(mktemp)"
  curl -fsSL -o "$tmp" "https://github.com/duckdb/duckdb/releases/download/v$version/$asset"
  tar xzf "$tmp" -C "$prefix"
  rm -f "$tmp"
fi

# The C shim is compiled once and cached, so a stale object built against the old headers has to
# go -- otherwise the rebuild silently reuses the mismatch it is meant to remove.
moon clean >/dev/null 2>&1 || true

CPATH="$prefix${CPATH:+:$CPATH}" \
LIBRARY_PATH="$prefix${LIBRARY_PATH:+:$LIBRARY_PATH}" \
DYLD_LIBRARY_PATH="$prefix${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
  moon test --target native "$@"

