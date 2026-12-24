#!/usr/bin/env bash
# Unit tests, compiled: tools/test-native.sh [file]...   (default: all of tests/unit and tests/native)
# Runs the same files as tools/test.sh the way the broker is built, which is also much faster for tests that work through
# many bytes: those are in tests/native and run only here.
set -euo pipefail
cd "$(dirname "$0")/.."
. tools/env.sh
if [ $# -eq 0 ]; then mapfile -t files < <(find tests/unit tests/native -name '*_test.lpscr' | sort); else files=("$@"); fi
work=$(mktemp -d "${TMPDIR:-/tmp}/loup-rabbitmq-test.XXXXXX")
trap 'rm -rf "$work"' EXIT

one() {
    local file=$1 dir
    dir="$work/$(basename "$1" .lpscr)"
    mkdir -p "$dir"
    cp -r source "$dir/source"
    cp loup-rabbitmq.lppkg "$dir/"
    python3 -I tools/native_test_main.py "$file" >"$dir/source/rabbit/main.loup"
    if ! (cd "$dir" && loup build . --runtime libos -o test) >"$dir/build.log" 2>&1; then
        echo "FAIL  $file: does not build"
        grep -E 'error' "$dir/build.log" | head -20
        return 1
    fi
    timeout "${TIMEOUT:-60}" "$dir/test" >"$dir/run.log" 2>&1 && local rc=0 || local rc=$?
    grep -E '^  FAILED' -B1 "$dir/run.log" || true
    if [ $rc -ne 0 ]; then echo "FAIL  $file (exit $rc): $(tail -1 "$dir/run.log")"; return 1; fi
    echo "PASS  $file  ($(tail -1 "$dir/run.log"))"
}
export -f one
export work
printf '%s\0' "${files[@]}" | xargs -0 -n1 -P"${JOBS:-4}" bash -c 'one "$0"'
