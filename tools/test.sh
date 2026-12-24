#!/usr/bin/env bash
# Unit tests: tools/test.sh [file|dir]...   (default: tests/unit)   JOBS=<n> sets the parallelism.
set -euo pipefail
cd "$(dirname "$0")/.."
. tools/env.sh
python3 -I tools/gen_framing.py --check
python3 -I tools/gen_schema_keys.py --check
exec loup test --strict --jobs "${JOBS:-4}" "${@:-tests/unit}"
