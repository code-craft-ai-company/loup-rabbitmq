#!/usr/bin/env bash
# Unit tests: tools/test.sh [file|dir]...   (default: tests/unit)   JOBS=<n> sets the parallelism.
set -euo pipefail
cd "$(dirname "$0")/.."
. tools/env.sh
python3 -I tools/gen_framing.py --check
python3 -I tools/gen_schema_keys.py --check
python3 -I tools/gen_feature_flags.py --check
python3 -I tools/check_names.py
python3 -I tools/check_parts_of_calls.py
python3 -I tools/check_lists_in_calls.py
python3 -I tools/check_keys_of_options.py
python3 -I tools/check_enums_to_async.py
python3 -I tools/check_unheld_enums.py
python3 -I tools/check_thrown_past.py
python3 -I tools/check_enumerated_vars.py
python3 -I tools/check_objects_to_async.py
python3 -I tools/check_looped_payloads.py
exec loup test --strict --timeout 120 --jobs "${JOBS:-4}" "${@:-tests/unit}"
