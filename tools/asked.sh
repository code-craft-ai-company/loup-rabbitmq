#!/usr/bin/env bash
# Runs a suite of tests/harness while every permission is asked of a web server that allows all, a little late: whatever a client
# does then waits, and is done once more when the answer is there. Usage: tools/asked.sh python3 tests/harness/<suite>.py …
# Tests that want something refused fail here (shovel.py no_access*, write_access*, local_refusals_lose_nothing, local_reasons and pages,
# amqp10.py managing_is_limited and links_are_limited), and
# so does amqp10.py management_links: the credit of its link is renewed in two parts.
set -euo pipefail
port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
python3 "$(dirname "$0")/../tests/harness/auth_server.py" "$port" "${DELAY:-5}" &
server=$!
trap 'kill $server' EXIT
sleep 0.5
BROKER_ASKS="http://127.0.0.1:$port/auth" "$@"
