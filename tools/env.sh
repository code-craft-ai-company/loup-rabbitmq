# Source this file: `. tools/env.sh`
# Puts the pinned Loup toolchain first on PATH and lets modules import each other by their path under source/.
LOUP_RABBITMQ_LOUP_VERSION="1.36.1"
LOUP_HOME="${LOUP_HOME:-$HOME/.loup}"
export PATH="$LOUP_HOME/bin:$PATH"
if ! loup --version 2>/dev/null | grep -q "^loup ${LOUP_RABBITMQ_LOUP_VERSION}"; then
    echo "tools/env.sh: expected Loup ${LOUP_RABBITMQ_LOUP_VERSION} in ${LOUP_HOME} (set LOUP_HOME)" >&2
fi
_LOUP_RMQ_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")/.." && pwd)"
export LOUPPATH="${_LOUP_RMQ_ROOT}/source${LOUPPATH:+:${LOUPPATH}}"
# loup-llbe's join threading (1.36.x) can lose a value assigned under an `and` guard.
export LOUP_LLBE_NO_JOIN_THREAD=1
