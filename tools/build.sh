#!/usr/bin/env bash
# Build the broker into build/loup-rabbitmq (a static executable; no clang or libc needed).
set -euo pipefail
cd "$(dirname "$0")/.."
. tools/env.sh
mkdir -p build
loup build . --runtime libos -o build/loup-rabbitmq "$@"
# the command line tools are the same program under other names
for t in rabbitmqctl rabbitmq-diagnostics rabbitmq-queues rabbitmq-plugins rabbitmq-upgrade rabbitmq-streams; do
    ln -sf loup-rabbitmq "build/$t"
done
