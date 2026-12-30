#!/usr/bin/env bash
# Build the broker into build/loup-rabbitmq (a static executable; no clang or libc needed). Options go to `loup build`. `--separate`
# compiles only the modules that changed since the last time; such a broker takes two to three times the processor time for a message, as
# nothing is inlined from one module into another, so it is for development only.
set -euo pipefail
cd "$(dirname "$0")/.."
. tools/env.sh
# (two functions or classes of one name in different modules leak memory natively)
python3 tools/check_names.py
python3 tools/check_payloads.py || exit 1
mkdir -p build
loup build . --runtime libos -o build/loup-rabbitmq "$@"
# (Loup 1.36.1 compiles functions wrongly where the ids of the program and of a module of the standard library meet: see
# source/rabbit_common/numbers.loup. `parseInt` was the first to go, so see that it reads a number.)
trial=$(mktemp -d)
said=$(RABBITMQ_DIST_PORT=99999 timeout 10 build/loup-rabbitmq --port 1 --data "$trial" 2>&1 || true)
rm -rf "$trial"
if [[ "$said" != *"no port 99999"* ]]; then
    echo "$said" >&2
    rm -f build/loup-rabbitmq
    echo "error: this build reads numbers wrongly (a compiler bug): see source/rabbit_common/numbers.loup" >&2
    exit 1
fi
# the web pages of the management interface
rm -rf build/www && mkdir -p build/www && cp -r source/rabbitmq_management/www build/www/rabbitmq_management
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/management-ejs.js \
    source/rabbitmq_management/www/js/tmpl/*.ejs
cp source/rabbitmq_stream_management/www/js/stream.js build/www/rabbitmq_management/js/
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/stream_management-ejs.js \
    source/rabbitmq_stream_management/www/js/tmpl/*.ejs
cp source/rabbitmq_shovel_management/www/js/shovel.js build/www/rabbitmq_management/js/
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/shovel_management-ejs.js \
    source/rabbitmq_shovel_management/www/js/tmpl/*.ejs
cp source/rabbitmq_federation_management/www/js/federation.js build/www/rabbitmq_management/js/
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/federation_management-ejs.js \
    source/rabbitmq_federation_management/www/js/tmpl/*.ejs
cp source/rabbitmq_top/www/js/top.js build/www/rabbitmq_management/js/
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/top-ejs.js source/rabbitmq_top/www/js/tmpl/*.ejs
cp source/rabbitmq_tracing/www/js/tracing.js build/www/rabbitmq_management/js/
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/tracing-ejs.js \
    source/rabbitmq_tracing/www/js/tmpl/*.ejs
cp -r source/rabbitmq_web_stomp_examples/www build/www/rabbitmq_web_stomp_examples
cp -r source/rabbitmq_web_mqtt_examples/www build/www/rabbitmq_web_mqtt_examples
# the command line tools are the same program under other names
for t in rabbitmqctl rabbitmq-diagnostics rabbitmq-queues rabbitmq-plugins rabbitmq-upgrade rabbitmq-streams; do
    ln -sf loup-rabbitmq "build/$t"
done
