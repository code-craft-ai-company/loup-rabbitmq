#!/usr/bin/env bash
# Build the broker into build/loup-rabbitmq (a static executable; no clang or libc needed).
set -euo pipefail
cd "$(dirname "$0")/.."
. tools/env.sh
# (two functions or classes of one name in different modules leak memory natively)
python3 tools/check_names.py
mkdir -p build
loup build . --runtime libos -o build/loup-rabbitmq "$@"
# the web pages of the management interface
rm -rf build/www && mkdir -p build/www && cp -r source/rabbitmq_management/www build/www/rabbitmq_management
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/management-ejs.js \
    source/rabbitmq_management/www/js/tmpl/*.ejs
cp source/rabbitmq_stream_management/www/js/stream.js build/www/rabbitmq_management/js/
loup run tools/precompile_ejs_templates.lpscr build/www/rabbitmq_management/js/stream_management-ejs.js \
    source/rabbitmq_stream_management/www/js/tmpl/*.ejs
# the command line tools are the same program under other names
for t in rabbitmqctl rabbitmq-diagnostics rabbitmq-queues rabbitmq-plugins rabbitmq-upgrade rabbitmq-streams; do
    ln -sf loup-rabbitmq "build/$t"
done
