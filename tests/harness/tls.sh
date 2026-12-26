#!/usr/bin/env bash
# The TLS library against OpenSSL and Python's `ssl`: builds the probe, makes certificates and runs tls_interop.py.
#   tests/harness/tls.sh [word]        # a word picks the cases with it in their name
set -euo pipefail
here=$(cd "$(dirname "$0")/../.." && pwd)
. "$here/tools/env.sh"
work=${TLS_WORK:-$(mktemp -d)}
[ -n "${TLS_WORK:-}" ] || trap 'rm -rf "$work"' EXIT
mkdir -p "$work/pki" "$work/source/rabbit_common" "$work/source/tls_probe"
cp -r "$here/source/loup_tls" "$work/source/"
cp "$here/source/rabbit_common/numbers.loup" "$work/source/rabbit_common/"
mkdir -p "$work/source/rabbit" "$work/source/rabbitmq_web_dispatch"
cp "$here/source/rabbit/rabbit_password_hashing_md5.loup" "$work/source/rabbit/"
cp "$here/source/rabbitmq_web_dispatch/sha1.loup" "$work/source/rabbitmq_web_dispatch/"
cp "$here/tests/harness/tls_probe/probe.loup" "$work/source/tls_probe/"
sed 's#^entry.*#entry = "source/tls_probe/probe.loup"#' "$here/loup-rabbitmq.lppkg" > "$work/loup-rabbitmq.lppkg"
[ -f "$work/pki/ca.pem" ] || bash "$here/tests/harness/tls_pki.sh" "$work/pki" > /dev/null
(cd "$work" && LOUPPATH="$work/source" loup build . --runtime libos -o probe > build.log 2>&1) || { cat "$work/build.log"; exit 1; }
python3 "$here/tests/harness/tls_interop.py" "$work/probe" "$work/pki" "$@"
