#!/usr/bin/env bash
# Builds the broker and packs the archive of a release, with its checksum, into build/release/. The version is that of loup-rabbitmq.lppkg.
# `--packed` takes what is in build/ already. The same files give the same archive.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ "${1:-}" == --packed ]] || tools/build.sh
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' loup-rabbitmq.lppkg)
name=loup-rabbitmq-$version-linux-x86_64
out=build/release
rm -rf "$out" && mkdir -p "$out/$name"
cp -P build/loup-rabbitmq build/rabbitmq* "$out/$name/"
cp -r build/www README.md NOTICE.md LICENSE LICENSE-MPL-RabbitMQ LICENSE-APACHE2 "$out/$name/"
# the licences of others where NOTICE.md says they are
find source -name 'LICENSE*' -exec cp --parents {} "$out/$name/" \;
cd "$out"
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$(git log -1 --format=%ct)" --mode='u+w,go+rX,go-w' -cf - "$name" | gzip -9n > "$name.tar.gz"
rm -rf "$name"
sha256sum "$name.tar.gz" > SHA256SUMS
cat SHA256SUMS
