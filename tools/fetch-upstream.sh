#!/usr/bin/env bash
# Clone the pinned RabbitMQ release into third_party/ and check its commit.
set -euo pipefail
cd "$(dirname "$0")/.."
want=9ece0b3d054e805f36f769de1b0412b94cdc7244
dest=third_party/rabbitmq-4.4.2
[ -d "$dest" ] || git clone --depth 1 --branch v4.4.2 https://github.com/rabbitmq/rabbitmq-server.git "$dest"
got=$(git -C "$dest" rev-parse HEAD)
[ "$got" = "$want" ] || { echo "$dest is at $got, expected $want" >&2; exit 1; }
