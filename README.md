# loup-rabbitmq

A port of [RabbitMQ](https://github.com/rabbitmq/rabbitmq-server) 4.4.2 to Loup: the broker, its plugins, its command
line tools and the libraries under it (Ra, Khepri, Osiris, and the parts of Erlang/OTP they rely on).

**The port is at its beginning:** an AMQP 0-9-1 broker with quorum queues, clusters, the management interface and the command line tools, not fit
for production. [`status/current-work.md`](status/current-work.md) says what works today and
[`specs/module-map.tsv`](specs/module-map.tsv) lists every upstream module with its state.

## Goal

Clients cannot tell the difference: AMQP and the other client protocols, the management API, `rabbitmqctl`, the
configuration files and exported definitions behave as in RabbitMQ 4.4.2. Loup nodes cluster only with each other, with
their own node protocol and disk format. See [`specs/compatibility-target.md`](specs/compatibility-target.md).

## Building and testing

Needs Loup 1.36.1 (`LOUP_HOME`, by default `~/.loup`).

```bash
tools/fetch-upstream.sh   # RabbitMQ 4.4.2's sources into third_party/ (for the generators and for reading)
tools/test.sh             # unit tests
tools/test-native.sh      # the same natively compiled, and those too slow to interpret
tools/build.sh            # build/loup-rabbitmq
build/loup-rabbitmq       # run it: [--config FILE] [--port N] [--data DIRECTORY]

# checks with real clients: pip install pika amqp
python3 tests/harness/interop_pika.py
python3 tests/harness/interop_pyamqp.py
python3 tests/harness/admin.py        # users, policies, definitions, rabbitmq.conf
python3 tests/harness/durability.py   # kills the broker and looks at what is left
python3 tests/harness/quorum.py       # quorum queues
python3 tests/harness/cluster.py      # three nodes: killed, cut off, restarted
python3 tests/harness/in_cluster.py interop_pika.py   # a suite for one node, in a cluster
python3 tests/harness/members.py      # nodes and members of queues that come and go
python3 tests/harness/cli.py          # the command line tools
python3 tests/harness/management.py   # the management API
python3 tests/harness/web_ui.py       # its web pages, in a browser: needs Node.js with Playwright
```

## Licence

Mozilla Public License 2.0, as RabbitMQ itself. See [`NOTICE.md`](NOTICE.md). Not affiliated with or endorsed by Broadcom;
RabbitMQ is a trademark of Broadcom Inc.
