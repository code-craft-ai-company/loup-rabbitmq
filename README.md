# loup-rabbitmq

A port of [RabbitMQ](https://github.com/rabbitmq/rabbitmq-server) 4.4.2 to Loup: the broker, its plugins, its command
line tools and the libraries under it (Ra, Khepri, Osiris, and the parts of Erlang/OTP they rely on).

**The port is not finished:** an AMQP 0-9-1 and AMQP 1.0 broker with classic queues, quorum queues, streams, clusters, the management
interface, the command line tools, the exchange types, the endpoint for Prometheus, STOMP and MQTT, both also over WebSockets, shovels, federation, tracing, peer discovery,
and TLS for all of them (with a library of our own that nobody else has reviewed). Parts are missing, and it is not fit for production. [`status/current-work.md`](status/current-work.md) says what works today and
[`specs/module-map.tsv`](specs/module-map.tsv) lists every upstream module with its state.

## Goal

Clients cannot tell the difference: AMQP and the other client protocols, the management API, `rabbitmqctl`, the
configuration files and exported definitions behave as in RabbitMQ 4.4.2. Loup nodes cluster only with each other, with
their own node protocol and disk format. See [`specs/compatibility-target.md`](specs/compatibility-target.md).

## Installing a release

For Linux on x86-64; there is nothing else to install. [Releases](https://github.com/code-craft-ai-company/loup-rabbitmq/releases) have an
archive and its checksum:

```bash
v=0.1.0
curl -fLO https://github.com/code-craft-ai-company/loup-rabbitmq/releases/download/v$v/loup-rabbitmq-$v-linux-x86_64.tar.gz
curl -fLO https://github.com/code-craft-ai-company/loup-rabbitmq/releases/download/v$v/SHA256SUMS
sha256sum -c SHA256SUMS
tar xzf loup-rabbitmq-$v-linux-x86_64.tar.gz
cd loup-rabbitmq-$v-linux-x86_64
export RABBITMQ_ENABLED_PLUGINS_FILE=$PWD/enabled_plugins    # otherwise /etc/rabbitmq/enabled_plugins, as with RabbitMQ
./loup-rabbitmq --data ./data        # AMQP on port 5672; the user `guest` may log in from this machine
```

In another terminal, in the same directory and with the same variable:

```bash
./rabbitmqctl status
./rabbitmq-plugins enable rabbitmq_management    # http://localhost:15672
```

`--config FILE` takes a `rabbitmq.conf`. Keep the directory `www` beside the program, and do not open ports to others before you have given
the node users of your own. This is a young port: see what it lacks in [`status/current-work.md`](status/current-work.md).

## Building and testing

Needs Loup's `main` of 2026-12-29 or later (`LOUP_HOME`, by default `~/.loup`), which still calls itself 1.36.2: that release has no
block loops (`for (block in data by 64)`) yet.

```bash
tools/fetch-upstream.sh   # RabbitMQ 4.4.2's sources into third_party/ (for the generators and for reading)
tools/test.sh             # unit tests
tools/test-native.sh      # the same natively compiled, and those too slow to interpret
tools/build.sh            # build/loup-rabbitmq
tools/release.sh          # builds it and packs the archive of a release into build/release/
tools/build.sh --separate # the same while working on it: only what changed is compiled again, but the broker is slower
build/loup-rabbitmq       # run it: [--config FILE] [--port N] [--data DIRECTORY]

# checks with real clients: pip install pika amqp
python3 tests/harness/interop_pika.py
python3 tests/harness/interop_pyamqp.py
python3 tests/harness/admin.py        # users, policies, definitions, rabbitmq.conf
python3 tests/harness/durability.py   # kills the broker and looks at what is left
python3 tests/harness/quorum.py       # quorum queues
python3 tests/harness/backlog.py      # queues with many messages
python3 tests/harness/many_queues.py  # many queues and bindings that go at once
python3 tests/harness/cluster.py      # three nodes: killed, cut off, restarted
python3 tests/harness/in_cluster.py interop_pika.py   # a suite for one node, in a cluster
python3 tests/harness/members.py      # nodes and members of queues that come and go
python3 tests/harness/cli.py          # the command line tools
sudo python3 tests/harness/peer_discovery.py all LOGDIR   # with etcd and Consul, which have to be installed
python3 tests/harness/logging_suite.py all LOGDIR          # the log, and the tools that read it
python3 tests/harness/management.py   # the management API
python3 tests/harness/streams.py all /tmp/logs          # streams over AMQP; stream_cluster.py: in a cluster
python3 tests/harness/stream_protocol.py all /tmp/logs  # the stream protocol; stream_cli.py, stream_management.py, stream_protocol_cluster.py
python3 tests/harness/interop_rstream.py /tmp/logs      # with a real client: pip install rstream
python3 tests/harness/core_queues.py all /tmp/logs      # what upstream's own suites ask of queues; core_channels.py, core_limits.py, core_quorum.py, core_streams.py
python3 tests/harness/core_cluster.py all /tmp/logs     # the same on several nodes; quorum_cluster.py, clustering.py, definition_import.py
python3 tests/harness/environment.py all /tmp/logs      # environment variables and rabbitmq-env.conf
python3 tests/harness/amqp10.py all /tmp/logs           # AMQP 1.0; amqp10_more.py, amqp10_access.py; amqp10_cluster.py: in a cluster
python3 tests/harness/exchange_types.py all /tmp/logs   # also event_exchange.py, sharding.py, fast_publishers.py
python3 tests/harness/prometheus.py all /tmp/logs       # the endpoint for Prometheus
python3 tests/harness/stomp_suite.py all /tmp/logs      # STOMP; stomp_python.py: upstream's own suite, with stomp.py
python3 tests/harness/web_stomp.py all /tmp/logs        # STOMP over WebSockets; `stomp_suite.py all /tmp/logs web`: all of STOMP by them
python3 tests/harness/mqtt_suite.py all /tmp/logs       # MQTT; with `web` at the end: over WebSockets
python3 tests/harness/mqtt_cluster.py /tmp/logs         # MQTT with three nodes
tests/harness/tls.sh                  # the TLS library against OpenSSL and Python
python3 tests/harness/node_tls.py all /tmp/logs         # TLS between nodes, and between them and the tools
python3 tests/harness/unix_sockets.py all /tmp/logs     # clients by a Unix domain socket
python3 tests/harness/http2.py all /tmp/logs            # HTTP/2 at the web listeners: needs Node.js and curl
python3 tests/harness/broker_tls.py all /tmp/logs       # TLS in the broker: pip install rstream stomp.py python-qpid-proton
python3 tests/harness/revocation.py all /tmp/logs       # certificates that were taken back
python3 tests/harness/features.py all /tmp/logs         # limits, deprecated features, interceptors and more; definitions_sources.py, proxy_protocol.py
python3 tests/harness/certificates.py all /tmp/logs     # logins by certificate and the trust store
python3 tests/harness/auth_backends.py all /tmp/logs    # logins that others decide: HTTP, the cache, the loopback
python3 tests/harness/ldap.py all /tmp/logs             # and LDAP: needs slapd and ldap-utils
python3 tests/harness/web_ui.py       # its web pages, in a browser: needs Node.js with Playwright
```

## Licence

Mozilla Public License 2.0, as RabbitMQ itself. See [`NOTICE.md`](NOTICE.md). Not affiliated with or endorsed by Broadcom;
RabbitMQ is a trademark of Broadcom Inc.
