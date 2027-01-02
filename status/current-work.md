# Current work

Stages 1 to 3 of `specs/compatibility-target.md` are done: an AMQP 0-9-1 broker with durable storage, users and permissions,
policies, a configuration file, quorum queues and clusters. Of stage 4, the command line tools, the management interface and
streams, AMQP 1.0, the exchange types, the endpoint for Prometheus, STOMP, Web STOMP,
MQTT, Web MQTT, shovels, federation, TLS and the authentication backends for HTTP, LDAP, OAuth 2, the cache and
the loopback are done, but for what belongs to later parts. So are tracing, `rabbitmq_top` and peer discovery. Next comes what is
listed as missing below.

## Works

`tools/build.sh && build/loup-rabbitmq [--config FILE] [--port N] [--data DIRECTORY]` starts a server. Without a configuration
it listens on port 5672, keeps its data in `./rabbitmq-data`, and has the user `guest` and the virtual host `/`.

- Connections: PLAIN, AMQPLAIN and ANONYMOUS logins, tuning, heartbeats, channel and connection errors with upstream's texts.
- Direct, fanout, topic and headers exchanges, exchange-to-exchange bindings, alternate exchanges.
- Classic queues: priorities, length and byte limits, message and queue TTL, dead lettering with `x-death`, single active
  consumer, consumer priorities, exclusive and auto-delete queues.
- Consumers with prefetch, `basic.get`, acknowledgements, publisher confirms, transactions, mandatory messages, CC/BCC,
  direct reply-to.
- Storage: durable queues, exchanges, bindings and persistent messages survive `kill -9`. Confirms, `tx.commit-ok` and the
  replies to declarations come after the data is synced. One append-only log for each node, tidied as it goes.
- Messages of classic and quorum queues are not in memory once the log has them safely: the log's files are looked at through memory that the
  kernel fills and takes back (`source/rabbit/log_windows.loup`). A waiting message takes about 600 bytes of the broker's own memory, as large
  as it may be. Messages that need not survive a restart go to the log, too, when 2048 others wait before them in a classic queue. What
  publishers send faster than the disk takes it is in memory until then. The memory that the alarm goes by is without what of the log is
  looked at that way (`tests/harness/backlog.py`).
- Queues and bindings go at a cost that does not depend on how many there are: a connection that ends with 30,000 bound exclusive queues
  holds the node up for 0.6 seconds (`tests/harness/many_queues.py`).
- Virtual hosts with metadata, users (SHA-256, SHA-512 and MD5 password hashes), permissions, topic permissions, limits of
  users, virtual hosts and the node.
- Policies and operator policies for queues and exchanges.
- Quorum queues: replicated by Raft (`source/ra/`), with delivery limits, priorities, length and byte limits, TTL, single
  active consumer, dead lettering at most once and at least once, delayed retries. What of upstream's queue arguments and
  policy keys is not ported is refused.
- Streams (`source/osiris/`): replicated logs with retention by size and age, bloom filters, offsets and single active consumers,
  used as queues over AMQP or with the stream protocol (`rabbitmq-plugins enable rabbitmq_stream`), super streams included.
- AMQP 1.0 on the same port: sessions, links and flow control, all queue types, settlement modes and outcomes, anonymous terminus,
  dynamic queues, direct reply-to, property and SQL filters of streams, the management node (`/management`) for queues, exchanges
  and bindings, and one connection for each container id (`sole-connection-for-container`). Messages go from one protocol to the
  other and back.
- Clusters: definitions are kept by a Raft group of all nodes. Any queue can be used from any node, direct reply-to
  included. Quorum queues go on while more than half of their members are there. New queues are placed as
  `queue_leader_locator` and `x-queue-leader-locator` say.
- Definitions (`load_definitions`, or `definitions.*` with a file, a directory or a web server), as RabbitMQ exports them: see below.
- `rabbitmq.conf` (`--config` or `RABBITMQ_CONFIG_FILE`; a file or a directory of `.conf` files). All of upstream's keys are
  known. One that does nothing here yet is logged as a warning; a backend of one's own and what else would
  leave a node less safe than it looks stop the start.
- TLS 1.3 and 1.2 for the clients of every protocol, and for shovels and federation upstreams: see below.
- The management interface (`rabbitmq-plugins enable rabbitmq_management`): see below.
- `rabbitmqctl`, `rabbitmq-diagnostics`, `rabbitmq-queues`, `rabbitmq-streams`, `rabbitmq-upgrade` and `rabbitmq-plugins` (`build/`, links to the broker's own program): see below.
- Memory and disk alarms: publishers of every node are held back while one is short, and told with `connection.blocked`.

Checked with unit tests (`tools/test.sh`, `tools/test-native.sh`) and real clients (`tests/harness/`). `cluster.py` kills nodes
and cuts them off at random while clients publish, and looks for every confirmed message; `in_cluster.py` runs the suites for
one node against a follower of three.

## Limits, deprecated features, definitions, and listeners behind a proxy

`tests/harness/features.py`, `definitions_sources.py`, `proxy_protocol.py` and `members.py` check these.

- Settings come from `/etc/rabbitmq/rabbitmq.conf` or `RABBITMQ_CONFIG_FILE`, and from `/etc/rabbitmq/conf.d/*.conf` or `RABBITMQ_CONFIG_FILES` (a
  directory or a pattern; `*` and `?` only in the name of the file); `include FILES` and `$(<FILE)` work as in upstream, relative to the file they are in. The last word
  on a key counts. A main file that is named but missing stops the node, where upstream goes on without it.
- `advanced.config` can say what `rabbitmq.conf` can, with the applications' own names (`{rabbit, [{tcp_listeners, [5672]}]}`), and takes the
  place of the whole setting as in upstream. The names come from upstream's schemas (`tools/gen_schema_keys.py`). Log formatters
  (`{rabbit_logger_text_fmt, #{...}}`, `{rabbit_logger_json_fmt, #{...}}`) work as far as `rabbitmq.conf` can say the same, and certificates and keys may
  stand in the file (`cert`, `key` and `cacerts` as binaries; no DSA keys). Still refused there: Erlang's other formatters, formats of
  one's own for the time or with conditions, and what only Erlang applications know (`kernel`, `ra`, ...).
  Of what no other file can say these work: `default_consumer_prefetch`, `server_properties`, `trace_vhosts`,
  `dead_letter_worker_consumer_prefetch`, `dead_letter_worker_publisher_confirm_timeout` and `queue_count_start_random_selection`.
  Those that only tune Erlang's processes (`quorum_tick_interval`, `delegate_count`, ...) are warned of; the others are refused.
  `tests/harness/advanced_config.py` checks it.
- `policies.max_*`, `runtime_parameters.*` and the limits for each kind of parameter; `classic_queues.enabled` and its like;
  `product.name`, `product.version` and `motd_file`; `initial_frame_max`; `prevent_startup_if_node_was_reset`.
- `deprecated_features.permit.*`: those that upstream 4.4.2 has, with their warnings, and `rabbitmqctl list_deprecated_features`. With
  `amqp_address_v1` permitted, AMQP 1.0 takes addresses of version 1. A limit for the whole channel (`basic.qos` with `global`) works
  if `global_qos` is permitted. A classic queue that another node leads asks the channel for places before it sends (`rabbit_limiter.loup`,
  `tests/harness/shared_limit.py`). At the limit consumers that do not acknowledge get nothing either, as upstream.
- Policies place queues: `queue-leader-locator`, `initial-cluster-size` for streams, and `queue-master-locator` where that is permitted.
- `definitions.import_backend` is `local_filesystem` or `https` (`definitions.https.url`, with `definitions.tls.*`; `http` works, too). With
  `definitions.skip_if_unchanged` a node remembers the hash of what it imported (`definitions.hashing.algorithm`) and does not import
  the same again. Such a hash is of our own making: one that upstream wrote says nothing here, and then the import is done once more. A certificate that
  no authority of the system or of `definitions.tls.cacertfile` signed is refused.
- `rabbitmqctl import_definitions --skip-if-unchanged` does what its help says. (Upstream's looks for the option in the wrong
  place, and imports always.) `--format erlang` works, too (see the command line tools).
- `proxy_protocol`, and `mqtt.`, `stomp.`, `web_mqtt.` and `web_stomp.proxy_protocol`: a load balancer says with the PROXY protocol, version 1 or 2, who the
  client is, before TLS begins. For streams upstream has no such key in `rabbitmq.conf`; `{rabbitmq_stream, [{proxy_protocol, true}]}` in
  `advanced.config` does it. A client that says it comes from this machine is believed only on a connection from this machine.
- `tcp_listen_options.*`, and the same for `mqtt`, `stomp` and `stream`: `backlog` (1024 unless it is said, upstream has 128), `nodelay`, `keepalive`,
  `recbuf`, `sndbuf`, `tos`, `priority`, `dontroute`, `linger.*` and `send_timeout`. What is for Erlang's own buffers has no meaning
  and is warned of; so are `fd` and `port`. Unlike upstream, a closed connection sends what is left unless `linger` says otherwise.

- `message_interceptors.incoming.*` and `outgoing.*`: the node, the time and the MQTT client id in what comes in, and the time in what goes out. A
  message that says itself when it was sent, in both places that the broker would write, counts as stamped. Wills
  that MQTT holds back for a while are not changed.
- `quorum_queue.continuous_membership_reconciliation.*`: quorum queues get members on nodes that join, up to the size they aim at, and lose those of nodes
  that were forgotten. The leaders' nodes look after it, some time after a node came or went, and otherwise once an hour.
- `listeners.tcp.NAME = unix:/run/rabbitmq/rabbitmq.sock:0` (or `local:...`, and the same for `listeners.ssl`): clients of AMQP 0-9-1 and 1.0 may come by a
  Unix domain socket, and count as coming from this machine. The socket goes when the listener does; what else lies there is left alone, and
  so is the socket of a node that was killed, which has to be removed before the node starts again, as with upstream. `tests/harness/unix_sockets.py` checks it.
- `listeners.startup_delay`; `quorum_queue.max_append_entries_rpc_batch_size` (512 unless it is said); the login `RABBIT-CR-DEMO`, which asks in two steps.
- systemd: `READY=1`, `STATUS=`, `STOPPING=1` and the watchdog go to `NOTIFY_SOCKET`; a terminal shows the state in its title. Tested with
  a socket of the suite's own, not with systemd.

## Environment variables

As upstream has them (`tests/harness/environment.py`), also without `RABBITMQ_` before the name, and an empty one counts as not set:

- `NODENAME`, `USE_LONGNAME`, `NODE_IP_ADDRESS`, `NODE_PORT` (if the configuration has no `listeners.tcp`), `DIST_PORT` (20000 above
  `NODE_PORT` if not set), `DEFAULT_USER`, `DEFAULT_PASS`, `DEFAULT_VHOST` (which count more than the configuration).
- `MNESIA_BASE` and `MNESIA_DIR` say where the data is; without them, and without `--data`, it is `./rabbitmq-data`, unlike upstream.
  `STREAM_DIR` is for the files of streams.
- `CONFIG_FILE`, `CONFIG_FILES`, `ADVANCED_CONFIG_FILE`, `ENABLED_PLUGINS_FILE`, `ENABLED_PLUGINS`, `LOG`, `LOGS`, `LOG_BASE`, and `SYS_PREFIX` for all
  that is below `/etc/rabbitmq`.
- `PID_FILE`, or else `<data directory>.pid`: the number of the process, taken away at an orderly end unless `KEEP_PID_FILE_ON_EXIT` is set.
- `/etc/rabbitmq/rabbitmq-env.conf`, or `CONF_ENV_FILE`: a program for the shell that sets any of these, for the broker and for the tools.
- `DBG`, `FEATURE_FLAGS`, `FEATURE_FLAGS_FILE`, `PLUGINS_DIR`, `PLUGINS_EXPAND_DIR` and `QUORUM_DIR` do nothing, which is said in the log.

A queue's `x-expires` goes on while its node is stopped: the node writes down at an orderly end how long each classic queue was idle.

## A cluster

Each node needs a name, a node port that the others reach, and the same cookie:

```
RABBITMQ_NODENAME=rabbit@host1       # rabbit@localhost if not set; without a host this machine's name is added
RABBITMQ_DIST_PORT=25672             # the default
RABBITMQ_ERLANG_COOKIE=...           # or .erlang.cookie in the data directory or the home directory
```

and in `rabbitmq.conf` of all of them:

```
cluster_formation.classic_config.nodes.1 = rabbit@host1
cluster_formation.classic_config.nodes.2 = rabbit@host2:25673   # a port if it is not the usual one
```

A node without data joins the cluster that any of them is in; if there is none, the first by name begins one. Without a
cookie the node port stays closed.

- Links between nodes, and those of the tools, prove the cookie (HMAC-SHA256) but are **not encrypted** unless they are told to use TLS (below):
  use them in a network you trust.
- TLS between nodes is said where upstream has it, in the arguments for the Erlang runtime: `RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS` for nodes and
  `RABBITMQ_CTL_ERL_ARGS` for the tools, with `-proto_dist inet_tls` and `-ssl_dist_optfile FILE` or `-ssl_dist_opt server_certfile FILE ...`. Of
  the file, `[{server, [...]}, {client, [...]}].`, the options that `ssl_options` has here are ported; others (`verify_fun`, `ktls`,
  `crl_check`) stop the node. Other arguments mean nothing here and are warned of. `tests/harness/node_tls.py` checks it.
- `node_tags.*` and `quorum_queue.member_placement_tag` (or the policy `member-placement-tag`, or `x-member-placement-tag`): a new quorum queue
  gets its members on nodes with different values of that tag, such as availability zones. `target-group-size` in a policy is what
  the reconciliation below aims at for its queues.
- `net_ticktime`: the seconds of silence after which a node counts as gone, 6 unless it is said (Erlang's own is 60).
- Host names are looked up in `/etc/hosts`, then with the name servers of `/etc/resolv.conf`, over TCP; IPv4 only from there.
- A leader that is killed is replaced in about 0.3.
- `rabbitmqctl join_cluster rabbit@host2` makes a node join by hand; a node at another port than 25672 is named
  `rabbit@host2:25673`. What the node had before is deleted, as with upstream.
- `rabbitmqctl forget_cluster_node` takes a node out that is stopped or lost. One that lost its data can join again only after
  that; one that still has its data refuses to start until `reset`.
- `rabbitmqctl force_standalone_khepri_boot`, on a node that is left when most others are lost, makes it go on alone. Quorum
  queues that lost their majority stay without one.
- An operation on definitions fails after 30 seconds without a majority (`metadata_store.khepri.default_timeout`), as upstream's does. What
  timed out stays in the log and is done once there is a majority. Queues that go with their connections or consumers go then, too.
- Declaring, consuming from or attaching to a quorum queue without a majority times out after 30 seconds; what is published to it is refused
  after 65 seconds.
- `forget_cluster_node` deletes the classic queues that were on that node. Quorum queues and streams that had no other member stay, without
  one, until they are deleted; the command names them and ends with 69, although the node is gone from the cluster, as with upstream.
- Direct replies that other nodes route are dropped quietly once their reader is gone; a node remembers the last few thousand names of
  such readers.

## The command line tools

They find the node as upstream's do: `-n rabbit@host`, `RABBITMQ_NODENAME`, and the cookie from `--erlang-cookie`,
`RABBITMQ_ERLANG_COOKIE` or `~/.erlang.cookie`. There is no port mapper: a node on another port than 25672 needs
`-n rabbit@host:port` or `RABBITMQ_DIST_PORT`.

Users, permissions, virtual hosts, policies, parameters, limits, definitions, the `list_` commands, deleting and purging
queues, closing connections, reports, the log, addresses and names of hosts, members of quorum queues (`rabbitmq-queues`), starting,
stopping and waiting for nodes, joining and leaving clusters, maintenance mode (`rabbitmq-upgrade drain`, `revive`), `status`,
`cluster_status`, feature flags, limits of memory and disk, and the health checks work.
Upstream's texts, columns, formats (`--formatter json|csv|pretty_table|erlang|...`) and exit codes are kept. Different or
missing, always with an error where something is asked for that is not there:

- Commands about the Erlang machine (`eval`, `remote_shell`, `erlang_version`, `observer`, ...).
- `environment` shows the settings of the broker itself, and `report` leaves out the arguments of the Erlang machine.
- `--format erlang` of definitions has the kinds of terms that definitions are made of; no tuples, functions or numbers beyond 63 bits.
- Titles are not bold, and the `erlang` formatter prints on one line.
- The memory of queues is an estimate from the number and the sizes of their messages.
- The tools do not look for a cookie that lies only in the node's data directory.

Passwords can be hashed with PBKDF2 (`password_hashing_module = rabbit_password_hashing_pbkdf2_sha256`). A login then takes about a
second of a processor, of which other clients do not notice more than some milliseconds at a time (`source/rabbit/password_keeper.loup`); an
`auth_backends.cache` spares most of it. Creating such a user, changing the password and `/api/auth/hash_password` do hold up the node for
that second. `list_channel_interceptors` and `set_channel_interceptor_priorities` know the one interceptor there is, of `rabbitmq_sharding`.

## The log

`log.console.*`, `log.file.*` (with `rotation` by size and date, and compressed old files), `log.exchange.*`, `log.syslog.*` (UDP, TCP,
TLS), `log.journald.*`, the levels and files of categories (`log.connection.level`, ...), the formats as text and JSON, `log.dir`, `RABBITMQ_LOGS`, `RABBITMQ_LOG` and
`RABBITMQ_LOG_BASE` are as upstream has them, and so are `log_location`, `log_tail` and `log_tail_stream`.
`tests/harness/logging_suite.py` checks them. Different from upstream:

- With no setting at all the log goes to the standard output, as in upstream's container image, not to a file in `/var/log/rabbitmq`.
  Files go to `log` in the data directory if nothing says where.
- Times, and the hours of rotation dates, are those of UTC.
- `$pid` is always `<0.0.0>`.
- What does not fit into one datagram does not get to the journal or to a syslog server by UDP.
- What the broker writes has our own words in many places.

## Plugins and the management interface

All plugins are in the program; `enabled_plugins` (`RABBITMQ_ENABLED_PLUGINS_FILE`, by default `/etc/rabbitmq/enabled_plugins`) or
`RABBITMQ_ENABLED_PLUGINS` says which of them run. There are `rabbitmq_management`, `rabbitmq_management_agent`,
`rabbitmq_web_dispatch`, `rabbitmq_stream`, `rabbitmq_stream_common`, `rabbitmq_stream_management`, `rabbitmq_prometheus`, `rabbitmq_stomp`,
`rabbitmq_web_stomp`, `rabbitmq_web_stomp_examples`, `rabbitmq_mqtt`, `rabbitmq_web_mqtt`, `rabbitmq_web_mqtt_examples`,
`rabbitmq_consistent_hash_exchange`, `rabbitmq_random_exchange`, `rabbitmq_recent_history_exchange`,
`rabbitmq_jms_topic_exchange`, `rabbitmq_event_exchange`, `rabbitmq_amqp1_0` (which does nothing, as there) and `rabbitmq_sharding`; those of the sections below come on top. A name
that upstream does not know is ignored with a warning, as there.

The API listens on port 15672 with upstream's paths, status codes, columns, paging, sorting and rates (`tests/harness/management.py`
has most cases of upstream's own suite), and serves upstream's web pages; `tests/harness/web_ui.py` walks through them in a browser.
`http_dispatch.access_log_dir` and `management.http_log_dir` say where the requests to all of these pages are logged, with upstream's lines and file names (the size is always that of what was sent); as there, nobody rotates
these files.
Answers of more than 300 bytes go out as gzip to those who take it, as Cowboy does it, unless `management.tcp.compress` (or the like for
`ssl` and Prometheus) is off.
With `management.credential_encryption_secret` browsers keep an encrypted token instead of the password; nodes of upstream with the same secret can read it.
The passwords that the program itself holds in memory are not disguised there, as upstream does for its crash dumps.
Different or missing, each refused if it is configured or asked for:

- `rabbitmqadmin` for download. The version of Erlang is shown as `none`, the threads of the program as its processes.
- The memory of a queue is an estimate from the number and the sizes of its messages.

## Exchange types, events and sharding

- The consistent hash exchange picks buckets with a generator (`exs1024`) that was written without an Erlang to compare it with: that
  messages spread evenly and that a key keeps its queue is tested, that it is the same queue as upstream's is not.
- Selectors of the JMS topic exchange work; the clients' other JMS parts do not (see AMQP 1.0).
- `amq.rabbitmq.event` and `rabbitmq-diagnostics consume_event_stream` have the events of the broker. Queues that AMQP 1.0 and
  stream clients have for themselves (`rabbit_volatile_queue`) give none.

## The endpoint for Prometheus

`rabbitmq-plugins enable rabbitmq_prometheus`: port 15692, with `/metrics`, `/metrics/per-object`, `/metrics/detailed` and
`/metrics/memory-breakdown`, and upstream's names, labels and filters (`tests/harness/prometheus.py`). Different or missing:

- Metrics of the Erlang machine (`erlang_vm_...`, `erlang_mnesia_...`), and of Ra's files (segments, mem tables, `rabbitmq_raft_wal_...`):
  there is nothing of the kind. In `rabbitmq_build_info` the version of Erlang and of the client library are `none`.
- What only an Erlang node counts is 0: reductions, garbage collections, reads and writes of files.

## STOMP

`rabbitmq-plugins enable rabbitmq_stomp`: port 61613, STOMP 1.0, 1.1 and 1.2, with upstream's destinations, headers, errors, `stomp.*`
settings and `list_stomp_connections`. Upstream's own Python suite passes (`tests/harness/stomp_python.py`), and the cases of its
`system_SUITE` were written again (`tests/harness/stomp_suite.py`).

`rabbitmq_web_stomp` has the same by WebSockets, on port 15674 at `/ws`, with `web_stomp.*`: origins, HTTP authentication, compression,
limits and close codes as upstream has them (`tests/harness/web_stomp.py`). A compressed message stands by itself
(`no_context_takeover`), and settings for the number of acceptors and the lengths of headers are
taken with a warning and do nothing. `rabbitmq_web_stomp_examples` serves upstream's pages on port 15670.

## HTTP/2

All web listeners speak it as Cowboy does there, with its limits (`rabbitmq_web_dispatch/http2_connection.loup`). Without TLS a client begins
with it or asks for it by an upgrade (`h2c`). With TLS, Web STOMP and Web MQTT agree on it (ALPN), and WebSockets are streams of one connection
then (RFC 8441), each a connection of its own for the broker (`web_streams.loup`); the management interface and the metrics agree on nothing, as
upstream's do, and stay with HTTP/1.1 there. Headers are sent unsqueezed. `tests/harness/http2.py` checks it with Node.js and curl.

## MQTT

`rabbitmq-plugins enable rabbitmq_mqtt`: port 1883, MQTT 3.1, 3.1.1 and 5.0, with `mqtt.*` settings and `list_mqtt_connections`. Sessions
are queues (`mqtt-subscription-<client ID>qos0` and `qos1`, classic or, with `mqtt.durable_queue_type`, quorum ones), QoS 0 without a session
has a queue that keeps nothing, a client ID has one connection in the whole cluster, and messages go to and come from the other protocols
as upstream converts them. Of 5.0 there are session and message expiry, topic aliases, subscription identifiers and options, user
properties, flow control, delayed wills and reason codes; as with upstream, no shared subscriptions, and QoS 2 is taken as QoS 1. Retained
messages are, as upstream has it, only known to the node they were published at and only found by a filter without wildcards.
`rabbitmq_web_mqtt` has the same by WebSockets, on port 15675 at `/ws`. The cases of upstream's suites were written again
(`tests/harness/mqtt_suite.py`, also by WebSockets, and `mqtt_cluster.py`). A node that hears that one of its clients is at another node now
asks that node whether it still is before it sends the client away: what it heard may be older than its own connection.

## Tracing and top

`rabbitmqctl trace_on` and `trace_off` work for each virtual host on each node, with messages of every protocol but the stream one, as
upstream has it. `rabbitmq_tracing` writes them to files (text or JSON) and has its API and page; `rabbitmq_top` shows what the program
does. `tests/harness/tracing.py` checks both. Different:

- What is traced is forgotten when the node's app stops, too (upstream keeps it until the node itself stops).
- `rabbitmq_top` has a row for the program, and one for each connection, channel and queue. Reductions are the packets of a connection, else
  0; there are no ETS tables, and that list is empty.

## Peer discovery

`cluster_formation.peer_discovery_backend` names who knows the other nodes: `classic_config` (the default), `dns`, `aws`, `consul`,
`etcd` or `k8s`, with upstream's settings and environment variables. All but the first two need their plugins
(`rabbitmq_peer_discovery_*`); with one that is not enabled a node does not start. Under them are ports of
`rabbitmq_aws` (signed requests, `~/.aws` files, the instance's metadata service with IMDSv2), and a small HTTP/2 and gRPC client of our
own for etcd. `cluster_formation.proxy.*` leads through proxies. `cluster_formation.node_cleanup.*`
removes nodes that cannot be reached and that the backend knows nothing of any more; as upstream has it, only with
backends that name all nodes (`classic_config`, `dns`, `aws`).

`tests/harness/peer_discovery.py` runs clusters with a real etcd and a real Consul (both have to be installed; it was run with etcd
3.4.30 and Consul 1.20.1), and with an AWS and a name server that are played by the test. None of it has met the real AWS, and Kubernetes was only
played with names. Different from upstream:

- With `consul` and `etcd` a node also tells its port for other nodes (`loup-rabbitmq-node-port` in the service's metadata, `port` in etcd's
  value), as there is no epmd to ask.
- Locks: `aws`, `dns` and `k8s` need none, since the metadata store takes nodes in one after the other. `internal_lock_retries`
  is read and does nothing. `lock_acquisition_failure_mode` is refused.
- Of AWS's configuration files, settings within settings (those that are indented) are passed over: upstream reads them and uses none.
- `cluster_formation.registration.enabled = false`, `cluster_formation.target_cluster_size_hint` and `discovery_retry_*` are as there.

`distribution.listener.interface` and `distribution.listener.port_range.*` say where a node listens for others: at the first free port
of the range. Others look for it at the port that they have themselves unless they are told another, so a range
of one port is the usual case.

## TLS

`source/loup_tls/` is a library of our own, as Loup has none: TLS 1.3 and 1.2, both sides, with X.509. It was checked against OpenSSL and Python
(`tests/harness/tls.sh`), with known answers for all of its arithmetic, and with broken input; **nobody else has reviewed it**, which counts for more here
than in the rest. `tests/harness/broker_tls.py` checks the broker with it.

- `listeners.ssl.*` and `ssl_options.*`, those of MQTT, STOMP, the stream protocol, management, Prometheus and the web plugins,
  `amqp_client.ssl_options.*` and `amqp10_client.ssl_options.*`, and the parameters of `amqps://` URIs. Certificate files are read again every two minutes.
- Suites: AES-GCM and ChaCha20-Poly1305, with ECDHE over X25519, P-256, P-384 and P-521; certificates with RSA, ECDSA and Ed25519 keys. AES is only offered on
  processors with instructions for it, as anything else would tell of the key by its time.
- Left out on purpose: TLS 1.1 and older, CBC suites, finite field Diffie-Hellman and pre-shared keys. They are old ways with known weaknesses, or (the last)
  need what `rabbitmq.conf` cannot say. A client with TLS 1.2 that knows neither AES-GCM nor ChaCha20 with ECDHE cannot connect, where upstream may let it in. Suites of those kinds in a list
  of `ciphers` are passed over with a warning, unless no other is left; `dh`, `dhfile` and `psk_identity` are warned of; old versions are refused.
- Sessions of TLS 1.2 are taken up again by their identifiers, for listeners and for connections that the broker opens, unless
  `reuse_sessions = false`: up to 1000 of them per listener's settings, for a day, in memory. If the trust store or lists of revoked certificates have a
  say in a certificate, there is always a whole handshake (Erlang's `ssl` would not ask again). Tickets there are none, nor does Erlang give any out unless it is told to,
  which `rabbitmq.conf` cannot.
- Name constraints of authorities count, as in Erlang not those of a root itself. A name with an asterisk that would cover an excluded host is refused.
- Key files may be locked with AES, 3DES or DES (PBES2, PBES1 with DES, and `DEK-Info`); the way of PKCS#12 (`-v1 PBE-SHA1-3DES`) is refused.
- TLS between nodes: see "A cluster".
- Certificates that were taken back: `crl_check` (`true`, `peer` or `best_effort`) wherever upstream has it, and `ssl_options.crl_sources.*`.
  With an `http` source each handshake fetches the lists that the client's certificates name, as upstream does, once the client is
  known to hold its key and before the broker reads anything from it. A `dir` source is any set of files, PEM or DER, read again every two minutes; upstream reads that key
  but its own cache does not go by it. Where there is no source nothing can be known, so `true` and `peer` refuse every certificate and
  `best_effort` lets all in. Lists by delta, by reason or by another issuer count as none. `tests/harness/revocation.py` checks this.

### Logins by certificate, and the trust store

- `rabbitmq_auth_mechanism_ssl`: the mechanism EXTERNAL for AMQP 0-9-1, AMQP 1.0 and the stream protocol, by `ssl_cert_login_from`; offered on
  connections with TLS only. `mqtt.ssl_cert_login`, `stomp.ssl_cert_login` and `mqtt.ssl_cert_client_id_from` do the same for those protocols, also by
  WebSockets. Shovels and federation links can log in that way (`auth_mechanism=external`, `sasl=external`).
- `rabbitmq_trust_store`: certificates of clients that are good without an authority, from the files of a directory or from a web server, with
  `list_trust_store_certificates` and `refresh_trust_store`. As the listeners start, the files are read already, but what the web server has may still
  be on its way. Providers that are modules of Erlang are told of in the log and do nothing.
- The web server is asked by an HTTP client of our own (`rabbit_common/rabbit_httpc.loup`): one connection for each question.
- `tests/harness/certificates.py` has upstream's cases of both plugins and those of `auth_SUITE` of MQTT about certificates.

## Who may log in and do what

`auth_backends.N`, `.authn` and `.authz` name a chain as in RabbitMQ, for every protocol, the management API, the tools and the shovels and federation
links inside the broker. There are `internal`, `http`, `ldap`, `oauth2`, `cache` and `internal_loopback`; each but the first needs its plugin.

- Whoever has to ask another server does not hold up the broker: the connection that asked waits, and everything else goes on. A check that
  has to ask starts again from its beginning when the answer is there (`source/rabbit/auth_questions.loup`), so nothing may be changed before a
  check. `tools/asked.sh` runs the suites of the protocols against a server that takes its time.
- `rabbitmq_auth_backend_http`: `auth_http.*`, with TLS. A connection to the server is kept for each question that is open.
- `rabbitmq_auth_backend_cache`: `auth_cache.*` and `rabbitmqctl clear_auth_backend_cache`. The kinds of cache that are modules of Erlang are all the
  same one here.
- `rabbitmq_auth_backend_ldap`: `auth_ldap.*` with all queries, StartTLS and TLS, on a client of our own (`ldap_client.loup`). It is
  checked against OpenLDAP (`tests/harness/ldap.py`), not against Active Directory. Names of hosts in certificates may always have
  wildcards (`hostname_verification`), what `log = network` writes has its own words, referrals are not followed, and `anon_auth` stays off.
  Queries can also be written in `advanced.config`.
- `{Backend, [Another, YetAnother]}` in `auth_backends` of `advanced.config`: each of the latter has to allow what is done.
- A user that only another server knows and who changes something with the management API is logged in once more on the node that makes the
  change, if that is another one: their password goes there over the connection between the nodes, which has TLS only if it is set up (see "A cluster").
- Logins that another server is asked about, and those with a certificate, leave nothing behind that grows (300 to 800 of each kind, below 200 bytes a time).
- `tests/harness/auth_backends.py` has the cases of upstream's suites of the other backends.

### OAuth 2

`rabbitmq_auth_backend_oauth2`: whoever has a token (JWT) gives it as the password, and its scopes say what may be done. `auth_oauth2.*` with several
resource servers and providers, scope aliases, rich authorization requests, scopes with wildcards or regular expressions, keys from files, from
`rabbitmqctl add_signing_key` or fetched from the provider (by discovery or `jwks_uri`), and the same in `advanced.config`.

- When a token ends, connections of every protocol are closed as upstream closes them. A new one is taken with `connection.update_secret`, `PUT /auth/tokens`
  and `SaslAuthenticate`; consumers that it does not allow any longer are cancelled.
- The management interface logs in at the provider (`management.oauth_*`), takes tokens as `Authorization: Bearer`, and with a client secret stands between
  the browser and the provider's token endpoint.
- Signatures: RS, PS, ES and HS with SHA-256, 384 and 512, ES256K, Ed25519 and Ed448, and the two last ones of a hash (`Ed25519ph`, `Ed448ph`).
- Upstream looks at the keys that it has fetched again only when a token names one it does not know, and so does this.
- `tests/harness/oauth2.py` has the cases of upstream's suites, with an identity provider of its own (`identity_provider.py`) and a login in a browser.

## Regular expressions

`source/loup_pcre/` is a library of our own after PCRE, as RabbitMQ has it from Erlang (Loup's own knows another kind): permissions, policies, scopes and
filters mean the same as there, and one that would take too long is stopped. It was compared with PCRE2 10.42 on some 150,000 made up patterns and texts, also
with recursion, conditions, `(?|`, `\K`, `\X`, verbs, scripts and other properties in `\p{...}`, and letters outside ASCII in any case. As in PCRE2 since 10.43,
lookbehind may have several lengths. Callouts are read and do nothing. Refused with an error, where PCRE has them: `\C` in Unicode, `(*UTF)` for what is not, script
runs, `(*scs:`, `(*CR)` and the other line ends, and the options `(?a` and `(?r)`. Where a pattern has several errors, another of them may be named than PCRE does.

## Shovels

`rabbitmq-plugins enable rabbitmq_shovel` (also `rabbitmq_shovel_management` and `rabbitmq_shovel_prometheus`): dynamic shovels, set as
parameters, with `src-protocol` and `dest-protocol` `amqp091`, `amqp10` or `local`, by the network or within the broker (`amqp://` without a
host; not for `amqp10`).
Each runs on one node of a cluster and moves to another if that one goes. `shovel_status`, `restart_shovel` and `delete_shovel`, the
management API and its pages, and the metrics are there. `source/amqp_client`, `source/amqp10_client`
and `source/rabbitmq_amqp_client` are the client libraries beneath. Cases of upstream's suites were written again (`tests/harness/shovel.py`, `shovel_cluster.py`,
`static_shovels.py`), and the cases of all of them were compared with ours one by one, as were the sources, function by function. `silent` in `shovel.py` stops the other broker without a word; `five_hundred` runs so many
at once and watches what they cost while idle (lines with nothing to do are looked at four times a second, `OutgoingLines.tick`). `shovels_that_cannot.py` has a hundred shovels that never connect
(no such host, port, virtual host or queue, a wrong password, no permission) and watches that their attempts leave nothing. `shovel_faults.py` kills the source or the destination again and again while messages go: with `on-confirm` none is lost.
`shovel_storms.py SEED,SEED LOGDIR [SECONDS] [quorum|mixed|tls|modes|once]` does to twelve shovels between queues in a cluster of three nodes whatever comes up: nodes are killed, stand still, are cut off or
stop their application, and shovels are restarted, changed, deleted and made again. In the end every confirmed message must have arrived, and each queue has one consumer. It found that a
consumer could stay behind with its messages, or lose its credit, when a leader went while a client sent its commands again (a quorum queue now numbers the commands of each client), and that
a node that lagged behind took a parameter it was given for one that it had already (in a cluster such a change now goes to all nodes, too).
With classic queues it found that messages from another node could come into a queue before its own were back from the log, when its node had just started: they
got the places of older ones, which the log then lost at the next start. What other nodes say to classic queues now waits (`_isEarly` in `rabbit.loup`;
`classic_queue_filled_while_its_node_starts` in `cluster.py`). What a destination refuses, as a classic queue does whose node is away, does not come again from
a source that is a stream: a stream takes every answer for `done`. That is so upstream too.
`modes` has shovels with `on-publish` and `no-ack` too, which may lose messages in a storm, and `once` those that delete themselves after `queue-length` messages.
What comes after the storm has to arrive once and in order.

Static shovels are written in `advanced.config` (`/etc/rabbitmq/advanced.config` or `RABBITMQ_ADVANCED_CONFIG_FILE`), as upstream has them
now and as before 3.7. One of the nodes that have a shovel of that name runs it.

Values in `advanced.config` can be encrypted, `{encrypted, <<"...">>}`, such as the URIs of shovels, and so can the passwords in
`rabbitmq.conf`, `encrypted:...`. As upstream has it, `config_entry_decoder` says how to open them and where the passphrase is: there, in a
file, or typed at the terminal (`prompt`; asked once, not again when the application is started again). `rabbitmqctl encode`,
`decode`, `encrypt_conf_value`, `decrypt_conf_value`, `list_ciphers` and `list_hashes` belong to it. There are fewer ciphers and hashes than
in Erlang: AES with 128, 192 and 256 bits in the modes `cbc`, `cfb8`, `cfb128` and `ctr`, and MD5, SHA-1, SHA-256, SHA-384 and SHA-512;
others are refused. A password such as `a:b` is taken as it
is, where upstream takes any word before a colon for `encrypted`.

The connections of shovels and federation links within the broker are listed as upstream's direct ones are: in the management API, its
overview, the metrics, `list_channels`, the events and the limits of users and virtual hosts, but not in `list_connections`. Those of `local`
shovels are not, as there; what such shovels do is counted as the protocol `local-shovel` of the global counters.
Limits of connections and channels count those of all nodes of a cluster. Each node tells the others what it has, within about 20 ms, so
that clients who come to several nodes at the same moment may pass a limit, as with upstream.

`tests/harness/shovel_lives.py` measures what the lives of shovels leave in memory: made and deleted, changed, done, without their queue, refused,
and at work (it counts what the node takes for itself, not the log files that are mapped). `tests/harness/admin_requests.py` does the same for what administrators ask for. The log of definitions grows for the first 8,192
changes (about 200 bytes each), and what is longer than what it takes the place of makes it grow again: warm up before measuring.
Memory goes on growing a little for thousands of shovels that delete themselves, or of links that start again, and this is no leak: a freed block is used again only for
what is just as long, so there comes to be a block or two of each length. Of what came during 1,500 such shovels 92 percent were free blocks, and what was in use
(34 bytes for each) were statistics and tables that grow in steps. After 900 restarts of a federation link nothing more was alive than before.

`rabbit_shovel_index.loup` says which dynamic shovels take from a queue or an exchange. As with upstream, nothing in RabbitMQ itself asks: it is
for other plugins. So only its unit tests use it, and it is not in the built program.

These modules of upstream have no file of their own, since what they do is done elsewhere: `rabbit_shovel_confirms` (which queues still have to
confirm a message; the channel of a local shovel does it), `rabbit_shovel_locks` (that no two nodes start the same shovel; `chosenNode` decides),
and the two of the Prometheus plugin (supervision).

A `local` shovel with `on-publish` tells its source that a message is done once the broker has taken it, so that one that may not write loses
nothing (`local_refusals_lose_nothing`). With the other protocols that is not known, and as with upstream the source hears of it at once.

Missing, and refused:

- `basic.publish` in the `declarations` of a static shovel: they cannot say what message it is to be. All other methods of a channel work.
  Those that get, take or acknowledge messages are refused for a `local` end, which has no channel, and `basic.consume` for a destination.
- A shovel from `amqp10` to `amqp091` or `local` that is not told an exchange or a queue to send to ends with
  `no_destination_exchange`, and starts again after its delay; upstream's crashes.
- The client for AMQP 1.0 has no WebSockets (upstream's has, but no URI of a shovel asks for them), puts no checksums into footers and does not tell its user the properties of flows.

## Federation

`rabbitmq-plugins enable rabbitmq_federation` (or `rabbitmq_exchange_federation` and `rabbitmq_queue_federation` one by one, and
`rabbitmq_federation_management` and `rabbitmq_federation_prometheus`): upstreams and sets of them as parameters, and policies with
`federation-upstream`, `-set` or `-pattern`. Links of exchanges carry bindings to the upstream and messages back, as far as `max-hops` says;
those of queues take messages only while there is a consumer here and none there. An exchange's links run on one node of a cluster, a
queue's where it is led, and both move. `federation_status`, `restart_federation_link`, the management API and its pages, the metrics and the events are there. Cases of upstream's suites were written again (`tests/harness/federation.py`,
`federation_cluster.py`). What to know:

- As upstream, the queue that a link keeps there has the cluster's name in it, and before `set_cluster_name` each node has another one: a
  link that moves then begins a new queue, and what is left in the old one stays there.
- As upstream, exported definitions of a broker that others federate from have bindings whose exchanges are not in the file; importing them
  where these exchanges are not fails.

## Does not work yet

- Definitions are imported again at every start, as upstream does. What is no longer in the file stays.
- SIGTERM and SIGINT stop a node in good order, as `rabbitmqctl stop` does; while
  it is still starting they end it at once.
- A disk that fails when the log is read from it ends the broker at once.
- Loss of power is not tested, only `kill -9` and, in a unit test, a log without its unsynced end.
- Only Linux on x86-64: syncing directories and locking the data directory use its system calls.
- Upstream's own test suites cannot run here yet: they need Erlang.

## AMQP 1.0

- Refused or missing: addresses of version 1 (upstream refuses them too, unless a deprecated feature is allowed). Topics of JMS
  clients (with selectors and shared subscriptions) are refused with upstream's words: in upstream they need the plugin `rabbitmq_jms`,
  which is not in its open source.
- `rabbitmqctl sole_connection_status` shows the state of the definitions' Raft group: the container ids are kept there.
- The cases in `tests/native/rabbit/amqp_filter_sql_test.lpscr` come from upstream's suite by `tools/gen_sql_cases.py`.

## Streams

- As upstream's, a stream's files are written but not synced before a message is confirmed: what protects it is that most
  members have it. The files have a format of their own.
- Compressed batches go to clients of the stream protocol as they are; consumers over AMQP do not get them, as upstream.

## Loup pitfalls met here (natively compiled code)

Each of these leaks memory; the code works around them. They were found with Loup 1.36.1. The toolchain is now Loup's `main` of 2026-12-29;
most were not tried again with it.

- Not a leak, but slow: `dict.remove` moves all that came later, so it takes 80 µs with 10,000 entries and most of a millisecond with 100,000.
  What may be large and is taken out of often is in a `Table` or `NumberTable` (`source/rabbit_common/tables.loup`). A `dict` whose keys are
  of a type parameter (`dict[K, T]` in a generic class) even looks through all entries to find one: hence the two classes.
- In a generic class, going through a `dict[string, T?]` by its keys and collecting the values never releases them: go through `.values()`.
  A plain `bool` or `int` in such an optional leaves 40 bytes.
- `list[SomeClass].contains(a string)` compiles and crashes the program when it runs: compare a field in a loop instead.
- (New with 1.36.2.) An enum that holds an object or a list and is given to an `async` function: `await connectTo(Endpoint.Tcp(address))` left
  256 bytes for each connection, so for each start of a shovel. Out of a list it is released (`reach` in `source/rabbit/socket_options.loup`;
  `tools/check_enums_to_async.py`).

- (This one wastes memory without losing it.) Every object is as large as one of the class with the most fields in the whole program, 8 bytes
  a field. So wide classes have their fields in parts (`self.quorum.members`), `tools/check_wide_classes.py` finds those that grew, and what
  every message holds is shared where it is empty (`emptyView()`). What waits in a queue
  is two such objects a message (`QueuedMessage` and `Stored`, or `FifoMessage` and `LogEntry`), about 600 bytes.
- An enum with an object in it, held in an optional field of a class.
- `return w.view().toBytes()` loses the buffer; bytes in a variable that is then returned, and what `toBytes()` gives when a function returns
  it, are never released either. `bytesOfView` in `rabbit_binary_parser` is what works.
- A class that an enum's case holds, as a parameter or the result of any method of any interface: nothing that this enum holds is ever
  released again, anywhere in the program. `tools/check_payloads.py` finds such methods.
- An enum itself as a parameter of a method of an interface: each value passed stays.
- An enum with an object in it that is a field of a class, if any method of any interface takes that class: it stays when the object goes. Every
  request to the management API that gets, publishes or declares lost 350 bytes and more by it. Pass what the enum says in plain fields, as
  `Saying` in `source/rabbit/rabbit_direct.loup` does. `tools/check_payloads.py` finds such methods, too.
- `x = changed(x, ...)`, where `x` is a list variable that takes another list's place: the old one stays. Change an object with a list
  in it (`FieldSet`, `NoteList`).
- `option.unwrap_or(object.value()).items` with objects: what the option held stays. So does the text in `word(key).unwrap_or(other)`, and
  that of `a.unwrap_or(b)` where `b` has a name. Use `match`. (Numbers are fine, and so is `self.name.unwrap_or("")`.)
- An element taken straight out of a list that a call returns, `hostOf(name.split(":")[0])` or `let a = made()[0];` with objects: in many
  places the whole list stays. Every login lost 144 bytes by it. Bind the list first, or use `textBefore`. `tools/check_parts_of_calls.py`
  finds both of these.
- A list, dict or `bytes` that crosses an interface, as argument or result; wrap it in an object (`SomeBytes`), and bind that before use.
- In a function that returns a list or dict: one that a `return` gives back by its name is not released where another `return` gives
  something else (72 bytes and what is in it). Put the other value into it and return that. `tools/check_returned_lists.py` finds
  these, and methods of interfaces that return lists.
- `all.push(x.item!)`, `d[k] = x.item!`, `[x.item!]`: an optional field that is unwrapped where it is stored. `x` is never released, and
  in some functions the list that it came from is not, either, even when it is empty. Name the item first; `tools/check_unwrapped_fields.py`
  finds these.
- `self.list = other()`, where the field held a list already: the values of the new one stay. Clear the old one and push into it.
- A text or `bytes` that the caller owns, given to a method of an interface: `host.log("info", "started " + name)`, also from a variable
  that was made, also one of a loop or a `match`. It is never freed. Parameters, fields, elements of lists, literals and texts
  with `#{...}` are fine, so `Lent(text).text` (`rabbit_common/lent.loup`) does it. `tools/check_owned_texts.py` finds such calls.
- Two objects that refer to each other; break the circle. (What a broker is made of gets a nobody in its place when the application stops: `NoSacHome` and its like. An
  old broker that stayed for five such references took 55 KB.)
- `let v = self.vhost!; match v.queue(name) { Some(q) => ... }`, where `vhost` is an optional field: what is found keeps a
  reference for good. Give `v` to a function of its own. (For something that lives long, the count of references, 32 bits,
  would run over in the end.)
- `io.fs.read` (about 1 KB each time); `readText` loses nothing, and `textOfFile` (`source/rabbit/readable_file.loup`) uses it.
- A list literal, or a list that a call returns, given straight to a call whose result is an object, a list or a text
  (`map10([a, b])`, about 1 KB each time; a request for one of ten policies lost 53 KB); bind it first. `tools/check_lists_in_calls.py` finds
  these. The pairs in `for (x in [("a", 1), ("b", 2)])` stay as well, 73 bytes each: every change that an administrator made lost 512 bytes
  for each virtual host by it.
- `let u = users.get(n)!;` and then `u.permissions.keys()`: the list of keys (73 bytes). Use `match`, or give `u` to a function.
  `tools/check_keys_of_options.py` finds these.
- A list variable that is given another list in a branch (`var x = f(); if (...) { x = g(); }`), in some functions; fill the
  first list instead.
- A list from `split` returned as it is; copy it.
- An object assigned to an outer variable inside a `safe` block of an async function; use a function of its own.
- (Of our own making.) `Buffer.discard` leaves the place of what it drops unused until the buffer is empty, so `_freeLength() == 0` does not
  say that a buffer is too small. Doubling it then made a connection that always had more to read take gigabytes. `roomierBuffer` in
  `rabbit_common/rabbit_binary_generator.loup` looks at what is still in it; `tests/harness/fast_publishers.py` watches this.
- (Of our own making, not Loup's.) A list used as a queue, with the place of its first entry beside it, has to let go of those that are done
  also when it is never quite empty: with a standing backlog it kept all that ever went through. `MessageTray`, `Unsettled` and
  others do so; `backlog` in `shovel.py` and `one_is_kept` in `amqp10_cluster.py` watch it.
- The result of a function, given straight to another call, if another module has a function of the same name, even one that
  nobody imports there. `tools/check_names.py` keeps names apart.
- Two classes of one name in different modules, public or not: objects of one are freed as if they were of the other, so that
  what they refer to stays. `tools/check_names.py` keeps these apart, too.
- Two variables of one name in an async function, even in blocks that have nothing to do with each other.
- A text, list, dict or `bytes` out of what a function returned (`let a = made().text`, `return made().text`,
  `for (e in c.info().items)`): the whole object stays. Bind the object first; `tools/check_fields_of_calls.py` finds these.
- `env(name)` (about 130 bytes for a dozen names).
- A list variable that takes another list's place in a loop (`all = next`): the old one stays with all its objects.
- An object with a list in it, in an optional field, and a list field that is given another list.
- Each receive from a `sync.channel` (about 40 bytes); `source/rabbit/signal.loup` uses a semaphore.
- `BufferView.of(bytes)` (73 bytes each time); `viewOf` in `rabbit_common/rabbit_binary_generator.loup` does without it.
- `for (e in found(x)!.items)` and `let a = found(x)!.items;`: what `found` returned is never released. Name it first
  (`tools/check_unwrapped_fields.py`). This was why queue pages lost 3 KB for each quorum queue.
- `io.fs.exists`, `isDir` and `isFile` (175 bytes each time): `isThere`, `isFolder` and `isPlainFile` of `rabbit/paths.loup` in their place. `env(name)`
  (24 bytes if there is no such variable, else 7): what is asked again at each start goes through `ProcessEnvironment`.
- `IpAddr.parse` of a text that is no address (72 bytes): each failed attempt to reach a host by its name. `addressBytes` is asked first.
- An object made inside a closure and put into a list of an object that the closure captured (268 bytes each time).
- The list that a loop goes through right as a `match` gave it: `Some(all) => { for (x in all) … }`. `let each = all;` first.
  `tools/check_looped_payloads.py` finds these.
- The list that `xs.enumerate()` goes through, if `xs` is a variable that the function assigns to: `let all = xs;` first. `tools/check_enumerated_vars.py` finds these. (The key
  stretching of encrypted settings lost one list in each of its iterations.)
- An object made in the call of an async function that takes it as an interface, `await serve(Protocol(x))`: it stays with all it refers to. Name it first.
  `tools/check_objects_to_async.py` finds these. (Each `stop_app` and `start_app` still takes 2 to 9 KB, which is no loss: a new segment and two log entries, until the next snapshot. After 600 of them memory stays where it is. This was one of the two reasons why each `stop_app` and `start_app` left the whole old broker behind, with 9 KB more for each static shovel.)
- What `runtime.entropy().bytes(n)` gives, if it is returned (170 bytes); `randomOctets` makes a list of it first.

- An exception that goes through a function: some of what the function had in hand is not let go of. So a connection notes that it waits
  for an answer (`comesAgain`) instead of throwing `NotYet` all the way. What was found to stay, each time that something is refused:
  - A field given as it is to a call that throws: `check(x.name)`, `check(self.key)`. The text, list or object in it keeps a reference, so
    a text of `x` stays at once, and one of `self` when `self` goes. Name it first: `let name = x.name;`. `tools/check_thrown_past.py`
    finds these in the modules that clients' mistakes lead to (elsewhere it finds too much, since it goes by the names of functions).
  - An enum with an object in it (a decoded method) that only a variable or an argument has, 260 bytes; one in a field of an object is let
    go of. So a method is in a `HeldMethod` from the start; `tools/check_unheld_enums.py` finds others.
  - The list that a `for` goes through, if it is a field of an object and what is done for one of its entries throws.
  - The arguments that a queue or exchange was declared with, when a comparison with them throws: `argsInequivalence` returns the error.
  - `tests/harness/refusals.py` measures what 120 kinds of requests leave, most of them refused: AMQP 0-9-1 and 1.0, STOMP, MQTT, streams
    and the management API.

That a queue's method is in a `HeldMethod` costs about 5% more
processor time for each message published over AMQP 0-9-1.

One crashes:

- A list field of an object that the function made, given straight to a call that throws (`check(made.items)`): the list is
  freed twice. Bind the field first; `tools/check_borrowed_lists.py` finds such calls.

One does not compile: a program with these modules that also imports `system.text`, `system.env`, `system.collections` or
`system.json` calls the wrong functions. `rabbit_common/numbers.loup` has what is needed of them, and `tools/check_names.py` refuses the
imports.

Also:

- `net.tcp` cannot set `TCP_NODELAY`; `source/rabbit/socket_options.loup` does.
- There is no name lookup and no UDP; `source/rabbit/node_names.loup` asks over TCP.
- `dict.remove` takes time proportional to the size of the dict.
- `bytes` take about 14 times their length; read files into a `Buffer`.
- `DirHandle.osHandle()` is an `O_PATH` descriptor, which cannot be synced.
- `system.json` has no tree of nodes yet; `rabbit_json.loup` reads JSON itself.
- In the interpreter, `if (...) { text = text + ".0"; }` on a text that came from a float can fail with an IndexError; a new
  name for the result works. So can `if (...) { text = text + "\n"; }` in a long function: build a list and join it.
- `directory(...)` does not work in the interpreter ("Function not implemented"), only natively.
- The interpreter is slow at loops over bytes: such tests are in `tests/native`.

## Next

What has never been tried: a real loss of power, Active Directory, AWS, Kubernetes and systemd themselves (only stand-ins), and upstream's own suites, which need
Erlang. The rest that the sections above call missing has no meaning without Erlang.
