# Current work

Stages 1 and 2 of `specs/compatibility-target.md` are done: an AMQP 0-9-1 broker for one node, with durable storage, users and
permissions, policies and a configuration file.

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
- Virtual hosts with metadata, users (SHA-256, SHA-512 and MD5 password hashes), permissions, topic permissions, limits of
  users, virtual hosts and the node.
- Policies and operator policies for classic queues and exchanges.
- Definition files (`load_definitions`, a file or a directory), as RabbitMQ exports them.
- `rabbitmq.conf` (`--config` or `RABBITMQ_CONFIG_FILE`; a file or a directory of `.conf` files). All of upstream's keys are
  known. One that does nothing here yet is logged as a warning; TLS, other authentication backends and what else would
  leave a node less safe than it looks stop the start.

Checked with unit tests (`tools/test.sh`, `tools/test-native.sh`) and real clients (`tests/harness/`).

## Does not work yet

- Users, permissions, policies and virtual hosts change only through the configuration and definition files: the command line
  tools and the management interface come in stage 4.
- Definitions are imported again at every start, as upstream does. What is no longer in the file stays.
- No memory or disk alarms, TLS, consumer timeouts, `advanced.config`, encrypted values or clean shutdown (a stop is like a crash).
- Bodies of all messages stay in memory. Starting takes about 3 seconds and 200 MB for a log of 60 MB.
- Loss of power is not tested, only `kill -9` and, in a unit test, a log without its unsynced end.
- Only Linux on x86-64: syncing directories and locking the data directory use its system calls.
- Quorum queues and streams are refused; AMQP 1.0, MQTT, STOMP, the management interface and the command line tools do not
  exist. Upstream's own test suites cannot run here yet: they need Erlang.
- Deleting a queue or an exchange looks through all bindings of the exchanges it is bound to.

## Loup 1.36.1 pitfalls met here (natively compiled code)

Each of these leaks memory; the code works around them.

- An enum with an object in it, held in an optional field of a class.
- A list literal of new objects given straight to a call; bind it first.
- A list from `split` returned as it is; copy it.
- An object assigned to an outer variable inside a `safe` block of an async function; use a function of its own.
- Each receive from a `sync.channel` (about 40 bytes); `source/rabbit/signal.loup` uses a semaphore.
- Not worked around: a `bytes` value that passes through two returns (about 170 bytes for each connection).

Also:

- `dict.remove` takes time proportional to the size of the dict.
- `bytes` take about 14 times their length; read files into a `Buffer`.
- `DirHandle.osHandle()` is an `O_PATH` descriptor, which cannot be synced.
- `system.json` has no tree of nodes yet; `rabbit_json.loup` reads JSON itself.
- The interpreter is slow at loops over bytes: such tests are in `tests/native`.

## Next

Stage 3: Raft, the metadata store, quorum queues, clustering.
