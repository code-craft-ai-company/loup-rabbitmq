# Current work

Stage 1 of `specs/compatibility-target.md`: an AMQP 0-9-1 broker that holds everything in memory.

## Works

`tools/build.sh && build/loup-rabbitmq [port]` starts a server (default port 5672, user `guest`, vhost `/`).

- Connections: PLAIN, AMQPLAIN and ANONYMOUS logins, tuning, heartbeats, channel and connection errors with upstream's texts.
- Direct, fanout, topic and headers exchanges, exchange-to-exchange bindings, alternate exchanges.
- Classic queues: priorities, length and byte limits, message and queue TTL, dead lettering with `x-death`, single active
  consumer, consumer priorities, exclusive and auto-delete queues.
- Consumers with prefetch, `basic.get`, acknowledgements, publisher confirms, transactions, mandatory messages, CC/BCC,
  direct reply-to.

Checked with unit tests (`tools/test.sh`) and two real clients (`tests/harness/interop_pika.py`, `interop_pyamqp.py`).

## Does not work yet

- **Nothing is durable.** Durable queues and persistent messages are gone when the process ends.
- No configuration file, user management, policies, topic permissions, memory or disk alarms, TLS, or clean shutdown.
- Quorum queues and streams are refused; AMQP 1.0, MQTT, STOMP, the management interface and the command line tools do not
  exist. Upstream's own test suites cannot run here yet: they need Erlang.
- Deleting a queue or an exchange looks through all bindings of the exchanges it is bound to.

## Loup 1.36.1 pitfalls met here (natively compiled code)

Each of these leaks memory; the code works around them.

- An enum with an object in it, held in an optional field of a class.
- A list literal of new objects given straight to a call; bind it first.
- A list from `split` returned as it is; copy it.
- An object assigned to an outer variable inside a `safe` block of an async function; use a function of its own.
- Not worked around: a `bytes` value that passes through two returns (about 350 bytes for each connection).

Also: `dict.remove` takes time proportional to the size of the dict.

## Next

Stage 2: storage that survives a restart, users and permissions, policies, the configuration file.
