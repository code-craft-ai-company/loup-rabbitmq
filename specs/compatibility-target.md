# Compatibility target

The reference is RabbitMQ 4.4.2 (`tools/fetch-upstream.sh` pins the commit).

## What must match

Everything a client, an operator or a tool sees: AMQP 0-9-1 and 1.0, MQTT, STOMP, streams and their WebSocket forms;
reply codes and error texts; the management HTTP API and UI; `rabbitmqctl` and the other tools; `rabbitmq.conf`,
`advanced.config`, `enabled_plugins`; exported and imported definitions; metric names.

## What does not

- The protocol between nodes. Loup nodes cluster only with Loup nodes. There are no mixed clusters with Erlang nodes.
- The files in the data directory. An Erlang node's data directory is not opened. Move with definitions, a shovel or
  federation.
- Anything that needs an Erlang VM: `rabbitmqctl eval`, plugins shipped as `.ez` files.

## What lies beneath RabbitMQ

Ported by behaviour, as far as RabbitMQ uses it: Raft (Ra 3.2.0), the metadata store (Khepri 0.19.4), the stream log
(Osiris 1.14.1), the HTTP server (Cowboy) and what the broker takes from Erlang/OTP.

## Order

1. AMQP 0-9-1 with exchanges, bindings and classic queues, in memory. **Done.**
2. Durable storage, users and permissions, policies, configuration files. **Done.**
3. Raft, the metadata store, quorum queues, clustering. **Done.**
4. Streams, AMQP 1.0, the management interface, the command line tools, then the other plugins. All but the
   other plugins are done; of these, the exchange types, the event exchange, sharding, Prometheus, STOMP, MQTT and their WebSocket
   forms are.
