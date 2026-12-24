# loup-rabbitmq

A port of [RabbitMQ](https://github.com/rabbitmq/rabbitmq-server) 4.4.2 to Loup: the broker, its plugins, its command
line tools and the libraries under it (Ra, Khepri, Osiris, and the parts of Erlang/OTP they rely on).

**The port is at its beginning.** [`status/current-work.md`](status/current-work.md) says what works today and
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
tools/build.sh            # build/loup-rabbitmq
```

## Licence

Mozilla Public License 2.0, as RabbitMQ itself. See [`NOTICE.md`](NOTICE.md). Not affiliated with or endorsed by Broadcom;
RabbitMQ is a trademark of Broadcom Inc.
