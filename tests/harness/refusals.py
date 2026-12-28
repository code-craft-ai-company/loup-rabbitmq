# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""What the broker refuses leaves nothing in its memory: refusals.py all|<test>[,<test>] LOGDIR"""
import socket
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pika
from pika import frame, spec

from amqp10_client import Client, Refused as Refused10
from broker import Broker
from mqtt_client import Gone, Mqtt, Refused as RefusedMqtt
from ports import free_port
from stomp_client import Stomp

ROUNDS = 3
# What one refusal may leave, in bytes (new pages for other things are counted along).
MOST = 60
TESTS = {}


def test(rounds):
    def keep(f):
        TESTS[f.__name__] = (f, rounds)
        return f
    return keep


def connection(**kw): return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, **kw))


def refused_connection(**kw):
    try: connection(**kw)
    except pika.exceptions.AMQPError: return
    raise AssertionError("it was let in")


def at_once(n, act):
    """For what is only answered after a while."""
    with ThreadPoolExecutor(100) as pool: list(pool.map(act, range(n)))


def on_channels(n, code, act, **kw):
    """`act` on a channel, which it closes, of connection after connection: what refers to a connection would keep it, too."""
    for _ in range(n):
        c = connection(**kw)
        ch = c.channel()
        try:
            act(ch)
            c.process_data_events(time_limit=5)
            assert not ch.is_open, "nothing was refused"
        except pika.exceptions.ChannelClosed as e: assert e.reply_code == code, e
        c.close()


@test(600)
def unknown_vhost(n):
    for _ in range(n): refused_connection(virtual_host="nope")


@test(600)
def forbidden_vhost(n):
    for _ in range(n): refused_connection(credentials=pika.PlainCredentials("nobody", "nobody"))


@test(600)
def wrong_password(n):
    for _ in range(n): refused_connection(credentials=pika.PlainCredentials("guest", "no"))


@test(1500)
def unknown_queue(n): on_channels(n, 404, lambda ch: ch.queue_declare("nope", passive=True))


@test(1500)
def other_arguments(n): on_channels(n, 406, lambda ch: ch.queue_declare("q", durable=True, arguments={"x-max-length": 5}))


LITTLE = pika.PlainCredentials("little", "little")


@test(1500)
def forbidden_queue(n): on_channels(n, 403, lambda ch: ch.queue_declare("mine", durable=True), credentials=LITTLE)


@test(1500)
def forbidden_exchange(n):
    on_channels(n, 403, lambda ch: ch.basic_publish("amq.direct", "k", b"x"), credentials=LITTLE)


@test(1500)
def forbidden_topic(n):
    on_channels(n, 403, lambda ch: ch.basic_publish("amq.topic", "k", b"x"), credentials=LITTLE)


@test(1500)
def unknown_exchange_to_bind(n): on_channels(n, 404, lambda ch: ch.queue_bind("q", "nope", "k"))


def typed(*methods):
    """The bytes of a client that says all this without waiting for answers."""
    out = b"AMQP\x00\x00\x09\x01" + frame.Method(0, spec.Connection.StartOk({}, "PLAIN", b"\0guest\0guest", "en_US")).marshal()
    for m in spec.Connection.TuneOk(256, 131072, 0), spec.Connection.Open("/"): out += frame.Method(0, m).marshal()
    for m in (spec.Channel.Open(),) + methods: out += frame.Method(1, m).marshal()
    return out


# (Queues that come and go are written to the log of definitions, which grows until there is enough for a snapshot, so it takes many.)
@test(20000)
def unknown_exchange_to_bind_to_own(n):
    said = typed(spec.Queue.Declare(queue="", exclusive=True), spec.Queue.Bind(queue="", exchange="nope", routing_key="k"))
    closing = struct.pack(">HHH", spec.Channel.Close.INDEX >> 16, spec.Channel.Close.INDEX & 0xffff, 404)
    for _ in range(n):
        with socket.create_connection(("127.0.0.1", B.port), timeout=10) as s:
            s.sendall(said)
            heard = b""
            while closing not in heard:
                more = s.recv(65536)
                assert more, heard
                heard += more


@test(1500)
def unknown_queue_to_consume(n): on_channels(n, 404, lambda ch: ch.basic_consume("nope", lambda *a: None))


@test(1500)
def unknown_exchange_to_publish(n): on_channels(n, 404, lambda ch: ch.basic_publish("nope", "key", b"body"))


@test(1500)
def unknown_delivery_tag(n): on_channels(n, 406, lambda ch: ch.basic_ack(77))


@test(3000)
def links(n):
    def some(_):
        c = Client(B.port)
        s = c.session()
        for i in range(30):
            try: (s.sender if i % 2 else s.receiver)("/queues/absent")
            except Refused10: continue
            raise AssertionError("it was not refused")
        s.end()
        c.close()
    at_once(n // 30, some)


@test(600)
def unknown_vhost_1_0(n):
    def one(_):
        try: Client(B.port, vhost="nope")
        except Exception: return
        raise AssertionError("it was let in")
    at_once(n, one)


def stomp_errors(n, command, headers):
    for _ in range(n):
        c = Stomp(B.stomp_port)
        c.send(command, headers)
        c.expect("ERROR")
        c.close()


@test(600)
def stomp_subscriptions(n): stomp_errors(n, "SUBSCRIBE", {"destination": "/amq/queue/nope", "id": "1"})


# (A queue is made for it, and goes again. What is written down of that is kept until there is enough for a snapshot,
# so it takes many.)
@test(20000)
def stomp_subscriptions_to_exchanges(n): stomp_errors(n, "SUBSCRIBE", {"destination": "/exchange/nope/k", "id": "1"})


@test(600)
def stomp_messages(n): stomp_errors(n, "SEND", {"destination": "/exchange/nope/k"})


@test(600)
def stomp_acknowledgements(n): stomp_errors(n, "ACK", {"id": "nope"})


@test(600)
def mqtt_passwords(n):
    def one(i):
        try: Mqtt(B.mqtt_port, "c%d" % i, password="no")
        except (RefusedMqtt, Gone): return
        raise AssertionError("it was let in")
    at_once(n, one)


def main():
    global B
    names = list(TESTS) if sys.argv[1] == "all" else sys.argv[1].split(",")
    failed = 0
    for name in names:
        act, n = TESTS[name]
        stomp, mqtt = free_port(), free_port()
        ports = "stomp.listeners.tcp.1 = 127.0.0.1:%d\nmqtt.listeners.tcp.1 = 127.0.0.1:%d\n" % (stomp, mqtt)
        with Broker("%s/refusals-%s.log" % (sys.argv[2], name), plugins=["rabbitmq_stomp", "rabbitmq_mqtt"], config=ports) as B:
            B.stomp_port, B.mqtt_port = stomp, mqtt
            B.tool("add_user", "nobody", "nobody")
            B.tool("add_user", "little", "little")
            B.tool("set_permissions", "little", "^$", "^amq.topic$", "^$")
            B.tool("set_topic_permissions", "little", "amq.topic", "^other$", "^$")
            c = connection()
            c.channel().queue_declare("q", durable=True)
            c.close()
            act(n)
            left = []
            for _ in range(ROUNDS):
                time.sleep(3)
                was = B.rss_kb()
                act(n)
                time.sleep(3)
                left.append((B.rss_kb() - was) * 1024 // n)
            isFine = sorted(left)[ROUNDS // 2] <= MOST
            failed += not isFine
            print("%s %s: bytes for each %s" % ("ok  " if isFine else "FAIL", name, left), flush=True)
    print("%d failed" % failed)
    return failed > 0


if __name__ == "__main__": sys.exit(main())
