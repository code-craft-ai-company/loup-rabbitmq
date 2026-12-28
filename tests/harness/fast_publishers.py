#!/usr/bin/env python3
"""Clients that write as fast as the socket takes it, so that there is always more to read: the broker keeps no more of it for that.
Needs `pip install pika`; run tools/build.sh first.

    fast_publishers.py all|<test> LOGDIR"""
import os, socket, struct, sys, time, traceback
import pika
from broker import Broker
from ports import free_port

SECONDS, MOST_MB = 6, 100
TESTS = []
B = MQTT = STOMP = None


def test(f):
    TESTS.append(f)
    return f


def pour(s, one):
    """The same again and again."""
    many = one * max(1, 1000000 // len(one))
    s.settimeout(30)
    s.sendall(many)
    before, end, n = B.rss_kb(), time.time() + SECONDS, 0
    while time.time() < end:
        s.sendall(many)
        n += len(many)
    more = (B.rss_kb() - before) // 1024
    print("     %d MB/s, %d MB more" % (n / 1e6 / SECONDS, more))
    assert n > 10000000 and more < MOST_MB, (n, more)


def frame(kind, payload): return struct.pack(">BHI", kind, 1, len(payload)) + payload + b"\xce"


def amqp(size, confirms=False):
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, heartbeat=0))
    h = c.channel()
    h.queue_declare("few", durable=True, arguments={"x-max-length": 10})
    s = socket.socket(fileno=os.dup(c._impl._transport._sock.fileno()))
    pour(s, frame(1, struct.pack(">HHHB", 60, 40, 0, 0) + b"\x03few\x00") + frame(2, struct.pack(">HHQH", 60, 0, size, 0))
         + frame(3, b"x" * size))
    s.close()


@test
def amqp_4000(): amqp(4000)


@test
def amqp_300(): amqp(300)


@test
def mqtt():
    s = socket.create_connection(("127.0.0.1", MQTT))
    s.sendall(b"\x10\x1c\x00\x04MQTT\x04\xc2\x00\x00\x00\x02p1\x00\x05guest\x00\x05guest")
    assert s.recv(4) == b"\x20\x02\x00\x00"
    body = b"\x00\x01a" + b"x" * 1000
    pour(s, b"\x30" + bytes([len(body) % 128 | 128, len(body) // 128]) + body)
    s.close()


@test
def stomp():
    s = socket.create_connection(("127.0.0.1", STOMP))
    s.sendall(b"CONNECT\naccept-version:1.2\nhost:/\nlogin:guest\npasscode:guest\n\n\x00")
    assert s.recv(1000).startswith(b"CONNECTED")
    pour(s, b"SEND\ndestination:/topic/a\ncontent-length:1000\n\n" + b"x" * 1000 + b"\x00")
    s.close()


def main():
    global B, MQTT, STOMP
    names, logs = sys.argv[1:-1], sys.argv[-1]
    os.makedirs(logs, exist_ok=True)
    MQTT, STOMP, failed = free_port(), free_port(), 0
    for f in TESTS:
        if names != ["all"] and f.__name__ not in names: continue
        with Broker(os.path.join(logs, "fast-%s.log" % f.__name__), plugins=["rabbitmq_mqtt", "rabbitmq_stomp"], config=
                "mqtt.listeners.tcp.1 = 127.0.0.1:%d\nstomp.listeners.tcp.1 = 127.0.0.1:%d\n" % (MQTT, STOMP)) as B:
            try:
                f()
                print("ok  ", f.__name__, flush=True)
            except Exception:
                failed += 1
                traceback.print_exc()
                print("FAIL", f.__name__, flush=True)
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
