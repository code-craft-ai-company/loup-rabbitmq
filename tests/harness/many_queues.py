#!/usr/bin/env python3
"""Many queues and bindings, and how long it takes until they are gone. Needs `pip install pika`; run tools/build.sh first.

Usage: python3 tests/harness/many_queues.py [log file] [test]...
"""
import sys, threading, time, traceback
import pika
from broker import Broker

B = None
TESTS = []


def test(f):
    TESTS.append(f)
    return f


def connect():
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, heartbeat=0))
    return c, c.channel()


def answered(ch):
    at = time.time()
    ch.queue_declare("still-there", passive=True)
    return time.time() - at


def got(ch, name):
    m, _, body = ch.basic_get(name, True)
    return body if m else None


def owner_goes(exchange, key, n=8000):
    """A connection ends that has many exclusive queues: nobody else waits long, and the exchange routes as before."""
    c, ch = connect()
    o, och = connect()
    for name in "still-there", "same", "other":
        och.queue_declare(name, exclusive=True)
    och.queue_bind("same", exchange, key(5))
    for i in range(n):
        ch.queue_declare("q%d" % i, exclusive=True)
        ch.queue_bind("q%d" % i, exchange, key(i))
    och.queue_bind("other", exchange, key(n - 1))
    # (the answer to the client's goodbye comes when they are gone)
    ends = threading.Thread(target=c.close)
    at, longest = time.time(), 0
    ends.start()
    while set(B.tool("list_queues", "-q", "name")[1].split()) != {"name", "still-there", "same", "other"}:
        longest = max(longest, answered(och))
        assert time.time() - at < 30
    longest = max(longest, answered(och))
    ends.join()
    took = time.time() - at
    print("     another one waited %.2f s, all gone after %.2f s" % (longest, took))
    assert longest < 1 and took < 2, (longest, took)
    for i, want in (5, ["same"]), (n - 1, ["other"]), (6, []):
        if key(5) == key(6): want = ["same", "other"]
        och.basic_publish(exchange, key(i), b"m%d" % i)
        for q in "same", "other":
            assert got(och, q) == (b"m%d" % i if q in want else None), (i, q)
    o.close()


@test
def owner_goes_topic(): owner_goes("amq.topic", lambda i: "a.%d.b" % i)
@test
def owner_goes_topic_one_key(): owner_goes("amq.topic", lambda i: "a.b")
@test
def owner_goes_direct(): owner_goes("amq.direct", lambda i: "k%d" % i)
@test
def owner_goes_direct_one_key(): owner_goes("amq.direct", lambda i: "k")


@test
def bindings_of_one_queue():
    """One queue with many bindings: they come, some go, the others still work, and with the queue all go."""
    c, ch = connect()
    ch.queue_declare("still-there", exclusive=True)
    ch.queue_declare("one", exclusive=True)
    for i in range(6000): ch.queue_bind("one", "amq.topic", "k.%d" % i)
    at = time.time()
    for i in range(6000):
        if i % 3: ch.queue_unbind("one", "amq.topic", "k.%d" % i)
    took = time.time() - at
    print("     %.2f ms to take one of them away" % (took * 1000 / 4000))
    for i in range(0, 60): ch.basic_publish("amq.topic", "k.%d" % i, b"%d" % i)
    for i in range(0, 60, 3): assert got(ch, "one") == b"%d" % i, i
    assert got(ch, "one") is None
    ch.queue_bind("one", "amq.topic", "k.1")
    ch.basic_publish("amq.topic", "k.1", b"again")
    assert got(ch, "one") == b"again"
    at = time.time()
    ch.queue_delete("one")
    assert time.time() - at < 5
    assert B.tool("list_bindings", "-q", "source_name", "destination_name")[1].split() == ["source_name", "destination_name",
        "still-there"], "bindings left"
    c.close()


@test
def comes_and_goes():
    """The same again and again leaves nothing behind."""
    kb = []
    for r in range(6):
        c, ch = connect()
        for i in range(1500):
            ch.queue_declare("q%d" % i, exclusive=True)
            ch.queue_bind("q%d" % i, "amq.topic", "a.%d" % i)
            ch.queue_bind("q%d" % i, "amq.direct", "same")
        c.close()
        o, och = connect()
        och.queue_declare("still-there", exclusive=True)
        answered(och)
        o.close()
        time.sleep(1)
        kb.append(B.own_kb())
    print("     KB after each round: %s" % kb)
    assert kb[-1] - kb[2] < 3000, kb


if __name__ == "__main__":
    args = sys.argv[1:]
    log = args.pop(0) if args and "/" in args[0] else "/tmp/loup-rabbitmq-many-queues.log"
    bad = 0
    for t in TESTS:
        if args and t.__name__ not in args and args != ["all"]: continue
        at = time.time()
        try:
            with Broker(log) as B: t()
            print("ok    %s (%.1fs)" % (t.__name__, time.time() - at), flush=True)
        except Exception:
            bad += 1
            print("FAIL  %s" % t.__name__, flush=True)
            traceback.print_exc(limit=4)
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)
