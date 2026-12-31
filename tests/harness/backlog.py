#!/usr/bin/env python3
"""Queues with many messages: they are on disk, not in memory. Needs `pip install pika`; run tools/build.sh first.

Usage: python3 tests/harness/backlog.py [log file] [test]...
"""
import os, sys, time, traceback
import pika
from broker import Broker

B = None
TESTS = []
KINDS = ("classic", "quorum")


def test(f):
    TESTS.append(f)
    return f


def connect():
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, heartbeat=0))
    return c, c.channel()


def declare(ch, name, kind, **more):
    a = {"x-queue-type": kind}
    a.update({"x-" + k.replace("_", "-"): v for k, v in more.items()})
    ch.queue_declare(name, durable=True, arguments=a)


def count(ch, name):
    return ch.queue_declare(name, passive=True).method.message_count


def body(i, size):
    return i.to_bytes(4, "big") + bytes([i % 251]) * (size - 4)


def put(ch, q, numbers, size, mode=2, at_once=500):
    """Not so many at a time that the disk falls behind: what waits for it is in memory."""
    numbers = list(numbers)
    c2, ch2 = connect()
    ch2.queue_declare("marks", durable=True)
    ch2.confirm_delivery()
    there = count(ch, q)
    for start in range(0, len(numbers), at_once):
        some = numbers[start:start + at_once]
        for i in some:
            ch.basic_publish("", q, body(i, size), pika.BasicProperties(delivery_mode=mode, headers={"n": i}))
        there += len(some)
        until(lambda: count(ch, q), there)
        # once this one is safe so are those before it, as there is one log
        ch2.basic_publish("", "marks", b"", pika.BasicProperties(delivery_mode=2))
    ch2.queue_purge("marks")
    c2.close()


def take(ch, q, n, size, first=0, prefetch=300):
    """All n of them, in order."""
    ch.basic_qos(prefetch_count=prefetch)
    k = 0
    for m, p, b in ch.consume(q, inactivity_timeout=20):
        assert m is not None, "only %d of %d came" % (k, n)
        assert b == body(first + k, size) and p.headers["n"] == first + k, (k, b[:8], p.headers)
        k += 1
        if k % 100 == 0 or k == n:
            ch.basic_ack(m.delivery_tag, True)
        if k == n:
            break
    ch.cancel()


def until(f, want, seconds=20):
    end = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        assert time.time() < end, "%r, not %r" % (got, want)
        time.sleep(0.02)


def own_kb():
    """What is the broker's own memory, without the files that it looks at."""
    with open("/proc/%d/status" % B.process.pid) as f:
        return next(int(x.split()[1]) for x in f if x.startswith("RssAnon"))


def gone_files():
    """Deleted files of the log that the broker still holds on to."""
    with open("/proc/%d/maps" % B.process.pid) as f:
        return sum(1 for x in f if ".log (deleted)" in x)


def fits(kind, mode, size, n, most):
    c, ch = connect()
    q = "%s%d" % (kind, mode)
    declare(ch, q, kind)
    put(ch, q, range(2500), size, mode)
    time.sleep(0.5)
    before = own_kb()
    put(ch, q, range(2500, 2500 + n), size, mode)
    # (a busy machine needs a while until the last ones are on disk)
    end = time.time() + 15
    while True:
        time.sleep(0.5)
        each = (own_kb() - before) * 1024 // n
        if each < most or time.time() > end:
            break
    print("     %s, delivery mode %d: %d bytes of memory for a message of %d" % (kind, mode, each, size))
    if each >= most:
        ch.queue_delete(q)   # (else what comes next finds its messages on the disk)
    assert each < most, each
    take(ch, q, 2500 + n, size)
    ch.queue_delete(q)
    c.close()


@test
def messages_are_not_in_memory():
    # (bodies in memory would make it more than 10000; a quorum queue under load may need one more buffer of 8 MB for its log,
    # which is 1100 for each message here, however many come)
    for kind in KINDS:
        fits(kind, 2, 10000, 8000, 3500 if kind == "quorum" else 2000)


@test
def neither_are_those_that_need_not_last():
    fits("classic", 1, 10000, 8000, 2000)


@test
def they_are_all_there_after_a_crash():
    c, ch = connect()
    for kind in KINDS:
        declare(ch, "crash-" + kind, kind)
        put(ch, "crash-" + kind, range(4000), 3000)
    # of these nothing is to be left
    put(ch, "crash-classic", range(4000, 6500), 3000, mode=1)
    ch.confirm_delivery()
    ch.basic_publish("", "crash-classic", body(4000, 3000), pika.BasicProperties(delivery_mode=2, headers={"n": 4000}))
    B.kill()
    at = time.time()
    B.start()
    assert time.time() - at < 5, "starting took %.1f s" % (time.time() - at)
    c, ch = connect()
    assert count(ch, "crash-classic") == 4001, count(ch, "crash-classic")
    take(ch, "crash-classic", 4001, 3000)
    until(lambda: count(ch, "crash-quorum"), 4000)
    take(ch, "crash-quorum", 4000, 3000)
    for kind in KINDS:
        ch.queue_delete("crash-" + kind)
    c.close()


@test
def they_go_back_and_on_from_the_disk():
    c, ch = connect()
    ch.exchange_declare("dead", "fanout")
    for kind in KINDS:
        q, d = "back-" + kind, "dead-" + kind
        declare(ch, d, kind)
        ch.queue_bind(d, "dead")
        declare(ch, q, kind, dead_letter_exchange="dead")
        put(ch, q, range(300), 5000)
        # taken without an answer, and back
        c2, ch2 = connect()
        got = []
        while len(got) < 300:
            m, p, b = ch2.basic_get(q)
            assert b == body(len(got), 5000)
            got.append(m)
        c2.close()
        until(lambda: count(ch, q), 300)
        for i in range(300):
            m, p, b = ch.basic_get(q)
            assert m.redelivered and b == body(i, 5000), (i, m)
            ch.basic_nack(m.delivery_tag, requeue=False)
        until(lambda: count(ch, d), 300)
        for i in range(300):
            m, p, b = ch.basic_get(d, auto_ack=True)
            assert b == body(i, 5000) and p.headers["x-death"][0]["queue"] == q, (i, p.headers)
        ch.queue_unbind(d, "dead")
        ch.queue_delete(q)
        ch.queue_delete(d)
    c.close()


@test
def their_time_ends_on_the_disk():
    c, ch = connect()
    ch.exchange_declare("late", "fanout")
    declare(ch, "expired", "classic")
    ch.queue_bind("expired", "late")
    declare(ch, "short", "classic", message_ttl=3000, dead_letter_exchange="late")
    put(ch, "short", range(3000), 1000, mode=1)
    until(lambda: count(ch, "short"), 0)
    until(lambda: count(ch, "expired"), 3000)
    take(ch, "expired", 3000, 1000)
    ch.queue_delete("short")
    ch.queue_delete("expired")
    c.close()


@test
def one_message_in_many_queues():
    c, ch = connect()
    ch.exchange_declare("all", "fanout")
    names = ["many-%d" % i for i in range(6)]
    for q in names:
        declare(ch, q, "classic" if q < "many-4" else "quorum")
        ch.queue_bind(q, "all")
    ch.confirm_delivery()
    for i in range(500):
        ch.basic_publish("all", "", body(i, 20000), pika.BasicProperties(delivery_mode=2, headers={"n": i}))
    # when some have gone the others have it still
    for q in names[:2]:
        take(ch, q, 500, 20000)
    ch.queue_delete(names[2])
    B.restart()
    c, ch = connect()
    for q in names[:2]:
        assert count(ch, q) == 0
    for q in names[3:]:
        until(lambda: count(ch, q), 500)
        take(ch, q, 500, 20000)
    for q in names[:2] + names[3:]:
        ch.queue_delete(q)
    c.close()


@test
def filled_and_drained_again():
    c, ch = connect()
    for kind, mode in ("classic", 2), ("classic", 1), ("quorum", 2):
        q = "rounds-%s-%d" % (kind, mode)
        declare(ch, q, kind)
        kept = []
        for r in range(24):
            put(ch, q, range(4000), 8000, mode)
            take(ch, q, 4000, 8000)
            time.sleep(0.3)
            kept.append(own_kb())
            # (one object lost for each message would be 4600 KB in any four rounds; a peak on a busy machine comes only once)
            if len(kept) >= 8 and kept[-1] - kept[-5] < 3000:
                break
        print("     %s, delivery mode %d: KB after each round of 32 MB: %s" % (kind, mode, kept))
        assert kept[-1] - kept[-5] < 3000, kept
        until(lambda: B.data_bytes() < 160 << 20, True, 60)
        until(lambda: gone_files() < 4, True)
        ch.queue_delete(q)
    c.close()


if __name__ == "__main__":
    only = sys.argv[2:]
    failed = 0
    B = Broker(sys.argv[1] if len(sys.argv) > 1 else None)
    try:
        for t in TESTS:
            if only and t.__name__ not in only:
                continue
            at = time.time()
            try:
                t()
                print("ok   %s (%.1f s)" % (t.__name__, time.time() - at), flush=True)
            except Exception:
                failed += 1
                print("FAIL " + t.__name__, flush=True)
                traceback.print_exc(limit=-3)
                if not B.alive():
                    print("the broker died with", B.process.returncode)
                    break
        print("%d failed; broker memory %d KB" % (failed, own_kb() if B.alive() else -1))
    finally:
        B.stop()
    sys.exit(1 if failed else 0)
