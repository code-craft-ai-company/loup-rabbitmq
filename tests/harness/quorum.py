#!/usr/bin/env python3
"""Quorum queues on one node, as pika sees them. Needs `pip install pika`; run tools/build.sh first."""
import sys, time, traceback
import pika
from pika.exceptions import NackError, ChannelClosedByBroker
from broker import Broker

B = None
TESTS = []
Q = {"x-queue-type": "quorum"}


def test(f):
    TESTS.append(f)
    return f


def connect(**kw):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, **kw))


def declare(ch, name, **args):
    a = dict(Q)
    a.update({"x-" + k.replace("_", "-"): v for k, v in args.items()})
    return ch.queue_declare(name, durable=True, arguments=a).method


def count(ch, name):
    return ch.queue_declare(name, passive=True).method.message_count


def put(ch, q, body, **props):
    ch.basic_publish("", q, body if isinstance(body, bytes) else str(body).encode(), pika.BasicProperties(**props))


def bodies(ch, q):
    out = []
    while True:
        m, p, b = ch.basic_get(q, auto_ack=True)
        if m is None:
            return out
        out.append(b.decode())


def refused(code, text, f):
    try:
        f()
    except (ChannelClosedByBroker, pika.exceptions.ConnectionClosedByBroker) as e:
        assert e.reply_code == code and text in e.reply_text, (e.reply_code, e.reply_text)
        return
    raise AssertionError("not refused: " + text)


def until(f, want, seconds=5):
    end = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        if time.time() > end:
            raise AssertionError("%r is not %r" % (got, want))
        time.sleep(0.02)


@test
def declare_and_get():
    c = connect(); ch = c.channel()
    assert declare(ch, "a").message_count == 0
    ch.confirm_delivery()
    for i in range(5):
        put(ch, "a", i)
    m = declare(ch, "a")
    assert (m.message_count, m.consumer_count) == (5, 0), m
    assert bodies(ch, "a") == ["0", "1", "2", "3", "4"]
    m, p, b = ch.basic_get("a")
    assert m is None
    put(ch, "a", "x", content_type="text/plain", headers={"k": 1}, priority=3)
    m, p, b = ch.basic_get("a")
    assert (m.redelivered, m.message_count, p.content_type, p.headers, p.priority, b) == (False, 0, "text/plain", {"k": 1}, 3, b"x")
    ch.basic_nack(m.delivery_tag, requeue=True)
    m, p, b = ch.basic_get("a")
    assert m.redelivered and p.headers["x-acquired-count"] == 1 and "x-delivery-count" not in p.headers, p.headers
    ch.basic_ack(m.delivery_tag)
    until(lambda: count(ch, "a"), 0)
    # to give a message back is not a failure, but to go away with it is
    put(ch, "a", "y")
    other = c.channel(); other.basic_get("a"); other.close()
    until(lambda: count(ch, "a"), 1)
    m, p, b = ch.basic_get("a", auto_ack=True)
    assert p.headers == {"x-acquired-count": 1, "x-delivery-count": 1}, p.headers
    c.close()


@test
def refusals():
    c = connect()
    def tried(code, text, f):
        ch = c.channel()
        refused(code, text, lambda: f(ch))
    refused(541, "transient_nonexcl_queues", lambda: connect().channel().queue_declare("r", arguments=Q))
    tried(406, "invalid property 'exclusive-owner'", lambda ch: ch.queue_declare("r", durable=True, exclusive=True, arguments=Q))
    tried(406, "invalid property 'auto-delete'", lambda ch: ch.queue_declare("r", durable=True, auto_delete=True, arguments=Q))
    tried(406, "Cannot declare a server-named queue for type rabbit_quorum_queue", lambda ch: ch.queue_declare("", durable=True, arguments=Q))
    tried(406, "invalid arg 'x-max-priority' for queue 'r' in vhost '/' of queue type rabbit_quorum_queue", lambda ch: declare(ch, "r", max_priority=5))
    tried(406, "invalid_dlx_strategy", lambda ch: declare(ch, "r", dead_letter_strategy="never"))
    tried(406, "invalid arg 'x-quorum-initial-group-size'", lambda ch: declare(ch, "r", quorum_initial_group_size=0))
    declare(c.channel(), "r")
    tried(406, "inequivalent arg 'x-queue-type'", lambda ch: ch.queue_declare("r", durable=True))
    tried(406, "inequivalent arg 'x-max-length'", lambda ch: declare(ch, "r", max_length=5))
    refused(540, "if-unused flag set are not supported by quorum queues", lambda: connect().channel().queue_delete("r", if_unused=True))
    refused(540, "if-empty flag set are not supported by quorum queues", lambda: connect().channel().queue_delete("r", if_empty=True))
    declare(c.channel(), "sac", single_active_consumer=True)
    tried(405, "basic.get operations are not supported by quorum queues with single active consumer", lambda ch: ch.basic_get("sac"))
    tried(406, "invalid arg 'x-stream-offset'", lambda ch: ch.basic_consume("r", lambda *a: 0, arguments={"x-stream-offset": 1}))
    c.close()


@test
def consume_ack_and_prefetch():
    c = connect(); ch = c.channel()
    declare(ch, "c")
    ch.confirm_delivery()
    for i in range(10):
        put(ch, "c", i)
    ch2 = c.channel()
    ch2.basic_qos(prefetch_count=3)
    got = []
    ch2.basic_consume("c", lambda ch, m, p, b: got.append((m.delivery_tag, b)))
    until(lambda: (c.process_data_events(0.05), len(got))[1], 3)
    c.process_data_events(0.2)
    assert len(got) == 3
    assert declare(ch, "c").consumer_count == 1
    ch2.basic_ack(2, multiple=True)
    until(lambda: (c.process_data_events(0.05), len(got))[1], 5)
    # what the channel had comes back in order
    ch2.close()
    until(lambda: count(ch, "c"), 8)
    m, p, b = ch.basic_get("c")
    assert m.redelivered and b == b"2", (m, b)
    ch.basic_ack(m.delivery_tag)
    assert bodies(ch, "c") == [str(i) for i in range(3, 10)]
    c.close()


@test
def auto_ack_and_many():
    c = connect(); ch = c.channel()
    declare(ch, "m")
    n = 5000
    got = []
    ch.basic_consume("m", lambda ch, m, p, b: got.append(int(b)), auto_ack=True)
    p = connect(); pch = p.channel()
    for i in range(n):
        put(pch, "m", i)
    until(lambda: (c.process_data_events(0.05), len(got))[1], n, 20)
    assert got == list(range(n))
    until(lambda: count(ch, "m"), 0)
    # and with acknowledgements
    ch.close(); ch = c.channel(); ch.basic_qos(prefetch_count=100); got.clear()
    def on(ch, m, p, b):
        got.append(int(b)); ch.basic_ack(m.delivery_tag)
    ch.basic_consume("m", on)
    for i in range(n):
        put(pch, "m", i)
    until(lambda: (c.process_data_events(0.05), len(got))[1], n, 20)
    assert got == list(range(n))
    until(lambda: declare(pch, "m").message_count, 0)
    p.close(); c.close()


@test
def fanout_to_both_kinds():
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    ch.exchange_declare("fan", "fanout")
    declare(ch, "f1"); declare(ch, "f2")
    ch.queue_declare("f3", durable=True)
    for q in ("f1", "f2", "f3"):
        ch.queue_bind(q, "fan")
    for i in range(20):
        ch.basic_publish("fan", "", str(i), pika.BasicProperties(delivery_mode=2))
    for q in ("f1", "f2", "f3"):
        assert bodies(ch, q) == [str(i) for i in range(20)], q
    c.close()


@test
def purge_and_delete():
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    declare(ch, "p")
    for i in range(7):
        put(ch, "p", i)
    assert ch.queue_purge("p").method.message_count == 7
    assert count(ch, "p") == 0
    put(ch, "p", "z")
    gone = []
    ch.add_on_cancel_callback(lambda m: gone.append(m))
    ch.basic_qos(prefetch_count=1)
    ch.basic_consume("p", lambda *a: 0)
    other = c.channel()
    n = other.queue_delete("p").method.message_count
    assert n in (0, 1), n
    until(lambda: (c.process_data_events(0.05), len(gone))[1], 1)
    refused(404, "no queue 'p' in vhost '/'", lambda: other.queue_declare("p", passive=True))
    # the name can be had again
    declare(ch, "p")
    assert count(ch, "p") == 0
    c.close()


@test
def limits():
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    declare(ch, "l1", max_length=3)
    for i in range(6):
        put(ch, "l1", i)
    assert bodies(ch, "l1") == ["3", "4", "5"]
    declare(ch, "l2", max_length=2, overflow="reject-publish")
    nacks = 0
    for i in range(6):
        try:
            put(ch, "l2", i)
        except NackError:
            nacks += 1
    assert nacks >= 2, nacks
    left = bodies(ch, "l2")
    assert left == [str(i) for i in range(len(left))] and len(left) == 6 - nacks, (left, nacks)
    def takes():
        try:
            put(ch, "l2", "again")
            return True
        except NackError:
            return False
    until(takes, True)
    c.close()


@test
def time_to_live_and_dead_letters():
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    ch.exchange_declare("dlx", "fanout")
    ch.queue_declare("dead", durable=True); ch.queue_bind("dead", "dlx")
    declare(ch, "t", message_ttl=100, dead_letter_exchange="dlx")
    put(ch, "t", "old")
    until(lambda: count(ch, "dead"), 1)
    m, p, b = ch.basic_get("dead", auto_ack=True)
    d = p.headers["x-death"][0]
    assert (b, d["reason"], d["queue"], d["count"]) == (b"old", "expired", "t", 1), d
    put(ch, "t", "sooner", expiration="1")
    until(lambda: count(ch, "dead"), 1)
    assert bodies(ch, "dead") == ["sooner"]
    # rejected, and delivered too often
    declare(ch, "d", dead_letter_exchange="dlx", delivery_limit=2)
    put(ch, "d", "no"); put(ch, "d", "poison")
    m, p, b = ch.basic_get("d"); ch.basic_reject(m.delivery_tag, requeue=False)
    until(lambda: count(ch, "dead"), 1)
    m, p, b = ch.basic_get("dead", auto_ack=True)
    assert p.headers["x-death"][0]["reason"] == "rejected"
    for i in range(3):
        until(lambda: count(ch, "d"), 1)
        k = c.channel(); m, p, b = k.basic_get("d"); assert b == b"poison", b
        k.close()
    until(lambda: count(ch, "dead"), 1)
    m, p, b = ch.basic_get("dead", auto_ack=True)
    assert p.headers["x-death"][0]["reason"] == "delivery_limit", p.headers
    c.close()


@test
def dead_letters_at_least_once():
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    args = dict(dead_letter_exchange="", dead_letter_strategy="at-least-once", overflow="reject-publish")
    declare(ch, "to-quorum"); ch.queue_declare("to-classic", durable=True)
    declare(ch, "s1", dead_letter_routing_key="to-quorum", **args)
    declare(ch, "s2", dead_letter_routing_key="to-classic", **args)
    declare(ch, "s3", dead_letter_routing_key="nobody", **args)
    for s in ("s1", "s2", "s3"):
        for i in range(50):
            put(ch, s, i)
        while True:
            m, p, b = ch.basic_get(s)
            if m is None:
                break
            ch.basic_reject(m.delivery_tag, requeue=False)
    for q in ("to-quorum", "to-classic"):
        until(lambda: count(ch, q), 50)
        assert bodies(ch, q) == [str(i) for i in range(50)]
    time.sleep(0.2)
    c.close()


@test
def single_active_consumer_and_priority():
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    declare(ch, "s", single_active_consumer=True)
    got = []
    ch1, ch2 = c.channel(), c.channel()
    def on(who):
        def f(ch, m, p, b):
            got.append((who, b.decode())); ch.basic_ack(m.delivery_tag)
        return f
    ch1.basic_consume("s", on(1), consumer_tag="one")
    ch2.basic_consume("s", on(2), consumer_tag="two")
    for i in range(3):
        put(ch, "s", i)
    until(lambda: (c.process_data_events(0.05), len(got))[1], 3)
    assert got == [(1, "0"), (1, "1"), (1, "2")]
    ch1.basic_cancel("one")
    put(ch, "s", 3)
    until(lambda: (c.process_data_events(0.05), len(got))[1], 4)
    assert got[-1] == (2, "3")
    # messages of a higher priority come first, though not all of them
    declare(ch, "prio")
    for i in range(3):
        put(ch, "prio", "low%d" % i)
    put(ch, "prio", "high", priority=9)
    assert bodies(ch, "prio")[0] == "high"
    c.close()


@test
def transactions():
    c = connect(); ch = c.channel()
    declare(ch, "x")
    ch.tx_select()
    for i in range(3):
        put(ch, "x", i)
    other = c.channel()
    assert count(other, "x") == 0
    ch.tx_commit()
    assert count(other, "x") == 3
    m, p, b = ch.basic_get("x"); ch.basic_ack(m.delivery_tag); ch.tx_rollback()
    ch.basic_ack(m.delivery_tag); ch.tx_commit()
    until(lambda: count(other, "x"), 2)
    ch.close()
    assert bodies(other, "x") == ["1", "2"]
    c.close()


@test
def consumer_timeout():
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    declare(ch, "slow", consumer_timeout=300)
    put(ch, "slow", "x")
    got, gone = [], []
    k = c.channel()
    k.add_on_cancel_callback(lambda m: gone.append(1))
    k.basic_consume("slow", lambda ch, m, p, b: got.append(b))
    until(lambda: (c.process_data_events(0.05), len(gone))[1], 1)
    assert got == [b"x"]
    until(lambda: count(ch, "slow"), 1)
    c.close()


@test
def expires():
    c = connect(); ch = c.channel()
    declare(ch, "e", expires=300)
    def there():
        try:
            c.channel().queue_declare("e", passive=True); return True
        except ChannelClosedByBroker:
            return False
    time.sleep(1)
    assert not there()
    c.close()


@test
def restart():
    """What was confirmed is there after the broker is killed, and what was acknowledged is not."""
    global B
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    declare(ch, "k")
    for i in range(300):
        put(ch, "k", i)
    for i in range(100):
        m, p, b = ch.basic_get("k"); ch.basic_ack(m.delivery_tag)
    m, p, b = ch.basic_get("k")   # and one that is out
    until(lambda: count(ch, "k"), 199)
    B.restart()
    c = connect(); ch = c.channel(); ch.confirm_delivery()
    until(lambda: count(ch, "k"), 200)
    m, p, b = ch.basic_get("k")
    assert m.redelivered and b == b"100", (m, b)
    ch.basic_ack(m.delivery_tag)
    assert bodies(ch, "k") == [str(i) for i in range(101, 300)]
    put(ch, "k", "new")
    B.process.terminate(); B.process.wait(10); B.start()
    c = connect(); ch = c.channel()
    until(lambda: bodies(ch, "k"), ["new"])
    ch.queue_delete("k")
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
        print("%d failed; broker memory %d KB" % (failed, B.rss_kb() if B.alive() else -1))
    finally:
        B.stop()
    sys.exit(1 if failed else 0)
