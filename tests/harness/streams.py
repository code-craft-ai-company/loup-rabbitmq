#!/usr/bin/env python3
"""Streams on one node, as pika sees them. Needs `pip install pika`; run tools/build.sh first."""
import datetime, os, sys, time, traceback
import pika
from pika.exceptions import ChannelClosedByBroker
from broker import Broker

B = None
TESTS = []


def test(f):
    TESTS.append(f)
    return f


def connect(**kw):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, **kw))


def declare(ch, name, **args):
    a = {"x-queue-type": "stream"}
    a.update({"x-" + k.replace("_", "-"): v for k, v in args.items()})
    return ch.queue_declare(name, durable=True, arguments=a).method


def count(ch, name):
    return ch.queue_declare(name, passive=True).method.message_count


def put(ch, q, body, **props):
    ch.basic_publish("", q, body if isinstance(body, bytes) else str(body).encode(), pika.BasicProperties(**props))


def read(c, q, n, offset="first", prefetch=100, ack=True, wait=5, extra=None):
    """n messages, or as many as come."""
    ch = c.channel()
    ch.basic_qos(prefetch_count=prefetch)
    args = {} if offset is None else {"x-stream-offset": offset}
    args.update(extra or {})
    out = []
    for m, p, b in ch.consume(q, arguments=args, inactivity_timeout=wait):
        if m is None:
            break
        out.append((p.headers["x-stream-offset"], b.decode()))
        assert not m.redelivered
        if ack:
            ch.basic_ack(m.delivery_tag)
        if len(out) >= n:
            break
    ch.close()
    return out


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
            raise AssertionError("%r, not %r" % (got, want))
        time.sleep(0.05)


def texts(got):
    return [b for _, b in got]


@test
def publish_and_read():
    c = connect()
    ch = c.channel()
    assert declare(ch, "s1").message_count == 0
    ch.confirm_delivery()
    for i in range(50):
        put(ch, "s1", i)
    assert count(ch, "s1") == 50
    want = [(i, str(i)) for i in range(50)]
    assert read(c, "s1", 50) == want
    # it is all still there, for whoever reads next
    assert read(c, "s1", 50) == want
    assert read(c, "s1", 20, offset=30) == want[30:]
    assert count(ch, "s1") == 50
    c.close()


@test
def offsets():
    c = connect()
    ch = c.channel()
    declare(ch, "s2")
    ch.confirm_delivery()
    put(ch, "s2", "a")
    time.sleep(1.1)
    middle = int(time.time())
    time.sleep(1.1)
    put(ch, "s2", "b")
    put(ch, "s2", "c")
    assert texts(read(c, "s2", 9, offset="last", wait=0.5)) == ["c"]
    assert read(c, "s2", 9, offset="next", wait=0.5) == []
    assert read(c, "s2", 9, offset=None, wait=0.5) == []
    assert texts(read(c, "s2", 9, offset=datetime.datetime.fromtimestamp(middle), wait=0.5)) == ["b", "c"]
    assert texts(read(c, "s2", 9, offset="1h", wait=0.5)) == ["a", "b", "c"]
    # beyond the end: what comes when that is reached
    ch2 = c.channel()
    ch2.basic_qos(prefetch_count=10)
    got = []

    def on(chan, m, p, b):
        got.append(b.decode())

    ch2.basic_consume("s2", on, arguments={"x-stream-offset": "next"})
    c.process_data_events(0.1)
    put(ch, "s2", "d")
    until(lambda: (c.process_data_events(0.05), got)[1], ["d"])
    c.close()


@test
def prefetch_is_the_credit():
    c = connect()
    ch = c.channel()
    declare(ch, "s3")
    ch.confirm_delivery()
    for i in range(20):
        put(ch, "s3", i)
    got = []
    ch2 = c.channel()
    ch2.basic_qos(prefetch_count=5)
    ch2.basic_consume("s3", lambda _, m, p, b: got.append(m.delivery_tag), arguments={"x-stream-offset": "first"})
    until(lambda: (c.process_data_events(0.1), len(got))[1], 5)
    c.process_data_events(0.3)
    assert len(got) == 5
    ch2.basic_ack(3, multiple=True)
    until(lambda: (c.process_data_events(0.1), len(got))[1], 8)
    # refusing it is as good as taking it
    ch2.basic_nack(4, requeue=True)
    ch2.basic_reject(5, requeue=False)
    until(lambda: (c.process_data_events(0.1), len(got))[1], 10)
    c.process_data_events(0.3)
    assert len(got) == 10
    c.close()


@test
def properties_survive():
    c = connect()
    ch = c.channel()
    declare(ch, "s4")
    ch.exchange_declare("s4.topic", "topic")
    ch.queue_bind("s4", "s4.topic", "a.#")
    ch.confirm_delivery()
    props = pika.BasicProperties(content_type="text/plain", content_encoding="utf-8", headers={"h": "v", "n": 5, "yes": True},
                                 delivery_mode=2, priority=3, correlation_id="corr", reply_to="back", expiration="60000",
                                 message_id="m-1", timestamp=1700000000, type="kind", app_id="app")
    ch.basic_publish("s4.topic", "a.b", b"body", props)
    ch2 = c.channel()
    ch2.basic_qos(prefetch_count=1)
    m, p, b = next(ch2.consume("s4", arguments={"x-stream-offset": "first"}, inactivity_timeout=5))
    assert b == b"body"
    assert (p.content_type, p.content_encoding, p.correlation_id, p.reply_to, p.message_id, p.timestamp, p.app_id) == \
        ("text/plain", "utf-8", "corr", "back", "m-1", 1700000000, "app"), p
    assert p.delivery_mode == 2 and p.priority == 3 and p.expiration == "60000" and p.type == "kind", p
    assert p.headers["h"] == "v" and p.headers["n"] == 5 and p.headers["yes"] is True and p.headers["x-stream-offset"] == 0, p
    assert (m.exchange, m.routing_key) == ("s4.topic", "a.b"), m
    c.close()


@test
def filters():
    c = connect()
    ch = c.channel()
    declare(ch, "s5")
    ch.confirm_delivery()
    # (confirmed one by one, so that each is a chunk of its own)
    for i in range(30):
        h = {"x-stream-filter-value": ["fr", "de", "it"][i % 3]} if i < 27 else {}
        put(ch, "s5", i, headers=h)
    got = texts(read(c, "s5", 99, wait=0.5, extra={"x-stream-filter": "de"}))
    assert got == [str(i) for i in range(1, 27, 3)], got
    got = texts(read(c, "s5", 99, wait=0.5, extra={"x-stream-filter": ["de", "it"], "x-stream-match-unfiltered": True}))
    assert got == [str(i) for i in range(30) if i >= 27 or i % 3], got
    c.close()


@test
def what_is_refused():
    c = connect()

    def bad(code, text, f):
        own = connect()
        ch = own.channel()
        refused(code, text, lambda: f(ch))
        if own.is_open:
            own.close()

    bad(406, "invalid property 'auto-delete'",
        lambda ch: ch.queue_declare("x1", durable=True, auto_delete=True, arguments={"x-queue-type": "stream"}))
    bad(406, "invalid property 'exclusive-owner'",
        lambda ch: ch.queue_declare("x1", durable=True, exclusive=True, arguments={"x-queue-type": "stream"}))
    bad(406, "Exceeded max value for x-stream-max-segment-size-bytes", lambda ch: declare(ch, "x1", stream_max_segment_size_bytes=3000000001))
    bad(406, "Invalid value for x-stream-filter-size-bytes", lambda ch: declare(ch, "x1", stream_filter_size_bytes=15))
    bad(406, "invalid_max_age", lambda ch: declare(ch, "x1", max_age="1x"))
    bad(406, "invalid arg 'x-expires' for queue 'x1' in vhost '/' of queue type rabbit_stream_queue", lambda ch: declare(ch, "x1", expires=1000))
    ch = c.channel()
    declare(ch, "x2")
    bad(540, "basic.get not supported by stream queues queue 'x2' in vhost '/'", lambda ch: ch.basic_get("x2"))
    bad(540, "queue.purge not supported by stream queues queue 'x2' in vhost '/'", lambda ch: ch.queue_purge("x2"))
    bad(406, "consumer prefetch count is not set for stream queue 'x2' in vhost '/'", lambda ch: ch.basic_consume("x2", print))
    bad(540, "automatic acknowledgement not supported by stream queue 'x2' in vhost '/'",
        lambda ch: (ch.basic_qos(prefetch_count=1), ch.basic_consume("x2", print, auto_ack=True)))
    bad(406, "{invalid_stream_offset_arg,{longstr,<<\"soon\">>}}",
        lambda ch: (ch.basic_qos(prefetch_count=1), ch.basic_consume("x2", print, arguments={"x-stream-offset": "soon"})))
    bad(406, "inequivalent arg 'x-max-age'", lambda ch: declare(ch, "x2", max_age="1h"))
    c.close()


@test
def deleting_ends_consumers():
    c = connect()
    ch = c.channel()
    declare(ch, "s6")
    ch.confirm_delivery()
    put(ch, "s6", "a")
    gone = []
    ch2 = c.channel()
    ch2.basic_qos(prefetch_count=10)
    ch2.add_on_cancel_callback(lambda m: gone.append(1))
    ch2.basic_consume("s6", lambda *a: None, arguments={"x-stream-offset": "first"})
    c.process_data_events(0.2)
    ch.queue_delete("s6")
    until(lambda: (c.process_data_events(0.1), gone)[1], [1])
    declare(ch, "s6")
    assert count(ch, "s6") == 0
    assert read(c, "s6", 1, wait=0.3) == []
    c.close()


@test
def dead_letters_and_fanout_get_there():
    c = connect()
    ch = c.channel()
    declare(ch, "s7")
    ch.queue_declare("s7.dl", durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "s7"})
    ch.confirm_delivery()
    put(ch, "s7.dl", "dead")
    m, p, b = ch.basic_get("s7.dl")
    ch.basic_reject(m.delivery_tag, requeue=False)
    ch2 = c.channel()
    ch2.basic_qos(prefetch_count=1)
    m, p, b = next(ch2.consume("s7", arguments={"x-stream-offset": "first"}, inactivity_timeout=5))
    assert b == b"dead" and p.headers["x-death"][0]["queue"] == "s7.dl" and p.headers["x-death"][0]["reason"] == "rejected", p
    c.close()


@test
def retention_drops_old_segments():
    c = connect()
    ch = c.channel()
    declare(ch, "s8", stream_max_segment_size_bytes=100000, max_length_bytes=300000)
    ch.confirm_delivery()
    body = b"x" * 1000
    for i in range(1000):
        put(ch, "s8", body)
    n = count(ch, "s8")
    assert 200 <= n <= 450, n
    first = read(c, "s8", 1)[0][0]
    # (each segment begins with what is known about the publishers, which has an offset, too)
    assert 1000 - n <= first <= 1020 - n, (first, n)
    assert read(c, "s8", 1, offset=0)[0][0] == first
    c.close()


@test
def much_that_is_read_from_files():
    c = connect()
    ch = c.channel()
    declare(ch, "s9", stream_max_segment_size_bytes=1000000)
    body = "%06d" + "y" * 500
    for i in range(20000):
        put(ch, "s9", body % i)
    until(lambda: count(ch, "s9") >= 20000, True, 10)
    got = read(c, "s9", 20000, prefetch=1000)
    assert [int(b[:6]) for _, b in got] == list(range(20000))
    offsets = [o for o, _ in got]
    assert offsets == sorted(set(offsets)) and offsets[-1] < 20020, offsets[-1]
    c.close()


@test
def a_restart_keeps_everything():
    global B
    c = connect()
    ch = c.channel()
    declare(ch, "s10", stream_max_segment_size_bytes=50000)
    ch.confirm_delivery()
    for i in range(300):
        put(ch, "s10", "%d" % i + "z" * 500)
    c.close()
    for kills in (False, True):
        if kills:
            B.kill()
        else:
            B.process.terminate()
            B.process.wait(10)
        B.start()
        c = connect()
        got = read(c, "s10", 300)
        assert [int(b.rstrip("z")) for _, b in got] == list(range(300)), len(got)
        c.close()
    c = connect()
    ch = c.channel()
    ch.confirm_delivery()
    put(ch, "s10", "after")
    assert texts(read(c, "s10", 301))[-2:] == ["299" + "z" * 500, "after"]
    c.close()


@test
def an_initial_offset():
    c = connect()
    ch = c.channel()
    declare(ch, "s11", stream_initial_offset=1000)
    ch.confirm_delivery()
    put(ch, "s11", "a")
    assert read(c, "s11", 1) == [(1000, "a")]
    assert count(ch, "s11") == 1
    c.close()


if __name__ == "__main__":
    names = [a for a in sys.argv[1:] if not a.startswith("/")]
    logs = ([a for a in sys.argv[1:] if a.startswith("/")] or ["/tmp"])[0]
    failed = 0
    B = Broker(os.path.join(logs, "streams.log"))
    try:
        for t in TESTS:
            if names and names != ["all"] and t.__name__ not in names:
                continue
            at = time.time()
            try:
                t()
                print("ok      %s (%.1f s)" % (t.__name__, time.time() - at), flush=True)
            except Exception:
                failed += 1
                print("FAILED  " + t.__name__, flush=True)
                traceback.print_exc()
    finally:
        B.stop()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)
