#!/usr/bin/env python3
"""The stream protocol on one node, frame by frame. Run tools/build.sh first; needs `pip install pika`."""
import os, struct, sys, time, traceback
import pika
from broker import Broker
from stream_client import *

B = None
TESTS = []


def test(f):
    TESTS.append(f)
    return f


def client(**kw):
    return StreamClient(B.stream_port, **kw)


def amqp():
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port))


def ctl(*a):
    code, out, err = B.tool(*a)
    assert code == 0, (a, out, err)
    return out


def bodies(got):
    return [m for _, m in got]


def until(f, want, seconds=5):
    end = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        if time.time() > end:
            raise AssertionError("%r, not %r" % (got, want))
        time.sleep(0.05)


@test
def connecting():
    c = client(open=False)
    p = c.hello()
    assert p["product"] == "RabbitMQ" and p["version"] == "4.4.2" and p["cluster_name"], p
    assert set(c.handshake()) >= {"PLAIN", "AMQPLAIN"}
    assert c.login() == OK
    assert struct.unpack(">II", c.expect(TUNE).body) == (1048576, 60)
    c.tune(1048576, 0)
    code, r = c.ask(OPEN, text("/"))
    p = r.pairs()
    assert code == OK and p["advertised_host"] == "localhost" and p["advertised_port"] == str(B.stream_port), p
    code, v = c.versions(1)
    assert code == OK and len(v) == 20 and v[PUBLISH] == (1, 2) and v[SUBSCRIBE] == (1, 1), v
    c.close()


@test
def refused_connections():
    c = client(open=False)
    c.hello(), c.handshake()
    at = time.time()
    assert c.login("guest", "wrong") == AUTH_FAILURE and time.time() - at > 2.5 and c.closes()
    c = client(open=False)
    c.hello(), c.handshake()
    assert c.login(mechanism="NONE") == NO_MECHANISM and c.closes()
    c = client(open=False)
    c.hello(), c.handshake()
    assert c.login(data=b"nonsense") == SASL_ERROR and c.closes()
    c = client(open=False)
    c.hello(), c.handshake()
    assert c.login() == OK
    c.tune(0, 0)
    at = time.time()
    assert c.ask(OPEN, text("nowhere"))[0] == NO_VHOST and time.time() - at > 2.5 and c.closes()
    # too early
    c = client(open=False)
    c.send(CREATE, struct.pack(">I", 1) + text("x") + pairs({}))
    assert c.closes()
    c = client(open=False)
    c.hello()
    c.send(OPEN, struct.pack(">I", 1) + text("/"))
    assert c.closes()
    # too large before there is a virtual host
    c = client(open=False)
    c.s.sendall(struct.pack(">I", 8193) + b"\0" * 10)
    assert c.closes()
    c = client(open=False)
    c.s.sendall(b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03")
    assert c.closes()


@test
def frames_that_are_wrong():
    c = client()
    c.send(99, b"what")
    r = Reader(c.expect(CLOSE).body)
    assert r.take("IH") == (1, UNKNOWN_FRAME) and r.text() == "unknown frame"
    c.send(CLOSE | 0x8000, struct.pack(">IH", 1, OK))
    assert c.closes()
    c = client(frame_max=1000)
    c.s.sendall(struct.pack(">I", 1001) + b"\0" * 1001)
    r = Reader(c.expect(CLOSE).body)
    assert r.take("IH") == (1, TOO_LARGE) and r.text() == "frame too large"


@test
def publishing_and_reading():
    c = client()
    assert c.create("p1") == OK and c.create("p1") == EXISTS
    assert c.declare(1, "p1") == OK
    want = [b"m%d" % i for i in range(200)]
    for i in range(0, 200, 10):
        c.publish(1, want[i:i + 10], i)
    assert c.confirmed(200, 1) == list(range(200))
    assert c.subscribe(5, "p1") == OK
    assert c.messages(200) == list(enumerate(want))
    # more of it, as it comes
    c.publish(1, [b"late"], 200)
    assert c.messages(1) == [(200, b"late")]
    assert c.unsubscribe(5) == OK and c.unsubscribe(5) == NO_ID
    assert c.undeclare(1) == OK and c.undeclare(1) == NO_PUBLISHER
    code, s = c.stats("p1")
    assert code == OK and s["first_chunk_id"] == 0 and s["committed_offset"] == 200, s
    assert c.stats("nothing") == (NO_STREAM, {})
    assert c.delete("p1") == OK and c.delete("p1") == NO_STREAM
    c.close()


@test
def where_to_start():
    c = client()
    c.create("o1")
    c.declare(1, "o1")
    for i in range(20):
        c.publish(1, [b"%d" % i], i)
        c.confirmed(1)
    time.sleep(0.05)
    before = int(time.time() * 1000)
    time.sleep(0.05)
    for i in range(20, 30):
        c.publish(1, [b"%d" % i], i)
        c.confirmed(1)
    def first(offset):
        assert c.subscribe(1, "o1", offset, 100) == OK
        got = c.chunk(1)
        assert c.unsubscribe(1) == OK
        while c.chunk(0.05):
            pass
        return got and got[1]
    assert first(FIRST) == 0 and first(("offset", 12)) == 12 and first(LAST) == 29 and first(NEXT) is None
    got = first(("timestamp", before))
    assert got == 20, got
    assert c.resolve("o1", FIRST) == (OK, 0) and c.resolve("o1", LAST) == (OK, 29) and c.resolve("o1", NEXT) == (OK, 30)
    assert c.resolve("o1", ("timestamp", before)) == (OK, 20)
    assert c.resolve("no", FIRST)[0] == NO_STREAM
    c.delete("o1")
    c.close()


@test
def credit():
    c = client()
    c.create("c1")
    c.declare(1, "c1")
    for i in range(10):
        c.publish(1, [b"x"], i)
        c.confirmed(1)
    assert c.subscribe(1, "c1", FIRST, 4) == OK
    assert [c.chunk(1)[1] for _ in range(4)] == [0, 1, 2, 3] and c.chunk(0.3) is None
    # not before there is credit for more than half
    c.credit(1, 2)
    assert c.chunk(0.3) is None
    c.credit(1, 2)
    assert [c.chunk(1)[1] for _ in range(4)] == [4, 5, 6, 7] and c.chunk(0.3) is None
    c.credit(7, 1)
    assert c.credit_refused() == (NO_ID, 7)
    # deliveries of version 2 say what is committed
    assert c.versions()[0] == OK
    assert c.subscribe(2, "c1") == OK
    assert c.chunk()[3] == 9
    c.delete("c1")
    c.close()


@test
def names_and_deduplication():
    c = client()
    c.create("d1")
    assert c.declare(1, "d1", "one") == OK and c.sequence("one", "d1") == (OK, 0)
    assert c.declare(1, "d1", "two") == PRECONDITION and c.declare(2, "d1", "one") == PRECONDITION
    c.publish(1, [b"a", b"b", b"c"], 1)
    c.confirmed(3)
    assert c.sequence("one", "d1") == (OK, 3)
    c.publish(1, [b"b", b"c", b"d"], 2)
    assert c.confirmed(3) == [2, 3, 4]
    c.subscribe(1, "d1")
    assert bodies(c.messages(4)) == [b"a", b"b", b"c", b"d"] and c.chunk(0.2) is None
    assert c.declare(3, "d1", "x" * 256) == PRECONDITION and c.declare(3, "none", "x") == NO_STREAM
    assert c.sequence("one", "none")[0] == NO_STREAM
    c.publish(9, [b"1", b"2"], 5)
    assert c.errors() == (9, [(5, NO_PUBLISHER), (6, NO_PUBLISHER)])
    c.delete("d1")
    c.close()


@test
def batches():
    c = client()
    c.create("b1")
    c.declare(1, "b1")
    c.publish(1, [[b"a", b"b", b"c"], b"d", [b"e"]], 1)
    assert c.confirmed(3) == [1, 2, 3]
    c.subscribe(1, "b1")
    assert c.messages(5) == list(enumerate([b"a", b"b", b"c", b"d", b"e"]))
    # what is wrong takes the rest of its frame along
    c.publish(1, [b"f", (0, 0, 10, b""), b"g"], 4)
    assert c.errors() == (1, [(5, PRECONDITION), (6, PRECONDITION)]) and c.confirmed(1) == [4]
    for bad in [(1, 1, 67108865, b"x"), (0, 100, 10, b"x" * 10), (5, 1, 10, b"x"), (1, 1, 10, b"")]:
        c.publish(1, [bad], 7)
        assert c.errors() == (1, [(7, PRECONDITION)])
    assert bodies(c.messages(1)) == [b"f"] and c.chunk(0.2) is None
    c.delete("b1")
    c.close()


@test
def filters():
    c = client()
    c.create("f1", stream_filter_size_bytes=32)
    c.declare(1, "f1")
    n = 0
    for who in ["eu", "us", None]:
        c.publish_filtered(1, [(who, b"%s%d" % (str(who).encode(), i)) for i in range(5)], n)
        n += 5
        c.confirmed(5)
    def read(properties):
        assert c.subscribe_with(1, "f1", FIRST, 100, properties) == OK
        out = []
        while True:
            x = c.chunk(0.3)
            if x is None:
                break
            out.append(x[2][0])
        c.unsubscribe(1)
        return out
    assert read({}) == [b"eu0", b"us0", b"None0"]
    assert read({"filter.0": "eu"}) == [b"eu0"]
    assert read({"filter.0": "us", "match-unfiltered": "true"}) == [b"us0", b"None0"]
    c.delete("f1")
    c.close()


@test
def offsets_kept():
    c = client()
    c.create("t1")
    assert c.stored("me", "t1") == (NO_OFFSET, 0)
    c.store("me", "t1", 42)
    until(lambda: c.stored("me", "t1"), (OK, 42))
    c.store("x" * 256, "t1", 1)
    assert c.stored("me", "none") == (NO_STREAM, 0) and c.stored("me", "t1") == (OK, 42)
    c.delete("t1")
    c.close()


@test
def arguments_of_streams():
    c = client()
    assert c.create("a1", max_age="1h", max_length_bytes=1000000, stream_max_segment_size_bytes=500000, initial_cluster_size=1,
                    queue_leader_locator="client-local") == OK
    q = {l.split("\t")[0]: l for l in ctl("list_queues", "name", "arguments", "durable").splitlines()}["a1"]
    for want in ["x-max-age => 1h", "x-max-length-bytes => 1000000", "x-queue-type => stream", "x-queue-leader-locator => client-local"]:
        assert want in q, q
    assert c.create("a1") == PRECONDITION
    for bad in [dict(max_age="soon"), dict(initial_cluster_size=0), dict(queue_leader_locator="anywhere"),
                dict(stream_filter_size_bytes=15), dict(stream_filter_size_bytes=256), dict(max_length_bytes="much"),
                dict(stream_initial_offset=-1)]:
        assert c.create("a2", **bad) == PRECONDITION, bad
    assert c.create("") == PRECONDITION and c.create("amq.x") == PRECONDITION
    assert c.create("a3", stream_initial_offset=100) == OK
    c.declare(1, "a3")
    c.publish(1, [b"x"], 1)
    c.confirmed(1)
    assert c.resolve("a3", FIRST) == (OK, 100)
    for x in ["a1", "a3"]:
        assert c.delete(x) == OK
    c.close()


@test
def metadata():
    c = client()
    c.create("m1")
    here = ("localhost", B.stream_port)
    ends, s = c.metadata("m1", "m2")
    assert list(ends.values()) == [here] and s == {"m1": (OK, here, []), "m2": (NO_STREAM, None, [])}, (ends, s)
    # who uses a stream hears that it goes
    d = client()
    d.declare(1, "m1"), d.subscribe(1, "m1")
    e = client()
    assert e.subscribe(1, "m1") == OK
    assert c.delete("m1") == OK
    assert d.gone() == (NOT_AVAILABLE, "m1") and e.gone() == (NOT_AVAILABLE, "m1")
    assert d.undeclare(1) == NO_PUBLISHER and d.unsubscribe(1) == NO_ID
    # or if it did that itself, but after the answer
    d.create("m1"), d.declare(1, "m1")
    assert d.delete("m1") == OK and d.gone() == (NOT_AVAILABLE, "m1")
    for x in (c, d, e):
        x.close()


@test
def super_streams():
    c = client()
    parts = ["inv-0", "inv-1", "inv-2"]
    assert c.create_super("inv", parts, ["0", "1", "2"], max_age="1h") == OK
    assert c.partitions("inv") == (OK, parts)
    assert c.route("1", "inv") == (OK, ["inv-1"]) and c.route("9", "inv") == (OK, []) and c.route("1", "no") == (NO_STREAM, [])
    assert c.partitions("no") == (NO_STREAM, [])
    out = ctl("list_exchanges", "name", "type", "arguments")
    assert "inv\tdirect\t#{x-super-stream => true}" in out, out
    assert c.create_super("inv", ["other-0"], ["0"]) == EXISTS and c.create_super("inv2", parts, ["0", "1", "2"]) == EXISTS
    assert c.create_super("s", ["a", "b"], ["0"]) == PRECONDITION and c.create_super("s", ["a", "a"], ["0", "1"]) == PRECONDITION
    assert c.create_super("s", ["amq.a"], ["0"]) == PRECONDITION and c.create_super("s", ["a"], ["0"], max_age="x") == PRECONDITION
    # it is made as a whole, or not
    assert "inv2" not in ctl("list_exchanges", "name")
    # an exchange that AMQP clients can publish to
    a = amqp()
    ch = a.channel()
    ch.confirm_delivery()
    ch.basic_publish("inv", "2", b"hello")
    c.subscribe(1, "inv-2")
    assert len(c.messages(1)) == 1
    assert c.delete_super("inv") == OK and c.gone() == (NOT_AVAILABLE, "inv-2") and c.delete_super("inv") == NO_STREAM
    assert c.metadata("inv-0")[1]["inv-0"][0] == NO_STREAM
    a.close()
    c.close()


@test
def single_active_consumer():
    c, d = client(), client()
    c.create("g1")
    c.declare(1, "g1")
    c.publish(1, [b"%d" % i for i in range(10)], 1)
    c.confirmed(10)
    how = {"single-active-consumer": "true", "name": "app"}
    assert c.subscribe_with(1, "g1", FIRST, 10, {"single-active-consumer": "true"}) == PRECONDITION
    assert c.subscribe_with(1, "g1", FIRST, 10, how) == OK
    n, id, active = c.update()
    assert (n, id, active) == (0, 1, True) and c.chunk(0.2) is None
    c.updated(n, ("offset", 5))
    assert c.messages(5)[-5:] == [(i, b"%d" % i) for i in range(5, 10)]
    assert d.subscribe_with(7, "g1", FIRST, 10, how) == OK
    d.credit(7, 1)
    assert d.credit_refused() == (PRECONDITION, 7)
    # the next one's turn
    assert c.unsubscribe(1) == OK
    n, id, active = d.update()
    assert (id, active) == (7, True)
    d.updated(n)
    assert len(d.messages(10)) == 10
    # and if a connection goes
    assert c.subscribe_with(2, "g1", FIRST, 10, how) == OK
    d.drop()
    n, id, active = c.update()
    assert (id, active) == (2, True)
    c.updated(n)
    assert len(c.messages(10)) == 10
    c.delete("g1")
    c.close()


@test
def groups_of_super_streams():
    cs = [client() for _ in range(3)]
    c = cs[0]
    parts = ["k-0", "k-1"]
    assert c.create_super("k", parts, ["0", "1"]) == OK
    how = {"single-active-consumer": "true", "name": "app", "super-stream": "k"}
    active = {}
    def hear(wait):
        for i, x in enumerate(cs):
            while True:
                try:
                    n, id, on = x.update(wait)
                except AssertionError:
                    break
                active[(i, id)] = on
                x.updated(n)
    for i, x in enumerate(cs):
        for j, p in enumerate(parts):
            assert x.subscribe_with(j, p, FIRST, 10, how) == OK
        hear(0.3)
    # one for each partition, and not the same connection
    on = [k for k, v in active.items() if v]
    assert sorted(j for _, j in on) == [0, 1] and len({i for i, _ in on}) == 2, active
    for x in cs[1:]:
        x.drop()
    del cs[1:]
    hear(1)
    assert active[(0, 0)] and active[(0, 1)], active
    assert c.delete_super("k") == OK
    c.close()


@test
def permissions():
    ctl("add_user", "sam", "pw")
    ctl("set_permissions", "sam", "^sam.*", "^sam.*", "^sam.*")
    try:
        g, c = client(), client(user="sam", password="pw")
        g.create("other"), g.create_super("osup", ["osup-0"], ["0"])
        assert c.create("other") == REFUSED and c.delete("other") == REFUSED
        assert c.declare(1, "other") == REFUSED and c.subscribe(1, "other") == REFUSED
        assert c.sequence("x", "other") == (REFUSED, 0) and c.stored("x", "other") == (REFUSED, 0)
        assert c.stats("other")[0] == REFUSED and c.resolve("other", FIRST)[0] == REFUSED
        assert c.metadata("other")[1]["other"][0] == REFUSED
        assert c.partitions("osup")[0] == REFUSED and c.route("0", "osup")[0] == REFUSED and c.delete_super("osup") == REFUSED
        assert c.create_super("sam", ["sam-0", "x"], ["0", "1"]) == REFUSED and c.create_super("sam", ["sam-0"], ["0"]) == OK
        assert c.create("sam1") == OK and c.declare(1, "sam1") == OK and c.subscribe(1, "sam1") == OK
        # credentials given anew, for the same user only
        assert c.login("sam", "pw") == OK and c.declare(2, "sam1") == OK
        assert c.login() == SAME_USER and c.closes()
        c = client(user="sam", password="pw")
        ctl("set_permissions", "sam", "^$", "^$", "^$")
        assert c.closes()
        c = client()
        assert c.login("guest", "wrong") == AUTH_FAILURE and c.closes()
        c = client()
        assert c.login(mechanism="AMQPLAIN") == SAME_MECHANISM and c.closes()
        g.delete("other"), g.delete("sam1"), g.delete_super("osup"), g.delete_super("sam")
        g.close()
    finally:
        ctl("delete_user", "sam")


@test
def limits():
    c = client()
    c.create("l1")
    for i in range(256):
        assert c.declare(i, "l1") == OK
    assert c.undeclare(255) == OK and c.declare(255, "l1") == OK
    for i in range(256):
        assert c.subscribe(i, "l1") == OK
    assert c.subscribe(0, "l1") == PRECONDITION and c.declare(0, "l1") == PRECONDITION
    c.delete("l1")
    c.close()
    ctl("set_vhost_limits", "-p", "/", '{"max-connections": 1}')
    try:
        c = client()
        d = client(open=False)
        d.hello(), d.handshake(), d.login(), d.tune(0, 0)
        assert d.ask(OPEN, text("/"))[0] == NO_VHOST and d.closes()
        c.close()
    finally:
        ctl("clear_vhost_limits", "-p", "/")


@test
def heartbeats():
    c = client(heartbeat=1)
    end = time.time() + 3.2
    beats = 0
    while time.time() < end:
        f = c.next(0.5)
        if f is not None:
            assert f.key == HEARTBEAT
            beats += 1
            c.send(HEARTBEAT)
    assert beats >= 3
    at = time.time()
    assert c.closes(8) and 1.5 < time.time() - at < 5


@test
def a_lot():
    """Two hundred thousand messages, and a reader that takes its time."""
    c = client()
    c.create("big")
    c.declare(1, "big")
    n, size = 200000, 100
    m = b"\0Ss\xa0\x20" + b"x" * size
    at = time.time()
    seen = 0
    for i in range(0, n, 100):
        c.publish(1, [m] * 100, i)
        while c.waiting or i - seen > 20000:
            f = c.next()
            assert f.key == PUBLISH_CONFIRM
            seen += Reader(f.body[1:]).take("I")
    c.confirmed(n - seen, 1, 30)
    t = time.time() - at
    d = client()
    d.subscribe(1, "big", FIRST, 50)
    at = time.time()
    got = 0
    while got < n:
        x = d.chunk(10)
        assert x[1] == got, (x[1], got)
        got += len(x[2])
        d.credit(1, 1)
    print("        %d/s in, %d/s out" % (n / t, n / (time.time() - at)))
    c.delete("big")
    c.close(), d.close()


@test
def with_amqp_091():
    c = client()
    c.create("x1")
    c.declare(1, "x1")
    c.publish(1, [b"\0Ss\xc0\x09\x03\x40\x40\xa1\x04subj\0Su\xa0\x05hello"], 1)
    c.confirmed(1)
    a = amqp()
    ch = a.channel()
    ch.confirm_delivery()
    ch.basic_publish("", "x1", b"world", pika.BasicProperties(message_id="m-1"))
    ch.basic_qos(prefetch_count=10)
    got = []
    for m, p, b in ch.consume("x1", arguments={"x-stream-offset": "first"}, inactivity_timeout=5):
        got.append(b)
        ch.basic_ack(m.delivery_tag)
        if len(got) == 2:
            break
    assert got == [b"hello", b"world"], got
    c.subscribe(1, "x1")
    raw = bodies(c.messages(2))
    assert raw[0].endswith(b"hello") and b"m-1" in raw[1] and raw[1].endswith(b"world")
    a.close()
    c.delete("x1")
    c.close()


@test
def plugin_off_and_on():
    c = client()
    c.create("z1")
    code, out, err = B.tool("disable", "rabbitmq_stream", script="rabbitmq-plugins")
    assert code == 0, (out, err)
    assert c.closes()
    until(lambda: "stream" in B.tool("listeners", script="rabbitmq-diagnostics")[1], False)
    code, out, err = B.tool("enable", "rabbitmq_stream", script="rabbitmq-plugins")
    assert code == 0, (out, err)
    until(lambda: "protocol: stream, purpose: stream" in B.tool("listeners", script="rabbitmq-diagnostics")[1], True)
    c = client()
    assert c.delete("z1") == OK
    c.close()


if __name__ == "__main__":
    names = [a for a in sys.argv[1:] if not a.startswith("/")]
    logs = ([a for a in sys.argv[1:] if a.startswith("/")] or ["/tmp"])[0]
    failed = 0
    B = Broker(os.path.join(logs, "stream_protocol.log"), plugins=["rabbitmq_stream"])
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
