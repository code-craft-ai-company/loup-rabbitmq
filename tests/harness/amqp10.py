#!/usr/bin/env python3
"""AMQP 1.0 on one node, frame by frame, after upstream's amqp_client_SUITE and amqp_address_SUITE. Run tools/build.sh first; needs
`pip install pika`."""
import base64, json, os, struct, sys, time, traceback, urllib.error, urllib.parse, urllib.request
import pika
from broker import Broker
from amqp10_client import *

B = None
TESTS = []
NONE = {}


def test(f):
    TESTS.append(f)
    return f


def client(**kw): return Client(B.port, **kw)


def amqp():
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port))
    return c, c.channel()


def ctl(*a):
    code, out, err = B.tool(*a)
    assert code == 0, (a, out, err)
    return out


def declare(name, kind=None, **args):
    c, ch = amqp()
    a = {k.replace("_", "-"): v for k, v in args.items()}
    if kind: a["x-queue-type"] = kind
    ch.queue_declare(name, durable=True, arguments=a)
    c.close()


def delete(*names):
    c, ch = amqp()
    for n in names: ch.queue_delete(n)
    c.close()


def ready(name):
    c, ch = amqp()
    n = ch.queue_declare(name, passive=True).method.message_count
    c.close()
    return n


def until(f, want, seconds=5):
    end = time.time() + seconds
    while True:
        got = f()
        if got == want: return
        if time.time() > end: raise AssertionError("%r, not %r" % (got, want))
        time.sleep(0.05)


def refused(f, condition, text=None):
    try:
        f()
    except Refused as e:
        assert e.condition == condition, e
        if text is not None: assert e.description == text, e
        return e
    raise AssertionError("not refused")


def each_kind(f):
    """For a classic and a quorum queue."""
    def both():
        for kind in ("classic", "quorum"):
            name = "q-%s" % kind
            declare(name, kind)
            c = client()
            try:
                f(c, c.session(), name, kind)
            finally:
                c.drop()
                delete(name)
    both.__name__ = f.__name__
    return test(both)


def fill(s, name, n, prefix="m", **kw):
    l = s.sender("/queues/" + name)
    for i in range(n): assert l.go(prefix + str(i), **kw).descriptor == ACCEPTED
    l.detach()


# ---- connections

@test
def connecting():
    c = client(open=False)
    c.sasl("PLAIN", b"\0guest\0guest")
    assert set(c.mechanisms) == {"PLAIN", "AMQPLAIN", "ANONYMOUS"}, c.mechanisms
    c.header()
    c.send(OPEN, ["c1", "vhost:/"])
    o = c.expect(OPEN)
    p = o[9]
    assert o[0] == "rabbit@localhost" and p["product"] == "RabbitMQ" and p["version"] == "4.4.2", o
    s = c.session()
    b = s.began
    assert (b[0], b[1], b[2], b[3], b[4]) == (0, 0, 400, MAX, 255), b
    s.end()
    c.close()


@test
def logging_in():
    refused(lambda: client(password="no"), "sasl", "1")
    c = client(mechanism="ANONYMOUS")
    c.close()
    c = client(open=False)
    c.sasl("PLAIN", b"\0guest\0guest")
    c.header()
    c.send(OPEN, ["c", "vhost:absent"])
    assert c.frame() is None


@test
def too_many_sessions():
    c = client()
    assert c.opened[3] == 63, c.opened
    c.send(BEGIN, [None, UInt(0), UInt(10), UInt(10)], channel=64)
    f = c.expect(CLOSE)
    assert f[0][0] == "amqp:connection:framing-error", f


@test
def two_sessions():
    declare("a")
    c = client()
    s1, s2 = c.session(0), c.session(1)
    l1, l2 = s1.sender("/queues/a"), s2.sender("/queues/a")
    assert l1.go("1").descriptor == ACCEPTED and l2.go("2").descriptor == ACCEPTED
    s1.end()
    r = s2.receiver("/queues/a", 10, settled=True)
    assert [m.body for m in r.many(2)] == [b"1", b"2"]
    c.close()
    delete("a")


@test
def idle():
    c = client(idle=1000)
    time.sleep(1.2)
    assert c.frame().code is None
    c.close()


# ---- links

@test
def links_that_are_refused():
    c = client()
    s = c.session()
    refused(lambda: s.sender("/queues/absent"), "amqp:not-found", "no queue 'absent' in vhost '/'")
    refused(lambda: s.sender("/exchanges/absent"), "amqp:not-found", "no exchange 'absent' in vhost '/'")
    refused(lambda: s.receiver("/queues/absent"), "amqp:not-found", "no queue 'absent' in vhost '/'")
    for bad in ("/exchanges/", "/exchanges/amq.default", "/exchanges//k", "/exchanges/a/b/c", "/queues/"):
        e = refused(lambda: s.sender(bad), "amqp:invalid-field")
        assert e.description.startswith("Attach refused: {bad_address_string,"), e
    for old in ("/queue/a", "a", "/topic/x"):
        e = refused(lambda: s.sender(old), "amqp:invalid-field")
        assert "amqp_address_v1_not_permitted" in e.description, e
    refused(lambda: s.receiver(None, source=None), "amqp:invalid-field")
    s.end()
    c.close()


@test
def handles():
    declare("a")
    c = client()
    s = c.session(handle_max=3)
    assert s.began[4] == 3
    l = s.sender("/queues/a", handle=3)
    refused(lambda: s.sender("/queues/a", handle=3), "amqp:session:handle-in-use", "handle 3 is already associated with a link")
    s = c.session(1, handle_max=3)
    refused(lambda: s.sender("/queues/a", handle=4), "amqp:connection:framing-error",
            "link handle value (4) exceeds maximum link handle value (3)")
    s = c.session(2)
    l = s.sender("/queues/a", handle=0)
    l.detach()
    l = s.sender("/queues/a", handle=0)
    assert l.go("x").descriptor == ACCEPTED
    s.c.send(FLOW, [UInt(0), UInt(10), UInt(1), UInt(10), UInt(9)], channel=2)
    f = s.expect(END)
    assert f[0][0] == "amqp:session:unattached-handle", f
    c.close()
    delete("a")


@test
def odd_names():
    name = "odd/ %q 'ü"
    declare(name)
    c = client()
    s = c.session()
    q = "/queues/" + urllib.parse.quote(name, safe="")
    l = s.sender(q)
    l.go("1")
    assert s.receiver(q, 1).get().body == b"1"
    c.close()
    delete(name)


# ---- what becomes of messages

@each_kind
def outcomes(c, s, q, kind):
    fill(s, q, 4)
    r = s.receiver("/queues/" + q, 10)
    a, b, d, e = r.many(4)
    assert [m.id for m in (a, b, d, e)] == [0, 1, 2, 3] and not a.settled
    r.accept(a, settled=False)
    f = s.expect(DISPOSITION)
    assert f[0] == SENDER and f[1] == 0 and f[3] is True and f[4].descriptor == ACCEPTED, f
    r.settle(b, D(REJECTED, []))
    r.settle(d, D(RELEASED, []))
    m = r.get()
    assert m.body == b"m2", m.sections
    h = m.section(HEADER)
    assert h[3] is False if len(h) > 3 else True, h
    r.accept(m)
    r.settle(e, D(MODIFIED, [True]))
    m = r.get()
    assert m.body == b"m3" and m.section(HEADER)[4] == 1, m.sections
    r.accept(m)
    r.detach()
    until(lambda: ready(q), 0)


@each_kind
def settling_many(c, s, q, kind):
    fill(s, q, 30)
    r = s.receiver("/queues/" + q, 30)
    ms = r.many(30)
    r.accept(ms[0], ms[9])
    r.settle(ms[10], D(RELEASED, []), ms[19])
    r.flow(10)
    again = r.many(10)
    assert [m.body for m in again] == [b"m%d" % i for i in range(10, 20)], again
    r.accept(ms[20], again[9])
    r.detach()
    until(lambda: ready(q), 0)


@test
def bad_disposition():
    declare("a")
    c = client()
    s = c.session()
    fill(s, "a", 2)
    r = s.receiver("/queues/a", 2)
    r.many(2)
    r.settle(1, D(ACCEPTED, []), 0)
    f = s.expect(END)
    assert f[0][0] == "amqp:invalid-field" and f[0][1] == "invalid disposition delivery ID range (first 1, last 0)", f
    until(lambda: ready("a"), 2)
    c.close()
    delete("a")


@each_kind
def detaching_requeues(c, s, q, kind):
    fill(s, q, 5)
    r = s.receiver("/queues/" + q, 3)
    r2 = s.receiver("/queues/" + q)
    r.many(3)
    r.detach()
    r2.flow(10)
    ms = r2.many(5)
    assert [m.body for m in ms] == [b"m%d" % i for i in range(5)], [m.body for m in ms]
    r2.accept(ms[0], ms[4])
    r2.detach()
    until(lambda: ready(q), 0)


@test
def settle_modes():
    declare("a")
    c = client()
    s = c.session()
    l = s.sender("/queues/a", settle=1)
    for i in range(3): l.put(str(i), settled=True)
    assert s.c.nothing(0.2, DISPOSITION) == []
    until(lambda: ready("a"), 3)
    l.put("x", settled=False)
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:invalid-field" and f[2][1] == \
        "sender settle mode is 'settled' but transfer settled flag is interpreted as being 'false'", f
    s = c.session(1)
    l = s.sender("/queues/a", settle=2)
    l.put("3", settled=True)
    assert l.go("4").descriptor == ACCEPTED
    r = s.receiver("/queues/a", 10, settled=True)
    ms = r.many(5)
    assert [m.body for m in ms] == [b"0", b"1", b"2", b"3", b"4"] and ms[0].settled is True
    c.close()
    delete("a")


@test
def nowhere_to_go():
    c = client()
    s = c.session()
    l = s.sender("/exchanges/amq.direct/none")
    assert l.go("x").descriptor == RELEASED
    l.put("x", settled=True)
    assert s.c.nothing(0.2) == []
    c.close()


@test
def exchange_goes():
    cc, ch = amqp()
    ch.exchange_declare("x1", "fanout")
    c = client()
    s = c.session()
    l = s.sender("/exchanges/x1")
    ch.exchange_delete("x1")
    id = l.put("m")
    d = s.expect(DISPOSITION)
    assert d[1] == id and d[4].descriptor == RELEASED, d
    f = s.expect(DETACH)
    assert f[1] is True and f[2][0] == "amqp:not-found" and f[2][1] == "no exchange 'x1' in vhost '/'", f
    ch.exchange_declare("x2", "direct", internal=True)
    e = refused(lambda: s.sender("/exchanges/x2"), "amqp:unauthorized-access")
    assert e.description == "forbidden to publish to internal exchange 'x2' in vhost '/'", e
    ch.exchange_delete("x2")
    c.close()
    cc.close()


@each_kind
def queue_goes(c, s, q, kind):
    l = s.sender("/queues/" + q)
    r = s.receiver("/queues/" + q, 5)
    delete(q)
    got = {s.expect(DETACH)[0]: 1, }
    got[s.expect(DETACH, timeout=8)[0]] = 1
    assert sorted(got) == [l.handle, r.handle], got


@each_kind
def full(c, s, q, kind):
    delete(q)
    declare(q, kind, x_max_length=1, x_overflow="reject-publish")
    l = s.sender("/queues/" + q)
    last = None
    for i in range(4):
        last = l.go(str(i))
        if last.descriptor == REJECTED: break
    e = last[0]
    assert last.descriptor == REJECTED and e[0] == "amqp:resource-limit-exceeded", last
    assert e[1] == "queue '%s' exceeded maximum length" % q and e[2] == {"queue": q, "reason": "maxlen"}, e


# ---- each message says where it goes

@test
def anonymous():
    declare("a")
    c = client()
    s = c.session()
    l = s.sender(None)
    go = lambda to, **kw: l.go("", message=message("b", properties=[None, None, to]), **kw)
    assert go("/queues/a").descriptor == ACCEPTED
    assert go("/exchanges/amq.direct/none").descriptor == RELEASED
    assert go("/exchanges/amq.fanout").descriptor == RELEASED
    d = go("/exchanges/absent/k")
    assert d.descriptor == REJECTED and d[0][0] == "amqp:not-found" and d[0][1] == "no exchange 'absent' in vhost '/'", d
    d = go("a")
    assert d.descriptor == REJECTED and d[0][0] == "amqp:precondition-failed" and d[0][1] == "bad 'to' address string: a", d
    d = go(None)
    assert d[0][1] == "anonymous terminus requires 'to' address to be set", d
    l.put("", message=message("b"), settled=True, tag=b"tag")
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:precondition-failed" and f[2][2] == {"delivery-tag": b"tag"}, f
    assert ready("a") == 1
    c.close()
    delete("a")


@test
def jms_clients():
    """What is for JMS alone needs a plugin that upstream does not give away."""
    declare("jms")
    s = client(properties={Sym("product"): "QpidJMS"}).session()
    l = s.sender(None)
    go = lambda to, kind: l.go("", message=message("b", annotations={Sym("x-opt-jms-dest"): Byte(kind)}, properties=[None, None, to]))
    for kind in 1, 3:
        d = go("topic", kind)
        assert d.descriptor == REJECTED and d[0][0] == "amqp:not-implemented", d
        assert d[0][1] == "unidentified JMS message producer requires rabbitmq_jms plugin", d
    # (a queue)
    assert go("/queues/jms", 0).descriptor == ACCEPTED
    # for others the annotation means nothing
    s = client().session()
    l = s.sender(None)
    assert go("/queues/jms", 1).descriptor == ACCEPTED


@test
def more_routing_keys():
    declare("a"), declare("b"), declare("c")
    c = client()
    s = c.session()
    l = s.sender("/queues/a")
    cc = lambda v: l.go("", message=message("x", annotations={Sym("x-cc"): v}))
    assert cc(["b", "c"]).descriptor == ACCEPTED
    assert [ready(q) for q in "abc"] == [1, 1, 1]
    l.put("", message=message("x", annotations={Sym("x-cc"): ["b", UInt(3)]}))
    assert s.expect(DISPOSITION)[4].descriptor == RELEASED
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:invalid-field" and f[2][1].startswith("bad value for 'x-cc' message-annotation: "), f
    l = s.sender("/queues/a")
    l.put("", message=message("x", annotations={Sym("x-cc"): ["b"] * 65}))
    f = s.expect(DETACH)
    assert f[2][1] == "'x-cc' message-annotation has 65 entries, the limit is 64", f
    c.close()
    delete("a", "b", "c")


# ---- credit

@each_kind
def credit(c, s, q, kind):
    fill(s, q, 10)
    r = s.receiver("/queues/" + q)
    assert c.nothing(0.2) == []
    r.flow(3)
    r.many(3)
    assert c.nothing(0.2) == []
    r.flow(2)
    assert [m.body for m in r.many(2)] == [b"m3", b"m4"]
    r.flow(0, echo=True)
    f = s.expect(FLOW)
    assert f[4] == r.handle and f[5] == 5 and f[6] == 0 and f[7] == 5, f
    r.detach()


@each_kind
def draining(c, s, q, kind):
    fill(s, q, 3)
    r = s.receiver("/queues/" + q)
    r.flow(10, drain=True)
    r.many(3)
    f = s.expect(FLOW)
    assert f[5] == 10 and f[6] == 0 and f[8] is True, f
    r.count = 10
    r.flow(10, drain=True)
    f = s.expect(FLOW)
    assert f[5] == 20 and f[6] == 0, f
    r.detach()


@each_kind
def draining_many(c, s, q, kind):
    l = s.sender("/queues/" + q, settle=1)
    for i in range(1000):
        l.put(str(i), settled=True)
    until(lambda: ready(q), 1000)
    r = s.receiver("/queues/" + q, settled=True)
    s.window = 100000
    r.flow(700, drain=True)
    assert [m.body for m in r.many(700)] == [b"%d" % i for i in range(700)]
    f = s.expect(FLOW)
    while f[4] != r.handle: f = s.expect(FLOW)
    assert f[5] == 700 and f[6] == 0, f
    r.flow(1000, drain=True)
    r.many(300)
    f = s.expect(FLOW)
    assert f[5] == 1700 and f[6] == 0, f
    r.detach()


@test
def no_boolean():
    declare("a")
    c = client()
    for ch, i, name in ((0, 8, "drain"), (1, 9, "echo")):
        s = c.session(ch)
        r = s.receiver("/queues/a")
        f = [UInt(0), UInt(10), UInt(0), UInt(10), UInt(r.handle), UInt(0), UInt(1), None, None, None]
        f[i] = "yes"
        s.send(FLOW, f)
        f = s.expect(END)
        assert f[0][0] == "amqp:invalid-field" and f[0][1].startswith("invalid field '%s'" % name), f
    c.close()
    delete("a")


@test
def client_credit():
    declare("a")
    c = client()
    s = c.session()
    l = s.sender("/queues/a", settle=1)
    assert l.credit == 170
    for i in range(85): l.put(str(i), settled=True)
    f = s.expect(FLOW)
    assert f[4] == l.handle and f[5] == 85 and f[6] == 170, f
    c.close()
    delete("a")


@test
def windows():
    declare("a")
    c = client()
    s = c.session(window=4)
    fill(s, "a", 10)
    r = s.receiver("/queues/a", 10, settled=True)
    assert len(r.many(4)) == 4 and c.nothing(0.2, TRANSFER) == []
    s.flow()
    assert len(r.many(4)) == 4 and c.nothing(0.2, TRANSFER) == []
    s.flow()
    assert len(r.many(2)) == 2
    s.send(FLOW, [UInt(500), UInt(4), UInt(10), UInt(MAX)])
    f = s.expect(END)
    assert f[0][0] == "amqp:session:window-violation" and f[0][1] == "next-incoming-id from FLOW (500) leads next-outgoing-id (10)", f
    s = c.session(1)
    l = s.sender("/queues/a", settle=1)
    for i in range(200): l.put("x", settled=True)
    f = s.expect(FLOW)
    fs = [f] + c.nothing(0.2, FLOW)
    assert any(f[4] is None and f[1] == 400 for f in fs), fs
    c.close()
    delete("a")


# ---- large messages

@each_kind
def in_many_frames(c, s, q, kind):
    c2 = client(frame_max=600)
    s2 = c2.session(window=3)
    big = os.urandom(5000)
    l = s.sender("/queues/" + q)
    whole = message(big)
    s.delivery = 1
    s.send(TRANSFER, [UInt(l.handle), UInt(0), b"1", UInt(0), None, True], whole[:100])
    s.send(TRANSFER, [UInt(l.handle), None, None, None, None, True], b"")
    s.send(TRANSFER, [UInt(l.handle), None, None, None, None, True], whole[100:4000])
    s.send(TRANSFER, [UInt(l.handle), UInt(0), None, None, False, False], whole[4000:])
    assert s.expect(DISPOSITION)[4].descriptor == ACCEPTED
    r = s2.receiver("/queues/" + q, 1)
    parts = [s2.expect(TRANSFER) for _ in range(3)]
    assert all(f.size <= 600 for f in parts) and c2.nothing(0.2, TRANSFER) == []
    s2.in_id = 3
    s2.window = 100
    s2.flow()
    while parts[-1][5]: parts.append(s2.expect(TRANSFER))
    assert sections(b"".join(f.payload for f in parts))[-1].value == big
    r.accept(0)
    r.detach()
    c2.close()


@test
def too_large():
    declare("a")
    c = client()
    s = c.session()
    fill(s, "a", 1, prefix="x" * 1000)
    r = s.receiver("/queues/a", max_size=100)
    r.flow(1)
    f = s.expect(END)
    assert f[0][0] == "amqp:link:message-size-exceeded", f
    until(lambda: ready("a"), 1)
    s = c.session(1)
    l = s.sender("/queues/a")
    assert l.attach[10] == 16777216, l.attach
    c.close()
    delete("a")


@test
def continuation_differs():
    declare("a")
    c = client()
    for ch, second, text in (
            (0, [None, UInt(7)], "delivery-id of continuation transfer (7) differs from delivery-id on first transfer (0)"),
            (1, [None, None, None, None, True],
             "field 'settled' of continuation transfer (true) differs from (interpreted) field 'settled' on first transfer (false)")):
        s = c.session(ch)
        l = s.sender("/queues/a")
        second[0] = UInt(l.handle)
        s.send(TRANSFER, [UInt(l.handle), UInt(0), b"1", UInt(0), None, True], message("x"))
        s.send(TRANSFER, second, b"")
        f = s.expect(DETACH)
        assert f[2][0] == "amqp:invalid-field" and f[2][1] == text, f
    c.close()
    delete("a")


# ---- what a message is

@each_kind
def bare_message_stays(c, s, q, kind):
    bare = enc(D(PROPERTIES, [ULong(5), b"guest", None, "subject", "reply", b"cid", Sym("text/plain"), Sym("gzip"), Timestamp(1),
                              Timestamp(2), "group", UInt(3), "rg"])) \
        + enc(D(APPLICATION_PROPERTIES, {"s": "v", "i": Int(-3), "b": True, "u": UInt(3), "n": None, "f": 0.5})) \
        + enc(D(DATA, b"one")) + enc(D(DATA, b"two"))
    head = enc(D(HEADER, [True, UByte(7)])) + enc(D(ANNOTATIONS, {Sym("x-mine"): "a"}))
    foot = enc(D(FOOTER, {Sym("x-foot"): UInt(1)}))
    l = s.sender("/queues/" + q)
    assert l.go("", message=head + bare + foot).descriptor == ACCEPTED
    m = s.receiver("/queues/" + q, 1).get()
    assert bare + foot in m.payload, m.sections
    h, a = m.section(HEADER), m.section(ANNOTATIONS)
    assert h[0] is True and h[1] == 7 and a["x-mine"] == "a" and a["x-exchange"] == "" and a["x-routing-key"] == q, (h, a)


@each_kind
def with_0_9_1(c, s, q, kind):
    cc, ch = amqp()
    ch.basic_publish("", q, b"old", pika.BasicProperties(headers={"h": "v", "n": 3, "x-own": "y"}, content_type="text/plain",
                                                         message_id="id", delivery_mode=2, priority=4, correlation_id="c"))
    r = s.receiver("/queues/" + q, 5)
    m = r.get()
    p = m.section(PROPERTIES)
    assert m.body == b"old" and p[0] == "id" and p[5] == "c" and p[6] == "text/plain", m.sections
    assert m.section(APPLICATION_PROPERTIES) == {"h": "v", "n": 3} and m.section(ANNOTATIONS)["x-own"] == "y", m.sections
    assert m.section(HEADER)[0] is True and m.section(HEADER)[1] == 4
    r.accept(m)
    r.detach()
    l = s.sender("/queues/" + q)
    l.go("", message=message("new", header=[True, UByte(3)], properties=["id2", None, None, None, None, "c2"],
                             application={"k": "v", "t": True, "l": Long(5)}))
    until(lambda: ready(q), 1)
    _, p, body = ch.basic_get(q, auto_ack=True)
    assert body == b"new" and p.message_id == "id2" and p.correlation_id == "c2" and p.delivery_mode == 2 and p.priority == 3, p
    assert p.headers == {"k": "v", "t": True, "l": 5}, p.headers
    cc.close()


@test
def bad_messages():
    declare("a")
    c = client()
    s = c.session()
    for bad in (b"\0\x53\x75", enc(D(DATA, b"x")) + enc(D(HEADER, [True])), b"garbage"):
        l = s.sender("/queues/a")
        l.put("", message=bad)
        f = s.expect(DETACH)
        assert f[2][0] == "amqp:decode-error" and f[2][1].startswith("failed to parse message: "), f
    l = s.sender("/queues/a")
    l.put("", message=message("x", properties=[None, b"someone"]))
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:unauthorized-access", f
    c.close()
    delete("a")


@test
def expiring():
    declare("a", "classic", x_dead_letter_exchange="", x_dead_letter_routing_key="d")
    declare("d")
    c = client()
    s = c.session()
    l = s.sender("/queues/a")
    l.go("", message=message("x", header=[True, None, UInt(1)]))
    m = s.receiver("/queues/d", 1).get()
    a = m.section(ANNOTATIONS)
    d = a["x-opt-deaths"]
    assert m.body == b"x" and d[0]["queue"] == "a" and d[0]["reason"] == "expired" and d[0]["count"] == 1, a
    assert a["x-first-death-queue"] == "a", a
    c.close()
    delete("a", "d")


@each_kind
def modified(c, s, q, kind):
    delete(q)
    declare(q, kind, x_dead_letter_exchange="amq.fanout")
    declare("d")
    cc, ch = amqp()
    ch.queue_bind("d", "amq.fanout")
    fill(s, q, 1)
    r = s.receiver("/queues/" + q, 9)
    m = r.get()
    r.settle(m, D(MODIFIED, [False, False, {Sym("x-opt-key"): "v"}]))
    m = r.get()
    a = m.section(ANNOTATIONS)
    if kind == "quorum":
        assert a["x-opt-key"] == "v" and a["x-acquired-count"] == 1 and "x-delivery-count" not in a, a
    else:
        assert "x-opt-key" not in a, a
    r.settle(m, D(MODIFIED, [True, True, {Sym("x-opt-key"): "w"}]))
    m = s.receiver("/queues/d", 1).get()
    if kind == "quorum": assert m.section(ANNOTATIONS)["x-opt-key"] == "w", m.sections
    cc.close()
    delete("d")


@test
def put_off():
    declare("a", "quorum")
    c = client()
    s = c.session()
    fill(s, "a", 3)
    r = s.receiver("/queues/a", 2)
    assert Sym("rabbitmq:deferral-tokens") in r.attach[11], r.attach
    a, b = r.many(2)
    later = Timestamp(int(time.time() * 1000) + 60000)
    r.settle(a, D(MODIFIED, [False, False, {Sym("x-opt-delivery-time"): later, Sym("x-opt-deferral-token"): "t1"}]))
    r.settle(b, D(MODIFIED, [False, False, {Sym("x-opt-delivery-time"): Timestamp(int(time.time() * 1000) + 700)}]))
    r.flow(1)
    assert r.get().body == b"m2"
    r.flow(1)
    m = r.get()
    assert m.body == b"m1", m.sections
    r.flow(1, properties={Sym("rabbitmq:deferral-tokens"): Arr(["t1"], 0xb1)})
    m = r.get()
    assert m.body == b"m0" and m.section(ANNOTATIONS)["x-opt-deferral-token"] == "t1", m.sections
    r.flow(1, properties={Sym("rabbitmq:deferral-tokens"): Arr([Sym("t1")])})
    f = s.expect(END)
    assert f[0][0] == "amqp:invalid-field" and f[0][1].startswith("rabbitmq:deferral-tokens must be an array of AMQP type utf8"), f
    c.close()
    delete("a")


# ---- several consumers

@each_kind
def priorities(c, s, q, kind):
    low = s.receiver("/queues/" + q, 9, properties={Sym("rabbitmq:priority"): Int(-1)})
    high = s.receiver("/queues/" + q, 2, properties={Sym("rabbitmq:priority"): Int(10)})
    l = s.sender("/queues/" + q)
    for i in range(3): l.go(str(i))
    got = [s.expect(TRANSFER)[0] for _ in range(3)]
    assert got == [high.handle, high.handle, low.handle], got


@each_kind
def single_active(c, s, q, kind):
    delete(q)
    declare(q, kind, x_single_active_consumer=True)
    fill(s, q, 4)
    a, b = s.receiver("/queues/" + q, 1), s.receiver("/queues/" + q, 1)
    fs = {}
    for _ in range(2):
        f = s.expect(FLOW)
        fs[f[4]] = f[10]
    assert fs == {a.handle: {"rabbitmq:active": True}, b.handle: {"rabbitmq:active": False}}, fs
    m = a.get()
    a.accept(m)
    a.detach()
    m = b.get()
    assert m.body == b"m1", m.sections


# ---- streams

@test
def streams():
    declare("st", "stream")
    c = client()
    s = c.session()
    l = s.sender("/queues/st")
    for i in range(20): assert l.go("", message=message("m%d" % i, properties=[None, None, None, "even" if i % 2 == 0 else "odd"],
                                                        application={"n": Int(i)})).descriptor == ACCEPTED
    spec = lambda v: {Sym("rabbitmq:stream-offset-spec"): D(Sym("rabbitmq:stream-offset-spec"), v)}
    r = s.receiver("/queues/st", 5, filter=spec("first"))
    assert r.source[7] == spec("first") and r.source[6] == "copy", r.source
    ms = r.many(5)
    assert [m.body for m in ms] == [b"m%d" % i for i in range(5)] and ms[3].section(ANNOTATIONS)["x-stream-offset"] == 3, ms[3].sections
    r.accept(ms[0], ms[4])
    r.flow(100, drain=True)
    assert len(r.many(15)) == 15
    f = s.expect(FLOW)
    assert f[5] == 105 and f[6] == 0, f
    r2 = s.receiver("/queues/st", 2, filter=spec(ULong(17)))
    assert [m.body for m in r2.many(2)] == [b"m17", b"m18"]
    f = dict(spec("first"), **{Sym("p"): D(Sym("amqp:properties-filter"), {Sym("subject"): "odd"}), Sym("nonsense"): D(Sym("x"), "y")})
    r3 = s.receiver("/queues/st", 3, filter=f)
    assert set(r3.source[7]) == {"rabbitmq:stream-offset-spec", "p"}, r3.source
    assert [m.body for m in r3.many(3)] == [b"m1", b"m3", b"m5"]
    f = dict(spec("first"), **{Sym("sql-filter"): D(Sym("amqp:sql-filter"), "n > 10 AND p.subject = 'even'")})
    r4 = s.receiver("/queues/st", 3, filter=f)
    assert set(r4.source[7]) == {"rabbitmq:stream-offset-spec", "sql-filter"}, r4.source
    assert [m.body for m in r4.many(3)] == [b"m12", b"m14", b"m16"]
    c.close()
    delete("st")


# ---- queues of a link's own

@test
def dynamic_queues():
    c = client(container="cont")
    s = c.session()
    dynamic = lambda *caps: D(SOURCE, [None, None, None, None, True, None, None, None, None, None, Arr(caps)])
    r = s.receiver(None, 5, source=dynamic("temporary-queue"), name="link")
    assert r.address.startswith("/queues/amq.dyn-cont-link-"), r.address
    assert r.source[4] is True and r.source[2] == "link-detach" and r.source[5]["supported-dist-modes"] == ["move"], r.source
    l = s.sender(r.address)
    assert l.go("x").descriptor == ACCEPTED and r.get().body == b"x"
    other = client()
    refused(lambda: other.session().receiver(r.address), "amqp:resource-locked")
    other.close()
    r.detach()
    f = s.expect(DETACH, timeout=8)
    assert f[2][0] == "amqp:resource-deleted", f
    refused(lambda: s.sender(r.address), "amqp:not-found")
    l = s.sender(None, target=D(TARGET, [None, None, None, None, True, None, Arr(["temporary-queue"])]))
    address = l.attach[6][0]
    assert l.go("y").descriptor == ACCEPTED
    assert s.receiver(address, 1).get().body == b"y"
    c.close()
    until(lambda: "amq.dyn" in ctl("list_queues", "name"), False)


@test
def direct_replies():
    declare("a")
    c = client()
    s = c.session()
    src = D(SOURCE, [None, None, Sym("link-detach"), None, True, None, None, None, None, None, Arr(["rabbitmq:volatile-queue"])])
    r = s.receiver(None, 10, source=src, settled=True)
    assert r.address.startswith("/queues/amq.rabbitmq.reply-to."), r.address
    c2 = client()
    l = c2.session().sender(None)
    for i in range(3):
        assert l.go("", message=message("r%d" % i, properties=[None, None, r.address])).descriptor == ACCEPTED
    assert [m.body for m in r.many(3)] == [b"r0", b"r1", b"r2"]
    cc, ch = amqp()
    ch.basic_publish("", urllib.parse.unquote(r.address[len("/queues/"):]), b"old")
    assert r.get().body == b"old"
    r.flow(5, drain=True)
    f = s.expect(FLOW)
    assert f[5] == 9 and f[6] == 0, f
    r.detach()
    d = l.go("", message=message("late", properties=[None, None, r.address]))
    assert d.descriptor == RELEASED, d
    cc.close(), c2.close(), c.close()
    delete("a")


# ---- the management node

@test
def managing_queues():
    c = client()
    s = c.session()
    m = Management(s)
    code, q = m("PUT", "/queues/a%2Fb", {"durable": True, "arguments": {"x-max-length": Long(5), "x-queue-type": "classic"}})
    assert code == 201 and q == {
        "leader": "rabbit@localhost", "message_count": 0, "consumer_count": 0, "name": "a/b", "vhost": "/", "durable": True, "auto_delete": False,
        "exclusive": False, "type": "classic", "arguments": {"x-max-length": 5, "x-queue-type": "classic"}, "replicas": ["rabbit@localhost"]}, (code, q)
    fill(s, "a%2Fb", 3)
    assert m("PUT", "/queues/a%2Fb", {"arguments": {"x-max-length": Long(5), "x-queue-type": "classic"}}) == (200, dict(q, message_count=3))
    assert m("GET", "/queues/a%2Fb") == (200, dict(q, message_count=3))
    code, why = m("PUT", "/queues/a%2Fb", {"arguments": {"x-max-length": Long(6), "x-queue-type": "classic"}})
    assert code == 409 and why.startswith("inequivalent arg 'x-max-length' for queue 'a/b' in vhost '/'"), why
    assert m("DELETE", "/queues/a%2Fb/messages") == (200, {"message_count": 3})
    fill(s, "a%2Fb", 2)
    assert m("DELETE", "/queues/a%2Fb") == (200, {"message_count": 2})
    assert m("DELETE", "/queues/a%2Fb") == (200, {"message_count": 0})
    assert m("GET", "/queues/a%2Fb") == (404, "queue 'a/b' in vhost '/' not found")
    assert m("DELETE", "/queues/a%2Fb/messages") == (404, "no queue 'a/b' in vhost '/'")
    for kind in ("quorum", "stream"):
        a = {"arguments": {"x-queue-type": kind}}
        code, q = m("PUT", "/queues/" + kind, a)
        assert code == 201 and q["type"] == kind and q["message_count"] == 0 and q["leader"] == "rabbit@localhost", (code, q)
        fill(s, kind, 2)
        until(lambda: m("GET", "/queues/" + kind)[1]["message_count"], 2)
        assert m("PUT", "/queues/" + kind, a)[0] == 200
        if kind == "quorum": assert m("DELETE", "/queues/quorum/messages") == (200, {"message_count": 2})
        else: assert m("DELETE", "/queues/stream/messages") == (400, "purge not supported by queue 'stream' in vhost '/'")
        assert m("DELETE", "/queues/" + kind) == (200, {"message_count": 0})
    c.close()


@test
def managing_badly():
    c = client()
    s = c.session()
    m = Management(s)
    assert m("PUT", "/queues/", {}) == (400, "declare queue with empty name not allowed")
    assert m("PUT", "/queues/a%0Ab", {}) == (400, "Bad name 'a\nb': line feed and carriage return characters not allowed")
    assert m("PUT", "/queues/amq.a", {}) == (403, "queue 'amq.a' in vhost '/' starts with reserved prefix 'amq.'")
    code, why = m("PUT", "/queues/a", {"durable": "yes"})
    assert code == 400 and why == 'bad queue property {{utf8,<<"durable">>},{utf8,<<"yes">>}}', why
    code, why = m("PUT", "/queues/a", {"arguments": {"x-a": D(Sym("a"), "b")}})
    assert code == 400 and why.startswith('unsupported argument name or value {{utf8,<<"x-a">>},'), why
    code, why = m("PUT", "/queues/a", {"arguments": {"x-queue-type": "none"}})
    assert code in (400, 409), (code, why)
    code, why = m("PUT", "/queues/a", {"exclusive": True, "arguments": {"x-queue-type": "quorum"}})
    assert (code, why) == (400, "invalid property 'exclusive-owner' for queue 'a' in vhost '/'"), (code, why)
    assert m("PUT", "/exchanges/a", {"type": "none"}) == (400, "unknown exchange type 'none'")
    assert m("PUT", "/exchanges/", {}) == (403, "operation not permitted on the default exchange")
    assert m("PUT", "/exchanges/amq.x", {}) == (403, "exchange 'amq.x' in vhost '/' starts with reserved prefix 'amq.'")
    assert m("DELETE", "/exchanges/amq.direct") == (403, "exchange 'amq.direct' in vhost '/' starts with reserved prefix 'amq.'")
    assert m("DELETE", "/bindings/x") == (400, "bad binding path segment 'x'")
    code, why = m("GET", "/bindings?src=a&key=b")
    assert code == 400 and why.startswith("missing 'dste' or 'dstq' in query: "), why
    assert m("POST", "/bindings", {"source": "", "destination_queue": "a", "binding_key": "k"})[0] == 403
    code, why = m("POST", "/bindings", {"source": "absent", "destination_queue": "a", "binding_key": "k"})
    assert code == 400 and why == "no exchange 'absent' in vhost '/'" or "no queue 'a'" in why, why
    code, why = m("POST", "/bindings", {"what": 1})
    assert code == 400 and why == 'bad binding field {{utf8,<<"what">>},{uint,1}}', why
    m.ask("GET", "/nothing")
    f = s.expect(END)
    assert f[0][0] == "amqp:internal-error", f
    c.close()


@test
def managing_exchanges_and_bindings():
    c = client()
    s = c.session()
    m = Management(s)
    declare("a")
    assert m("PUT", "/exchanges/x%20y", {"type": "topic", "arguments": {"alternate-exchange": "amq.fanout"}}) == (204, None)
    assert m("PUT", "/exchanges/x%20y", {"type": "topic", "arguments": {"alternate-exchange": "amq.fanout"}}) == (204, None)
    code, why = m("PUT", "/exchanges/x%20y", {})
    assert code == 409 and why.startswith("inequivalent arg 'type' for exchange 'x y' in vhost '/'"), why
    for args in ({}, {"n": Int(1)}, {"n": Int(2)}):
        assert m("POST", "/bindings", {"source": "x y", "destination_queue": "a", "binding_key": "k.#", "arguments": args}) == (204, None)
    assert m("POST", "/bindings", {"source": "x y", "destination_exchange": "amq.direct", "binding_key": "", "arguments": {}}) == (204, None)
    code, l = m("GET", "/bindings?src=x%20y&dstq=a&key=k.%23")
    assert code == 200 and len(l) == 3 and l[0]["source"] == "x y" and l[0]["destination_queue"] == "a" and l[0]["binding_key"] == "k.#", l
    assert l[0]["location"].startswith("/bindings/src=x%20y;dstq=a;key=k.%23;args="), l
    one = [b for b in l if b["arguments"] == {"n": 1}][0]
    assert m("DELETE", one["location"]) == (204, None)
    assert m("DELETE", one["location"]) == (204, None)
    code, l = m("GET", "/bindings?src=x%20y&dstq=a&key=k.%23")
    assert sorted(str(b["arguments"]) for b in l) == ["{'n': 2}", "{}"], l
    code, l = m("GET", "/bindings?src=x%20y&dste=amq.direct&key=")
    assert len(l) == 1 and l[0]["destination_exchange"] == "amq.direct" and l[0]["location"].endswith(";dste=amq.direct;key=;args="), l
    assert m("DELETE", "/exchanges/x%20y") == (204, None)
    assert m("DELETE", "/exchanges/x%20y") == (204, None)
    assert m("PUT", "/auth/tokens", b"token") == (204, None)
    c.close()
    delete("a")


@test
def exclusive_queues():
    c, c2 = client(), client()
    s = c.session()
    m, m2 = Management(s), Management(c2.session())
    code, q = m("PUT", "/queues/ex", {"exclusive": True})
    assert code == 201 and q["exclusive"] is True and q["durable"] is True, q
    code, why = m2("DELETE", "/queues/ex")
    assert code == 400 and why.startswith("cannot obtain exclusive access to locked queue 'ex' in vhost '/'"), why
    assert m2("PUT", "/queues/ex", {"exclusive": True})[0] == 400
    assert m2("DELETE", "/queues/ex/messages")[0] == 400
    c.close()
    until(lambda: m2("GET", "/queues/ex")[0], 404)
    c2.close()


@test
def management_links():
    c = client()
    s = c.session()
    refused(lambda: s.attach_raw(["m", UInt(0), SENDER, UByte(1), None, D(SOURCE, ["me"]), D(TARGET, ["/management"]), None, None, UInt(0)]),
            "amqp:invalid-field", "Link property 'paired' is not set to boolean value 'true'")
    m = Management(s, credit=0)
    m.receiver.flow(20)
    ids = [m.ask("GET", "/queues/none%d" % i) for i in range(8)]
    for i, id in enumerate(ids): assert m.answer(id) == (404, "queue 'none%d' in vhost '/' not found" % i)
    f = s.expect(FLOW)
    # (credit is renewed once half of it is used: when that is depends on how many of the requests come at once)
    assert f[4] == m.sender.handle and 4 <= f[5] <= 8 and f[6] == 8, f
    if f[5] == 4:  # (the other four use half of it again)
        f = s.expect(FLOW)
        assert f[4] == m.sender.handle and f[5] == 8 and f[6] == 8, f
    m.sender.credit = f[5]
    m.receiver.flow(20, drain=True)
    f = s.expect(FLOW)
    assert f[4] == m.receiver.handle and f[5] == 28 and f[6] == 0 and f[7] == 0 and f[8] is True, f
    m.ask("GET", "/queues/x")
    f = s.expect(END)
    assert f[0][0] == "amqp:precondition-failed" and f[0][1] == "insufficient credit (0) for management link from RabbitMQ to client", f
    s = c.session(1)
    m = Management(s)
    m.receiver.detach()
    m.ask("GET", "/queues/x")
    f = s.expect(END)
    assert f[0][1] == "received transfer on half open management link pair", f
    c.close()


# ---- who may do what

def denied(what, f, user="limited"):
    """The session, or link, ends as `f` is not allowed `what`."""
    try:
        f()
    except Refused as e:
        assert e.condition == "amqp:unauthorized-access" and e.description == what + " refused for user '%s'" % user, e
        return
    raise AssertionError("allowed")


def with_limited(f):
    def run():
        ctl("add_user", "limited", "secret")
        ctl("add_vhost", "tests")
        try:
            f()
        finally:
            ctl("delete_vhost", "tests")
            ctl("delete_user", "limited")
    run.__name__ = f.__name__
    return test(run)


def allow(configure="", write="", read=""): ctl("set_permissions", "-p", "tests", "limited", configure, write, read)
def limited(**kw): return client(user="limited", password="secret", vhost="tests", **kw)


@with_limited
def managing_is_limited():
    # (a connection ends when its user's permissions change)
    allow()
    at = " in vhost 'tests'"
    def no(what, method, to, body=None):
        s = limited().session()
        m = Management(s)
        def go():
            m.ask(method, to, body)
            m.receiver.get()
        denied(what, go)
    x, q, dlx = "/exchanges/x", "/queues/q", {"arguments": {"x-dead-letter-exchange": "dlx"}}
    ae = {"arguments": {"alternate-exchange": "ae"}}
    no("configure access to exchange 'x'" + at, "PUT", x, {})
    no("configure access to exchange 'x'" + at, "DELETE", x)
    no("configure access to queue 'q'" + at, "PUT", q, {})
    no("configure access to queue 'q'" + at, "DELETE", q)
    no("read access to queue 'q'" + at, "DELETE", q + "/messages")
    no("write access to queue 'q'" + at, "POST", "/bindings", {"source": "x", "destination_queue": "q", "binding_key": ""})
    no("write access to exchange 'y'" + at, "POST", "/bindings", {"source": "x", "destination_exchange": "y", "binding_key": ""})
    no("write access to queue 'q'" + at, "DELETE", "/bindings/src=x;dstq=q;key=;args=")
    no("write access to queue 'q'" + at, "GET", "/bindings?src=x&dstq=q&key=")
    allow("x|q", "", "")
    no("read access to exchange 'x'" + at, "PUT", x, ae)
    no("read access to queue 'q'" + at, "PUT", q, dlx)
    allow("x|q", "q", "x|q")
    no("write access to exchange 'ae'" + at, "PUT", x, ae)
    no("write access to exchange 'dlx'" + at, "PUT", q, dlx)
    allow("", "q", "")
    no("read access to exchange 'x'" + at, "POST", "/bindings", {"source": "x", "destination_queue": "q", "binding_key": ""})
    allow("x|q", "q|ae|dlx", "x|q")
    m = Management(limited().session())
    assert m("PUT", x, ae)[0] == 204 and m("PUT", q, dlx)[0] == 201
    assert m("POST", "/bindings", {"source": "x", "destination_queue": "q", "binding_key": ""})[0] == 204
    allow(".*", ".*", ".*")
    ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^public\\..*$", "^$")
    dead = lambda key: {"arguments": {"x-dead-letter-exchange": "amq.topic", "x-dead-letter-routing-key": key}}
    no("write access to topic 'admin.secret' in exchange 'amq.topic'" + at, "PUT", "/queues/r", dead("admin.secret"))
    m = Management(limited().session())
    assert m("PUT", "/queues/r", dead("public.orders"))[0] == 201
    no("read access to topic 'a.b' in exchange 'amq.topic'" + at, "POST", "/bindings",
       {"source": "amq.topic", "destination_queue": "q", "binding_key": "a.b"})


@with_limited
def links_are_limited():
    ctl("set_permissions", "-p", "tests", "guest", ".*", ".*", ".*")
    g = client(vhost="tests")
    gm = Management(g.session())
    assert gm("PUT", "/queues/q", {})[0] == 201 and gm("PUT", "/exchanges/in", {"internal": True})[0] == 204
    allow()
    c = limited()
    at = " in vhost 'tests'"
    denied("read access to queue 'q'" + at, lambda: c.session().receiver("/queues/q", 1).get())
    denied("write access to exchange 'amq.fanout'" + at, lambda: c.session().sender("/exchanges/amq.fanout"))
    denied("write access to exchange 'amq.default'" + at, lambda: c.session().sender("/queues/q"))
    def each(to):
        s = c.session()
        s.sender(None).put("", message=message("x", properties=[None, None, to]))
        s.expect(DISPOSITION)
    denied("write access to exchange 'amq.fanout'" + at, lambda: each("/exchanges/amq.fanout"))
    allow("", ".*", "")
    c.expect(CLOSE)
    c = limited()
    s = c.session()
    s.sender(None).put("", message=message("x", properties=[None, None, "/exchanges/in"]))
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:unauthorized-access" and f[2][1] == "forbidden to publish to internal exchange 'in'" + at, f
    ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^a", "")
    c = limited()
    each("/exchanges/amq.topic/a.b")
    c = limited()
    denied("write access to topic 'b.c' in exchange 'amq.topic'" + at, lambda: each("/exchanges/amq.topic/b.c"))
    ctl("clear_permissions", "-p", "tests", "limited")
    c.expect(CLOSE)
    g.close()


@with_limited
def connection_limits():
    allow(".*", ".*", ".*")
    ctl("set_vhost_limits", "-p", "tests", '{"max-connections": 1}')
    c = limited()
    gone(limited)
    c2 = client()
    c.close()
    until(lambda: "limited" in ctl("list_connections", "user"), False)
    ctl("clear_vhost_limits", "-p", "tests")
    ctl("set_user_limits", "limited", '{"max-connections": 0}')
    gone(limited)
    ctl("clear_user_limits", "limited", "max-connections")
    limited().close()
    c2.close()


def gone(f):
    """The socket closes without a word."""
    try:
        f()
    except (EOFError, ConnectionError):
        return
    except AssertionError as e:
        assert "the connection is closed; frames before: []" in str(e), e
        return
    raise AssertionError("let in")


# ---- one connection of a container id

SOLE = [Sym("sole-connection-for-container")]
CLOSE_EXISTING = {Sym("sole-connection-enforcement-policy"): UInt(1)}


def in_use(f):
    """It is opened to be closed at once."""
    c = f()
    assert c.opened[9]["amqp:connection-establishment-failed"] is True and c.opened[7][0] == SOLE[0], c.opened.fields
    f = c.expect(CLOSE)
    assert f[0].value == ["amqp:invalid-field", "the container-id is already in use", {"invalid-field": "container-id"}], f[0].value


@test
def sole_connections():
    c = client(container="one")
    assert SOLE[0] not in c.opened[7] and "sole-connection-detection-policy" not in c.opened[9]
    c.close()
    sole = lambda **kw: client(container="one", desired=SOLE, **kw)
    a = sole()
    assert a.opened[7][0] == SOLE[0] and a.opened[9]["sole-connection-detection-policy"] == 1, a.opened.fields
    in_use(sole)
    in_use(lambda: sole(properties={Sym("sole-connection-enforcement-policy"): UInt(0)}))
    client(container="one").close()
    client(container="two", desired=SOLE).close()
    s = a.session()
    b = sole(properties=CLOSE_EXISTING)
    f = a.expect(CLOSE)
    assert f[0].value == ["amqp:resource-locked", "connection closed because another connection with the same container-id was established",
                          {"sole-connection-enforcement": True}], f[0].value
    a.send(CLOSE, [])
    s = b.session()
    in_use(sole)
    b.close()
    c = sole()
    c.s.close()
    until(lambda: "one" in ctl("list_connections", "container_id"), False)
    c = sole()
    # its lease is taken from it, and it goes on
    assert "Force-deleting" in ctl("sole_connection_force_delete", "one")
    code, out, err = B.tool("sole_connection_force_delete", "one")
    assert code == 64 and "Could not find an AMQP 1.0 sole connection lease for the given virtual host and container ID" in err, (code, err)
    d = sole()
    c.session()
    c.close()
    in_use(sole)
    d.close()
    assert "Raft State" in ctl("sole_connection_status")
    # nobody but its user takes it over
    ctl("add_user", "limited", "secret")
    ctl("set_permissions", "limited", ".*", ".*", ".*")
    a = sole()
    in_use(lambda: sole(user="limited", password="secret", properties=CLOSE_EXISTING))
    a.close()
    ctl("delete_user", "limited")


# ---- alarms and tools

@test
def alarm():
    declare("a")
    c = client()
    s = c.session()
    l = s.sender("/queues/a")
    ctl("set_vm_memory_high_watermark", "0")
    f = s.expect(FLOW, timeout=8)
    assert f[1] == 0 and f[4] is None, f
    s2 = c.session(1)
    assert s2.began[2] == 0, s2.began
    ctl("set_vm_memory_high_watermark", "0.4")
    f = s.expect(FLOW, timeout=8)
    assert f[1] == 400, f
    assert l.go("x").descriptor == ACCEPTED
    c.close()
    delete("a")


@test
def told_by_tools():
    declare("a")
    c = client(container="tool-test")
    s = c.session()
    l = s.sender("/queues/a")
    r = s.receiver("/queues/a", 5)
    out = ctl("list_connections", "container_id", "protocol", "user", "state", "channels")
    assert "tool-test\t[1, 0]\tguest\trunning\t1" in out, out
    out = ctl("list_consumers", "queue_name", "ack_required", "active")
    assert "a\ttrue\ttrue" in out, out
    out = ctl("close_all_connections", "bye")
    f = c.expect(CLOSE)
    assert f[0][0] == "amqp:internal-error" and "bye" in f[0][1], f
    delete("a")


def http(path, method="GET"):
    r = urllib.request.Request("http://127.0.0.1:%d/api%s" % (B.management_port, path), method=method,
                               headers={"Authorization": "Basic " + base64.b64encode(b"guest:guest").decode()})
    try:
        with urllib.request.urlopen(r, timeout=5) as a: return a.status, json.loads(a.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


@test
def told_by_http():
    declare("a")
    c = client(container="page-test")
    s = c.session(3, window=77)
    l = s.sender("/queues/a", name="in")
    r = s.receiver("/queues/a", 5, name="out")
    m = Management(c.session(1))
    l.put("1")
    l.settled(1)
    r.get()
    deadline = time.time() + 15
    while True:
        them = [x for x in http("/connections")[1] if x.get("container_id") == "page-test"]
        if them or time.time() > deadline: break
        time.sleep(0.2)
    assert len(them) == 1 and them[0]["protocol"] == "AMQP 1-0", them
    path = "/connections/" + urllib.parse.quote(them[0]["name"], safe="")
    code, all = http(path + "/sessions")
    assert code == 200 and [x["channel_number"] for x in all] == [1, 3], all
    a, x = all
    assert set(x) == {"channel_number", "handle_max", "next_incoming_id", "incoming_window", "next_outgoing_id", "remote_incoming_window",
                      "remote_outgoing_window", "outgoing_unsettled_deliveries", "incoming_links", "outgoing_links"}, x
    assert x["next_incoming_id"] == 1 and x["remote_incoming_window"] == 76 and x["outgoing_unsettled_deliveries"] == 1, x
    i, o = x["incoming_links"][0], x["outgoing_links"][0]
    assert i["link_name"] == "in" and i["target_address"] == "/queues/a" and i["delivery_count"] == 1 and i["unconfirmed_messages"] == 0, i
    assert o["link_name"] == "out" and o["source_address"] == "/queues/a" and o["credit"] == 4 and o["queue_name"] == "a", o
    assert a["incoming_links"][0]["target_address"] == "/management" and a["outgoing_links"][0]["source_address"] == "/management", a
    k, ch = amqp()
    deadline = time.time() + 15
    while True:
        old = [x for x in http("/connections")[1] if x["protocol"] == "AMQP 0-9-1"]
        if old or time.time() > deadline: break
        time.sleep(0.2)
    code, why = http("/connections/" + urllib.parse.quote(old[0]["name"], safe="") + "/sessions")
    assert code == 400 and why["reason"] == "connection does not use AMQP 1.0", why
    k.close()
    assert http(path, "DELETE")[0] == 204
    c.expect(CLOSE)
    delete("a")


def main():
    global B
    names = sys.argv[1:-1]
    logs = sys.argv[-1]
    os.makedirs(logs, exist_ok=True)
    B = Broker(os.path.join(logs, "amqp10.log"), plugins=["rabbitmq_management", "rabbitmq_amqp1_0"])
    failed = 0
    try:
        for t in TESTS:
            if names != ["all"] and t.__name__ not in names: continue
            at = time.time()
            try:
                t()
                print("ok    %s (%.1fs)" % (t.__name__, time.time() - at), flush=True)
            except Exception:
                failed += 1
                print("FAIL  %s" % t.__name__, flush=True)
                traceback.print_exc(limit=6)
    finally:
        B.stop()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
