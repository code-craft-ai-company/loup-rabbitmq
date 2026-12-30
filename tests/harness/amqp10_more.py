#!/usr/bin/env python3
"""More of AMQP 1.0 on one node: the cases of upstream's amqp_client_SUITE that amqp10.py leaves out. Run tools/build.sh first; needs
`pip install pika`. Usage: amqp10_more.py all|<test>… LOGDIR"""
import contextlib, os, re, socket, struct, sys, time, urllib.request
import amqp10 as base
from amqp10 import ctl, declare, delete, each_kind, fill, message, ready, refused, test, until, amqp, client
from amqp10_client import *
from broker import Broker
from ports import free_port

base.TESTS.clear()   # (its own are not run)
LATER, TOKEN, TOKENS = Sym("x-opt-delivery-time"), Sym("x-opt-deferral-token"), Sym("rabbitmq:deferral-tokens")
PRIORITY = Sym("rabbitmq:priority")
FIRST = {Sym("rabbitmq:stream-offset-spec"): D(Sym("rabbitmq:stream-offset-spec"), "first")}


def bodies(ms): return [m.body.decode() for m in ms]
def words(*w): return {TOKENS: Arr(list(w), 0xb1)}


def three_kinds(f):
    """For a stream as well; `f` gets the filter with which one reads all of it."""
    def all():
        for kind in ("classic", "quorum", "stream"):
            name = "q-" + kind
            declare(name, kind)
            c = client()
            try: f(c, c.session(), name, FIRST if kind == "stream" else None)
            finally:
                c.drop()
                delete(name)
    all.__name__ = f.__name__
    return test(all)


def quorum(f):
    def one():
        declare("qq", "quorum")
        c = client()
        try: f(c, c.session(), "/queues/qq")
        finally:
            c.drop()
            delete("qq")
    one.__name__ = f.__name__
    return test(one)


def put_off(r, m, token=None, last=None, seconds=3600):
    marks = {LATER: Timestamp(int(time.time() * 1000) + seconds * 1000)} if seconds else {}
    if token is not None: marks[TOKEN] = token
    r.settle(m, D(MODIFIED, [False, False, marks]), last)


def ended(s, condition="amqp:invalid-field"):
    f = s.expect(END)
    assert f[0][0] == condition, f
    return f[0][1]


# ---- messages that are put off, and asked for by a token

@quorum
def a_token_comes_before_the_rest(c, s, q):
    fill(s, "qq", 3)
    r = s.receiver(q, 1)
    put_off(r, r.get(), "t1")
    r.flow(1, properties=words("t1"))
    m = r.get(); assert m.body == b"m0", m.sections
    r.accept(m)
    r.flow(2); assert bodies(r.many(2)) == ["m1", "m2"]


@quorum
def a_token_of_several(c, s, q):
    """By one disposition, or again and again."""
    fill(s, "qq", 4)
    r = s.receiver(q, 2)
    a, b = r.many(2)
    put_off(r, a, "both", b)
    r.flow(2); a, b = r.many(2)
    put_off(r, a, "again"); put_off(r, b, "again")
    r.flow(1); assert c.nothing(0.4, TRANSFER) == []
    r.flow(2, properties=words("both")); assert bodies(r.many(2)) == ["m0", "m1"]
    r.flow(2, properties=words("again")); assert bodies(r.many(2)) == ["m2", "m3"]


@quorum
def a_token_while_credit_is_on_its_way(c, s, q):
    fill(s, "qq", 1)
    r = s.receiver(q, 1)
    put_off(r, r.get(), "t")
    r.flow(1); r.flow(1, properties=words("t"))
    assert r.get().body == b"m0"


@quorum
def an_unknown_token(c, s, q):
    fill(s, "qq", 1)
    r = s.receiver(q, 1)
    put_off(r, r.get(), "t")
    r.flow(1, properties=words("another")); assert c.nothing(0.4, TRANSFER) == []
    r.flow(1, properties=words("t", "another")); assert r.get().body == b"m0"


@quorum
def a_token_without_a_time(c, s, q):
    fill(s, "qq", 1)
    r = s.receiver(q, 1)
    put_off(r, r.get(), "t", seconds=0)
    r.flow(1); m = r.get(); assert m.body == b"m0"
    r.accept(m)
    r.flow(1, properties=words("t")); assert c.nothing(0.4, TRANSFER) == []


@test
def limits_of_tokens():
    declare("qq", "quorum")
    c = client()
    n = [0]
    def fresh():
        n[0] += 1
        s = c.session(n[0])
        return s, s.receiver("/queues/qq")
    many = [str(i) for i in range(257)]
    s, r = fresh(); r.flow(1, properties=words(*many)); ended(s)
    s, r = fresh(); r.flow(1, properties=words(*many[:256])); r.flow(1, properties=words("a" * 256)); assert c.nothing(0.4) == []
    s.end()
    s, r = fresh(); r.flow(1, properties=words("a" * 257)); ended(s)
    s, r = fresh(); r.flow(1, properties={TOKENS: Arr([b"t"], 0xb0)}); ended(s)
    s, r = fresh()
    fill(s, "qq", 1)
    r.flow(1); m = r.get()
    put_off(r, m, "a" * 256)
    r.flow(1, properties=words("a" * 256)); m = r.get()
    put_off(r, m, "a" * 257); ended(s)
    s, r = fresh(); r.flow(1); m = r.get()   # (what the ended session had comes back)
    put_off(r, m, b"token"); assert ended(s).startswith("x-opt-deferral-token must be of AMQP type utf8, got: ")
    c.close()
    delete("qq")


# ---- frames that are wrong, or at the edge of being right

@quorum
def a_range_that_runs_back(c, s, q):
    fill(s, "qq", 1)
    r = s.receiver(q, 1)
    m = r.get()
    r.settle(m.id + 1, D(ACCEPTED, []), m.id)
    assert ended(s) == "invalid disposition delivery ID range (first %d, last %d)" % (m.id + 1, m.id)


@test
def the_largest_window():
    declare("a")
    c = client()
    s = c.session(window=MAX)
    s.flow()
    fill(s, "a", 1)
    assert s.receiver("/queues/a", 1).get().body == b"m0"
    c.close()
    delete("a")


@test
def fragments_without_anything():
    """Half a million of them are one message."""
    declare("a")
    c = client()
    s = c.session()
    l = s.sender("/queues/a")
    s.send(TRANSFER, [UInt(l.handle), UInt(0), b"t1", UInt(0), False, True], message("hello"))
    empty = enc(D(TRANSFER, [UInt(l.handle), None, None, None, None, True]))
    empty = struct.pack(">IBBH", len(empty) + 8, 2, 0, 0) + empty
    c.s.settimeout(60)
    for _ in range(100): c.raw(empty * 5000)
    s.send(TRANSFER, [UInt(l.handle), None, None, None, None, False])
    d = s.expect(DISPOSITION, timeout=60)
    assert d[4].descriptor == ACCEPTED, d
    assert s.receiver("/queues/a", 1).get().body == b"hello"
    c.close()
    delete("a")


@test
def too_large_for_the_client():
    declare("a")
    c = client()
    s = c.session()
    l = s.sender("/queues/a")
    l.go(b"\0" * 1800)
    r = s.receiver("/queues/a", 1, max_size=2000)
    assert len(r.get().body) == 1800
    l.go(b"\0" * 2001)
    r.flow(1)
    ended(s, "amqp:link:message-size-exceeded")
    c.close()
    delete("a")


@test
def a_section_that_is_too_large():
    declare("a")
    c = client()
    s = c.session()
    l = s.sender("/queues/a", settle=1)
    whole = message("m1", application={"k": "v" * 131072})
    id = l.put("", settled=True, message=whole[:70000], more=True)
    s.send(TRANSFER, [UInt(l.handle), UInt(id), None, None, True], whole[70000:])
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:decode-error", f
    c.close()
    assert ready("a") == 0
    delete("a")


@test
def sections_out_of_order():
    declare("a")
    c = client()
    s = c.session(window=2048)
    head, marks = enc(D(HEADER, [True])), enc(D(ANNOTATIONS, {Sym("x-forged"): "v"}))
    forged, props = enc(D(PROPERTIES, [None, b"fake user"])), enc(D(APPLICATION_PROPERTIES, {"k": "v"}))
    data, seq, value = enc(D(DATA, b"m1")), enc(D(SEQUENCE, ["m1"])), enc(D(VALUE, "m1"))
    foot = enc(D(FOOTER, {Sym("x-f"): "v"}))
    for bad in (data + head, data + marks, data + forged, data + props, seq + forged, value + forged, forged + forged + data,
        marks + head + data,
                data + seq, value + value, data + foot + foot, data + foot + data):
        l = s.sender("/queues/a", settle=1)
        l.put("", settled=True, message=bad)
        f = s.expect(DETACH)
        assert f[2][0] == "amqp:decode-error", (bad, f)
    l = s.sender("/queues/a", settle=1)
    l.put("", settled=True, message=forged + data)
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:unauthorized-access" and f[2][1] == "user_id property set to 'fake user' but authenticated user was 'guest'", f
    l = s.sender("/queues/a")
    assert l.go("", message=head + marks + enc(D(PROPERTIES, [None, b"guest"])) + props + data + foot).descriptor == ACCEPTED
    m = s.receiver("/queues/a", 5).get()
    assert m.body == b"m1" and m.section(PROPERTIES)[1] == b"guest", m.sections
    assert c.nothing(0.2, TRANSFER) == []
    c.close()
    delete("a")


@test
def a_wrong_settled_flag_ends_only_the_link():
    c = client()
    s = c.session()
    a, b = s.sender("/exchanges/amq.fanout", settle=1), s.sender("/exchanges/amq.fanout", settle=0)
    for l, flag, mode in ((a, False, "settled"), (b, True, "unsettled")):
        l.put("x", settled=flag)
        f = s.expect(DETACH)
        assert f[0] == l.handle and f[2][1] == "sender settle mode is '%s' but transfer settled flag is interpreted as being '%s'" % (
            mode, str(flag).lower()), f
    assert s.sender("/exchanges/amq.fanout").go("x").descriptor == RELEASED
    c.close()


@test
def what_is_not_implemented_refuses_only_the_link():
    c = client()
    s = c.session()
    def attach(name, role, rcv, source, target, unsettled=None):
        s.attach_raw([name, UInt(3), role, None, rcv, source, target, unsettled, None, UInt(0) if role == SENDER else None])
    q = D(TARGET, ["/exchanges/amq.fanout"])
    for text, how in (("Transactions not supported", (SENDER, None, D(SOURCE, []), D(0x30, []))),
                      ("Link recovery not supported", (SENDER, None, D(SOURCE, []), q, {b"t": None})),
                      ("rcv-settle-mode second not supported", (SENDER, UByte(1), D(SOURCE, []), q))):
        e = refused(lambda: attach("l", *how), "amqp:not-implemented", text)
    assert s.sender("/exchanges/amq.fanout", handle=3).go("x").descriptor == RELEASED
    c.close()


@test
def reserved_annotations():
    c = client()
    s = c.session()
    l = s.sender("/exchanges/amq.fanout", settle=1)
    l.put("", settled=True, message=message("m", annotations={Sym("reserved-key"): UInt(1)}))
    f = s.expect(DETACH)
    assert f[2][0] == "amqp:decode-error", f
    assert f[2][1].startswith('failed to parse message: {reserved_annotation_key,{symbol,<<"reserved-key">>}}'), f
    c.close()


@each_kind
def decimals(c, s, q, kind):
    """And arrays of nothing: as they came, in every section."""
    ten = {32: b"\x74\x22\x50\0\x2a", 64: b"\x84\x22\x34" + bytes(6), 128: b"\x94\x22\x08" + bytes(14)}
    nothing = b"\xe0\x02\x05\x40"
    raw = lambda *parts: b"\xd0" + struct.pack(">II", sum(map(len, parts)) + 4, len(parts)) + b"".join(parts)
    table = lambda *parts: b"\xd1" + struct.pack(">II", sum(map(len, parts)) + 4, len(parts)) + b"".join(parts)
    section = lambda code, body: b"\0\x53" + bytes([code]) + body
    pairs = [enc(Sym("x-decimal-32")), ten[32], enc(Sym("x-decimal-64")), ten[64], enc(Sym("x-decimal-128")), ten[128],
        enc(Sym("x-null")), nothing,
        enc(Sym("x-list")), raw(ten[128]), enc(Sym("x-map")), table(enc("key-1"), ten[128])]
    m = section(ANNOTATIONS, table(*pairs)) + section(APPLICATION_PROPERTIES, table(enc("decimal-32"), b"\x74\x7c\0\0\0")) \
        + section(VALUE, raw(*ten.values(), nothing))
    l = s.sender("/queues/" + q)
    for _ in range(2): assert l.go("", message=m).descriptor == ACCEPTED
    want = {x.descriptor: x.value for x in sections(m)}
    got = s.receiver("/queues/" + q, 1).get()
    marks = got.section(ANNOTATIONS)
    assert {k: marks.get(k) for k in want[ANNOTATIONS]} == want[ANNOTATIONS], marks
    assert got.section(APPLICATION_PROPERTIES) == want[APPLICATION_PROPERTIES] and got.section(VALUE) == want[VALUE], got.sections
    conn, ch = amqp()
    ch.basic_get(q, auto_ack=True)
    conn.close()


# ---- links

@each_kind
def a_handle_again_at_once(c, s, q, kind):
    """Another link's credit, which came before the detach, is not that of the new one."""
    other = "other"
    declare(other, "quorum")
    fill(s, other, 3); fill(s, q, 1)
    s = c.session(1)
    r = s.receiver("/queues/" + q, handle=5)
    attach = lambda h, n, a: s.send(ATTACH, [n, UInt(h), RECEIVER, UByte(1), None, D(SOURCE, [a]), D(TARGET, [])])
    attach(7, "r2", "/queues/" + other)
    r.flow(100, drain=True)
    s.send(DETACH, [UInt(5), True])
    attach(5, "r3", "/queues/" + other)
    s.expect(DETACH)
    while s.expect(ATTACH)[1] != 5: pass
    c.nothing(0.3)
    r = Receiver(s, 5, [None] * 6)
    r.flow(1, drain=True)
    assert r.get().body == b"m0"
    f = s.expect(FLOW)
    assert f[4] == 5 and f[5] == 1 and f[6] == 0, f
    delete(other)


@three_kinds
def one_after_the_other(c, s, q, filter):
    """Credit for one or two at a time, settled or not."""
    l = s.sender("/queues/" + q)
    r = s.receiver("/queues/" + q, 1, filter=filter)
    for i in range(1, 6): l.put("m%d" % i, settled=True)
    a = r.get(); assert a.body == b"m1" and c.nothing(0.1, TRANSFER) == []
    r.flow(1); b = r.get(); assert b.body == b"m2" and c.nothing(0.1, TRANSFER) == []
    r.accept(a); r.accept(b); assert c.nothing(0.1, TRANSFER) == []
    r.flow(2); assert bodies(r.many(2)) == ["m3", "m4"] and c.nothing(0.1, TRANSFER) == []
    r.flow(1); r.get()
    r.flow(1, drain=True)
    f = s.expect(FLOW); assert f[4] == r.handle and f[6] == 0 and f[5] == 6, f
    l.put("late", settled=True)
    assert c.nothing(0.1, TRANSFER) == []
    r.count = 6
    r.flow(1); assert r.get().body == b"late"


@three_kinds
def stopping_a_link(c, s, q, filter):
    fill(s, q, 0)
    l = s.sender("/queues/" + q)
    for i in range(300): l.put(str(i), settled=True)
    until(lambda: ready(q), 300)
    r = s.receiver("/queues/" + q, 200, settled=True, filter=filter)
    first = r.many(20)
    r.flow(0)
    in_flight = 0
    for f in c.nothing(0.3, TRANSFER): in_flight += 1; r.count += 1; s.in_id += 1
    assert 0 <= in_flight <= 180
    r.flow(300)
    rest = r.many(280 - in_flight)
    assert first[0].body == b"0" and rest[-1].body == b"299", rest[-1]


@each_kind
def priorities_of_consumers(c, s, q, kind):
    middle = s.receiver("/queues/" + q)
    high = s.receiver("/queues/" + q, properties={PRIORITY: Int(2000000000)})
    low = s.receiver("/queues/" + q, properties={PRIORITY: Int(-2000000000)})
    middle.flow(1); high.flow(2); low.flow(1)
    fill(s, q, 5)
    got = {}
    for _ in range(4): f = s.expect(TRANSFER); got[sections(f.payload)[-1].value] = f[0]
    assert got == {b"m0": high.handle, b"m1": high.handle, b"m2": middle.handle, b"m3": low.handle}, got
    assert c.nothing(0.1, TRANSFER) == []


@test
def a_single_one_by_priority():
    declare("a", "quorum", x_single_active_consumer=True)
    c = client()
    s, s2 = c.session(), c.session(1)
    fill(s, "a", 6)
    P = {PRIORITY: Int(1)}
    r1 = s.receiver("/queues/a", 1)
    m = r1.get()
    r2 = s.receiver("/queues/a", 1, properties=P)
    assert c.nothing(0.1, TRANSFER) == []
    r1.accept(m)
    m = r2.get(); assert m.body == b"m1"
    r2.accept(m)
    r3 = s2.receiver("/queues/a", properties=P)
    r4, r5 = s.receiver("/queues/a", properties=P), s.receiver("/queues/a", properties=P)
    r4.flow(1); r5.flow(2)
    time.sleep(0.2)
    r2.detach()   # (then the one with the most credit of the highest)
    a, b = r5.many(2); assert bodies([a, b]) == ["m2", "m3"]
    r5.accept(a, b)
    r1.flow(1)
    r5.detach()
    m = r4.get(); assert m.body == b"m4"
    r4.accept(m)
    r3.detach(); r4.detach()
    assert r1.get().body == b"m5"
    c.close()
    delete("a")


def actives(s, wanted):
    """These links are told, in any order, whether they are the active one."""
    while wanted:
        f = s.expect(FLOW)
        if f[10] and "rabbitmq:active" in f[10]:
            assert wanted.pop(f[4]) == f[10]["rabbitmq:active"], (f, wanted)


@test
def a_single_one_is_told_so():
    declare("a", "quorum", x_single_active_consumer=True)
    c = client()
    s = c.session()
    r1 = s.receiver("/queues/a", 1); actives(s, {r1.handle: True})
    r2 = s.receiver("/queues/a", 1, properties={PRIORITY: Int(-1)}); actives(s, {r2.handle: False})
    fill(s, "a", 3)
    m = r1.get(); r1.accept(m)
    r3 = s.receiver("/queues/a", 1, properties={PRIORITY: Int(10)}); actives(s, {r3.handle: True, r1.handle: False})
    m = r3.get(); assert m.body == b"m1"
    r3.accept(m)
    r3.detach(); actives(s, {r1.handle: True})
    r1.flow(1); assert r1.get().body == b"m2"
    c.close()
    delete("a")


@each_kind
def draining_a_single_one(c, s, q, kind):
    delete(q)
    declare(q, kind, x_single_active_consumer=True)
    a, b = s.receiver("/queues/" + q), s.receiver("/queues/" + q)
    def drained(r, credit):
        while True:   # (what tells that a link is the active one now is a flow as well)
            f = s.expect(FLOW)
            if f[4] == r.handle and f[8] and f[5] == credit: break
        assert f[6] == 0, f
    a.flow(100, drain=True); b.flow(100, drain=True)
    drained(a, 100); drained(b, 100)
    fill(s, q, 2)
    assert c.nothing(0.1, TRANSFER) == []
    a.count, b.count = 100, 100
    a.flow(200, drain=True); b.flow(200, drain=True)
    ms = a.many(2); assert bodies(ms) == ["m0", "m1"]
    a.accept(ms[0], ms[1])
    drained(a, 300); drained(b, 300)
    b.count = 300
    a.detach()
    fill(s, q, 1)
    b.flow(300, drain=True)
    assert b.get().body == b"m0"
    drained(b, 600)


@test
def detaching_drops_the_head():
    declare("a", "classic", x_max_length=1, x_overflow="drop-head", x_dead_letter_exchange="", x_dead_letter_routing_key="b")
    declare("b")
    c = client()
    s = c.session()
    fill(s, "a", 1)
    r = s.receiver("/queues/a", 1); r.get()
    fill(s, "a", 1, prefix="n")
    r.detach()
    until(lambda: (ready("a"), ready("b")), (1, 1))
    assert s.receiver("/queues/b", 1).get().body == b"m0"
    c.close()
    delete("a", "b")


@each_kind
def detaching_with_a_shut_window(c, s, q, kind):
    """What waits for the window goes back too; the other consumer had every second one."""
    s0 = c.session(1, window=1)
    r0 = s0.receiver("/queues/" + q, 50)
    time.sleep(0.1)
    s1 = c.session(2)
    r1 = s1.receiver("/queues/" + q, 40)
    time.sleep(0.1)
    fill(s, q, 6)
    assert r0.get().body == b"m0" and bodies(r1.many(3)) == ["m1", "m3", "m5"]
    r0.detach()
    ms = r1.many(3); assert bodies(ms) == ["m0", "m2", "m4"], bodies(ms)
    r1.accept(ms[0].id - 3, ms[2])
    r1.detach()
    until(lambda: ready(q), 0)


@each_kind
def the_order_of_a_message_and_what_ends_the_drain(c, s, q, kind):
    s = c.session(1, window=1)
    s.window = 0
    s.flow()
    fill(s, q, 1)
    r = s.receiver("/queues/" + q)
    r.flow(2, drain=True)
    assert c.nothing(0.3, TRANSFER) == []
    s.window = 5
    s.flow()
    c.frames.clear()
    kinds = []
    while len(kinds) < 2:
        f = c.frame()
        if f.code == TRANSFER or f.code == FLOW and f[4] == r.handle: kinds.append(f.code)
    assert kinds == [TRANSFER, FLOW], kinds
    # a link that is gone gets nothing when the window opens
    s.window, s.in_id = 0, 1
    s.flow()
    fill(s, q, 1)
    r = s.receiver("/queues/" + q, 1)
    r.detach()
    s.window = 5
    s.flow()
    assert c.nothing(0.3, TRANSFER) == []


@each_kind
def a_shut_window_leaves_the_queue_alone(c, s, q, kind):
    """The session does not take all of it in advance."""
    l = s.sender("/queues/" + q)
    for i in range(5000): l.put(str(i), settled=True)
    until(lambda: ready(q), 5000, 20)
    s = c.session(1, window=1)
    s.window = 0
    s.flow()
    r = s.receiver("/queues/" + q, 5000, settled=True)
    time.sleep(0.3)
    assert ready(q) > 0
    s.window = 100
    n = 0
    while n < 5000:
        s.flow()
        n += len(r.many(min(100, 5000 - n)))


@each_kind
def frames_are_what_a_window_counts(c, s, q, kind):
    c = client(frame_max=1024)
    s = c.session(window=3)
    l = s.sender("/queues/" + q)
    for i in range(10): assert l.go("%d" % i + "x" * 2500).descriptor == ACCEPTED
    r = s.receiver("/queues/" + q, 50, settled=True)
    m = r.get(); assert m.body.startswith(b"0x") and m.frames == 3, m.frames
    s.in_id += 2
    assert c.nothing(0.1, TRANSFER) == []
    s.window = 1000
    s.in_id = 3
    s.flow()
    ms = r.many(9); assert ms[-1].body.startswith(b"9x")
    c.close()


@each_kind
def dispositions_beyond_what_there_is(c, s, q, kind):
    """A range may name what is settled already, or never was."""
    fill(s, q, 10)
    r = s.receiver("/queues/" + q, 9)
    ms = r.many(9)
    def left(n):
        def count():
            out = ctl("list_queues", "-q", "name", "messages")
            return [int(x.split()[1]) for x in out.splitlines() if x.split()[:1] == [q]]
        until(count, [n])
    i = [m.id for m in ms]
    r.accept(i[7], i[8] + 2); left(8)
    r.accept(i[3], i[5]); left(5)
    r.accept(i[1], i[6]); left(2)
    r.flow(1); last = r.get()
    r.accept(i[0], last.id + 1); left(0)
    r.accept(i[0], i[0]); r.accept(i[0], i[5]); left(0)


@each_kind
def releasing_several(c, s, q, kind):
    fill(s, q, 4)
    r = s.receiver("/queues/" + q, 4)
    a, b, d, e = r.many(4)
    r.settle(b, D(RELEASED, []), d)
    until(lambda: ready(q), 2)
    r.flow(2)
    b2, d2 = r.many(2); assert bodies([b2, d2]) == ["m1", "m2"]
    r.accept(e, d2); r.accept(a)
    r.detach()
    until(lambda: ready(q), 0)


@each_kind
def rejecting_several(c, s, q, kind):
    delete(q)
    declare(q, kind, x_dead_letter_exchange="", x_dead_letter_routing_key="dead")
    declare("dead", kind)
    fill(s, q, 100)
    r = s.receiver("/queues/" + q, 100)
    ms = r.many(100)
    r.accept(ms[1])
    r.settle(ms[2], D(REJECTED, []), ms[4])
    r.settle(ms[0], D(REJECTED, []), ms[99])
    until(lambda: ready("dead"), 99)
    dead = s.receiver("/queues/dead", 100).many(99)
    assert bodies(dead) == ["m%d" % i for i in (2, 3, 4, 0, *range(5, 100))], bodies(dead)
    delete("dead")


@three_kinds
def credit_that_is_there_before(c, s, q, filter):
    r = s.receiver("/queues/" + q, 5000, settled=True, filter=filter)
    c2 = client()
    l = c2.session().sender("/queues/" + q)
    for n in (10, 2990, 1999):
        for _ in range(n): l.put("x", settled=True)
        for i in range(n):
            r.get()
            if s.in_id % 1000 == 0: s.flow()
    l.put("x", settled=True); l.put("x", settled=True)
    assert len(c.nothing(0.5, TRANSFER)) == 1
    c2.close()


@three_kinds
def how_many_there_are(c, s, q, filter):
    fill(s, q, 4)
    r = s.receiver("/queues/" + q, filter=filter)
    def available(credit, take, **kw):
        r.flow(credit, **kw)
        r.many(take)
        while True:
            f = s.expect(FLOW)
            if f[4] == r.handle: return f[7]
    assert available(1, 1, echo=True) in (3, 4)
    assert available(99, 3, drain=True) == 0


@three_kinds
def durable_or_not(c, s, q, filter):
    l = s.sender("/queues/" + q)
    for m in (message("a", header=[True]), message("b", header=[False]), message("c")): assert l.go("", message=m).descriptor == ACCEPTED
    ms = s.receiver("/queues/" + q, 3, filter=filter).many(3)
    assert [bool(m.section(HEADER)[0]) for m in ms] == [True, False, False], [m.sections for m in ms]


@test
def several_queues_answer_as_one():
    names = ["a", "b", "d"]
    conn, ch = amqp()
    for n in names: declare(n, "quorum" if n == "b" else None); ch.queue_bind(n, "amq.fanout")
    c = client()
    s = c.session()
    l = s.sender("/exchanges/amq.fanout")
    for i in range(1, 32): l.put(str(i), settled=i % 3 == 0)
    l.settled(21)
    for n in names: until(lambda: ready(n), 31)
    for n in names: ch.queue_delete(n)
    assert l.go("x").descriptor == RELEASED
    conn.close()
    c.close()


@test
def histories():
    """What `modified` adds is kept by dead letters, compound values too."""
    declare("q1", "quorum", x_dead_letter_exchange="", x_dead_letter_routing_key="q2")
    declare("q2", "quorum", x_dead_letter_exchange="", x_dead_letter_routing_key="q1")
    c = client()
    s = c.session()
    fill(s, "q1", 1)
    r1, r2 = s.receiver("/queues/q1", 1), s.receiver("/queues/q2", 1)
    names = [Sym("x-opt-history-" + n) for n in ("list", "map", "array")]
    m = r1.get()
    r1.settle(m, D(MODIFIED, [True, True, dict(zip(names, [["l1"], {Sym("k1"): Byte(-1)}, Arr(["a1"], 0xb1)]))]))
    m = r2.get()
    h, a = m.section(HEADER), m.section(ANNOTATIONS)
    assert h[4] == 1 and not h[3] and [a[n] for n in names] == [["l1"], {"k1": -1}, ["a1"]], m.sections
    r2.settle(m, D(MODIFIED, [True, True, dict(zip(names, [[Int(-99), "l1"], {Sym("k2"): Sym("v2"), Sym("k1"): Byte(-1)}, Arr(["a2",
        "a1"], 0xb1)]),
        **{Sym("x-other"): Long(-99)})]))
    r1.flow(1)
    m = r1.get()
    h, a = m.section(HEADER), m.section(ANNOTATIONS)
    assert h[4] == 2 and [a[n] for n in names] == [[-99, "l1"], {"k2": "v2", "k1": -1}, ["a2", "a1"]] and a["x-other"] == -99, m.sections
    c.close()
    delete("q1", "q2")


@test
def dead_letters_by_annotations():
    """A headers exchange sees what `modified` wrote."""
    conn, ch = amqp()
    ch.exchange_declare("fruits", "headers", arguments={"alternate-exchange": "others"})
    ch.exchange_declare("others", "fanout")
    for n, kind in (("apples", "classic"), ("bananas", "quorum"), ("trash", "classic")): declare(n, kind)
    for n in "apple", "banana": ch.queue_bind(n + "s", "fruits", "", {"x-fruit": n, "x-match": "any-with-x"})
    ch.queue_bind("trash", "others")
    declare("source", "quorum", x_overflow="reject-publish", x_dead_letter_strategy="at-least-once", x_dead_letter_exchange="fruits")
    c = client()
    s = c.session()
    l = s.sender("/queues/source")
    apple = {Sym("x-fruit"): "apple"}
    for i in range(5): assert l.go("", message=message("m%d" % i, annotations=apple if i in (2, 3) else None)).descriptor == ACCEPTED
    r = s.receiver("/queues/source")
    for body, failed, marks, to in ((b"m0", True, "banana", "bananas"), (b"m1", True, "apple", "apples"), (b"m2", False, None, "apples"),
                                    (b"m3", False, "banana", "bananas"), (b"m4", False, "strawberry", "trash")):
        r.flow(1)
        m = r.get(); assert m.body == body
        r.settle(m, D(MODIFIED, [failed, True, {Sym("x-fruit"): marks} if marks else {}]))
        o = s.receiver("/queues/" + to, 1)
        m = o.get()
        h = m.section(HEADER)
        assert m.body == body and (h[4] or 0) == int(failed) and not h[3], m.sections
        o.accept(m)
        o.detach()
    c.close()
    for n in "apples", "bananas", "trash", "source": ch.queue_delete(n)
    for n in "fruits", "others": ch.exchange_delete(n)
    conn.close()


@test
def a_circle_of_dead_letters():
    declare("q1", "quorum", x_message_ttl=20, x_overflow="reject-publish", x_dead_letter_strategy="at-least-once",
        x_dead_letter_exchange="", x_dead_letter_routing_key="q2")
    declare("q2", "quorum", x_dead_letter_exchange="", x_dead_letter_routing_key="q3")
    declare("q3", "quorum", x_message_ttl=20, x_dead_letter_exchange="", x_dead_letter_routing_key="q1")
    c = client()
    s = c.session()
    r = s.receiver("/queues/q2", 1)
    assert s.sender("/queues/q1").go("x").descriptor == ACCEPTED
    m = r.get(); assert not m.section(HEADER)[4], m.sections
    r.settle(m, D(REJECTED, [])); r.flow(1)
    m = r.get(); assert m.section(HEADER)[4] == 1 and not m.section(HEADER)[3]
    r.settle(m, D(MODIFIED, [True, True, {Sym("x-opt-thekey"): "val"}])); r.flow(1)
    m = r.get(); assert m.section(HEADER)[4] == 2
    a = m.section(ANNOTATIONS)
    for k, v in (("x-opt-thekey", "val"), ("x-first-death-queue", "q1"), ("x-first-death-reason", "expired"), ("x-last-death-queue", "q1")):
        assert a[k] == v, a
    d = [[x[k] for k in ("queue", "reason", "count", "exchange", "routing-keys")] for x in a["x-opt-deaths"]]
    assert d == [["q1", "expired", 3, "", ["q1"]], ["q3", "expired", 2, "", ["q3"]], ["q2", "rejected", 2, "", ["q2"]]], d
    c.close()
    delete("q1", "q2", "q3")


@each_kind
def too_slow(c, s, q, kind):
    """What took too long is released, and the link goes on; by the link's property. (Classic queues have no such limit.)"""
    if kind == "classic": return
    fill(s, q, 3)
    r = s.receiver("/queues/" + q, 2, properties={Sym("rabbitmq:consumer-timeout"): UInt(1000)})
    a, b = r.many(2)
    ids = []
    while len(ids) < 2:
        d = s.expect(DISPOSITION, timeout=10)
        assert d[0] == SENDER and d[4].descriptor == RELEASED, d
        ids += range(d[1], (d[1] if d[2] is None else d[2]) + 1)
        if not d[3]: r.settle(d[1], D(RELEASED, []), d[2])
    assert ids == [a.id, b.id], ids
    r.flow(3)
    a, b, d = r.many(3)
    assert bodies([a, b, d]) == ["m0", "m1", "m2"], bodies([a, b, d])
    assert not a.section(HEADER)[4] and not a.section(HEADER)[3] and a.section(ANNOTATIONS)["x-acquired-count"] == 1, a.sections
    r.accept(a, d)


@test
def a_dynamic_target_with_a_long_name():
    c = client(container="my-container")
    s = c.session()
    def attach(name): return s.sender(None, name=name, target=D(TARGET, [None, None, None, None, True, None, Arr(["temporary-queue"])]))
    l = attach("my/sender")
    at = l.attach[6][0]
    assert at.startswith("/queues/amq.dyn-my-container-my%2Fsender-"), at
    assert l.go("m1").descriptor == ACCEPTED and s.receiver(at, 1).get().body == b"m1"
    l = attach("z" * 200)
    at = l.attach[6][0]
    assert at.startswith("/queues/amq.dyn.gen-"), at
    assert l.go("m1").descriptor == ACCEPTED
    r = s.receiver(at, 1); assert r.get().body == b"m1"
    l.detach()
    f = s.expect(DETACH); assert f[0] == r.handle and f[2][0] == "amqp:resource-deleted", f
    c.close()
    until(lambda: ctl("list_queues", "-q", "name").split()[1:], [])


@test
def names_that_are_no_text():
    c = client()
    ask = Management(c.session())
    for to, body in (("/queues/%FF", {}), ("/exchanges/%FF", {"type": "direct"})):
        code, why = ask("PUT", to, body)
        assert code == 400, (code, why)
    c.close()


# ---- queues that go, limits, what is counted and traced

@three_kinds
def a_queue_goes_under_its_links(c, s, q, all):
    r, l = s.receiver("/queues/" + q, 5, filter=all), s.sender("/queues/" + q)
    assert l.go("body").descriptor == ACCEPTED and r.get().body == b"body"
    delete(q)
    gone = {}
    for _ in range(2):
        f = s.expect(DETACH)
        gone[f[0]] = f[2][0]
    assert gone == {l.handle: "amqp:resource-deleted", r.handle: "amqp:resource-deleted"}, gone
    declare(q)
    assert s.sender("/queues/" + q).go("again").descriptor == ACCEPTED


@contextlib.contextmanager
def node(config, **kw):
    b = Broker(os.path.join(sys.argv[-1], "amqp10-other.log"), config=config, **kw)
    was, base.B = base.B, b
    try: yield b
    finally:
        base.B = was
        b.stop()


@test
def one_session_one_link():
    with node("session_max_per_connection = 1\nlink_max_per_session = 1\n"):
        c = client()
        s = c.session()
        s.sender("/exchanges/amq.direct/k1")
        try: s.sender("/exchanges/amq.direct/k2", handle=1)
        except Refused as e: assert e.condition == "amqp:connection:framing-error", e
        c.drop()
        c = client()
        c.session()
        c.send(BEGIN, [None, UInt(0), UInt(10), UInt(10)], channel=1)
        f = c.expect(CLOSE)
        assert f[0].value[:2] == ["amqp:connection:framing-error", "channel number (1) exceeds maximum channel number (0)"], f


@test
def clients_that_say_nothing():
    with node("handshake_timeout = 200\nheartbeat = 1\n") as b:
        at = time.time()
        k = socket.create_connection(("127.0.0.1", b.port))
        k.settimeout(5)
        assert k.recv(1) == b"" and time.time() - at < 3
        k.close()
        c = client()
        f = c.expect(CLOSE, timeout=15)
        assert f[0].value[:2] == ["amqp:resource-limit-exceeded", "no frame received from client within idle timeout threshold"], f
        c.drop()


@test
def names_of_dynamic_targets():
    c = client(container="my-container")
    s = c.session()
    own = lambda: D(TARGET, [None, None, None, None, True, None, Arr(["temporary-queue"])])
    for name, start in (("my/sender", "/queues/amq.dyn-my-container-my%2Fsender-"), ("z" * 200, "/queues/amq.dyn.gen-")):
        l = s.sender(None, target=own(), name=name)
        address = l.attach[6][0]
        assert address.startswith(start), address
        assert l.go("m1").descriptor == ACCEPTED
        r = s.receiver(address, 1)
        m = r.get(); assert m.body == b"m1"; r.accept(m)
        l.detach()
        f = s.expect(DETACH, timeout=8)
        assert f[0] == r.handle and f[2][0] == "amqp:resource-deleted", f
    c.close()


@test
def asking_with_a_dynamic_source():
    declare("asks")
    a, b = client(container="rpc-client"), client()
    s, t = a.session(), b.session()
    own = D(SOURCE, [None, None, None, None, True, None, None, None, None, None, Arr(["temporary-queue"])])
    back = s.receiver(None, 5, source=own, name="receiver🥕")
    assert back.address.startswith("/queues/amq.dyn-rpc-client-receiver%F0%9F%A5%95-"), back.address
    asks, answers = t.receiver("/queues/asks", 5), t.sender(None)
    assert s.sender("/queues/asks").go("", message=message("hello", properties=[None, None, None, None,
        back.address])).descriptor == ACCEPTED
    m = asks.get()
    to = m.section(PROPERTIES)[4]
    assert answers.go("", message=message(m.body.decode().upper(), properties=[None, None, to])).descriptor == ACCEPTED
    asks.accept(m)
    m = back.get(); assert m.body == b"HELLO"; back.accept(m)
    a.close(); b.close()
    delete("asks")


@test
def more_keys_that_are_wrong():
    """A sender with an address loses its link, one without only its message."""
    declare("a"); declare("b")
    k, ch = amqp()
    ch.queue_bind("a", "amq.direct", "key 1"); ch.queue_bind("b", "amq.direct", "key 2")
    k.close()
    c = client(); s = c.session()
    marked = lambda v: message("x", annotations={Sym("x-cc"): v})
    l = s.sender("/exchanges/amq.direct")
    assert l.go("", message=marked(["key 1", "key 2"])).descriptor == ACCEPTED
    assert ready("a") == 1 and ready("b") == 1
    for bad, text in ((Arr(["🗝️-2"], 0xb1), '{array,utf8,[{utf8,<<"🗝️-2'), ([Sym("key-3")], '{list,[{symbol,<<"key-3">>}]}')):
        l = s.sender("/exchanges/amq.direct/key-1")
        l.put("", message=marked(bad))
        f = s.expect(DETACH)
        assert f[2][0] == "amqp:invalid-field" and f[2][1].startswith("bad value for 'x-cc' message-annotation: " + text), f
    l = c.session(1).sender(None)
    got = l.go("", message=message("x", annotations={Sym("x-cc"): [Sym("a")]}, properties=[None, None, "/queues/b"]))
    assert got.descriptor == REJECTED and got[0][0] == "amqp:invalid-field", got
    assert ready("b") == 1
    c.close()
    delete("a", "b")


@test
def traced():
    for kind in "classic", "quorum", "stream":
        declare("q", kind); declare("traces")
        k, ch = amqp()
        ch.queue_bind("traces", "amq.rabbitmq.trace", "#"); ch.queue_bind("q", "amq.direct", "my key")
        c = client()
        s = c.session()
        ctl("trace_on")
        t = c.session(1)
        r = t.receiver("/queues/q", 5, filter=FIRST if kind == "stream" else None)
        l = s.sender("/exchanges/amq.direct/my key".replace(" ", "%20"))
        m = message("my payload", annotations={Sym("x-cc"): ["my CC key"]}, properties=[None, None, None, None, None, "my correlation 👀"])
        assert l.go("", message=m).descriptor == ACCEPTED
        assert r.get().body == b"my payload"
        got = {}
        def more():
            m, p, b = ch.basic_get("traces", auto_ack=True)
            if m: got[m.routing_key] = (p.headers, b)
            return len(got)
        until(more, 2)
        for key, channel in (("publish.amq.direct", 0), ("deliver.q", 1)):
            h, b = got[key]
            assert b == b"my payload" and h["exchange_name"] == "amq.direct" and h["routing_keys"] == ["my key", "my CC key"], h
            assert h["connection"].startswith("127.0.0.1:") and h["node"] == "rabbit@localhost" and h["vhost"] == "/", h
            assert h["channel"] == channel and h["user"] == "guest", h
            assert h["properties"]["correlation_id"] == "my correlation 👀", h
        assert got["publish.amq.direct"][0]["routed_queues"] == ["q"] and got["deliver.q"][0]["redelivered"] == 0, got
        ctl("trace_off")
        assert l.go("2").descriptor == ACCEPTED and r.get().body == b"2"
        assert ch.basic_get("traces")[0] is None
        k.close(); c.close()
        delete("q", "traces")


@test
def counted():
    port = free_port()
    with node("prometheus.tcp.port = %d\n" % port, plugins=["rabbitmq_prometheus"]):
        def now(kind=None):
            text = urllib.request.urlopen("http://127.0.0.1:%d/metrics" % port).read().decode()
            want = 'protocol="amqp10"' + (',queue_type="rabbit_%s_queue"' % kind if kind else "")
            return {m[0]: int(float(m[2])) for m in re.findall(r"^rabbitmq_global_(\w+)\{(.*)\} (\S+)$", text, re.M) if m[1] == want}
        def grew(a, b): return {k: b[k] - a.get(k, 0) for k in b if b[k] != a.get(k, 0)}
        def grown(a, want, kind=None): until(lambda: grew(a, now(kind)), want, 10)
        declare("c"); declare("q", "quorum")
        none, nc, nq = now(), now("classic"), now("quorum")
        c = client(); s = c.session()
        lc, lq = s.sender("/queues/c"), s.sender("/queues/q")
        rc, rq = s.receiver("/queues/c", 9, settled=True), s.receiver("/queues/q", 9)
        lc.put("m0", settled=True)
        assert lq.go("m1").descriptor == ACCEPTED
        assert rc.get().body == b"m0"
        rq.accept(rq.get())
        grown(none, dict(publishers=2, consumers=2, messages_received_total=2, messages_received_confirm_total=1,
            messages_confirmed_total=1,
                         messages_routed_total=2))
        grown(nc, dict(messages_delivered_total=1), "classic")
        grown(nq, dict(messages_delivered_total=1, messages_acknowledged_total=1), "quorum")
        assert lq.go("m2").descriptor == ACCEPTED
        rq.settle(rq.get(), D(RELEASED, []))
        assert rq.get().body == b"m2"
        grown(nq, dict(messages_delivered_total=3, messages_acknowledged_total=1, messages_redelivered_total=1), "quorum")
        l = s.sender("/exchanges/amq.direct/none")
        l.put("lost", settled=True)
        assert l.go("back").descriptor == RELEASED
        until(lambda: [now()["messages_unroutable_%s_total" % k] for k in ("dropped", "returned")], [1, 1], 10)
        c.close()
        until(lambda: (now()["publishers"], now()["consumers"]), (0, 0), 10)


if __name__ == "__main__": base.main()
