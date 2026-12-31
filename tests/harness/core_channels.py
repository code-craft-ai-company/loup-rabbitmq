#!/usr/bin/env python3
"""The cases of upstream's suites of the core about channels, exchanges and policies, by AMQP 0-9-1: message_size_limit,
confirms_rejects, amqpl_consumer_ack, transactions, consumer_timeout, channel, priority_queue, bindings, exchanges, policy,
passive_declare_permission, topic_permission, per_vhost_queue_limit, direct_reply_to_amqpl.
Needs `pip install pika`; run tools/build.sh first. Usage: core_channels.py all|<test>[:<kind>],… [LOGDIR]"""
import json, os, socket, struct, sys, time
import pika
from pika.exceptions import NackError
import core_queues as core
from broker import Broker
from core_queues import CLASSIC, KINDS, QUORUM, Consumer, Queue, refused, tool, until
from raw_client import Raw

TESTS = []
REPLIES = "amq.rabbitmq.reply-to"


def test(*kinds):
    def add(f):
        TESTS.extend((f, k) for k in kinds or [""])
        return f
    return add


both = test("classic", "quorum")


def connect(vhost="/", user="guest", port=None, **more):
    login = pika.PlainCredentials(user, user)
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port or core.B.port, vhost, login, **more))


def listed(what, *columns, vhost="/"):
    out = tool("list_" + what, "-p", vhost, *columns, "--formatter", "json")
    return json.loads(out[out.index("["):])


def bindings(vhost="/"): return sorted((b["source_name"], b["destination_name"], b["routing_key"]) for b in listed("bindings", vhost=vhost))
def bodies(q): return [b.decode() for b in iter(lambda: q.ch.basic_get(q.name, auto_ack=True)[2], None)]


def policy(name, pattern, definition, to="queues", operator=False):
    tool("set_operator_policy" if operator else "set_policy", "--apply-to", to, name, pattern, json.dumps(definition))


def unpolicy(*names, operator=False):
    for n in names: tool("clear_operator_policy" if operator else "clear_policy", n)


# ---- message_size_limit_SUITE

class Hand(Raw):
    """A connection of which every frame is written by hand."""
    def __init__(self, table=b""):
        super().__init__(socket.create_connection(("127.0.0.1", core.B.port)), table=table)
        self.s.settimeout(20)

    def raw(self, kind, channel, body): self.s.sendall(struct.pack(">BHI", kind, channel, len(body)) + body + b"\xce")

    def announce(self, size, channel=1):
        self.method_out(channel, 60, 40, b"\0\0" + self.short(b"") + self.short(b"none") + b"\0")
        self.raw(2, channel, struct.pack(">HHQH", 60, 0, size, 0))

    def closed(self, code, method=(20, 40)):
        m = self.method()
        assert m[:2] == method and struct.unpack(">H", m[2][:2])[0] == code, m
        return m[2][3:3 + m[2][2]].decode()

    def second_channel(self):
        self.method_out(2, 20, 10, b"\0")
        assert self.method()[:2] == (20, 11)


@test()
def default_max_message_size(_):
    ch = core.C.channel()
    ch.basic_publish("", "none", b"_" * (15 << 20))
    ch.basic_publish("", "none", b"HI")
    ch.basic_qos(prefetch_count=1)
    text = refused(406, lambda: (ch.basic_publish("", "none", b"_" * (20 << 20)), ch.basic_qos(prefetch_count=1)))
    assert text == "PRECONDITION_FAILED - message size 20971520 is larger than configured max size 16777216", text


@test()
def too_large_a_message_is_refused_at_its_header(_):
    """And its body, which comes nonetheless, is passed over."""
    h, size = Hand(), 64 << 20
    h.announce(size)
    part = b"x" * 65536
    h.raw(3, 1, part)
    h.closed(406)
    for _ in range(size // len(part) - 1): h.raw(3, 1, part)
    h.method_out(1, 20, 41, b"")
    h.second_channel()


@test()
def a_body_on_a_closing_channel(_):
    h = Hand()
    h.method_out(1, 50, 10, b"\0\0" + h.short(b"no-such-queue") + b"\x01" + b"\0\0\0\0")
    h.closed(404)
    h.announce(17 << 20)
    for _ in range(17 << 4): h.raw(3, 1, b"x" * 65536)
    h.method_out(1, 20, 40, b"\0\xc8" + h.short(b"") + b"\0\0\0\0")
    m = h.method()
    assert m[:2] == (20, 41), m
    h.method_out(1, 20, 41, b"")
    h.second_channel()


@test()
def an_empty_body_frame(_):
    h = Hand()
    h.announce(10)
    h.raw(3, 1, b"x")
    h.raw(3, 1, b"")
    h.closed(501, (10, 50))


# ---- confirms_rejects_SUITE

@test("reject-publish", "reject-publish-dlx")
def confirms_come_in_order(overflow):
    """While another one takes messages out, so that some are refused and some are not, no answer goes back behind a multiple one."""
    q, n = Queue(CLASSIC, x_max_length=12, x_overflow=overflow), 30000
    h = Hand()
    h.method_out(1, 85, 10, b"\0")
    assert h.method()[:2] == (85, 11)
    args = b"\0\0" + h.short(b"") + h.short(q.name.encode()) + b"\0"
    one = b"".join(struct.pack(">BHI", kind, 1, len(b)) + b + b"\xce" for kind, b in (
        (1, struct.pack(">HH", 60, 40) + args), (2, struct.pack(">HHQH", 60, 0, 2, 0)), (3, b"HI")))
    settled, last, kinds = 0, 0, set()
    for i in range(0, n, 25):
        h.s.sendall(one * 25)
        q.ch.basic_get(q.name, auto_ack=True)
        while last < n and (i + 25 == n or last < i - 500):
            c, m, rest = h.method()
            assert c == 60 and m in (80, 120), (c, m)
            tag, multiple = struct.unpack(">Q", rest[:8])[0], rest[8] & 1
            assert tag > settled, (tag, "after all up to", settled)
            kinds.add(m)
            if multiple: settled = tag
            last = max(last, tag)
    assert kinds == {80, 120}, kinds


@test("reject-publish", "reject-publish-dlx")
def a_policy_that_resets_to_the_default(overflow):
    q = Queue(CLASSIC, name="resets_" + overflow)
    q.ch.confirm_delivery()
    policy("resets", "^resets_", {"max-length": 2, "overflow": overflow})
    q.publish("HI", "HI")
    q.has(2, 2, 0)
    def fails():
        try: q.publish("HI-rejected")
        except NackError: return True
    assert fails()
    policy("resets", "^resets_", {"max-length": 2})
    q.publish("HI-not-rejected")
    q.has(2, 2, 0)
    assert bodies(q) == ["HI", "HI-not-rejected"]
    unpolicy("resets")


# ---- amqpl_consumer_ack_SUITE

@both
def requeue_one_channel(kind):
    q = Queue(KINDS[kind])
    c = Consumer(q)
    q.publish("1", "2", "3", "4")
    tags = [c.next(str(i)) for i in range(1, 5)]
    q.has(4, 0, 4)
    q.nack(tags[2], True, True)
    again = [c.next(str(i), True) for i in range(1, 4)]
    q.has(4, 0, 4)
    q.ack(again[-1], True)
    q.has(0, 0, 0)


@both
def requeue_two_channels(kind):
    q = Queue(KINDS[kind])
    a, b = Consumer(q), Consumer(q, core.C.channel())
    q.publish("1", "2", "3", "4")
    a.next("1"); b.next("2"); a.next("3"); b.next("4")
    q.has(4, 0, 4)
    q.ch.close()
    b.next("1", True)
    q.ch = b.ch
    tag = b.next("3", True)
    q.has(4, 0, 4)
    q.ack(tag, True)
    q.has(0, 0, 0)


# ---- transactions_SUITE

@both
def published_visible_after_commit(kind):
    q = Queue(KINDS[kind])
    q.ch.tx_select()
    q.publish("msg")
    time.sleep(0.3)
    q.get()
    q.ch.tx_commit()
    q.get("msg", ack=True)
    q.ch.tx_commit()


@test()
def return_after_commit(_):
    ch, came = core.C.channel(), []
    ch.add_on_return_callback(lambda *a: came.append(a[1].reply_code))
    ch.tx_select()
    ch.basic_publish("", "nowhere", b"msg", mandatory=True)
    core.C.process_data_events(0.5)
    assert not came, came
    ch.tx_commit()
    until(lambda: core.C.process_data_events(0) or came, "the return")
    assert came == [312], came


@test()
def tx_message_max_closes_channel(_):
    q = Queue()
    q.ch.tx_select()
    q.publish("msg", "msg", "msg")
    q.ch.basic_qos(prefetch_count=1)
    refused(406, lambda: (q.publish("one too many"), q.ch.basic_qos(prefetch_count=1)))
    assert listed("queues", "messages", "name")[-1]["messages"] == 0


# ---- consumer_timeout_SUITE

def consumers(q): return [c for c in listed("consumers") if c["queue_name"] == q.name]
def channels_consuming(): return sum(c["consumer_count"] for c in json_channels())


def json_channels():
    out = tool("list_channels", "consumer_count", "--formatter", "json")
    return json.loads(out[out.index("["):])


def slow_queue(how):
    """A queue whose consumers have two seconds, by its own argument or by a policy."""
    if how == "policy":
        policy("slow", "^slow_", {"consumer-timeout": 2000}, "quorum_queues")
        return Queue(QUORUM, name="slow_%d" % time.time_ns())
    return Queue(QUORUM, x_consumer_timeout=2000)


slow = test("argument", "policy")


def capable(): return b"\x0ccapabilitiesF" + struct.pack(">I", 25) + b"\x16consumer_cancel_notifyt\x01"


class HandConsumer(Hand):
    """One that can be told of its end, and answers that only if the test does."""
    def __init__(self, q, table=None):
        super().__init__(capable() if table is None else table)
        self.method_out(1, 60, 20, b"\0\0" + self.short(q.name.encode()) + self.short(b"ctag") + b"\0" + b"\0\0\0\0")
        assert self.method()[:2] == (60, 21)

    def delivery(self):
        m = self.method()
        assert m[:2] == (60, 60), m
        self.frame()
        return self.frame()[1]

    def told(self): m = self.method(); assert m == (60, 30, b"\x04ctag\x01"), m
    def agrees(self): self.method_out(1, 60, 31, self.short(b"ctag"))
    def works(self): self.method_out(1, 60, 10, bytes(7)); m = self.method(); assert m[:2] == (60, 11), m


@slow
def a_consumer_that_is_too_slow_is_told(how):
    """The channel goes on; a cancel-ok ends the consumer at once, and the message comes back."""
    q = slow_queue(how)
    q.publish("m1")
    q.has(1, 1, 0)
    h = HandConsumer(q)
    assert h.delivery() == b"m1"
    h.told()
    assert len(consumers(q)) == 1 and channels_consuming() == 1, json_channels()
    h.agrees()
    until(lambda: not consumers(q), "no consumer")
    assert channels_consuming() == 0
    h.method_out(1, 60, 80, struct.pack(">Q", 1) + b"\0")   # (too late)
    h.works()
    q.has(1, 1, 0)
    q.get("m1")


@test()
def a_consumer_goes_when_cancel_ok_never_arrives(_):
    q = slow_queue("argument")
    q.publish("m1")
    h = HandConsumer(q)
    h.delivery(); h.told()
    time.sleep(3)
    assert len(consumers(q)) == 1 and channels_consuming() == 1
    until(lambda: not consumers(q), "no consumer", 15)
    assert channels_consuming() == 0
    h.works()


@test()
def a_client_that_answers_by_itself(_):
    q = slow_queue("argument")
    q.publish("m1")
    c = Consumer(q)
    c.next("m1", False)
    until(lambda: core.C.process_data_events(0) or c.canceled, "basic.cancel")
    until(lambda: core.C.process_data_events(0) or not consumers(q), "no consumer")
    q.ch.basic_qos(prefetch_count=1)


@test()
def too_slow_with_what_came_before_basic_cancel(_):
    q = slow_queue("argument")
    q.publish("m1")
    c = Consumer(q)
    c.next("m1")
    q.ch.basic_cancel(c.tag)
    q.has(1, 0, 1)
    text = refused(406, lambda: (time.sleep(2.5), q.ch.basic_qos(prefetch_count=1)))
    assert "timed out" in text, text
    q.has(1, 1, 0)


@slow
def too_slow_after_basic_get(how):
    q = slow_queue(how)
    q.publish("m1")
    q.get("m1")
    time.sleep(1)
    q.ch.basic_qos(prefetch_count=1)
    text = refused(406, lambda: (core.C.process_data_events(4), q.ch.basic_qos(prefetch_count=1)))
    assert text.startswith("PRECONDITION_FAILED - delivery acknowledgement on channel 1 timed out."), text


@slow
def too_slow_and_not_able_to_be_told(how):
    """A client without consumer_cancel_notify loses its channel, but not its connection."""
    q = slow_queue(how)
    q.publish("m1")
    h = HandConsumer(q, b"")   # (it says no capabilities)
    h.delivery()
    text = h.closed(406)
    assert "timed out" in text, text
    h.method_out(1, 20, 41, b"")
    h.second_channel()
    q.has(1, 1, 0)


@test()
def a_cancel_ok_nobody_asked_for(_):
    q = slow_queue("argument")
    h = HandConsumer(q)
    h.agrees(); h.works()
    assert len(consumers(q)) == 1 and channels_consuming() == 1
    q.ch.queue_delete(q.name)
    h.told(); h.agrees()
    time.sleep(0.5)
    h.works()


@test()
def the_node_may_close_the_channel_instead(_):
    config = "consumer_timeout = 2000\nconsumer_timeout_response = close_channel\n"
    with Broker(core.B.log.name + ".closes", config=config) as b:
        c = connect(port=b.port)
        ch, came = c.channel(), []
        ch.queue_declare("q", durable=True, arguments=QUORUM)
        ch.basic_publish("", "q", b"m1")
        ch.add_on_cancel_callback(lambda *_: came.append("cancel"))
        ch.basic_consume("q", lambda *a: came.append("m1"))
        def step():
            c.process_data_events(0.1)
            ch.basic_qos(prefetch_count=1)
            time.sleep(0.1)
        text = refused(406, lambda: [step() for _ in range(60)])
        assert "timed out" in text and came == ["m1"], (text, came)
        ch = c.channel()
        assert until(lambda: ch.basic_get("q", auto_ack=True)[2], "m1") == b"m1"
        c.close()


@test()
def server_advertises_accept_consumer_cancel_ok(_):
    assert core.C._impl.server_capabilities["accept_consumer_cancel_ok"] is True


# ---- channel_SUITE

@test()
def many_replies_that_are_taken(_):
    h = Hand()
    one = struct.pack(">HHIHB", 60, 10, 0, 0, 0)
    for _ in range(10):
        h.s.sendall((struct.pack(">BHI", 1, 1, len(one)) + one + b"\xce") * 1000)
        for _ in range(1000): assert h.method()[:2] == (60, 11)


@test()
def replies_that_are_never_taken(_):
    """A client that asks and asks and never reads: the broker does not keep all of it in memory."""
    q = Queue(CLASSIC)
    q.publish(*[b"x" * (1 << 20)] * 40)
    q.has(40, 40, 0)
    before = core.B.own_kb()
    h = Hand()
    for _ in range(100): h.method_out(1, 60, 70, b"\0\0" + h.short(q.name.encode()) + b"\1")
    time.sleep(2)
    grown = core.B.own_kb() - before
    assert grown < 64 * 1024, "%d KB" % grown
    h.s.close()
    until(lambda: core.B.own_kb() - before < 20 * 1024, "the memory again")


# ---- priority_queue_SUITE

def level(q, *levels):
    for p in levels: q.publish(str(p), **({} if p is None else {"priority": p}))


@test()
def simple_order(_):
    q = Queue(CLASSIC, x_max_priority=3)
    for ps in ([1, 2, 3] * 3, [2, 3, 1] * 3, [3, 1, 2] * 3):
        level(q, *ps)
        q.get(*"333222111", ack=True); q.get()


@test()
def matching(_):
    """No priority is priority 0, and too high a one is the highest."""
    q = Queue(CLASSIC, x_max_priority=5)
    level(q, None, 0, 5, 10, None)
    q.get("5", "10", "None", "0", "None", ack=True); q.get()


@test()
def purging_many(_):
    q = Queue(CLASSIC, x_max_priority=5)
    for i in range(10000): q.publish("x", priority=i * 7 % 5 + 1)
    q.has(10000, 10000, 0)
    assert q.ch.queue_purge(q.name).method.message_count == 10000
    q.get()


@test()
def straight_through(_):
    q = Queue(CLASSIC, x_max_priority=3)
    for no_ack in (False, True):
        c = Consumer(q, auto_ack=no_ack)
        for p in (1, 2, 3):
            level(q, p)
            tag = c.next(str(p))
            if not no_ack: q.ack(tag)
        q.ch.basic_cancel(c.tag)
    q.get()


@test()
def priorities_out_of_range(_):
    refused(406, Queue, CLASSIC, x_max_priority=3000)
    refused(406, Queue, CLASSIC, x_max_priority=-10)


@test("dropped", "dead-lettered")
def expired_of_every_level(kind):
    q = Queue(CLASSIC, x_max_priority=3, x_message_ttl=1, **({"x_dead_letter_exchange": "amq.fanout"} if kind != "dropped" else {}))
    level(q, *[1, 2, 3] * 3)
    q.has(0, 0, 0)
    q.get()


@test()
def refused_all_at_once(_):
    dead = Queue(CLASSIC)
    q = Queue(CLASSIC, x_max_priority=3, x_dead_letter_exchange="", x_dead_letter_routing_key=dead.name)
    level(q, 1, 2, 3)
    q.nack(q.get("3", "2", "1"), True)
    dead.get("3", "2", "1", ack=True)


@test()
def requeued_all_at_once(_):
    q = Queue(CLASSIC, x_max_priority=3)
    level(q, 1, 2, 3)
    q.nack(q.get("3", "2", "1"), True, True)
    q.get("3", "2", "1", ack=True); q.get()


@test()
def a_limit_drops_the_lowest(_):
    q = Queue(CLASSIC, x_max_priority=3, x_max_length=4)
    level(q, *[1, 2, 3] * 3)
    q.get("2", "1", "1", "1", ack=True); q.get()


@test("reject-publish", "reject-publish-dlx")
def a_limit_refuses_the_new_ones(overflow):
    q = Queue(CLASSIC, x_max_priority=3, x_max_length=4, x_overflow=overflow)
    level(q, *[1, 2, 3] * 3)
    q.get("3", "2", "1", "1", ack=True); q.get()


# ---- bindings_SUITE, exchanges_SUITE

@test()
def bind_unbind_delete(_):
    a, b, ch = Queue(CLASSIC), Queue(CLASSIC), core.C.channel()
    def of(*queues): return [x for x in bindings() if x[1] in queues]
    own = [("", a.name, a.name)]
    assert of(a.name) == own
    ch.queue_bind(a.name, "amq.direct", a.name)
    assert of(a.name) == own + [("amq.direct", a.name, a.name)]
    ch.queue_unbind(a.name, "amq.direct", a.name)
    assert of(a.name) == own
    ch.exchange_declare("bx", "direct", durable=True)
    ch.queue_bind(a.name, "bx", a.name)
    ch.exchange_delete("bx")
    assert of(a.name) == own
    for x in ("amq.direct", "amq.fanout", "amq.headers", "amq.match", "amq.rabbitmq.trace", "amq.topic"):
        for q in (a, b): ch.queue_bind(q.name, x, q.name)
    assert len(of(a.name)) == 7 and len(of(a.name, b.name)) == 14
    ch.queue_bind(b.name, "amq.headers", b.name, {"x-match": "all"})
    ch.queue_bind(b.name, "amq.headers", b.name, {"x-match": "any"})
    assert len(of(b.name)) == 9
    ch.queue_delete(a.name); ch.queue_delete(b.name)
    assert of(a.name, b.name) == []


@test()
def bindings_of_several_vhosts(_):
    cs = {}
    for v in ("vhost1", "vhost2"):
        tool("add_vhost", v); tool("set_permissions", "-p", v, "guest", ".*", ".*", ".*")
        cs[v] = connect(v)
        for q in ("q", "alt"): cs[v].channel().queue_declare(q, durable=True)
    cs["vhost1"].channel().queue_bind("alt", "amq.direct", "alt")
    for q in ("q", "alt"): cs["vhost2"].channel().queue_bind(q, "amq.topic", q)
    assert bindings("vhost1") == [("", "alt", "alt"), ("", "q", "q"), ("amq.direct", "alt", "alt")]
    assert bindings("vhost2") == [("", "alt", "alt"), ("", "q", "q"), ("amq.topic", "alt", "alt"), ("amq.topic", "q", "q")]
    for v, c in cs.items(): c.close(); tool("delete_vhost", v)


@test()
def binding_what_is_not_there(_):
    q = Queue(CLASSIC)
    refused(404, core.C.channel().queue_bind, "no such queue", "amq.direct", "k")
    refused(404, core.C.channel().queue_bind, q.name, "invalid", "k")
    fake = REPLIES + ".fake-encoded-pid.fake-key"
    refused(403, core.C.channel().queue_bind, fake, "amq.direct", "key")
    refused(403, core.C.channel().queue_unbind, fake, "amq.direct", "key")


@test("amq.direct", "amq.fanout")
def bindings_that_differ_in_their_arguments(x):
    q = Queue(CLASSIC)
    q.ch.confirm_delivery()
    q.ch.queue_bind(q.name, x, "some-key", {"app": "app-1"})
    q.ch.queue_bind(q.name, x, "some-key", {"app": "app-2"})
    q.publish("m1", exchange=x, key="some-key")
    q.get("m1", ack=True); q.get()
    q.ch.queue_unbind(q.name, x, "some-key", {"app": "app-1"})
    q.publish("m2", exchange=x, key="some-key")
    q.get("m2", ack=True); q.get()


@test()
def topic_exchange_zero_words(_):
    a, b = Queue(CLASSIC), Queue(CLASSIC)
    for x, q in (("x1", a), ("x2", b)):
        q.ch.exchange_declare(x, "topic", durable=True)
    a.ch.queue_bind(a.name, "x1", "")
    b.ch.queue_bind(b.name, "x2", "#")
    a.publish("m1", exchange="x1", key="")
    a.has(1, 1, 0); b.has(0, 0, 0)
    a.publish("m2", exchange="x2", key="")
    a.has(1, 1, 0); b.has(1, 1, 0)
    a.ch.queue_unbind(a.name, "x1", "")
    a.publish("m3", exchange="x1", key="")
    a.ch.basic_qos(prefetch_count=1)
    a.has(1, 1, 0); b.has(1, 1, 0)
    for q, x in ((a, "x1"), (b, "x2")): q.ch.queue_delete(q.name); q.ch.exchange_delete(x)


@test()
def topic_binding_hash_limit(_):
    q = Queue(CLASSIC)
    q.ch.exchange_declare("t1", "topic", durable=True); q.ch.exchange_declare("t2", "topic", durable=True)
    q.ch.queue_bind(q.name, "t1", "#.b.#")
    q.publish("m", exchange="t1", key="a.b.c")
    q.get("m", ack=True)
    refused(406, core.C.channel().exchange_bind, "t2", "t1", "#.#.#")
    refused(406, q.ch.queue_bind, q.name, "t1", "#.#.#")
    core.C.channel().queue_unbind(q.name, "t1", "#.#.#")
    for x in ("t1", "t2"): core.C.channel().exchange_delete(x)


@test()
def direct_and_fanout_exchange(_):
    a, b = Queue(CLASSIC), Queue(CLASSIC)
    for q in (a, b):
        for x in ("amq.direct", "amq.fanout"): q.ch.queue_bind(q.name, x, q.name)
    a.publish("msg1", exchange="amq.direct", key=a.name); a.publish("msg2", exchange="amq.direct", key="anyotherkey")
    a.get("msg1", ack=True); a.get(); b.get()
    a.publish("msg1", exchange="amq.fanout", key=a.name); a.publish("msg2", exchange="amq.fanout", key="anyotherkey")
    for q in (a, b): q.get("msg1", "msg2", ack=True); q.get()


@test()
def topic_exchange(_):
    q, x = Queue(CLASSIC), "amq.topic"
    def goes(key, there):
        q.publish(key, exchange=x, key=key)
        q.ch.basic_qos(prefetch_count=1)
        if there: q.get(key, ack=True)
        q.get()
    q.ch.queue_bind(q.name, x, "this.*.rules")
    goes("this.queue.rules", True); goes("this.exchange.rules", True)
    goes("another.queue.rules", False); goes("this.queue.is.the.best.rules", False)
    q.ch.queue_bind(q.name, x, "#.noclue")
    goes("simplycarrots", False); goes("#.bla", False); goes("#.noclue", True)
    q.ch.queue_bind(q.name, x, "#")
    goes("simplycarrots", True)


@test()
def headers_exchange(_):
    every, some = Queue(CLASSIC), Queue(CLASSIC)
    x = "amq.headers"
    every.ch.queue_bind(every.name, x, "", {"x-match": "all", "foo": "bar", "fuu": "ber"})
    some.ch.queue_bind(some.name, x, "", {"x-match": "any", "foo": "bar", "fuu": "ber"})
    every.publish("msg1", exchange=x, key="-", headers={"foo": "bar", "fuu": "ber"})
    every.publish("msg2", exchange=x, key="-", headers={"foo": "bar"})
    every.publish("msg3", exchange=x, key="-")
    every.get("msg1", ack=True); every.get()
    some.get("msg1", "msg2", ack=True); some.get()


@test()
def headers_exchange_key_presence_only(_):
    every, some = Queue(CLASSIC), Queue(CLASSIC)
    x = "amq.headers"
    every.ch.queue_bind(every.name, x, "", {"x-match": "all-with-x", "foo": None, "x-foo": None})
    some.ch.queue_bind(some.name, x, "", {"x-match": "any-with-x", "foo": None, "x-foo": None})
    for body, headers in (("msg1", {"foo": "anything", "x-foo": 42}), ("msg2", {"foo": "whatever"}), ("msg3", {"x-foo": "something"}),
                          ("msg4", {"other": "value"}), ("msg5", None)):
        every.publish(body, exchange=x, key="-", headers=headers)
    every.get("msg1", ack=True); every.get()
    some.get("msg1", "msg2", "msg3", ack=True); some.get()


# ---- policy_SUITE

def effective(q):
    for x in listed("queues", "name", "effective_policy_definition"):
        if x["name"] == q.name: return x["effective_policy_definition"]


@test()
def policy_ttl(_):
    policy("ttl", "^pt", {"message-ttl": 20}, "all")
    q = Queue(CLASSIC, name="pt1")
    level(q, *range(1, 21))
    q.has(0, 0, 0)
    policy("ttl", "^pt", {"message-ttl": 100000}, "all"); policy("op", "^pt", {"message-ttl": 1}, "all", True)
    level(q, *range(1, 51))
    q.has(0, 0, 0)
    unpolicy("ttl"); unpolicy("op", operator=True)


@test()
def an_operator_policy_that_comes_later(_):
    """What was there stays; what comes from then on expires, but only at the head."""
    q = Queue(CLASSIC, name="later")
    level(q, *range(1, 51))
    q.has(50, 50, 0)
    policy("op", "^later", {"message-ttl": 1}, "all", True)
    level(q, *range(1, 26))
    time.sleep(0.2)
    q.has(75, 75, 0)
    assert len(bodies(q)) == 50
    q.has(0, 0, 0)
    unpolicy("op", operator=True)


@test()
def queue_type_specific_policies(_):
    policy("c", ".*", {"message-ttl": 20}, "classic_queues"); policy("q", ".*", {"message-ttl": 40}, "quorum_queues")
    policy("s", ".*", {"max-age": "1h"}, "streams")
    for args, wanted in ((CLASSIC, {"message-ttl": 20}), (QUORUM, {"message-ttl": 40}), ({"x-queue-type": "stream"}, {"max-age": "1h"})):
        q = Queue(args)
        assert effective(q) == wanted, (args, effective(q))
        q.ch.queue_delete(q.name)
    unpolicy("c", "q", "s")


@test()
def overflow_policies(_):
    q = Queue(CLASSIC, name="flows")
    policy("p", "^flows", {"overflow": "drop-head"}); policy("op", "^flows", {"overflow": "reject-publish"}, operator=True)
    until(lambda: effective(q) == {"overflow": "reject-publish"}, lambda: effective(q))
    unpolicy("p"); unpolicy("op", operator=True)
    policy("p", "^flows", {"queue-version": 2})
    until(lambda: effective(q) == {"queue-version": 2}, lambda: effective(q))
    unpolicy("p")


@test()
def operator_policies_by_queue_type(_):
    """Each key counts for the types that know it, and for no stream."""
    qs = [Queue(CLASSIC), Queue(QUORUM), Queue({"x-queue-type": "stream"})]
    for key, value, classic in (("expires", 6000000, True), ("message-ttl", 1000, True), ("max-length", 500, True),
            ("max-in-memory-length", 30, False), ("max-in-memory-bytes", 50000, False), ("delivery-limit", 3, False),
            ("target-group-size", 5, False), ("overflow", "drop-head", True)):
        policy("op", ".*", {key: value}, "all", True)
        got = [(effective(q) or {}).get(key) for q in qs]
        assert got == [value if classic else None, value, None], (key, got)
    unpolicy("op", operator=True)
    for q in qs: q.ch.queue_delete(q.name)


# ---- passive_declare_permission_SUITE

@test("queue", "exchange")
def any_permission_lets_one_ask(what):
    core.B.tool("add_user", "asker", "asker")
    ch = core.C.channel()
    ch.queue_declare("asked", durable=True); ch.exchange_declare("asked", "fanout", durable=True)
    c = None
    for n in range(8):
        tool("set_permissions", "asker", *["^asked$" if n >> i & 1 else "^$" for i in range(3)])
        c = connect(user="asker")
        ask = c.channel().queue_declare if what == "queue" else c.channel().exchange_declare
        if n: ask("asked", passive=True)
        else: refused(403, ask, "asked", passive=True)
        c.close()


# ---- topic_permission_SUITE

def topic_permissions(write, read=".*"):
    tool("set_topic_permissions", "guest", "amq.topic", write, read)
    try: core.C.close()   # (whose permissions change is disconnected)
    except pika.exceptions.AMQPError: pass
    core.C = connect()


def no_topic_permissions(): tool("clear_topic_permissions", "guest")


def topic_refused(key):
    return "ACCESS_REFUSED - write access to topic '%s' in exchange 'amq.topic' in vhost '/' refused for user 'guest'" % key


@test("CC", "BCC")
def topic_permissions_of_further_keys(header):
    topic_permissions("^a")
    a, b = Queue(CLASSIC), Queue(CLASSIC)
    a.ch.queue_bind(a.name, "amq.topic", "a.1"); b.ch.queue_bind(b.name, "amq.topic", "a.2")
    a.ch.confirm_delivery()
    a.publish("m1", exchange="amq.topic", key="a.1", headers={header: ["a.2"]})
    for key, other, wrong in (("x.1", "a.2", "x.1"), ("a.1", "x.2", "x.2")):
        ch = core.C.channel(); ch.confirm_delivery()
        q = Queue(CLASSIC, a.name, ch)
        text = refused(403, q.publish, "m2", exchange="amq.topic", key=key, headers={header: [other]})
        assert text == topic_refused(wrong), text
    a.get("m1", ack=True); a.get(); b.get("m1", ack=True); b.get()
    no_topic_permissions()


@test()
def dead_letter_routing_keys(_):
    """The key that a queue's dead letters are to have is checked when the queue is declared."""
    def letters(x, key): return Queue(CLASSIC, x_dead_letter_exchange=x, x_dead_letter_routing_key=key, x_message_ttl=0)
    letters("amq.topic", "admin.secret")
    topic_permissions(r"^public\..*$")
    text = refused(403, letters, "amq.topic", "admin.secret")
    assert text == topic_refused("admin.secret"), text
    for x, key in (("amq.topic", "public.orders"), ("no-such-exchange", "admin.secret"), ("amq.direct", "admin.secret")):
        letters(x, key)
    no_topic_permissions()


# ---- per_vhost_queue_limit_SUITE

class Limited:
    def __init__(self, limit=-1):
        self.v = "queue-limits"
        tool("add_vhost", self.v); tool("set_permissions", "-p", self.v, "guest", ".*", ".*", ".*")
        self.limit(limit)
        self.cs = []

    def limit(self, n): tool("set_vhost_limits", "-p", self.v, json.dumps({"max-queues": n}))
    def connect(self): self.cs.append(connect(self.v)); return self.cs[-1]
    def counted(self, n): until(lambda: len(listed("queues", "name", vhost=self.v)) == n, "%d queues" % n)
    def __enter__(self): return self

    def __exit__(self, *_):
        for c in self.cs: c.is_open and c.close()
        tool("delete_vhost", self.v)


@test()
def queues_are_counted(_):
    with Limited() as v:
        c = v.connect(); ch = c.channel()
        for _ in range(10): ch.queue_declare("", exclusive=True)
        v.counted(10)
        for i in range(10): ch.queue_declare("d%d" % i, durable=True)
        v.counted(20)
        for i in range(10): ch.queue_delete("d%d" % i)
        v.counted(10)
        c.close()
        v.counted(0)


@test()
def a_limit_of_queues(_):
    with Limited(3) as v:
        ch = v.connect().channel()
        for i in range(3): ch.queue_declare("Q%d" % i, durable=True)
        text = refused(406, ch.queue_declare, "Q4", durable=True)
        assert text == "PRECONDITION_FAILED - cannot declare queue 'Q4': queue limit in vhost " \
            "'queue-limits' (3) is reached", text
        ch = v.connect().channel()
        for i in range(3): ch.queue_declare("Q%d" % i, durable=True)   # (what is there may be declared again)
        refused(406, ch.queue_declare, "Q4", durable=True)
        v.limit(5)
        ch = v.connect().channel()
        for _ in range(2): ch.queue_declare("", exclusive=True)
        refused(406, ch.queue_declare, "", exclusive=True)


@test()
def a_limit_of_no_queues(_):
    with Limited(0) as v:
        c = v.connect()
        refused(406, c.channel().queue_declare, "", exclusive=True)
        refused(406, c.channel().queue_declare, "Q4", durable=True)
        v.limit(-1)
        ch = c.channel()
        for _ in range(100): ch.queue_declare("", exclusive=True)


@test()
def a_limit_and_queues_that_expire(_):
    with Limited(3) as v:
        c = v.connect(); ch = c.channel()
        for _ in range(3): ch.queue_declare("", exclusive=True, arguments={"x-expires": 1000})
        refused(406, ch.queue_declare, "", exclusive=True)
        v.counted(0)
        c.channel().queue_declare("", exclusive=True)


# ---- direct_reply_to_amqpl_SUITE

class Asker:
    """One that waits for replies: its channel, and the name that the others see."""
    def __init__(self):
        self.ch, self.came = core.C.channel(), []
        self.tag = self.ch.basic_consume(REPLIES, lambda c, m, p, b: self.came.append((m, p, b.decode())), auto_ack=True)
        q = Queue(CLASSIC, channel=self.ch)
        q.publish("ask", reply_to=REPLIES)
        q.get("ask", ack=True)
        self.name = q.header.reply_to


def replies(askers, seconds=0.4):
    core.C.process_data_events(seconds)
    out = [b for a in askers for _, _, b in a.came]
    for a in askers: a.came.clear()
    return out


@test()
def reply_errors(_):
    def text(code, f): return refused(code, f, core.C.channel())
    def consume(ch, **k): return ch.basic_consume(REPLIES, print, **k)
    assert text(406, lambda ch: consume(ch)) == "PRECONDITION_FAILED - reply consumer cannot acknowledge"
    twice = text(406, lambda ch: (consume(ch, auto_ack=True), consume(ch, auto_ack=True, consumer_tag="2")))
    assert twice == "PRECONDITION_FAILED - reply consumer already set"
    def publish(ch):
        ch.basic_publish("", "some request queue", b"some payload", pika.BasicProperties(reply_to=REPLIES, correlation_id="1"))
        ch.basic_qos(prefetch_count=1)
    assert text(406, publish) == "PRECONDITION_FAILED - fast reply consumer does not exist"
    h = Hand()
    q = Queue(CLASSIC)
    h.method_out(1, 60, 20, b"\0\0" + h.short(q.name.encode()) + h.short(b"my-tag") + b"\0" + b"\0\0\0\0")
    assert h.method()[:2] == (60, 21)
    h.method_out(1, 60, 20, b"\0\0" + h.short(REPLIES.encode()) + h.short(b"my-tag") + b"\2" + b"\0\0\0\0")
    assert h.closed(530, (10, 50)) == "NOT_ALLOWED - attempt to reuse consumer tag 'my-tag'"


@test()
def routing_header_entry_limit(_):
    q = Queue(CLASSIC)
    q.ch.confirm_delivery()
    many = [str(i) for i in range(65)]
    q.publish("a", headers={"CC": many[:64], "BCC": many[:64]})
    for h in ("CC", "BCC"):
        ch = core.C.channel(); ch.confirm_delivery()
        text = refused(406, Queue(CLASSIC, q.name, ch).publish, "b", headers={h: many})
        assert text == "PRECONDITION_FAILED - header '%s' has 65 entries, the limit is 64" % h, text
    q.has(1, 1, 0)


@test()
def reply_to_targets_limit(_):
    """No message goes to more than two of them, neither at once nor as a dead letter."""
    three = [Asker() for _ in range(3)]
    a, b, c = [x.name for x in three]
    q = Queue(CLASSIC, x_dead_letter_exchange="")
    q.publish("m1", key=a, headers={"CC": [b], "BCC": [c]})
    assert replies(three) == ["m1", "m1"]
    q.publish("m2", key="nowhere", headers={"CC": [a, b, c]})
    assert replies(three) == ["m2", "m2"]
    q.publish("m3", headers={"CC": [a, b, c]})
    assert replies(three) == ["m3", "m3"]
    q.reject(q.get("m3"))
    assert replies(three) == ["m3", "m3"]


@test()
def reply_names_that_are_wrong(_):
    one = Asker()
    ch, back = core.C.channel(), []
    ch.add_on_return_callback(lambda *a: back.append(a[3]))
    start = one.name[:one.name.rindex(".") + 1]
    for i, key in enumerate(("forged", "AAAAAAAAAAAAAAAAAAAAAAA=", "!" * 24)):
        ch.basic_publish("", start + key, b"m1", mandatory=True)
        until(lambda: core.C.process_data_events(0) or len(back) == i + 1, "the return")
    ch.basic_publish("", one.name, b"m2", mandatory=True)
    assert replies([one]) == ["m2"] and len(back) == 3
    one.ch.basic_cancel(one.tag)
    ch.basic_publish("", one.name, b"m3", mandatory=True)
    until(lambda: core.C.process_data_events(0) or len(back) == 4, "the return")


@test()
def ask_and_reply(_):
    one, ch = Asker(), core.C.channel()
    for x, name in ((one.ch, REPLIES), (ch, one.name)):
        ok = x.queue_declare(name, durable=True).method
        assert (ok.queue, ok.message_count, ok.consumer_count) == (name, 0, 1), ok
    id = pika.BasicProperties(correlation_id="my correlation ID")
    ch.basic_publish("", one.name, b"reply 1", id)
    ch.basic_publish("", "nowhere", b"reply 2", pika.BasicProperties(correlation_id="my correlation ID", headers={"CC": [one.name]}))
    until(lambda: core.C.process_data_events(0) or len(one.came) == 2, "two replies")
    m, p, b = one.came[0]
    assert (m.consumer_tag, m.redelivered, m.exchange, m.routing_key) == (one.tag, False, "", one.name), m
    assert [(p.correlation_id, b) for _, p, b in one.came] == [("my correlation ID", "reply 1"), ("my correlation ID", "reply 2")]
    one.came.clear()
    one.ch.basic_publish("", one.name, b"reply 3", id)
    assert replies([one]) == ["reply 3"]
    one.ch.basic_cancel(one.tag)
    ch.basic_publish("", one.name, b"reply 4", id)
    assert replies([one]) == []
    text = refused(404, ch.queue_declare, one.name, durable=True)
    assert text == "NOT_FOUND - no queue '%s' in vhost '/'" % one.name, text


@test()
def replies_are_traced(_):
    tool("trace_on")
    one, seen, asked = Asker(), Queue(CLASSIC), Queue(CLASSIC)
    seen.ch.queue_bind(seen.name, "amq.rabbitmq.trace", "publish.#")
    one.ch.basic_publish("", asked.name, b"my-request", pika.BasicProperties(reply_to=REPLIES, correlation_id="id"))
    asked.get("my-request", ack=True)
    asked.ch.basic_publish("", one.name, b"my-reply", pika.BasicProperties(correlation_id="id"))
    assert replies([one]) == ["my-reply"]
    for body, to in (("my-request", asked.name), ("my-reply", one.name)):
        seen.get(body)
        h = seen.header.headers
        assert seen.method.routing_key == "publish.", seen.method
        assert (h["exchange_name"], h["routing_keys"], h["routed_queues"], h["vhost"], h["user"]) == ("", [to], [to], "/", "guest"), h
        assert h["connection"].startswith("127.0.0.1:") and h["properties"]["correlation_id"] == "id", h
    tool("trace_off")


# ---- disconnect_detected_during_alarm_SUITE, unit_access_control_SUITE, unit_topic_binding_validation_SUITE, unit_policy_validators_SUITE,
# ---- unit_default_queue_type_SUITE

@test()
def clients_that_go_while_an_alarm_blocks_them(_):
    states = lambda: [c["state"] for c in listed_connections()]
    others = len(states())
    tool("set_vm_memory_high_watermark", "0.000000001")
    try:
        # (what does not fit into the broker's buffer stays unread)
        for size in 6, 16384, 100000, 3000000:
            k = connect(heartbeat=1)
            k.channel().basic_publish("", "nowhere-to-go", b"x" * size)
            until(lambda: (k.process_data_events(0.05), states())[1].count("blocked") == 1, states)
            s = k._impl._transport._sock; s.shutdown(socket.SHUT_RDWR); s.close()
            until(lambda: len(states()) == others, states)
    finally: tool("set_vm_memory_high_watermark", "0.4")


@test()
def a_node_stops_while_an_alarm_blocks_clients(_):
    with Broker(None, config="vm_memory_high_watermark.absolute = 1000\n") as b:
        kept = []
        for size in 6, 100000, 3000000:
            k = connect(port=b.port, heartbeat=1 if size == 100000 else 60); kept.append(k)
            k.channel().basic_publish("", "nowhere-to-go", b"x" * size)
            try: k.process_data_events(0.1)
            except pika.exceptions.AMQPError: pass
        until(lambda: b.tool("list_connections", "state")[1].count("blocked") == 3, "all are blocked")
        s = kept[1]._impl._transport._sock; s.shutdown(socket.SHUT_RDWR); s.close(); time.sleep(3)
        at = time.time(); b.stop(); assert time.time() - at < 8


def listed_connections():
    out = tool("list_connections", "pid", "state", "--formatter", "json")
    return json.loads(out[out.index("["):])


@test()
def headers_of_other_protocols(_):
    def answer(header):
        with socket.create_connection(("127.0.0.1", core.B.port), 10) as s: s.sendall(header); return s.recv(8)
    v = lambda *n: b"AMQP" + bytes(n)
    for h in (v(0, 1, 0, 0), v(0, 1, 0, 1), v(0, 1, 1, 0), v(0, 9, 1, 0), v(0, 0, 8, 0), v(1, 1, 0, 0), v(2, 1, 0, 0), v(3, 1, 0, 0),
              v(3, 1, 0, 1), v(4, 1, 0, 0), v(9, 1, 0, 0), b"XXXX\0\1\0\0", b"XXXX\0\0\x09\1"): assert answer(h) == v(3, 1, 0, 0), h
    for h in v(0, 0, 9, 2), v(0, 0, 10, 0), v(0, 0, 10, 1): assert answer(h) == v(0, 0, 9, 1), h


@test()
def keys_with_many_wildcards(_):
    q = Queue(CLASSIC)
    for key in "", "a.b.c", "*.*.*", "#", "a.#", "#.#", "#.a.#", "a#b", "##.##.##": q.ch.queue_bind(q.name, "amq.topic", key)
    for key in "#.#.#", "#.*.#.*.#", "a.#.b.#.c.#", "#.#.#.#", ".".join("#" * 128):
        text = refused(406, core.C.channel().queue_bind, q.name, "amq.topic", key)
        assert text.startswith("PRECONDITION_FAILED - Topic binding key '" + key[:20]), text
        assert len(key) > 200 or text.endswith("wildcards, at most 2 are allowed"), text


@test()
def policies_of_delayed_retries(_):
    kind, least, most = "delayed-retry-type", "delayed-retry-min", "delayed-retry-max"
    for t in "all", "failed", "returned": policy("p", "^none$", {kind: t, least: 1000})
    for d in ({kind: "disabled"}, {least: 1000}, {most: 5000}, {kind: "all", least: 1000, most: 1000}): policy("p", "^none$", d)
    def bad(d, why):
        code, _, err = core.B.tool("set_policy", "p", "^none$", json.dumps(d))
        assert code == 69 and why in err, (d, code, err)
    for t in "none", "unknown", 0, True: bad({kind: t, least: 1000}, "is not a valid delayed retry type. Must be one of: all, failed, returned")
    for t in "all", "failed", "returned": bad({kind: t}, "delayed-retry-min is required when delayed-retry-type is " + t)
    for n in 0, -1, "100", 0.1:
        bad({least: n}, "is not a valid delayed retry minimum delay. Must be a positive integer")
        bad({most: n}, "is not a valid delayed retry maximum delay. Must be a positive integer")
    bad({kind: "all", least: 5000, most: 1000}, "delayed-retry-max (1000) must not be smaller than")
    unpolicy("p")


@test()
def queue_types_that_are_not_said(_):
    """What older nodes exported for a virtual host without a default queue type."""
    kinds = lambda: {v["name"]: v["default_queue_type"] for v in listed_vhosts()}
    def load(name, kind):
        path = os.path.join(core.B.home, "d.json")
        with open(path, "w") as f: json.dump({"vhosts": [{"name": name, "default_queue_type": kind, "metadata": {"default_queue_type": kind}}]}, f)
        return core.B.tool("import_definitions", path)
    for i, kind in enumerate(("undefined", "", None)):
        code, out, err = load("v%d" % i, kind)
        assert code == 0 and kinds()["v%d" % i] == "classic", (kind, out, err, kinds())
    assert load("v9", "quorum")[0] == 0 and kinds()["v9"] == "quorum"
    code, out, err = load("v8", "made-up")
    assert code != 0 and "v8" not in kinds(), (code, out, err)
    for v in "v0", "v1", "v2", "v9": tool("delete_vhost", v)


def listed_vhosts():
    out = tool("list_vhosts", "name", "default_queue_type", "--formatter", "json")
    return json.loads(out[out.index("["):])


if __name__ == "__main__": core.run(TESTS, "core_channels", "channel_tx_message_max = 3\n")
