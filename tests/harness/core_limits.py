#!/usr/bin/env python3
"""The cases of upstream's suites of the core about vhosts, limits and confirms, by AMQP 0-9-1: per_vhost_connection_limit,
per_user_connection_channel_limit, per_node_limit, vhost, publisher_confirms_parallel, queue_type, server_named_queue_prefix,
unicode, user_tags_count_limit, vhost_tracing.
Needs `pip install pika`; run tools/build.sh first. Usage: core_limits.py all|<test>[:<kind>],… [LOGDIR]"""
import json, os, sys, time, urllib.request
import pika
from pika.exceptions import AMQPConnectionError, ChannelClosedByBroker, ConnectionClosedByBroker
import core_channels as channels
import core_queues as core
from broker import Broker
from core_channels import Hand, both, connect, listed, test
from core_queues import KINDS, Consumer, Queue, refused, tool, until

TESTS = []
channels.TESTS = TESTS   # (its `test` adds to these)
ALL = test("classic", "quorum", "stream")
ARGS = dict(KINDS, stream={"x-queue-type": "stream"})
WORDS = "Tôi 🐇 をたべる"


class Many:
    """Connections that are closed at the end of a `with`."""
    def __init__(self): self.all = []
    def __enter__(self): return self
    def add(self, **how): self.all.append(connect(**how)); return self.all[-1]
    def __exit__(self, *_):
        for c in self.all:
            try: c.close()
            except pika.exceptions.AMQPError: pass


class Vhosts:
    def __init__(self, *names): self.names = names
    def __enter__(self):
        for n in self.names: tool("add_vhost", n); tool("set_permissions", "-p", n, "guest", ".*", ".*", ".*")
    def __exit__(self, *_):
        there = tool("list_vhosts", "-q")
        for n in self.names: n in there.split() and tool("delete_vhost", n)


class Users(Vhosts):
    def __enter__(self):
        for n in self.names: tool("add_user", n, n); tool("set_permissions", n, ".*", ".*", ".*")
    def __exit__(self, *_):
        for n in self.names: tool("delete_user", n)


def connections(vhost=None, user=None):
    all = listed("connections", "vhost", "user")
    return sum(1 for c in all if vhost in (None, c["vhost"]) and user in (None, c["user"]))


def no_way_in(text, **how):
    try: connect(**how).close()
    except AMQPConnectionError as e: assert text in repr(e).replace("\\'", "'"), repr(e)
    else: raise AssertionError("let in: %r" % (how,))


def limit_vhost(name, n): tool("set_vhost_limits", "-p", name, json.dumps({"max-connections": n}))
def limit_user(name, **most): tool("set_user_limits", name, json.dumps({k.replace("_", "-"): v for k, v in most.items()}))


# ---- per_vhost_connection_limit_SUITE

@test()
def connections_of_a_vhost_are_counted(_):
    with Vhosts("v1", "v2"), Many() as m:
        a, b = m.add(vhost="v1"), m.add(vhost="v2")
        m.add(vhost="v1"), m.add(vhost="v2"), m.add(vhost="v2")
        until(lambda: (connections("v1"), connections("v2")) == (2, 3), "2 and 3")
        a.close(); b.close()
        until(lambda: (connections("v1"), connections("v2")) == (1, 2), "1 and 2")


@test()
def a_vhost_limit(_):
    with Vhosts("v1", "v2"), Many() as m:
        limit_vhost("v1", 3)
        limit_vhost("v2", 2)
        for v in ["v1"] * 3 + ["v2"] * 2: m.add(vhost=v)
        for v, n in ("v1", 3), ("v2", 2), ("v1", 3):
            no_way_in("access to vhost '%s' refused for user 'guest': connection limit (%d)" % (v, n), vhost=v)
        limit_vhost("v1", 5)
        for _ in range(2): m.add(vhost="v1")
        no_way_in("connection limit (5) is reached", vhost="v1")
        limit_vhost("v2", -1)
        for _ in range(3): m.add(vhost="v2")
        m.all[0].close()   # (makes room)
        until(lambda: connections("v1") == 4, "one less")
        m.add(vhost="v1")


@test()
def a_vhost_limit_of_nothing(_):
    with Vhosts("v1", "v2"), Many() as m:
        limit_vhost("v1", 0)
        for _ in range(3): no_way_in("connection limit (0) is reached", vhost="v1")
        m.add(vhost="v2")
        limit_vhost("v1", -1)
        for _ in range(3): m.add(vhost="v1")


# ---- per_user_connection_channel_limit_SUITE

def no_channel(c, user, n):
    """One channel too many ends the connection."""
    try: c.channel()
    except ConnectionClosedByBroker as e:
        assert e.reply_code == 530, e
        assert "number of channels opened for user '%s' has reached the maximum allowed user limit of %d" % (user, n) in e.reply_text, e
    else: raise AssertionError("one more channel")


@test()
def user_limits(_):
    with Users("u1", "u2"), Many() as m:
        for u in "u1", "u2": limit_user(u, max_connections=2, max_channels=10)
        cs = [m.add(user=u) for u in ("u1", "u1", "u2", "u2")]
        for c in cs: [c.channel() for _ in range(5)]
        for u in "u1", "u2": no_way_in("connection refused for user '%s': user connection limit (2) is reached" % u, user=u)
        no_channel(cs[0], "u1", 10)
        until(lambda: connections(user="u1") == 1, "one of u1")
        cs[2].process_data_events(0)
        m.add().channel()   # (another user has no limit)
        limit_user("u1", max_connections=5, max_channels=25)
        limit_user("u2", max_connections=-10, max_channels=-50)
        more = [m.add(user=u) for u in ("u1", "u1", "u1", "u2", "u2")]
        for c in more: [c.channel() for _ in range(5)]


@test()
def user_limits_of_nothing(_):
    with Users("u1"), Many() as m:
        limit_user("u1", max_connections=0, max_channels=0)
        for _ in range(3): no_way_in("user connection limit (0) is reached", user="u1")
        limit_user("u1", max_connections=1, max_channels=0)
        until(lambda: connections(user="u1") == 0, "none")
        no_channel(m.add(user="u1"), "u1", 0)
        until(lambda: connections(user="u1") == 0, "none")
        limit_user("u1", max_connections=-1)
        limit_user("u1", max_connections=-1, max_channels=-1)
        for c in m.add(user="u1"), m.add(user="u1"): [c.channel() for _ in range(5)]


@test()
def user_limits_cleared(_):
    with Users("u1"), Many() as m:
        limit_user("u1", max_connections=3, max_channels=15)
        cs = [m.add(user="u1") for _ in range(3)]
        for c in cs: [c.channel() for _ in range(5)]
        no_way_in("user connection limit (3) is reached", user="u1")
        no_channel(cs[0], "u1", 15)
        until(lambda: connections(user="u1") == 2, "two")
        [m.add(user="u1").channel() for _ in range(1)]
        tool("clear_user_limits", "u1", "all")
        for _ in range(3): c = m.add(user="u1"); [c.channel() for _ in range(5)]


# ---- per_node_limit_SUITE

@test()
def limits_of_the_node(_):
    logs = sys.argv[2] if len(sys.argv) > 2 else "."
    config = "connection_max = 5\nvhost_max = 5\nchannel_max_per_node = 5\nconsumer_max_per_channel = 2\n"
    with Broker(os.path.join(logs, "node_limits_%d.log" % os.getpid()), config=config) as b, Many() as m:
        two = [m.add(port=b.port) for _ in range(2)]
        for n in range(3): two[n % 2].channel()
        for _ in range(2): two[0].channel()
        try: two[1].channel()
        except ConnectionClosedByBroker as e:
            assert e.reply_code == 530 and "number of channels opened on node" in e.reply_text and "allowed limit of 5" in e.reply_text, e
        else: raise AssertionError("a sixth channel")
        def room():
            try: return two[0].channel()
            except ConnectionClosedByBroker: two[0] = m.add(port=b.port)
        ch = until(room, "room for a channel")
        ch.queue_declare("Q", durable=True)
        for t in "Tag1", "Tag2": ch.basic_consume("Q", lambda *_: None, consumer_tag=t)
        try: ch.basic_consume("Q", lambda *_: None, consumer_tag="Tag3")
        except (ChannelClosedByBroker, ConnectionClosedByBroker) as e: assert e.reply_code == 530, e
        else: raise AssertionError("a third consumer")
        def full():
            try: m.add(port=b.port)
            except AMQPConnectionError as e: return repr(e)
        text = until(full, "a full node")
        assert "node connection limit (5) is reached" in text, text
        for n in "1234": assert b.tool("add_vhost", n)[0] == 0
        rc, out, err = b.tool("add_vhost", "5")
        assert rc != 0 and "cannot create vhost '5': vhost limit of 5 is reached" in out + err, (rc, out, err)
        b.tool("delete_vhost", "1")
        assert b.tool("add_vhost", "5")[0] == 0


# ---- vhost_SUITE

@test()
def deleting_a_vhost_closes_its_connections(_):
    with Vhosts("v1", "v2"), Many() as m:
        one, two = m.add(vhost="v1"), m.add(vhost="v2")
        tool("delete_vhost", "v2")
        try: until(lambda: two.process_data_events(0.1), "closed", 5)
        except ConnectionClosedByBroker as e: assert e.reply_code == 320 and "vhost 'v2' is deleted" in e.reply_text, e
        until(lambda: connections("v2") == 0 and connections("v1") == 1, "only that of v1")
        one.channel()
        rc, out, err = core.B.tool("delete_vhost", "v2")
        assert rc != 0 and "does not exist" in out + err, (rc, out, err)


@test()
def a_vhost_twice(_):
    with Vhosts("v1"):
        tool("add_vhost", "v1", "--description", "again")
        tool("add_vhost", "v1", "--default-queue-type", "quorum")


@test()
def the_default_queue_type_of_a_vhost(_):
    with Vhosts("v1"), Many() as m:
        tool("update_vhost_metadata", "v1", "--default-queue-type", "quorum", "--tags", "private,replicate", "--description", "words")
        v = [x for x in listed("vhosts", "name", "default_queue_type", "tags", "description") if x["name"] == "v1"][0]
        assert v["default_queue_type"] == "quorum" and sorted(v["tags"]) == ["private", "replicate"] and v["description"] == "words", v
        m.add(vhost="v1").channel().queue_declare("q", durable=True)
        assert listed("queues", "type", vhost="v1") == [{"type": "quorum"}], listed("queues", "type", vhost="v1")


# ---- publisher_confirms_parallel_SUITE

@ALL
def confirms_of_one_queue(kind):
    q = Queue(ARGS[kind])
    q.ch.confirm_delivery()
    q.publish("m1")
    if kind != "stream": q.has(1, 1, 0)
    for n in range(4): q.publish("x%d" % n)


@ALL
def confirms_of_a_deleted_queue(kind):
    """What a queue took with it is confirmed all the same."""
    q = Queue(ARGS[kind])
    h = Hand()
    h.method_out(1, 85, 10, b"\0"); assert h.method()[:2] == (85, 11)
    for _ in range(50):
        h.method_out(1, 60, 40, b"\0\0" + h.short(b"") + h.short(q.name.encode()) + b"\0")
        h.raw(2, 1, b"\0\x3c\0\0" + (1).to_bytes(8, "big") + b"\0\0"); h.raw(3, 1, b"x")
    h.method_out(1, 50, 40, b"\0\0" + h.short(q.name.encode()) + b"\0")
    last, gone = 0, False
    while last < 50 or not gone:
        m = h.method()
        if m[:2] == (50, 41): gone = True
        else: assert m[:2] == (60, 80), m; last = max(last, int.from_bytes(m[2][:8], "big"))


@ALL
def confirms_start_with_the_selection(kind):
    """A mandatory message of before does not count."""
    q = Queue(ARGS[kind])
    ch = core.C.channel()
    ch.basic_publish("", q.name, b"msg1", mandatory=True)
    ch.confirm_delivery()
    ch.basic_publish("", q.name, b"msg2")
    q.ch.basic_qos(prefetch_count=1)


@test()
def confirms_of_what_has_no_way(_):
    """A mandatory one comes back before it is confirmed; another is only confirmed."""
    h = Hand()
    h.method_out(1, 85, 10, b"\0"); assert h.method()[:2] == (85, 11)
    def send(bits):
        h.method_out(1, 60, 40, b"\0\0" + h.short(b"") + h.short(b"nowhere-at-all") + bits)
        h.raw(2, 1, b"\0\x3c\0\0" + (4).to_bytes(8, "big") + b"\0\0"); h.raw(3, 1, b"msg1")
    send(b"\x01")
    m = h.method(); assert m[:2] == (60, 50) and m[2][:2] == (312).to_bytes(2, "big"), m
    h.frame(); h.frame()
    m = h.method(); assert m[:2] == (60, 80) and m[2][:8] == (1).to_bytes(8, "big"), m
    send(b"\0")
    m = h.method(); assert m[:2] == (60, 80) and m[2][:8] == (2).to_bytes(8, "big"), m


# ---- queue_type_SUITE

def numbers(kind):
    with urllib.request.urlopen("http://127.0.0.1:%d/metrics" % core.METRICS) as r: lines = r.read().decode().splitlines()
    out = {}
    for line in lines:
        if not line.startswith("rabbitmq_global_") or 'protocol="amqp091"' not in line: continue
        if "queue_type=" in line and "rabbit_%s_queue" % kind not in line: continue
        name = line[len("rabbitmq_global_"):line.index("{")]
        out[name] = out.get(name, 0) + int(float(line.split()[-1]))
    return out


@both
def every_step_is_counted(kind):
    before = numbers(kind)
    q = Queue(ARGS[kind])
    q.ch.confirm_delivery()
    q.publish("msg1"); q.ack(q.get("msg1"))
    assert q.ch.basic_get(q.name)[0] is None
    q.publish("msg2")
    c = Consumer(q); q.ch.basic_ack(c.next("msg2")); q.ch.basic_cancel(c.tag)
    assert q.ch.basic_get(q.name)[0] is None
    c = Consumer(q); q.publish("msg3"); t = c.next("msg3", False)
    q.ch.basic_cancel(c.tag); q.ch.basic_nack(t)
    q.has(1, 1, 0); q.ack(q.get("msg3"))
    q.publish("msg4", key="nowhere-at-all")
    c = Consumer(q)
    def changes():
        now = numbers(kind)
        return {k: now[k] - before.get(k, 0) for k in now if now[k] != before.get(k, 0) and "publishers" != k}
    want = {"messages_confirmed_total": 4, "messages_received_confirm_total": 4, "messages_received_total": 4, "messages_routed_total": 3,
        "messages_unroutable_dropped_total": 1, "consumers": 1, "messages_acknowledged_total": 3,
        "messages_delivered_consume_manual_ack_total": 2, "messages_delivered_get_manual_ack_total": 2, "messages_delivered_total": 4,
        "messages_get_empty_total": 2, "messages_redelivered_total": 1}
    until(lambda: changes() == want, lambda: sorted(set(changes().items()) ^ set(want.items())))


@both
def an_ack_after_the_queue_is_gone(kind):
    q = Queue(ARGS[kind])
    q.publish("msg1")
    tag = q.ch.basic_get(q.name)[0].delivery_tag
    q.ch.queue_delete(q.name)
    q.ch.basic_ack(tag)
    time.sleep(0.5)
    q.ch.basic_qos(prefetch_count=1)


# ---- server_named_queue_prefix_SUITE

@test()
def names_by_the_server(_):
    ch = core.C.channel()
    def name(prefix=None, **more):
        if prefix: more["x-name-prefix"] = prefix
        return ch.queue_declare("", exclusive=True, arguments=more).method.queue
    assert name().startswith("amq.gen-")
    assert name("myapp").startswith("myapp-")
    assert name("svc", **{"x-message-ttl": 60000}).startswith("svc-")
    assert name("x" * 64).startswith("x" * 64 + "-")
    mine = name("kept")
    ch.queue_declare(mine, exclusive=True)   # (the prefix is no argument of the queue)
    for _ in range(2):
        named = ch.queue_declare("my-explicit-queue", exclusive=True, arguments={"x-name-prefix": "ignored"})
        assert named.method.queue == "my-explicit-queue"
    refused(406, lambda: name("x" * 65))


# ---- unicode_SUITE

@ALL
def a_name_of_any_letters(kind):
    ch = core.C.channel()
    name = kind + WORDS
    ch.queue_declare(name, durable=True, arguments=ARGS[kind])
    ch.confirm_delivery()
    ch.basic_publish("", name, b"1")
    assert name in [q["name"] for q in listed("queues", "name")]
    if kind == "stream":
        ch.basic_qos(prefetch_count=1)
        got = []
        ch.basic_consume(name, lambda c, m, p, b: (got.append(b), c.basic_ack(m.delivery_tag)), arguments={"x-stream-offset": 0})
        until(lambda: core.C.process_data_events(0) or got == [b"1"], "the message")
    else: assert ch.basic_get(name)[2] == b"1"
    ch.queue_delete(name)


# ---- user_tags_count_limit_SUITE

@test()
def tags_of_a_user(_):
    def tags(n): return ["tag_%d" % i for i in range(n)]
    def those(): return next(u["tags"] for u in listed("users") if u["user"] == "u1")
    with Users("u1"):
        for n in 8, 32: tool("set_user_tags", "u1", *tags(n)); assert sorted(those()) == sorted(tags(n))
        rc, out, err = core.B.tool("set_user_tags", "u1", *tags(33))
        assert rc != 0 and len(those()) == 32, (rc, out, err)


# ---- vhost_tracing_SUITE

@test()
def tracing_of_vhosts(_):
    def traced(): return sorted(v["name"] for v in listed("vhosts", "name", "tracing") if v["tracing"])
    with Vhosts("v1", "v2"):
        assert traced() == []
        for _ in range(2): tool("trace_on", "-p", "v1"); assert traced() == ["v1"]
        tool("trace_on", "-p", "v2"); tool("trace_off", "-p", "v1"); assert traced() == ["v2"]
        for _ in range(2): tool("trace_off", "-p", "v2"); assert traced() == []


if __name__ == "__main__": core.run(TESTS, "core_limits")
