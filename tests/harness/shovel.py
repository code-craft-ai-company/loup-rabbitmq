#!/usr/bin/env python3
"""Shovels on one node, after upstream's shovel_dynamic_SUITE, amqp091_dynamic_SUITE, amqp091_local_dynamic_SUITE, amqp091_alarm_SUITE,
direct_uri_credentials_SUITE, delete_shovel_command_SUITE, shovel_status_command_SUITE and http_SUITE. Needs `pip install pika`; run
tools/build.sh first. All that move messages do so over a socket, within the broker, and with the local protocol."""
import base64, json, socket, sys, time, traceback, urllib.error, urllib.parse, urllib.request
import pika
from broker import Broker
from amqp10_client import *

B = None
TESTS, KINDS = [], ["net", "direct", "local", "net_local", "local_net"]


def test(f):
    TESTS.append((f.__name__, f))
    return f


def each(f):
    """Once for each kind of shovel."""
    for k in KINDS: TESTS.append((f.__name__ + "_" + k, lambda k=k: f(k)))
    return f


def until(f, seconds=10):
    end = time.time() + seconds
    while True:
        got = f()
        if got: return got
        if time.time() > end: raise AssertionError("not in time")
        time.sleep(0.03)


def ctl(*a, code=0):
    got, out, err = B.tool(*a)
    assert got == code, (a, got, out, err)
    return out + err


def connect(vhost="/", user="guest", password=None):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, vhost, pika.PlainCredentials(user, password or user)))


class alarm:
    """Memory is low."""
    def __enter__(self):
        ctl("set_vm_memory_high_watermark", "0.00000001")
        until(lambda: "Memory alarm" in B.tool("alarms", script="rabbitmq-diagnostics")[1])

    def __exit__(self, *x): ctl("set_vm_memory_high_watermark", "0.6")


class Amqp:
    def __enter__(self):
        self.c = connect()
        self.ch = self.c.channel()
        return self

    def __exit__(self, *x): self.c.close()

    def queue(self, name, **a):
        self.ch.queue_declare(name, durable=True, arguments={("x_" + k).replace("_", "-"): v for k, v in a.items()})

    def publish(self, q, *bodies, x="", **p):
        for b in bodies: self.ch.basic_publish(x, q, b if isinstance(b, bytes) else b.encode(), pika.BasicProperties(**p))

    def take(self, q, seconds=10):
        end = time.time() + seconds
        while time.time() < end:
            try: m, p, b = self.ch.basic_get(q, auto_ack=True)
            except pika.exceptions.ChannelClosedByBroker:
                self.ch, m = self.c.channel(), None
            if m: return m, p, b
            time.sleep(0.02)
        raise AssertionError("nothing in " + q)

    def bodies(self, q, n, seconds=20): return [self.take(q, seconds)[2].decode() for _ in range(n)]

    def count(self, q):
        try: return self.ch.queue_declare(q, passive=True).method.message_count
        except pika.exceptions.ChannelClosedByBroker:
            self.ch = self.c.channel()
            return 0

    def empty(self, q, seconds=0.3):
        time.sleep(seconds)
        assert self.count(q) == 0


def uri(kind="net", user="guest", password=None, vhost=None):
    if kind == "net":
        return "amqp://%s:%s@127.0.0.1:%d%s" % (user, password or user, B.port, "" if vhost is None else "/" + vhost)
    if user == "guest" and not password and vhost is None: return "amqp://"
    return "amqp://%s:%s@/%s" % (user, password or user, "%2f" if vhost is None else vhost)


def shovel(kind, src="src", dst="dst", user="guest", password=None, vhost=None, **more):
    a, b = kind.split("_") if "_" in kind else (kind, kind)
    p = lambda k: "local" if k == "local" else "amqp091"
    d = {"src-protocol": p(a), "dest-protocol": p(b), "src-uri": uri(a, user, password, vhost),
         "dest-uri": [uri(b, user, password, vhost)]}
    if src: d["src-queue"] = src
    if dst: d["dest-queue"] = dst
    d.update({k.replace("_", "-"): v for k, v in more.items()})
    return d


def set_(d, name="test", code=0): return ctl("set_parameter", "shovel", name, json.dumps(d), code=code)


def rows(): return json.loads(ctl("shovel_status", "--formatter", "json", "-q"))


def status(name="test"):
    for r in rows():
        if r["name"] == name: return r
    return {"state": "none"}


def state(name="test"): return status(name)["state"]


def begin(d, name="test"):
    set_(d, name)
    until(lambda: state(name) == "running")


def clear(name="test"):
    ctl("clear_parameter", "shovel", name)
    until(lambda: state(name) == "none")


def parameters(): return [p for p in api("GET", "/parameters/shovel")[1]]


def api(method, path, body=None, user="guest", password=None):
    r = urllib.request.Request("http://127.0.0.1:%d/api%s" % (B.management_port, path), method=method,
                               data=None if body is None else json.dumps(body).encode())
    r.add_header("Authorization", "Basic " + base64.b64encode(("%s:%s" % (user, password or user)).encode()).decode())
    r.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(r, timeout=10) as a:
            t = a.read()
            return a.status, json.loads(t) if t else None
    except urllib.error.HTTPError as e:
        t = e.read()
        try: return e.code, json.loads(t)
        except ValueError: return e.code, t


# ---- messages go

@each
def simple(k):
    with Amqp() as q:
        begin(shovel(k))
        q.publish("src", "hello")
        assert q.bodies("dst", 1) == ["hello"]
        until(lambda: status()["forwarded"] == 1)


@each
def kinds_and_modes(k):
    """1000 of each, in order."""
    with Amqp() as q:
        for mode in ("no-ack", "on-publish", "on-confirm"):
            for t in ("classic", "quorum"):
                q.queue("s-%s-%s" % (mode, t), queue_type=t)
                q.queue("d-%s-%s" % (mode, t), queue_type=t)
                n = "%s-%s" % (mode, t)
                set_(shovel(k, "s-" + n, "d-" + n, ack_mode=mode), n)
                q.publish("s-" + n, *("m%d" % i for i in range(1000)), delivery_mode=2)
                assert q.bodies("d-" + n, 1000) == ["m%d" % i for i in range(1000)], n
                until(lambda: q.count("s-" + n) == 0)


@each
def streams(k):
    with Amqp() as q:
        q.queue("src", queue_type="stream")
        q.queue("dst", queue_type="stream")
        for mode in ("on-confirm", "on-publish"):
            q.publish("src", *("m%d" % i for i in range(500)))
            begin(shovel(k, ack_mode=mode, src_consumer_args={"x-stream-offset": "first"}), mode)
        until(lambda: status("on-confirm").get("forwarded") == 1000 and status("on-publish").get("forwarded") == 1000)
        until(lambda: q.count("dst") == 2000)


@each
def queue_arguments(k):
    with Amqp() as q:
        begin(shovel(k, src_queue_args={"x-queue-type": "quorum"}, dest_queue_args={
            "x-queue-type": "quorum", "x-dead-letter-exchange": "dlx1", "x-dead-letter-routing-key": "rk1"}))
        q.publish("src", "hello")
        assert q.bodies("dst", 1) == ["hello"]
        q.queue("dst", queue_type="quorum", dead_letter_exchange="dlx1", dead_letter_routing_key="rk1")


@each
def exchanges(k):
    with Amqp() as q:
        q.ch.exchange_declare("dx", "topic", durable=True)
        q.queue("all")
        q.ch.queue_bind("all", "dx", "#")
        begin(shovel(k, None, None, src_exchange="amq.direct", src_exchange_key="k1", dest_exchange="dx"))
        q.publish("k1", "one", x="amq.direct")
        q.publish("k2", "not", x="amq.direct")
        m, p, b = q.take("all")
        assert (m.exchange, m.routing_key, b) == ("dx", "k1", b"one")
        begin(shovel(k, None, None, src_exchange="amq.direct", src_exchange_key="k1", dest_exchange="dx", dest_exchange_key="other"))
        time.sleep(0.3)
        q.publish("k1", "two", x="amq.direct")
        m, p, b = q.take("all")
        assert (m.exchange, m.routing_key, b) == ("dx", "other", b"two"), (m, b)
        s = status()
        assert (s["source_exchange"], s["source_exchange_key"], s["destination_exchange"], s["destination_exchange_key"]) == (
            "amq.direct", "k1", "dx", "other")


@each
def big_messages(k):
    with Amqp() as q:
        begin(shovel(k))
        bodies = [bytes([65 + i]) * (3000000 + i) for i in range(6)]
        q.publish("src", *bodies)
        for b in bodies: assert q.take("dst")[2] == b


@each
def properties(k):
    with Amqp() as q:
        begin(shovel(k))
        q.publish("src", "hello", content_type="text/plain", headers={"a": 1, "b": [True, "x"]}, message_id="m1", priority=3,
                  delivery_mode=2, reply_to="me", correlation_id="c", timestamp=17, type="t", app_id="app")
        p = q.take("dst")[1]
        assert (p.content_type, p.headers, p.message_id, p.priority, p.delivery_mode, p.reply_to, p.correlation_id, p.timestamp,
                p.type, p.app_id) == ("text/plain", {"a": 1, "b": [True, "x"]}, "m1", 3, 2, "me", "c", 17, "t", "app"), p


@each
def ten_through(k):
    """What an AMQP 1.0 client says gets there, whole if it stays in the broker."""
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
        begin(shovel(k))
        c = Client(B.port)
        s = c.session()
        out, back = s.sender("/queues/src"), s.receiver("/queues/dst", 1)
        out.go("", message=message(b"body", application={"key": "value", "n": Long(5)}))
        m = back.get()
        assert m.section(APPLICATION_PROPERTIES) == {"key": "value", "n": 5} and m.body == b"body", m
        c.close()


@test
def set_properties():
    with Amqp() as q:
        for ps in ({"cluster_id": "x"}, {}):
            begin(shovel("net", publish_properties=ps))
            time.sleep(0.3)
            q.publish("src", "hi", content_type="a/b")
            p = q.take("dst")[1]
            assert p.cluster_id == ps.get("cluster_id") and p.content_type == "a/b"
        begin(shovel("net", dest_publish_properties={"delivery_mode": 2, "content_type": "c/d", "message_id": "z"}))
        time.sleep(0.3)
        q.publish("src", "hi", content_type="a/b", headers={"h": 1})
        p = q.take("dst")[1]
        assert (p.delivery_mode, p.content_type, p.message_id, p.headers) == (2, "c/d", "z", {"h": 1})


@test
def headers():
    with Amqp() as q:
        begin(shovel("direct"))
        q.publish("src", "hi1")
        assert not q.take("dst")[1].headers
        for f, t in ((True, True), (False, True), (True, False)):
            begin(shovel("direct", add_forward_headers=f, add_timestamp_header=t))
            time.sleep(0.3)
            q.publish("src", "hi2")
            h = q.take("dst")[1].headers
            assert set(h) == set(["x-shovelled"] * f + ["x-shovelled-timestamp"] * t), h
            if t: assert abs(h["x-shovelled-timestamp"] - time.time()) < 3
            if f:
                assert h["x-shovelled"] == [{"shovelled-by": "rabbit@localhost", "shovel-type": "dynamic", "shovel-name": "test",
                                             "shovel-vhost": "/", "src-uri": "amqp://", "dest-uri": "amqp://", "src-queue": "src",
                                             "dest-queue": "dst"}], h
        q.publish("src", "hi", headers={"x-shovelled": [{"was": "there"}], "other": 1})
        h = q.take("dst")[1].headers
        assert len(h["x-shovelled"]) == 2 and h["x-shovelled"][1] == {"was": "there"} and h["other"] == 1, h
        q.publish("src", "hi", headers={"x-shovelled": "odd"})
        h = q.take("dst")[1].headers
        assert len(h["x-shovelled"]) == 1 and h["x-invalid-headers"] == {"x-shovelled": ["odd"]}, h


@test
def local_headers():
    with Amqp() as q:
        begin(shovel("local", dest_add_forward_headers=True, dest_add_timestamp_header=True))
        q.publish("src", "hi", headers={"a": 1})
        h = q.take("dst")[1].headers
        t = h.pop("x-opt-shovelled-timestamp")
        assert abs(t - time.time() * 1000) < 3000
        assert h == {"a": 1, "x-opt-shovelled-by": "rabbit@localhost", "x-opt-shovel-type": "dynamic", "x-opt-shovel-name": "test"}, h


# ---- it ends by itself

@each
def deletes_itself(k):
    with Amqp() as q:
        i = 0
        for t in ("classic", "quorum"):
            for mode in ("on-confirm", "on-publish"):
                for after, left in ((0, 100), (50, 50), ("queue-length", 0)):
                    i += 1
                    s, d = "s%d" % i, "d%d" % i
                    q.queue(s, queue_type=t)
                    q.queue(d, queue_type=t)
                    q.publish(s, *("m%d" % n for n in range(100)), delivery_mode=2)
                    set_(shovel(k, s, d, ack_mode=mode, src_delete_after=after), s)
        until(lambda: not parameters() and not rows(), 30)
        for n in range(1, i + 1):
            left = (100, 50, 0)[(n - 1) % 3]
            until(lambda: q.count("s%d" % n) == left)
            assert q.count("d%d" % n) == 100 - left, n
            assert q.bodies("d%d" % n, 100 - left) == ["m%d" % j for j in range(100 - left)]


@each
def deletes_itself_with_rejections(k):
    with Amqp() as q:
        for mode, t in (("on-confirm", "classic"), ("on-publish", "classic"), ("on-confirm", "quorum"), ("on-publish", "quorum")):
            n = mode + t
            q.queue("s" + n, queue_type=t)
            q.queue("d" + n, queue_type=t, overflow="reject-publish", max_length=5)
            count, after = (10, 10) if t == "classic" else (100, 50)
            q.publish("s" + n, *["hello"] * count, delivery_mode=2)
            set_(shovel(k, "s" + n, "d" + n, ack_mode=mode, src_delete_after=after), n)
            until(lambda: n not in [p["name"] for p in parameters()], 20)
            time.sleep(0.3)
            got = q.count("d" + n)
            if t == "classic": assert got == 5 and q.count("s" + n) <= (5 if mode == "on-confirm" else 6), (got, q.count("s" + n))
            else: assert got >= 5, got
            if t == "quorum" and mode == "on-confirm": assert q.count("s" + n) == 100 - got, (got, q.count("s" + n))


@test
def deletes_itself_after_a_while():
    t = time.time()
    begin(shovel("direct", src_delete_after="never", src_delete_after_duration=1), "a")
    begin(shovel("local", src_delete_after_duration=300), "b")
    begin(shovel("net", src_delete_after_duration=10 * 365 * 86400), "c")
    until(lambda: "a" not in [p["name"] for p in parameters()], 25)
    assert time.time() - t >= 14.5
    assert state("b") == "running" and state("c") == "running"


# ---- who may

@each
def no_access(k):
    ctl("add_vhost", "alt")
    ctl("add_user", "restricted", "restricted")
    ctl("set_permissions", "restricted", ".*", ".*", "^$")
    set_(shovel(k, vhost="alt"), "vhost")
    set_(shovel(k, password="forgot"), "password")
    set_(shovel(k, user="restricted"), "read")
    time.sleep(1.5)
    all_ = {r["name"]: r for r in rows()}
    for n in ("vhost", "password", "read"): assert all_[n]["state"] in ("terminated", "starting"), all_
    until(lambda: status("vhost")["state"] == "terminated")
    assert "failed to connect to source" in status("vhost")["termination_reason"]


@each
def write_access(k):
    with Amqp() as q:
        ctl("add_user", "restricted", "restricted")
        ctl("set_permissions", "restricted", ".*", "^$", ".*")
        begin(shovel(k, user="restricted"))
        q.publish("src", "leak-attempt")
        q.empty("dst", 0.6)
        clear()
        ctl("set_permissions", "restricted", ".*", "^amq\\.default$", ".*")
        begin(shovel(k, user="restricted"))
        assert q.bodies("dst", 1) == ["leak-attempt"]


# ---- what else happens

@each
def source_queue_goes(k):
    with Amqp() as q:
        begin(shovel(k, reconnect_delay=1))
        q.publish("src", "hello")
        q.bodies("dst", 1)
        until(lambda: status()["forwarded"] == 1)
        q.ch.queue_delete("src")
        until(lambda: status().get("forwarded") == 0)
        q.publish("src", "again")
        assert q.bodies("dst", 1) == ["again"]
        q.ch.queue_delete("src")
        until(lambda: status().get("forwarded") == 0)


@each
def definition_changes(k):
    with Amqp() as q:
        begin(shovel(k))
        q.publish("src", "one")
        assert q.bodies("dst", 1) == ["one"]
        begin(shovel(k))
        assert status()["forwarded"] == 1, "the same definition again starts it anew"
        begin(shovel(k, dst="dst2"))
        until(lambda: status().get("destination_queue") == "dst2")
        q.publish("src", "two")
        assert q.bodies("dst2", 1) == ["two"]
        q.empty("dst")
        clear()
        q.publish("src", "three")
        assert q.bodies("src", 1) == ["three"]


@each
def alarms(k):
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
        q.publish("src", *("m%d" % i for i in range(3000)))
        begin(shovel(k, ack_mode="on-publish"), "a")
        assert len(q.bodies("dst", 3000)) == 3000
        q.queue("src2")
        q.publish("src2", *("n%d" % i for i in range(10)))
        q.count("src2")
        with alarm():
            # (over a socket a connection is blocked when it publishes)
            if not k.endswith("net"): until(lambda: status("a")["state"] == "blocked")
            clear("a")
            set_(shovel(k, "src2", "dst2"), "b")
            until(lambda: status("b")["state"] == "blocked")
            assert q.count("dst2") == 0
        until(lambda: status("b")["state"] == "running")
        assert q.bodies("dst2", 10) == ["n%d" % i for i in range(10)]


@each
def pending_messages(k):
    """While the destination is blocked, what the source sent waits, and nothing is lost."""
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
        q.publish("src", *("m%d" % i for i in range(5000)))
        q.count("src")
        with alarm():
            set_(shovel(k, ack_mode="no-ack", src_delete_after="never"))
            until(lambda: status()["state"] == "blocked")
            time.sleep(0.5)
            s = status()
            if not k.endswith("net"): assert s["forwarded"] == 0 and s["pending"] > 0, s
        assert q.bodies("dst", 5000) == ["m%d" % i for i in range(5000)]
        until(lambda: status()["pending"] == 0 and status()["forwarded"] == 5000)


@each
def consumer_name(k):
    begin(shovel(k, src_consumer_name="my-custom-consumer-name"))
    assert "my-custom-consumer-name" in ctl("list_consumers", "consumer_tag")
    begin(shovel(k), "other")
    tags = [t for t in ctl("list_consumers", "-q", "--no-table-headers", "consumer_tag").split() if "my-custom" not in t]
    assert len(tags) == 1, tags


@each
def rejected_from_quorum(k):
    with Amqp() as q:
        q.queue("dlq")
        q.queue("src", queue_type="quorum", delivery_limit=2, dead_letter_exchange="", dead_letter_routing_key="dlq")
        q.queue("dst", queue_type="classic", max_length=0, overflow="reject-publish")
        begin(shovel(k))
        q.publish("src", *("m%d" % i for i in range(20)), delivery_mode=2)
        got = [q.take("dlq") for _ in range(20)]
        assert [b.decode() for m, p, b in got] == ["m%d" % i for i in range(20)]
        assert all(p.headers["x-first-death-reason"] == "delivery_limit" for m, p, b in got)
        q.empty("src")


@each
def rejected_from_classic(k):
    with Amqp() as q:
        q.queue("dst", queue_type="classic", max_length=0, overflow="reject-publish")
        begin(shovel(k))
        q.publish("src", "m1")
        until(lambda: status()["forwarded"] >= 3)
        clear()
        m, p, b = q.take("src")
        assert b == b"m1" and m.redelivered


@test
def reconnects():
    """The first time at once, then after its delay."""
    with Amqp() as q:
        begin(shovel("net", reconnect_delay=2))
        for wait in (0, 1.5):
            for c in api("GET", "/connections")[1]:
                if c.get("client_properties", {}).get("connection_name") == "Shovel":
                    api("DELETE", "/connections/" + urllib.parse.quote(c["name"], safe=""))
            t = time.time()
            q.publish("src", "m")
            assert q.bodies("dst", 1) == ["m"]
            assert wait <= time.time() - t < wait + 2.5, time.time() - t


@test
def another_uri():
    with Amqp() as q:
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        d = shovel("net")
        d["src-uri"] = ["amqp://127.0.0.1:%d" % s.getsockname()[1], "amqp://no.such.host.invalid", uri()]
        d["dest-uri"] = ["amqp://guest:wrong@127.0.0.1:%d" % B.port, uri()]
        begin(d)
        q.publish("src", "m")
        assert q.bodies("dst", 1) == ["m"]
        d["src-uri"] = d["src-uri"][:2]
        set_(dict(d, **{"reconnect-delay": 0}), "none")
        until(lambda: state("none") == "terminated")
        time.sleep(0.5)
        log = open(B.log.name).read()
        assert "Shovel 'none' in vhost '/' failed to connect (URI: amqp://127.0.0.1:%d): connection to target host was refused (ECONNREFUSED)" % s.getsockname()[1] in log
        assert "(URI: amqp://no.such.host.invalid): unknown host (failed to resolve hostname)" in log
        assert "guest:wrong" not in log


@test
def predeclared():
    with Amqp() as q:
        set_(shovel("net", src_predeclared=True))
        until(lambda: state() == "terminated")
        assert "failed to set up topology" in status()["termination_reason"]
        assert "src" not in ctl("list_queues", "name")
        q.queue("src")
        q.queue("dst")
        until(lambda: state() == "running", 15)


@test
def restarts_with_the_broker():
    with Amqp() as q:
        begin(shovel("local"), "a")
        begin(shovel("net"), "b")
        clear("b")
        begin(shovel("direct", "s2", "d2"), "b")
    B.restart()
    until(lambda: state("a") == "running")
    # (its port is another now, but this one needs none)
    until(lambda: state("b") == "running")
    ctl("stop_app")
    ctl("start_app")
    until(lambda: state("a") == "running")
    with Amqp() as q:
        q.publish("src", "m")
        assert q.bodies("dst", 1) == ["m"]


# ---- what may be said

def refused(d, *words):
    out = set_(d, code=70 if not words else 70)
    for w in words: assert w in out, (w, out)


@test
def validation():
    both = {"src-uri": "amqp://", "dest-uri": "amqp://"}
    one = dict(both, **{"src-queue": "test"})
    for d in ({}, {"src-queue": "test", "src-uri": "derp", "dest-uri": "amqp://"},
              {"src-queue": "test", "src-uri": ["derp"], "dest-uri": "amqp://"}, {"src-queue": "test", "dest-uri": "amqp://"}, both,
              dict(one, **{"src-exchange": "test"}), dict(one, **{"prefetch-count": "three"}),
              dict(one, **{"reconnect-delay": "three"}), dict(one, **{"ack-mode": "whenever"}),
              dict(one, **{"src-delete-after": "whenever"}), dict(one, **{"src-delete-after-duration": 0}),
              dict(one, **{"src-delete-after-duration": "whenever"}), dict(one, **{"src-delete-after-duration": 100 * 365 * 86400}),
              {"publish-properties": {"nonexistent": ""}}, dict(one, **{"publish-properties": {"nonexistent": ""}}),
              dict(one, **{"publish-properties": {"cluster_id": 2}}), dict(one, **{"publish-properties": "something"}),
              dict(one, **{"src-delete-after": 1, "ack-mode": "no-ack"}), dict(one, **{"delete-after": 1, "ack-mode": "no-ack"}),
              dict(one, **{"src-uri": []}), dict(one, **{"src-uri": [["amqp://"]]}), dict(one, **{"dest-uri": ["amqp://", []]}),
              dict(one, **{"unknown": 1})):
        code, out, err = B.tool("set_parameter", "shovel", "bad", json.dumps(d))
        assert code != 0 and "Validation failed" in err, (d, code, out, err)
        a = api("PUT", "/parameters/shovel/%2F/bad", {"value": d})
        assert a[0] == 400 and "Validation failed" in a[1]["reason"], a
    for d in (dict(both, **{"src-exchange": "test"}), one, dict(one, **{"src-delete-after-duration": 60}),
              dict(one, **{"src-delete-after-duration": 1}),
              dict(both, **{"src-exchange": "test", "publish-properties": {"cluster_id": "rabbit@localhost", "delivery_mode": 2}})):
        set_(d, "good")


@test
def security():
    """Who sets a shovel within the broker may only use an account whose password they know."""
    for u in "ab":
        ctl("add_vhost", u)
        ctl("add_user", u, "pass")
        ctl("set_permissions", "-p", u, u, ".*", ".*", ".*")
        ctl("set_user_tags", u, "policymaker")

    def put(src, dst):
        return api("PUT", "/parameters/shovel/a/s", {"value": {"src-uri": src, "dest-uri": dst, "src-queue": "test", "dest-queue": "test2"}},
                   "a", "pass")[0]
    far = "@localhost:%d/" % B.port
    good, bad = (201, 204), 400
    assert put("amqp://a:pass" + far + "a", "amqp://b:pass" + far + "b") in good
    for s in ("amqp:///a", "amqp://guest:guest@/a", "amqp://a@/a", "amqp://a:@/a", "amqp://b@/a", "amqp://b:@/a",
              ["amqp://a:pass@/a", "amqp:///a"], "an arbitrary string"):
        assert put(s, "amqp://a:pass@/a") == bad, s
    assert put("amqp://a:pass@/a", "amqp:///a") == bad
    assert put("amqp://a:pass@/a", "amqp://b:pass@/a") in good
    ctl("set_user_tags", "a", "administrator")
    assert put("amqp:///a", "amqp://b@/a") in good
    assert put("amqp://localhost:%d/a" % B.port, "amqp://guest:guest@/a") in good


# ---- tools and pages

@test
def commands():
    out = ctl("shovel_status")
    assert out == "Shovel status on node rabbit@localhost ...\n" or out.startswith("Shovel status on node rabbit@localhost"), out
    begin(shovel("net"), "mine")
    out = ctl("shovel_status")
    for w in ("mine", "running", "src", "dst", "amqp091"): assert w in out, out
    ctl("restart_shovel", "mine")
    until(lambda: state("mine") == "running")
    out = ctl("restart_shovel", "nope", code=69)
    assert "Shovel with the given name was not found on the target node 'rabbit@localhost' and / or virtual host '/'" in out, out
    out = ctl("delete_shovel", "nope", code=69)
    assert "Shovel with the given name was not found on the target node 'rabbit@localhost' and/or virtual host '/'" in out, out
    ctl("delete_shovel", "mine")
    assert not parameters()
    until(lambda: state("mine") == "none")
    ctl("delete_shovel", code=64)
    begin(shovel("net", internal=True), "guarded")
    out = ctl("delete_shovel", "guarded", code=69)
    assert "Cannot delete protected shovel 'guarded' in virtual host '/'." in out, out
    assert api("DELETE", "/shovels/vhost/%2F/guarded") == (405, b"Protected")
    assert state("guarded") == "running"
    ctl("delete_shovel", "guarded", "--force")
    until(lambda: state("guarded") == "none")


@test
def pages():
    ctl("add_vhost", "v")
    ctl("set_permissions", "-p", "v", "guest", ".*", ".*", ".*")
    for u, t in (("admin", "administrator"), ("mon", "monitoring"), ("pol", "policymaker"), ("man", "management")):
        ctl("add_user", u, u)
        ctl("set_user_tags", u, t)
        ctl("set_permissions", "-p", "/", u, ".*", ".*", ".*")
    ctl("set_permissions", "-p", "v", "mon", ".*", ".*", ".*")
    d = shovel("net")
    assert api("PUT", "/parameters/shovel/%2F/my-dynamic", {"value": d}) == (201, None)
    assert api("PUT", "/parameters/shovel/v/my-dynamic", {"value": d}) == (201, None)
    until(lambda: [r["state"] for r in api("GET", "/shovels")[1]] == ["running", "running"])
    row = api("GET", "/shovels/%2F")[1]
    assert len(row) == 1
    row = row[0]
    assert (row["name"], row["vhost"], row["type"], row["state"], row["node"], row["src_queue"], row["dest_queue"], row["forwarded"],
            row["remaining"]) == ("my-dynamic", "/", "dynamic", "running", "rabbit@localhost", "src", "dst", 0, "unlimited"), row
    assert "guest:guest" not in json.dumps(row)
    assert len(api("GET", "/shovels", user="mon")[1]) == 2 and len(api("GET", "/shovels", user="admin")[1]) == 1
    assert api("GET", "/shovels", user="man")[0] == 401 and api("GET", "/shovels", user="pol")[0] == 401
    assert api("GET", "/shovels/nope")[0] == 404
    one = api("GET", "/shovels/vhost/v/my-dynamic")[1]
    assert (one["component"], one["name"], one["vhost"]) == ("shovel", "my-dynamic", "v")
    assert one["value"]["src-uri"] == "amqp://127.0.0.1:%d" % B.port and one["value"]["dest-uri"] == ["amqp://127.0.0.1:%d" % B.port], one
    assert api("GET", "/shovels/vhost/v/other")[0] == 404
    assert api("DELETE", "/shovels/vhost/v/my-dynamic", user="mon")[0] == 401
    assert api("DELETE", "/shovels/vhost/v/my-dynamic/restart") == (204, None)
    assert api("DELETE", "/shovels/vhost/v/other/restart")[0] == 404
    until(lambda: len(api("GET", "/shovels/v")[1]) == 1)
    assert api("DELETE", "/shovels/vhost/v/my-dynamic") == (204, None)
    until(lambda: api("GET", "/shovels/v")[1] == [])
    assert api("DELETE", "/shovels/vhost/%2F/my-dynamic", user="pol") == (204, None)
    until(lambda: api("GET", "/shovels")[1] == [])
    assert api("DELETE", "/shovels/vhost/%2F/my-dynamic") == (204, None)
    assert {"javascript": ["shovel_management-ejs.js", "shovel.js"]} in api("GET", "/extensions")[1]
    for f in ("shovel.js", "shovel_management-ejs.js"):
        assert urllib.request.urlopen("http://127.0.0.1:%d/js/%s" % (B.management_port, f)).status == 200


@test
def prometheus():
    def of(name):
        t = urllib.request.urlopen("http://127.0.0.1:%d/metrics" % B.prometheus_port).read().decode()
        return [l for l in t.split("\n") if l.startswith(name + "{")]
    assert of("rabbitmq_shovel_dynamic") == []
    begin(shovel("net"), "a")
    begin(shovel("local"), "b")
    set_(shovel("net", password="wrong", reconnect_delay=0), "c")
    until(lambda: state("c") == "terminated")
    assert sorted(of("rabbitmq_shovel_dynamic")) == ['rabbitmq_shovel_dynamic{status="running"} 2',
                                                     'rabbitmq_shovel_dynamic{status="terminated"} 1'], of("rabbitmq_shovel_dynamic")


def cleanup():
    for p in parameters():
        ctl("delete_shovel", "-p", p["vhost"], "--force", p["name"]) if p["name"] in [r["name"] for r in rows()] else ctl(
            "clear_parameter", "-p", p["vhost"], "shovel", p["name"])
    until(lambda: not rows())
    for v in ctl("list_vhosts", "-q", "--no-table-headers").split():
        if v != "/": ctl("delete_vhost", v)
    for u in api("GET", "/users")[1]:
        if u["name"] != "guest": ctl("delete_user", u["name"])
    with Amqp() as q:
        for name in ctl("list_queues", "-q", "--no-table-headers", "name").split("\n"):
            if name: q.ch.queue_delete(name)
        q.ch.exchange_delete("dx")


def main():
    """shovel.py all|<test,…> <directory for logs>"""
    global B
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    metrics = s.getsockname()[1]
    s.close()
    want, logs = sys.argv[1], sys.argv[2]
    bad = 0
    with Broker(logs + "/shovel-%s.log" % want.replace(",", "-")[:40],
                plugins=["rabbitmq_shovel_management", "rabbitmq_shovel_prometheus"],
                config="shovel.delete_after_duration_floor = 15\nprometheus.tcp.port = %d\n" % metrics) as B:
        B.prometheus_port = metrics
        for name, f in TESTS:
            if want != "all" and not any(name == w or name.startswith(w + "_") for w in want.split(",")): continue
            t = time.time()
            try:
                f()
                said = "ok"
            except Exception:
                traceback.print_exc()
                said, bad = "FAILED", bad + 1
            print("%-45s %s %.1f s" % (name, said, time.time() - t), flush=True)
            if not B.alive():
                print("the broker is gone")
                sys.exit(1)
            cleanup()
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)


if __name__ == "__main__": main()
