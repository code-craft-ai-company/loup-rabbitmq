#!/usr/bin/env python3
"""Shovels on one node, after upstream's shovel_dynamic_SUITE, amqp091_dynamic_SUITE, amqp091_local_dynamic_SUITE, amqp091_alarm_SUITE,
amqp10_dynamic_SUITE, amqp10_shovel_SUITE, direct_uri_credentials_SUITE, delete_shovel_command_SUITE, shovel_status_command_SUITE and http_SUITE. Needs `pip install pika`; run
tools/build.sh first. All that move messages do so over a socket, within the broker, and with the local protocol."""
import base64, json, os, re, signal, socket, struct, sys, threading, time, traceback, urllib.error, urllib.parse, urllib.request
import pika
from auth_server import AuthServer
from broker import Broker
from amqp10_client import *
from ports import free_port

B = None
TESTS, KINDS = [], ["net", "direct", "local", "net_local", "local_net"]
KINDS10 = ["ten", "net_ten", "ten_net", "local_ten", "ten_local"]


def test(f):
    TESTS.append((f.__name__, f))
    return f


def each(f):
    """Once for each kind of shovel."""
    for k in KINDS: TESTS.append((f.__name__ + "_" + k, lambda k=k: f(k)))
    return f


def every(f):
    """Once for each kind, those with AMQP 1.0, too."""
    each(f)
    for k in KINDS10: TESTS.append((f.__name__ + "_" + k, lambda k=k: f(k)))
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
    if kind == "ten":
        return "amqp://%s:%s@127.0.0.1:%d%s" % (user, password or user, B.port, "" if vhost is None else "?hostname=vhost:" + vhost)
    if user == "guest" and not password and vhost is None: return "amqp://"
    return "amqp://%s:%s@/%s" % (user, password or user, "%2f" if vhost is None else vhost)


def shovel(kind, src="src", dst="dst", user="guest", password=None, vhost=None, **more):
    a, b = kind.split("_") if "_" in kind else (kind, kind)
    p = lambda k: {"local": "local", "ten": "amqp10"}.get(k, "amqp091")
    d = {"src-protocol": p(a), "dest-protocol": p(b), "src-uri": uri(a, user, password, vhost),
         "dest-uri": [uri(b, user, password, vhost)]}
    if src: d.update({"src-address": "/queues/" + src} if a == "ten" else {"src-queue": src})
    if dst: d.update({"dest-address": "/queues/" + dst} if b == "ten" else {"dest-queue": dst})
    d.update({k if k == "internal_owner" else k.replace("_", "-"): v for k, v in more.items()})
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

@every
def simple(k):
    with Amqp() as q:
        begin(shovel(k))
        q.publish("src", "hello")
        assert q.bodies("dst", 1) == ["hello"]
        until(lambda: status()["forwarded"] == 1)


@every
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


@every
def streams(k):
    with Amqp() as q:
        q.queue("src", queue_type="stream")
        q.queue("dst", queue_type="stream")
        for mode in ("on-confirm", "on-publish"):
            q.publish("src", *("m%d" % i for i in range(500)))
            begin(shovel(k, ack_mode=mode, src_consumer_args={"x-stream-offset": "first"}), mode)
        until(lambda: status("on-confirm").get("forwarded") == 1000 and status("on-publish").get("forwarded") == 1000)
        until(lambda: q.count("dst") == 2000)


@every
def many_messages(k):
    """5000 of each, more than any window or credit: classic, quorum and stream queues."""
    with Amqp() as q:
        todo = [(t, m) for t in ("classic", "quorum") for m in ("no-ack", "on-publish", "on-confirm")]
        todo += [("stream", m) for m in ("on-publish", "on-confirm")]
        want = [b"m%d" % i for i in range(5000)]
        for t, mode in todo:
            n = t + "-" + mode
            q.queue("s-" + n, queue_type=t)
            q.queue("d-" + n, queue_type=t)
            more = {"src_consumer_args": {"x-stream-offset": "first"}} if t == "stream" else {}
            set_(shovel(k, "s-" + n, "d-" + n, ack_mode=mode, **more), n)
            q.publish("s-" + n, *want, delivery_mode=2)
        for t, mode in todo:
            n, got = t + "-" + mode, []
            q.ch.basic_qos(prefetch_count=500)
            args = {"x-stream-offset": "first"} if t == "stream" else None
            for m, p, b in q.ch.consume("d-" + n, inactivity_timeout=20, arguments=args):
                if not m: break
                got.append(b)
                if len(got) % 250 == 0: q.ch.basic_ack(m.delivery_tag, True)
                if len(got) == 5000: break
            q.ch.cancel()
            assert got == want, (n, len(got))
            until(lambda: status(n)["forwarded"] == 5000 and status(n)["pending"] == 0)
            if t != "stream": until(lambda: q.count("s-" + n) == 0)
            clear(n)
            q.ch.queue_delete("s-" + n)
            q.ch.queue_delete("d-" + n)


def backlog(k, mode="on-confirm"):
    """The source always has more than the destination takes at once: what went is not kept."""
    with Amqp() as q:
        q.queue("src")
        q.queue("dst", max_length=10)
        begin(shovel(k, ack_mode=mode))
        sent, before, body = 0, None, b"x" * 4000
        while sent < 30000:
            q.publish("src", *[body] * 500)
            sent += 500
            until(lambda: q.count("src") < 4000, 20)
            if sent == 8000: before = B.own_kb()
        more = B.own_kb() - before
        until(lambda: status()["forwarded"] == sent, 20)
        # (up to 4000 may wait whenever that is looked at, 16 MB; were all kept that went, it would be 88 MB)
        assert more < 24000, "%d KB more" % more


for k_ in "net", "ten", "net_ten", "ten_net", "local_ten": TESTS.append(("backlog_" + k_, lambda k=k_: backlog(k)))
# (nothing is held back at the source then, so that connections are full all the time)
for k_ in "net", "ten", "net_ten", "ten_net", "local_ten": TESTS.append(("backlog_no_ack_" + k_, lambda k=k_: backlog(k, "no-ack")))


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


@every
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


@every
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

@every
def deletes_itself(k):
    with Amqp() as q:
        i = 0
        for t in ("classic", "quorum"):
            for mode in ("on-confirm", "on-publish"):
                # (with AMQP 1.0 nobody says how many there are)
                for after, left in ((0, 100), (50, 50), (100 if k.startswith("ten") else "queue-length", 0)):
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


@every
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

@every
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
    # (of one answer: it tries again at once after the first time)
    until(lambda: status("vhost")["termination_reason"] == '"failed to connect to source"')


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


def reason(n="test"): return status(n).get("termination_reason", "")


@test
def local_refusals_lose_nothing():
    """Whoever may not write stops the shovel before the source hears that the message is gone."""
    with Amqp() as q:
        ctl("add_user", "restricted", "restricted")
        ctl("set_permissions", "restricted", ".*", "^$", ".*")
        q.queue("src")
        for i in range(20): q.publish("src", str(i))
        for mode in ("on-publish", "on-confirm"):
            set_(shovel("local", user="restricted", ack_mode=mode, reconnect_delay=1))
            until(lambda: reason() == '{access_refused,<<"restricted">>}')
            time.sleep(2.5)
            clear()
            until(lambda: rows() == [])
            q.queue("src")
            until(lambda: q.count("src") == 20)
        log = open(B.log.name).read()
        assert "Local shovel user restricted was refused write access to exchange '' in vhost '/'" in log
        assert "is stopping: {access_refused,<<\"restricted\">>}" in log


@test
def local_refusals_come_late():
    """The same where a web server says who may write, and takes its time: nothing overtakes its answer."""
    global B
    others, lets = B, []
    def rules(what, f):
        no = what == "resource" and f["username"] == "restricted" and f["permission"] == "write" and f["resource"] == "exchange"
        return "deny" if no and not lets else "allow"
    with AuthServer(rules, delay=0.3) as a:
        with Broker(sys.argv[2] + "/shovel-late.log", plugins=["rabbitmq_shovel_management", "rabbitmq_auth_backend_http"],
                    config="auth_backends.1.authn = internal\nauth_backends.1.authz = http\n" + a.paths()) as B:
            try:
                ctl("add_user", "restricted", "restricted")
                with Amqp() as q:
                    q.queue("src")
                    q.queue("dst")
                    for i in range(20): q.publish("src", str(i))
                    until(lambda: q.count("src") == 20)
                    for mode in ("on-publish", "on-confirm"):
                        lets.clear()
                        set_(shovel("local", user="restricted", ack_mode=mode, reconnect_delay=1))
                        until(lambda: reason() == '{access_refused,<<"restricted">>}', 20)
                        time.sleep(3)
                        clear()
                        until(lambda: rows() == [])
                        until(lambda: q.count("src") == 20)
                        assert q.count("dst") == 0
                        lets.append(1)
                        set_(shovel("local", user="restricted", ack_mode=mode, reconnect_delay=1))
                        until(lambda: q.count("dst") == 20 and q.count("src") == 0, 20)
                        clear()
                        until(lambda: rows() == [])
                        assert [q.ch.basic_get("dst", True)[2] for _ in range(20)] == [b"%d" % i for i in range(20)]
                        for i in range(20): q.publish("src", str(i))
                        until(lambda: q.count("src") == 20)
                    assert a.of("resource", username="restricted", permission="write", resource="exchange")
            finally: B = others


@test
def local_reasons():
    """What a local shovel says of why it does not run."""
    with Amqp() as q:
        ctl("add_user", "restricted", "restricted")
        ctl("set_permissions", "restricted", ".*", ".*", "^$")
        ctl("add_user", "unable", "unable")
        ctl("set_permissions", "unable", "^$", ".*", ".*")
        q.queue("src")
        q.queue("dst")
        # an empty queue that it may not read is no reason to be done
        set_(shovel("local", user="restricted", **{"src-delete-after": "queue-length"}), "read")
        set_(shovel("local", src="none", src_predeclared=True), "source")
        set_(shovel("local", dst="none", dest_predeclared=True), "dest")
        set_(shovel("local", src="new", user="unable"), "make")
        set_(shovel("local", dst=None, **{"dest-exchange": "nowhere"}), "exchange")
        until(lambda: reason("read") == '{access_refused,<<"restricted">>}')
        until(lambda: reason("source") == '"failed to connect to source"')
        until(lambda: reason("dest") == '"failed to connect to destination"')
        until(lambda: reason("make") == '"failed to connect to source"')
        q.publish("src", "m")
        gone = "{amqp_error,not_found,\"no exchange 'nowhere' in vhost '/'\",none}"
        until(lambda: reason("exchange") == gone)
        shown = {r["name"]: r for r in api("GET", "/shovels")[1]}
        assert shown["read"]["reason"] == '{access_refused,<<"restricted">>}', shown
        assert shown["dest"]["reason"] == "failed to connect to destination", shown
        # (the message may be part of what is not shown there)
        until(lambda: {r["name"]: r for r in api("GET", "/shovels")[1]}["exchange"].get("reason")
              == "internal error, see the node log")
        log = open(B.log.name).read()
        for part in ("Local shovel user restricted was refused read access to queue 'src' in vhost '/'",
                     "Shovel 'source' in virtual host '/' could not connect to source: exit {amqp_error,not_found,"
                     "\"no queue 'none' in vhost '/'\",none}",
                     "Shovel 'exchange' in virtual host '/' is stopping, reason: " + gone):
            assert part in log, part


@test
def local_consumer_tag():
    with Amqp():
        begin(shovel("local"))
        tag = json.loads(ctl("list_consumers", "consumer_tag", "--formatter", "json", "-q"))[0]["consumer_tag"]
        assert re.fullmatch("test_[0-9a-f]{16}_receiver", tag), tag


@test
def events():
    """Those of the event exchange: all that becomes of a shovel, however soon it goes again."""
    assert B.tool("enable", "rabbitmq_event_exchange", script="rabbitmq-plugins")[0] == 0
    with Amqp() as q:
        q.queue("ev")
        q.ch.queue_bind("ev", "amq.rabbitmq.event", "shovel.#")
        path, value = "/parameters/shovel/%2F/test", {"value": shovel("local")}
        q.queue("src")
        q.queue("dst")
        for i in range(25):
            assert api("PUT", path, value)[0] == 201
            until(lambda: [r["state"] for r in api("GET", "/shovels")[1]] == ["running"])
            assert api("DELETE", path)[0] == 204
            until(lambda: api("GET", "/shovels")[1] == [])
            got = [q.take("ev") for _ in range(3)]
            assert [m.routing_key for m, p, b in got] == ["shovel.worker.status"] * 2 + ["shovel.worker.removed"], (i, got)
            assert [p.headers.get("status") for m, p, b in got] == ["starting", "running", None], (i, got)
            assert got[1][1].headers["src_queue"] == "src" and got[2][1].headers["name"] == "test", got
        # one that is done deletes itself
        value["value"]["src-delete-after"] = "queue-length"
        for i in range(10):
            q.publish("src", "m")
            until(lambda: q.count("src") == 1)
            assert api("PUT", path, value)[0] == 201
            seen = []
            while not seen or seen[-1] is not None: seen.append(q.take("ev")[1].headers.get("status"))
            assert seen == ["starting", "running", None], (i, seen)
    assert B.tool("disable", "rabbitmq_event_exchange", script="rabbitmq-plugins")[0] == 0


@test
def servers_of_something_else():
    """What is said of a source that is a web server, or an SSH server."""
    with Amqp() as q:
        q.queue("dst")
        for says, shown in ((b"HTTP/1.1 400 Bad Request\r\n\r\n", '<<"HTTP/1.">>'), (b"SSH-2.0-x\r\n", '<<"SSH-2.0">>'),
                            (b"AMQP\0\1\0\0", "<<65,77,81,80,0,1,0>>")):
            s = socket.create_server(("127.0.0.1", 0))
            def serve():
                while True:
                    try: c = s.accept()[0]
                    except OSError: return
                    c.recv(8)
                    c.sendall(says)
                    c.recv(8)
                    c.close()
            threading.Thread(target=serve, daemon=True).start()
            d = shovel("net")
            d["src-uri"] = "amqp://127.0.0.1:%d" % s.getsockname()[1]
            set_(d)
            until(lambda: "failed to connect (URI: %s): {server_sent_malformed_header,%s}" % (d["src-uri"], shown)
                  in open(B.log.name).read())
            clear()
            until(lambda: rows() == [])
            s.close()


@test
def cancelled_by_the_server():
    with Amqp() as q:
        begin(shovel("net"))
        q.ch.queue_delete("src")
        until(lambda: "Shovel 'test' in virtual host '/' decided to stop due a message from source: {shutdown,restart}"
              in open(B.log.name).read())
        until(lambda: state() == "running")


# ---- what else happens

@every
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


@every
def definition_changes(k):
    with Amqp() as q:
        begin(shovel(k))
        q.publish("src", "one")
        assert q.bodies("dst", 1) == ["one"]
        begin(shovel(k))
        assert status()["forwarded"] == 1, "the same definition again starts it anew"
        begin(shovel(k, dst="dst2"))
        until(lambda: status().get("destination_queue") == "dst2" or status().get("destination_address") == "/queues/dst2")
        q.publish("src", "two")
        assert q.bodies("dst2", 1) == ["two"]
        q.empty("dst")
        clear()
        q.publish("src", "three")
        assert q.bodies("src", 1) == ["three"]


@every
def stops_at_once(k):
    """Once `clear` is answered, the shovel takes nothing more."""
    with Amqp() as q:
        for i in range(15):
            begin(shovel(k))
            assert api("DELETE", "/parameters/shovel/%2F/test")[0] == 204
            q.publish("src", "m%d" % i)
            time.sleep(0.05)
            assert (q.count("src"), q.count("dst")) == (1, 0), i
            q.ch.queue_purge("src")
            until(lambda: not rows())


@every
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
            # (nobody tells a client of AMQP 1.0 why it has to wait, not even while it asks for a queue)
            told = not k.endswith("net") and "ten" not in k
            if told: until(lambda: status("a")["state"] == "blocked")
            clear("a")
            set_(shovel(k, "src2", "dst2"), "b")
            if told or k == "net": until(lambda: status("b")["state"] == "blocked")
            else: time.sleep(1)
            assert q.count("dst2") == 0
        until(lambda: status("b")["state"] == "running")
        assert q.bodies("dst2", 10) == ["n%d" % i for i in range(10)]


@every
def pending_messages(k):
    """While the destination is blocked, what the source sent waits, and nothing is lost."""
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
        q.publish("src", *("m%d" % i for i in range(5000)))
        q.count("src")
        with alarm():
            set_(shovel(k, ack_mode="no-ack", src_delete_after="never"))
            if "ten" not in k: until(lambda: status()["state"] == "blocked")
            time.sleep(0.5)
            s = status()
            if "ten" not in k and not k.endswith("net"): assert s["forwarded"] == 0 and s["pending"] > 0, s
        until(lambda: status()["state"] == "running")
        assert q.bodies("dst", 5000) == ["m%d" % i for i in range(5000)]
        until(lambda: status()["pending"] == 0 and status()["forwarded"] == 5000)


@each
def consumer_name(k):
    begin(shovel(k, src_consumer_name="my-custom-consumer-name"))
    assert "my-custom-consumer-name" in ctl("list_consumers", "consumer_tag")
    begin(shovel(k), "other")
    tags = [t for t in ctl("list_consumers", "-q", "--no-table-headers", "consumer_tag").split() if "my-custom" not in t]
    assert len(tags) == 1, tags


@every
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


@every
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
        # (it starts again at once the first time)
        until(lambda: "failed to set up topology" in status().get("termination_reason", ""))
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


# ---- what happens around them

ALL_KINDS = ["net", "direct", "local", "ten"]


def each_runs(seconds=20): until(lambda: {r["name"]: r["state"] for r in rows()} == {k: "running" for k in ALL_KINDS}, seconds)


@test
def vhost_goes():
    ctl("add_vhost", "v")
    ctl("set_permissions", "-p", "v", "guest", ".*", ".*", ".*")
    for k in ALL_KINDS: ctl("set_parameter", "-p", "v", "shovel", k, json.dumps(shovel(k, vhost="v")))
    each_runs()
    ctl("delete_vhost", "v")
    until(lambda: rows() == [])


@test
def user_goes():
    """The connections of a user end with them, and a shovel can't come back; without permissions, nothing is taken."""
    for how in ("delete_user", "u"), ("set_permissions", "u", "^$", "^$", "^$"):
        ctl("add_user", "u", "u")
        ctl("set_permissions", "u", ".*", ".*", ".*")
        for k in ALL_KINDS: set_(shovel(k, user="u", reconnect_delay=1), k)
        each_runs()
        ctl(*how)
        with Amqp() as q:
            q.publish("src", *(str(i) for i in range(20)))
            until(lambda: {r["state"] for r in rows()} <= {"terminated", "starting"}, 15)
            until(lambda: q.count("src") + q.count("dst") == 20)
            q.ch.queue_purge("src")
            q.ch.queue_purge("dst")
        for k in ALL_KINDS: clear(k)
        until(lambda: rows() == [])
    ctl("delete_user", "u")


@test
def definitions():
    for k in ALL_KINDS: set_(shovel(k), k)
    each_runs()
    path = sys.argv[2] + "/shovel-definitions.json"
    ctl("export_definitions", path)
    for k in ALL_KINDS: clear(k)
    until(lambda: rows() == [])
    for _ in range(2):
        ctl("import_definitions", path)
        each_runs()


@test
def the_app_and_maintenance():
    """All of them come back, also with a connection that stays while the node is under maintenance, as those of AMQP 1.0 do."""
    for k in ALL_KINDS: set_(shovel(k, reconnect_delay=1), k)
    each_runs()
    ctl("stop_app")
    ctl("start_app")
    each_runs()
    assert B.tool("drain", script="rabbitmq-upgrade")[0] == 0
    until(lambda: state("net") == "terminated" and state("ten") == "running")
    assert B.tool("revive", script="rabbitmq-upgrade")[0] == 0
    each_runs()
    with Amqp() as q:
        q.publish("src", "a", "b")
        assert sorted(q.bodies("dst", 2)) == ["a", "b"]
    ctl("close_all_connections", "why")
    each_runs()
    for what in "disable", "enable": assert B.tool(what, "rabbitmq_shovel_management", "rabbitmq_shovel", script="rabbitmq-plugins")[0] == 0
    each_runs()


def silent(k, end):
    """The other broker says nothing more, and doesn't close its connection either."""
    seconds = {"net": "?heartbeat=2", "ten": "?idle_time_out=2000"}[k]
    with Broker(sys.argv[2] + "/shovel-silent.log") as far:
        there = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", far.port, heartbeat=0))
        here = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, heartbeat=0))
        s, d = (there.channel(), here.channel()) if end == "src" else (here.channel(), there.channel())
        s.queue_declare("src", durable=True)
        d.queue_declare("dst", durable=True)
        begin(dict(shovel(k, reconnect_delay=1), **{end + "-uri": "amqp://guest:guest@127.0.0.1:%d" % far.port + seconds}))
        more = lambda a, b: [s.basic_publish("", "src", b"%d" % i, pika.BasicProperties(delivery_mode=2)) for i in range(a, b)]
        more(0, 500)
        until(lambda: status().get("forwarded") == 500)
        far.process.send_signal(signal.SIGSTOP)
        try:
            if end == "dest": more(500, 1000)
            until(lambda: state() != "running", 10)
        finally: far.process.send_signal(signal.SIGCONT)
        if end == "src": more(500, 1000)
        until(lambda: state() == "running", 20)
        got, limit = set(), time.time() + 20
        while len(got) < 1000 and time.time() < limit:
            m, p, b = d.basic_get("dst", True)
            if m: got.add(int(b))
            else: time.sleep(0.05)
        assert len(got) == 1000, len(got)
        clear()
        there.close()
        here.close()


for k_ in "net", "ten":
    for e_ in "src", "dest": TESTS.append(("silent_%s_%s" % (k_, e_), lambda k=k_, e=e_: silent(k, e)))


def restarts(k):
    """A shovel that is started again and again leaves nothing behind, and neither do its connections."""
    global B
    others = B
    with Broker(sys.argv[2] + "/shovel-restarts-%s.log" % k, plugins=["rabbitmq_shovel_management"]) as B:
        try:
            begin(shovel(k))

            def again(n):
                for i in range(n):
                    assert api("DELETE", "/shovels/vhost/%2F/test/restart")[0] == 204
                    until(lambda: [s["state"] for s in api("GET", "/shovels")[1]] == ["running"])
                # (statistics of what is gone are kept for some seconds)
                time.sleep(7)
                return B.own_kb()
            kb = [again(100) for _ in range(4)]
        finally: B = others
        more = [y - x for x, y in zip(kb, kb[1:])]
        print("     KB more for each 100 restarts: %s" % more)
        # (Blocks of memory are kept by their exact size, and lists have many sizes: it takes some 2500 restarts until all are
        # there and nothing more is added. What is lost for good each time would come on top of that.)
        assert sorted(more)[1] < 60


for k_ in "net", "ten", "local": TESTS.append(("restarts_" + k_, lambda k=k_: restarts(k)))


@test
def five_hundred():
    """All run and move messages, and cost little while they have none."""
    n, path = 500, sys.argv[2] + "/shovel-five-hundred.json"
    with Broker(sys.argv[2] + "/shovel-five-hundred.log", plugins=["rabbitmq_shovel_management"]) as b:
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, heartbeat=0))
        h = c.channel()
        for i in range(n):
            for q in "s", "d": h.queue_declare(q + str(i), durable=True)
        with open(path, "w") as f:
            json.dump({"parameters": [{"vhost": "/", "component": "shovel", "name": "x%d" % i,
                                       "value": shovel("local", "s%d" % i, "d%d" % i)} for i in range(n)]}, f)
        assert b.tool("import_definitions", path)[0] == 0
        all_ = lambda: json.loads(b.tool("shovel_status", "--formatter", "json", "-q")[1])
        until(lambda: [r["state"] for r in all_()] == ["running"] * n)
        for i in range(n): h.basic_publish("", "s%d" % i, b"x")
        until(lambda: sum(r["forwarded"] for r in all_()) == n)

        def used():
            with open("/proc/%d/stat" % b.process.pid) as f: return sum(map(int, f.read().rsplit(")", 1)[1].split()[11:13]))
        time.sleep(2)
        was = used()
        time.sleep(5)
        percent = (used() - was) * 100 / os.sysconf("SC_CLK_TCK") / 5
        print("     idle: %.1f %% of a processor" % percent)
        assert percent < 10
        c.close()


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
    why = "[error] <0.0.0> Failed to delete shovel 'guarded' on vhost '/', reason: \"Cannot delete protected shovel"
    assert why in open(B.log.name).read()
    assert state("guarded") == "running"
    ctl("delete_shovel", "guarded", "--force")
    until(lambda: state("guarded") == "none")


@test
def commands_on_protected():
    """Those that something else owns; also those that never came to run."""
    owner = {"name": "src", "kind": "queue", "virtual_host": "/"}
    begin(shovel("net", internal=True, internal_owner=owner), "owned")
    why = ("Cannot delete protected shovel 'owned' in virtual host '/'. It was declared as protected, delete it with --force or delete "
           "its owner entity instead: queue 'src' in vhost '/'")
    assert why in ctl("delete_shovel", "owned", code=69)
    assert state("owned") == "running"
    ctl("delete_shovel", "owned", "--force")
    until(lambda: state("owned") == "none")
    out = set_(shovel("net", internal=True, internal_owner=dict(owner, kind="user")), "wrong", code=69)
    assert "kind should be one of" in out, out
    for more in {"password": "forgot"}, {"password": "forgot", "internal_owner": owner}:
        set_(shovel("net", internal=True, **more), "fails")
        until(lambda: state("fails") in ("terminated", "starting"))
        assert "Cannot delete protected shovel 'fails' in virtual host '/'." in ctl("delete_shovel", "fails", code=69)
        assert "fails" in [p["name"] for p in parameters()]
        ctl("delete_shovel", "fails", "--force")
        until(lambda: state("fails") == "none" and not parameters())


@test
def commands_on_failing():
    """What can't connect, or finds no queue, is deleted as any other."""
    nowhere = shovel("net")
    nowhere["src-uri"] = "amqp://foo.invalid"
    set_(nowhere, "a")
    set_(shovel("net_ten", None, None, src_queue="src", dest_address="/queues/nope", dest_predeclared=True), "b")
    for n in "a", "b":
        until(lambda: state(n) == "terminated", 45)
        ctl("delete_shovel", n)
        until(lambda: state(n) == "none")
    assert not parameters()


@test
def protocols():
    for end in "src", "dest":
        d = shovel("net")
        d[end + "-protocol"] = "not-a-real-protocol"
        out = set_(d, code=69)
        assert end + "-protocol should be one of" in out and "not-a-real-protocol" in out, out
        del d[end + "-protocol"]
        begin(d)
        assert status()[{"src": "source", "dest": "destination"}[end] + "_protocol"] == "amqp091", status()
        clear()


@test
def settings():
    """What rabbitmq.conf says: how much a local shovel takes at once, and that shovels are not the plugin's business."""
    global B
    was = B
    try:
        with Broker(sys.argv[2] + "/shovel-settings.log", plugins=["rabbitmq_shovel_management"],
                    config="shovel.local.max_credit = 7\nlog.console.level = debug\n") as B, Amqp() as q:
            q.queue("src")
            q.queue("dst")
            q.publish("src", *("m%d" % i for i in range(1000)))
            q.count("src")
            with alarm():
                set_(shovel("local", ack_mode="on-confirm"))
                until(lambda: status()["state"] == "blocked")
                time.sleep(0.5)
                rows_ = ctl("list_queues", "-q", "--no-table-headers", "name", "messages_ready", "messages_unacknowledged")
                assert "src\t993\t7" in rows_, rows_
                assert status()["pending"] == 7, status()
            assert q.bodies("dst", 1000) == ["m%d" % i for i in range(1000)]
            d = shovel("ten", reconnect_delay=1)
            d["dest-uri"] = "amqp://no.such.host.invalid"
            set_(d, "away")
            log = lambda: open(B.log.name).read()
            until(lambda: "(URI: amqp://no.such.host.invalid): target hostname cannot be resolved (NXDOMAIN)" in log())
            ctl("clear_parameter", "shovel", "away")
            for x in ("Asked to start a dynamic Shovel named 'away' in virtual host '/'",
                      "Shovel 'away' in virtual host '/' will use reconnection delay of 1",
                      "Asked to stop a dynamic Shovel named 'away' in virtual host '/'"): until(lambda: "[debug] <0.0.0> " + x in log())
        for mode in "library", "alternative":
            with Broker(sys.argv[2] + "/shovel-settings-%s.log" % mode, plugins=["rabbitmq_shovel_management"],
                        config="shovel.operating_mode = %s\n" % mode) as B:
                out = set_(shovel("local"), code=69)
                assert "component shovel not found" in out, out
                assert api("GET", "/shovels") == (200, []) and B.alive()
    finally: B = was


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
    said = open(B.log.name).read()
    for x in ("[info] <0.0.0> Asked to restart shovel 'my-dynamic' in vhost 'v' on node 'rabbit@localhost'",
              "[info] <0.0.0> Asked to delete shovel 'my-dynamic' in vhost '/' on node 'rabbit@localhost'",
              "[error] <0.0.0> Shovel with the name 'other' was not found on virtual host 'v'. It may be failing to connect",
              "[error] <0.0.0> Could not find shovel data for shovel 'my-dynamic' in vhost: '/'"): assert x in said, x
    assert {"javascript": ["shovel_management-ejs.js", "shovel.js"]} in api("GET", "/extensions")[1]
    for f in ("shovel.js", "shovel_management-ejs.js"):
        assert urllib.request.urlopen("http://127.0.0.1:%d/js/%s" % (B.management_port, f)).status == 200


def connections(): return api("GET", "/connections")[1]


@test
def direct_connections():
    """The connections of a shovel within the broker are listed, as those that upstream calls direct."""
    ctl("add_user", "worker", "worker")
    ctl("set_permissions", "worker", ".*", ".*", ".*")
    begin(shovel("direct", user="worker"))
    mine = until(lambda: len(connections()) == 2 and connections())
    for c in mine:
        assert (c["protocol"], c["type"], c["user"], c["vhost"], c["node"], c["user_provided_name"], c["user_who_performed_action"]) == \
            ("Direct 0-9-1", "direct", "worker", "/", "rabbit@localhost", "Shovel", "worker"), c
        assert c["name"] == c.get("pid", c["name"]) and c["name"].startswith("<rabbit@localhost."), c
        assert not {"peer_host", "peer_port", "host", "port", "state", "ssl"} & set(c), c
        one = api("GET", "/connections/" + urllib.parse.quote(c["name"], safe=""))
        assert one[0] == 200 and one[1]["name"] == c["name"], one
    chans = until(lambda: len(api("GET", "/channels")[1]) == 2 and api("GET", "/channels")[1])
    assert {c["connection_details"]["name"] for c in chans} == {c["name"] for c in mine}, chans
    assert chans[0]["connection_details"]["peer_host"] == "undefined", chans[0]
    code, its = api("GET", "/connections/%s/channels" % urllib.parse.quote(mine[0]["name"], safe=""))
    assert code == 200 and len(its) == 1, its
    totals = api("GET", "/overview")[1]["object_totals"]
    assert (totals["connections"], totals["channels"]) == (2, 2), totals
    # (`list_connections` has only those that came over the network)
    assert ctl("list_connections", "-q", "pid").split("\n")[1:] in ([], [""]), ctl("list_connections", "-q", "pid")
    assert len(ctl("list_channels", "-q", "--no-table-headers", "pid").split()) == 2
    # one of them is closed by name: the shovel starts again
    assert api("DELETE", "/connections/" + urllib.parse.quote(mine[0]["name"], safe=""))[0] == 204
    until(lambda: mine[0]["name"] not in [c["name"] for c in connections()], 15)
    until(lambda: state() == "running" and len(connections()) == 2, 15)
    # limits hold for them
    clear()
    until(lambda: connections() == [])
    ctl("set_user_limits", "worker", json.dumps({"max-connections": 1}))
    set_(shovel("direct", user="worker", reconnect_delay=0))
    until(lambda: state() == "terminated")
    assert "user connection limit (1) is reached" in open(B.log.name).read()
    ctl("clear_user_limits", "worker", "all")
    ctl("set_vhost_limits", json.dumps({"max-connections": 0}))
    clear()
    set_(shovel("direct", user="worker", reconnect_delay=0))
    until(lambda: state() == "terminated")
    assert "access to vhost '/' refused for user 'worker': vhost connection limit (0) is reached" in open(B.log.name).read()
    ctl("clear_vhost_limits")
    clear()
    # a local one has none
    begin(shovel("local"))
    time.sleep(0.5)
    assert connections() == [] and api("GET", "/channels")[1] == []
    clear()
    ctl("delete_user", "worker")


@test
def slow_destination():
    """More goes out than the other side takes: `flow`, until it does."""
    here = socket.create_server(("127.0.0.1", 0))
    go = threading.Event()
    go.set()

    def pump(a, b, waits):
        try:
            while True:
                if waits: go.wait()
                d = a.recv(65536)
                if not d: break
                b.sendall(d)
        except OSError: pass
        for x in (a, b):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass

    def serve():
        while True:
            try: a = here.accept()[0]
            except OSError: return
            b = socket.create_connection(("127.0.0.1", B.port))
            threading.Thread(target=pump, args=(a, b, True), daemon=True).start()
            threading.Thread(target=pump, args=(b, a, False), daemon=True).start()

    threading.Thread(target=serve, daemon=True).start()
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
        for source in "net", "direct":
            d = shovel(source, ack_mode="on-publish")
            d["dest-uri"] = "amqp://127.0.0.1:%d" % here.getsockname()[1]
            begin(d)
            go.clear()
            q.publish("src", *([b"x" * 100000] * 200))
            until(lambda: state() == "flow", 20)
            go.set()
            until(lambda: q.count("dst") == 200, 30)
            until(lambda: state() == "running")
            q.ch.queue_purge("dst")
            clear()
    here.close()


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


@test
def local_counters():
    """local_to_local_counters, and the rest that upstream counts of its local shovels."""
    names = ["consumers", "publishers", "messages_received_total", "messages_received_confirm_total", "messages_routed_total",
             "messages_unroutable_dropped_total", "messages_unroutable_returned_total", "messages_confirmed_total",
             "messages_delivered_total", "messages_acknowledged_total", "messages_delivered_consume_auto_ack_total"]

    def all_(protocol):
        t = urllib.request.urlopen("http://127.0.0.1:%d/metrics" % B.prometheus_port).read().decode()
        out = []
        for n in names:
            rows = [l for l in t.split("\n") if l.startswith('rabbitmq_global_%s{protocol="%s"' % (n, protocol))]
            assert rows, n
            out.append(sum(int(float(l.rsplit(" ", 1)[1])) for l in rows))
        return out
    start, old = all_("local-shovel"), all_("amqp091")
    assert start[:2] == [0, 0], start
    of = lambda: [n - m for n, m in zip(all_("local-shovel"), start)]
    with Amqp() as q:
        for s in ("a", "b", "c", "d", "e"): q.queue("s" + s)
        for s in "abc": q.queue("d" + s)
        begin(shovel("local", "sa", "da"), "a")
        until(lambda: of()[:2] == [1, 1])
        q.publish("sa", *["m"] * 150)
        until(lambda: of() == [1, 1, 150, 150, 150, 0, 0, 150, 150, 150, 0], 10)
        begin(shovel("local", "sb", "db", ack_mode="on-publish"), "b")
        q.publish("sb", *["m"] * 10)
        until(lambda: of() == [2, 2, 160, 150, 160, 0, 0, 160, 160, 160, 0], 10)
        begin(shovel("local", "sc", "dc", ack_mode="no-ack"), "c")
        q.publish("sc", *["m"] * 10)
        until(lambda: of() == [3, 3, 170, 150, 170, 0, 0, 160, 170, 160, 0], 10)
        # nobody takes these
        begin(shovel("local", "sd", None, dest_exchange="", dest_exchange_key="nowhere"), "d")
        q.publish("sd", *["m"] * 3)
        until(lambda: of() == [4, 4, 173, 153, 170, 3, 0, 163, 173, 163, 0], 10)
        begin(shovel("local", "se", None, dest_exchange="", dest_exchange_key="nowhere", ack_mode="on-publish"), "e")
        q.publish("se", *["m"] * 2)
        until(lambda: of() == [5, 5, 175, 153, 170, 3, 2, 165, 175, 165, 0], 10)
        now = all_("amqp091")
        assert now[2] - old[2] == 175 and now[0] == 0 and now[8] == old[8], now
        for s in "abcde": clear(s)
        until(lambda: of()[:2] == [0, 0])


@test
def names_like_the_route():
    """delete_a_dynamic_shovel_whose_name_starts_with_restart, ..._in_a_vhost_named_restart, restart_... and delete_a_starting_..."""
    ctl("add_vhost", "restart")
    ctl("set_permissions", "-p", "restart", "guest", ".*", ".*", ".*")
    d = shovel("local")
    for vhost, name in (("%2F", "restart-orders"), ("restart", "orders"), ("restart", "restart"), ("%2F", "restart")):
        assert api("PUT", "/parameters/shovel/%s/%s" % (vhost, name), {"value": d}) == (201, None)
        until(lambda: [r["state"] for r in api("GET", "/shovels/" + vhost)[1]] == ["running"])
        assert api("DELETE", "/shovels/vhost/%s/%s/restart" % (vhost, name)) == (204, None)
        assert api("GET", "/parameters/shovel/%s/%s" % (vhost, name))[0] == 200
        until(lambda: [r["state"] for r in api("GET", "/shovels/" + vhost)[1]] == ["running"])
        assert api("DELETE", "/shovels/vhost/%s/%s" % (vhost, name)) == (204, None)
        until(lambda: api("GET", "/shovels/" + vhost)[1] == [])
        assert api("GET", "/parameters/shovel/%s/%s" % (vhost, name))[0] == 404
    with socket.socket() as s:  # it takes connections and says nothing
        s.bind(("127.0.0.1", 0))
        s.listen(5)
        d["src-uri"] = d["dest-uri"] = "amqp://127.0.0.1:%d" % s.getsockname()[1]
        d["src-protocol"] = d["dest-protocol"] = "amqp091"
        assert api("PUT", "/parameters/shovel/%2F/starts", {"value": d}) == (201, None)
        until(lambda: [r["state"] for r in api("GET", "/shovels/%2F")[1]] == ["starting"])
        assert api("DELETE", "/shovels/vhost/%2F/starts") == (204, None)
        until(lambda: api("GET", "/shovels/%2F")[1] == [])


@test
def limits_of_uris():
    """validate_uri_length, validate_uri_connection_timeout"""
    def put(uri, key="src-uri"):
        d = shovel("net")
        d["src-queue"], d["reconnect-delay"] = "none", 0
        d[key] = uri
        code, body = api("PUT", "/parameters/shovel/%2F/u", {"value": d})
        return "" if code in (201, 204) else body["reason"]
    long = lambda n: "amqp://localhost?" + "&" * (n - 17)
    assert put(long(65536)) == ""
    for u in (long(65537), ["amqp://localhost?", long(65537)]): assert "src-uri" in put(u) and "65536" in put(u), put(u)[:200]
    slow = lambda n: "amqp://localhost?connection_timeout=%d" % n
    assert put(slow(180000)) == ""
    assert "src-uri connection_timeout must not exceed 180000 ms" in put(slow(180001))
    assert "dest-uri connection_timeout must not exceed 180000 ms" in put([slow(1000), slow(180001)], "dest-uri")


# ---- AMQP 1.0

@test
def ten_annotations():
    """What a message had from its broker stays with it, and what the shovel says comes to that."""
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
        begin(shovel("ten", dest_add_forward_headers=True, dest_add_timestamp_header=True, dest_application_properties={"a": "b"},
                     dest_properties={"subject": "none"}, dest_message_annotations={"x-c": "d"}))
        c = Client(B.port)
        s = c.session()
        out, back = s.sender("/queues/src"), s.receiver("/queues/dst", 1)
        out.go("", message=message(b"body", annotations={Sym("x-mine"): "1", Sym("x-opt-shovel-name"): "old"}, application={"k": True}))
        m = back.get()
        a = m.section(ANNOTATIONS)
        t = a.pop("x-opt-shovelled-timestamp")
        assert abs(t - time.time() * 1000) < 3000
        assert a == {"x-mine": "1", "x-exchange": "", "x-routing-key": "dst", "x-opt-shovelled-by": "rabbit@localhost",
                     "x-opt-shovel-type": "dynamic", "x-opt-shovel-name": "test"}, a
        assert m.section(APPLICATION_PROPERTIES) == {"k": True} and not m.section(PROPERTIES), m
        # as clients of AMQP 0-9-1 see it
        q.queue("src2")
        begin(shovel("net_ten", "src2", dest_add_forward_headers=True))
        q.publish("src2", "hi", headers={"a": 1}, content_type="t/x", delivery_mode=2)
        back.accept(m)
        back.detach()
        until(lambda: q.count("dst") == 1)
        m, p, b = q.take("dst")
        assert (b, p.content_type, p.delivery_mode, p.headers["a"], p.headers["x-opt-shovel-name"]) == (b"hi", "t/x", 2, 1, "test"), p
        c.close()


@test
def ten_dead_letters():
    """amqp091_to_amqp10_with_dead_lettering"""
    with Amqp() as q:
        q.queue("src", message_ttl=50, dead_letter_exchange="", dead_letter_routing_key="dead")
        q.queue("dead")
        q.publish("src", "hello", message_id="m")
        until(lambda: q.count("dead") == 1)
        for k in ("net_ten", "ten", "ten_net", "ten_local"):
            begin(shovel(k, "dead", k), k)
            m, p, b = q.take(k)
            assert (b, p.message_id) == (b"hello", "m"), p
            clear(k)
            q.queue("dead")
            q.publish("dead", "hello", message_id="m")


@test
def ten_bodies():
    """amqp10_destination, message_prop_conversion: whatever the body is."""
    with Amqp() as q:
        for i, k in enumerate(("ten", "ten_local", "ten_net")):
            q.queue("s" + k)
            q.queue("d" + k)
            begin(shovel(k, "s" + k, "d" + k), k)
            c = Client(B.port)
            s = c.session()
            out, back = s.sender("/queues/s" + k), s.receiver("/queues/d" + k, 9)
            for v in ("text", 5, [1, "two"], {"k": "v"}):
                out.go("", message=message(value=v, properties=[b"id", None, None, "subject"]))
                m = back.get()
                if k != "ten_net": assert m.section(VALUE) == v and m.section(PROPERTIES)[3] == "subject", m
                else: assert m.body or m.section(VALUE), m
            c.close()


@test
def ten_exchanges():
    with Amqp() as q:
        q.ch.exchange_declare("dx", "topic", durable=True)
        q.queue("all")
        q.ch.queue_bind("all", "dx", "#")
        q.queue("src")
        d = shovel("net_ten")
        d["dest-address"] = "/exchanges/dx/k%20ey"
        begin(d)
        q.publish("src", "one")
        m, p, b = q.take("all")
        assert (m.exchange, m.routing_key, b) == ("dx", "k ey", b"one"), m
        # nobody says where it is to go: it stays
        d = shovel("ten_net", dst=None, reconnect_delay=0)
        clear()
        q.publish("src", "two")
        set_(d)
        until(lambda: state() == "terminated")
        assert q.bodies("src", 1) == ["two"]
        begin(dict(d, **{"dest-exchange": "dx", "dest-exchange-key": "x"}))
        q.publish("src", "three")
        m, p, b = q.take("all")
        assert (m.exchange, m.routing_key, b) == ("dx", "x", b"three"), m


@test
def ten_too_large():
    """dest_message_too_large and its like: the message is refused, and the shovel goes on."""
    with Amqp() as q:
        big = "x" * 70000
        end = Peer(max_size=60000)
        for mode, source in (("on-confirm", "net"), ("on-publish", "net"), ("no-ack", "ten"), ("on-confirm", "ten"), ("on-publish", "ten")):
            n = source + mode
            q.queue("src" + n, dead_letter_exchange="", dead_letter_routing_key="dead" + n)
            q.queue("dead" + n)
            d = shovel(source + "_ten", "src" + n, ack_mode=mode, dest_predeclared=True)
            d["dest-uri"] = "amqp://127.0.0.1:%d" % end.port
            begin(d, n)
            q.publish("src" + n, big, "small")
            until(lambda: status(n)["forwarded"] == 1)
            until(lambda: q.count("dead" + n) == (0 if mode == "no-ack" else 1))
            clear(n)
        assert "cannot forward a 70" in open(B.log.name).read()
        assert end.got == [b"small"] * 5, end.got
        end.stop()


@test
def ten_flow():
    """A destination that takes nothing: what comes waits, and goes when it does."""
    with Amqp() as q:
        end = Peer(credit=0)
        d = shovel("net_ten", dest_predeclared=True, reconnect_delay=0)
        d["dest-uri"] = "amqp://127.0.0.1:%d" % end.port
        q.queue("src")
        set_(d)
        until(lambda: state() == "flow")
        q.publish("src", *("m%d" % i for i in range(10)))
        until(lambda: status()["pending"] == 10 and status()["forwarded"] == 0)
        end.credit(4)
        until(lambda: status()["pending"] == 6 and status()["forwarded"] == 4)
        until(lambda: state() == "running")  # (it says that it was in flow for a second more)
        end.credit(6)
        until(lambda: len(end.got) == 10)
        assert end.got == [b"m%d" % i for i in range(10)]
        until(lambda: q.count("src") == 0)
        q.publish("src", "late")
        until(lambda: state() == "terminated", 26)
        assert "credited_timeout" in status()["termination_reason"], status()
        until(lambda: q.count("src") == 1)
        end.stop()


@test
def ten_refused():
    """dest_rejects, dest_releases: the source has it back, and counts the delivery as one that failed."""
    with Amqp() as q:
        for how in (REJECTED, RELEASED, MODIFIED):
            for source in ("net", "ten", "local"):
                n = "%s%d" % (source, how)
                q.queue("dead" + n)
                q.queue("src" + n, queue_type="quorum", delivery_limit=2, dead_letter_exchange="", dead_letter_routing_key="dead" + n)
                end = Peer(how=how)
                d = shovel(source + "_ten", "src" + n, dest_predeclared=True)
                d["dest-uri"] = "amqp://127.0.0.1:%d" % end.port
                begin(d, n)
                q.publish("src" + n, *("m%d" % i for i in range(5)), delivery_mode=2)
                until(lambda: q.count("dead" + n) == 5)
                assert sorted(q.bodies("dead" + n, 5)) == ["m%d" % i for i in range(5)]
                clear(n)
                assert len(end.got) == 15, end.got
                end.stop()


@test
def ten_ends():
    """Why it ended, as upstream says."""
    with Amqp() as q:
        q.queue("src")
        for what, said in (("detach", "{outbound_link_detached,"), ("end", "{'v1_0.error',{symbol"), ("close", "{forced,<<\"bye\">>}")):
            end = Peer(leaves=what)
            d = shovel("ten", dest_predeclared=True, reconnect_delay=0)
            d["dest-uri"] = "amqp://127.0.0.1:%d" % end.port
            begin(d, what)
            q.publish("src", "m")
            until(lambda: status(what)["state"] == "terminated")
            assert said in status(what)["termination_reason"], status(what)
            assert q.bodies("src", 1) == ["m"]
            clear(what)
            end.stop()
        d = shovel("ten", src_predeclared=True, reconnect_delay=0)
        d["src-address"] = "/queues/none"
        set_(d)
        until(lambda: state() == "terminated")
        assert "{inbound_link_detached,{'v1_0.error',{symbol,<<\"amqp:not-found\">>}" in status()["termination_reason"], status()
        assert "none" not in ctl("list_queues", "-q", "--no-table-headers", "name").split("\n")


@test
def ten_validation():
    good = {"src-protocol": "amqp10", "dest-protocol": "amqp10", "src-uri": "amqp://localhost:5672", "dest-uri": "amqp://localhost:5672",
            "src-address": "a", "dest-address": "b"}
    for d, words in (({"src-address": None}, "Key \"src-address\" not found"), ({"dest-address": None}, "Key \"dest-address\" not found"),
                     ({"src-address": 5}, "should be binary"), ({"src-queue": "q"}, "Unrecognised terms"),
                     ({"src-delete-after": "queue-length"}, "should be a number greater than or equal to 0 or \"never\", actually was"),
                     ({"src-delete-after": -1}, "should be a number"), ({"src-delete-after-duration": 0}, "should be a positive integer"),
                     ({"src-delete-after": 5, "ack-mode": "no-ack"}, "Cannot specify 'no-ack' and numerical 'delete-after'"),
                     ({"dest-properties": {"a": 5}}, "should be binary"), ({"prefetch-count": 5}, "Unrecognised terms")):
        v = {k: x for k, x in dict(good, **d).items() if x is not None}
        out = set_(v, code=69)
        assert words in out, (words, out)
    set_(dict(good, **{"src-delete-after": "never", "src-delete-after-duration": 60, "src-prefetch-count": 5, "src-consumer-name": "x",
                       "dest-properties": {"a": "b"}, "dest-predeclared": True}))


@test
def ten_security():
    ctl("add_user", "a", "pass")
    ctl("set_permissions", "a", ".*", ".*", ".*")
    ctl("set_user_tags", "a", "policymaker")

    def put(src, dst="amqp://a:pass@localhost:%d" % B.port):
        got = api("PUT", "/parameters/shovel/%2F/s", {"value": {
            "src-protocol": "amqp10", "dest-protocol": "amqp10", "src-uri": src, "dest-uri": dst, "src-address": "a", "dest-address": "b"}},
            "a", "pass")
        return got[0], (got[1] or {}).get("reason", "")
    good = (201, 204)
    assert put("amqp://a:pass@localhost")[0] in good and put("amqp://b:pass@localhost")[0] in good
    for u in ("amqp://guest:guest@localhost", "amqp://localhost"):
        assert put(u) == (400, "Validation failed\n\nuser \"a\" may not use the credentials of user \"guest\", who can only connect from localhost\n"), put(u)
        assert put("amqp://a:pass@localhost", u)[0] == 400
    code, why = put("amqp://a:pass@localhost?sasl=plain&max_frame_size=1")
    assert code == 400 and "not a valid AMQP 1.0 URI" in why and "pass@" not in why, why


@test
def ten_pages():
    begin(shovel("ten_net", src_consumer_name="my-link"))
    row = api("GET", "/shovels")[1][0]
    assert (row["src_protocol"], row["dest_protocol"], row["src_address"], row["dest_queue"]) == ("amqp10", "amqp091", "/queues/src", "dst")
    assert "src_queue" not in row and row["src_uri"] == "amqp://127.0.0.1:%d" % B.port, row
    links = [c for c in api("GET", "/connections")[1] if c["protocol"] == "AMQP 1-0"]
    assert len(links) == 1 and links[0]["client_properties"]["product"] == "AMQP 1.0 client", links
    assert links[0]["container_id"].startswith("rabbit@localhost_"), links


class Peer:
    """Another end that speaks AMQP 1.0, for one shovel at a time: it takes what is sent to it as it is told to."""
    def __init__(self, credit=100, max_size=None, how=ACCEPTED, leaves=None):
        self.given, self.max_size, self.how, self.leaves, self.got, self.on = credit, max_size, how, leaves, [], True
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(9)
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._run, daemon=True).start()

    def stop(self):
        self.on = False
        self.listener.close()

    def _run(self):
        while self.on:
            try: s = self.listener.accept()[0]
            except OSError: return
            try: self._serve(s)
            except (OSError, AssertionError, struct.error): pass
            s.close()

    def _read(self, n):
        out = b""
        while len(out) < n:
            b = self.s.recv(n - len(out))
            if not b: raise OSError("gone")
            out += b
        return out

    def _send(self, code, fields, kind=0):
        b = enc(D(code, fields))
        self.s.sendall(struct.pack(">IBBH", len(b) + 8, 2, kind, 0) + b)

    def credit(self, n):
        self.given = self.count + n
        self._flow()

    def _flow(self):
        self._send(FLOW, [self.next, 5000, 0, 5000, 0, self.initial, self.given])

    def _serve(self, s):
        self.s, self.count, self.next = s, 0, 0
        assert self._read(8) == b"AMQP\3\1\0\0"
        s.sendall(b"AMQP\3\1\0\0")
        self._send(MECHANISMS, [Arr(["ANONYMOUS"])], 1)
        part = b""
        while True:
            n = self._read(4)
            if n == b"AMQP":
                s.sendall(n + self._read(4))
                continue
            size, = struct.unpack(">I", n)
            body = self._read(size - 4)[4:]
            if not body: continue
            r = Reader(body)
            p = r.value()
            c = p.descriptor
            if c == INIT: self._send(OUTCOME, [UByte(0)], 1)
            elif c == OPEN: self._send(OPEN, ["peer", None, 4096])
            elif c == BEGIN:
                self.next = p[1]
                self._send(BEGIN, [UShort(1), 0, 5000, 5000])
            elif c == ATTACH:
                self.initial = p[9]
                self._send(ATTACH, [p[0], 0, True, p[3], p[4], p[5], p[6], None, None, None, self.max_size and ULong(self.max_size)])
                if self.given: self._flow()
            elif c == TRANSFER:
                self.next = (self.next + 1) & MAX
                if not part: first = p
                part += body[r.at:]
                if p[5]: continue
                self.got.append(b"".join(v.value for v in sections(part) if v.descriptor == DATA))
                part, error = b"", D(ERROR, [Sym("amqp:connection:forced"), "bye"])
                self.count += 1
                if self.leaves == "detach": self._send(DETACH, [0, True, error])
                elif self.leaves == "end": self._send(END, [error])
                elif self.leaves == "close": self._send(CLOSE, [error])
                elif not first[4]: self._send(DISPOSITION, [True, first[1], first[1], True, D(self.how, [])])
            elif c == DETACH and not self.leaves: self._send(DETACH, [0, True])
            elif c == END and not self.leaves: self._send(END, [])
            elif c == CLOSE:
                self._send(CLOSE, [])
                return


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
    metrics = free_port()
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
