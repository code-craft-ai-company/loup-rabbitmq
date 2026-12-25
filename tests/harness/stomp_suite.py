#!/usr/bin/env python3
"""STOMP, after upstream's system_SUITE, connections_SUITE, user_id_SUITE and command_SUITE. Needs `pip install pika`; run
tools/build.sh first. (Upstream's Python suite is run by stomp_python.py.)

    stomp_suite.py all|<test> LOGDIR [web]

With `web`, all that these say goes by WebSockets."""
import functools, json, os, socket, sys, threading, time, traceback, urllib.parse, urllib.request
import pika
from broker import Broker
from stomp_client import Closed, Stomp, WebStomp, encoded

TESTS = []
OVER_WEB = sys.argv[3:] == ["web"]
# These look at bare sockets, or at what lists only the connections by TCP.
TCP_ONLY = ["heartbeats", "commands", "limits_and_settings"]


def test(f):
    TESTS.append((f.__name__, f))
    return f


def versions(f):
    for v in ["1.0", "1.1", "1.2"]:
        TESTS.append(("%s_%s" % (f.__name__, v.replace(".", "_")), functools.partial(f, version=v)))
    return f


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def eventually(f, want, seconds=10):
    until = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        assert time.time() < until, (got, want)
        time.sleep(0.05)


class StompBroker(Broker):
    def __init__(self, log, config="", plugins=()):
        self.stomp_port, self.metrics_port, self.web_port = free_port(), free_port(), free_port()
        if OVER_WEB:
            plugins = list(plugins) + ["rabbitmq_web_stomp"]
            config += "\nweb_stomp.tcp.listener = 127.0.0.1:%d\n" % self.web_port
        super().__init__(log, plugins=["rabbitmq_stomp", "rabbitmq_management", "rabbitmq_prometheus"] + list(plugins),
                         config="stomp.listeners.tcp.1 = 127.0.0.1:%d\nprometheus.tcp.port = %d\n%s"
                                % (self.stomp_port, self.metrics_port, config))
        self.amqp = None

    def client(self, version="1.2", **more):
        if OVER_WEB:
            return WebStomp(self.web_port, version, **more)
        return Stomp(self.stomp_port, version, **more)

    @property
    def channel(self):
        if self.amqp is None or self.amqp.is_closed:
            self.amqp = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", self.port))
        return self.amqp.channel()

    def ctl(self, *args, **more):
        code, out, err = self.tool(*args, **more)
        assert code == 0, (args, out, err)
        return out

    def api(self, path, method="GET", body=None):
        r = urllib.request.Request("http://127.0.0.1:%d/api/%s" % (self.management_port, path), method=method,
                                   data=None if body is None else json.dumps(body).encode(),
                                   headers={"Authorization": "Basic Z3Vlc3Q6Z3Vlc3Q=", "Content-Type": "application/json"})
        data = urllib.request.urlopen(r, timeout=10).read()
        return json.loads(data) if data else None

    def queues(self, vhost="/"):
        out = self.ctl("list_queues", "-q", "-p", vhost, "--formatter", "json", "name", "type", "durable", "exclusive", "auto_delete",
                       "messages_ready", "messages_unacknowledged", "consumers", "arguments")
        return {q["name"]: q for q in json.loads(out)}

    def state(self, name):
        q = self.queues()[name]
        return q["messages_ready"], q["messages_unacknowledged"], q["consumers"]

    def counter(self, name, version, kind=None):
        text = urllib.request.urlopen("http://127.0.0.1:%d/metrics" % self.metrics_port, timeout=10).read().decode()
        want = 'rabbitmq_global_%s{protocol="STOMP %s"' % (name, version)
        if kind:
            want += ',queue_type="rabbit_%s_queue"' % kind
        for line in text.split("\n"):
            if line.startswith(want + "}"):
                return float(line.split(" ")[-1])
        raise AssertionError((name, want))

    def vhost(self, name, kind="classic"):
        self.ctl("add_vhost", name, "--default-queue-type", kind)
        self.ctl("set_permissions", "-p", name, "guest", ".*", ".*", ".*")


def refuses(b, version, message, command, headers, body=b"hello", closes=True, **more):
    c = b.client(version, **more)
    f = c.refused(message, command, headers, body)
    if closes:
        assert c.is_closed()
    return f


# ---- transactions

@versions
def transaction_limits(b, version):
    c = b.client(version)
    for i in range(16):
        c.send("BEGIN", transaction=str(i))
    c.refused("Transaction limit exceeded", "BEGIN", transaction="17")
    c = b.client(version)
    body = b"x" * (2 * 1024 * 1024)
    c.send("BEGIN", transaction="tx1")
    c.send("BEGIN", transaction="tx2")
    for t in ["tx1", "tx2"]:
        for _ in range(32):
            c.send("SEND", {"destination": "/topic/limit", "transaction": t}, body)
    c.refused("Transaction too large", "SEND", {"destination": "/topic/limit", "transaction": "tx2"}, b"x")
    assert c.is_closed()


@test
def transaction_bytes_are_released(b):
    c = b.client()
    body = b"x" * (2 * 1024 * 1024)

    def fill():
        c.send("BEGIN", transaction="tx")
        for _ in range(60):
            c.send("SEND", {"destination": "/topic/released", "transaction": "tx"}, body)
    fill()
    c.ask("COMMIT", transaction="tx")
    fill()
    c.ask("ABORT", transaction="tx")
    fill()
    fill()
    c.ask("SEND", {"destination": "/topic/released"}, body)
    c.ask("COMMIT", transaction="tx")


@versions
def failed_transactions(b, version):
    c = b.client(version)
    c.send("BEGIN", transaction="tx")
    c.send("SEND", {"destination": "/exchange/missing/k", "transaction": "tx"}, "hello")
    c.refused("not_found", "COMMIT", transaction="tx", receipt="commit")
    assert c.is_closed()
    c = b.client(version)
    f = c.refused("Bad transaction", "COMMIT", transaction="\x01" * 60000)
    assert len(f.body) < 256
    c.refused("Missing transaction", "BEGIN")
    c.refused("Bad transaction", "SEND", {"destination": "/topic/x", "transaction": "none"}, "x")
    c.ask("SEND", {"destination": "/topic/x"}, "x")


@versions
def transactions_in_order(b, version):
    c = b.client(version)
    c.ask("SUBSCRIBE", destination="/topic/tx-order", id="s")
    c.send("BEGIN", transaction="tx")
    for i in range(200):
        c.send("SEND", {"destination": "/topic/tx-order", "transaction": "tx"}, str(i))
    c.send("SEND", {"destination": "/topic/tx-order"}, "outside")
    assert c.expect("MESSAGE").body == b"outside"
    # what comes with it waits until it is carried out
    c.raw(encoded("COMMIT", {"transaction": "tx"}) + encoded("SEND", {"destination": "/topic/tx-order"}, b"after"))
    assert [c.expect("MESSAGE").body for _ in range(201)] == [str(i).encode() for i in range(200)] + [b"after"]


# ---- counters

@versions
def counters(b, version):
    c = b.client(version)
    dropped = b.counter("messages_unroutable_dropped_total", version)
    c.ask("SEND", {"destination": "/topic/nobody"}, "hello")
    assert b.counter("messages_unroutable_dropped_total", version) == dropped + 1
    assert (b.counter("publishers", version), b.counter("consumers", version)) == (1, 0)
    delivered = b.counter("messages_delivered_consume_auto_ack_total", version, "classic")
    c.ask("SUBSCRIBE", destination="/topic/counted", id="s")
    received, routed = (b.counter("messages_%s_total" % n, version) for n in ("received", "routed"))
    c.send("SEND", {"destination": "/topic/counted"}, "hello")
    c.expect("MESSAGE")
    assert b.counter("consumers", version) == 1
    assert b.counter("messages_received_total", version) == received + 1
    assert b.counter("messages_routed_total", version) == routed + 1
    assert b.counter("messages_delivered_consume_auto_ack_total", version, "classic") == delivered + 1
    acked = b.counter("messages_acknowledged_total", version, "classic")
    c.ask("SUBSCRIBE", destination="/queue/counted", id="m", ack="client")
    c.send("SEND", {"destination": "/queue/counted"}, "hello")
    c.ask("ACK", c.ack_of(c.expect("MESSAGE")))
    assert b.counter("messages_acknowledged_total", version, "classic") == acked + 1
    c.close()
    eventually(lambda: (b.counter("publishers", version), b.counter("consumers", version)), (0, 0))


@versions
def server_cancels(b, version):
    ch = b.channel
    ch.queue_declare("server-cancel", durable=True)
    c = b.client(version)
    c.ask("SUBSCRIBE", destination="/amq/queue/server-cancel", id="s")
    assert b.counter("consumers", version) == 1
    ch.queue_delete("server-cancel")
    f = c.expect("ERROR", "Server cancelled subscription")
    assert f.headers["subscription"] == "s"
    assert f.body == b"The server has canceled a subscription.\nNo more messages will be delivered for <<\"id='s'\">>.\n", f
    assert b.counter("consumers", version) == 0
    c.ask("SEND", {"destination": "/topic/x"}, "alive")


# ---- what is refused

@versions
def refusals(b, version):
    r = functools.partial(refuses, b, version)
    r("not_found", "SEND", {"destination": "/exchange/non-existent"})
    r("access_refused", "SEND", {"destination": "/queue/amq.reserved"})
    r("access_refused", "SUBSCRIBE", {"destination": "/topic/t", "id": "s", "x-queue-name": "amq.reserved"})
    r("precondition_failed", "SEND", {"destination": "/queue/bad", "x-message-ttl": "60s"})
    r("precondition_failed", "SUBSCRIBE", {"destination": "/topic/t", "id": "s", "x-priority": "abc"})
    r("precondition_failed", "SUBSCRIBE", {"destination": "/topic/t", "id": "s", "x-stream-offset": "offset=abc"})
    r("precondition_failed", "SUBSCRIBE", {"destination": "/queue/bad", "id": "s", "x-expires": "-1"})
    r("precondition_failed", "SUBSCRIBE", {"destination": "/queue/bad", "id": "s", "durable": "maybe"})
    r = functools.partial(r, closes=False)
    r("Missing Header", "SUBSCRIBE", {"destination": "/topic/t", "durable": "True"})
    r("Missing Header", "UNSUBSCRIBE", {"destination": "/topic/t", "durable": "True"})
    for name in ["", " "]:
        r("Invalid x-queue-name", "SUBSCRIBE", {"destination": "/topic/t", "id": "s", "durable": "true", "x-queue-name": name})
    r("Invalid id", "SUBSCRIBE", {"destination": "/topic/t", "id": "/temp-queue/x"})
    r("Invalid destination", "SEND", {"destination": "/temp-queue/foo"})
    r("Invalid destination", "SEND", {"destination": ""})
    r("Invalid header", "SEND", {"destination": "/topic/t", "message-id": "x"})
    f = r("Invalid header", "SUBSCRIBE", {"destination": "/queue/bad", "id": "s", "prefetch-count": "4001"})
    assert f.body == b"prefetch-count must not exceed 4000, got 4001", f
    f = r("Bad command", "FROB", {})
    assert f.body == b'Could not interpret command "FROB"\n', f
    r("No subscription found", "UNSUBSCRIBE", {"id": "none"})
    assert not [q for q in b.queues() if q in ("bad", "amq.reserved")]


@versions
def refused_without_a_new_queue(b, version):
    ch = b.channel
    ch.queue_declare("bound-to-fail", durable=True)
    for i in range(10):
        ch.basic_publish("", "bound-to-fail", b"m")
    about = {"destination": "/exchange/missing-x/key", "id": "s", "durable": "true", "auto-delete": "false", "exclusive": "false"}
    refuses(b, version, "not_found", "SUBSCRIBE", dict(about, **{"x-queue-name": "bound-to-fail"}))
    eventually(lambda: b.state("bound-to-fail"), (10, 0, 0))
    refuses(b, version, "not_found", "SUBSCRIBE", dict(about, **{"x-queue-name": "new-one"}))
    ch.queue_declare("existing-s", durable=True, arguments={"x-queue-type": "stream"})
    for name in ["existing-s", "new-s"]:
        refuses(b, version, "not_implemented", "SUBSCRIBE",
                {"destination": "/queue/" + name, "id": "s", "ack": "auto", "x-queue-type": "stream", "prefetch-count": "1"})
    eventually(lambda: sorted(b.queues()), ["bound-to-fail", "existing-s"])


@versions
def exclusive_queues(b, version):
    ch = b.channel
    name = ch.queue_declare("", exclusive=True).method.queue
    refuses(b, version, "resource_locked", "SUBSCRIBE", {"destination": "/amq/queue/" + name, "id": "s"})
    c = b.client(version)
    c.send("SUBSCRIBE", destination="/queue/own", id="s1", exclusive="true")
    c.send("SUBSCRIBE", destination="/amq/queue/own", id="s2")
    c.send("SEND", {"destination": "/queue/own"}, "hello")
    assert c.expect("MESSAGE").body == b"hello"
    c.close()
    eventually(lambda: "own" in b.queues(), False)


@versions
def words_of_the_world(b, version):
    for name in ["amériques.canada.québec", "भारत.दिल्ली", "ไทย.กรุงเทพ"]:
        f = refuses(b, version, "not_found", "SUBSCRIBE", {"destination": "/exchange/" + name, "id": "s"})
        assert name.encode() in f.body, f
    c = b.client(version)
    c.ask("SUBSCRIBE", destination="/topic/ไทย.*", id="ä")
    c.send("SEND", {"destination": "/topic/ไทย.กรุงเทพ", "ключ": "значение"}, "日本")
    m = c.expect("MESSAGE")
    assert m.body.decode() == "日本" and m.headers["ключ"] == "значение" and m.headers["subscription"] == "ä", m
    # as upstream has it: the bytes of the key, one by one
    assert urllib.parse.unquote(m.headers["destination"]) == "/topic/ไทย.กรุงเทพ", m


@test
def names_lose_their_line_ends(b):
    c = b.client()
    for dest, name in [("/queue/cr-lf-\r\nstripped", "cr-lf-stripped"), ("cr-lf-\r\nbare", "cr-lf-bare")]:
        c.ask("SEND", {"destination": dest}, "hello")
        assert name in b.queues()
        c.send("SUBSCRIBE", destination=dest, id=name)
        assert c.expect("MESSAGE").body == b"hello"
        c.ask("UNSUBSCRIBE", id=name)
    f = c.refused("Invalid destination", "SEND", {"destination": "/queue/\r\n"}, "hello")
    assert f.body == b"Destination cannot be blank", f


@versions
def expirations(b, version):
    ch = b.channel
    q = ch.queue_declare("", exclusive=True).method.queue
    c = b.client(version)
    c.ask("SEND", {"destination": "/amq/queue/" + q, "expiration": "315360000000"}, "hello")
    _, props, body = ch.basic_get(q, True)
    assert props.expiration == "315360000000" and body == b"hello"
    for given, why in [("315360000001", "value_too_large"), ("-1", "value_negative"), ("abc", "no_integer"),
                       ("10abc", "leftover_string"), ("", "no_integer")]:
        for t in [{}, {"transaction": "tx"}]:
            c = b.client(version)
            if t:
                c.send("BEGIN", t)
                c.send("SEND", dict(t, destination="/amq/queue/" + q), "valid")
            f = c.refused("precondition_failed", "SEND", dict(t, destination="/queue/never", expiration=given, receipt="s"), "hello")
            assert ("invalid expiration '%s': " % given).encode() in f.body and why.encode() in f.body, f
            assert c.is_closed()
    assert ch.basic_get(q, True)[0] is None and "never" not in b.queues()


@versions
def permissions(b, version):
    b.ctl("add_user", "foo", "bar")
    b.ctl("set_permissions", "foo", "^stomp|^$", "^(stomp|amq.topic)", "^(stomp|amq.topic)")
    ch = b.channel
    ch.queue_declare("RestrictedQueue", durable=True)
    ch.queue_declare("stomp.existing", durable=True, arguments={"x-dead-letter-exchange": "restricted.x"})
    foo = {"user": "foo", "password": "bar"}
    about = {"id": "s0", "x-dead-letter-exchange": "restricted.x"}
    f = refuses(b, version, "access_refused", "SUBSCRIBE", dict(about, destination="/queue/stomp.restricted"), **foo)
    assert "stomp.restricted" not in b.queues(), f
    b.client(version, **foo).ask("SUBSCRIBE", dict(about, destination="/queue/stomp.existing"))
    b.client(version, **foo).ask("SUBSCRIBE", {"id": "s0", "x-dead-letter-exchange": "stomp.target", "destination": "/queue/stomp.fine"})
    refuses(b, version, "access_refused", "SUBSCRIBE", {"destination": "/amq/queue/RestrictedQueue", "id": "s"}, **foo)
    # to unsubscribe durably deletes the subscription's own queue, whatever queue the frame names
    c = b.client(version, **foo)
    sub = {"destination": "/topic/t", "id": "d", "durable": "true", "auto-delete": "false", "x-queue-name": "stomp.sub"}
    c.ask("SUBSCRIBE", sub)
    c.ask("UNSUBSCRIBE", dict(sub, **{"x-queue-name": "stomp.existing"}))
    eventually(lambda: ("stomp.sub" in b.queues(), "stomp.existing" in b.queues()), (False, True))
    c.ask("SUBSCRIBE", sub)
    b.ctl("set_permissions", "foo", "^$", ".*", ".*")
    assert c.is_closed()
    assert "stomp.sub" in b.queues()


@versions
def user_ids(b, version):
    c = b.client(version)
    c.ask("SUBSCRIBE", destination="/topic/user-id", id="s")
    c.send("SEND", {"destination": "/topic/user-id", "user-id": "guest"}, "x")
    assert c.expect("MESSAGE").headers["user-id"] == "guest"
    f = c.refused("precondition_failed", "SEND", {"destination": "/topic/user-id", "user-id": "other"}, "x")
    assert b"user_id property set to 'other' but authenticated user was 'guest'" in f.body, f


# ---- acknowledgements

def filled(b, c, queue, bodies, ack="client", id="s", **more):
    ch = b.channel
    ch.queue_declare(queue, durable=True)
    c.ask("SUBSCRIBE", {"destination": "/amq/queue/" + queue, "ack": ack, "id": id}, **more)
    got = []
    for x in bodies:
        ch.basic_publish("", queue, x)
        got.append(c.expect("MESSAGE"))
        assert got[-1].body == x, got[-1]
    return got


@versions
def acks_after_unsubscribing(b, version):
    c = b.client(version)
    one, two = filled(b, c, "unsub", [b"one", b"two"], prefetch_count="2")
    c.ask("UNSUBSCRIBE", id="s")
    c.ask("BEGIN", transaction="tx")
    # the second acknowledges the first as well, which is no error in the same transaction
    c.ask("ACK", c.ack_of(two), transaction="tx")
    c.ask("ACK", c.ack_of(one), transaction="tx")
    c.ask("COMMIT", transaction="tx")
    assert b.state("unsub") == (0, 0, 0)
    c.ask("BEGIN", transaction="tx2")
    c.ask("ACK", c.ack_of(one), transaction="tx2")
    c.refused("Message not found", "COMMIT", transaction="tx2")
    [m] = filled(b, c, "unsub", [b"three"], "client-individual", id="t")
    c.ask("UNSUBSCRIBE", id="t")
    c.ask("NACK", c.ack_of(m), requeue="false")
    assert b.state("unsub") == (0, 0, 0)
    [m] = filled(b, c, "unsub", [b"four"], "client-individual", id="u")
    c.ask("UNSUBSCRIBE", id="u")
    c.ask("NACK", c.ack_of(m))
    assert b.state("unsub") == (1, 0, 0)


@versions
def twice_in_a_transaction(b, version):
    c = b.client(version)
    [m] = filled(b, c, "twice", [b"hello"], "client-individual")
    c.send("BEGIN", transaction="tx")
    c.ask("ACK", c.ack_of(m), transaction="tx")
    c.ask("NACK", c.ack_of(m), transaction="tx", requeue="true")
    c.refused("Message not found", "COMMIT", transaction="tx")
    assert b.state("twice") == (0, 0, 1)
    c.ask("SEND", {"destination": "/queue/other"}, "alive")


@versions
def acks_are_for_the_connection(b, version):
    c = b.client(version)
    [one] = filled(b, c, "multi-b", [b"one"], "client-individual", id="b")
    [two] = filled(b, c, "multi-a", [b"two"], "client", id="a")
    c.ask("ACK", c.ack_of(two))
    assert b.state("multi-b") == (0, 0, 1)
    f = c.refused("Message not found", "ACK", c.ack_of(one))
    assert f.body == b"unknown delivery tag 0\n", f


@versions
def acks_that_are_wrong(b, version):
    c = b.client(version)
    [m] = filled(b, c, "forged", [b"x"])
    c.refused("Missing header", "ACK")
    key, value = list(c.ack_of(m).items())[0]
    tag, session, n = value.split("@@")
    assert session == c.connected.headers["session"]
    c.refused("Invalid header", "ACK", {key: "%s@@wrong-session@@%s" % (tag, n)})
    c.refused("Message not found", "ACK", {key: "T_none@@%s@@%s" % (session, n)})
    c.ask("ACK", c.ack_of(m))
    [m] = filled(b, c, "auto", [b"y"], "auto", id="t")
    c.refused("Message not found", "ACK", {key: m.headers["message-id"]})


@versions
def headers_are_the_brokers(b, version):
    c = b.client(version)
    ch = b.channel
    ch.queue_declare("forgery", durable=True)
    c.ask("SUBSCRIBE", destination="/amq/queue/forgery", id="me", ack="client")
    ch.basic_publish("", "forgery", b"hello", pika.BasicProperties(reply_to="somewhere", delivery_mode=2, headers={
        "message-id": "forged", "ack": "forged", "subscription": "forged", "redelivered": "forged", "destination": "forged",
        "n": 5, "s": "text", "t": {"a": 1}}))
    m = c.expect("MESSAGE")
    h = dict(m.headers)
    # (before 1.2 the broker has no such header, and lets it pass)
    assert h.pop("message-id").startswith("T_me@@") and (h.pop("ack") == "forged") == (version != "1.2"), m
    assert h == {"subscription": "me", "redelivered": "false", "destination": "/queue/forgery", "n": "5", "s": "text",
                 "reply-to": "/reply-queue/somewhere", "persistent": "true", "content-length": "5"}, m
    c.close()
    d = b.client(version)
    d.send("SUBSCRIBE", destination="/amq/queue/forgery")
    assert d.expect("MESSAGE").headers["redelivered"] == "true"


# ---- queues

@versions
def queues_of_subscriptions(b, version):
    c = b.client(version)
    about = {"destination": "/topic/durable", "id": "d", "durable": "true", "auto-delete": "false", "ack": "client"}
    for kind in ["classic", "quorum", "stream"]:
        sub = dict(about, **{"x-queue-type": kind, "prefetch-count": "10"})
        c.ask("SUBSCRIBE", sub)
        name, = [q for q in b.queues() if q.startswith("stomp-subscription-")]
        assert (b.queues()[name]["type"], b.queues()[name]["durable"]) == ({"classic": "classic", "quorum": "quorum", "stream": "stream"}[kind], True)
        c.send("SEND", {"destination": "/topic/durable", "receipt": "r0"}, "first")
        assert sorted([c.read().command, c.read().command]) == ["MESSAGE", "RECEIPT"]
        c.raw(encoded("UNSUBSCRIBE", {"id": "d", "destination": "/topic/durable", "durable": "true", "receipt": "r1"})
              + encoded("SUBSCRIBE", dict(sub, receipt="r2")))
        c.receipt("r1")
        c.receipt("r2")
        c.send("SEND", {"destination": "/topic/durable"}, "hello")
        assert c.expect("MESSAGE").body == b"hello"
        c.ask("UNSUBSCRIBE", id="d", durable="true")
        eventually(lambda: [q for q in b.queues() if q.startswith("stomp-")], [])


@versions
def queue_types_of_vhosts(b, version):
    b.vhost("q", "quorum")
    c = b.client(version, vhost="q")
    c.ask("SEND", {"destination": "/queue/a"}, "x")
    c.ask("SEND", {"destination": "/queue/b", "x-queue-type": "classic"}, "x")
    c.ask("SUBSCRIBE", destination="/topic/t", id="t")
    c.ask("SUBSCRIBE", {"destination": "/topic/t", "id": "u", "x-queue-name": "durable", "durable": "true", "auto-delete": "false"})
    # again, from elsewhere
    b.client(version, vhost="q").ask("SEND", {"destination": "/queue/a"}, "x")
    q = b.queues("q")
    assert (q["a"]["type"], q["b"]["type"], q["durable"]["type"]) == ("quorum", "classic", "quorum"), q
    [other] = [x for x in q.values() if x["name"].startswith("stomp-subscription-")]
    assert (other["type"], other["exclusive"], other["auto_delete"]) == ("classic", True, True), other
    f = refuses(b, version, "precondition_failed", "SEND", {"destination": "/queue/b"}, vhost="q")
    assert b"inequivalent arg 'x-queue-type'" in f.body, f


@versions
def what_queues_are_like(b, version):
    c = b.client(version)
    for i, (headers, want) in enumerate([
            ({}, (True, False, False)),
            ({"durable": "true", "exclusive": "true", "auto-delete": "false"}, (False, True, False)),
            ({"durable": "true", "exclusive": "true", "auto-delete": "true"}, (False, True, True)),
            ({"durable": "true", "exclusive": "false", "auto-delete": "true"}, (True, False, True)),
            ({"durable": "true", "exclusive": "true", "auto-delete": "false", "x-queue-type": "quorum"}, (True, False, False)),
            ({"auto-delete": "maybe", "x-expires": "600000"}, (True, False, False))]):
        c.ask("SEND", dict(headers, destination="/queue/like-%d" % i), "x")
        q = b.queues()["like-%d" % i]
        assert (q["durable"], q["exclusive"], q["auto_delete"]) == want, (headers, q)
    assert q["arguments"]["x-expires"] == 600000, q


@versions
def limits_of_queues(b, version):
    b.vhost("few")
    b.client(version, vhost="few").ask("SEND", {"destination": "/queue/a"}, "x")
    b.ctl("set_vhost_limits", "-p", "few", '{"max-queues": 1}')
    b.client(version, vhost="few").ask("SEND", {"destination": "/queue/a"}, "x")
    refuses(b, version, "precondition_failed", "SEND", {"destination": "/queue/b"}, vhost="few")
    refuses(b, version, "precondition_failed", "SEND", {"destination": "/topic/t", "reply-to": "/temp-queue/r"}, vhost="few")


@versions
def replies(b, version):
    ch = b.channel
    q = ch.queue_declare("", exclusive=True).method.queue
    c = b.client(version)
    for i in range(2):
        c.send("SEND", {"destination": "/amq/queue/" + q, "reply-to": "/temp-queue/foo"}, "ping")
    got = []
    eventually(lambda: got.append(ch.basic_get(q, True)) or len([g for g in got if g[0]]), 2)
    tos = {g[1].reply_to for g in got if g[0]}
    assert len(tos) == 1 and list(tos)[0].startswith("amq.gen-"), tos
    ch.basic_publish("", list(tos)[0], b"pong")
    m = c.expect("MESSAGE")
    assert m.body == b"pong" and m.headers["subscription"] == "/temp-queue/foo", m
    c.refused("Message not found", "ACK", {("id" if version == "1.2" else "message-id"): m.headers["message-id"]})
    d = b.client(version)
    d.ask("SEND", {"destination": "/reply-queue/" + list(tos)[0]}, "again")
    assert c.expect("MESSAGE").body == b"again"
    c.close()
    eventually(lambda: list(tos)[0] in b.queues(), False)


@versions
def priorities(b, version):
    ch = b.channel
    ch.queue_declare("prio", durable=True, arguments={"x-max-priority": 5})
    c = b.client(version)
    for p in ["-1", "-1", "2"]:
        c.ask("SEND", {"destination": "/amq/queue/prio", "priority": p}, p)
    c.send("SUBSCRIBE", destination="/amq/queue/prio", id="s")
    got = [c.expect("MESSAGE") for _ in range(3)]
    assert [(m.body, m.headers["priority"]) for m in got] == [(b"2", "2"), (b"-1", "0"), (b"-1", "0")], got


@versions
def consumer_priorities(b, version):
    b.channel.queue_declare("sac", durable=True, arguments={"x-queue-type": "quorum", "x-single-active-consumer": True})
    c, d = b.client(version), b.client(version)
    c.ask("SUBSCRIBE", destination="/amq/queue/sac", id="s")
    d.ask("SUBSCRIBE", {"destination": "/amq/queue/sac", "id": "s", "x-priority": "10"})
    b.channel.basic_publish("", "sac", b"hello")
    assert d.expect("MESSAGE").body == b"hello"


@versions
def filters_of_streams(b, version):
    c = b.client(version)
    sub = {"destination": "/topic/none", "x-queue-name": "filtered", "x-queue-type": "stream", "x-stream-filter-size-bytes": "32",
           "durable": "true", "auto-delete": "false", "id": "1", "prefetch-count": "1", "ack": "client"}
    c.ask("SUBSCRIBE", sub)
    c.ask("UNSUBSCRIBE", id="1")
    n = 300
    for value in ["apple", None, "orange"]:
        for i in range(n):
            c.send("SEND", dict({"destination": "/amq/queue/filtered", "receipt": str(i)},
                                **({"x-stream-filter-value": value} if value else {})), "hello")
        for i in range(n):
            c.expect("RECEIPT")

    def read(**more):
        h = {"destination": "/amq/queue/filtered", "id": "0", "ack": "client", "prefetch-count": "10", "x-stream-offset": "first"}
        c.send("SUBSCRIBE", h, **more)
        got = {}
        try:
            while True:
                m = c.read(1)
                c.send("ACK", c.ack_of(m))
                v = m.headers.get("x-stream-filter-value")
                got[v] = got.get(v, 0) + 1
        except socket.timeout:
            c.ask("UNSUBSCRIBE", id="0")
        return got
    got = read(x_stream_filter="apple")
    assert got["apple"] == n and sum(got.values()) < 3 * n, got
    got = read(x_stream_filter="apple,orange")
    assert (got["apple"], got["orange"]) == (n, n) and sum(got.values()) < 3 * n, got
    got = read(x_stream_filter="apple", x_stream_match_unfiltered="true")
    assert (got["apple"], got[None]) == (n, n) and sum(got.values()) < 3 * n, got
    b.channel.queue_declare("classic-one", durable=True)
    refuses(b, version, "precondition_failed", "SUBSCRIBE", {"destination": "/amq/queue/classic-one", "id": "s", "x-stream-offset": "first"})


# ---- connections

@versions
def connecting(b, version):
    c = b.client(version, heart_beat="2500,500")
    h = c.connected.headers
    assert (h["version"], h["heart-beat"], h["server"]) == (version, "1000,2000", "RabbitMQ/4.4.2"), c.connected
    c.raw(b"\n")
    c.send("CONNECT", {"accept-version": version})
    assert c.is_closed()
    for more, body in [({"user": "guest", "password": "wrong"}, b"Access refused for user 'guest'"),
                       ({"vhost": "none"}, b"Virtual host 'none' access denied")]:
        try:
            b.client(version, **more)
        except AssertionError as e:
            f = e.args[0]
            assert (f.command, f.headers["message"], f.body) == ("ERROR", "Bad CONNECT", body), f
        else:
            raise AssertionError("it was let in")
    c = b.client(connect=False)
    f = c.refused("Version mismatch", "CONNECT", {"accept-version": "2.0"})
    assert f.body == b"Supported versions are 1.0,1.1,1.2\n" and f.headers["version"] == "1.0,1.1,1.2", f
    f = c.refused("Illegal command", "SEND", {"destination": "/topic/t"}, "x")
    assert f.body == b"You must log in using CONNECT first", f
    f = c.refused("Bad CONNECT", "STOMP", {"accept-version": version})
    assert f.body == b"No login or passcode provided", f
    c.send("STOMP", {"accept-version": version, "login": "guest", "passcode": "guest"})
    c.expect("CONNECTED")
    c.send("DISCONNECT", receipt="bye")
    c.receipt("bye")
    assert c.is_closed()


@test
def heartbeats(b):
    c = b.client(heart_beat="0,1000")
    time.sleep(2.5)
    c.socket.settimeout(1)
    assert c.data + c.socket.recv(100) in (b"\n" * n for n in range(2, 8))
    c = b.client(heart_beat="1000,0")
    begun = time.time()
    assert c.is_closed() and 1.5 < time.time() - begun < 5, time.time() - begun


@test
def what_is_no_stomp(b):
    for data in [b"\x16\x03\x01\x02\x00", b"\rCONNECT\n\n\0", b"A" * 40, b"CONNECT\nx\n\n\0", b"CONNECT\na:\xff\n\n\0",
                 b"SEND\n" + b"a:b" * 30000 + b"\n"]:
        c = b.client(connect=False)
        try:
            c.raw(data)
        except OSError:
            pass
        assert c.is_closed(), data[:30]
    c = b.client()
    try:
        c.raw(encoded("SEND", {"destination": "/topic/x"}, b"x" * 4194304))
    except OSError:
        pass
    assert c.is_closed()
    c = b.client()
    c.ask("SEND", {"destination": "/topic/x"}, b"x" * 4194000)
    # byte by byte
    c.ask("SUBSCRIBE", destination="/topic/bytes", id="s")
    for x in b"\r\n" + encoded("SEND", {"destination": "/topic/bytes"}, b"a\0b"):
        c.raw(bytes([x]))
    assert c.expect("MESSAGE").body == b"a\0b"


@test
def commands(b):
    c = b.client("1.1")
    c.ask("SEND", {"destination": "/topic/x"}, "x")
    name = "%s:%d -> 127.0.0.1:%d" % (*c.socket.getsockname(), b.stomp_port)
    out = b.ctl("list_stomp_connections", "-q")
    assert out == "session_id\tconn_name\n%s\t%s\n" % (c.connected.headers["session"], name), out
    out = b.ctl("list_stomp_connections", "-q", "--no-table-headers", "user", "version", "implicit_connect", "auth_login", "auth_mechanism",
                "connection_state", "channels", "ssl")
    assert out == "guest\t1.1\tfalse\tguest\tstomp_headers\trunning\t1\tfalse\n", out
    assert "Listing STOMP connections ..." in b.ctl("list_stomp_connections", "--verbose")
    code, out, err = b.tool("list_stomp_connections", "nothing")
    assert code == 64 and "nothing" in err, (code, out, err)
    assert "stomp" in b.ctl("listeners", script="rabbitmq-diagnostics")
    eventually(lambda: [(x["name"], x["protocol"], x["user"], x["state"]) for x in b.api("connections")],
               [(name, "STOMP 1.1", "guest", "running")])
    assert b.ctl("list_connections", "-q", "--no-table-headers", "name", "protocol") in ("", "%s\tSTOMP 1.1\n" % name)
    b.api("connections/" + urllib.parse.quote(name, safe=""), "DELETE")
    assert c.is_closed()
    c = b.client()
    b.ctl("close_all_connections", "bye")
    assert c.is_closed()


@test
def alarms(b):
    c, d = b.client(), b.client()
    d.ask("SUBSCRIBE", destination="/topic/alarm", id="s")
    b.ctl("set_vm_memory_high_watermark", "0.000001")
    eventually(lambda: "memory" in b.ctl("status").lower(), True)
    time.sleep(1)
    c.send("SEND", {"destination": "/topic/alarm"}, "one")
    c.send("SEND", {"destination": "/topic/alarm"}, "two")
    # the first is read, and then it is known that this one publishes
    assert d.expect("MESSAGE").body == b"one"
    assert d.is_quiet(1)
    b.ctl("set_vm_memory_high_watermark", "0.6")
    assert d.expect("MESSAGE").body == b"two"


@test
def limits_and_settings(b, own=True):
    with StompBroker(None, "stomp.max_connections = 1\nstomp.hide_server_info = true\nstomp.default_nack_requeue = false\n"
                           "stomp.default_topic_exchange = my.topics\nstomp.max_prefetch_count = 5\nstomp.login_timeout = 1000\n"
                           "max_message_size = 1024\nstomp.default_vhost = other\n") as x:
        x.vhost("other")
        x.channel.exchange_declare("my.topics", "topic", durable=True)
        c = x.client()
        assert "server" not in c.connected.headers
        c.ask("SUBSCRIBE", destination="/topic/a", id="s", ack="client")
        x.channel.basic_publish("my.topics", "a", b"hello")
        m = c.expect("MESSAGE")
        assert m.headers["destination"] == "/exchange/my.topics/a", m
        c.ask("NACK", c.ack_of(m))
        assert c.is_quiet()
        c.refused("Invalid header", "SUBSCRIBE", {"destination": "/topic/b", "id": "t", "prefetch-count": "6"})
        c.send("SEND", {"destination": "/topic/a"}, b"x" * 2000)
        assert c.is_closed()
        silent = x.client(connect=False)
        begun = time.time()
        assert silent.is_closed() and 0.8 < time.time() - begun < 4
        c = x.client(connect=False)
        c.send("CONNECT", {"accept-version": "1.2", "login": "guest", "passcode": "guest"})
        c.expect("CONNECTED")
        assert x.ctl("list_stomp_connections", "-q", "--no-table-headers", "user") == "guest\n"
        y = x.client(connect=False)
        y.send("CONNECT", {"login": "guest", "passcode": "guest"})
        f = y.expect("ERROR", "Bad CONNECT")
        assert f.body == b"Connection refused: node connection limit reached", f


@test
def many_messages(b):
    c, d = b.client(), b.client()
    n = 20000
    d.ask("SUBSCRIBE", {"destination": "/queue/many", "id": "s", "ack": "client", "prefetch-count": "500"})
    body = b"x" * 100
    begun = time.time()
    c.raw(b"".join(encoded("SEND", {"destination": "/queue/many", "receipt": str(i)}, body) for i in range(n)))
    reader = threading.Thread(target=lambda: [c.receipt(str(i)) for i in range(n)])
    reader.start()
    for i in range(n):
        m = d.expect("MESSAGE")
        if i % 100 == 99:
            d.send("ACK", d.ack_of(m))
    reader.join()
    print("   %d messages in %.1f s" % (n, time.time() - begun))
    d.ask("UNSUBSCRIBE", id="s")
    assert b.state("many") == (0, 0, 0)


def main():
    what, logs = sys.argv[1], sys.argv[2]
    failed = 0
    for name, f in TESTS:
        if what not in ("all", name) and not name.startswith(what + "_1_"):
            continue
        if OVER_WEB and name in TCP_ONLY:
            continue
        begun = time.time()
        b = StompBroker(os.path.join(logs, "stomp_%s.log" % name))
        try:
            f(b)
            assert b.alive(), "the broker is gone"
            print("PASS %s (%.1f s)" % (name, time.time() - begun), flush=True)
        except Exception:
            failed += 1
            print("FAIL %s" % name, flush=True)
            traceback.print_exc()
        finally:
            b.stop()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
