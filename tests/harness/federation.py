#!/usr/bin/env python3
"""Federation of exchanges and queues, after upstream's exchange_SUITE, queue_SUITE, link_startup_shutdown_SUITE, unit_inbroker_SUITE,
upstream_validation_SUITE, triangular_bidirectional_exchange_federation_SUITE, federation_mgmt_SUITE, the suites of the two commands and
prometheus_rabbitmq_federation_collector_SUITE. Needs `pip install pika`; run tools/build.sh first. Most upstreams are other virtual hosts
of the same broker."""
import base64, json, os, socket, sys, time, traceback, urllib.error, urllib.parse, urllib.request
import pika
from pika.exceptions import ChannelClosedByBroker
from broker import Broker
from ports import free_port

B = None
TESTS, PLUGINS = [], ["rabbitmq_consistent_hash_exchange", "rabbitmq_federation_management", "rabbitmq_federation_prometheus"]


def test(f):
    TESTS.append((f.__name__, f))
    return f


def until(f, seconds=10):
    end = time.time() + seconds
    while True:
        got = f()
        if got: return got
        if time.time() > end: raise AssertionError("not in time")
        time.sleep(0.03)


def ctl(*a, code=0, b=None, script="rabbitmqctl"):
    got, out, err = (b or B).tool(*a, script=script)
    assert got == code, (a, got, out, err)
    return out + err


def vhost(name):
    ctl("add_vhost", name)
    ctl("set_permissions", "-p", name, "guest", ".*", ".*", ".*")


class Amqp:
    def __init__(self, vhost="/", b=None): self.vhost, self.b = vhost, b or B

    def __enter__(self):
        self.c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", self.b.port, self.vhost))
        self.ch = self.c.channel()
        return self

    def __exit__(self, *x):
        if self.c.is_open: self.c.close()

    def exchange(self, name="fed", kind="topic", **a): self.ch.exchange_declare(name, kind, durable=True, arguments=a or None)

    def queue(self, name="q", kind="classic", **a):
        self.ch.queue_declare(name, durable=True, arguments=dict({"x-queue-type": kind}, **a))
        return name

    def bind(self, q="q", x="fed", key="#", **a): self.ch.queue_bind(q, x, key, a or None)

    def publish(self, x, key, *bodies, **p):
        for b in bodies: self.ch.basic_publish(x, key, b.encode(), pika.BasicProperties(**p))

    def take(self, q="q", seconds=10):
        end = time.time() + seconds
        while time.time() < end:
            m, p, b = self.ch.basic_get(q, auto_ack=True)
            if m: return m, p, b.decode()
            time.sleep(0.02)
        raise AssertionError("nothing in " + q)

    def bodies(self, q="q", n=1, seconds=20): return [self.take(q, seconds)[2] for _ in range(n)]

    def empty(self, q="q", seconds=0.4):
        time.sleep(seconds)
        assert self.ch.queue_declare(q, passive=True).method.message_count == 0

    def consume(self, q, got, priority=None, **k):
        self.ch.basic_consume(q, lambda c, m, p, b: got.append((m, p, b.decode())), auto_ack=True,
                              arguments=None if priority is None else {"x-priority": priority}, **k)

    def pump(self, f, seconds=10):
        def g():
            self.c.process_data_events(0.01)
            return f()
        return until(g, seconds)


def uri(vhost="up", b=None, user="guest"): return "amqp://%s:guest@127.0.0.1:%d/%s" % (user, (b or B).port, urllib.parse.quote(vhost, safe=""))


def upstream(name="up", vhost=None, on="/", at=None, code=0, **more):
    d = {"uri": at or uri(vhost or name)}
    d.update({k.replace("_", "-"): v for k, v in more.items()})
    return ctl("set_parameter", "-p", on, "federation-upstream", name, json.dumps(d), code=code)


def policy(name="fed", pattern="^fed", on="/", to="exchanges", **d):
    ctl("set_policy", "-p", on, "--apply-to", to, name, pattern, json.dumps({k.replace("_", "-"): v for k, v in (d or {
        "federation_upstream_set": "all"}).items()}))


def rows(b=None): return json.loads(ctl("federation_status", "--formatter", "json", "-q", b=b))


def running(n=1, seconds=10, b=None):
    try: until(lambda: len(r := rows(b)) == n and all(x["status"] == "running" for x in r), seconds)
    except AssertionError: raise AssertionError(rows(b))
    return rows(b)


def again(was):
    """The links were started anew: that can be seen after a second."""
    until(lambda: [r["last_changed"] for r in rows()] != [r["last_changed"] for r in was])
    return running(len(was))


def names(what, vhost="up", b=None):
    return [l for l in ctl("list_" + what, "-p", vhost, "name", "-q", "--no-table-headers", b=b).split("\n") if l]


def linked(vhost="up", what="exchanges"): return [n for n in names(what, vhost) if n.startswith("federation: ")]


def bound(vhost, x, n):
    """The bindings of the exchange upstream that a link made."""
    def f():
        t = ctl("list_bindings", "-p", vhost, "source_name", "destination_name", "destination_kind", "routing_key", "-q", "--no-table-headers")
        got = [l.split("\t") for l in t.split("\n") if l]
        return sorted(g[3] for g in got if g[0] == x and g[1].startswith("federation: "))
    until(lambda: len(f()) == n)
    return f()


def api(method, path, body=None, user="guest", raw=False):
    r = urllib.request.Request("http://127.0.0.1:%d%s%s" % (B.management_port, "" if raw else "/api", path), method=method,
                               data=None if body is None else json.dumps(body).encode())
    r.add_header("Authorization", "Basic " + base64.b64encode(("%s:%s" % (user, user)).encode()).decode())
    try:
        with urllib.request.urlopen(r, timeout=10) as a:
            t = a.read()
            return a.status, t if raw else json.loads(t) if t else None
    except urllib.error.HTTPError as e:
        t = e.read()
        try: return e.code, json.loads(t)
        except ValueError: return e.code, t


# ---- exchanges

@test
def exchange_simple():
    """In all modes; and what a link has upstream."""
    with Amqp() as d, Amqp("up") as u:
        for mode in ("on-confirm", "on-publish", "no-ack"):
            for channels in ("multiple", "single"):
                for kind in ("classic", "quorum"):
                    x = "fed.%s.%s.%s" % (mode, channels, kind)
                    d.exchange(x)
                    d.queue(x)
                    d.bind(x, x, "a.*")
                    upstream(ack_mode=mode, channel_use_mode=channels, queue_type=kind)
                    policy(pattern="^" + x + "$", federation_upstream="up")
                    running()
                    assert x in names("exchanges")
                    q = "federation: %s -> %s:/:%s" % (x, B.cluster_name, x)
                    assert linked(what="queues") == [q]
                    assert linked() in ([q + " A"], [q + " B"]), linked()
                    u.publish(x, "a.b", *("m%d" % i for i in range(200)))
                    u.publish(x, "b.b", "not")
                    assert d.bodies(x, 200) == ["m%d" % i for i in range(200)]
                    d.empty(x, 0.1)
                    ctl("clear_policy", "fed")
                    until(lambda: linked() == [] and linked(what="queues") == [] and rows() == [])


@test
def exchange_headers():
    with Amqp() as d, Amqp("up") as u:
        d.exchange()
        d.queue()
        d.bind()
        upstream()
        policy(federation_upstream="up")
        r = running()
        u.publish("fed", "k", "hi", headers={"mine": 1}, user_id="guest", message_id="7", delivery_mode=2)
        m, p, b = d.take()
        assert (m.exchange, m.routing_key, p.message_id, p.delivery_mode, p.user_id) == ("fed", "k", "7", 2, None)
        h = p.headers
        assert h["mine"] == 1
        assert h["x-received-from"] == [{"uri": "amqp://127.0.0.1:%d/up" % B.port, "exchange": "fed", "redelivered": False,
                                         "cluster-name": B.cluster_name, "vhost": "up"}], h
        time.sleep(1.1)
        upstream(trust_user_id=True)
        again(r)
        u.publish("fed", "k", "hi", user_id="guest", headers={"x-received-from": "no list"})
        m, p, b = d.take()
        assert p.user_id == "guest" and len(p.headers["x-received-from"]) == 1 and p.headers["x-invalid-headers"] == {
            "x-received-from": ["no list"]}, p.headers


@test
def exchange_upstream_settings():
    """What the queue and the exchange of a link are declared with, and that the settings of a set go first."""
    with Amqp() as d:
        d.exchange()
        d.exchange("fed.args", "x-consistent-hash")
        upstream(expires=60000, message_ttl=5000, max_hops=3, exchange="other", prefetch_count=7)
        ctl("set_parameter", "federation-upstream-set", "s", '[{"upstream":"up","max-hops":2},{"upstream":"nothing"}]')
        policy(federation_upstream_set="s")
        running(2)
        assert "other" in names("exchanges")
        qs = json.loads(ctl("list_queues", "-p", "up", "name", "arguments", "durable", "--formatter", "json", "-q"))
        assert len(qs) == 2, qs
        for q in qs:
            assert q["durable"] and str(q["arguments"]).count("x-expires") == 1 and "60000" in str(q["arguments"]) and \
                "5000" in str(q["arguments"]) and "federation" in str(q["arguments"]), q
        x = [x for x in api("GET", "/exchanges/up")[1] if x["name"].startswith("federation: ")]
        assert len(x) == 2
        assert all((y["type"], y["durable"], y["auto_delete"], y["internal"]) == ("x-federation-upstream", True, True, True) for y in x), x
        assert x[0]["arguments"] == {"x-max-hops": 2, "x-downstream-name": B.cluster_name, "x-downstream-vhost": "/",
                                     "x-internal-purpose": "federation"}
        c = [c for c in api("GET", "/consumers/up")[1]]
        assert [k["prefetch_count"] for k in c] == [7, 7]
        # (each link has one over the network and one within the broker)
        n = sorted((k["type"], k["client_properties"].get("connection_name", "")) for k in api("GET", "/connections")[1])
        n = [x for x in n if x[1]]
        assert n == [(t, "Federation link (upstream: up, policy: fed)") for t in ("direct", "direct", "network", "network")], n


@test
def exchange_type_declared():
    """An exchange that is not there upstream is made like the one here."""
    with Amqp() as d:
        d.exchange("fed.h", "x-consistent-hash", **{"hash-header": "h"})
        upstream()
        policy(federation_upstream="up")
        running()
        x = api("GET", "/exchanges/up/fed.h")[1]
        assert (x["type"], x["durable"], x["arguments"]) == ("x-consistent-hash", True, {"hash-header": "h"}), x


@test
def exchange_multiple_upstreams():
    with Amqp() as d, Amqp("up") as u, Amqp("up2") as v:
        d.exchange()
        d.queue()
        d.bind()
        upstream()
        upstream("up2")
        upstream("other")
        ctl("set_parameter", "federation-upstream-set", "s", '[{"upstream":"up"},{"upstream":"up2"}]')
        for how, n in (({"federation_upstream_set": "s"}, 2), ({"federation_upstream_set": "all"}, 3), ({"federation_upstream_pattern": "^up"}, 2)):
            policy(**how)
            until(lambda: len(rows()) == n)
            running(n)
            u.publish("fed", "k", "one")
            v.publish("fed", "k", "two")
            assert sorted(d.bodies(n=2)) == ["one", "two"], how


@test
def exchange_multiple_uris():
    """Those that lead nowhere are tried, too, and another one is taken then."""
    with Amqp() as d, Amqp("up") as u:
        d.exchange()
        d.queue()
        d.bind()
        ctl("set_parameter", "federation-upstream", "up", json.dumps({"uri": ["amqp://127.0.0.1:1/up", uri()], "reconnect-delay": 0.1}))
        policy(federation_upstream="up")
        running(seconds=20)
        u.publish("fed", "k", "one")
        assert d.bodies() == ["one"]


@test
def exchange_multiple_downstreams():
    with Amqp("up") as u, Amqp() as d:
        for i in range(8):
            d.exchange("fed.%d" % i)
            d.queue("q%d" % i)
            d.bind("q%d" % i, "fed.%d" % i)
        upstream(exchange="one")
        policy(federation_upstream="up")
        running(8)
        u.publish("one", "k", "x")
        for i in range(8): assert d.bodies("q%d" % i) == ["x"]
        assert len(linked()) == 8


@test
def exchange_bindings():
    """They follow those of the exchange here."""
    with Amqp() as d, Amqp("up") as u:
        d.exchange()
        upstream()
        policy(federation_upstream="up")
        running()
        assert bound("up", "fed", 0) == []
        d.queue("a")
        d.queue("b")
        for k in ("k1", "k2"):
            d.bind("a", "fed", k)
            d.bind("b", "fed", k)
        assert bound("up", "fed", 2) == ["k1", "k2"]
        d.ch.queue_unbind("a", "fed", "k1")
        time.sleep(0.2)
        assert bound("up", "fed", 2) == ["k1", "k2"]
        d.ch.queue_unbind("b", "fed", "k1")
        assert bound("up", "fed", 1) == ["k2"]
        d.bind("a", "fed", "k1", **{"x-y": 1})
        d.bind("a", "fed", "k1", **{"x-y": 2})
        assert bound("up", "fed", 3) == ["k1", "k1", "k2"]
        d.ch.queue_delete("a")
        assert bound("up", "fed", 1) == ["k2"]
        d.ch.queue_delete("b")
        bound("up", "fed", 0)
        # exchanges, too
        d.exchange("then", "fanout")
        d.queue()
        d.bind("q", "then", "")
        d.ch.exchange_bind("then", "fed", "e")
        assert bound("up", "fed", 1) == ["e"]
        u.publish("fed", "e", "x")
        assert d.bodies() == ["x"]
        for i in range(300): d.bind("q", "fed", "n%d" % i)
        bound("up", "fed", 301)


@test
def exchange_binding_nowait():
    with Amqp() as d, Amqp("up") as u:
        d.exchange()
        d.queue()
        d.bind()
        upstream(bind_nowait=True)
        policy(federation_upstream="up")
        running()
        bound("up", "fed", 1)
        u.publish("fed", "e", "x")
        assert d.bodies() == ["x"]


@test
def exchange_not_federated():
    """Internal ones and the default one, whatever policies say."""
    with Amqp() as d:
        d.ch.exchange_declare("fed.internal", "topic", internal=True, durable=True)
        d.exchange()
        upstream()
        policy(pattern=".*", federation_upstream="up")
        until(lambda: len(rows()) >= 6)
        time.sleep(0.5)
        got = sorted(r["exchange"] for r in running(len(rows())))
        assert "" not in got and "fed.internal" not in got and "amq.rabbitmq.trace" not in got and "fed" in got and "amq.topic" in got, got


def chain(vhosts, hops, x="fed", back=False):
    for a, b in zip(vhosts, vhosts[1:]):
        upstream("from-" + a, a, on=b, max_hops=hops)
        if back: upstream("from-" + b, b, on=a, max_hops=hops)
    for v in vhosts:
        with Amqp(v) as d:
            d.exchange(x)
            d.queue()
            d.bind("q", x)
    for v in vhosts: policy(on=v)


@test
def exchange_max_hops():
    """a -> b -> c -> d: a binding goes as far back as messages may come."""
    for v in "abcd": vhost(v)
    chain("abcd", 2)
    running(3)
    bound("c", "fed", 1)
    # (what is bound in d is seen in b, and what is bound in c, in a)
    until(lambda: [k for k in bound("b", "fed", 2)])
    bound("a", "fed", 2)
    with Amqp("a") as a, Amqp("b") as b, Amqp("c") as c, Amqp("d") as d:
        a.publish("fed", "k", "one")
        assert [x.bodies() for x in (a, b, c)] == [["one"]] * 3
        d.empty()
        b.publish("fed", "k", "two")
        m, p, t = d.take()
        assert t == "two" and [e["vhost"] for e in p.headers["x-received-from"]] == ["c", "b"], p.headers
        assert c.bodies() == ["two"] and b.bodies() == ["two"]
        a.empty()


@test
def exchange_both_ways():
    """Nobody gets a message twice, however far they may go."""
    for v in "abc": vhost(v)
    chain("abca"[:3], 5, back=True)
    upstream("from-a", "a", on="c", max_hops=5)
    upstream("from-c", "c", on="a", max_hops=5)
    running(6)
    time.sleep(1)
    with Amqp("a") as a, Amqp("b") as b, Amqp("c") as c:
        for x, t in ((a, "1"), (b, "2"), (c, "3")): x.publish("fed", "k", t)
        time.sleep(1)
        for x in (a, b, c):
            n = x.ch.queue_declare("q", passive=True).method.message_count
            got = x.bodies(n=n)
            assert set(got) == {"1", "2", "3"}, got
            # (a message may come both ways round, but never to where it was)
            assert n <= 5, got


@test
def exchange_malformed_bindings():
    with Amqp() as d, Amqp("up") as u:
        d.exchange()
        d.queue()
        for i, h in enumerate(("text", 5, [], ["text"], [{"hops": "x"}], [{"cluster-name": 1, "vhost": 2, "hops": -4}])):
            d.bind("q", "fed", "bad%d" % i, **{"x-bound-from": h})
        d.bind("q", "fed", "good")
        # (somebody else's binding with one more hop left)
        d.bind("q", "fed", "far", **{"x-bound-from": [{"cluster-name": "else", "vhost": "/", "exchange": "/:e A", "hops": 2}]})
        d.bind("q", "fed", "seen", **{"x-bound-from": [{"cluster-name": B.cluster_name, "vhost": "up", "exchange": "e", "hops": 9}]})
        upstream(max_hops=5)
        policy(federation_upstream="up")
        running()
        assert bound("up", "fed", 2) == ["far", "good"]
        u.publish("fed", "good", "x")
        assert d.bodies() == ["x"]
        b = [b for b in api("GET", "/exchanges/up/fed/bindings/source")[1] if b["routing_key"] == "far"][0]
        f = b["arguments"]["x-bound-from"]
        assert f[0]["hops"] == 1 and f[0]["cluster-name"] == B.cluster_name and f[0]["vhost"] == "/" and f[0]["exchange"][:6] == "/:fed " \
            and f[1]["cluster-name"] == "else", f


@test
def exchange_restart_loses_nothing():
    with Amqp() as d, Amqp("up") as u:
        d.exchange()
        d.queue()
        d.bind()
        upstream(reconnect_delay=0)
        policy(federation_upstream="up")
        i = running()[0]["id"]
        before = linked()
        n = 0
        for _ in range(3):
            # (the upstream closes the link's connection)
            u.publish("fed", "k", *("m%d" % (n + k) for k in range(50)))
            for c in api("GET", "/connections")[1]:
                if "Federation" in c["client_properties"].get("connection_name", ""):
                    api("DELETE", "/connections/" + urllib.parse.quote(c["name"]))
            u.publish("fed", "k", *("m%d" % (n + 50 + k) for k in range(50)))
            n += 100
            time.sleep(0.3)
            running()
        got = set()
        end = time.time() + 10
        while len(got) < n and time.time() < end: got.add(d.take()[2])
        assert got == {"m%d" % k for k in range(n)}
        assert len(linked()) == 1 and linked() != before and rows()[0]["id"] == i


@test
def exchange_cleanup():
    with Amqp() as d, Amqp("up") as u:
        d.exchange()
        d.queue()
        d.bind()
        upstream(resource_cleanup_mode="never")
        policy(federation_upstream="up")
        running()
        ctl("clear_policy", "fed")
        until(lambda: rows() == [])
        time.sleep(0.3)
        assert len(linked()) == 1 and len(linked(what="queues")) == 1
        u.publish("fed", "k", "meanwhile")
        policy(federation_upstream="up")
        running()
        assert d.bodies() == ["meanwhile"] and len(linked()) == 1
        upstream()
        time.sleep(0.3)
        running()
        d.ch.exchange_delete("fed")
        until(lambda: linked() == [] and linked(what="queues") == [] and rows() == [])
        # one of another kind under the same name
        d.exchange("fed", "direct")
        running()


@test
def exchange_errors():
    with Amqp() as d:
        d.exchange()
        policy(federation_upstream="up")
        for at, want in (("amqp://127.0.0.1:1", "econnrefused"), ("amqp://guest:wrong@127.0.0.1:%d/up" % B.port, "{auth_failure,"),
                         (uri("nowhere"), "not_allowed")):
            upstream(at=at)
            r = until(lambda: [x for x in rows() if x["status"] == "error" and want in x["error"]])[0]
            assert r["local_connection"] == "" and "guest" not in r["uri"], r
        ctl("clear_parameter", "federation-upstream", "up")
        until(lambda: rows() == [])


@test
def exchange_upstream_gone():
    """Another broker that is killed and comes back; it has another cluster name."""
    with Broker(LOG + "/up.log", plugins=["rabbitmq_exchange_federation"]) as b:
        ctl("set_cluster_name", "elsewhere", b=b)
        with Amqp() as d:
            d.exchange()
            d.queue()
            d.bind()
            upstream(at=uri("/", b), reconnect_delay=1)
            policy(federation_upstream="up")
            running()
            with Amqp(b=b) as u:
                u.publish("fed", "k", "x")
                m, p, t = d.take()
                assert p.headers["x-received-from"][0]["cluster-name"] == "elsewhere", p.headers
                assert [q for q in names("queues", "/", b) if q == "federation: fed -> " + B.cluster_name]
            b.kill()
            r = until(lambda: [x for x in rows() if x["status"] == "error"])[0]
            assert r["error"] == "econnrefused", r
            b.start()
            running(seconds=20)
            with Amqp(b=b) as u:
                u.publish("fed", "k", "y")
                assert d.bodies() == ["y"]


@test
def exchange_upstream_without_plugin():
    """It does not know the exchange type: a fanout has to do."""
    with Broker(LOG + "/up.log") as b, Amqp() as d:
        ctl("set_cluster_name", "elsewhere", b=b)
        d.exchange()
        d.queue()
        d.bind()
        upstream(at=uri("/", b))
        policy(federation_upstream="up")
        running()
        t = ctl("list_exchanges", "name", "type", "-q", b=b)
        assert "federation: fed -> %s B\tfanout" % B.cluster_name in t, t
        with Amqp(b=b) as u: u.publish("fed", "k", "x")
        assert d.bodies() == ["x"]


@test
def broker_stops():
    """In good order, links take away what they have upstream."""
    with Broker(LOG + "/up.log", plugins=["rabbitmq_federation"]) as b:
        with Amqp() as d:
            for i in range(5): d.exchange("fed.%d" % i)
            upstream(at=uri("/", b))
            policy(federation_upstream="up")
            running(5)
            assert len([n for n in names("queues", "/", b)]) == 5
        ctl("stop_app")
        assert [n for n in names("queues", "/", b)] == [] and not [n for n in names("exchanges", "/", b) if n.startswith("federation")]
        ctl("start_app")
        running(5)
        B.restart()
        running(5)


@test
def maintenance():
    with Amqp() as d:
        d.exchange()
        upstream()
        policy(federation_upstream="up")
        running()
    ctl("drain", script="rabbitmq-upgrade")
    until(lambda: rows() == [])
    ctl("revive", script="rabbitmq-upgrade")
    running()


# ---- queues

def queues(kind, *more):
    """A queue here and there, linked."""
    with Amqp() as d, Amqp("up") as u:
        for q in ("fed.q",) + more:
            d.queue(q, kind)
            u.queue(q, kind)
    upstream()
    policy(to="queues", federation_upstream="up")
    return running(1 + len(more))


@test
def queue_simple():
    for kind in ("classic", "quorum"):
        for mode in ("on-confirm", "on-publish", "no-ack"):
            queues(kind)
            upstream(ack_mode=mode)
            time.sleep(0.2)
            running()
            with Amqp() as d, Amqp("up") as u:
                u.publish("", "fed.q", *("m%d" % i for i in range(100)))
                time.sleep(0.3)
                # (nobody asks for them here)
                assert u.ch.queue_declare("fed.q", passive=True).method.message_count == 100
                got = []
                d.consume("fed.q", got)
                d.pump(lambda: len(got) >= 100)
                assert [g[2] for g in got] == ["m%d" % i for i in range(100)]
                until(lambda: u.ch.queue_declare("fed.q", passive=True).method.message_count == 0)
                d.publish("", "fed.q", "own")
                d.pump(lambda: len(got) == 101)
                d.ch.queue_delete("fed.q")
                u.ch.queue_delete("fed.q")
            until(lambda: rows() == [])


@test
def queue_headers():
    queues("classic")
    with Amqp() as d, Amqp("up") as u:
        got = []
        d.consume("fed.q", got)
        u.exchange("ux", "direct")
        u.bind("fed.q", "ux", "k")
        u.publish("ux", "k", "one", headers={"CC": ["other"]}, message_id="5")
        d.pump(lambda: got)
        m, p, b = got[0]
        assert (m.exchange, m.routing_key, p.message_id) == ("", "fed.q", "5")
        h = p.headers
        assert h["x-original-exchange"] == "ux" and h["x-original-routing-key"] == "k" and h["x-original-cc"] == ["other"] and "CC" not in h
        here = {"uri": "amqp://127.0.0.1:%d/up" % B.port, "queue": "fed.q", "redelivered": False, "visit-count": 1}
        assert h["x-received-from"] == [here], h
        # one that was here before, and headers that make no sense
        been = [{"uri": "amqp://else", "queue": "z", "visit-count": 3}, dict(here, **{"visit-count": 4})]
        u.publish("ux", "k", "two", headers={"x-received-from": been, "x-original-exchange": "first"})
        d.pump(lambda: len(got) == 2)
        h = got[1][1].headers
        assert h["x-received-from"] == [dict(here, **{"visit-count": 5}), been[0]] and h["x-original-exchange"] == "first", h
        for x in ("text", [1, "a"], [dict(here, **{"visit-count": "many"})], {"a": 1}):
            u.publish("ux", "k", "bad", headers={"x-received-from": x})
        d.pump(lambda: len(got) == 6)
        assert all(g[1].headers["x-received-from"][0]["visit-count"] == 1 for g in got[2:]), [g[1].headers for g in got]
        assert rows()[0]["status"] == "running"


@test
def queue_priorities():
    """Consumers upstream go first, and one here with a priority below 0 does not count."""
    queues("classic")
    with Amqp() as d, Amqp("up") as u:
        low, near = [], []
        d.consume("fed.q", low, priority=-5)
        time.sleep(0.3)
        u.publish("", "fed.q", "x")
        try: d.pump(lambda: low, 0.5); assert False
        except AssertionError: assert not low
        d.consume("fed.q", low)
        d.pump(lambda: len(low) == 1)
        u.consume("fed.q", near)
        u.publish("", "fed.q", *("m%d" % i for i in range(10)))
        u.pump(lambda: len(near) == 10)
        assert len(low) == 1


@test
def queue_multiple_downstreams():
    with Amqp() as d, Amqp("up") as u:
        u.queue("one")
        for q in ("fed.1", "fed.2"): d.queue(q)
        upstream(queue="one", prefetch_count=10)
        policy(to="queues", federation_upstream="up")
        r = running(2)
        assert {x["upstream_queue"] for x in r} == {"one"}
        a, b = [], []
        d.consume("fed.1", a)
        d.consume("fed.2", b)
        time.sleep(0.3)
        u.publish("", "one", *("m%d" % i for i in range(200)))
        d.pump(lambda: len(a) + len(b) == 200)
        assert a and b, (len(a), len(b))


@test
def queue_message_flow():
    """Two queues, each the other's upstream: messages go to where the consumer is, and back."""
    with Amqp() as d, Amqp("up") as u:
        d.queue("fed.q")
        u.queue("fed.q")
        upstream()
        upstream("down", "/", on="up")
        for v in ("/", "up"): policy(on=v, to="queues", federation_upstream_set="all")
        running(2)
        for near, far in ((d, u), (u, d), (d, u)):
            far.publish("", "fed.q", *("m%d" % i for i in range(100)))
            got = []
            near.consume("fed.q", got, consumer_tag="c")
            near.pump(lambda: len(got) == 100)
            near.ch.basic_cancel("c")


@test
def queue_kept_messages():
    """What the consumer here does not take stays there, for the most part."""
    queues("classic")
    upstream(prefetch_count=5)
    time.sleep(0.2)
    running()
    with Amqp() as d, Amqp("up") as u:
        u.publish("", "fed.q", *("m%d" % i for i in range(100)))
        got = []
        d.ch.basic_qos(prefetch_count=1)
        d.ch.basic_consume("fed.q", lambda c, m, p, b: got.append((m, b)))
        d.pump(lambda: got)
        time.sleep(0.5)
        n = u.ch.queue_declare("fed.q", passive=True).method.message_count
        assert n >= 80, n
        d.ch.basic_cancel(d.ch.consumer_tags[0])


@test
def queue_declared():
    """One that is not there upstream is made like the one here."""
    with Amqp() as d:
        d.queue("fed.q", "quorum", **{"x-max-length": 50})
        upstream(consumer_tag="tag")
        policy(to="queues", federation_upstream="up")
        assert running()[0]["consumer_tag"] == "tag"
        q = api("GET", "/queues/up/fed.q")[1]
        assert q["type"] == "quorum" and q["arguments"]["x-max-length"] == 50, q
        d.consume("fed.q", [])
        c = until(lambda: [c for c in api("GET", "/consumers/up")[1] if c["queue"]["name"] == "fed.q"])[0]
        assert c["consumer_tag"] == "tag" and c["arguments"] == {"x-priority": -1}, c


@test
def queue_streams_not_federated():
    with Amqp() as d:
        d.queue("fed.s", "stream")
        d.queue("fed.q")
        upstream()
        policy(to="all", federation_upstream="up")
        assert [r["queue"] for r in running()] == ["fed.q"]


@test
def same_names():
    """An exchange and a queue of one name; clearing one policy leaves the other's link."""
    with Amqp() as d:
        d.exchange()
        d.queue("fed")
        upstream()
        policy("fx", federation_upstream="up")
        policy("fq", to="queues", federation_upstream="up")
        ids = {r["type"]: r["id"] for r in running(2)}
        assert len(set(ids.values())) == 2
        ctl("clear_policy", "fq")
        r = until(lambda: len(rows()) == 1 and rows())
        assert r[0]["type"] == "exchange" and r[0]["status"] == "running"


@test
def reconfiguration():
    with Amqp() as d:
        d.exchange()
        d.exchange("fed.1")
        d.queue("fed.q")
        policy(to="all")
        assert rows() == []
        upstream()
        running(3)
        upstream("up2", "up2")
        running(6)
        ctl("clear_parameter", "federation-upstream", "up")
        until(lambda: len(rows()) == 3)
        until(lambda: linked() == [])
        policy(pattern="^fed.1", to="all")
        until(lambda: len(rows()) == 1)
        policy(pattern="^fed.1", to="all", federation_upstream_set="empty")
        until(lambda: rows() == [])
        # a set that comes later
        ctl("set_parameter", "federation-upstream-set", "empty", '[{"upstream":"up2","exchange":"named"}]')
        assert running()[0]["upstream_exchange"] == "named"
        ctl("delete_vhost", "up2")
        r = until(lambda: [x for x in rows() if x["status"] != "running" and x["status"] != "starting"])
        assert r[0]["status"] == "error", r


# ---- what may be set

@test
def validation():
    e = lambda c, v, n="x": ctl("set_parameter", c, n, json.dumps(v), code=69)
    u, s = "federation-upstream", "federation-upstream-set"
    ok = {"uri": "amqp://127.0.0.1"}
    for v, want in (
            ({}, 'Key "uri" not found in x'), (dict(ok, nothing=1), 'Unrecognised terms [{<<"nothing">>,1}] in x'),
            ({"uri": 5}, "uri should be"), ({"uri": []}, "uri should not be an empty list"), ({"uri": "rabbit"}, "not a valid URI"),
            (dict(ok, **{"max-hops": -1}), "max-hops should be an integer between 0 and 32767, actually was -1"),
            (dict(ok, **{"max-hops": 1.5}), "max-hops should be an integer between 0 and 32767, actually was 1.5"),
            (dict(ok, **{"reconnect-delay": -1}), "reconnect-delay should be a non-negative number, actually was -1"),
            (dict(ok, **{"ack-mode": "never"}), "ack-mode should be one of"), (dict(ok, **{"queue-type": "stream"}), "queue-type should be one of"),
            (dict(ok, **{"trust-user-id": 1}), "trust-user-id should be"), (dict(ok, **{"prefetch-count": "a"}), "prefetch-count should be a number"),
            (dict(ok, **{"exchange": 1}), "exchange should be binary"), (dict(ok, **{"channel-use-mode": "x"}), "channel-use-mode should be one of")):
        t = e(u, v)
        assert "Validation failed" in t and want in t, (v, t)
    assert 'Key "upstream" not found in x' in e(s, [{"exchange": "a"}])
    e(s, {"upstream": "a"})
    ctl("set_parameter", s, "x", "[]")
    p = lambda d: ctl("set_policy", "p", ".*", json.dumps(d), code=69)
    assert "cannot specify federation-upstream, federation-upstream-set or federation-upstream-pattern together" in p(
        {"federation-upstream": "a", "federation-upstream-set": "b"})
    assert "5 is not a valid federation upstream name" in p({"federation-upstream": 5})
    assert "5 is not a valid federation upstream set name" in p({"federation-upstream-set": 5})
    assert "5 is not a valid federation upstream pattern name" in p({"federation-upstream-pattern": 5})
    assert "could not compile pattern *x to a regular expression. Error: " in p({"federation-upstream-pattern": "*x"})
    # an administrator may use anyone's name; others only what they may use themselves
    ctl("add_user", "pm", "pm")
    ctl("set_user_tags", "pm", "policymaker")
    ctl("set_permissions", "pm", ".*", ".*", ".*")
    put = lambda uri: api("PUT", "/parameters/federation-upstream/%2f/z", {"value": {"uri": uri}, "vhost": "/", "component": u, "name": "z"}, "pm")
    a, b, c = put("amqp://127.0.0.1"), put("amqp:///up"), put("amqp://pm:pm@127.0.0.1")
    assert a[0] == b[0] == 400 and c[0] == 201, (a, b, c)


@test
def invalid_uri():
    """What cannot be used is refused, and certificates that are not there are an error of the link."""
    with Amqp() as d:
        d.exchange()
        policy(federation_upstream="up")
        code, out, err = B.tool("set_parameter", "federation-upstream", "up", '{"uri":"http://127.0.0.1"}')
        assert code != 0 and "Validation failed" in out + err, (code, out, err)
        code, out, err = B.tool("set_parameter", "federation-upstream", "up",
            '{"uri":"amqps://127.0.0.1:%d?cacertfile=/not/there.pem"}' % B.port)
        assert code == 0, (out, err)
        r = until(lambda: [x for x in rows() if x["status"] == "error"])[0]
        assert "amqp_client.ssl_options.cacertfile invalid" in r["error"], r


@test
def forged_exchange():
    """A client may declare one of a link's exchanges, with the arguments that these need."""
    with Amqp() as d:
        for a, want in ((None, "Argument x-max-hops missing"), ({"x-max-hops": True}, "Argument x-max-hops must be of type long")):
            try:
                d.ch.exchange_declare("f", "x-federation-upstream", arguments=a)
                assert False
            except ChannelClosedByBroker as e: assert e.reply_code == 406 and want in e.reply_text, e
            d.ch = d.c.channel()
        d.ch.exchange_declare("f", "x-federation-upstream", arguments={"x-max-hops": 2 ** 40, "x-downstream-name": "n", "x-downstream-vhost": "v"})
        d.queue()
        d.ch.queue_bind("q", "f")
        d.publish("f", "", "a")
        d.publish("f", "", "b", headers={"x-received-from": [{"cluster-name": "n", "vhost": "v"}]})
        d.publish("f", "", "c", headers={"x-received-from": [{"cluster-name": "n", "vhost": "w"}]})
        assert d.bodies(n=2) == ["a", "c"]
        d.empty()


# ---- the tools, the management interface, Prometheus

@test
def tools():
    with Amqp() as d:
        d.exchange()
        d.queue("fed.q")
        upstream()
        upstream("bad", at="amqp://127.0.0.1:1")
        assert "Listing federation links on node" in ctl("federation_status")
        policy(to="all")
        until(lambda: sorted(r["status"] for r in rows()) == ["error", "error", "running", "running"])
        t = ctl("federation_status")
        assert "<<\"fed\">>" in t and "last_changed" in t, t
        r = [x for x in rows() if x["type"] == "queue" and x["status"] == "running"][0]
        assert set(r) == {"queue", "upstream_queue", "consumer_tag", "type", "vhost", "upstream", "id", "status", "local_connection", "uri",
                          "last_changed", "error", "exchange", "upstream_exchange"}, r
        assert r["exchange"] == r["error"] == "" and r["local_connection"] and len(r["last_changed"]) == 19 and len(r["id"]) == 8
        t = ctl("federation_status", "--only-down")
        assert "which are down" in t and "running" not in t and "econnrefused" in t, t
        assert "running" in ctl("federation_status", script="rabbitmq-diagnostics")
        x = [x for x in rows() if x["type"] == "exchange" and x["status"] == "running"][0]
        time.sleep(1.1)
        assert "Restarting federation link %s on node" % x["id"] in ctl("restart_federation_link", x["id"])
        until(lambda: [y for y in rows() if y["id"] == x["id"] and y["last_changed"] != x["last_changed"]])
        assert "Link with the given ID was not found" in ctl("restart_federation_link", "00000000", code=69)
        ctl("restart_federation_link", code=64)
        ctl("federation_status", "extra", code=64)


@test
def management():
    with Amqp() as d:
        d.exchange()
        upstream()
        upstream("bad", at="amqp://127.0.0.1:1")
        policy()
        until(lambda: sorted(r["status"] for r in rows()) == ["error", "running"])
        c, l = api("GET", "/federation-links")
        assert c == 200 and len(l) == 2 and list(l[0])[0] == "node", l
        r = [x for x in l if x["status"] == "running"][0]
        assert r["exchange"] == "fed" and r["type"] == "exchange" and r["vhost"] == "/" and r["upstream"] == "up" and "error" not in r and \
            len(r["timestamp"].split(" ")) == 2, r
        # (its connection within the broker is listed, and so is the channel of that)
        ch = until(lambda: [x for x in api("GET", "/federation-links")[1] if "local_channel" in x])
        assert len(ch) == 1 and ch[0]["id"] == r["id"], ch
        ch = ch[0]["local_channel"]
        assert ch["connection_details"]["name"] == r["local_connection"] and ch["name"] == r["local_connection"] + " (1)", ch
        assert len(api("GET", "/federation-links/%2f")[1]) == 2 and api("GET", "/federation-links/up")[1] == []
        assert api("GET", "/federation-links/nowhere")[0] == 404
        for p in ("/federation-links/state/down/", "/federation-links/%2f/state/down"):
            c, l = api("GET", p)
            assert c == 200 and [x["status"] for x in l] == ["error"] and l[0]["error"] == "econnrefused", l
        assert api("GET", "/federation-links?lengths_age=6000&lengths_incr=1")[0] in (200, 400)
        p = "/federation-links/vhost/%%2f/%s/%s/restart" % (r["id"], r["node"])
        ctl("add_user", "mon", "mon")
        ctl("set_user_tags", "mon", "monitoring")
        ctl("set_permissions", "mon", ".*", ".*", ".*")
        ctl("add_user", "pm", "pm")
        ctl("set_user_tags", "pm", "policymaker")
        ctl("set_permissions", "pm", ".*", ".*", ".*")
        assert api("GET", "/federation-links", user="pm")[0] == 401 and api("GET", "/federation-links", user="mon")[0] == 200
        assert api("DELETE", p, user="mon")[0] == 401
        assert api("GET", p)[0] == 200
        assert api("DELETE", p, user="pm")[0] == 204
        until(lambda: [x for x in api("GET", "/federation-links")[1] if x["id"] == r["id"] and x["status"] == "running" and x["timestamp"] >= r["timestamp"]])
        assert api("DELETE", p.replace("%2f", "up"))[0] == 404
        assert api("DELETE", p.replace(r["node"], "rabbit@nowhere"))[0] == 404
        assert api("DELETE", p.replace(r["id"], "nothing"))[0] == 404
        e = [x.get("javascript") for x in api("GET", "/extensions")[1]]
        assert ["federation_management-ejs.js", "federation.js"] in e, e
        for f in ("federation_management-ejs.js", "federation.js"): assert api("GET", "/js/" + f, raw=True)[0] == 200


@test
def metrics():
    get = lambda: urllib.request.urlopen("http://127.0.0.1:%d/metrics" % B.prometheus_port).read().decode()
    lines = lambda: [l for l in get().split("\n") if l.startswith("rabbitmq_federation_links{")]
    assert "# HELP rabbitmq_federation_links Number of federation links" in get() and lines() == []
    with Amqp() as d:
        d.exchange()
        d.exchange("fed.1")
        upstream()
        policy()
        running(2)
        assert lines() == ['rabbitmq_federation_links{status="running"} 2'], lines()


@test
def definitions():
    with Amqp() as d: d.exchange()
    upstream()
    ctl("set_parameter", "federation-upstream-set", "s", '[{"upstream":"up"}]')
    policy(federation_upstream_set="s")
    running()
    d = api("GET", "/definitions")[1]
    assert sorted(p["component"] for p in d["parameters"] if p["component"].startswith("federation")) == ["federation-upstream", "federation-upstream-set"]
    ctl("clear_parameter", "federation-upstream", "up")
    ctl("clear_policy", "fed")
    until(lambda: rows() == [])
    # (what links bind to their own exchanges is in it, but these exchanges are not; as upstream)
    d["bindings"] = [b for b in d["bindings"] if not b["source"].startswith("federation: ")]
    r = api("POST", "/definitions", d)
    assert r[0] == 204, r
    running()


@test
def events():
    """Those of the event exchange."""
    ctl("enable", "rabbitmq_event_exchange", script="rabbitmq-plugins")
    with Amqp() as d:
        d.queue("ev")
        d.ch.queue_bind("ev", "amq.rabbitmq.event", "federation.#")
        d.exchange()
        upstream()
        policy()
        running()
        ctl("clear_policy", "fed")
        until(lambda: rows() == [])
        got = [d.take("ev") for _ in range(3)]
        assert [m.routing_key for m, p, b in got] == ["federation.link.status"] * 2 + ["federation.link.removed"], [m.routing_key for m, p, b in got]
        assert got[1][1].headers["status"] == "running" and got[2][1].headers["exchange"] == "fed", got


@test
def plugin():
    """Without it nobody knows the parameters; it can come and go while the broker runs."""
    with Broker(LOG + "/plugin.log") as b:
        t = ctl("set_parameter", "federation-upstream", "up", json.dumps({"uri": uri(b=b)}), code=69, b=b)
        assert "component federation-upstream not found" in t, t
        t = ctl("set_policy", "p", ".*", '{"federation-upstream-set":"all"}', code=69, b=b)
        assert "are not recognised policy settings" in t, t
        assert "is not enabled" in ctl("federation_status", b=b, code=69)
        try:
            with Amqp(b=b) as d: d.ch.exchange_declare("f", "x-federation-upstream", arguments={"x-max-hops": 2 ** 40})
            assert False
        except (pika.exceptions.AMQPError, ChannelClosedByBroker): pass
        ctl("enable", "rabbitmq_exchange_federation", b=b, script="rabbitmq-plugins")
        ctl("set_parameter", "federation-upstream", "up", json.dumps({"uri": uri("/", b), "exchange": "src"}), b=b)
        ctl("set_policy", "p", "^fed", '{"federation-upstream-set":"all"}', b=b)
        with Amqp(b=b) as d:
            d.exchange()
            d.queue("fed.q")
            running(b=b)
            ctl("disable", "rabbitmq_exchange_federation", b=b, script="rabbitmq-plugins")
            until(lambda: names("queues", "/", b) == ["fed.q"])
            ctl("enable", "rabbitmq_queue_federation", b=b, script="rabbitmq-plugins")
            assert running(b=b)[0]["type"] == "queue"


@test
def settings():
    good = "federation.exchanges.connection_close_timeout = 100\nfederation.queues.connection_close_timeout = 5000\n" \
           "federation.exchanges.shutdown.link_batch_size = 2\nfederation.exchanges.shutdown.throttle_delay = 10\n" \
           "federation.queues.shutdown.timeout = 1000\n"
    with Broker(LOG + "/settings.log", plugins=["rabbitmq_federation"], config=good) as b: assert rows(b) == []
    try:
        with Broker(LOG + "/settings.log", plugins=["rabbitmq_federation"], config="federation.queues.connection_close_timeout = 5001\n"): pass
        started = True
    except Exception: started = False
    assert not started and "timeout must not exceed 5000ms" in open(LOG + "/settings.log", errors="replace").read()


def clean():
    for v in ("/", "up", "up2", "other", "a", "b", "c", "d"):
        if v != "/": B.tool("delete_vhost", v)
    for p in api("GET", "/policies/%2f")[1]: ctl("clear_policy", p["name"])
    for p in api("GET", "/parameters")[1]: ctl("clear_parameter", "-p", p["vhost"], p["component"], p["name"])
    until(lambda: rows() == [])
    for u in ("pm", "mon"): B.tool("delete_user", u)
    with Amqp() as d:
        for q in names("queues", "/"): d.ch.queue_delete(q)
        for x in names("exchanges", "/"):
            if x and not x.startswith("amq."): d.ch.exchange_delete(x)
    for v in ("up", "up2", "other"): vhost(v)


def main():
    """federation.py all|<test,...> <directory for logs>"""
    global B, LOG
    which, LOG = sys.argv[1], sys.argv[2]
    metrics = free_port()
    LOG = os.path.join(LOG, "federation-" + which.replace(",", "-")[:40])
    os.makedirs(LOG, exist_ok=True)
    bad = 0
    with Broker(LOG + "/broker.log", plugins=PLUGINS, config="prometheus.tcp.port = %d\n" % metrics) as B:
        B.prometheus_port, B.cluster_name = metrics, "rabbit@localhost"
        for v in ("up", "up2", "other"): vhost(v)
        for name, f in TESTS:
            if which != "all" and not any(name == w or name.startswith(w + "_") for w in which.split(",")): continue
            began = time.time()
            try:
                f()
                said = "ok"
            except Exception:
                traceback.print_exc()
                said, bad = "FAILED", bad + 1
            print("%-45s %s %.1f s" % (name, said, time.time() - began), flush=True)
            if not B.alive():
                print("the broker is gone")
                sys.exit(1)
            clean()
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)


if __name__ == "__main__": main()
