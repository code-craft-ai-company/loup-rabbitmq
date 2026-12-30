"""AMQP 1.0 with a cluster of brokers. Usage: amqp10_cluster.py [LOGDIR] [test...]"""
import os, sys, time, traceback

import cluster
from cluster import Cluster, until
from amqp10_client import *

TESTS = []
SOLE = [Sym("sole-connection-for-container")]


def test(f):
    TESTS.append(f)
    return f


def client(node, **kw): return Client(node.port, **kw)
def sole(node, close=False): return client(node, container="one", desired=SOLE,
    properties={Sym("sole-connection-enforcement-policy"): UInt(int(close))})
def failed(c): return "amqp:connection-establishment-failed" in c.opened[9]


@test
def one_connection_of_all_nodes():
    with Cluster() as c:
        a, b, d = c.nodes
        x = sole(a)
        assert failed(sole(b))
        y = sole(b, True)
        assert not failed(y) and x.expect(CLOSE)[0][0] == "amqp:resource-locked"
        assert failed(sole(d)) and failed(sole(a))
        # whose node is gone does not have it any more
        b.kill()
        until(lambda: failed(sole(d)), False, 20)
        z = sole(a, True)
        assert not failed(z)
        a.kill()
        a.start()
        until(lambda: failed(sole(a)), False, 20)


@test
def queues_on_other_nodes():
    with Cluster() as c:
        cs = [client(n) for n in c.nodes]
        ss = [x.session() for x in cs]
        ms = [Management(s) for s in ss]
        for kind in ("classic", "quorum", "stream"):
            to = "/queues/" + kind
            code, q = ms[0]("PUT", to, {"arguments": {"x-queue-type": kind}})
            assert code == 201 and len(q["replicas"]) == (1 if kind == "classic" else 3), q
            for i in range(3):
                until(lambda: ms[i]("GET", to)[0], 200)
                l = ss[i].sender(to)
                for n in range(5): l.put("%d-%d" % (i, n))
                l.settled(5)
                l.detach()
            for i in range(3): until(lambda: ms[i]("GET", to)[1]["message_count"], 15)
            if kind == "stream":
                for i in range(3):
                    r = ss[i].receiver(to, 20, filter={Sym("rabbitmq:stream-offset-spec"): D(Sym("rabbitmq:stream-offset-spec"), "first")})
                    assert len(r.many(15)) == 15
                    r.detach()
            else:
                for i in range(3):
                    r = ss[i].receiver(to, 5)
                    for m in r.many(5): r.accept(m)
                    r.detach()
                until(lambda: ms[1]("GET", to)[1]["message_count"], 0)
            assert ms[2]("DELETE", to)[0] == 200


@test
def the_leader_dies():
    with Cluster() as c:
        a, b, d = c.nodes
        m = Management(client(a).session())
        assert m("PUT", "/queues/q", {"arguments": {"x-queue-type": "quorum"}})[1]["leader"] == a.name
        x = client(b)
        s = x.session()
        l, r = s.sender("/queues/q"), s.receiver("/queues/q", 200)
        for i in range(50): l.put(str(i))
        got = {}
        for one in r.many(20): r.accept(one)
        a.kill()
        for i in range(50, 100): l.put(str(i))
        # nothing is lost, and what was not settled for sure may come twice
        end = time.time() + 30
        while len(got) < 80 and time.time() < end:
            for one in [r.get(10)]:
                got[body(one)] = True
                r.accept(one)
        assert len(got) >= 80, len(got)
        until(lambda: Management(client(d).session())("GET", "/queues/q")[1]["leader"] in (b.name, d.name))


def body(m): return bytes(m.section(DATA)).decode()


@test
def one_is_kept():
    """A client settles all but the first message, and what it settled is not kept: with its queue on another node, too."""
    with Cluster() as c:
        a = c.nodes[0]
        with_ = a.connect()
        ch = with_.channel()
        ch.queue_declare("q", durable=True)
        for n in c.nodes[:2]:
            x = client(n)
            s = x.session()
            r = s.receiver("/queues/q")
            r.flow(200)
            first = body = None
            before, total = 0, 24000
            for i in range(total // 100):
                for _ in range(100): ch.basic_publish("", "q", b"x" * 4000)
                got = r.many(100)
                if not first: first, got = got[0], got[1:]
                r.accept(got[0], got[-1])
                r.flow(200)
                if i == 60: before = [m.rss_kb() for m in c.nodes[:2]]
            more = [m.rss_kb() - b for m, b in zip(c.nodes, before)]
            print("      ", more, "KB more")
            assert max(more) < 25000, more
            r.accept(first)
            x.close()
            time.sleep(0.3)
            assert ch.queue_declare("q", passive=True).method.message_count == 0
        with_.close()


# ---- after the cases of upstream's amqp_client_SUITE for three nodes

def quorum_queue(session, name, **args):
    code, q = Management(session, "m-" + name)("PUT", "/queues/" + name, {"arguments": dict({"x-queue-type": "quorum"}, **{
        k.replace("_", "-"): v for k, v in args.items()})})
    assert code == 201, q
    return q


def bind_all(node, *queues):
    k = node.connect()
    ch = k.channel()
    for q in queues: ch.queue_bind(q, "amq.fanout")
    return k, ch


def outcome(s, id, seconds=30):
    """What became of that delivery; others that come first are lost."""
    while True:
        d = s.expect(DISPOSITION, timeout=seconds)
        if d[1] <= id <= (d[1] if d[2] is None else d[2]): return d[4]


def ctl(node, *a):
    code, out, err = node.tool(*a, timeout=60)
    assert code == 0, (a, out, err)
    return out


@test
def the_last_queue_confirms():
    with Cluster() as c:
        a, b, d = c.nodes
        s = client(a).session()
        quorum_queue(s, "qq")
        k, ch = bind_all(a)
        ch.queue_declare("cq", durable=True)
        for q in "cq", "qq": ch.queue_bind(q, "amq.fanout")
        both, one = s.sender("/exchanges/amq.fanout"), s.sender("/queues/cq")
        assert both.go("m1").descriptor == ACCEPTED
        d.kill(); b.kill()
        second = both.put("m2")
        third = one.put("m3")
        assert outcome(s, third).descriptor == ACCEPTED
        assert s.c.nothing(0.3, DISPOSITION) == []
        b.start(); d.start()
        assert outcome(s, second).descriptor == ACCEPTED
        until(lambda: [cluster.count(ch, q) for q in ("cq", "qq")], [3, 2])


@test
def a_target_is_deleted_meanwhile():
    """The other one still has to confirm."""
    with Cluster() as c:
        a, b, d = c.nodes
        s = client(a).session()
        replicas = quorum_queue(s, "qq", x_quorum_initial_group_size=ULong(2))["replicas"]
        other = next(n for n in (b, d) if n.name in replicas)
        k, ch = bind_all(a)
        ch.queue_declare("cq", durable=True)
        for q in "cq", "qq": ch.queue_bind(q, "amq.fanout")
        l = s.sender("/exchanges/amq.fanout")
        assert l.go("m1").descriptor == ACCEPTED
        other.kill()
        second = l.put("m2")
        until(lambda: cluster.count(ch, "cq"), 2)
        assert ch.queue_delete("cq").method.message_count == 2
        assert s.c.nothing(0.2, DISPOSITION) == []
        other.start()
        assert outcome(s, second).descriptor == ACCEPTED
        until(lambda: cluster.count(ch, "qq"), 2)


@test
def classic_queues_say_why_not():
    with Cluster() as c:
        a, b, d = c.nodes
        local = {"x-queue-leader-locator": "client-local", "x-queue-type": "classic"}
        assert Management(client(b).session())("PUT", "/queues/q2", {"arguments": local})[1]["leader"] == b.name
        s = client(a).session()
        m = Management(s)
        until(lambda: m("GET", "/queues/q2")[0], 200)
        assert m("PUT", "/queues/q1", {"arguments": dict(local, **{"x-max-length": ULong(1), "x-overflow": "reject-publish"})})[0] == 201
        k, ch = bind_all(a, "q1", "q2")
        l = s.sender("/exchanges/amq.fanout")
        r1, r2 = s.receiver("/queues/q1", settled=True), s.receiver("/queues/q2", 1, settled=True)
        assert outcome(s, l.put("m1")).descriptor == ACCEPTED and body(r2.get()) == "m1"
        got = outcome(s, l.put("m2"))
        assert got.descriptor == REJECTED and got[0].value == [
            "amqp:resource-limit-exceeded", "queue 'q1' exceeded maximum length", {"queue": "q1", "reason": "maxlen"}], got
        r1.flow(1); assert body(r1.get()) == "m1"
        r2.flow(1); assert body(r2.get()) == "m2"
        b.kill()
        f = s.expect(DETACH, timeout=9)
        assert f[0] == r2.handle and f[2][0] == "amqp:illegal-state", f
        got = outcome(s, l.put("m3"))
        assert got.descriptor == REJECTED and got[0].value == [
            "amqp:precondition-failed", "queue 'q2' is unavailable", {"queue": "q2", "reason": "unavailable"}], got
        r1.flow(1); assert body(r1.get()) == "m3"
        b.start()
        until(lambda: m("GET", "/queues/q2")[0], 200, 20)
        until(lambda: (ch.basic_publish("", "q2", b"", mandatory=True), cluster.count(ch, "q2"))[1] > 0, seconds=20)
        ch.queue_purge("q2")
        r1.flow(1); r2 = s.receiver("/queues/q2", 1, settled=True)
        l.put("m4")
        got = [s.expect(TRANSFER) for _ in range(2)]
        assert sorted(f[0] for f in got) == [r1.handle, r2.handle] and all(b"m4" in f.payload for f in got), got


@test
def no_credit_without_a_majority():
    with Cluster() as c:
        a, b, d = c.nodes
        s = client(a).session()
        quorum_queue(s, "qq")
        assert Management(s)("PUT", "/queues/cq", {})[0] == 201
        cq, qq = s.sender("/queues/cq"), s.sender("/queues/qq")
        rc, rq = s.receiver("/queues/cq", 1, settled=True), s.receiver("/queues/qq", 1, settled=True)
        cq.put("0", settled=True); assert body(rc.get()) == "0"
        qq.put("1", settled=True); assert body(rq.get()) == "1"
        d.kill(); b.kill()
        def credited(l):
            for f in s.c.nothing(0.2, FLOW):
                if f[4] == l.handle: l.credit = f[5] + f[6] - l.count
            return l.credit
        sent = 0
        while credited(qq) > 0:
            while qq.credit > 0:
                qq.put("x", settled=True)
                sent += 1
            assert sent <= 1000
        # the other link goes on
        for i in range(1000): cq.put(str(i), settled=True)
        rc.flow(1000)
        got = [body(m) for m in rc.many(1000)]
        assert got == [str(i) for i in range(1000)]
        assert credited(qq) == 0
        b.start(); d.start()
        until(lambda: credited(qq) > 0, seconds=30)


@test
def a_node_under_maintenance():
    with Cluster() as c:
        a, b, d = c.nodes
        x, y = client(a), client(d)
        code, out, err = d.tool("drain", script="rabbitmq-upgrade", timeout=60)
        assert code == 0, (out, err)
        f = y.expect(CLOSE)
        assert f[0].value[:2] == ["amqp:internal-error", 'Connection forced: "Node was put into maintenance mode"'], f
        assert d.tool("revive", script="rabbitmq-upgrade", timeout=60)[0] == 0
        until(lambda: client(d).session() is not None, seconds=20)
        x.close()


@test
def a_quorum_queue_that_is_down():
    with Cluster() as c:
        a, b, d = c.nodes
        assert quorum_queue(client(d).session(), "q-down", x_quorum_initial_group_size=ULong(1))["replicas"] == [d.name]
        s = client(a).session()
        m = Management(s)
        until(lambda: m("GET", "/queues/q-down")[0], 200)
        d.kill()
        try: s.receiver("/queues/q-down")
        except Refused as e:
            assert e.condition == "amqp:internal-error", e
            assert e.description.startswith("failed consuming from quorum queue 'q-down' in vhost '/'"), e
        except TimeoutError: raise AssertionError("no answer")
        else: raise AssertionError("not refused")
        d.start()
        until(lambda: m("DELETE", "/queues/q-down")[0], 200, 20)


def leader_goes(how):
    """The queue's leader is another node than the client's; that goes, and messages go on both ways."""
    with Cluster() as c:
        a, b, d = c.nodes
        for kind in "quorum", "stream":
            to = "/queues/" + kind
            args = {"x-queue-type": kind, "x-queue-leader-locator": "client-local"}
            code, q = Management(client(b).session())("PUT", to, {"arguments": args})
            assert code == 201 and q["leader"] == b.name, q
            s = client(a).session()
            m = Management(s)
            until(lambda: m("GET", to)[0], 200)
            l = s.sender(to)
            first = {Sym("rabbitmq:stream-offset-spec"): D(Sym("rabbitmq:stream-offset-spec"), "first")} if kind == "stream" else None
            how(b, s, l, to, first)
            until(lambda: m("GET", to)[1]["leader"] in (a.name, d.name), seconds=20)
            b.back()
            until(lambda: b.name in ctl(a, "cluster_status"), True, 20)


@test
def the_leader_moves_away():
    def one(b, s, l, to, first):
        for credit in 1, 30:
            for i in range(30): l.put(str(i))
            l.settled(30)
            r = s.receiver(to, credit, settled=True, filter=first)
            got = []
            def take():
                if len(got) % credit == 0 and got: r.flow(credit)
                got.append(body(r.get(20)))
            take()
            if credit == 1:
                code, out, err = b.tool("drain", script="rabbitmq-upgrade", timeout=60)
                assert code == 0, (out, err)
            while len(got) < 30: take()
            assert got == [str(i) for i in range(30)], got
            r.detach()
        def back(): assert b.tool("revive", script="rabbitmq-upgrade", timeout=60)[0] == 0
        b.back = back
    leader_goes(one)


@test
def the_leader_is_killed():
    def one(b, s, l, to, first):
        for i in range(500):
            l.put(str(i))
            if i == 400: b.kill()
        l.settled(500)
        b.back = b.start
    leader_goes(one)


@test
def two_connections_share():
    """What a link that goes had not settled is for the other one, on another node."""
    with Cluster() as c:
        a, b, d = c.nodes
        for kind in "classic", "quorum":
            to = "/queues/" + kind
            t = client(b).session()
            assert Management(t)("PUT", to, {"arguments": {"x-queue-type": kind}})[0] == 201
            x = client(a)
            s = x.session(window=1)
            until(lambda: Management(s, "m%f" % time.time())("GET", to)[0], 200)
            s.window = 1
            l = s.sender(to)
            r0 = s.receiver(to)
            r0.flow(50); time.sleep(0.2)
            r1 = t.receiver(to, 40); time.sleep(0.2)
            for i in range(1, 7): l.put(str(i), settled=True)
            assert body(r0.get()) == "1"
            got = r1.many(3); assert [body(m) for m in got] == ["2", "4", "6"], [body(m) for m in got]
            assert x.nothing(0.1, TRANSFER) == []
            r0.detach()
            rest = r1.many(3); assert sorted(body(m) for m in rest) == ["1", "3", "5"], [body(m) for m in rest]
            r1.accept(got[0], rest[-1])
            m = Management(t, "again")
            until(lambda: m("GET", to)[1]["message_count"], 0)


@test
def listed_everywhere():
    with Cluster() as c:
        a, b, d = c.nodes
        k = a.connect()
        x, y = client(a, container="ID 0"), client(d, container="ID 2")
        rows = lambda what: sorted(l for l in ctl(a, "list_connections", "--silent", what).split("\n") if l)
        until(lambda: rows("protocol"), ["{0,9,1}", "{1, 0}", "{1, 0}"])
        until(lambda: rows("container_id"), ["ID 0", "ID 2"])
        k.close()


@test
def dead_letters_into_a_stream():
    with Cluster() as c:
        a, b, d = c.nodes
        s, t = client(a).session(), client(b).session()
        quorum_queue(s, "q0", x_quorum_initial_group_size=ULong(1), x_dead_letter_exchange="", x_dead_letter_routing_key="q1")
        code, q = Management(t)("PUT", "/queues/q1", {"arguments": {"x-queue-type": "stream", "x-initial-cluster-size": ULong(1)}})
        assert code == 201, q
        r = t.receiver("/queues/q1", 1, settled=True, filter={Sym("rabbitmq:stream-offset-spec"): D(Sym("rabbitmq:stream-offset-spec"),
            "first")})
        now = time.time() * 1000
        s.sender("/queues/q0").put("", settled=True, message=message("msg", header=[True, None, UInt(10)]))
        m = r.get(20)
        assert body(m) == "msg"
        marks = m.section(ANNOTATIONS)
        for w in "first", "last":
            assert [marks["x-%s-death-%s" % (w, k)] for k in ("queue", "exchange", "reason")] == ["q0", "", "expired"], marks
        one, = marks["x-opt-deaths"]
        assert abs(one.pop("first-time") - now) < 5000 and abs(one.pop("last-time") - now) < 5000
        assert one == {"ttl": 10, "queue": "q0", "reason": "expired", "count": 1, "exchange": "", "routing-keys": ["q0"]}, one


@test
def direct_replies_between_nodes():
    volatile = D(SOURCE, [None, None, Sym("link-detach"), None, True, None, None, None, None, None, Arr(["rabbitmq:volatile-queue"])])
    with Cluster() as c:
        a, b, d = c.nodes
        s, t = client(a).session(), client(b).session()
        r = s.receiver(None, 10, source=volatile, settled=True)
        until(lambda: Management(t, "m%f" % time.time())("GET", r.address)[0], 200)
        l = t.sender(r.address)
        assert l.go("x").descriptor == ACCEPTED and body(r.get()) == "x"
        l = t.sender(None)
        assert l.go("", message=message("y", properties=[None, None, r.address])).descriptor == ACCEPTED and body(r.get()) == "y"
        r.detach()
        def gone():
            try: t.sender(r.address)
            except Refused as e: return e.condition
        until(gone, "amqp:not-found")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args and os.path.isdir(args[0]): cluster.LOGS = args.pop(0)
    bad = 0
    for t in TESTS:
        if args and t.__name__ not in args: continue
        at = time.time()
        try:
            t()
            print("ok    %s (%.1fs)" % (t.__name__, time.time() - at), flush=True)
        except Exception:
            bad += 1
            print("FAIL  %s" % t.__name__, flush=True)
            traceback.print_exc(limit=4)
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)
