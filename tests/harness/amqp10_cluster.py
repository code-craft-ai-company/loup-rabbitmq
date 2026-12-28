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
def sole(node, close=False): return client(node, container="one", desired=SOLE, properties={Sym("sole-connection-enforcement-policy"): UInt(int(close))})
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
