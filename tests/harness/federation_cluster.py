#!/usr/bin/env python3
"""Federation into a cluster of three brokers, and along a chain of brokers that are no cluster, after what upstream's exchange_SUITE,
queue_SUITE and federation_mgmt_SUITE do with more than one node.

    federation_cluster.py [LOGDIR] [test...]"""
import base64, json, sys, time, traceback, urllib.error, urllib.request

import cluster
import federation
import pika
from broker import Broker
from cluster import Cluster
from federation import until

TESTS, PLUGINS = [], ["rabbitmq_federation_management"]


def test(f):
    TESTS.append(f)
    return f


def connect(n):
    return n.connect() if hasattr(n, "connect") else pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", n.port))


def ctl(n, *a, code=0, script="rabbitmqctl"):
    got, out, err = n.tool(*a, script=script)
    assert got == code, (a, got, out, err)
    return out + err


def api(n, method, path):
    r = urllib.request.Request("http://127.0.0.1:%d/api%s" % (n.management_port, path), method=method)
    r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    try:
        with urllib.request.urlopen(r, timeout=10) as a:
            t = a.read()
            return a.status, json.loads(t) if t else None
    except urllib.error.HTTPError as e: return e.code, None


def rows(n): return api(n, "GET", "/federation-links")[1]


def link(n, u, to="all", pattern="^fed", **more):
    ctl(n, "set_parameter", "federation-upstream", "up", json.dumps(dict({"uri": federation.uri("/", u), "reconnect-delay": 1}, **more)))
    ctl(n, "set_policy", "--apply-to", to, "fed", pattern, '{"federation-upstream-set":"all"}')


def running(n, count=1, seconds=30):
    def f():
        r = rows(n)
        return len(r) == count and all(x["status"] == "running" for x in r) and r
    try: return until(f, seconds)
    except AssertionError: raise AssertionError(rows(n))


def drained(n, q, want, seconds=30):
    """Takes until all of these were there."""
    got, end = set(), time.time() + seconds
    c = connect(n)
    ch = c.channel()
    while not want <= got:
        m, p, b = ch.basic_get(q, auto_ack=True)
        if m: got.add(b.decode())
        elif time.time() > end: raise AssertionError((q, sorted(want - got)))
        else: time.sleep(0.02)
    c.close()


def bodies(name, a, b): return {"%s%d" % (name, i) for i in range(a, b)}


def send(n, x, key, what):
    c = connect(n)
    ch = c.channel()
    ch.confirm_delivery()
    for b in sorted(what): ch.basic_publish(x, key, b.encode())
    c.close()


def on_upstream(u): return [n for n in federation.names("exchanges", "/", u) if n.startswith("federation: ")]


@test
def exchanges(c, u):
    """One node runs a link; another one takes it over, and nothing is lost."""
    a = c.nodes[0]
    # (the queue upstream has it in its name; as upstream, each node has another one before it is set)
    ctl(a, "set_cluster_name", "here")
    k = connect(a)
    ch = k.channel()
    xs = ["fed.%d" % i for i in range(6)]
    for x in xs:
        ch.exchange_declare(x, "topic", durable=True)
        ch.queue_declare("q." + x, durable=True, arguments={"x-queue-type": "quorum"})
        ch.queue_bind("q." + x, x, "k")
    k.close()
    link(a, u, "exchanges")
    at = {r["exchange"]: r["node"] for r in running(a, 6)}
    print("      ", at)
    assert len(set(at.values())) > 1, at
    for n in c.nodes:
        assert {r["exchange"]: r["node"] for r in rows(n)} == at
        mine = json.loads(ctl(n, "federation_status", "--formatter", "json", "-q"))
        assert {r["exchange"] for r in mine} == {x for x in xs if at[x] == n.name}, mine
    for x in xs: send(u, x, "k", bodies(x, 0, 20))
    for x in xs: drained(a, "q." + x, bodies(x, 0, 20))
    # any node may have a link started anew
    r = rows(a)[0]
    other = [n for n in c.nodes if n.name != r["node"]][0]
    time.sleep(1.1)
    assert api(other, "DELETE", "/federation-links/vhost/%%2f/%s/%s/restart" % (r["id"], r["node"]))[0] == 204
    until(lambda: [y for y in rows(a) if y["id"] == r["id"] and y["timestamp"] != r["timestamp"]])
    running(a, 6)
    lost = [n for n in c.nodes if n.name == at[xs[0]]][0]
    left = [n for n in c.nodes if n is not lost]
    lost.kill()
    for x in xs: send(u, x, "k", bodies(x, 20, 40))
    running(left[0], 6)
    assert lost.name not in {r["node"] for r in rows(left[1])}
    for x in xs: drained(left[0], "q." + x, bodies(x, 20, 40))
    until(lambda: len(on_upstream(u)) == 6)
    lost.start()
    lost.wait()
    time.sleep(3)
    running(lost, 6)
    for x in xs: send(u, x, "k", bodies(x, 40, 60))
    for x in xs: drained(lost, "q." + x, bodies(x, 40, 60))
    until(lambda: len(on_upstream(u)) == 6)
    # a binding made on one node reaches the link, wherever it is
    for i, n in enumerate(c.nodes):
        k = connect(n)
        for x in xs: k.channel().queue_bind("q." + x, x, "n%d" % i)
        k.close()
        for x in xs: until(lambda: "n%d" % i in ctl(u, "list_bindings", "-q", "source_name", "routing_key"))
        time.sleep(0.5)
        for x in xs: send(u, x, "n%d" % i, bodies(x, 60, 65))
        for x in xs: drained(a, "q." + x, bodies(x, 60, 65))
    ctl(a, "clear_policy", "fed")
    for n in c.nodes: until(lambda: rows(n) == [])
    until(lambda: on_upstream(u) == [])


@test
def queues(c, u):
    """Links run where the queue is led, and go where it goes."""
    a = c.nodes[0]
    ks = [connect(n) for n in c.nodes]
    k = connect(u)
    for i, kind in enumerate(("quorum", "quorum", "quorum", "classic")):
        q = "fed.%d" % i
        ks[i % 3].channel().queue_declare(q, durable=True, arguments={"x-queue-type": kind, "x-queue-leader-locator": "client-local"})
        k.channel().queue_declare(q, durable=True, arguments={"x-queue-type": "classic"})
    for x in ks + [k]: x.close()
    link(a, u, "queues")
    at = {r["queue"]: r["node"] for r in running(a, 4)}
    print("      ", at)
    led = lambda n: {q["name"]: q.get("leader", q["node"]) for q in api(n, "GET", "/queues")[1]}
    assert at == led(a), (at, led(a))
    for q in at: send(u, "", q, bodies(q, 0, 50))
    k = connect(c.nodes[1])
    ch = k.channel()
    got = {q: set() for q in at}
    for q in at: ch.basic_consume(q, lambda c, m, p, b: got[m.routing_key].add(b.decode()), auto_ack=True)
    end = time.time() + 20
    while time.time() < end and any(got[q] != bodies(q, 0, 50) for q in at): k.process_data_events(0.05)
    assert all(got[q] == bodies(q, 0, 50) for q in at), {q: len(got[q]) for q in at}
    k.close()
    lost = [n for n in c.nodes if n.name == at["fed.1"]][0]
    left = [n for n in c.nodes if n is not lost]
    lost.kill()
    want = {"fed.%d" % i for i in range(4) if i < 3 or at["fed.3"] != lost.name}
    running(left[0], len(want))
    until(lambda: {r["queue"]: r["node"] for r in rows(left[0])} == {q: n for q, n in led(left[0]).items() if q in want})
    send(u, "", "fed.1", bodies("again", 0, 50))
    k = connect(left[0])
    ch, more = k.channel(), set()
    ch.basic_consume("fed.1", lambda c, m, p, b: more.add(b.decode()), auto_ack=True)
    end = time.time() + 20
    while time.time() < end and more != bodies("again", 0, 50): k.process_data_events(0.05)
    assert more == bodies("again", 0, 50), len(more)
    k.close()
    lost.start()
    lost.wait()
    running(lost, 4)
    # a leader that moves takes the link along


    ctl(c.nodes[2], "drain", script="rabbitmq-upgrade")
    until(lambda: c.nodes[2].name not in {r["node"] for r in rows(a)})
    ctl(c.nodes[2], "revive", script="rabbitmq-upgrade")
    running(a, 4 if led(a)["fed.3"] else 3)


@test
def chain(c, u):
    """The cluster is in the middle: from u to it, and from it to another broker; how far messages go."""
    a = c.nodes[0]
    ctl(u, "set_cluster_name", "first")
    ctl(a, "set_cluster_name", "middle")
    with Broker(cluster.LOGS + "/federation-last.log", plugins=["rabbitmq_federation"]) as z:
        ctl(z, "set_cluster_name", "last")
        for n in (u, a, z):
            k = connect(n)
            ch = k.channel()
            ch.exchange_declare("fed", "topic", durable=True)
            ch.queue_declare("q", durable=True)
            ch.queue_bind("q", "fed", "k")
            k.close()
        for hops, far in ((1, False), (2, True)):
            link(a, u, **{"max-hops": hops})
            link(z, a, **{"max-hops": hops})
            until(lambda: ctl(z, "federation_status", "-q", "--formatter", "json").count('"running"') == 1)
            running(a)
            time.sleep(1.5)
            name = "h%d-" % hops
            send(u, "fed", "k", bodies(name, 0, 10))
            send(c.nodes[1], "fed", "k", bodies(name, 10, 20))
            drained(a, "q", bodies(name, 0, 20))
            drained(z, "q", bodies(name, 0 if far else 10, 20))
            drained(u, "q", bodies(name, 0, 10))
            for n in (u, z):
                k = connect(n)
                assert k.channel().basic_get("q")[0] is None
                k.close()


def main():
    want = sys.argv[2:]
    if len(sys.argv) > 1: cluster.LOGS = sys.argv[1]
    bad = 0
    for f in TESTS:
        if want and f.__name__ not in want: continue
        t = time.time()
        c = Cluster(3, plugins=PLUGINS, management=True)
        try:
            with Broker(cluster.LOGS + "/federation-first.log", plugins=["rabbitmq_federation"]) as u: f(c, u)
            print("%-30s ok %.1f s" % (f.__name__, time.time() - t), flush=True)
        except Exception:
            traceback.print_exc()
            bad += 1
            print("%-30s FAILED" % f.__name__, flush=True)
        finally:
            c.stop()
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)


if __name__ == "__main__": main()
