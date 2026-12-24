#!/usr/bin/env python3
"""The stream protocol in clusters of several nodes. Needs `pip install pika`; run tools/build.sh first."""
import os, sys, time, traceback
import cluster
from cluster import Cluster, until
from members import run
from stream_client import *

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def client(node, **kw):
    return StreamClient(node.stream_port, **kw)


def place(n):
    return ("host-%d" % n.i, n.stream_port)


def leader(c, via, stream):
    """The nodes with the leader and with the replicas, once there are all."""
    end = time.time() + 20
    while time.time() < end:
        code, at, others = via.metadata(stream)[1][stream]
        nodes = {place(n): n for n in c.nodes}
        if code == OK and at is not None:
            return nodes[at], [nodes[x] for x in others]
        time.sleep(0.1)
    raise AssertionError("no leader of " + stream)


@test
def everywhere():
    with Cluster(streams=True) as c:
        a, b, d = c.nodes
        ca = client(a)
        assert ca.open["advertised_host"] == "host-0" and ca.create("s", queue_leader_locator="client-local") == OK
        until(lambda: len(ca.metadata("s")[0]) == 3)
        at, others = leader(c, ca, "s")
        assert at is a and set(others) == {b, d}
        # published by a node that does not lead, read at each of them
        cb = client(b)
        assert cb.declare(1, "s", "one") == OK
        want = [b"%d" % i for i in range(1000)]
        for i in range(0, 1000, 50):
            cb.publish(1, want[i:i + 50], i + 1)
        assert sorted(cb.confirmed(1000)) == list(range(1, 1001))
        for n in c.nodes:
            x = client(n)
            until(lambda: x.subscribe(1, "s"), OK)
            assert x.messages(1000) == list(enumerate(want))
            assert x.sequence("one", "s") == (OK, 1000)
            x.store("n%d" % n.i, "s", n.i)
            until(lambda: x.stored("n%d" % n.i, "s"), (OK, n.i))
            assert x.stats("s")[1]["committed_offset"] >= 999
            assert x.resolve("s", ("offset", 500))[0] == OK
        assert cb.create_super("sup", ["sup-%d" % i for i in range(3)], ["0", "1", "2"]) == OK
        # spread out, and `a` leads one already
        assert {leader(c, ca, "sup-%d" % i)[0] for i in range(3)} >= {b, d}


@test
def the_leader_dies():
    with Cluster(streams=True) as c:
        a, b, d = c.nodes
        ca, cb = client(a), client(b)
        assert ca.create("s", queue_leader_locator="client-local") == OK
        until(lambda: cb.metadata("s")[1]["s"][0], OK)
        until(lambda: cb.declare(1, "s", "one"), OK)
        until(lambda: cb.subscribe(1, "s"), OK)
        cb.publish(1, [b"1", b"2"], 1)
        cb.confirmed(2)
        assert len(cb.messages(2)) == 2
        a.kill()
        assert cb.gone(15) == (NOT_AVAILABLE, "s")
        at, _ = leader(c, cb, "s")
        assert at in (b, d)
        until(lambda: cb.declare(1, "s", "one"), OK)
        assert cb.sequence("one", "s") == (OK, 2)
        cb.publish(1, [b"2", b"3"], 2)
        cb.confirmed(2)
        until(lambda: cb.subscribe(1, "s"), OK)
        assert [m for _, m in cb.messages(3)] == [b"1", b"2", b"3"]
        a.start()
        x = client(a)
        until(lambda: x.subscribe(1, "s"), OK)
        assert [m for _, m in x.messages(3, 10)] == [b"1", b"2", b"3"]


@test
def groups_across_nodes():
    with Cluster(streams=True) as c:
        how = {"single-active-consumer": "true", "name": "app"}
        cs = [client(n) for n in c.nodes]
        assert cs[0].create("s", queue_leader_locator="client-local") == OK
        cs[0].declare(1, "s")
        cs[0].publish(1, [b"x"] * 10, 1)
        cs[0].confirmed(10)
        for x in cs:
            until(lambda: x.metadata("s")[1]["s"][0], OK)
        for i in (2, 1, 0):
            until(lambda: cs[i].subscribe_with(1, "s", FIRST, 10, how), OK)
        n, id, on = cs[2].update()
        assert on
        cs[2].updated(n)
        assert len(cs[2].messages(10)) == 10
        # (as long as it might only be out of reach, its consumer keeps its place; back as another run, it is gone)
        c.nodes[2].kill()
        assert cs[1].closes(1) is False
        c.nodes[2].start()
        n, id, on = cs[1].update(20)
        assert on
        cs[1].updated(n, ("offset", 4))
        assert len(cs[1].messages(6)) == 10
        assert cs[1].unsubscribe(1) == OK
        assert cs[0].update()[2]


@test
def a_node_is_drained():
    with Cluster(streams=True) as c:
        a, b, d = c.nodes
        ca, cb = client(a), client(b)
        assert ca.create("s") == OK
        until(lambda: len(cb.metadata("s")[0]) == 3)
        run(a, "drain", script="rabbitmq-upgrade")
        assert ca.closes(10)
        until(lambda: place(a) in cb.metadata("s")[0].values(), False)
        run(a, "revive", script="rabbitmq-upgrade")
        until(lambda: place(a) in cb.metadata("s")[0].values(), True)
        ca = client(a)
        until(lambda: ca.declare(1, "s"), OK)


if __name__ == "__main__":
    args = sys.argv[1:]
    if args and os.path.isdir(args[0]):
        cluster.LOGS = args.pop(0)
    failed = 0
    for t in TESTS:
        if args and t.__name__ not in args:
            continue
        at = time.time()
        try:
            t()
            print("ok   %s (%.1f s)" % (t.__name__, time.time() - at), flush=True)
        except Exception:
            failed += 1
            print("FAIL %s (%.1f s)" % (t.__name__, time.time() - at), flush=True)
            traceback.print_exc()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)
