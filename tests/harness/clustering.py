#!/usr/bin/env python3
"""Nodes that join, leave, stop and start in any order: the cases of upstream's clustering_management_SUITE that members.py
has not. python tests/harness/clustering.py [test…|all] [log dir]."""
import json, os, subprocess, sys, threading, time, traceback
import pika
import cluster
from cluster import Cluster, until
from members import at, confirmed, connects, disk_nodes, has, rows, run, running

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def clustered(*nodes, up=None):
    """All of them know all of them, and see those running that are."""
    names = sorted(n.name for n in nodes)
    seen = sorted(n.name for n in (up or nodes))
    for n in up or nodes:
        until(lambda: (disk_nodes(n), running(n)), (names, seen), 20)


def joins(node, to):
    run(node, "stop_app")
    run(node, "join_cluster", at(to), timeout=60)
    run(node, "start_app", timeout=60)


def halted(node):
    """Stopped in an orderly way, as a service manager does it."""
    node.process.terminate()
    assert node.process.wait(20) == 0


def cluster_id(node):
    return [p["value"] for p in rows(node, "list_global_parameters", script="rabbitmqctl") if p["name"] == "internal_cluster_id"]


@test
def id_of_the_cluster_stays():
    with Cluster(2) as c:
        a, b = c.nodes
        first = cluster_id(a)
        assert len(first) == 1 and "rabbitmq-cluster-id-" in str(first[0]), first
        for n in (a, b):
            assert cluster_id(b) == cluster_id(a) == first
            halted(n)
            n.launch()
            n.wait()
        assert cluster_id(b) == cluster_id(a) == first


@test
def applications_and_nodes_restart():
    with Cluster(2) as c:
        a, b = c.nodes
        clustered(a, b)
        for n in (a, b):
            run(n, "stop_app")
            run(n, "start_app", timeout=60)
            clustered(a, b)
        for n in (b, a):
            halted(n)
            n.launch()
            n.wait()
            clustered(a, b)


@test
def joining_what_cannot_be_joined():
    with Cluster(2, apart=True) as c:
        a, b = c.nodes
        run(a, "stop_app")
        assert a.tool("join_cluster", "non@existent", timeout=60)[0] != 0
        run(a, "start_app")
        clustered(a)
        run(a, "stop_app")
        assert a.tool("join_cluster", at(a), timeout=60)[0] != 0
        run(a, "start_app")
        clustered(a)
        # between joining and starting it is known, but does not run
        run(a, "stop_app")
        run(a, "join_cluster", at(b), timeout=60)
        names = sorted([a.name, b.name])
        until(lambda: (disk_nodes(b), running(b)), (names, [b.name]))
        run(a, "start_app")
        clustered(a, b)


@test
def joining_a_cluster_without_a_majority():
    with Cluster(3, apart=True) as c:
        a, b, d = c.nodes
        joins(a, b)
        clustered(a, b)
        for stop, start in ((lambda: halted(a), lambda: (a.launch(), a.wait())),
                            (lambda: run(a, "stop_app"), lambda: run(a, "start_app", timeout=60))):
            stop()
            run(d, "stop_app")
            t = []
            # it waits until there is a majority again
            waiter = threading.Thread(target=lambda: t.append(d.tool("join_cluster", at(b), timeout=90)))
            waiter.start()
            time.sleep(2)
            start()
            waiter.join()
            if t[0][0] != 0:
                run(d, "join_cluster", at(b), timeout=60)
            run(d, "start_app", timeout=60)
            clustered(a, b, d)
            run(d, "stop_app")
            run(d, "reset", timeout=60)
            run(d, "start_app")
            clustered(a, b)


@test
def forgetting_in_a_minority():
    with Cluster(3) as c:
        a, b, d = c.nodes
        clustered(a, b, d)
        halted(a)
        halted(d)
        code, out, err = b.tool("forget_cluster_node", a.name, timeout=120)
        if code == 0:
            # (a leader that has not yet seen that it is alone)
            code, out, err = b.tool("forget_cluster_node", d.name, timeout=120)
            assert code == 69 and "not_permitted" in err, (code, out, err)
        else:
            assert code == 75 and "timed out" in err and "minority" in err, (code, out, err)
        assert b.alive()
        # (as with upstream, the request stands in the log: it takes effect when there is a majority again)
        d.launch()
        d.wait()
        until(lambda: a.name in disk_nodes(b), False, 60)


@test
def forgetting_while_offline():
    with Cluster(2) as c:
        a, b = c.nodes
        halted(b)
        run(a, "stop_app")
        code, out, err = b.tool("forget_cluster_node", "--offline", a.name, timeout=60)
        assert code != 0 and "not_supported" in err, (code, out, err)


@test
def forgetting_removes_queues():
    with Cluster(2) as c:
        a, b = c.nodes
        ch = confirmed(a)
        ch.queue_declare("classic-queue", durable=True)
        ch.queue_bind("classic-queue", "amq.fanout")
        run(a, "stop_app")
        run(b, "forget_cluster_node", a.name)
        clustered(b)
        cluster.refused(404, "classic-queue", lambda: b.connect().channel().queue_declare("classic-queue", passive=True))
        assert rows(b, "list_bindings", script="rabbitmqctl") == []


@test
def resetting():
    with Cluster(2, apart=True) as c:
        a, b = c.nodes
        joins(b, a)
        clustered(a, b)
        confirmed(a).queue_declare("on-a", durable=True)
        ch = confirmed(b)
        ch.queue_declare("on-b", durable=True)
        run(a, "reset", code=64)
        run(b, "stop_app")
        run(b, "reset")
        clustered(a)
        assert [q["name"] for q in rows(a, "list_queues", "name", script="rabbitmqctl")] == ["on-a"]
        run(b, "start_app")
        clustered(b)
        assert rows(b, "list_queues", "name", script="rabbitmqctl") == []
        joins(b, a)
        clustered(a, b)
        # alone it cannot say that it leaves
        halted(a)
        run(b, "stop_app")
        has(run(b, "reset", code=75, timeout=120), "timed out", "minority")


@test
def forced_boots():
    with Cluster(3) as c:
        a, b, d = c.nodes
        run(a, "stop_app")
        assert run(a, "force_boot") == ""
        run(a, "start_app", timeout=60)
        clustered(a, b, d)
        for n in (a, d, b):
            halted(n)
        a.launch()
        d.launch()
        for n in (a, d):
            n.wait()
        clustered(a, b, d, up=[a, d])
        b.launch()
        b.wait()
        clustered(a, b, d)


@test
def starting_in_any_order():
    with Cluster(3) as c:
        a, b, d = c.nodes
        for order in ((d, b, a), (a, b, d)):
            for n in (a, b, d):
                halted(n)
            for n in order:
                n.launch()
                time.sleep(0.5)
            for n in order:
                n.wait()
            clustered(a, b, d)


@test
def alarms_of_all_nodes():
    with Cluster(2) as c:
        a, b = c.nodes
        run(a, "set_vm_memory_high_watermark", "0.000000001")
        run(b, "set_disk_free_limit", "2048G")

        def seen(n):
            d = json.loads(run(n, "alarms", "--formatter", "json", script="rabbitmq-diagnostics"))
            return sorted(set(what for what in ("Memory", "disk") for x in d.get("local", []) + d.get("global", [])
                              if what.lower() in x.lower() and (a if what == "Memory" else b).name in x))
        for n in (a, b):
            until(lambda: seen(n), ["Memory", "disk"])


@test
def waiting_for_nodes():
    with Cluster(2) as c:
        a, b = c.nodes
        path = os.path.join(a.home, "pid")
        with open(path, "w") as f:
            f.write("%d\n" % a.process.pid)
        run(a, "wait", path)
        halted(b)
        halted(a)
        # one of two does not get up alone, and is waited for as long as it takes
        a.launch()
        with open(path, "w") as f:
            f.write("%d\n" % a.process.pid)
        try:
            got = a.tool("wait", path, timeout=8)
            raise AssertionError(got)
        except subprocess.TimeoutExpired:
            pass
        b.launch()
        a.wait()
        b.wait()
        run(a, "wait", path)
        run(a, "await_online_nodes", "2")
        run(a, "await_online_nodes", "1")
        assert a.tool("await_online_nodes", "5", "-t", "1")[0] != 0


@test
def binding_again_on_a_node_that_lags():
    """Upstream's rebind_on_lagging_node: a binding goes on one node and comes back by another that has not heard yet."""
    with Cluster(3, proxied=True) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True)

        def bound(n):
            return len([x for x in rows(n, "list_bindings", "source_name", script="rabbitmqctl") if x["source_name"] == "amq.direct"])
        ch.queue_bind("q", "amq.direct", "k")
        for n in c.nodes:
            until(lambda: bound(n), 1)
        for k in range(5):
            other = c.nodes[1 + k % 2].connect().channel()
            ch.queue_unbind("q", "amq.direct", "k")
            other.queue_bind("q", "amq.direct", "k")
            for n in c.nodes:
                until(lambda: bound(n), 1)
            other.connection.close()
        # behind a slow network
        other = b.connect().channel()
        for (i, j), p in c.proxies.items():
            if 1 in (i, j):
                p.cut = True
        ch.queue_unbind("q", "amq.direct", "k")
        t = threading.Thread(target=lambda: other.queue_bind("q", "amq.direct", "k"))
        t.start()
        time.sleep(1)
        c.heal()
        t.join(30)
        assert not t.is_alive()
        for n in c.nodes:
            until(lambda: bound(n), 1, 20)


def main():
    args = sys.argv[1:]
    if args and not any(t.__name__ == args[-1] for t in TESTS) and args[-1] != "all":
        cluster.LOGS = args.pop()
        os.makedirs(cluster.LOGS, exist_ok=True)
    failed = 0
    for t in TESTS:
        if args and args != ["all"] and t.__name__ not in args:
            continue
        began = time.time()
        try:
            t()
            print("ok     %s (%.1f s)" % (t.__name__, time.time() - began), flush=True)
        except Exception:
            failed += 1
            print("FAILED %s" % t.__name__, flush=True)
            traceback.print_exc()
    print("%d failed" % failed)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
