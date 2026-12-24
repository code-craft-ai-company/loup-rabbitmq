#!/usr/bin/env python3
"""Streams in clusters of several nodes, as pika sees them. Needs `pip install pika`; run tools/build.sh first."""
import os, random, sys, time, traceback
import pika
from pika.exceptions import AMQPError
import cluster
from cluster import Cluster, count, until
from members import has, rows, run

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def declare(node, name, **args):
    a = {"x-queue-type": "stream"}
    a.update({"x-" + k.replace("_", "-"): v for k, v in args.items()})
    c = node.connect()
    c.channel().queue_declare(name, durable=True, arguments=a)
    c.close()


def confirming(node):
    c = node.connect()
    ch = c.channel()
    ch.confirm_delivery()
    return ch


def read(node, q, n, wait=5):
    """What this node's replica has: offsets and texts."""
    c = node.connect()
    ch = c.channel()
    ch.basic_qos(prefetch_count=500)
    out = []
    for m, p, b in ch.consume(q, arguments={"x-stream-offset": "first"}, inactivity_timeout=wait):
        if m is None:
            break
        out.append((p.headers["x-stream-offset"], b.decode()))
        ch.basic_ack(m.delivery_tag)
        if len(out) >= n:
            break
    c.close()
    return out


def leader(c, q):
    """The node that has the queue's leader."""
    for n in c.nodes:
        if n.alive():
            code, out, err = n.tool("-q", "-n", n.name, "list_queues", "name", "leader", "--no-table-headers", timeout=30)
            for line in out.splitlines():
                f = line.split("\t")
                if f[0] == q and len(f) > 1 and f[1].strip():
                    return [x for x in c.nodes if x.name == f[1].strip()][0]
    raise OSError("no leader of " + q)


def texts_of(got):
    return [b for _, b in got]


def keep_publishing(c, q, texts, seconds=60):
    """One after the other, again on another node until each is confirmed."""
    end = time.time() + seconds
    ch = None
    for t in texts:
        while True:
            try:
                if ch is None:
                    n = random.choice([n for n in c.nodes if n.alive()])
                    ch = n.connect(blocked_connection_timeout=5, socket_timeout=5).channel()
                    ch.confirm_delivery()
                ch.basic_publish("", q, t.encode(), mandatory=True)
                break
            except (AMQPError, OSError):
                ch = None
                if time.time() > end:
                    raise
                time.sleep(0.05)


@test
def every_node_has_it():
    with Cluster() as c:
        declare(c.nodes[0], "s")
        chs = [confirming(n) for n in c.nodes]
        for i in range(30):
            until(lambda: chs[i % 3].basic_publish("", "s", b"%d" % i, mandatory=True), None)
        got = [read(n, "s", 30) for n in c.nodes]
        assert sorted(int(b) for _, b in got[0]) == list(range(30)), got[0]
        assert got[1] == got[0] and got[2] == got[0]
        for ch in chs:
            until(lambda: count(ch, "s"), 30)
        # a consumer at the end hears of what comes, on any node
        for n in c.nodes:
            conn = n.connect()
            ch = conn.channel()
            ch.basic_qos(prefetch_count=10)
            heard = []
            ch.basic_consume("s", lambda _, m, p, b: heard.append(b), arguments={"x-stream-offset": "next"})
            conn.process_data_events(0.2)
            chs[0].basic_publish("", "s", n.name.encode())
            until(lambda: (conn.process_data_events(0.05), heard)[1], [n.name.encode()])
            conn.close()


@test
def leader_is_killed():
    with Cluster() as c:
        declare(c.nodes[0], "s")
        keep_publishing(c, "s", ["a%d" % i for i in range(20)])
        for r in range(3):
            l = leader(c, "s")
            l.kill()
            at = time.time()
            keep_publishing(c, "s", ["%d-%d" % (r, i) for i in range(20)])
            print("     (%s went, %.1f s until all was confirmed)" % (l.name, time.time() - at))
            l.start()
        want = ["a%d" % i for i in range(20)] + ["%d-%d" % (r, i) for r in range(3) for i in range(20)]
        got = [read(n, "s", 200, wait=1.5) for n in c.nodes]
        assert got[0] == got[1] == got[2], [len(g) for g in got]
        # (what was sent again because nobody said whether it is there can be there twice)
        texts = [b for _, b in got[0]]
        assert list(dict.fromkeys(texts)) == want, texts


@test
def leader_is_cut_off():
    with Cluster(proxied=True) as c:
        declare(c.nodes[0], "s")
        keep_publishing(c, "s", ["a%d" % i for i in range(5)])
        l = leader(c, "s")
        c.cut(l.i)
        conn = l.connect()
        ch = conn.channel()
        for i in range(5):
            ch.basic_publish("", "s", b"alone")
        conn.process_data_events(0.1)
        o = confirming([n for n in c.nodes if n is not l][0])
        until(lambda: o.basic_publish("", "s", b"b", mandatory=True), None, 40)
        c.heal()
        time.sleep(3)
        until(lambda: len({tuple(read(n, "s", 100, wait=1)) for n in c.nodes}), 1, 40)
        texts = [b for _, b in read(c.nodes[0], "s", 100, wait=1)]
        assert texts[:5] == ["a%d" % i for i in range(5)] and "b" in texts, texts


@test
def all_nodes_restart():
    with Cluster() as c:
        declare(c.nodes[1], "s", stream_max_segment_size_bytes=20000)
        keep_publishing(c, "s", ["%d" % i + "x" * 200 for i in range(500)])
        for n in c.nodes:
            n.kill()
        for n in c.nodes:
            n.launch()
        for n in c.nodes:
            n.wait()
        keep_publishing(c, "s", ["end"])
        for n in c.nodes:
            got = read(n, "s", 501)
            assert [int(b.rstrip("x")) for _, b in got[:500]] == list(range(500)) and got[500][1] == "end", len(got)


@test
def a_node_catches_up():
    with Cluster() as c:
        declare(c.nodes[0], "s", stream_max_segment_size_bytes=200000)
        keep_publishing(c, "s", ["0"])
        away = [n for n in c.nodes if n is not leader(c, "s")][0]
        away.kill()
        ch = [n for n in c.nodes if n.alive()][0].connect().channel()
        for i in range(1, 10000):
            ch.basic_publish("", "s", b"%d " % i + b"x" * 300)
        until(lambda: count(ch, "s") >= 10000, True, 20)
        away.start()
        got = read(away, "s", 10000, wait=10)
        assert [int(b.split()[0]) for _, b in got] == list(range(10000)), len(got)


@test
def the_tools():
    with Cluster() as c:
        a, b, d = c.nodes
        declare(a, "s", initial_cluster_size=1, queue_leader_locator="client-local")
        ch = a.connect().channel()
        ch.queue_declare("classic", durable=True)
        ch.queue_declare("quorum", durable=True, arguments={"x-queue-type": "quorum"})
        keep_publishing(c, "s", ["%d" % i for i in range(100)])

        def status(node=a):
            return {r["node"]: r for r in rows(node, "stream_status", "s", script="rabbitmq-streams")}

        def streams(node, *args, **kw):
            return run(node, *args, script="rabbitmq-streams", **kw)
        got = status(d)
        assert list(got) == [a.name] and got[a.name]["role"] == "writer" and got[a.name]["committed_offset"] == 99, got
        assert set(got[a.name]) == {"role", "node", "epoch", "offset", "committed_offset", "committed_chunk_id", "first_offset",
                                    "readers", "segments"}, got
        has(streams(b, "add_replica", "s", b.name), "Adding a replica for stream s on node " + b.name)
        until(lambda: status().get(b.name, {}).get("committed_offset"), 99)
        assert status()[b.name]["role"] == "replica"
        assert [r["result"] for r in rows(a, "grow", d.name, "all", script="rabbitmq-streams")] == ["ok"]
        until(lambda: status().get(d.name, {}).get("committed_offset"), 99)
        assert read(d, "s", 100) == [(i, str(i)) for i in range(100)]
        row = [r for r in rows(b, "list_queues", "name", "type", "leader", "members", "online", "state", "messages", "consumers",
                               script="rabbitmqctl") if r["name"] == "s"][0]
        assert sorted(row.pop("members")) == sorted(row.pop("online")) == [a.name, b.name, d.name]
        assert row == {"name": "s", "type": "stream", "leader": a.name, "state": "running", "messages": 100, "consumers": 0}, row
        # consumers, wherever they are
        for n in (b, d):
            conn = n.connect()
            k = conn.channel()
            k.basic_qos(prefetch_count=7)
            k.basic_consume("s", print, consumer_tag="on " + n.name)
            conn.process_data_events(0.1)
        got = rows(a, "list_consumers", script="rabbitmqctl")
        assert sorted(r["consumer_tag"] for r in got) == ["on " + b.name, "on " + d.name] and got[0]["prefetch_count"] == 7, got
        assert [r["consumers"] for r in rows(a, "list_queues", "name", "consumers", script="rabbitmqctl") if r["name"] == "s"] == [2]
        # leaders
        has(streams(b, "transfer_leadership", "s", d.name), d.name)
        until(lambda: status()[d.name]["role"], "writer")
        has(streams(b, "restart_stream", "s", "--preferred-leader-node", b.name), b.name)
        until(lambda: status()[b.name]["role"], "writer")
        assert leader(c, "s") is b
        keep_publishing(c, "s", ["more"])
        got = rows(a, "rebalance", "stream", script="rabbitmq-queues")
        assert got["value"] == [{"Node name": b.name, "Number of streams": 1}], got
        has(streams(a, "coordinator_status"), "leader", "follower")
        # members go, the leader too
        streams(a, "delete_replica", "s", b.name)
        until(lambda: sorted(status()), [a.name, d.name], 20)
        got = rows(a, "shrink", d.name, script="rabbitmq-streams")
        assert got == [{"vhost": "/", "name": "s", "size": 1, "result": "ok"}], got
        until(lambda: sorted(status()), [a.name], 20)
        has(streams(a, "delete_replica", "s", a.name, code=69), "Cannot delete the last member of a stream")
        assert rows(a, "shrink", a.name, script="rabbitmq-streams")[0]["result"] == "error: the last replica cannot be removed"
        assert texts_of(read(a, "s", 101))[-1] == "more"
        has(streams(a, "stream_status", "classic", code=69), "Cannot get stream status of a classic queue")
        has(streams(a, "add_replica", "quorum", b.name, code=69), "Cannot add replicas to quorum queues")
        has(streams(a, "delete_replica", "classic", b.name, code=69), "Cannot delete replicas from a classic queue")
        has(streams(a, "restart_stream", "quorum", code=69), "Cannot restart a quorum queue")
        has(streams(a, "transfer_leadership", "classic", b.name, code=69), "Cannot transfer leadership of a classic queue")
        has(streams(a, "stream_status", "none", code=65), "was not found")


@test
def a_node_is_drained():
    with Cluster() as c:
        a, b, d = c.nodes
        for i in range(4):
            declare(a, "s%d" % i, queue_leader_locator="client-local")
        ch = confirming(b)
        for i in range(4):
            until(lambda: ch.basic_publish("", "s%d" % i, b"x", mandatory=True), None)
        run(a, "drain", script="rabbitmq-upgrade")
        # (it returns once this node does not lead any more)
        for i in range(4):
            until(lambda: leader(c, "s%d" % i) in (b, d))
        run(a, "revive", script="rabbitmq-upgrade")
        for i in range(4):
            ch.basic_publish("", "s%d" % i, b"y", mandatory=True)
            assert texts_of(read(a, "s%d" % i, 2)) == ["x", "y"]
        d.kill()
        text = "queue 's0' in vhost '/' will become unavailable if node %s stops" % b.name
        until(lambda: text in b.tool("check_if_node_is_quorum_critical", script="rabbitmq-queues")[2])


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
