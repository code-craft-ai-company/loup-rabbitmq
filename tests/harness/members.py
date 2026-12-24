#!/usr/bin/env python3
"""Nodes and queue members that come and go, by the command line tools: python tests/harness/members.py [test…|all] [log dir]."""
import json, os, sys, threading, time, traceback
import pika
import cluster
from cluster import Cluster, Q, bodies, count, until

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def run(node, *args, code=0, script="rabbitmqctl", **kw):
    got, out, err = node.tool(*args, script=script, **kw)
    assert got == code, (node.name, args, got, out, err)
    return out if code == 0 else err


def queues(node, *args, **kw):
    return run(node, *args, script="rabbitmq-queues", **kw)


def rows(node, *args, script="rabbitmq-queues", **kw):
    return json.loads(run(node, *args, "--formatter", "json", script=script, **kw))


def has(text, *parts):
    for p in parts:
        assert p in text, "%r is not in:\n%s" % (p, text)


def members(node, q):
    """The queue's members by node: their role and kind."""
    return {r["Node Name"]: (r["Raft State"], r["Membership"]) for r in rows(node, "quorum_status", q)}


def leader(node, q):
    return [n for n, (role, _) in members(node, q).items() if role == "leader"]


def confirmed(node):
    ch = node.connect().channel()
    ch.confirm_delivery()
    return ch


def put(ch, q, *texts):
    for t in texts:
        ch.basic_publish("", q, t.encode(), pika.BasicProperties(delivery_mode=2), mandatory=True)


@test
def members_come_and_go():
    with Cluster() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True, arguments=dict(Q, **{"x-quorum-initial-group-size": 1}))
        put(ch, "q", *[str(i) for i in range(200)])
        assert list(members(a, "q")) == [a.name]
        has(queues(b, "add_member", "q", d.name), "Adding a member for queue q on node " + d.name)
        until(lambda: members(b, "q").get(d.name), ("follower", "voter"))
        queues(b, "add_member", "q", d.name)
        queues(b, "add_member", "q", b.name, "--membership", "voter")
        until(lambda: sorted(k for _, k in members(d, "q").values()), ["voter"] * 3)
        put(ch, "q", "more")
        # the first member goes while it leads
        queues(b, "delete_member", "q", a.name)
        until(lambda: sorted(members(b, "q")), [b.name, d.name])
        until(lambda: len(leader(b, "q")), 1)
        until(lambda: count(b.connect().channel(), "q"), 201)
        put(ch, "q", "still", "here")
        assert bodies(d.connect().channel(), "q") == [str(i) for i in range(200)] + ["more", "still", "here"]
        queues(b, "delete_member", "q", d.name)
        has(queues(b, "delete_member", "q", b.name, code=69), "last_node")
        # and comes back, with nothing of what it had
        put(ch, "q", "x")
        queues(d, "add_member", "q", a.name)
        until(lambda: members(d, "q").get(a.name), ("follower", "voter"))
        assert rows(b, "list_queues", "name", "members", script="rabbitmqctl")[0]["members"] in ([a.name, b.name], [b.name, a.name])
        assert bodies(ch, "q") == ["x"]
        has(queues(a, "add_member", "none", b.name, code=65), "queue 'none' was not found in virtual host '/'")
        has(queues(a, "add_member", "q", "rabbit-9@localhost", code=64), "node rabbit-9@localhost is not a member of the cluster")
        ch.queue_declare("classic", durable=True)
        has(queues(a, "add_member", "classic", b.name, code=69), "rabbit_classic_queue")


@test
def grow_and_shrink():
    with Cluster() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        for i in range(6):
            ch.queue_declare("q%d" % i, durable=True, arguments=dict(Q, **{"x-quorum-initial-group-size": 1}))
            put(ch, "q%d" % i, "m")
        got = rows(b, "grow", d.name, "all")
        assert all(r["result"] == "ok" and r["size"] == 2 for r in got), got
        until(lambda: all(k == "voter" for i in range(6) for _, k in members(a, "q%d" % i).values()))
        assert rows(b, "grow", b.name, "even", "--queue-pattern", "q[01]") == [
            {"vhost": "/", "name": "q%d" % i, "size": 3, "result": "ok"} for i in (0, 1)]
        until(lambda: all(len(members(a, "q%d" % i)) == 3 for i in (0, 1)))
        until(lambda: all(k == "voter" for i in range(6) for _, k in members(a, "q%d" % i).values()))
        got = rows(a, "grow_to_count", "3", "all")
        assert sorted(r["name"] for r in got) == ["q2", "q3", "q4", "q5"] and all(r["size"] == 3 for r in got), got
        until(lambda: all(k == "voter" for i in range(6) for _, k in members(a, "q%d" % i).values()))
        got = rows(a, "shrink", d.name)
        assert len(got) == 6 and all(r["result"] == "ok" and r["size"] == 2 for r in got), got
        assert all(d.name not in members(a, "q%d" % i) for i in range(6))
        assert all(bodies(ch, "q%d" % i) == ["m"] for i in range(6))
        has(queues(a, "grow", d.name, "some", code=64), "strategy 'some' is not recognised.")
        has(queues(a, "grow_to_count", "0", "all", code=64), "node count '0' must be greater than 0.")
        has(queues(a, "grow", d.name, "all", "--membership", "x", code=64), "voter status 'x' is not recognised.")


@test
def leaders_move():
    with Cluster() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        for i in range(9):
            ch.queue_declare("q%d" % i, durable=True, arguments=dict(Q, **{"x-queue-leader-locator": "client-local"}))
        assert leader(d, "q0") == [a.name]
        has(queues(b, "transfer_leadership", "q0", d.name), d.name)
        assert leader(a, "q0") == [d.name]
        has(queues(b, "transfer_leadership", "q0", d.name, code=69), "The target node is already the leader of this queue")
        put(ch, "q0", "one")
        assert bodies(ch, "q0") == ["one"]
        # whatever a publisher sends meanwhile arrives
        sent, stop = [], threading.Event()

        def publish():
            mine = confirmed(b)
            n = 0
            while not stop.is_set():
                put(mine, "q1", str(n))
                sent.append(str(n))
                n += 1
        t = threading.Thread(target=publish)
        t.start()
        for n in (b, d, a, d):
            queues(a, "transfer_leadership", "q1", n.name)
            time.sleep(0.2)
        stop.set()
        t.join()
        assert len(sent) > 50 and bodies(ch, "q1") == sent, len(sent)
        got = {r["Node name"]: r["Number of quorum queues"] for r in rows(b, "rebalance", "all")["value"]}
        assert got == {n.name: 3 for n in c.nodes}, got
        assert sorted(leader(a, "q%d" % i)[0] for i in range(9)) == sorted([n.name for n in c.nodes] * 3)
        has(queues(a, "rebalance", "x", code=64), "type x is not supported. Try one of all, quorum, stream.")


@test
def looking_into_queues():
    with Cluster(conf="cluster_formation.target_cluster_size_hint = 3\n") as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True, arguments=Q)
        ch.queue_declare("classic", durable=True)
        ch.basic_publish("", "q", b"x" * 80, pika.BasicProperties(content_type="text/plain", headers={"h": "v"}))
        put(ch, "q", "second")
        got = rows(b, "peek", "q", "1")
        assert got["result"] == "ok", got
        m = got["message"]
        assert m["payload (max 64 bytes)"] == "x" * 64 and m["content_type"] == "text/plain" and m["header.h"] == "v", m
        assert m["routing_keys"] == ["q"], m
        has(queues(b, "peek", "q", "2"), "second")
        has(queues(b, "peek", "q", "3", code=69), "Target queue does not have a message at that position")
        has(queues(b, "peek", "none", "1", code=69), "Target queue was not found in virtual host '/'")
        has(queues(b, "peek", "classic", "1", code=69), "Cannot peek into a classic queue")
        has(queues(b, "peek", "q", "0", code=64), "position value must be a positive integer")
        queues(b, "reclaim_quorum_memory", "q")
        has(queues(b, "reclaim_quorum_memory", "classic", code=69), "This operation is not applicable to classic queues")
        has(queues(b, "force_checkpoint"), "q")
        has(run(b, "has_reached_target_cluster_size", script="rabbitmq-upgrade"), "Target cluster size has been reached")
        has(queues(b, "check_if_node_is_quorum_critical"), "reported no queues/streams with minimum quorum")
        has(queues(b, "check_if_node_is_mirror_sync_critical"), "ok")
        has(queues(b, "check_if_new_quorum_queue_replicas_have_finished_initial_sync"), "no queues with promotable replicas")
        run(b, "await_online_quorum_plus_one", script="rabbitmq-upgrade")
        run(b, "post_upgrade", script="rabbitmq-upgrade")
        d.kill()
        text = "queue 'q' in vhost '/' will become unavailable if node %s stops" % b.name
        until(lambda: text in b.tool("check_if_node_is_quorum_critical", script="rabbitmq-queues")[2])
        has(run(b, "await_online_quorum_plus_one", "--timeout", "1", script="rabbitmq-upgrade", code=69), "time is up")
        assert members(b, "q")[d.name][0] == "unknown"
        d.start()
        run(b, "await_online_quorum_plus_one", script="rabbitmq-upgrade", timeout=60)


if __name__ == "__main__":
    known = {t.__name__: t for t in TESTS}
    names = [a for a in sys.argv[1:] if a in known]
    logs = [a for a in sys.argv[1:] if a not in known and a != "all"]
    if logs:
        cluster.LOGS = logs[0]
        os.makedirs(logs[0], exist_ok=True)
    bad = 0
    for n in names or known:
        began = time.time()
        try:
            known[n]()
            print("PASS %s (%.1f s)" % (n, time.time() - began), flush=True)
        except Exception:
            bad += 1
            print("FAIL %s" % n, flush=True)
            traceback.print_exc()
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)
