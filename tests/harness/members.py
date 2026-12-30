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
        sent, took, stop = [], [], threading.Event()

        def publish():
            mine = confirmed(b)
            n = 0
            while not stop.is_set():
                at = time.time()
                put(mine, "q1", str(n))
                took.append(time.time() - at)
                sent.append(str(n))
                n += 1
        t = threading.Thread(target=publish)
        t.start()
        for n in (b, d, a, d):
            queues(a, "transfer_leadership", "q1", n.name)
            time.sleep(0.2)
        stop.set()
        t.join()
        # (none waits for a timer, also not the first one, of which a new leader may not know)
        assert len(sent) > 20 and max(took) < 2, (len(sent), max(took))
        assert bodies(ch, "q1") == sent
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


def state(node):
    return json.loads(run(node, "status", "--formatter", "json")) if node.alive() else None


def running(node):
    return sorted(json.loads(run(node, "cluster_status", "--formatter", "json"))["running_nodes"])


def disk_nodes(node):
    return sorted(json.loads(run(node, "cluster_status", "--formatter", "json"))["disk_nodes"])


def at(node):
    return "%s:%d" % (node.name, node.node_port)


def connects(node):
    try:
        node.connect().close()
        return True
    except (pika.exceptions.AMQPError, OSError):
        return False


@test
def application_stops_and_starts():
    with Cluster(1, apart=True) as c:
        a, = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True)
        ch.queue_declare("qq", durable=True, arguments=Q)
        for q in ("q", "qq"):
            put(ch, q, *[str(i) for i in range(100)])
        pid = a.process.pid
        for k in range(3):
            conn = a.connect()
            has(run(a, "stop_app"), "Stopping rabbit application on node " + a.name)
            try:
                conn.process_data_events(1)
                raise AssertionError("still connected")
            except pika.exceptions.ConnectionClosedByBroker as e:
                assert e.reply_code == 320 and "shutdown" in e.reply_text, e
            assert not connects(a)
            run(a, "stop_app")
            has(run(a, "ping", script="rabbitmq-diagnostics"), "Ping succeeded")
            has(run(a, "list_queues", code=64), "requires the 'rabbit' app to be running on the target node")
            run(a, "check_running", script="rabbitmq-diagnostics", code=69)
            has(run(a, "start_app"), "Starting node " + a.name)
            run(a, "start_app")
            ch = confirmed(a)
            for q in ("q", "qq"):
                assert count(ch, q) == 100
        assert a.process.pid == pid and a.alive()
        has(run(a, "reset", code=64), "requires the 'rabbit' app to be stopped on the target node")
        run(a, "stop_app")
        has(run(a, "force_reset", code=69), "Forced reset is unsupported with Khepri")
        has(run(a, "reset"), "Resetting node " + a.name)
        run(a, "start_app")
        assert rows(a, "list_queues", "name", script="rabbitmqctl") == []
        run(a, "await_startup")
        has(run(a, "await_online_nodes", "2", "-t", "1", code=70), "Not enough nodes joined")
        # what the configuration says is read again
        with open(a.options[1], "a") as f:
            f.write("channel_max = nonsense\n")
        run(a, "stop_app")
        has(run(a, "start_app", code=69), "channel_max")
        assert a.alive()
        with open(a.options[1], "w") as f:
            f.write("channel_max = 7\n")
        run(a, "start_app")
        assert a.connect()._impl.params.channel_max == 7


@test
def nodes_are_stopped_and_waited_for():
    with Cluster(1, apart=True) as c:
        a, = c.nodes
        pid = a.process.pid
        threading.Thread(target=a.process.wait).start()
        out = run(a, "shutdown")
        assert out.splitlines() == ["Shutting down RabbitMQ node %s running at PID %d" % (a.name, pid),
                                    "Waiting for PID %d to terminate" % pid,
                                    "RabbitMQ node %s running at PID %d successfully shut down" % (a.name, pid)], out
        assert a.process.wait(5) == 0
        run(a, "stop", code=69)
        has(run(a, "stop", "--idempotent"), "Node %s is no longer running" % a.name)
        path = os.path.join(a.home, "pid")
        waiter = []
        t = threading.Thread(target=lambda: waiter.append(a.tool("wait", path, "--timeout", "20", timeout=40)))
        t.start()
        time.sleep(0.5)
        a.launch()
        with open(path, "w") as f:
            f.write("%d\n" % a.process.pid)
        t.join()
        code, out, err = waiter[0]
        assert code == 0, waiter
        has(out, "Waiting for pid file '%s' to appear" % path, "pid is %d" % a.process.pid,
            "Applications 'rabbit_and_plugins' are running on node '%s'" % a.name)
        run(a, "wait", "--pid", str(a.process.pid))
        has(run(a, "wait", "--pid", "999999", code=70), "Error: process is not running.")
        has(run(a, "wait", code=64), "No pid or pidfile specified")
        a.wait()
        reaper = threading.Thread(target=a.process.wait)
        reaper.start()
        has(run(a, "stop", path), "process %d (take from pid file %s) is no longer running" % (a.process.pid, path))


@test
def nodes_join_and_leave():
    with Cluster(3, apart=True) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True, arguments=Q)
        put(ch, "q", "one", "two")
        confirmed(b).queue_declare("mine", durable=True)
        has(run(a, "join_cluster", at(a), code=70), "cannot cluster node with itself")
        has(run(b, "join_cluster", "rabbit-9@localhost:1", code=69), "rabbit-9@localhost")
        # a running node stops, joins and goes on
        has(run(b, "join_cluster", at(a), timeout=60), "Clustering node %s with %s" % (b.name, at(a)))
        assert running(a) == running(b) == [a.name, b.name]
        assert [r["name"] for r in rows(b, "list_queues", "name", script="rabbitmqctl")] == ["q"]
        has(run(b, "join_cluster", at(a)), "already a member of this cluster")
        # a stopped one stays stopped
        run(d, "stop_app")
        run(d, "join_cluster", at(b), timeout=60)
        assert not connects(d) and disk_nodes(a) == [a.name, b.name, d.name]
        until(lambda: running(a), [a.name, b.name])
        run(d, "start_app")
        until(lambda: running(a), [a.name, b.name, d.name])
        run(a, "await_online_nodes", "3")
        got = rows(a, "grow", b.name, "all") + rows(a, "grow", d.name, "all")
        assert [r["result"] for r in got] == ["ok", "ok"], got
        until(lambda: sorted(k for _, k in members(a, "q").values()), ["voter"] * 3)
        # one is taken out while its application is stopped
        has(run(a, "forget_cluster_node", b.name, code=69), "must be stopped with 'rabbitmqctl -n %s stop_app'" % b.name)
        has(run(a, "forget_cluster_node", "rabbit-9@localhost", code=69), "The node selected is not in the cluster")
        confirmed(b).queue_declare("on-b", durable=True)
        run(b, "stop_app")
        has(run(a, "forget_cluster_node", b.name), "Removing node %s from the cluster" % b.name)
        assert disk_nodes(a) == disk_nodes(d) == [a.name, d.name]
        assert sorted(members(a, "q")) == [a.name, d.name]
        assert [r["name"] for r in rows(a, "list_queues", "name", script="rabbitmqctl")] == ["q"]
        # it does not know, and has to be reset
        has(run(b, "start_app", code=69, timeout=60), "disagrees")
        run(b, "reset")
        run(b, "start_app")
        assert running(b) == [b.name]
        run(b, "join_cluster", at(d), timeout=60)
        assert running(b) == [a.name, b.name, d.name]
        # one leaves by itself
        run(d, "stop_app")
        run(d, "reset")
        assert disk_nodes(a) == [a.name, b.name] and sorted(members(a, "q")) == [a.name]
        run(d, "start_app")
        assert running(d) == [d.name]
        assert bodies(ch, "q") == ["one", "two"]


@test
def killed_node_is_forgotten():
    with Cluster() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True, arguments=dict(Q, **{"x-queue-leader-locator": "client-local"}))
        confirmed(b).queue_declare("q2", durable=True, arguments=dict(Q, **{"x-queue-leader-locator": "client-local"}))
        put(ch, "q", *[str(i) for i in range(50)])
        a.kill()
        until(lambda: running(b), [b.name, d.name])
        run(b, "forget_cluster_node", a.name)
        assert disk_nodes(d) == [b.name, d.name]
        until(lambda: sorted(members(b, "q")), [b.name, d.name])
        put(confirmed(b), "q", "more")
        # with its old data it does not come back
        a.launch()
        assert a.process.wait(20) == 1
        # but blank it does
        import shutil
        shutil.rmtree(a.data)
        a.launch()
        a.wait()
        until(lambda: running(b), [a.name, b.name, d.name])
        assert rows(b, "grow", a.name, "all", )[0]["result"] == "ok"
        until(lambda: sorted(k for _, k in members(a, "q").values()), ["voter"] * 3)
        assert bodies(a.connect().channel(), "q") == [str(i) for i in range(50)] + ["more"]
        # most are lost: the one that is left goes on alone
        a.kill()
        b.kill()
        run(d, "force_standalone_khepri_boot")
        # (queues that have no majority any more stay as they are, and that is said)
        for n in (a, b):
            has(run(d, "forget_cluster_node", n.name, code=69, timeout=30), "failed to shrink some entities on node " + n.name)
        assert disk_nodes(d) == [d.name]


@test
def maintenance():
    with Cluster() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        for i in range(6):
            ch.queue_declare("q%d" % i, durable=True, arguments=dict(Q, **{"x-queue-leader-locator": "client-local"}))
            put(ch, "q%d" % i, "m")
        other = d.connect()
        has(run(a, "drain", script="rabbitmq-upgrade"), "Will put node %s into maintenance mode" % a.name)
        try:
            ch.connection.process_data_events(1)
            raise AssertionError("still connected")
        except pika.exceptions.ConnectionClosedByBroker as e:
            assert "Node was put into maintenance mode" in e.reply_text, e
        assert not connects(a) and other.is_open
        assert all(leader(b, "q%d" % i) in ([b.name], [d.name]) for i in range(6))
        assert state(a)["is_under_maintenance"] is True
        has(run(b, "cluster_status"), "Node: %s, status: marked for maintenance" % a.name)
        ch = confirmed(b)
        put(ch, "q0", "x")
        for i in range(9):
            ch.queue_declare("c%d" % i, durable=True, arguments={"x-queue-leader-locator": "balanced"})
        there = [r["name"] for r in rows(a, "list_queues", "name", "--local", script="rabbitmqctl")]
        assert not any(n.startswith("c") for n in there), there
        has(run(a, "revive", script="rabbitmq-upgrade"), "Will put node %s back into regular operating mode" % a.name)
        until(lambda: connects(a))
        assert state(a)["is_under_maintenance"] is False
        assert bodies(a.connect().channel(), "q0") == ["m", "x"]
        # a node that starts anew serves again
        run(a, "drain", script="rabbitmq-upgrade")
        run(a, "stop_app")
        run(a, "start_app")
        until(lambda: connects(a))


RECONCILES = "".join("quorum_queue.continuous_membership_reconciliation.%s\n" % s for s in (
    "enabled = true", "auto_remove = true", "interval = 5000", "trigger_interval = 1000", "target_group_size = 3"))


def stays(f, want, seconds):
    end = time.time() + seconds
    while time.time() < end:
        got = f()
        assert got == want, got
        time.sleep(0.5)


# quorum_queue_member_reconciliation_SUITE
@test
def queues_grow_and_shrink_by_themselves():
    with Cluster(3, conf=RECONCILES, apart=True) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True, arguments=Q)
        put(ch, "q", "one", "two")
        # with two nodes, the size that is wanted cannot be reached
        run(b, "join_cluster", at(a), timeout=60)
        stays(lambda: list(members(a, "q")), [a.name], 7)
        # and one under maintenance does not count
        run(b, "drain", script="rabbitmq-upgrade")
        run(d, "join_cluster", at(a), timeout=60)
        stays(lambda: list(members(a, "q")), [a.name], 7)
        run(b, "revive", script="rabbitmq-upgrade")
        until(lambda: sorted(k for _, k in members(a, "q").values()), ["voter"] * 3, 15)
        put(ch, "q", "three")
        # a queue made now is whole at once
        ch.queue_declare("new", durable=True, arguments=Q)
        assert len(members(a, "new")) == 3
        run(d, "stop_app")
        time.sleep(2)
        run(a, "forget_cluster_node", d.name)
        until(lambda: sorted(members(a, "q")), [a.name, b.name], 15)
        until(lambda: sorted(members(a, "new")), [a.name, b.name], 15)
        assert bodies(ch, "q") == ["one", "two", "three"]


@test
def a_policy_says_how_many_members():
    """A queue grows to what its policy aims at, by the argument if that is more, and does not shrink again."""
    with Cluster(3, conf=RECONCILES.replace("target_group_size = 3", "target_group_size = 1")) as c:
        a = c.nodes[0]
        ch = confirmed(a)
        for q in "p", "other": ch.queue_declare(q, durable=True, arguments=dict(Q, **{"x-quorum-initial-group-size": 1}))
        put(ch, "p", "one")
        stays(lambda: (len(members(a, "p")), len(members(a, "other"))), (1, 1), 6)
        run(a, "set_policy", "wide", "^p$", '{"target-group-size":3}', "--apply-to", "quorum_queues", script="rabbitmqctl")
        until(lambda: sorted(k for _, k in members(a, "p").values()), ["voter"] * 3, 15)
        assert len(members(a, "other")) == 1
        run(a, "clear_policy", "wide", script="rabbitmqctl")
        stays(lambda: len(members(a, "p")), 3, 6)
        assert bodies(ch, "p") == ["one"]


@test
def members_of_forgotten_nodes_stay_unless_told():
    with Cluster(4, conf=RECONCILES.replace("auto_remove = true", "auto_remove = false")) as c:
        a, b, d, e = c.nodes
        ch = confirmed(a)
        ch.queue_declare("q", durable=True, arguments=dict(Q, **{"x-quorum-initial-group-size": 1}))
        until(lambda: len(members(a, "q")), 3, 15)
        stays(lambda: len(members(a, "q")), 3, 6)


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
