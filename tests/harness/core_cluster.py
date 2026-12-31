#!/usr/bin/env python3
"""What the core does on several nodes and over restarts: cases of upstream's classic_queue_SUITE, cluster_minority_SUITE,
cli_forget_cluster_node_SUITE, maintenance_mode_SUITE, clustering_recovery_SUITE, dynamic_qq_SUITE and others. python tests/harness/core_cluster.py [test,…|all] [log dir]."""
import json, socket, time
import pika
from pika.exceptions import AMQPConnectionError, ConnectionClosedByBroker
import quorum_cluster
from cluster import Cluster, Node, bodies, count, until
from members import at, confirmed, disk_nodes, has, leader, members, put, queues, rows, run, running
from quorum_cluster import Reader

TESTS = []
MINORITY = "Khepri cluster could be in minority"


def test(f):
    TESTS.append(f)
    return f


def there(node, *names):
    got = {r["name"] for r in rows(node, "list_queues", "name", script="rabbitmqctl")}
    return [n in got for n in names]


def classic(ch, name, **more): ch.queue_declare(name, durable=True, arguments={"x-queue-type": "classic", **{"x-" + k.replace("_", "-"): v for k, v in more.items()}})


def stop(node):
    """In an orderly way."""
    node.process.terminate()
    node.process.wait(30)


# ---- classic_queue_SUITE

@test
def expiry_goes_on_while_the_node_is_down():
    with Cluster(1) as c:
        a = c.nodes[0]
        k = a.connect(); ch = k.channel()
        classic(ch, "short", expires=5000); classic(ch, "short priority", expires=5000, max_priority=5)
        classic(ch, "used", expires=5500); classic(ch, "idle", expires=9000); classic(ch, "long", expires=60000); classic(ch, "never")
        ch.basic_consume("used", print)
        for _ in range(4): k.process_data_events(1)
        start = time.time()
        k.close(); stop(a)
        time.sleep(4.5)
        a.launch(); a.wait()
        assert time.time() - start < 5.5, "too slow for this test"
        # those not used for long enough are gone soon, though they have not been up for that time; a consumer is a use until the end
        until(lambda: there(a, "short", "short priority", "used", "idle", "long", "never")[:2], [False, False], 2)
        assert there(a, "long", "never") == [True, True]
        until(lambda: there(a, "used", "idle"), [False, False], 5)
        assert there(a, "long", "never") == [True, True]


@test
def a_policy_for_expiry_that_comes_while_the_node_is_down():
    with Cluster(3) as c:
        a, b, d = c.nodes
        classic(a.connect().channel(), "q")
        def policy(): run(b, "set_policy", "--apply-to", "queues", "expires", "^q$", '{"expires":8000}')
        policy(); run(b, "clear_policy", "expires")
        time.sleep(5)
        stop(a); policy(); time.sleep(4)
        a.launch(); a.wait()
        until(lambda: there(a, "q"), [True])
        time.sleep(1); assert there(a, "q") == [True]
        until(lambda: there(a, "q"), [False], 12)


@test
def where_classic_queues_go():
    with Cluster(3, conf="deprecated_features.permit.queue_master_locator = true\n") as c:
        where = lambda q: [r["pid"] for r in rows(c.nodes[0], "list_queues", "name", "pid", script="rabbitmqctl") if r["name"] == q][0]
        for n in c.nodes:
            classic(n.connect().channel(), "local", queue_leader_locator="client-local")
            assert n.name in where("local"), where("local")
            n.connect().channel().queue_delete("local")
        ch = c.nodes[0].connect().channel()
        for how in ({"queue_leader_locator": "balanced"}, {"queue_master_locator": "least-leaders"}, {"queue_master_locator": "random"},
                    {"queue_master_locator": "min-masters"}):
            for q in ("q1", "q2", "q3"): classic(ch, q, **how)
            assert len({n.name for n in c.nodes for q in ("q1", "q2", "q3") if n.name in where(q)}) == 3, (how, [where(q) for q in ("q1", "q2", "q3")])
            for q in ("q1", "q2", "q3"): ch.queue_delete(q)


# ---- cluster_minority_SUITE

@test
def what_a_minority_can_do():
    with Cluster(3, conf="metadata_store.khepri.default_timeout = 3000\n") as c:
        a, b, d = c.nodes
        ch = a.connect().channel()
        classic(ch, "test-queue"); classic(ch, "to delete")
        for kind in ("stream", "quorum"): ch.queue_declare("delete " + kind, durable=True, arguments={"x-queue-type": kind})
        ch.exchange_declare("to delete"); ch.exchange_bind("amq.fanout", "amq.direct", "to delete")
        run(a, "add_vhost", "vhost1"); run(a, "add_user", "user1", "secret")
        run(a, "set_policy", "to-delete", ".*", '{"max-length":100}')
        b.kill(); d.kill()
        def refused(f):
            k = a.connect(heartbeat=0)
            try: f(k.channel())
            except ConnectionClosedByBroker as e: assert e.reply_code == 541, e; return
            raise AssertionError("it was done")
        for f in (lambda ch: ch.exchange_declare("new"), lambda ch: ch.exchange_delete("to delete"),
                  lambda ch: ch.exchange_bind("amq.fanout", "amq.direct", "key"), lambda ch: ch.exchange_unbind("amq.fanout", "amq.direct", "to delete"),
                  lambda ch: classic(ch, "new"), lambda ch: ch.queue_delete("to delete"), lambda ch: ch.queue_delete("delete stream"),
                  lambda ch: ch.queue_delete("delete quorum")): refused(f)
        # messages of a queue that is here need no majority
        ch = confirmed(a)
        ch.basic_publish("", "test-queue", b"msg"); assert ch.basic_get("test-queue", auto_ack=True)[2] == b"msg"
        k = a.connect().channel(); r = Reader(k, "test-queue"); ch.basic_publish("", "test-queue", b"more"); r.next("more")
        for command in (("add_vhost", "vhost2"), ("update_vhost_metadata", "/", "--tags", "carrots"), ("delete_vhost", "vhost1"), ("add_user", "user2", "secret"),
                        ("set_user_tags", "user1", "admin"), ("delete_user", "user1"), ("set_policy", "p", ".*", '{"max-length":1}'),
                        ("clear_policy", "to-delete")):
            code, out, err = a.tool(*command, timeout=60)
            assert code not in (0, None), (command, out, err)
        code, out, err = a.tool("list_queues", "name", timeout=60); assert code == 0 and "to delete" in out, (out, err)
        # what timed out stands in the log and is done once there is a majority again (as upstream)
        b.launch(); b.wait()
        until(lambda: there(b, "test-queue", "new", "to delete", "delete stream", "delete quorum"), [True, True, False, False, False])


@test
def members_and_a_minority():
    with Cluster(4, apart=True) as c:
        from clustering import joins
        a, b, d, e = c.nodes
        joins(b, a); joins(d, a)
        until(lambda: len(disk_nodes(a)), 3)
        b.kill(); d.kill()
        run(e, "stop_app")
        code, out, err = e.tool("join_cluster", at(a), timeout=120)
        assert code == 69 and (MINORITY in out + err or "did not take this node in" in out + err), (code, out, err)
        code, out, err = a.tool("forget_cluster_node", b.name, timeout=120)
        assert code == 75 and MINORITY in out + err, (code, out, err)


# ---- cli_forget_cluster_node_SUITE

@test
def forgetting_the_last_member():
    """A node with the last members of queues cannot be forgotten, though the other queues have left it by then."""
    with Cluster(3, streams=True) as c:
        a, b, d = c.nodes
        ch = d.connect().channel()
        def declare(name, kind, **more): ch.queue_declare(name, durable=True, arguments={"x-queue-type": kind, **{"x-" + k.replace("_", "-"): v for k, v in more.items()}})
        declare("q1", "quorum", quorum_initial_group_size=1); declare("q2", "quorum")
        declare("s1", "stream", initial_cluster_size=1); declare("s2", "stream")
        until(lambda: [len(members(a, q)) for q in ("q1", "q2")], [1, 3], 20)
        size = lambda q: [len(r["members"]) for r in rows(a, "list_queues", "name", "members", script="rabbitmqctl") if r["name"] == q][0]
        until(lambda: [size(s) for s in ("s1", "s2")], [1, 3], 20)
        run(d, "stop_app")
        code, out, err = a.tool("forget_cluster_node", d.name, timeout=60)
        assert code == 69, (code, out, err)
        assert sorted(disk_nodes(a)) == [a.name, b.name], disk_nodes(a)
        until(lambda: [size(q) for q in ("q1", "q2", "s1", "s2")], [1, 2, 1, 2], 20)


# ---- maintenance_mode_SUITE

@test
def maintenance():
    with Cluster(3) as c:
        a, b, d = c.nodes
        k = a.connect(); ch = k.channel()
        ch.queue_declare("qq.1", durable=True, arguments={"x-queue-type": "quorum", "x-queue-leader-locator": "client-local"})
        assert leader(a, "qq.1") == [a.name]
        state = lambda n: json.loads(n.tool("status", "--formatter", "json", script="rabbitmq-diagnostics")[1])["is_under_maintenance"]
        assert [state(n) for n in c.nodes] == [False] * 3
        run(a, "drain", script="rabbitmq-upgrade")
        assert state(a) and not state(b)
        def gone():
            try: k.process_data_events(0.05)
            except AMQPConnectionError: return True
        until(gone, True, 30)
        try: a.connect()
        except AMQPConnectionError: pass
        else: raise AssertionError("it still listens")
        until(lambda: leader(b, "qq.1") in ([b.name], [d.name]), True, 20)
        # the cluster goes on, whoever led it
        b.connect().channel().queue_declare("qq.2", durable=True, arguments={"x-queue-type": "quorum"})
        run(a, "revive", script="rabbitmq-upgrade")
        until(lambda: state(a), False)
        a.connect().close()
        # a node that was drained and starts again is one like the others
        run(a, "drain", script="rabbitmq-upgrade"); stop(a); a.launch(); a.wait()
        assert not state(a)


# ---- rabbitmqctl_integration_SUITE, crashing_queues_SUITE

@test
def queues_here_and_elsewhere():
    with Cluster(3) as c:
        a, b, d = c.nodes
        for i, n in enumerate(c.nodes):
            ch = n.connect().channel()
            for j in range(3): classic(ch, "%d-%d" % (i, j), queue_leader_locator="client-local")
        names = lambda n, *how: sorted(n.tool("list_queues", *how, "name", "--no-table-headers", "-q")[1].split())
        of = lambda *which: ["%d-%d" % (i, j) for i in which for j in range(3)]
        assert names(a, "--local") == of(0) and names(b, "--local") == of(1)
        assert names(a, "--online") == names(a) == of(0, 1, 2) and names(a, "--offline") == []
        d.kill()
        for n in (a, b):
            until(lambda: names(n, "--offline"), of(2), 20)
            assert names(n, "--online") == of(0, 1) and names(n, "--local") == of(c.nodes.index(n)) and names(n) == of(0, 1, 2)
        states = lambda: {r["name"]: r["state"] for r in rows(a, "list_queues", "name", "state", script="rabbitmqctl")}
        assert {states()[q] for q in of(0, 1)} == {"running"} and {states()[q] for q in of(2)} == {"down"}, states()


# ---- priority_queue_recovery_SUITE

@test
def priorities_after_a_restart():
    with Cluster(1) as c:
        a = c.nodes[0]
        ch = confirmed(a); classic(ch, "q", max_priority=3)
        for p in (1, 2, 3) * 3: ch.basic_publish("", "q", b"%d" % p, pika.BasicProperties(priority=p, delivery_mode=2))
        stop(a); a.launch(); a.wait()
        ch = a.connect().channel()
        assert [ch.basic_get("q", auto_ack=True)[2] for _ in range(9)] == [b"3"] * 3 + [b"2"] * 3 + [b"1"] * 3
        assert ch.basic_get("q")[0] is None


# ---- vhost_SUITE

@test
def virtual_hosts_that_go():
    with Cluster(3) as c:
        a, b, d = c.nodes
        for v in ("vhost1", "vhost2"):
            for _ in range(2): run(a, "add_vhost", v)
            run(a, "set_permissions", "-p", v, "guest", ".*", ".*", ".*")
        first = a.connect(virtual_host="vhost1"); others = [n.connect(virtual_host="vhost2") for n in c.nodes]
        in_vhost = lambda v: len([1 for r in rows(a, "list_connections", "vhost", script="rabbitmqctl") if r["vhost"] == v])
        until(lambda: [in_vhost("vhost1"), in_vhost("vhost2")], [1, 3], 10)
        run(b, "delete_vhost", "vhost2")
        def closed(k):
            try: k.process_data_events(0.05)
            except AMQPConnectionError: return True
        for k in others: until(lambda: closed(k), True, 10)
        first.process_data_events(0.05)
        until(lambda: [in_vhost("vhost1"), in_vhost("vhost2")], [1, 0], 10)


# ---- clustering_events_SUITE, and vhost_update_idempotency of vhost_SUITE

@test
def events_of_nodes_and_virtual_hosts():
    with Cluster(2, apart=True, plugins=["rabbitmq_event_exchange"]) as c:
        from clustering import joins
        a, b = c.nodes
        ch = a.connect().channel()
        ch.queue_declare("events", exclusive=True)
        for key in ("node.#", "vhost.tags.set"): ch.queue_bind("events", "amq.rabbitmq.event", key)
        seen = []
        def events():
            while True:
                m, p, _ = ch.basic_get("events", auto_ack=True)
                if m is None: return seen
                seen.append((m.routing_key, p.headers))
        joins(b, a)
        until(lambda: [k for k, _ in events()].count("node.added"), 1, 10)
        assert [h["node"] for k, h in seen if k == "node.added"] == [b.name], seen
        stop(b); run(a, "forget_cluster_node", b.name)
        until(lambda: [k for k, _ in events()].count("node.deleted"), 1, 10)
        assert [h["node"] for k, h in seen if k == "node.deleted"] == [b.name], seen
        run(a, "add_vhost", "v")
        run(a, "update_vhost_metadata", "v", "--tags", "private,replicate")
        run(a, "update_vhost_metadata", "v", "--tags", "replicate,private")
        until(lambda: [k for k, _ in events()].count("vhost.tags.set"), 1, 10)
        time.sleep(1); events()
        got = [h for k, h in seen if k == "vhost.tags.set"]
        assert len(got) == 1 and got[0]["name"] == "v" and sorted(got[0]["tags"]) == ["private", "replicate"], got


# ---- rabbitmq_4_0_deprecations_SUITE

@test
def what_is_gone():
    with Cluster(1) as c:
        a = c.nodes[0]
        code, out, err = a.tool("set_policy", "ha", ".*", '{"ha-mode":"all"}', "--apply-to", "queues")
        assert code == 69 and '[{<<"ha-mode">>,<<"all">>}] are not recognised policy settings' in err, (code, out, err)
        code, out, err = a.tool("set_policy", "l", ".*", '{"queue-master-locator":"client-local"}', "--apply-to", "queues")
        assert code == 69 and "use of deprecated queue-master-locator argument is not permitted" in err, (code, out, err)
        for args in (dict(durable=False), dict(durable=True, arguments={"x-queue-master-locator": "client-local"})):
            try: a.connect().channel().queue_declare("q", **args)
            except ConnectionClosedByBroker as e: assert e.reply_code == 541 and "is deprecated." in e.reply_text, e
            else: raise AssertionError(args)
        ch = a.connect().channel(); ch.basic_qos(prefetch_count=10, global_qos=True)
        with open(a.log.name) as f: text = f.read()
        for what in ("global_qos", "transient_nonexcl_queues", "queue_master_locator"):
            assert "Deprecated features: `%s`: Feature `%s` is deprecated" % (what, what) in text, (what, text)
        assert "By default, this feature is not permitted anymore" in text and "classic_queue_mirroring" not in text


# ---- clustering_recovery_SUITE

def names_of(n):
    code, out, err = n.tool("list_queues", "name", "--no-table-headers", "-q"); assert code == 0, (out, err)
    return out.split()


def temporary(n, **how):
    """A queue that goes with its consumer or its connection, which is the first of what comes back."""
    k = n.connect(heartbeat=0); ch = k.channel()
    q = ch.queue_declare("", **how).method.queue
    return k, q, Reader(ch, q)


KINDS = (dict(exclusive=True), dict(exclusive=True, durable=True), dict(auto_delete=True, durable=True))


@test
def temporary_queues_through_a_partition():
    with Cluster(3, proxied=True) as c:
        a, b, d = c.nodes
        all_of = [temporary(b, **how) for how in KINDS]
        names = sorted(q for _, q, _ in all_of)
        until(lambda: [sorted(names_of(n)) for n in c.nodes], [names] * 3)
        c.cut(1, hang_up=True)
        until(lambda: [running(a), running(b)], [[a.name, d.name], [b.name]], 30)
        ch = b.connect(heartbeat=0).channel()
        def through():
            for _, q, r in all_of:
                for i in range(10): ch.basic_publish("", q, b"%d" % i)
                for i in range(10): r.next(str(i))
        assert [sorted(names_of(n)) for n in c.nodes] == [names] * 3
        through()
        c.heal()
        until(lambda: running(b), [a.name, b.name, d.name], 30)
        through()
        for k, _, _ in all_of: k.close()
        until(lambda: [names_of(n) for n in c.nodes], [[]] * 3, 30)


@test
def temporary_queues_that_go_in_a_partition():
    """Their connections end while nobody can write down that they are gone: that is done once there is a majority."""
    with Cluster(3, conf="metadata_store.khepri.default_timeout = 3000\n", proxied=True) as c:
        a, b, d = c.nodes
        early, late = ([temporary(b, **how) for how in KINDS] for _ in range(2))
        until(lambda: [len(names_of(n)) for n in c.nodes], [6] * 3)
        c.cut(1, hang_up=True)
        until(lambda: running(b), [b.name], 30)
        def end(all_of):
            # (without a word: the answer would wait for the queues)
            for k, _, _ in all_of: k._impl._transport._sock.shutdown(socket.SHUT_RDWR)
        end(early); time.sleep(8)
        assert [len(names_of(n)) for n in (a, d)] == [6] * 2
        end(late); time.sleep(1)
        c.heal()
        until(lambda: [names_of(n) for n in c.nodes], [[]] * 3, 60)


@test
def temporary_queues_of_a_lost_node():
    with Cluster(3) as c:
        a, b, d = c.nodes
        all_of = [temporary(b, **how) for how in KINDS]
        until(lambda: [len(names_of(n)) for n in (a, d)], [3] * 2)
        b.kill()
        until(lambda: running(a), [a.name, d.name], 20)
        assert [len(names_of(n)) for n in (a, d)] == [3] * 2
        run(d, "forget_cluster_node", b.name)
        until(lambda: [names_of(n) for n in (a, d)], [[]] * 2, 20)
        assert disk_nodes(a) == [a.name, d.name]


@test
def one_after_the_other():
    with Cluster(5) as c:
        for i, n in enumerate(c.nodes):
            ch = confirmed(n); classic(ch, "q%d" % i, queue_leader_locator="client-local")
            for j in range(10): ch.basic_publish("", "q%d" % i, b"%d" % j, pika.BasicProperties(delivery_mode=2))
        everybody = sorted(n.name for n in c.nodes)
        for end in (stop, Node.kill):
            for n in c.nodes: end(n); n.launch(); n.wait()
            until(lambda: [running(n) for n in c.nodes], [everybody] * 5, 30)
        for i, n in enumerate(c.nodes): assert bodies(n.connect().channel(), "q%d" % i) == [str(j) for j in range(10)]
        first = c.nodes[0]
        stop(first)
        run(c.nodes[1], "forget_cluster_node", first.name)
        until(lambda: [disk_nodes(n) for n in c.nodes[1:]], [sorted(n.name for n in c.nodes[1:])] * 4, 20)


# ---- dynamic_qq_SUITE

@test
def quorum_queues_that_change_hands():
    q = dict(durable=True, arguments={"x-queue-type": "quorum"})
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a); ch.queue_declare("q", **q)
        for i in range(10): ch.basic_publish("", "q", b"%d" % i)
        count = lambda n: n.connect().channel().queue_declare("q", passive=True).method.message_count
        for end in (Node.kill, stop):
            stop(b); b.launch(); b.wait()
            until(lambda: running(b), [a.name, b.name, d.name], 20)
            end(d); end(a)
            b.connect().channel().queue_declare("q", **q)
            a.launch(); a.wait()
            until(lambda: count(a), 10, 60)
            d.launch(); d.wait()
        # two members, one of them stopped: the queue can still be deleted
        assert b.tool("delete_member", "q", a.name, script="rabbitmq-queues")[0] == 0
        until(lambda: len(members(b, "q")), 2, 20)
        stop(d)
        ch = b.connect().channel()
        ch.queue_declare("q", passive=True); ch.queue_delete("q")
        assert names_of(b) == []
        d.launch(); d.wait(); run(d, "await_startup")
        until(lambda: names_of(d), [], 20)
        ch.queue_declare("q", **q)
        run(a, "delete_vhost", "/")
        run(a, "add_vhost", "/")
        assert [names_of(n) for n in c.nodes] == [[]] * 3


if __name__ == "__main__":
    quorum_cluster.main(TESTS)
