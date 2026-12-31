#!/usr/bin/env python3
"""Quorum queues on several nodes: the cases of upstream's quorum_queue_SUITE that cluster.py, members.py and amqp10_cluster.py
have not. python tests/harness/quorum_cluster.py [test,…|all] [log dir]."""
import base64, json, os, sys, threading, time, traceback, urllib.request
import pika
from pika.exceptions import ConnectionClosedByBroker, NackError
import cluster
from cluster import Cluster, Q, bodies, count, until
from clustering import clustered, halted
from core_queues import LETTERS
from members import confirmed, has, leader, members, put, queues, rows, run

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def args(**more): return dict(Q, **{"x-" + k.replace("_", "-"): v for k, v in more.items()})


def declare(ch, name, **more):
    m = ch.queue_declare(name, durable=True, arguments=args(**more)).method
    assert (m.message_count, m.consumer_count) == (0, 0), m


class Reader:
    def __init__(self, ch, q, tag=None, **more):
        self.ch, self.came = ch, []
        self.tag = ch.basic_consume(q, lambda c, m, p, b: self.came.append((m, b.decode())), consumer_tag=tag,
                                    arguments={k.replace("_", "-"): v for k, v in more.items()})

    def next(self, body, redelivered=None, seconds=15):
        def look():
            self.ch.connection.process_data_events(0.02)
            return bool(self.came)
        until(look, True, seconds)
        m, b = self.came.pop(0)
        assert b == body and redelivered in (None, m.redelivered), (b, body, m)
        return m.delivery_tag

    def quiet(self, seconds=0.5):
        self.ch.connection.process_data_events(seconds)
        assert not self.came, self.came


def active(node, q):
    """The tag of the consumer that gets the messages."""
    r = [x["consumer_tag"] for x in rows(node, "list_consumers", "queue_name", "consumer_tag", "activity_status", script="rabbitmqctl")
         if x["queue_name"] == q and x["activity_status"] == "single_active"]
    return r[0] if r else None


@test
def nothing_from_a_minority():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "q"); put(ch, "q", "one")
        b.kill(); d.kill()
        time.sleep(1)
        errors = {}
        def ask(what, f):
            k = a.connect(heartbeat=0)
            start = time.time()
            try: f(k.channel())
            except ConnectionClosedByBroker as e: errors[what] = (e.reply_code, e.reply_text, time.time() - start)
            except NackError: errors[what] = ("nack", "", time.time() - start)
            else: errors[what] = ("done", "", time.time() - start)
        def publish(k):
            k.confirm_delivery(); put(k, "q", "no")
        ts = [threading.Thread(target=ask, args=x) for x in (
            ("get", lambda k: k.basic_get("q")), ("consume", lambda k: (k.basic_consume("q", print), k.connection.process_data_events(80))), ("publish", publish))]
        for t in ts: t.start()
        for t in ts: t.join(100)
        assert errors["get"][0] == errors["consume"][0] == 541, errors
        assert "timed out consuming from quorum queue 'q' in vhost '/'" in errors["consume"][1], errors
        assert errors["publish"][0] == "nack" and 60 < errors["publish"][2] < 75, errors
        b.launch(); b.wait()
        ch = confirmed(a); put(ch, "q", "two")
        assert bodies(ch, "q") == ["one", "two"]


@test
def one_active_consumer_by_priority():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ka, kb, kd = [n.connect().channel() for n in c.nodes]
        for q in ("q1", "q2", "q3"): declare(ka, q, single_active_consumer=True)
        for q in ("q1", "q2", "q3"):
            until(lambda: count(kb, q), 0); until(lambda: count(kd, q), 0)
        order = {"q1": (3, 1, 2), "q2": (2, 3, 1), "q3": (1, 2, 3)}
        for q, ps in order.items():
            for name, ch, p in zip("abd", (ka, kb, kd), ps): Reader(ch, q, name + "-" + q, x_priority=p)
        until(lambda: [active(a, q) for q in order], ["a-q1", "b-q2", "d-q3"], 15)
        kd.connection.close()
        until(lambda: [active(a, q) for q in order], ["a-q1", "b-q2", "b-q3"], 15)
        kb.connection.close()
        until(lambda: [active(a, q) for q in order], ["a-q1", "a-q2", "a-q3"], 15)
        # one with a higher priority waits until the active one has settled everything, in whatever way
        for how in ("ack", "nack", "nack without limit"):
            q = how.replace(" ", "-")
            more = {"delivery_limit": -1} if "limit" in how else {}
            ka = a.connect().channel(); kb = confirmed(b)
            declare(ka, q, single_active_consumer=True, **more)
            until(lambda: count(kb, q), 0)
            one = Reader(ka, q, "one", x_priority=1); until(lambda: active(a, q), "one")
            put(kb, q, "m"); t = one.next("m")
            two = Reader(kb, q, "two", x_priority=3); time.sleep(0.3)
            assert active(a, q) == "one", how
            if how == "ack": ka.basic_ack(t)
            else: ka.basic_nack(t, requeue=True)
            ka.connection.process_data_events(0)
            until(lambda: active(a, q), "two")
            if how != "ack": kb.basic_ack(two.next("m", True)); kb.connection.process_data_events(0)
            until(lambda: count(ka, q), 0)


@test
def given_back_to_another_leader():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "q", queue_leader_locator="client-local"); put(ch, "q", "m")
        k = d.connect().channel()
        def get():
            got = []
            until(lambda: bool(got.append(k.basic_get("q")) or got[-1][0]), True)
            return got[-1][0].delivery_tag
        for to in (b, a, d):
            t = get()
            queues(a, "transfer_leadership", "q", to.name)
            until(lambda: leader(a, "q"), [to.name], 15)
            k.basic_reject(t, requeue=True)
        k.basic_ack(get()); k.connection.process_data_events(0)
        until(lambda: count(ch, "q"), 0)


@test
def shrinking_growing_and_long_names():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        long = "q" * 255
        for q in ("q", long): declare(ch, q); put(ch, q, "1", "2", "3")
        for left, node in ((2, d), (1, b)):
            got = rows(a, "shrink", node.name)
            assert sorted((x["name"], x["size"]) for x in got) == [("q", left), (long, left)], got
        code, out, err = a.tool("shrink", a.name, "--formatter", "json", script="rabbitmq-queues")
        assert "last node" in out + err, (code, out, err)
        for n in (b, d):
            queues(a, "grow", n.name, "all")
            for q in ("q", long): until(lambda: sorted(m for _, m in members(a, q).values()), ["voter"] * len(members(a, q)), 15)
        for q in ("q", long): assert len(members(a, q)) == 3
        a.kill()
        k = b.connect().channel()
        for q in ("q", long):
            until(lambda: len(leader(b, q)), 1, 20)
            assert bodies(k, q) == ["1", "2", "3"]


@test
def nodes_that_are_away():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "gone"); put(ch, "gone", *["x" * 50000] * 2500)
        halted(d)
        # what is declared, deleted and published meanwhile
        declare(ch, "new")
        ch.queue_delete("gone")
        declare(ch, "again"); put(ch, "again", "old"); ch.queue_delete("again"); declare(ch, "again")
        put(ch, "new", "1", "2", "3")
        def size(n):
            all = [os.path.join(p, f) for p, _, fs in os.walk(n.data) for f in fs]
            return sum(os.path.getsize(f) for f in all if os.path.exists(f))
        before = size(d)
        d.launch(); d.wait(); clustered(a, b, d)
        k = d.connect().channel()
        r = Reader(k, "new")
        for x in "123": k.basic_ack(r.next(x, False))
        k.connection.process_data_events(0); until(lambda: count(ch, "new"), 0)
        k.connection.close()
        Reader(d.connect().channel(), "again").quiet()
        assert sorted(q["name"] for q in rows(d, "list_queues", "name", script="rabbitmqctl")) == ["again", "new"]
        until(lambda: size(d) < before / 2, True, 30)


@test
def two_away_and_back():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "q", queue_leader_locator="client-local")
        halted(b); put(ch, "q", "1", "2", "3")
        halted(d)
        plain = a.connect().channel()
        for x in "456": plain.basic_publish("", "q", x.encode(), pika.BasicProperties(delivery_mode=2))
        for n in (b, d): n.launch()
        for n in (b, d): n.wait()
        clustered(a, b, d)
        until(lambda: count(plain, "q"), 6, 30)
        assert bodies(plain, "q") == list("123456")


@test
def leadership_goes_around():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "q")
        app = lambda n, what: run(n, what, timeout=90)
        app(b, "stop_app"); put(ch, "q", "1", "2", "3")
        app(d, "stop_app")
        starts = []
        def start(n):
            t = threading.Thread(target=lambda: app(n, "start_app")); t.start(); starts.append(t)
        start(b); time.sleep(1); app(a, "stop_app"); start(d); starts[0].join(); starts[1].join()
        app(b, "stop_app"); start(a); start(b)
        for t in starts: t.join()
        clustered(a, b, d)
        k = b.connect().channel()
        until(lambda: count(k, "q"), 3, 20)
        assert bodies(k, "q") == ["1", "2", "3"]


@test
def confirms_while_the_leader_goes():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(b); declare(ch, "q", queue_leader_locator="client-local")
        until(lambda: count(a.connect().channel(), "q"), 0)
        k = confirmed(a); stop, sent, bad = [], [0], []
        def loop():
            try:
                while not stop:
                    at = time.time(); put(k, "q", str(sent[0])); sent[0] += 1
                    assert time.time() - at < 15
            except Exception as e: bad.append(e)
        t = threading.Thread(target=loop); t.start()
        until(lambda: sent[0] > 100, True); halted(b); n = sent[0]
        until(lambda: sent[0] > n + 100, True, 20); b.launch(); b.wait(); time.sleep(0.5)
        stop.append(1); t.join(); assert not bad, bad
        got = bodies(a.connect().channel(), "q")
        assert sorted(set(got), key=int) == [str(i) for i in range(sent[0])], (len(got), sent)


@test
def deleted_while_published_to():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a); declare(ch, "q"); ch.queue_bind("q", "amq.fanout")
        n = [0]
        def loop():
            for i in range(5000): ch.basic_publish("amq.fanout", "q", b"%d" % i); n[0] += 1
        t = threading.Thread(target=loop); t.start()
        until(lambda: n[0] > 300, True); b.connect().channel().queue_delete("q")
        t.join(60); assert n[0] == 5000, n
        # and a virtual host that two delete at once
        run(a, "add_vhost", "v"); run(a, "set_permissions", "-p", "v", "guest", ".*", ".*", ".*")
        k = a.connect(virtual_host="v").channel()
        for i in range(5): declare(k, "q%d" % i)
        k.connection.close(); got = []
        ts = [threading.Thread(target=lambda n=n: got.append(n.tool("delete_vhost", "v"))) for n in (a, b)]
        for t in ts: t.start()
        for t in ts: t.join()
        assert any(g[0] == 0 for g in got) and all(g[0] == 0 or "v" in g[2] for g in got), got
        assert [v["name"] for v in rows(a, "list_vhosts", script="rabbitmqctl")] == ["/"]


@test
def a_queue_of_the_same_name():
    """What an earlier queue of that name left, no consumer and no member takes for its own."""
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a); declare(ch, "QQ"); put(ch, "QQ", *map(str, range(1000)))
        ch.queue_purge("QQ"); put(ch, "QQ", "msg1", "msg2")
        k = a.connect().channel(); k.basic_qos(prefetch_count=1)
        r = Reader(k, "QQ"); t = r.next("msg1"); r.quiet()
        d.pause()
        ch.queue_delete("QQ"); declare(ch, "QQ")
        d.go_on()
        k.basic_ack(t); r.quiet(1)
        until(lambda: sorted(x for x, _ in members(a, "QQ").values()), ["follower", "follower", "leader"], 15)
        def same():
            keys = ("Last Log Index", "Last Written", "Last Applied", "Commit Index", "Term")
            return len({tuple(x[k] for k in keys) for x in rows(a, "quorum_status", "QQ")})
        until(same, 1, 15)
        assert count(ch, "QQ") == 0
        put(ch, "QQ", "new"); assert bodies(d.connect().channel(), "QQ") == ["new"]


@test
def a_consumer_on_a_node_that_was_cut_off():
    with Cluster(3, proxied=True, conf="net_ticktime = 5\n") as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "q", queue_leader_locator="client-local"); put(ch, "q", "1")
        k = b.connect(heartbeat=0).channel(); r = Reader(k, "q"); first = r.next("1", False)
        c.cut(1); time.sleep(2)
        # whoever is on the larger side goes on
        put(ch, "q", "2")
        c.heal()
        k.basic_ack(first); k.basic_ack(r.next("2", seconds=40))
        k.connection.process_data_events(0)
        until(lambda: count(ch, "q"), 0, 40)
        k.connection.close(); time.sleep(0.5)
        assert bodies(ch, "q") == []
        # and what a publisher that was cut off sent, comes when it is back
        p = b.connect(heartbeat=0).channel(); p.confirm_delivery(); put(p, "q", "3")
        c.cut(1); time.sleep(1)
        t = threading.Thread(target=lambda: put(p, "q", "4")); t.start(); time.sleep(3)
        assert t.is_alive(); c.heal(); t.join(60); assert not t.is_alive()
        assert sorted(set(bodies(ch, "q"))) == ["3", "4"]


@test
def a_member_that_catches_up_by_a_snapshot():
    with Cluster(3, conf="quorum_queue.commands_soft_limit = 256\n") as c:
        a, b, d = c.nodes
        ch = confirmed(a); declare(ch, "q", queue_leader_locator="client-local")
        k = d.connect(heartbeat=0).channel(); k.basic_qos(prefetch_count=2)
        r = Reader(k, "q")
        d.pause()
        plain = a.connect().channel()
        for i in range(5000): plain.basic_publish("", "q", b"x" * 13000)
        until(lambda: count(plain, "q") >= 4990, True, 40)
        plain.queue_purge("q")
        has(run(a, "force_checkpoint", script="rabbitmq-queues"), "q")
        time.sleep(1)
        put(ch, "q", "after")
        d.go_on()
        def look():
            k.connection.process_data_events(0.05)
            for m, _ in r.came: k.basic_ack(m.delivery_tag)
            del r.came[:]
            return count(plain, "q")
        until(look, 0, 40)
        until(lambda: sorted(x for x, _ in members(a, "q").values()), ["follower", "follower", "leader"], 20)


@test
def status_of_members():
    with Cluster(3, management=True) as c:
        a, b, d = c.nodes
        ch = confirmed(b); declare(ch, "q", queue_leader_locator="client-local"); put(ch, "q", "1", "2")
        until(lambda: count(a.connect().channel(), "q"), 2)
        got = rows(a, "quorum_status", "q")
        assert [x["Node Name"] for x in got] == [n.name for n in c.nodes] and len({x["Term"] for x in got}) == 1, got
        assert set(got[0]) == {"Node Name", "Raft State", "Membership", "Last Log Index", "Last Written", "Last Applied", "Commit Index",
                               "Snapshot Index", "Term", "Machine Version"}, got[0]
        def facts():
            q = fetch(b, "/api/queues/%2F/q")
            return q["type"], q.get("state"), q.get("leader"), sorted(q.get("online", [])), sorted(q["members"])
        names = [n.name for n in c.nodes]
        until(facts, ("quorum", "running", b.name, names, names), 15)
        # one node is no danger, two are
        run(b, "check_if_node_is_quorum_critical", script="rabbitmq-queues")
        a.kill(); time.sleep(0.5)
        run(b, "check_if_node_is_quorum_critical", script="rabbitmq-queues", code=69)
        a.launch(); a.wait(); clustered(a, b, d)
        run(b, "check_for_quorum_queues_without_an_elected_leader", ".*", script="rabbitmq-diagnostics")
        a.kill(); d.kill(); time.sleep(1)
        until(lambda: facts()[1], "minority", 20)
        assert facts()[3:] == ([b.name], names), facts()
        # (a leader that is alone counts as one; the others know of none)
        a.launch(); a.wait(); d.launch(); d.wait(); clustered(a, b, d); until(lambda: len(leader(b, "q")), 1, 20)
        to = next(n for n in c.nodes if n.name == leader(b, "q")[0]); rest = [n for n in c.nodes if n is not to]
        to.kill(); rest[1].kill(); time.sleep(1); b = rest[0]
        code, out, err = b.tool("check_for_quorum_queues_without_an_elected_leader", ".*", script="rabbitmq-diagnostics", timeout=60)
        assert code == 69 and "q" in out + err, (code, out, err)


def fetch(node, path):
    r = urllib.request.Request("http://127.0.0.1:%d%s" % (node.management_port, path),
                               headers={"authorization": "Basic " + base64.b64encode(b"guest:guest").decode()})
    return json.loads(urllib.request.urlopen(r, timeout=20).read())


@test
def where_members_and_leaders_are():
    with Cluster(5) as c:
        a, b, d, e, f = c.nodes
        ch = confirmed(a)
        for i in (1, 2): declare(ch, "r%d" % i, quorum_initial_group_size=3)
        assert len(set(members(a, "r1")) | set(members(a, "r2"))) == 5
        for i in (1, 2): ch.queue_delete("r%d" % i)
        declare(ch, "big", quorum_initial_group_size=7); assert len(members(a, "big")) == 5
        for i in range(3): declare(ch, "l%d" % i, queue_leader_locator="balanced")
        assert len({leader(a, "l%d" % i)[0] for i in range(3)}) == 3
        run(a, "set_policy", "loc", "^p", json.dumps({"queue-leader-locator": "balanced"}))
        for i in range(5): declare(ch, "p%d" % i)
        assert len({leader(a, "p%d" % i)[0] for i in range(5)}) >= 3
        for i, n in enumerate(c.nodes):
            declare(n.connect().channel(), "c%d" % i, queue_leader_locator="client-local")
            assert leader(a, "c%d" % i) == [n.name]
        # one that is about to go gets no leaders, and one that is gone no members
        run(b, "drain", script="rabbitmq-upgrade")
        for i in range(10): declare(ch, "m%d" % i, queue_leader_locator="balanced", quorum_initial_group_size=3)
        assert b.name not in {leader(a, "m%d" % i)[0] for i in range(10)}
        run(b, "revive", script="rabbitmq-upgrade")
        e.kill(); time.sleep(1)
        for i in range(2): declare(ch, "s%d" % i, quorum_initial_group_size=3)
        there = [m for i in range(2) for m in members(a, "s%d" % i)]
        assert set(there) == {n.name for n in c.nodes} - {e.name}, there


@test
def a_channel_with_queues_elsewhere():
    with Cluster(2) as c:
        a, b = c.nodes
        for q in ("q1", "q2"): declare(b.connect().channel(), q, quorum_initial_group_size=1)
        ch = confirmed(a)
        for q in ("q1", "q2"): until(lambda: count(ch, q), 0); put(ch, q, "m")
        assert [ch.basic_get(q)[0].delivery_tag for q in ("q1", "q2")] == [1, 2]


@test
def a_policy_that_comes_while_the_queue_is_away():
    """Three policies of rising priority; the last comes while no member of the queue has a leader."""
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a); declare(ch, "q")
        def policy(n):
            run(a, "set_policy", "--priority", str(n), "--apply-to", "quorum_queues", "q_%d" % n, "q",
                json.dumps({"max-length": n * 10, "overflow": "reject-publish"}))
        def full(ch, n):
            def fills():
                k = 0
                try:
                    while k < 40: put(ch, "q", str(k)); k += 1
                except NackError: pass
                bodies(ch, "q")
                return k
            # (the queue lets one more pass)
            until(fills, n + 1, 15)
        policy(1); full(ch, 10)
        policy(2); full(ch, 20)
        for n in (b, d): n.kill()
        b.launch(); policy(3); d.launch(); b.wait(); d.wait()
        full(confirmed(d), 30)


@test
def how_long_a_consumer_may_be_away():
    """Its messages go to others after the time that the queue, a policy or the configuration says."""
    with Cluster(3, conf="consumer_disconnected_timeout = 9000\n") as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        run(a, "set_policy", "--apply-to", "quorum_queues", "away", "^policy$", '{"consumer-disconnected-timeout":6000}')
        declare(ch, "arg", consumer_disconnected_timeout=3000); declare(ch, "policy"); declare(ch, "global")
        k = d.connect(heartbeat=0).channel()
        rs = {}
        for q in ("arg", "policy", "global"):
            until(lambda: count(k, q), 0); put(ch, q, "m")
            rs[q] = Reader(k, q); rs[q].next("m")
        d.pause()
        start, came = time.time(), {}
        while len(came) < 3 and time.time() - start < 60:
            for q in set(rs) - set(came):
                if count(ch, q): came[q] = time.time() - start
            time.sleep(0.1)
        d.go_on()
        assert sorted(came, key=came.get) == ["arg", "policy", "global"], came
        assert 2 < came["policy"] - came["arg"] < 5 and 2 < came["global"] - came["policy"] < 5, came


# ---- rabbit_fifo_dlx_integration_SUITE

def patient():
    """Three nodes that try a dead letter again after two seconds, not after three minutes."""
    c = Cluster(3, start=False)
    for n in c.nodes:
        with open(os.path.join(n.home, "advanced.config"), "w") as f: f.write(LETTERS)
    c.start()
    return c


def die(ch, q, *bodies):
    for b in bodies: ch.basic_publish("", q, b.encode(), pika.BasicProperties(expiration="1", delivery_mode=2))


ONCE = dict(dead_letter_exchange="", dead_letter_strategy="at-least-once", overflow="reject-publish")


@test
def letters_while_their_queue_is_away():
    with patient() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "from", dead_letter_routing_key="to", **ONCE)
        declare(confirmed(b), "to", quorum_initial_group_size=1)
        time.sleep(0.5)
        b.kill()
        die(ch, "from", *map(str, range(20)))
        time.sleep(3)
        assert count(ch, "from") == 0, "they are not to be had"
        assert [r["messages"] for r in rows(a, "list_queues", "name", "messages", script="rabbitmqctl") if r["name"] == "from"] == [20]
        b.launch(); b.wait()
        die(ch, "from", *map(str, range(20, 50)))
        until(lambda: count(ch, "to"), 50, 30)
        assert sorted(map(int, bodies(ch, "to"))) == list(range(50))
        until(lambda: total(a, "from"), 0, 20)


def total(node, q): return [r["messages"] for r in rows(node, "list_queues", "name", "messages", script="rabbitmqctl") if r["name"] == q][0]


@test
def letters_to_queues_of_all_kinds():
    with patient() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        ch.exchange_declare("dlx")
        declare(ch, "from", quorum_initial_group_size=1, **dict(ONCE, dead_letter_exchange="dlx", dead_letter_routing_key="k"))
        ch.queue_declare("classic", durable=True)
        declare(ch, "quorum", quorum_initial_group_size=3)
        ch.queue_declare("stream", durable=True, arguments={"x-queue-type": "stream", "x-initial-cluster-size": 3})
        for q in ("classic", "quorum", "stream"): ch.queue_bind(q, "dlx", "k")
        die(ch, "from", "m1")
        until(lambda: count(ch, "classic") + count(ch, "quorum"), 2)
        assert bodies(ch, "classic") == ["m1"] == bodies(ch, "quorum")
        k = a.connect().channel(); k.basic_qos(prefetch_count=2)
        r = Reader(k, "stream", "ctag", x_stream_offset=0)
        k.basic_ack(r.next("m1"))
        until(lambda: total(a, "from"), 0)
        # two of the three queues have no majority: it stays until they have taken it, too
        b.kill(); d.kill()
        die(ch, "from", "m2")
        until(lambda: count(ch, "classic"), 1)
        time.sleep(3)
        assert total(a, "from") == 1
        assert bodies(ch, "classic")[0] == "m2"
        b.launch(); d.launch(); b.wait(); d.wait()
        until(lambda: total(a, "from"), 0, 40)
        assert set(bodies(ch, "quorum")) == {"m2"}


@test
def letters_follow_the_leader():
    with patient() as c:
        a, b, d = c.nodes
        ch = confirmed(a)
        declare(ch, "from", dead_letter_routing_key="to", **ONCE)
        until(lambda: len(members(a, "from")), 3)
        die(ch, "from", "1", "2", "3")
        until(lambda: total(a, "from"), 3)
        gone = [n for n in c.nodes if [n.name] == leader(a, "from")][0]
        gone.kill()
        left = [n for n in c.nodes if n is not gone]
        until(lambda: leader(left[0], "from") in [[n.name] for n in left], True, 30)
        ch = confirmed(left[0])
        declare(ch, "to")
        until(lambda: count(ch, "to"), 3, 30)
        assert sorted(bodies(ch, "to")) == ["1", "2", "3"]
        until(lambda: total(left[0], "from"), 0, 20)


def main(tests):
    want = sys.argv[1] if len(sys.argv) > 1 else "all"
    if len(sys.argv) > 2:
        cluster.LOGS = sys.argv[2]
        os.makedirs(cluster.LOGS, exist_ok=True)
    chosen = [f for f in tests if want == "all" or f.__name__ in want.split(",")]
    failed = 0
    for f in chosen:
        start = time.time()
        try:
            f()
            print("ok   %s (%.1f s)" % (f.__name__, time.time() - start), flush=True)
        except Exception:
            failed += 1
            print("FAIL %s (%.1f s)\n%s" % (f.__name__, time.time() - start, traceback.format_exc()), flush=True)
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


if __name__ == "__main__": main(TESTS)
