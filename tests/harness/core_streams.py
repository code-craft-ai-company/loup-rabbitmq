#!/usr/bin/env python3
"""Streams as AMQP 0-9-1 clients see them: the cases of upstream's rabbit_stream_queue_SUITE that streams.py and
stream_cluster.py have not. Run tools/build.sh first. python tests/harness/core_streams.py all|<test>,… [log dir]."""
import json, os, random, sys, threading, time, traceback
import pika
import cluster
from cluster import Cluster, count, refused, until
from clustering import clustered, halted, joins
from quorum_cluster import fetch
from members import has, rows, run

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def declare(ch, name, durable=True, **args):
    a = {"x-queue-type": "stream"}
    a.update({"x-" + k.replace("_", "-"): v for k, v in args.items()})
    m = ch.queue_declare(name, durable=durable, arguments=a).method
    return m.message_count, m.consumer_count


def channel(node, prefetch=0):
    ch = node.connect().channel()
    if prefetch: ch.basic_qos(prefetch_count=prefetch)
    return ch


def confirmed(node):
    ch = channel(node); ch.confirm_delivery()
    return ch


def put(ch, q, *bodies):
    for b in bodies: ch.basic_publish("", q, b.encode() if isinstance(b, str) else b)


class Reader:
    def __init__(self, ch, q, offset="first", tag=None):
        self.ch, self.came, self.ended = ch, [], []
        ch.add_on_cancel_callback(lambda m: self.ended.append(m.method.consumer_tag))
        self.tag = ch.basic_consume(q, lambda c, m, p, b: self.came.append((p.headers["x-stream-offset"], m.delivery_tag, b)), consumer_tag=tag,
                                    arguments={} if offset is None else {"x-stream-offset": offset})

    def go(self, seconds=0.05): self.ch.connection.process_data_events(seconds)

    def offsets(self, first, last, seconds=15):
        """Those come, in order and without gaps; what was before `first` in the same chunk does not count."""
        got, end = [], time.time() + seconds
        while (not got or got[-1] < last) and time.time() < end:
            self.go()
            for o, t, _ in self.came: got.append(o); self.ch.basic_ack(t)
            del self.came[:]
        assert got == list(range(first, last + 1)), (got[:3], got[-3:], first, last)

    def tags(self, n, more=0.2):
        until(lambda: (self.go(), len(self.came) >= n)[1], True)
        self.go(more)
        t = [t for _, t, _ in self.came]; del self.came[:]
        assert len(t) == n, (len(t), n)
        return t


def facts(node, q):
    r = [r for r in rows(node, "list_queues", "name", "leader", "members", "online", "state", "policy", "effective_policy_definition",
                         "messages", script="rabbitmqctl") if r["name"] == q]
    return r[0] if r else {}


def leader(node, q): return facts(node, q).get("leader")


def names(*nodes): return sorted(n.name for n in nodes)


def whole(node, q, nodes):
    until(lambda: sorted(facts(node, q).get("online", [])), names(*nodes), 40)


@test
def what_can_be_declared():
    with Cluster(1) as c:
        a, = c.nodes
        ch = channel(a)
        assert declare(ch, "all", max_length_bytes=2000000, max_age="10D", stream_max_segment_size_bytes=5000000,
                       stream_filter_size_bytes=32) == (0, 0)
        # one age is as good as another that is as long
        for q, one, same in ("d", "1D", "24h"), ("y", "1Y", "365D"):
            declare(ch, q, max_age=one); declare(ch, q, max_age=same)
        bad = lambda text, f: refused(406, text, lambda: f(channel(a)))
        bad("inequivalent arg 'x-max-age'", lambda ch: declare(ch, "d", max_age="2D"))
        for age in "1A", "D": bad("max", lambda ch: declare(ch, "no", max_age=age))
        refused(541, "transient_nonexcl_queues", lambda: declare(channel(a), "no", durable=False))
        bad("", lambda ch: declare(ch, ""))
        bad("invalid arg 'x-overflow' for queue 'no' in vhost '/' of queue type rabbit_stream_queue",
            lambda ch: declare(ch, "no", overflow="reject-publish"))
        for n in 256, "128": bad("x-stream-filter-size-bytes", lambda ch: declare(ch, "no", stream_filter_size_bytes=n))
        bad("invalid arg 'x-priority' for queue 'd' in vhost '/' of queue type rabbit_stream_queue",
            lambda ch: (ch.basic_qos(prefetch_count=1), ch.basic_consume("d", print, arguments={"x-priority": 10})))
        for size in 0, 8, 4095, 3000001000: bad("", lambda ch: declare(ch, "no", stream_max_segment_size_bytes=size))
        for q, size in ("s1", 10000000), ("s2", 4096): declare(ch, q, stream_max_segment_size_bytes=size)
        policy = lambda size, **kw: run(a, "set_policy", "p", "^seg", json.dumps({"stream-max-segment-size-bytes": size}), **kw)
        for size in 0, 8, 4095, 3000001000: policy(size, code=69)
        for size in 2999999000, 4096, 5000: policy(size)
        declare(ch, "seg")
        until(lambda: facts(a, "seg")["effective_policy_definition"], {"stream-max-segment-size-bytes": 5000})
        # a policy that no stream can have is none
        run(a, "set_policy", "ttl", "^d", json.dumps({"message-ttl": 5}))
        f = facts(a, "d"); assert (f["policy"], f["effective_policy_definition"]) == ("", {}), f


@test
def arguments_at_their_limits():
    with Cluster(1) as c:
        a, = c.nodes
        def good(**args): ch = channel(a); declare(ch, "s", **args); ch.queue_delete("s"); ch.connection.close()
        bad = lambda text, **args: refused(406, text, lambda: declare(channel(a), "s", **args))
        for n in 16, 255: good(stream_filter_size_bytes=n)
        for n in 15, 0: bad("PRECONDITION_FAILED - Invalid value for x-stream-filter-size-bytes", stream_filter_size_bytes=n)
        for n in 0, 1000, 1 << 48: good(stream_initial_offset=n)
        bad("PRECONDITION_FAILED - Exceeded max value for x-stream-initial-offset", stream_initial_offset=1 << 62)
        bad("value_negative", stream_initial_offset=-1)
        for key in "stream_filter_size_bytes", "stream_initial_offset":
            bad("expected integer, got double", **{key: 32.0})
            refused(406, "of queue type rabbit_classic_queue", lambda: channel(a).queue_declare("s", durable=True, arguments={
                "x-queue-type": "classic", "x-" + key.replace("_", "-"): 32}))
        for age in "10Y", "10M", "10D", "10h", "10m", "10s", "0" * 130000 + "1D", "9" * 254 + "D", "9" * 17 + "Y": good(max_age=age)
        for age in "", "D", "M", "Year", "-1D", "0Y", "0s", "1y", "1D2", "9" * 255 + "D": bad("invalid_max_age", max_age=age)
        ch = channel(a); declare(ch, "s", max_age="0" * 130000 + "1D", stream_initial_offset=1000)
        declare(ch, "s", max_age="24h", stream_initial_offset=1000)
        bad("inequivalent arg 'x-stream-initial-offset' for queue 's' in vhost '/': received '2000' but current is '1000'",
            max_age="1D", stream_initial_offset=2000)
        for age, code in ("9" * 254 + "D", 0), ("9" * 255 + "D", 69), ("0D", 69), ("1Y", 0):
            run(a, "set_policy", "p", "^s", json.dumps({"max-age": age}), code=code)
        # what may stay for ever does
        ch = confirmed(a); declare(ch, "old", max_age="9" * 254 + "Y"); put(ch, "old", *["m"] * 100); Reader(channel(a, 100), "old", "first").offsets(0, 99)


@test
def as_much_as_was_asked_for():
    with Cluster(1) as c:
        a, = c.nodes
        ch = confirmed(a); declare(ch, "s"); put(ch, "s", *["m"] * 100)
        r = Reader(channel(a, 2), "s")
        one, two = r.tags(2)
        r.ch.basic_ack(one); three, = r.tags(1)
        while three < 50:
            r.ch.basic_ack(three, multiple=True); three = r.tags(2, 0.02)[-1]
        r.ch.connection.close()
        for multiple in False, True:
            r = Reader(channel(a, 2), "s"); one, two = r.tags(2)
            r.ch.basic_ack(two, multiple=multiple); r.tags(2 if multiple else 1)
            r.ch.connection.close()
        # whatever is said of a message, it stays
        for f in "basic_ack", "basic_nack", "basic_reject":
            r = Reader(channel(a, 10), "s"); getattr(r.ch, f)(r.tags(10)[0]); r.go(); r.ch.connection.close()
        until(lambda: count(ch, "s"), 100)


@test
def where_reading_starts():
    import datetime
    with Cluster(1) as c:
        a, = c.nodes
        ch = confirmed(a); utc = lambda s: datetime.datetime.fromtimestamp(time.time() + s, datetime.timezone.utc)
        declare(ch, "s"); put(ch, "s", *["1"] * 1000)
        for o in random.sample(range(1000), 5): Reader(channel(a, 10), "s", o).offsets(o, 999)
        Reader(channel(a, 100), "s", utc(-60)).offsets(0, 999)
        Reader(channel(a, 100), "s", "100s").offsets(0, 999)
        rs = [Reader(channel(a, 100), "s", o) for o in ("next", None, utc(60))]
        for r in rs: r.go(0.3); assert not r.came
        put(ch, "s", *["2"] * 100)
        for r in rs: r.offsets(1000, 1099)
        # the last chunk, whatever is in it
        r = Reader(channel(a, 100), "s", "last"); until(lambda: (r.go(), bool(r.came))[1], True); first = r.came[0][0]
        assert first > 1000; r.offsets(first, 1099)


@test
def consumers_are_listed_and_leave():
    with Cluster(1, plugins=["rabbitmq_event_exchange"], management=True) as c:
        a, = c.nodes
        ch = channel(a); declare(ch, "s"); seen = []
        k = channel(a); q = k.queue_declare("", exclusive=True).method.queue
        k.queue_bind(q, "amq.rabbitmq.event", "consumer.*")
        def events():
            while True:
                m, p, b = k.basic_get(q, auto_ack=True)
                if m is None: return seen
                if p.headers.get("consumer_tag") == "ctag": seen.append(m.routing_key)
        r = Reader(channel(a, 10), "s", tag="ctag"); until(events, ["consumer.created"])
        listed = lambda: [x["consumer_tag"] for x in fetch(a, "/api/consumers") if x["queue"]["name"] == "s"]
        until(listed, ["ctag"], 15)
        r.ch.basic_cancel("ctag"); until(events, ["consumer.created", "consumer.deleted"]); until(listed, [], 15)
        r = Reader(channel(a, 10), "s", tag="other"); until(listed, ["other"], 15)
        r.ch.connection.close(); until(listed, [], 15)
        r = Reader(channel(a, 10), "s", tag="last"); ch.queue_delete("s")
        until(lambda: (r.go(), r.ended)[1], ["last"])


@test
def old_messages_go():
    with Cluster(1) as c:
        a, = c.nodes
        ch = confirmed(a)
        declare(ch, "age", max_age="3s", stream_max_segment_size_bytes=4096); put(ch, "age", *["1" * 500] * 100)
        time.sleep(4); put(ch, "age", *["1" * 500] * 100)
        until(lambda: 100 <= count(ch, "age") <= 150, True, 20)
        declare(ch, "size", max_length_bytes=10000, stream_max_segment_size_bytes=5000); put(ch, "size", *["1" * 100] * 500)
        until(lambda: 0 < count(ch, "size") < 200, True, 20)
        r = Reader(channel(a, 100), "size"); until(lambda: (r.go(), bool(r.came))[1], True); assert r.came[0][0] > 300, r.came[0]
        # a policy does it, too, without anyone being cut off
        declare(ch, "policy", stream_max_segment_size_bytes=4096); r = Reader(channel(a, 100), "policy", "next")
        put(ch, "policy", *["msg"] * 10000); assert count(ch, "policy") > 9000
        run(a, "set_policy", "p", "^policy", json.dumps({"max-length-bytes": 10000}))
        until(lambda: count(ch, "policy") <= 5000, True, 20)
        # what goes before it was read is left out, and what is left comes in order
        got = []
        def look():
            r.go()
            for o, t, b in r.came: got.append((o, b)); r.ch.basic_ack(t)
            del r.came[:]
            return bool(got) and got[-1][1] == b"end"
        put(ch, "policy", "end"); until(look, True, 30)
        assert [o for o, _ in got] == sorted({o for o, _ in got}) and not r.ended, len(got)


@test
def dead_letters_and_writers():
    with Cluster(1) as c:
        a, = c.nodes
        ch = confirmed(a); declare(ch, "s"); status = lambda: rows(a, "stream_status", "s", "--tracking", script="rabbitmq-streams")
        assert status() == [], status()
        ch.queue_declare("source", durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "s"})
        put(ch, "source", "msg"); m, _, _ = ch.basic_get("source"); ch.basic_nack(m.delivery_tag, requeue=False)
        until(lambda: count(ch, "s"), 1)
        put(ch, "s", "own"); got = status()
        assert got and all(set(x) == {"type", "reference", "value"} for x in got) and "sequence" in {x["type"] for x in got}, got
        run(a, "restart_stream", "s", script="rabbitmq-streams"); put(ch, "s", "msg2")
        for how in "stop_app", "node":
            if how == "node": halted(a); a.launch(); a.wait()
            else: run(a, "stop_app"); run(a, "start_app", timeout=60)
            until(lambda: count(channel(a), "s"), 3 if how == "stop_app" else 4); put(confirmed(a), "s", "after")
        Reader(channel(a, 10), "s").offsets(0, 4)


@test
def members_that_are_down():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a); declare(ch, "s"); whole(a, "s", c.nodes); put(ch, "s", "m")
        halted(b); declare(ch, "three", initial_cluster_size=3); declare(ch, "two", initial_cluster_size=2, queue_leader_locator="balanced")
        assert sorted(facts(a, "three")["members"]) == names(a, b, d) and sorted(facts(a, "two")["members"]) == names(a, d)
        put(ch, "three", "x"); put(ch, "two", "y")
        folders = lambda: sorted(f for p, ds, _ in os.walk(b.data) for f in ds if "stream" in p)
        before = folders()
        run(a, "delete_replica", "s", b.name, script="rabbitmq-streams", timeout=60)
        until(lambda: sorted(facts(a, "s")["members"]), names(a, d))
        b.launch(); b.wait(); clustered(a, b, d)
        whole(a, "three", (a, b, d)); whole(a, "two", (a, d)); whole(a, "s", (a, d))
        if before: until(lambda: set(before) <= set(folders()), False, 30)
        Reader(channel(b, 10), "three").offsets(0, 0)
        refused(406, "does not have a running replica on the local node", lambda: Reader(channel(b, 10), "s"))
        # one that has a consumer
        r = Reader(channel(d, 10), "s", "next", "gone")
        run(a, "delete_replica", "s", d.name, script="rabbitmq-streams", timeout=60)
        until(lambda: (r.go(), r.ended)[1], ["gone"]); assert not r.came


@test
def without_the_others():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = confirmed(a); declare(ch, "s", queue_leader_locator="client-local"); whole(a, "s", c.nodes)
        f = facts(a, "s"); assert (f["state"], f["leader"], sorted(f["members"])) == ("running", a.name, names(a, b, d)), f
        for n in b, d: run(n, "stop_app")
        f = facts(a, "s"); assert (f["state"], f["leader"], f["online"], sorted(f["members"])) == ("minority", a.name, [a.name], names(a, b, d)), f
        t = threading.Thread(target=lambda: put(ch, "s", "m")); t.start(); time.sleep(1); assert t.is_alive()
        for n in b, d: run(n, "start_app", timeout=60)
        whole(a, "s", c.nodes); t.join(60); assert not t.is_alive()
        put(confirmed(a), "s", "n"); Reader(channel(b, 10), "s").offsets(0, 1)


@test
def nodes_restart_in_any_order():
    with Cluster(3) as c:
        a = c.nodes[0]
        declare(channel(a), "s"); put(confirmed(a), "s", *["m"] * 100); whole(a, "s", c.nodes)
        for n in random.sample(c.nodes, 3):
            run(n, "stop_app"); run(n, "start_app", timeout=60); whole(a, "s", c.nodes); Reader(channel(n, 10), "s").offsets(0, 99)
        for n in random.sample(c.nodes, 3):
            halted(n); n.launch(); n.wait(); whole(a, "s", c.nodes); Reader(channel(n, 10), "s").offsets(0, 99)
        for down, up in (halted, lambda n: (n.launch(), n.wait())), (lambda n: run(n, "stop_app"), lambda n: run(n, "start_app", timeout=90)):
            order = random.sample(c.nodes, 3); print("   ", [n.name for n in order])
            for n in order: down(n)
            ts = [threading.Thread(target=up, args=(n,)) for n in reversed(order)]
            for t in ts: t.start()
            for t in ts: t.join()
            whole(a, "s", c.nodes); until(lambda: count(channel(a), "s"), 100, 30)
        put(confirmed(a), "s", "msg"); Reader(channel(a, 10), "s").offsets(0, 100)


@test
def nothing_twice_when_the_leader_goes():
    with Cluster(3) as c:
        other, down, at = random.sample(c.nodes, 3)
        declare(channel(down), "s", queue_leader_locator="client-local"); whole(at, "s", c.nodes)
        ch = confirmed(at); sent, stop, bad = [0], [], []
        def loop():
            try:
                while not stop: put(ch, "s", str(sent[0])); sent[0] += 1
            except Exception as e: bad.append(e)
        t = threading.Thread(target=loop); t.start(); until(lambda: sent[0] > 50, True)
        halted(down); until(lambda: leader(at, "s") not in (None, "", down.name), True, 45)
        n = sent[0]; until(lambda: sent[0] > n + 50, True, 30); stop.append(1); t.join(); assert not bad, bad
        down.launch(); down.wait()
        r = Reader(channel(at, 200), "s"); got = []
        def look():
            r.go()
            for _, tag, b in r.came: got.append(int(b)); r.ch.basic_ack(tag)
            del r.came[:]
            return len(got) >= sent[0]
        until(look, True, 30); r.go(0.3); assert got == list(range(sent[0])), len(got)


@test
def sizes_and_leaders():
    with Cluster(3) as c:
        a, b, d = c.nodes
        ch = channel(a)
        declare(ch, "one", initial_cluster_size=1); assert facts(a, "one")["members"] == [a.name]
        run(a, "set_policy", "p", "^pol", json.dumps({"initial-cluster-size": 1})); declare(ch, "pol"); assert len(facts(a, "pol")["members"]) == 1
        for q in "t1", "t2": declare(ch, q, initial_cluster_size=2)
        assert set(facts(a, "t1")["members"]) | set(facts(a, "t2")["members"]) == set(names(a, b, d))
        for q in "one", "pol", "t1", "t2": ch.queue_delete(q)
        for i, n in enumerate(c.nodes): declare(channel(n), "l%d" % i, queue_leader_locator="client-local"); assert leader(a, "l%d" % i) == n.name
        ch.queue_delete("l1"); ch.queue_delete("l2")
        declare(ch, "b", queue_leader_locator="balanced"); assert leader(a, "b") in names(b, d); ch.queue_delete("b")
        run(a, "set_policy", "loc", "^b", json.dumps({"queue-leader-locator": "balanced"})); declare(ch, "bp"); f = facts(a, "bp")
        assert f["leader"] in names(b, d) and f["policy"] == "loc", f
        ch.queue_delete("bp"); declare(channel(b), "l1", queue_leader_locator="client-local")
        run(d, "drain", script="rabbitmq-upgrade"); declare(ch, "m", queue_leader_locator="balanced"); assert leader(a, "m") in names(a, b)
        run(d, "revive", script="rabbitmq-upgrade")
        for i in range(20):
            for n in c.nodes: k = channel(n); assert declare(k, "same") == (0, 0); k.queue_delete("same"); k.connection.close()
        k = confirmed(a); declare(k, "size"); put(k, "size", *["m"] * 100)
        for n in c.nodes: until(lambda: declare(channel(n), "size"), (100, 0))
        for i in range(5): declare(ch, "r%d" % i, queue_leader_locator="client-local"); put(k, "r%d" % i, *["x" * 2000] * 100)
        rows(a, "rebalance", "stream", "--queue-pattern", "r.*", script="rabbitmq-queues")
        at = lambda: sorted([leader(a, "r%d" % i) for i in range(5)].count(n) for n in names(a, b, d))
        until(lambda: max(at()) <= 2, True, 30)
        for i in range(5): whole(a, "r%d" % i, c.nodes); Reader(channel(b, 50), "r%d" % i).offsets(0, 99)


@test
def the_coordinator_follows_the_cluster():
    with Cluster(3, apart=True) as c:
        a, b, d = c.nodes
        ch = channel(a); declare(ch, "s"); joins(b, a); joins(d, a); clustered(a, b, d); ch = channel(a); declare(ch, "t")
        def there(): return sorted(r["Node Name"] for r in rows(a, "coordinator_status", script="rabbitmq-streams"))
        until(there, names(a, b, d), 60)
        refused(406, "does not have a running replica on the local node", lambda: Reader(channel(b, 10), "s"))
        run(a, "add_replica", "s", b.name, script="rabbitmq-streams"); whole(a, "s", (a, b))
        for code, args in (65, ("none", b.name)), (69, ("s", "zen@rabbit")): run(a, "add_replica", *args, script="rabbitmq-streams", code=code)
        run(d, "stop_app"); run(a, "forget_cluster_node", d.name, timeout=60); until(there, names(a, b), 60)


if __name__ == "__main__":
    want = sys.argv[1] if len(sys.argv) > 1 else "all"
    if len(sys.argv) > 2:
        cluster.LOGS = sys.argv[2]
        os.makedirs(cluster.LOGS, exist_ok=True)
    chosen = [f for f in TESTS if want == "all" or f.__name__ in want.split(",")]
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
