#!/usr/bin/env python3
"""Shovels with a cluster of brokers, after upstream's local_dynamic_cluster_SUITE and what its tools do across nodes.

    shovel_cluster.py [LOGDIR] [test...]"""
import base64, json, sys, time, traceback, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

import cluster
from broker import Broker
from cluster import Cluster
from shovel import until

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def ctl(n, *a, code=0):
    got, out, err = n.tool(*a)
    assert got == code, (a, got, out, err)
    return out + err


def rows(n):
    r = urllib.request.Request("http://127.0.0.1:%d/api/shovels" % n.management_port)
    r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    with urllib.request.urlopen(r, timeout=10) as a: return json.load(a)


def api(n, method, path):
    r = urllib.request.Request("http://127.0.0.1:%d/api%s" % (n.management_port, path), method=method)
    r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    with urllib.request.urlopen(r, timeout=10) as a: return json.loads(a.read() or b"null")


def shovel(n, name="test", **d):
    d = {k.replace("_", "-"): v for k, v in d.items()}
    ctl(n, "set_parameter", "shovel", name, json.dumps(dict({"src-uri": "amqp://", "dest-uri": "amqp://"}, **d)))


def gone(n, name="test"):
    ctl(n, "clear_parameter", "shovel", name)
    until(lambda: rows(n) == [])


def states(n, name): return [r["state"] for r in rows(n) if r["name"] == name]


def runs(n, name="test"):
    """The node that it runs on."""
    until(lambda: [r["state"] for r in rows(n) if r["name"] == name] == ["running"], 30)
    return [r["node"] for r in rows(n) if r["name"] == name][0]


def counts(n):
    return {l.split("\t")[0]: int(l.split("\t")[1] or 0)
            for l in ctl(n, "list_queues", "-q", "--no-table-headers", "name", "messages").strip().split("\n") if l}


class On:
    """A channel on this node."""
    def __init__(self, n, confirms=False): self.n, self.confirms = n, confirms

    def __enter__(self):
        self.c = self.n.connect()
        ch = self.c.channel()
        if self.confirms: ch.confirm_delivery()
        return ch

    def __exit__(self, *x): self.c.close()


def fill(n, q, count=10):
    with On(n, True) as ch:
        for i in range(count): ch.basic_publish("", q, b"%d" % i)


def bodies(n, q):
    out = []
    with On(n) as ch:
        while True:
            m, p, b = ch.basic_get(q, auto_ack=True)
            if not m: return out
            out.append(int(b))


def down_and_up(c, exchange, key, queues):
    """`queues`: name -> node; the second node stops while there are messages to go."""
    a, b = c.nodes[0], c.nodes[1]
    with On(a) as ch: ch.queue_declare("src", durable=True)
    for q, i in queues.items():
        with On(c.nodes[i]) as ch:
            ch.queue_declare(q, durable=True)
            if exchange: ch.queue_bind(q, exchange, q)
    shovel(a, src_protocol="local", src_queue="src", dest_protocol="local", dest_exchange=exchange, dest_exchange_key=key)
    runs(a)
    b.kill()
    runs(a)
    fill(a, "src")
    return a, b


@test
def destination_down(c):
    a, b = down_and_up(c, "", "dst", {"dst": 1})
    time.sleep(1)
    assert counts(a)["src"] == 10, counts(a)
    b.start()
    b.wait()
    until(lambda: counts(a) == {"src": 0, "dst": 10}, 30)
    assert sorted(bodies(a, "dst")) == list(range(10))


@test
def all_destinations_down(c):
    a, b = down_and_up(c, "amq.fanout", "", {"dst": 1, "dst2": 1})
    time.sleep(1)
    assert counts(a)["src"] == 10, counts(a)
    b.start()
    b.wait()
    until(lambda: counts(a)["src"] == 0 and counts(a)["dst"] >= 10 and counts(a)["dst2"] >= 10, 30)
    assert set(bodies(a, "dst")) == set(range(10))


@test
def some_destinations_down(c):
    a, b = down_and_up(c, "amq.fanout", "", {"dst": 1, "dst2": 2})
    until(lambda: counts(a)["src"] == 10 and counts(a)["dst2"] > 10, 30)
    b.start()
    b.wait()
    until(lambda: counts(a)["src"] == 0 and counts(a)["dst"] >= 10, 30)
    assert set(bodies(a, "dst")) == set(range(10))


@test
def no_destination(c):
    a = c.nodes[0]
    with On(a) as ch: ch.queue_declare("src", durable=True)
    shovel(a, src_protocol="local", src_queue="src", dest_protocol="local", dest_exchange="amq.fanout", dest_exchange_key="dst")
    fill(a, "src")
    until(lambda: counts(a) == {"src": 0})


@test
def one_node_runs_it(c):
    """All nodes see it, any may tell it to stop, and when its node goes another one takes it."""
    a = c.nodes[0]
    names = ["s%d" % i for i in range(6)]
    for s in names: shovel(a, s, src_queue="src-" + s, dest_queue="dst-" + s, src_queue_args={"x-queue-type": "quorum"},
                           dest_queue_args={"x-queue-type": "quorum"}, reconnect_delay=1)
    at = {s: runs(a, s) for s in names}
    print("      ", at)
    assert len(set(at.values())) > 1, at
    for n in c.nodes: assert {r["name"]: r["node"] for r in rows(n)} == at
    for n in c.nodes:
        ctl(n, "restart_shovel", "s0")
        runs(a, "s0")
    for s in names: fill(a, "src-" + s)
    until(lambda: all(r["forwarded"] == 10 for r in rows(a)))
    lost = [n for n in c.nodes if n.name == at["s0"]][0]
    left = [n for n in c.nodes if n is not lost]
    lost.kill()
    until(lambda: {r["state"] for r in rows(left[0])} == {"running"} and len(rows(left[0])) == 6, 30)
    assert lost.name not in {r["node"] for r in rows(left[0])}
    for s in names: fill(left[0], "src-" + s)
    for s in names: until(lambda: counts(left[0])["dst-" + s] == 20, 20)
    lost.start()
    lost.wait()
    time.sleep(1)
    now = rows(lost)
    assert sorted(r["name"] for r in now) == names, now
    ctl(lost, "delete_shovel", "s1")
    until(lambda: "s1" not in [r["name"] for r in rows(left[1])])
    for s in names[2:] + ["s0"]: ctl(left[0], "clear_parameter", "shovel", s)
    for n in c.nodes: until(lambda: rows(n) == [])


@test
def commands_on_another_node(c):
    """After upstream's delete_shovel_command_SUITE: what runs, fails, or has failed on one node is known and deleted on every other."""
    a, b, _ = c.nodes
    nowhere = {"src_uri": "amqp://foo.invalid", "dest_uri": "amqp://", "src_queue": "src", "dest_queue": "dst"}
    missing = {"src_queue": "src", "dest_protocol": "amqp10", "dest_uri": "amqp://127.0.0.1:%d" % a.port,
               "dest_address": "/queues/nope", "dest_predeclared": True}
    for by in c.nodes:
        for more in nowhere, missing:
            shovel(b, "bad", **more)
            for n in c.nodes: until(lambda: states(n, "bad") == ["terminated"], 45)
            if by is b: ctl(by, "clear_parameter", "shovel", "bad")
            else: ctl(by, "delete_shovel", "bad")
            for n in c.nodes: until(lambda: rows(n) == [])
        for how in ("clear_parameter", "shovel"), ("delete_shovel",):
            shovel(a, "good", src_queue="src", dest_queue="dst")
            runs(by, "good")
            assert "good" in ctl(by, "shovel_status")
            ctl(by, *how, "good")
            for n in c.nodes: until(lambda: "good" not in ctl(n, "shovel_status") and rows(n) == [])
        shovel(a, "kept", src_queue="src", dest_queue="dst", internal=True)
        runs(by, "kept")
        assert "Cannot delete protected shovel 'kept' in virtual host '/'." in ctl(by, "delete_shovel", "kept", code=69)
        runs(by, "kept")
        ctl(by, "delete_shovel", "kept", "--force")
        for n in c.nodes: until(lambda: rows(n) == [])
    # a page asked of one node restarts and deletes it wherever it is
    shovel(a, "restart", src_queue="src", dest_queue="dst")
    for n in c.nodes:
        runs(n, "restart")
        api(n, "DELETE", "/shovels/vhost/%2F/restart/restart")
        runs(n, "restart")
    api(b, "DELETE", "/shovels/vhost/%2F/restart")
    for n in c.nodes: until(lambda: rows(n) == [])


@test
def connections_within(c):
    """Every node lists the connections of all shovels, and may close them, and counts them for the limits."""
    a = c.nodes[0]
    ctl(a, "add_user", "mover", "mover")
    ctl(a, "set_permissions", "mover", ".*", ".*", ".*")
    names = ["s%d" % i for i in range(4)]
    uri = "amqp://mover:mover@/%2f"
    more = {"src_uri": uri, "dest_uri": uri, "reconnect_delay": 1}
    for s in names: shovel(a, s, src_queue="src-" + s, dest_queue="dst-" + s, **more)
    at = sorted(runs(a, s) for s in names for _ in range(2))
    assert len(set(at)) > 1, at

    def listed(n): return [x for x in api(n, "GET", "/connections") if x["user"] == "mover"]
    for n in c.nodes:
        until(lambda: sorted(x["node"] for x in listed(n)) == at)
        assert {(x["type"], x["protocol"]) for x in listed(n)} == {("direct", "Direct 0-9-1")}
        assert ctl(n, "list_connections", "-q", "--no-table-headers", "user").strip() == ""
    far = [x for x in listed(a) if x["node"] != a.name][0]
    api(a, "DELETE", "/connections/" + urllib.parse.quote(far["name"], safe=""))
    until(lambda: far["name"] not in [x["name"] for x in listed(a)], 15)
    until(lambda: len(listed(a)) == 8, 20)

    # (as upstream's per_user_connection_tracking and rabbit_connection_tracking suites have it for clients: all nodes count)
    def ends_over_the_limit(name, why):
        shovel(a, name, src_queue="src-" + name, dest_queue="dst-" + name, **dict(more, reconnect_delay=0))
        until(lambda: states(a, name) == ["terminated"], 20)
        until(lambda: any(why in open(n.log.name, errors="replace").read() for n in c.nodes))
        ctl(a, "clear_parameter", "shovel", name)
        until(lambda: states(a, name) == [], 20)

    ctl(a, "set_user_limits", "mover", '{"max-connections": 8}')
    time.sleep(0.7)
    ends_over_the_limit("one-more", "access refused for user 'mover': user connection limit (8) is reached")
    ctl(a, "clear_user_limits", "mover", "max-connections")
    ctl(a, "set_vhost_limits", '{"max-connections": 8}')
    time.sleep(0.7)
    ends_over_the_limit("another", "access to vhost '/' refused for user 'mover': vhost connection limit (8) is reached")
    # one of them goes, and there is room again, on every node
    ctl(a, "clear_parameter", "shovel", names[0])
    until(lambda: len(listed(a)) == 6, 20)
    shovel(a, "in-its-place", src_queue="src-x", dest_queue="dst-x", **more)
    until(lambda: states(a, "in-its-place") == ["running"], 20)
    ctl(a, "clear_vhost_limits")


@test
def static_ones(c):
    """One node of those that have it runs it; a node that hasn't never does."""
    a, b, other = c.nodes
    with On(a) as ch: ch.queue_declare("src", durable=True, arguments={"x-queue-type": "quorum"})
    with On(a) as ch: ch.queue_declare("dst", durable=True, arguments={"x-queue-type": "quorum"})
    names = ["s%d" % i for i in range(4)]
    one = ('{%s, [{source, [{uris, ["amqp://"]}, {queue, <<"src">>}]}, {destination, [{uris, ["amqp://"]}, '
           '{publish_fields, [{exchange, <<>>}, {routing_key, <<"dst">>}]}]}, {ack_mode, on_confirm}, {reconnect_delay, 1}]}')
    for n in (a, b):
        with open(n.home + "/advanced.config", "w") as f:
            f.write("[{rabbitmq_shovel, [{shovels, [%s]}]}]." % ", ".join(one % s for s in names))
        n.kill()
        n.start()
        n.wait()
    at = lambda: {r["name"]: r["node"] for r in rows(other) if r["state"] == "running"}
    until(lambda: len(at()) == 4, 40)
    time.sleep(3)
    print("      ", at())
    assert len(rows(other)) == 4 and set(at().values()) <= {a.name, b.name}, rows(other)
    fill(other, "src")
    until(lambda: counts(other) == {"src": 0, "dst": 10}, 20)
    a.kill()
    until(lambda: set(at().values()) == {b.name} and len(at()) == 4, 30)
    b.kill()
    a.start()
    a.wait()
    until(lambda: set(at().values()) == {a.name} and len(at()) == 4, 40)


def deleted_here_and_made_there(c):
    """What is made again on another node is there, also when that node has yet to hear that it was deleted."""
    want = json.dumps({"value": {"src-uri": "amqp://", "src-queue": "a", "dest-uri": "amqp://", "dest-queue": "b"}}).encode()

    def ask(n, method, body=None):
        r = urllib.request.Request("http://127.0.0.1:%d/api/parameters/shovel/%%2F/again" % n.management_port, method=method, data=body)
        r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
        with urllib.request.urlopen(r, timeout=25) as a: return a.status

    def there(): return [len(api(n, "GET", "/parameters/shovel")) for n in c.nodes]
    ask(c.nodes[0], "PUT", want)
    until(lambda: there() == [1, 1, 1])
    for late in 0, 1, 2:
        c.cut(late)
        ask(c.nodes[(late + 1) % 3], "DELETE")
        assert there()[late] == 1, "it has heard of it"
        with ThreadPoolExecutor(1) as pool:
            made = pool.submit(ask, c.nodes[late], "PUT", want)
            time.sleep(0.5)
            c.heal()
            assert made.result() in (201, 204), made.result()
        until(lambda: there() == [1, 1, 1])
        time.sleep(1)
        assert there() == [1, 1, 1], there()


deleted_here_and_made_there.proxied = True
TESTS.append(deleted_here_and_made_there)


def main():
    want = sys.argv[2:]
    if len(sys.argv) > 1: cluster.LOGS = sys.argv[1]
    bad = 0
    for f in TESTS:
        if want and f.__name__ not in want: continue
        t = time.time()
        c = Cluster(3, plugins=["rabbitmq_shovel_management"], management=True, proxied=getattr(f, "proxied", False))
        try:
            f(c)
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
