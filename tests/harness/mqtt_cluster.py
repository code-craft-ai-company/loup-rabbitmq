#!/usr/bin/env python3
"""MQTT with a cluster of brokers, after the parts of upstream's mqtt_shared_SUITE, v5_SUITE and cluster_SUITE that need one.

    mqtt_cluster.py [LOGDIR] [test...]"""
import json, os, sys, time, traceback

import cluster
from broker import Broker
from cluster import Cluster, free_port, until
from mqtt_client import Gone, Mqtt, Refused

TESTS = []


def test(f):
    TESTS.append(f)
    return f


class Brokers(Cluster):
    """Each has its own place for MQTT."""

    def __init__(self, **more):
        super().__init__(start=False, plugins=["rabbitmq_mqtt"], **more)
        for n in self.nodes:
            n.mqtt_port = free_port()
            with open(n.options[1], "a") as f:
                f.write("\nmqtt.listeners.tcp.1 = 127.0.0.1:%d\n" % n.mqtt_port)
        self.start()
        for n in self.nodes:
            until(lambda: isOpen(n))


def isOpen(n):
    try:
        client(n, "probe").disconnect()
        return True
    except (OSError, Gone, Refused):
        return False


def client(n, id="", version=5, **more): return Mqtt(n.mqtt_port, id, version, **more)


def ctl(n, *args, script="rabbitmqctl"):
    code, out, err = n.tool(*args, script=script)
    assert code == 0, (args, out, err)
    return out


def queues(n): return {q["name"]: q for q in json.loads(ctl(n, "list_queues", "-q", "--formatter", "json", "name", "messages",
    "type"))}
def bindings(n): return [x for x in json.loads(ctl(n, "list_bindings", "-q", "--formatter",
    "json")) if x["source_name"] == "amq.topic"]


@test
def from_node_to_node():
    with Brokers() as c:
        a, b, d = c.nodes
        for version in [3, 4, 5]:
            s = client(a, "s", version)
            p = client(b, "p", version)
            for qos in [0, 1]:
                s.subscribe(("t/%d" % qos, qos))
            for i in range(20):
                for qos in [0, 1]:
                    for more in [0, 1]:
                        p.publish("t/%d" % qos, "%d" % i, more)
            got = [s.message() for _ in range(80)]
            for qos in [0, 1]:
                mine = [int(m.payload) for m in got if m.topic == "t/%d" % qos]
                assert mine == sorted(list(range(20)) * 2), mine
            assert client(d, "p2", version).publish("nowhere", "m", 1) == (16 if version == 5 else 0)
            s.disconnect()
            p.disconnect()
            until(lambda: queues(d), {})


@test
def taken_over_by_another_node():
    with Brokers() as c:
        a, b, d = c.nodes
        for version in [4, 5]:
            keep = {"session_expiry": 100} if version == 5 else {}
            x = client(a, "one", version, clean=False, **keep)
            x.subscribe(("t", 1))
            # (a node looks for the session among what it has heard so far, as upstream does)
            until(lambda: len(queues(b)), 1)
            for i, n in enumerate([b, d, a, b]):
                y = client(n, "one", version, clean=False, **keep)
                assert y.present
                x.gone(142 if version == 5 else None)
                assert y.publish("t", "m%d" % i, 1) == 0
                y.expect("t", "m%d" % i)
                y.nothing(0.1)
                x = y
            y = client(d, "one", version)
            x.gone(142 if version == 5 else None)
            assert not y.present
            until(lambda: queues(a), {})
            y.disconnect()


@test
def moves_quickly():
    """That it was at another node a moment ago, which this one hears late, is no reason to send it away."""
    with Brokers() as c:
        for i in range(300):
            client(c.nodes[i % 3], "one").disconnect()
        for i in range(60):
            client(c.nodes[i % 3], "one").disconnect()
            x = client(c.nodes[(i + 1) % 3], "one")
            x.nothing(0.05)
            x.disconnect()


@test
def its_queue_is_down():
    with Brokers() as c:
        a, b, d = c.nodes
        with b.connect() as x:
            ch = x.channel()
            ch.queue_declare("q", durable=True)
            ch.queue_bind("q", "amq.topic", "t")
        time.sleep(0.5)
        b.kill()
        p, old = client(a, "p"), client(a, "old", 4)
        until(lambda: p.publish("t", "m", 1), 131)
        old.publish("t", "m", 1, waits=False)
        try:
            old.answer(1, 0.5)
            assert False
        except TimeoutError:
            pass
        b.start()
        until(lambda: p.publish("t", "m", 1), 0, 20)
        until(lambda: queues(a)["q"]["messages"] >= 1)


@test
def what_it_consumes_from_is_down():
    with Brokers() as c:
        a, b, d = c.nodes
        x = client(a, "one", session_expiry=100)
        x.subscribe(("t", 1))
        x.disconnect()
        y = client(d, "one", clean=False, session_expiry=100)
        assert y.present
        a.kill()
        y.gone()
        a.start()
        until(lambda: isOpen(a), True, 20)
        client(d, "one").disconnect()
        until(lambda: queues(d), {}, 20)


@test
def a_node_is_killed():
    """What was there only for its clients goes."""
    with Brokers() as c:
        a, b, d = c.nodes
        p = client(d, "p")
        s = client(a, "s")
        s.subscribe("t/1", ("u", 1))
        p.publish("t/1", "m0")
        s.expect("t/1", "m0")
        a.kill()
        s.gone()
        s = None

        def again():
            try:
                x = client(b, "s")
                x.subscribe("t/2")
                return x
            except (Gone, Refused, ConnectionError):
                return None
        end = time.time() + 20
        while s is None and time.time() < end:
            s = again()
            time.sleep(0.2)
        p.publish("t/2", "m1", 1)
        s.expect("t/2", "m1")
        p.publish("t/1", "m2", 1)
        s.nothing()
        a.start()
        until(lambda: isOpen(a), True, 20)
        until(lambda: len(bindings(d)), 1, 20)
        s.disconnect()
        until(lambda: (queues(d), bindings(d)), ({}, []), 20)


@test
def quorum_sessions():
    with Brokers(conf="mqtt.durable_queue_type = quorum\n") as c:
        a, b, d = c.nodes
        x = client(a, "one", session_expiry=100)
        x.subscribe(("t", 1))
        assert queues(b)["mqtt-subscription-oneqos1"]["type"] == "quorum"
        p = client(d, "p")
        for i in range(10):
            assert p.publish("t", str(i), 1) == 0
        x.expect("t", *map(str, range(10)))
        x.disconnect()
        for i in range(10, 20):
            assert p.publish("t", str(i), 1) == 0
        a.kill()

        def back():
            try:
                y = client(b, "one", clean=False, session_expiry=100)
                return y if y.present else None
            except (Gone, Refused):
                return None
        y, end = None, time.time() + 20
        while y is None and time.time() < end:
            y = back()
        got = sorted(int(y.message(timeout=20).payload) for _ in range(10))
        assert got == list(range(10, 20)), got
        assert p.publish("t", "after", 1) == 0
        y.expect("t", "after")


@test
def put_into_maintenance():
    with Brokers() as c:
        a, b, d = c.nodes
        x, y, other = client(b, "x"), client(b, "y", 4), client(a, "other")
        ctl(b, "drain", script="rabbitmq-upgrade")
        x.gone(139)
        y.gone()
        other.ping()
        ctl(b, "revive", script="rabbitmq-upgrade")
        until(lambda: isOpen(b))


@test
def permissions_cleared_at_another_node():
    with Brokers() as c:
        a, b, d = c.nodes
        x = client(b, "x")
        x.subscribe("t")
        ctl(a, "clear_permissions", "guest")
        x.gone()


@test
def delayed_will_and_a_restart():
    with Brokers() as c:
        a, b, d = c.nodes
        x = client(a, "x", session_expiry=60, will=("w", "will", 1, False, {"will_delay": 6}))
        s = client(b, "s")
        s.subscribe(("w", 1))
        x.disconnect(4)
        time.sleep(0.5)
        a.kill()
        a.start()
        s.message("will", 20)


@test
def retained_by_every_node():
    """Upstream keeps retained messages for the clients of the node where they were published only."""
    with Brokers() as c:
        a, b, d = c.nodes
        client(a, "p").publish("t", "kept", 1, retain=True)
        s = client(a, "s")
        s.subscribe("t")
        s.expect("t", "kept")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args and os.path.isdir(args[0]):
        cluster.LOGS = args.pop(0)
    bad = 0
    for t in TESTS:
        if args and t.__name__ not in args:
            continue
        at = time.time()
        try:
            t()
            print("ok    %s (%.1fs)" % (t.__name__, time.time() - at), flush=True)
        except Exception:
            bad += 1
            print("FAIL  %s" % t.__name__, flush=True)
            traceback.print_exc(limit=4)
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)
