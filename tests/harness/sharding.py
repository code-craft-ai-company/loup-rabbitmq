#!/usr/bin/env python3
"""Sharded queues and the modulus hash exchange, after upstream's rabbit_sharding_SUITE. Needs `pip install pika amqp`; run
tools/build.sh first.

    sharding.py all|<test> LOGDIR"""
import json, os, sys, time, traceback
import amqp
import pika
from pika.exceptions import ChannelClosedByBroker
from broker import Broker
from cluster import Cluster

PLUGIN = ["rabbitmq_sharding"]
X = "sharding.test"
TESTS, ALONE = [], []
B = None


def test(f):
    TESTS.append(f)
    return f


def alone(f):
    ALONE.append(f)
    return f


def connect(port=None):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port or B.port))


def ctl(*args, on=None):
    code, out, err = (on or B).tool(*args)
    assert code == 0, (args, code, out, err)
    return out


def rows(what, *columns, on=None):
    return json.loads(ctl(what, *columns, "--formatter", "json", on=on))


def queues(on=None):
    return sorted(q["name"] for q in rows("list_queues", "name", on=on))


def keys(x=X, on=None):
    return sorted((b["destination_name"], b["routing_key"]) for b in rows("list_bindings", on=on) if b["source_name"] == x)


def policy(n, key=None, on=None, name="shard"):
    d = {"shards-per-node": n}
    if key is not None:
        d["routing-key"] = key
    ctl("set_policy", "--apply-to", "exchanges", name, "^sharding", json.dumps(d), on=on)


def declared(x, port):
    """The queue the broker names when this one is declared: pika waits for the same name for ever."""
    with amqp.Connection("127.0.0.1:%d" % port, "guest", "guest") as c:
        return c.channel().queue_declare(x, durable=True, auto_delete=False).queue


def shard(i, node="rabbit@localhost", x=X):
    return "sharding: %s - %s - %d" % (x, node, i)


def until(f, want, seconds=15):
    end = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        assert time.time() < end, "%r is not %r" % (got, want)
        time.sleep(0.1)


def refused(c, code, text, f):
    ch = c.channel()
    try:
        f(ch)
    except ChannelClosedByBroker as e:
        assert e.reply_code == code and text in e.reply_text, (e.reply_code, e.reply_text)
        return
    raise AssertionError("not refused: " + text)


def clean(c):
    ch = c.channel()
    ch.exchange_delete(X)
    if any(p["name"] == "shard" for p in rows("list_policies")):
        ctl("clear_policy", "shard")
    for q in queues():
        ch.queue_delete(q)


@test
def policy_after_the_exchange():
    c = connect(); ch = c.channel()
    ch.exchange_declare(X, "x-modulus-hash", durable=True)
    policy(3)
    assert queues() == [shard(i) for i in range(3)], queues()
    assert keys() == [(shard(i), "") for i in range(3)], keys()
    clean(c)


@test
def exchange_after_the_policy():
    c = connect(); ch = c.channel()
    policy(3, "1234")
    assert queues() == []
    ch.exchange_declare(X, "x-modulus-hash", durable=True)
    # (whoever declared it finds the queues there)
    ch.queue_declare(shard(2), passive=True)
    assert keys() == [(shard(i), "1234") for i in range(3)], keys()
    clean(c)


@test
def wrong_settings():
    for d, why in [({"shards-per-node": -1}, "shards-per-node should be greater than 0, actually was -1"),
                   ({"shards-per-node": 2.5}, "shards-per-node should be an integer, actually was 2.5"),
                   ({"shards-per-node": 4097}, "shards-per-node must not exceed 4096, actually was 4097"),
                   ({"shards-per-node": 100000000}, "shards-per-node must not exceed 4096, actually was 100000000"),
                   ({"shards-per-node": 1, "routing-key": 7}, "routing-key should be binary, actually was 7"),
                   ({"routing-key": "a"}, "shards-per-node must be specified")]:
        code, out, err = B.tool("set_policy", "bad", "^sharding", json.dumps(d))
        assert code != 0 and why in out + err, (code, out, err)


@test
def more_and_fewer():
    c = connect(); ch = c.channel()
    ch.exchange_declare(X, "x-modulus-hash", durable=True)
    policy(3, "1234")
    policy(5, "1234")
    assert queues() == [shard(i) for i in range(5)], queues()
    policy(3, "1234")
    assert queues() == [shard(i) for i in range(5)], queues()
    clean(c)


@test
def another_routing_key():
    c = connect(); ch = c.channel()
    ch.exchange_declare(X, "x-modulus-hash", durable=True)
    policy(3, "1234")
    policy(3, "4321")
    assert keys() == [(shard(i), "4321") for i in range(3)], keys()
    ctl("clear_policy", "shard")
    assert keys() == [] and len(queues()) == 3, (keys(), queues())
    clean(c)


@test
def consumers_are_spread():
    c = connect(); ch = c.channel()
    ch.exchange_declare(X, "x-modulus-hash", durable=True)
    policy(3, "1234")
    for want in [[1, 0, 0], [1, 1, 0], [1, 1, 1], [2, 1, 1]]:
        ch.basic_consume(X, lambda *a: None)
        got = [ch.queue_declare(shard(i), passive=True).method.consumer_count for i in range(3)]
        assert got == want, (got, want)
    c.close()
    clean(connect())


@test
def messages_get_to_consumers():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare(X, "x-modulus-hash", durable=True)
    policy(4)
    for i in range(200):
        ch.basic_publish(X, "key%d" % i, b"%d" % i, mandatory=True)
    until(lambda: sum(ch.queue_declare(shard(i), passive=True).method.message_count for i in range(4)), 200)
    each = [ch.queue_declare(shard(i), passive=True).method.message_count for i in range(4)]
    assert min(each) > 20, each
    got = []
    for i in range(4):
        ch.basic_consume(X, lambda _, m, p, b: got.append(int(b)), auto_ack=True)
    end = time.time() + 10
    while len(got) < 200 and time.time() < end:
        c.process_data_events(0.1)
    assert sorted(got) == list(range(200)), len(got)
    # one key, one queue
    for i in range(20):
        ch.basic_publish(X, "same", b"x", mandatory=True)
    c.close()
    clean(connect())


@test
def what_clients_may_do():
    c = connect(); ch = c.channel()
    ch.exchange_declare(X, "x-modulus-hash", durable=True)
    policy(3, "1234")
    assert declared(X, B.port) == shard(0)
    assert ch.basic_get(X)[0] is None
    refused(c, 406, "Can't delete sharded queue: <<\"%s\">>" % X, lambda h: h.queue_delete(X))
    refused(c, 406, "Can't bind sharded queue: <<\"%s\">>" % X, lambda h: h.queue_bind(X, "amq.direct", "a"))
    refused(c, 406, "Can't unbind sharded queue: <<\"%s\">>" % X, lambda h: h.queue_unbind(X, "amq.direct", "a"))
    refused(c, 406, "Can't purge sharded queue: <<\"%s\">>" % X, lambda h: h.queue_purge(X))
    for i in range(3):
        ch.queue_delete(shard(i))
    refused(c, 406, "Error finding sharded queue for: <<\"%s\">>" % X, lambda h: h.basic_get(X))
    clean(c)


@test
def modulus_hash_without_sharding():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare("mod", "x-modulus-hash", durable=True)
    for i in range(5):
        ch.queue_declare("m%d" % i, durable=True)
        ch.queue_bind("m%d" % i, "mod", "whatever")
    counts = []
    for r in range(2):
        for i in range(500):
            ch.basic_publish("mod", "k%d" % i, b"", mandatory=True)
        counts.append([ch.queue_declare("m%d" % i, passive=True).method.message_count for i in range(5)])
    assert sum(counts[0]) == 500 and min(counts[0]) > 60 and counts[1] == [2 * n for n in counts[0]], counts
    ch.exchange_delete("mod")
    clean(c)


@alone
def plugin_comes_later(log):
    global B
    with Broker(log) as B:
        c = connect(); ch = c.channel()
        ch.exchange_declare(X, "x-modulus-hash", durable=True)
        code, out, err = B.tool("set_policy", "shard", "^sharding", '{"shards-per-node": 2}')
        assert code != 0 and "are not recognised policy settings" in out + err, (code, out, err)
        assert B.tool("enable", "rabbitmq_sharding", script="rabbitmq-plugins")[0] == 0
        policy(2)
        assert queues() == [shard(0), shard(1)]
        c.close()
        B.restart()
        until(queues, [shard(0), shard(1)])
        assert keys() == [(shard(0), ""), (shard(1), "")]


@alone
def in_a_cluster(log):
    with Cluster(conf="", plugins=PLUGIN) as cl:
        cs = [connect(n.port) for n in cl.nodes]
        cs[0].channel().exchange_declare(X, "x-modulus-hash", durable=True)
        policy(3, "1234", on=cl.nodes[0])
        until(lambda: len(queues(cl.nodes[1])), 9)
        # each of them on the node that it is named after
        for n in cl.nodes:
            mine = rows("list_queues", "--local", "name", on=n)
            assert len(mine) == 3 and all(" - %s - " % n.name in q["name"] for q in mine), (n.name, mine)
        for i, c in enumerate(cs):
            until(lambda: len(rows("list_queues", "name", on=cl.nodes[i])), 9)
            name = declared(X, cl.nodes[i].port)
            assert name == shard(0, cl.nodes[i].name), name
        for c in cs:
            c.close()


def main():
    global B
    names, logs = sys.argv[1:-1], sys.argv[-1]
    os.makedirs(logs, exist_ok=True)
    chosen = [f for f in TESTS if names == ["all"] or f.__name__ in names]
    lone = [f for f in ALONE if names == ["all"] or f.__name__ in names]
    failed = 0

    def run(f, *args):
        nonlocal failed
        try:
            f(*args)
            print("ok  ", f.__name__, flush=True)
        except Exception:
            failed += 1
            traceback.print_exc()
            print("FAIL", f.__name__, flush=True)

    if chosen:
        with Broker(os.path.join(logs, "sharding.log"), plugins=PLUGIN) as B:
            for f in chosen:
                run(f)
                if failed:
                    try:
                        clean(connect())
                    except Exception:
                        pass
    for f in lone:
        run(f, os.path.join(logs, f.__name__ + ".log"))
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
