#!/usr/bin/env python3
"""The exchange types that plugins add, as pika sees them. Needs `pip install pika`; run tools/build.sh first."""
import collections, json, os, sys, time, traceback
import pika
from pika.exceptions import ChannelClosedByBroker
from broker import Broker
from cluster import Cluster

PLUGINS = ["rabbitmq_consistent_hash_exchange", "rabbitmq_random_exchange", "rabbitmq_recent_history_exchange",
           "rabbitmq_jms_topic_exchange"]
B = None
TESTS, ALONE = [], []


def test(f):
    TESTS.append(f)
    return f


def alone(f):
    ALONE.append(f)
    return f


def connect(port=None):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port or B.port))


def count(ch, q):
    return ch.queue_declare(q, passive=True).method.message_count


def bodies(ch, q):
    out = []
    while True:
        m, p, b = ch.basic_get(q, auto_ack=True)
        if m is None:
            return out
        out.append(b.decode())


def refused(c, code, text, f):
    ch = c.channel()
    try:
        f(ch)
    except ChannelClosedByBroker as e:
        assert e.reply_code == code and text in e.reply_text, (e.reply_code, e.reply_text)
        return
    raise AssertionError("not refused: " + text)


def until(f, want, seconds=8):
    end = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        if time.time() > end:
            raise AssertionError("%r is not %r" % (got, want))
        time.sleep(0.05)


def ring(x, b=None):
    code, out, err = (b or B).tool("consistent_hash_exchange_ring_state", x, "--formatter", "json", script="rabbitmq-diagnostics")
    assert code == 0, (code, out, err)
    b = json.loads(out)["buckets"]
    return [b[str(i)] for i in range(len(b))]


@test
def hash_by_key():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare("h", "x-consistent-hash", durable=True)
    qs = ["h0", "h1", "h2", "h3"]
    for i, q in enumerate(qs):
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, "h", "1" if i < 2 else "2")
    assert ring("h") == ["h0", "h1", "h2", "h2", "h3", "h3"], ring("h")
    for i in range(3000):
        ch.basic_publish("h", "key%d" % i, b"%d" % i)
    n = [count(ch, q) for q in qs]
    assert sum(n) == 3000 and all(380 < x < 620 for x in n[:2]) and all(850 < x < 1150 for x in n[2:]), n
    for q in qs:
        ch.queue_purge(q)
    for i in range(50):
        ch.basic_publish("h", "same", b"x")
    assert sorted(count(ch, q) for q in qs) == [0, 0, 0, 50]
    # one that is bound twice counts once, and either binding takes it out
    ch.queue_bind("h0", "h", "5")
    assert len(ring("h")) == 6
    ch.queue_unbind("h0", "h", "5")
    assert ring("h") == ["h1", "h2", "h2", "h3", "h3"], ring("h")
    ch.queue_delete("h2")
    assert ring("h") == ["h1", "h3", "h3"]
    ch.exchange_delete("h")
    for q in qs:
        ch.queue_delete(q)
    c.close()


@test
def hash_by_header_and_property():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    for x, args in (("hh", {"hash-header": "k"}), ("hp", {"hash-property": "message_id"})):
        ch.exchange_declare(x, "x-consistent-hash", arguments=args)
        for q in ("a", "b", "c"):
            ch.queue_declare(x + q, durable=True)
            ch.queue_bind(x + q, x, "1")
        for i in range(600):
            ch.basic_publish(x, "same", b"", pika.BasicProperties(message_id=str(i), headers={"k": str(i)}))
        n = [count(ch, x + q) for q in ("a", "b", "c")]
        assert sum(n) == 600 and all(130 < v < 270 for v in n), n
        ch.exchange_delete(x)
        for q in ("a", "b", "c"):
            ch.queue_delete(x + q)
    refused(c, 406, "hash-header", lambda ch: ch.exchange_declare("bad", "x-consistent-hash",
                                                                 arguments={"hash-header": "k", "hash-property": "message_id"}))
    refused(c, 406, "Unsupported property", lambda ch: ch.exchange_declare("bad", "x-consistent-hash",
                                                                 arguments={"hash-property": "colour"}))
    ch.exchange_declare("h2", "x-consistent-hash")
    ch.queue_declare("h2q", durable=True)
    refused(c, 406, "The binding key must be an integer", lambda ch: ch.queue_bind("h2q", "h2", "often"))
    refused(c, 406, "The binding key must be greater than 0", lambda ch: ch.queue_bind("h2q", "h2", "0"))
    ch.exchange_delete("h2"); ch.queue_delete("h2q")
    c.close()


@test
def ring_state_command():
    code, out, err = B.tool("consistent_hash_exchange_ring_state", "amq.direct", script="rabbitmq-diagnostics")
    assert code == 65 and "Exchange does not exist or is of a different type" in err, (code, out, err)
    c = connect(); ch = c.channel()
    ch.exchange_declare("rs", "x-consistent-hash")
    ch.queue_declare("rs q", durable=True); ch.queue_bind("rs q", "rs", "2")
    code, out, err = B.tool("consistent_hash_exchange_ring_state", "rs", script="rabbitmq-diagnostics")
    assert code == 0 and "Inspecting consistent hashing ring state for exchange rs in virtual host '/'..." in out, (code, out)
    assert "Ring index: 0, queue: 'rs q'\nRing index: 1, queue: 'rs q'\n" in out, out
    ch.exchange_delete("rs"); ch.queue_delete("rs q")
    c.close()


@test
def by_chance():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    for x in ("x-random", "x-local-random"):
        ch.exchange_declare("r", x)
        qs = ["r%d" % i for i in range(4)]
        for q in qs:
            ch.queue_declare(q, durable=True)
            ch.queue_bind(q, "r", "")
        for i in range(1000):
            ch.basic_publish("r", "k", b"x")
        n = [count(ch, q) for q in qs]
        assert sum(n) == 1000 and all(170 < v < 330 for v in n), n
        ch.exchange_delete("r")
        for q in qs:
            ch.queue_delete(q)
    ch.exchange_declare("lr", "x-local-random")
    ch.queue_declare("lq", durable=True); ch.queue_declare("lqq", durable=True, arguments={"x-queue-type": "quorum"})
    ch.exchange_declare("lx", "fanout")
    refused(c, 406, "Non empty binding 'k' key not permitted", lambda ch: ch.queue_bind("lq", "lr", "k"))
    refused(c, 406, "Queue type rabbit_quorum_queue not valid for this exchange type", lambda ch: ch.queue_bind("lqq", "lr", ""))
    refused(c, 406, "Destination not found", lambda ch: ch.exchange_bind("lx", "lr", ""))
    ch.exchange_delete("lr"); ch.exchange_delete("lx"); ch.queue_delete("lq"); ch.queue_delete("lqq")
    c.close()


def fill(ch, x, n, **kw):
    for i in range(n):
        ch.basic_publish(x, "", b"%d" % i, pika.BasicProperties(**kw))


@test
def last_messages():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    for args, n in ((None, 20), ({"x-recent-history-length": 30}, 30)):
        ch.exchange_declare("rh", "x-recent-history", arguments=args)
        ch.queue_declare("first", durable=True); ch.queue_bind("first", "rh", "")
        fill(ch, "rh", 100)
        assert bodies(ch, "first") == [str(i) for i in range(100)]
        ch.queue_declare("then", durable=True); ch.queue_bind("then", "rh", "")
        until(lambda: count(ch, "then"), n)
        assert bodies(ch, "then") == [str(i) for i in range(100 - n, 100)]
        # a binding that is there already brings nothing
        ch.queue_bind("then", "rh", "")
        time.sleep(0.2)
        assert count(ch, "then") == 0
        # and through another exchange
        ch.exchange_declare("fan", "direct"); ch.queue_declare("last", durable=True); ch.queue_bind("last", "fan", "")
        ch.exchange_bind("fan", "rh", "")
        until(lambda: count(ch, "last"), n)
        for q in ("first", "then", "last"):
            ch.queue_delete(q)
        ch.exchange_delete("rh"); ch.exchange_delete("fan")
    ch.exchange_declare("rh", "x-recent-history")
    fill(ch, "rh", 10, headers={"x-recent-history-no-store": True})
    ch.queue_declare("none", durable=True); ch.queue_bind("none", "rh", "")
    time.sleep(0.2)
    assert count(ch, "none") == 0
    ch.queue_delete("none"); ch.exchange_delete("rh")
    for v in (-30, 0, "ten"):
        refused(c, 406, "'x-recent-history-length' must be a positive integer",
                lambda ch: ch.exchange_declare("bad", "x-recent-history", arguments={"x-recent-history-length": v}))
    c.close()


@test
def last_messages_for_a_quorum_queue_and_a_stream():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare("rq", "x-recent-history", durable=True)
    fill(ch, "rq", 25)
    for kind in ("quorum", "stream"):
        q = "rq-" + kind
        ch.queue_declare(q, durable=True, arguments={"x-queue-type": kind})
        ch.queue_bind(q, "rq", "")
        until(lambda: count(ch, q), 20)
        ch.queue_delete(q)
    ch.exchange_delete("rq")
    c.close()


@test
def dead_letters_get_there():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare("dh", "x-recent-history")
    ch.exchange_declare("dc", "x-consistent-hash")
    ch.queue_declare("dq", durable=True); ch.queue_bind("dq", "dc", "1")
    for x in ("dh", "dc"):
        ch.queue_declare("dying", arguments={"x-dead-letter-exchange": x, "x-message-ttl": 1}, durable=True)
        ch.basic_publish("", "dying", b"late")
        time.sleep(0.2)
        ch.queue_delete("dying")
    until(lambda: count(ch, "dq"), 1)
    ch.queue_declare("dl", durable=True); ch.queue_bind("dl", "dh", "")
    until(lambda: count(ch, "dl"), 1)
    for q in ("dq", "dl"):
        ch.queue_delete(q)
    ch.exchange_delete("dh"); ch.exchange_delete("dc")
    c.close()


def select(ch, q, x, text):
    ch.queue_declare(q, durable=True)
    ch.queue_bind(q, x, "", arguments={"rjms_erlang_selector": text})


@test
def jms_selectors():
    c = connect(); ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare("js", "x-jms-topic", arguments={"rjms_version": "1.4.7"})
    select(ch, "j1", "js", '{ident, <<"boolVal">>}.')
    select(ch, "j2", "js", '{\'and\', {\'>\', {ident, <<"n">>}, 5}, {\'like\', {ident, <<"s">>}, <<"a_c%">>, no_escape}}.')
    select(ch, "j3", "js", "true.")
    put = lambda b, **h: ch.basic_publish("js", "", b, pika.BasicProperties(headers=h))
    put(b"a", boolVal=True); put(b"b", boolVal=False); put(b"c", n=6, s="abcd"); put(b"d", n=5, s="abcd"); put(b"e", n=9, s="b")
    assert bodies(ch, "j1") == ["a"] and bodies(ch, "j2") == ["c"] and bodies(ch, "j3") == list("abcde")
    refused(c, 406, "invalid JMS selector", lambda ch: ch.queue_bind("j1", "js", "", arguments={"rjms_erlang_selector": "{oops."}))
    ch.exchange_delete("js")
    for q in ("j1", "j2", "j3"):
        ch.queue_delete(q)
    c.close()


@test
def no_such_type():
    c = connect()
    refused(c, 406, "unknown exchange type 'x-nothing'", lambda ch: ch.exchange_declare("bad", "x-nothing"))
    c.close()


@alone
def kept_over_restarts(log):
    global B
    B = Broker(log, plugins=PLUGINS)
    try:
        c = connect(); ch = c.channel()
        ch.confirm_delivery()
        ch.exchange_declare("h", "x-consistent-hash", durable=True)
        ch.exchange_declare("rh", "x-recent-history", durable=True)
        ch.exchange_declare("js", "x-jms-topic", durable=True)
        for q in ("a", "b"):
            ch.queue_declare(q, durable=True); ch.queue_bind(q, "h", "2")
        ch.queue_declare("j", durable=True); ch.queue_bind("j", "js", "", arguments={"rjms_erlang_selector": '{ident, <<"yes">>}.'})
        fill(ch, "rh", 30)
        before = [k for k in range(100)]
        for k in before:
            ch.basic_publish("h", str(k), b"%d" % k, pika.BasicProperties(delivery_mode=2))
        had = bodies(ch, "a")
        B.process.kill(); B.process.wait(); B.start()
        c = connect(); ch = c.channel()
        ch.confirm_delivery()
        assert ring("h") == ["a", "a", "b", "b"]
        # (what was got just before the kill may be there again)
        ch.queue_purge("a")
        for k in before:
            ch.basic_publish("h", str(k), b"%d" % k)
        now = bodies(ch, "a")
        assert now == had, (now, had)
        ch.queue_declare("late", durable=True); ch.queue_bind("late", "rh", "")
        until(lambda: count(ch, "late"), 20)
        ch.basic_publish("js", "", b"1", pika.BasicProperties(headers={"yes": True}))
        ch.basic_publish("js", "", b"2")
        assert bodies(ch, "j") == ["1"]
        # without the plugins messages cannot go there, and what was kept is no longer
        code, out, err = B.tool("disable", *PLUGINS, script="rabbitmq-plugins")
        assert code == 0, (out, err)
        refused(c, 406, "unknown exchange type", lambda ch: ch.exchange_declare("n", "x-random"))
        def publish(ch):
            ch.confirm_delivery()
            ch.basic_publish("h", "1", b"")
        refused(c, 406, "Cannot route message through exchange 'h' in vhost '/': exchange type x-consistent-hash not found", publish)
        code, out, err = B.tool("list_exchanges", "--quiet")
        assert "x-consistent-hash" in out, out
        time.sleep(1.5)
        code, out, err = B.tool("enable", *PLUGINS, script="rabbitmq-plugins")
        assert code == 0, (out, err)
        ch.queue_declare("later", durable=True); ch.queue_bind("later", "rh", "")
        time.sleep(0.3)
        assert count(ch, "later") == 0, count(ch, "later")
        ch.basic_publish("h", "1", b"")
        c.close()
    finally:
        B.stop()


@alone
def in_a_cluster(log):
    with Cluster(conf="", plugins=PLUGINS) as cl:
        cs = [connect(n.port) for n in cl.nodes]
        chs = [c.channel() for c in cs]
        for ch in chs:
            ch.confirm_delivery()
        chs[0].exchange_declare("h", "x-consistent-hash", durable=True)
        chs[0].exchange_declare("rh", "x-recent-history", durable=True)
        chs[0].exchange_declare("lr", "x-local-random", durable=True)
        for i, ch in enumerate(chs):
            ch.queue_declare("q%d" % i, durable=True)
            ch.queue_bind("q%d" % i, "h", "1")
            ch.queue_declare("l%d" % i, durable=True)
            ch.queue_bind("l%d" % i, "lr", "")
        got = []
        for ch in chs:
            until(lambda: len([1 for i in range(3) if ch.queue_declare("q%d" % i, passive=True)]), 3)
            for k in range(60):
                ch.basic_publish("h", str(k), b"%d" % k)
            time.sleep(0.3)
            got.append([bodies(chs[i], "q%d" % i) for i in range(3)])
        assert got[0] == got[1] == got[2] and sum(map(len, got[0])) == 60, got
        for i, ch in enumerate(chs):
            for k in range(20):
                ch.basic_publish("lr", "", b"")
            assert [count(chs[j], "l%d" % j) for j in range(3)] == [20 if j == i else 0 for j in range(3)]
            chs[i].queue_purge("l%d" % i)
        for k in range(9):
            chs[k % 3].basic_publish("rh", "", b"%d" % k)
        for i, ch in enumerate(chs):
            ch.queue_declare("n%d" % i, durable=True)
            ch.queue_bind("n%d" % i, "rh", "")
            until(lambda: count(ch, "n%d" % i), 9)
        # a queue of another node
        chs[0].queue_declare("far", durable=True); time.sleep(0.2)
        chs[2].queue_bind("far", "rh", "")
        until(lambda: count(chs[0], "far"), 9)
        assert sorted(bodies(chs[0], "far")) == [str(k) for k in range(9)]


def main():
    global B
    want, logs = sys.argv[1], sys.argv[2]
    failed = 0
    def run(name, f):
        nonlocal failed
        t = time.time()
        try:
            f()
            print("ok   %s (%.1f s)" % (name, time.time() - t), flush=True)
        except Exception:
            failed += 1
            print("FAIL %s" % name, flush=True)
            traceback.print_exc()
    some = [t for t in TESTS if want in ("all", t.__name__)]
    if some:
        B = Broker(os.path.join(logs, "exchange_types.log"), plugins=PLUGINS)
        try:
            for t in some:
                run(t.__name__, t)
        finally:
            B.stop()
    for t in ALONE:
        if want in ("all", t.__name__):
            run(t.__name__, lambda: t(os.path.join(logs, t.__name__ + ".log")))
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)


main()
