#!/usr/bin/env python3
"""The cases of upstream's quorum_queue_SUITE that one node is enough for, as far as quorum.py and the other suites of the core
do not have them. Needs `pip install pika`; run tools/build.sh first. Usage: core_quorum.py all|<test>,… [LOGDIR]"""
import json, random, time
import pika
from pika.exceptions import ConnectionClosedByBroker, NackError
import core_queues as core
from amqp10_client import *
from broker import Broker
from core_channels import connect, listed, policy, unpolicy
from core_queues import CLASSIC, QUORUM, Queue, refused, tool, until

# (its own name: the clients of both protocols have a class of that name)
Reader = core.Consumer
TESTS = []


def test(f):
    TESTS.append((f, ""))
    return f


def quorum(name=None, **more): return Queue(QUORUM, name, x_queue_type="quorum", **{"x_" + k: v for k, v in more.items()})
def count(q): return q.ch.queue_declare(q.name, passive=True).method.message_count
def deaths(q): return (q.header.headers or {}).get("x-delivery-count")


def crashed(q, body, delivery_count):
    """A consumer that gets the message and goes away with it."""
    c = connect()
    ch = c.channel()
    m, p, b = until(lambda: (lambda g: g[0] and g)(ch.basic_get(q.name)), body)
    got = b.decode(), m.redelivered, (p.headers or {}).get("x-delivery-count")
    assert got == (body, delivery_count > 0, delivery_count or None), (m, p)
    c.close()


def modern():
    """An AMQP 1.0 connection and a session of it."""
    c = Client(core.B.port)
    return c, c.session()


def one_more(r, seconds=2.0):
    """The next message within that time, for which it gives credit."""
    r.flow(1)
    return r.get(timeout=seconds)


@test
def arguments_that_are_wrong(_):
    def text(name, args, code=406): return refused(code, lambda: core.C.channel().queue_declare(name, durable=True, arguments=args))
    assert text("a", dict(QUORUM, **{"x-queue-mode": "default"})) == \
        "PRECONDITION_FAILED - invalid arg 'x-queue-mode' for queue 'a' in vhost '/' of queue type rabbit_quorum_queue"
    assert text("a", {"x-queue-type": "fake-queue-type"}) == \
        "PRECONDITION_FAILED - invalid arg 'x-queue-type' for queue 'a' in vhost '/': \"unsupported queue type 'fake-queue-type'\""
    assert text("a", dict(QUORUM, **{"x-max-length": -5})) == \
        "PRECONDITION_FAILED - invalid arg 'x-max-length' for queue 'a' in vhost '/': {value_negative,-5}"
    text("a", dict(QUORUM, **{"x-consumer-timeout": -1}))
    text("a", dict(QUORUM, **{"x-consumer-disconnected-timeout": -1}))
    q = quorum()
    def reading(args): return refused(406, lambda: core.C.channel().basic_consume(q.name, lambda *_: None, arguments=args))
    assert reading({"x-stream-offset": "last"}) == \
        "PRECONDITION_FAILED - invalid arg 'x-stream-offset' for queue '%s' in vhost '/' of queue type rabbit_quorum_queue" % q.name
    assert reading({"x-priority": "important"}) == \
        "PRECONDITION_FAILED - invalid arg 'x-priority' for queue '%s' in vhost '/': \"expected integer, got longstr\"" % q.name
    reading({"x-consumer-timeout": -1}); reading({"x-consumer-timeout": "never"})


@test
def relaxed_checks_on_redeclaration(_):
    with Broker(None, config="quorum_queue.property_equivalence.relaxed_checks_on_redeclaration = true\n") as b:
        ch = connect(port=b.port).channel()
        def again(ch, **args): return ch.queue_declare("q", durable=True, arguments={k.replace("_", "-"): v for k, v in args.items()})
        again(ch, x_queue_type="quorum", x_expires=100000)
        again(ch, x_queue_type="classic", x_expires=100000)
        again(ch, x_queue_type="classic", x_expires=100000, x_max_priority=5)
        refused(406, again, ch, x_queue_type="classic", x_expires=100000, x_message_ttl=5)


@test
def a_long_name(_):
    tool("add_vhost", "long_name_vhost____________________________________")
    tool("set_permissions", "-p", "long_name_vhost____________________________________", "guest", ".*", ".*", ".*")
    c = connect("long_name_vhost____________________________________")
    q = Queue(QUORUM, "long_name" * 26, c.channel())
    q.publish("x"); q.get("x", ack=True)
    c.close()
    tool("delete_vhost", "long_name_vhost____________________________________")


@test
def quorum_by_default_of_the_node(_):
    with Broker(None, config="default_queue_type = quorum\n") as b:
        rc, out, err = b.tool("add_vhost", "v"); assert rc == 0, err
        rc, out, err = b.tool("set_permissions", "-p", "v", "guest", ".*", ".*", ".*"); assert rc == 0, err
        ch = connect("v", port=b.port).channel()
        ch.queue_declare("q", durable=True); ch.queue_declare("q", durable=True)
        ch.queue_declare("q", durable=True, arguments=QUORUM)
        ch.queue_declare("q", passive=True); ch.queue_declare("q", passive=True, arguments=QUORUM)
        ch.queue_declare("mine", durable=True, exclusive=True)
        ch.queue_declare("short", durable=True, auto_delete=True)
        rc, out, err = b.tool("list_queues", "-p", "v", "name", "type", "--formatter", "json")
        assert {q["name"]: q["type"] for q in json.loads(out)} == {"q": "quorum", "mine": "classic", "short": "classic"}, out


@test
def a_virtual_host_goes_with_its_queues(_):
    for _ in range(2):
        tool("add_vhost", "goes"); tool("set_permissions", "-p", "goes", "guest", ".*", ".*", ".*")
        c = connect("goes"); ch = c.channel(); ch.confirm_delivery()
        for i in range(5):
            assert ch.queue_declare("qq%d" % i, durable=True, arguments=QUORUM).method.message_count == 0
            ch.basic_publish("", "qq%d" % i, b"x")
        c.close()
        tool("delete_vhost", "goes")


@test
def no_prefetch_for_a_whole_channel(_):
    # (without the permission, which is the default, the limit is each consumer's own)
    with Broker(None, config="deprecated_features.permit.global_qos = true\n") as b:
        ch = connect(port=b.port).channel(); ch.basic_qos(prefetch_count=10, global_qos=True)
        ch.queue_declare("q", durable=True, arguments=QUORUM)
        try: ch.basic_consume("q", lambda *_: None)
        except ConnectionClosedByBroker as e: assert e.reply_code == 540 and "global qos" in e.reply_text, e
        else: raise AssertionError("it consumes")


@test
def delivery_count(_):
    q = quorum()
    q.publish("m")
    for n in None, 1, 2:
        t = q.get("m")
        assert deaths(q) == n and q.method.redelivered == (n is not None), (n, q.header.headers)
        q.reject(t, requeue=True)
    p = quorum(); r = Reader(p, p.ch)
    p.publish("m")
    for n in None, 1, 2:
        until(lambda: core.C.process_data_events(0) or r.came)
        m, h, b = r.came.pop(0)
        assert (h.headers or {}).get("x-delivery-count") == n and m.redelivered == (n is not None), (n, h.headers)
        if n != 2: p.reject(m.delivery_tag, requeue=True)
    p.ack(m.delivery_tag); p.has(0, 0, 0)


@test
def delivery_limits(_):
    q = quorum(delivery_limit=1); q.publish("a")
    crashed(q, "a", 0); crashed(q, "a", 1); q.has(0, 0, 0)
    never = quorum(delivery_limit=-1); never.publish("a")
    for i in range(25): crashed(never, "a", i)
    never.has(1, 1, 0)
    # twenty when nobody says anything
    plain = quorum(); plain.publish("a")
    for i in range(21): crashed(plain, "a", i)
    plain.has(0, 0, 0)
    many = quorum(delivery_limit=1); many.publish(*"abcde")
    for i in range(2):
        c = connect(); ch = c.channel()
        for x in "abcde": until(lambda: ch.basic_get(many.name)[0])
        c.close()
    many.has(0, 0, 0)
    letters = quorum("letters")
    dead = quorum(delivery_limit=1, dead_letter_exchange="", dead_letter_routing_key="letters"); dead.publish("a")
    crashed(dead, "a", 0); crashed(dead, "a", 1); dead.has(0, 0, 0)
    letters.get("a", ack=True)
    assert letters.died()[0]["reason"] == "delivery_limit"


@test
def delivery_limit_of_a_policy(_):
    def limit():
        return [x["effective_policy_definition"] for x in listed("queues", "name", "effective_policy_definition") if x["name"] == q.name][0]
    policy("limit", ".*", {"delivery-limit": 1})
    q = quorum(); q.publish("a")
    crashed(q, "a", 0); crashed(q, "a", 1); q.has(0, 0, 0)
    policy("limit", ".*", {"delivery-limit": 3})
    until(lambda: json.loads(json.dumps(limit())) != {"delivery-limit": 1}); time.sleep(0.3)
    q.publish("b")
    for i in range(4): crashed(q, "b", i)
    q.has(0, 0, 0)
    unpolicy("limit"); time.sleep(0.5)
    q.publish("c")
    for i in range(6): crashed(q, "c", i)
    q.has(1, 1, 0)


@test
def dead_letters_in_order(_):
    to = dict(dead_letter_exchange="", dead_letter_routing_key="dead letter queue")
    dlq = quorum("dead letter queue"); big = "x" * 1500
    q = quorum(overflow="drop-head", max_length_bytes=1000, **to)
    q.publish("m1", "m2", big)
    dlq.get("m1", "m2", big, ack=True)
    q = quorum(**to); q.publish("m1", "m2"); q.get("m1", "m2")
    q.nack(0, multiple=True)
    dlq.get("m1", "m2", ack=True)
    q = quorum(delivery_limit=0, **to); q.publish("m1", "m2")
    ch = core.C.channel(); r = Reader(q, ch); r.next("m1"); r.next("m2"); ch.close()
    dlq.get("m1", "m2", ack=True); q.has(0, 0, 0)
    # old ones only die when they are at the front
    q = quorum(**to); q.publish("m1"); q.publish("m2", "m3", expiration="1"); time.sleep(0.2)
    q.has(3, 3, 0)
    q.get("m1", ack=True)
    dlq.get("m2", "m3", ack=True); q.has(0, 0, 0)
    # the outcome "modified" of AMQP 1.0
    q = quorum(delivery_limit=0, **to); q.publish("m1", "m2")
    c, s = modern()
    r = s.receiver("/queues/" + q.name, 2); a, b = r.get(), r.get()
    s.send(DISPOSITION, [RECEIVER, UInt(a.id), UInt(b.id), True, D(MODIFIED, [True, False])])
    dlq.get("m1", "m2", ack=True); q.has(0, 0, 0)
    c.close()


@test
def a_dead_letter_policy(_):
    to = Queue(CLASSIC); q = quorum("dead.q")
    policy("dlx", "dead\\..*", {"dead-letter-exchange": "", "dead-letter-routing-key": to.name}); time.sleep(0.3)
    q.publish("a"); q.nack(q.get("a")); to.get("a", ack=True)
    unpolicy("dlx"); time.sleep(0.3)
    q.publish("b"); q.nack(q.get("b")); q.has(0, 0, 0); to.has(0, 0, 0)
    old = Queue(CLASSIC, x_dead_letter_exchange="", x_dead_letter_routing_key=q.name)
    old.publish("c"); old.nack(old.get("c")); q.get("c", ack=True)


@test
def policies_that_do_not_fit(_):
    policy("max-age", "invalid.*", {"max-age": "5s"})
    q = quorum("invalid.q")
    assert [x["policy"] for x in listed("queues", "name", "policy") if x["name"] == q.name] == [""]
    unpolicy("max-age")
    policy("late", "invalid.*", {"max-length": 3, "max-age": "5s"})
    time.sleep(0.2)
    assert [x["policy"] for x in listed("queues", "name", "policy") if x["name"] == q.name] == [""]
    unpolicy("late")


@test
def policies_change_the_limit(_):
    q = quorum("policy.q"); q.ch.confirm_delivery()
    def refused_now():
        try: q.publish("x")
        except NackError: return True
        return False
    for n in 10, 20, 30:
        policy("limit-%d" % n, "policy.*", {"max-length": n, "overflow": "reject-publish"}); time.sleep(0.5)
        # (one more than the limit, as the queue says so only once it is above it)
        for i in range(n + 1): q.publish("x")
        assert refused_now() and refused_now(), n
        q.ch.queue_purge(q.name)
        until(lambda: not refused_now()); q.ch.queue_purge(q.name)
        unpolicy("limit-%d" % n)
    policy("two", "policy.*", {"max-length": 2, "overflow": "reject-publish"}); time.sleep(0.5)
    q.publish("a"); q.publish("b"); q.publish("c"); assert refused_now()
    unpolicy("two"); until(lambda: not refused_now())


@test
def bytes_of_a_queue(_):
    q = quorum()
    def sizes():
        return [(x["message_bytes"], x["message_bytes_ready"], x["message_bytes_unacknowledged"])
                for x in listed("queues", "name", "message_bytes", "message_bytes_ready", "message_bytes_unacknowledged")
                if x["name"] == q.name][0]
    def become(*w): until(lambda: sizes() == w, lambda: (w, sizes()))
    q.publish("msg"); until(lambda: sizes()[0] > 0)
    n = sizes()[0]; become(n, n, 0)
    c = connect(); ch = c.channel(); m = ch.basic_get(q.name)[0]; become(n, 0, n)
    ch.basic_nack(m.delivery_tag, requeue=False); become(0, 0, 0)
    q.publish("msg"); until(lambda: ch.basic_get(q.name)[0]); become(n, 0, n)
    c.close(); become(n, n, 0)


@test
def limits_of_length(_):
    q = quorum(max_length=1); q.publish("msg1", "msg2")
    until(lambda: count(q) == 1); q.get("msg2", ack=True)


@test
def looking_into_it(_):
    q = quorum()
    def peek(name, at): return core.B.tool("peek", name, str(at), script="rabbitmq-queues")
    rc, out, err = peek(q.name, 1); assert rc != 0 and "position" in (out + err).lower(), (rc, out, err)
    q.publish("msg1", "msg11"); q.has(2, 2, 0)
    for i, b in (1, "msg1"), (2, "msg11"):
        rc, out, err = peek(q.name, i); assert rc == 0 and b in out, (out, err)
    rc, out, err = peek(q.name, 3); assert rc != 0, out
    for kind in "classic", "stream":
        n = Queue({"x-queue-type": kind}).name
        rc, out, err = peek(n, 1); assert rc != 0 and {"classic": "Cannot peek into a classic queue", "stream": "not_quorum_queue"}[kind] in out + err, (out, err)
        rc, out, err = core.B.tool("reclaim_quorum_memory", n, script="rabbitmq-queues"); assert rc != 0, (out, err)
    rc, out, err = core.B.tool("reclaim_quorum_memory", q.name, script="rabbitmq-queues"); assert rc == 0, (out, err)


@test
def message_ttl(_):
    q = quorum(message_ttl=500); r = Reader(q, q.ch)
    q.publish("a", "b")
    q.ack(r.next("a", False)); q.ack(r.next("b", False)); q.ch.basic_cancel(r.tag)
    q.publish("a", "b"); q.has(2, 2, 0); q.has(0, 0, 0)
    q = quorum("ttl.q"); policy("ttl", "ttl.*", {"message-ttl": 400}); time.sleep(0.3)
    q.publish("a", "b"); q.has(2, 2, 0); q.has(0, 0, 0)
    policy("ttl", "ttl.*", {"message-ttl": 300}); time.sleep(0.3)
    q.publish("a"); q.has(1, 1, 0); q.has(0, 0, 0); unpolicy("ttl")
    q = quorum(); q.ch.confirm_delivery()
    q.publish("a", delivery_mode=2, expiration="500"); q.has(1, 1, 0); q.has(0, 0, 0)
    # an old one behind one that stays is not delivered
    q = quorum(); q.publish("stays"); q.publish("old", expiration="100"); time.sleep(0.25)
    r = Reader(q, q.ch); q.ack(r.next("stays")); r.quiet(0.4)
    ch = core.C.channel()
    ch.basic_publish("", "", b"", pika.BasicProperties(expiration=str(10 * 365 * 24 * 60 * 60 * 1000 + 1)))
    assert refused(406, lambda: ch.queue_declare(q.name, passive=True)).startswith("PRECONDITION_FAILED - invalid expiration")


@test
def expires(_):
    policy("expires", "goes.*", {"expires": 100000})
    q = quorum("goes.q", expires=500)
    def gone():
        try: core.C.channel().queue_declare(q.name, passive=True); return ""
        except pika.exceptions.ChannelClosedByBroker as e: return e.reply_text
    # (to ask passively is to use it)
    time.sleep(1.5)
    assert gone() == "NOT_FOUND - no queue 'goes.q' in vhost '/'", gone()
    unpolicy("expires")


@test
def priorities_of_consumers(_):
    q = quorum(); q.ch.basic_qos(prefetch_count=2)
    low, high = Reader(q, q.ch), Reader(q, q.ch, arguments={"x-priority": 10})
    q.publish("1"); t = high.next("1")
    q.publish("2"); high.next("2")
    q.publish("3"); low.next("3")
    q.ack(t); q.publish("4"); high.next("4"); low.quiet()


@test
def canceling(_):
    q = quorum(); q.publish("a")
    r = Reader(q, q.ch); q.reject(r.next("a"), requeue=True)
    q.ch.basic_cancel(r.tag)
    until(lambda: (lambda m: (m.message_count, m.consumer_count) == (1, 0))(q.ch.queue_declare(q.name, passive=True).method))
    r = Reader(q, q.ch, consumer_tag="same"); t = r.next("a")
    assert q.ch.queue_declare(q.name, passive=True).method.consumer_count == 1
    q.ch.basic_cancel("same")
    # (it counts for as long as it has something)
    assert q.ch.queue_declare(q.name, passive=True).method.consumer_count == 1
    q.reject(t); q.has(0, 0, 0)
    assert q.ch.queue_declare(q.name, passive=True).method.consumer_count == 0
    q.publish("msg1"); r = Reader(q, q.ch, consumer_tag="same"); t = r.next("msg1"); q.ch.basic_cancel("same")
    r = Reader(q, q.ch, consumer_tag="same"); q.publish("msg2"); t = r.next("msg2")
    q.ack(t, multiple=True); q.has(0, 0, 0); q.ch.basic_cancel("same")


@test
def what_was_sent_comes(_):
    q = quorum(); q.ch.confirm_delivery()
    sent = [i.to_bytes(1000, "big") for i in range(1, 201)]
    q.publish(*sent); q.get(*sent, ack=True)
    q.publish("none"); q.publish("empty", headers={})
    q.get("none"); assert q.header.headers is None, q.header.headers
    t = q.get("empty"); assert q.header.headers == {}, q.header.headers
    q.ack(t, multiple=True); q.has(0, 0, 0)


@test
def priorities(_):
    """What has the highest priority goes first, and what has the same in the order in which it came."""
    for order in list(range(5, 11)) + list(range(5)), list(range(15)):
        q = quorum(); q.ch.confirm_delivery()
        for p in order: q.publish(str(p), priority=p)
        q.get(*map(str, sorted(order, reverse=True)), ack=True)
    q = quorum()
    for i in range(20): q.publish("%d.%d" % (i % 3, i), priority=i % 3)
    q.get(*["%d.%d" % (p, i) for p in (2, 1, 0) for i in range(p, 20, 3)], ack=True)


@test
def what_comes_back(_):
    n = 100
    for multiple in True, False:
        q = quorum(delivery_limit=3); q.publish(*map(str, range(1, n + 1)))
        r = Reader(q, q.ch); tags = [r.next(str(i), False) for i in range(1, n + 1)]
        if multiple:
            order = list(range(1, n + 1)); q.nack(tags[-1], multiple=True, requeue=True)
        else:
            order = random.sample(range(1, n + 1), n)
            for i in order: q.nack(tags[i - 1], requeue=True)
        for i in order: r.next(str(i), True)
        assert q.ch.queue_delete(q.name).method.message_count == 0


@test
def health_of_the_leaders(_):
    for v, names in ("vhost1", "123"), ("vhost2", "456"):
        tool("add_vhost", v); tool("set_permissions", "-p", v, "guest", ".*", ".*", ".*")
        c = connect(v)
        for n in names: c.channel().queue_declare("Q." + n, durable=True, arguments=QUORUM)
        c.close()
    for args in [".*", "--vhost", "vhost1"], ["Q.1", "--vhost", "vhost1"], ["Q.*", "--across-all-vhosts"], [".*", "--vhost", "vhost2"]:
        rc, out, err = core.B.tool("check_for_quorum_queues_without_an_elected_leader", *args, script="rabbitmq-diagnostics")
        assert rc == 0, (args, out, err)
    for v in "vhost1", "vhost2": tool("delete_vhost", v)


@test
def consumer_timeout_of_a_consumer(_):
    q = quorum(); q.ch.basic_qos(prefetch_count=2)
    r = Reader(q, q.ch, arguments={"x-consumer-timeout": 500})
    q.publish("a"); r.next("a")
    until(lambda: core.C.process_data_events(0) or r.canceled)
    until(lambda: q.ch.queue_declare(q.name, passive=True).method.consumer_count == 0)


@test
def delayed_retries(_):
    q = quorum(); q.publish("msg")
    q.nack(q.get("msg"), requeue=True); assert q.ch.basic_get(q.name, auto_ack=True)[0]
    q = quorum(delayed_retry_type="all", delayed_retry_min=700); q.publish("msg")
    q.nack(q.get("msg"), requeue=True); q.get(); start = time.time()
    q.get("msg", ack=True); assert 0.5 < time.time() - start < 1.2, time.time() - start
    # it counts towards the limit
    q = quorum(delayed_retry_type="all", delayed_retry_min=10000, max_length=2, overflow="reject-publish"); q.ch.confirm_delivery()
    q.publish("msg"); q.nack(q.get("msg"), requeue=True); q.publish("msg"); q.publish("msg")
    try: q.publish("msg")
    except NackError: pass
    else: raise AssertionError("taken")


@test
def delayed_retries_of_some(_):
    # which outcomes a queue puts off: those of a failed delivery, or the others
    for kind, at_once, late in ("failed", False, True), ("returned", True, False):
        q = quorum(delayed_retry_type=kind, delayed_retry_min=1500); q.publish("m1")
        c, s = modern()
        r = s.receiver("/queues/" + q.name, 1)
        r.settle(r.get(), D(MODIFIED, [at_once, False]))
        r.settle(one_more(r), D(MODIFIED, [late, False]))
        r.flow(1); assert not s.c.nothing(0.5, TRANSFER), kind
        assert r.get(timeout=3).body == b"m1"
        c.close()


@test
def later_and_later(_):
    q = quorum(delayed_retry_type="all", delayed_retry_min=500, delayed_retry_max=1250); q.publish("m1")
    c, s = modern()
    r = s.receiver("/queues/" + q.name, 1); m = r.get()
    for low, high in (0.45, 0.9), (0.95, 1.4), (1.2, 1.6):
        start = time.time()
        r.settle(m, D(MODIFIED, [True, False])); m = one_more(r, 4)
        assert low <= time.time() - start <= high, (low, high, time.time() - start)
    c.close()


@test
def the_time_to_deliver(_):
    at = lambda s: Timestamp(int((time.time() + s) * 1000))
    LATER = "x-opt-delivery-time"
    q = quorum(); q.publish("m1")
    c, s = modern()
    r = s.receiver("/queues/" + q.name, 1)
    r.settle(r.get(), D(MODIFIED, [False, False, {Sym(LATER): at(1)}]))
    r.flow(1); assert not s.c.nothing(0.4, TRANSFER)
    m = r.get(timeout=2); r.settle(m, D(ACCEPTED, []))
    # when it is published, too
    l = s.sender("/queues/" + q.name)
    assert l.go("", message=message("m2", annotations={Sym(LATER): at(1.2)})).descriptor == ACCEPTED
    r.flow(1); assert not s.c.nothing(0.6, TRANSFER)
    assert r.get(timeout=2).body == b"m2"
    c.close()
    q = quorum(); q.publish("msg", headers={LATER: int((time.time() + 1) * 1000)}, delivery_mode=2)
    q.get(); start = time.time(); q.get("msg", ack=True); assert time.time() - start > 0.6
    # those that wait are the ones that a limit drops when there are no others
    q = quorum(max_length=1, overflow="drop-head"); later = {LATER: int((time.time() + 3600) * 1000)}
    q.publish("a", "b", "c", headers=later); q.get()
    until(lambda: q.counts()[0] <= 2, q.counts)


# ---- rabbit_fifo_dlx_integration_SUITE: dead letters that leave the queue only when they have arrived

class Source(Queue):
    """A queue whose messages die at once, and what has been counted since it is there."""
    def __init__(self, **more):
        more = {k: v for k, v in dict(dict(dead_letter_exchange="", dead_letter_strategy="at-least-once",
                                           overflow="reject-publish"), **more).items() if v is not None}
        super().__init__(QUORUM, **{"x_" + k: v for k, v in more.items()})
        self.start = self._now()

    def _now(self): return [core.counted(w, "at_least_once") for w in ("expired", "confirmed")]
    def news(self): return [b - a for a, b in zip(self.start, self._now())]
    def die(self, *bodies): self.publish(*bodies, expiration="0")

    def stays(self, n, expired, confirmed):
        """So many are still there, and it stays so."""
        until(lambda: self.counts()[0] == n, self.counts)
        time.sleep(1)
        assert self.counts()[0] == n and self.news() == [expired, confirmed], (self.counts(), self.news())

    def done(self, n):
        until(lambda: self.counts()[0] == 0 and self.news() == [n, n], lambda: (self.counts(), self.news()), 20)


@test
def letters_that_nobody_takes(_):
    for what in ("no binding", "no exchange", "queue gone", "itself"):
        x = "dlx " + what
        q = Source(dead_letter_exchange="" if what == "itself" else x, dead_letter_routing_key=None if what == "itself" else "k1")
        ch, n = q.ch, 0
        if what in ("no binding", "queue gone"): ch.exchange_declare(x)
        if what == "queue gone":
            to = quorum(name="to " + what); ch.queue_bind(to.name, x, "k1")
            q.die("m1"); to.get("m1", ack=True); q.done(1); n = 1
            ch.queue_delete(to.name)
        q.die("m2")
        q.stays(1, n + 1, n)
        if what == "no exchange": ch.exchange_declare(x)
        to = Queue(CLASSIC, name="to " + what)
        if what == "itself": policy("dlk", "^%s$" % q.name, {"dead-letter-routing-key": to.name})
        else: ch.queue_bind(to.name, x, "k1")
        q.done(n + 1)
        to.get("m2", ack=True); assert to.header.expiration is None
        if what == "itself": unpolicy("dlk")


@test
def letters_beyond_what_is_under_way(_):
    q = Source(dead_letter_exchange="dlx many", dead_letter_routing_key="k1")
    q.ch.exchange_declare("dlx many")
    q.die(*["12"] * 10)
    q.stays(10, 10, 0)
    to = Queue(CLASSIC); q.ch.queue_bind(to.name, "dlx many", "k1")
    q.done(10)
    to.get(*["12"] * 10, ack=True)


@test
def another_strategy(_):
    q = Source(dead_letter_exchange="nowhere", dead_letter_strategy=None)
    policy("dls", "^%s$" % q.name, {"dead-letter-strategy": "at-least-once"})
    q.die(*"mmmmm")
    q.stays(5, 5, 0)
    policy("dls", "^%s$" % q.name, {"dead-letter-strategy": "at-most-once"})
    until(lambda: q.counts()[0] == 0, q.counts)
    unpolicy("dls")
    assert q.news() == [5, 0], q.news()
    # with drop-head there is no such thing
    q = Source(dead_letter_exchange="nowhere", overflow="drop-head")
    q.die("m"); until(lambda: q.counts()[0] == 0, q.counts); assert q.news() == [0, 0], q.news()


@test
def letters_count_for_the_limits_of_their_queue(_):
    for limit in ({"max_length": 1}, {"max_length_bytes": 4}):
        policy("dlk", "^limited", {"dead-letter-routing-key": "fake"})
        args = dict(QUORUM, **{"x-dead-letter-exchange": "", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
                               "x-message-ttl": 0}, **{"x-" + k.replace("_", "-"): v for k, v in limit.items()})
        q, to = Queue(args, name="limited " + list(limit)[0]), Queue(CLASSIC)
        q.ch.confirm_delivery()
        q.publish("m", "m")
        until(lambda: q.counts()[0] == 2, q.counts)
        try: q.publish("m")
        except NackError: pass
        else: raise AssertionError("it took a third one")
        policy("dlk", "^limited", {"dead-letter-routing-key": to.name})
        until(lambda: q.counts()[0] == 0, q.counts, 20)
        q.publish("m")
        to.get("m", "m", "m", ack=True)
        unpolicy("dlk")


@test
def letters_to_a_queue_that_is_full(_):
    to = quorum(overflow="reject-publish", max_length=1)
    q = Source(dead_letter_routing_key=to.name)
    for i in "1234": q.publish(i, expiration=i)
    for i in "1234": assert until(lambda: to.ch.basic_get(to.name, auto_ack=True)[2], i, 30) == i.encode()
    q.done(4)
    to = Queue(CLASSIC, x_overflow="reject-publish", x_max_length=1)
    q = Source(dead_letter_routing_key=to.name)
    q.die("m", "m")
    q.stays(1, 2, 1)
    to.get("m", ack=True); q.done(2); to.get("m", ack=True)


@test
def letters_to_a_queue_that_comes_and_goes(_):
    q = Source(dead_letter_routing_key="comes and goes", message_ttl=1)
    to = quorum(name="comes and goes")
    q.publish(*["msg"] * 100); time.sleep(random.random() / 20)
    q.ch.queue_delete(to.name)
    q.publish(*["msg"] * 100); time.sleep(random.random() / 5)
    to = quorum(name="comes and goes")
    q.publish(*["msg"] * 100)
    until(lambda: to.counts()[0] >= 200, to.counts, 20)
    q.done(300)


if __name__ == "__main__": core.run(TESTS, "core_quorum", advanced=core.LETTERS)
