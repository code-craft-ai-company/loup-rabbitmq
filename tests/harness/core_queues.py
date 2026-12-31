#!/usr/bin/env python3
"""The cases of upstream's suites of the core about queues, by AMQP 0-9-1: queue_parallel, dead_lettering, single_active_consumer,
queue_length_limits. Needs `pip install pika`; run tools/build.sh first.
Usage: core_queues.py all|<test>[:<kind>],… [LOGDIR]"""
import json, os, re, sys, time, traceback, urllib.request
import pika
from pika.exceptions import ChannelClosedByBroker
from broker import Broker
from ports import free_port

METRICS = free_port()
B, C, TESTS = None, None, []
LETTERS = "[{rabbit, [{dead_letter_worker_publisher_confirm_timeout, 2000}, {dead_letter_worker_consumer_prefetch, 2}]}]."
CLASSIC, QUORUM = {"x-queue-type": "classic"}, {"x-queue-type": "quorum"}
AT_LEAST_ONCE = {"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish"}
KINDS = {"classic": CLASSIC, "quorum": QUORUM, "at_least_once": AT_LEAST_ONCE}


def test(*kinds):
    def add(f):
        TESTS.extend((f, k) for k in kinds or [""])
        return f
    return add


both, dead = test("classic", "quorum"), test("classic", "quorum", "at_least_once")


def until(f, what="", seconds=10):
    end = time.time() + seconds
    while True:
        got = f()
        if got: return got
        if time.time() > end: raise AssertionError("not in time: " + str(what() if callable(what) else what))
        time.sleep(0.02)


def tool(*args):
    rc, out, err = B.tool(*args)
    assert rc == 0, (args, out, err)
    return out


def counted(what, kind="classic"):
    """How many messages were dead-lettered for a reason, or were confirmed."""
    with urllib.request.urlopen("http://127.0.0.1:%d/metrics" % METRICS) as r: text = r.read().decode()
    t = "rabbit_classic_queue" if kind == "classic" else "rabbit_quorum_queue"
    s = "at_least_once" if kind == "at_least_once" else "at_most_once" if what != "none" else "disabled"
    for line in text.splitlines():
        if line.startswith("rabbitmq_global_messages_dead_lettered_%s_total{" % what) and t in line and s in line:
            return int(float(line.split()[-1]))
    return 0


class Queue:
    """A queue of a test and a channel, on which everything is done."""
    last = 0

    def __init__(self, args=None, name=None, channel=None, **more):
        Queue.last += 1
        self.name = name or "q%d" % Queue.last
        self.ch = channel or C.channel()
        self.args = dict(args or {}, **{k.replace("_", "-"): v for k, v in more.items()})
        self.ch.queue_declare(self.name, durable=True, arguments=self.args)
        self.tags = {}

    def publish(self, *bodies, exchange="", key=None, **props):
        for b in bodies:
            self.ch.basic_publish(exchange, self.name if key is None else key, b.encode() if isinstance(b, str) else b, pika.BasicProperties(**props))

    def get(self, *bodies, ack=False):
        """Takes these, and says their tags; without any: that there is none."""
        tags = []
        for b in bodies:
            got = until(lambda: (lambda g: g[0] and g)(self.ch.basic_get(self.name, auto_ack=ack)), b)
            assert got[2] == (b.encode() if isinstance(b, str) else b), (got[2][:50], b[:50])
            self.header, self.method = got[1], got[0]
            tags.append(got[0].delivery_tag)
        if not bodies:
            got = self.ch.basic_get(self.name)
            assert got[0] is None, got
        return tags[-1] if tags else None

    def counts(self):
        out = tool("list_queues", "name", "messages", "messages_ready", "messages_unacknowledged", "--formatter", "json")
        for q in json.loads(out[out.index("["):]):
            if q["name"] == self.name: return q["messages"], q["messages_ready"], q["messages_unacknowledged"]

    def has(self, *wanted):
        try: C.process_data_events(0)
        except ChannelClosedByBroker: pass   # (another one, of which the test knows)
        until(lambda: self.counts() == wanted, lambda: (self.name, wanted, self.counts()))

    def nack(self, tag, multiple=False, requeue=False): self.ch.basic_nack(tag, multiple, requeue)
    def reject(self, tag, requeue=False): self.ch.basic_reject(tag, requeue)
    def ack(self, tag, multiple=False): self.ch.basic_ack(tag, multiple)
    def died(self): return (self.header.headers or {}).get("x-death")


class Consumer:
    def __init__(self, q, ch=None, **how):
        self.ch, self.came, self.canceled = ch or q.ch, [], False
        self.ch.add_on_cancel_callback(lambda *_: setattr(self, "canceled", True))
        self.tag = self.ch.basic_consume(q.name, lambda c, m, p, b: self.came.append((m, p, b.decode())), **how)

    def next(self, body=None, redelivered=None):
        until(lambda: C.process_data_events(0) or self.came, body or "a message")
        m, p, b = self.came.pop(0)
        if body is not None: assert b == body, (b, body)
        if redelivered is not None: assert m.redelivered == redelivered
        return m.delivery_tag

    def quiet(self, seconds=0.2):
        C.process_data_events(seconds)
        assert not self.came, self.came


def refused(code, f, *args, **kw):
    try: f(*args, **kw)
    except ChannelClosedByBroker as e:
        assert e.reply_code == code, e
        return e.reply_text
    raise AssertionError("not refused with %d" % code)


# ---- queue_parallel_SUITE

@both
def gets_and_acknowledgements(k):
    q = Queue(KINDS[k])
    q.get()
    q.publish("msg1"); q.has(1, 1, 0)
    q.get("msg1"); q.has(1, 0, 1)
    q.ch.close(); q.has(1, 1, 0)
    q.ch = C.channel()
    q.get("msg1", ack=True); q.has(0, 0, 0)
    q.publish("1", "2", "3"); q.has(3, 3, 0)
    last = q.get("1", "2", "3"); q.has(3, 0, 3)
    q.ack(last, True); q.has(0, 0, 0)
    q.publish("1", "2")
    a = q.get("1"); q.has(2, 1, 1)
    q.nack(a, requeue=True); q.has(2, 2, 0)
    q.nack(q.get("1", "2"), True, True); q.has(2, 2, 0)
    q.nack(q.get("1", "2"), True, False); q.has(0, 0, 0)


@both
def deliveries(k):
    q = Queue(KINDS[k])
    q.ch.basic_qos(prefetch_count=10)
    q.publish("1", "2", "3"); q.has(3, 3, 0)
    c = Consumer(q)
    one = [x for x in json.loads(tool("list_consumers", "queue_name", "ack_required", "prefetch_count", "arguments", "-q", "--formatter",
        "json"))
        if x["queue_name"] == q.name]
    assert one == [{"queue_name": q.name, "ack_required": True, "prefetch_count": 10, "arguments": {}}], one
    c.next("1", False); c.next("2", False)
    t = c.next("3", False); q.has(3, 0, 3)
    q.nack(t, True, True)
    c.next("1", True); c.next("2", True)
    t = c.next("3", True); q.has(3, 0, 3)
    q.ack(t, True); q.has(0, 0, 0)
    q.publish("a")
    q.nack(c.next("a", False)); q.has(0, 0, 0)
    q.publish("b")
    t = c.next("b"); q.has(1, 0, 1)
    q.ch.basic_cancel(c.tag)
    q.has(1, 0, 1)
    until(lambda: q.name not in tool("list_consumers", "queue_name"), "the consumer is gone")
    q.publish("c", "d"); q.has(3, 2, 1)
    q.ack(t); q.has(2, 2, 0)
    c = Consumer(q, auto_ack=True)
    c.next("c"); c.next("d"); q.has(0, 0, 0)


@both
def purges_and_recovery(k):
    q = Queue(KINDS[k])
    q.publish("1", "2"); q.has(2, 2, 0)
    t = q.get("1")
    assert q.ch.queue_purge(q.name).method.message_count == 1
    q.has(1, 0, 1)
    q.ch.basic_recover(True); q.has(1, 1, 0)
    assert q.ch.queue_purge(q.name).method.message_count == 1
    q.has(0, 0, 0)


@both
def a_cc_header_that_is_no_list(k):
    q = Queue(KINDS[k])
    q.publish("foo", headers={"CC": 99})
    text = refused(406, q.ch.queue_declare, q.name, passive=True)
    assert "invalid" in text.lower() or "unexpected" in text.lower(), text


# ---- dead_lettering_SUITE

def dead_letters(kind, key=True, **more):
    """A queue, and one that gets what dies there."""
    ch = C.channel()
    ch.exchange_declare("dlx-%d" % Queue.last)
    x = "dlx-%d" % Queue.last
    to = Queue(CLASSIC, channel=ch)
    if key: more["x_dead_letter_routing_key"] = to.name
    q = Queue(KINDS[kind], channel=ch, x_dead_letter_exchange=x, **more)
    q.x = x
    if key: ch.queue_bind(to.name, x, to.name)
    if kind == "at_least_once": time.sleep(0.2)
    return q, to


@dead
def what_is_rejected_dies(k):
    was = counted("rejected", k)
    q, to = dead_letters(k)
    q.publish("1", "2", "3"); q.has(3, 3, 0)
    tags = [q.get(b) for b in ["1", "2", "3"]]
    q.nack(tags[0]); to.has(1, 1, 0)
    q.get()
    q.nack(tags[1]); q.nack(tags[2])
    to.has(3, 3, 0)
    to.get("1", "2", "3", ack=True)
    q.publish("4", "5", "6")
    q.nack(q.get("4", "5", "6"), True); to.has(3, 3, 0)
    to.get("4", "5", "6", ack=True); to.get(); q.get()
    q.publish("7", "8")
    q.reject(q.get("7")); to.has(1, 1, 0)
    to.get("7", ack=True); q.get("8", ack=True); q.has(0, 0, 0)
    until(lambda: counted("rejected", k) == was + 7, "seven are counted")


@dead
def what_goes_back_does_not_die(k):
    was = counted("rejected", k)
    q, to = dead_letters(k)
    q.publish("1", "2", "3"); q.has(3, 3, 0)
    last = q.get("1", "2", "3"); q.get()
    q.nack(last, False, True); q.has(3, 1, 2)
    last = q.get("3")
    q.nack(last, True, True); q.has(3, 3, 0)
    q.reject(q.get("1"), True); q.has(3, 3, 0)
    # (a quorum queue gives what came back in the order in which it did)
    q.get(*("231" if k == "quorum" or k == "at_least_once" else "123")); q.get(); to.get()
    assert counted("rejected", k) == was


@dead
def it_dies_only_when_it_does_not_go_back(k):
    q, to = dead_letters(k, x_delivery_limit=50) if k != "classic" else dead_letters(k)
    q.publish("1", "2", "3"); q.has(3, 3, 0)
    a = q.get("1", "2")
    q.get("3")
    q.nack(a, True, True); q.has(3, 2, 1)
    q.nack(q.get("1", "2"), True); to.has(3, 3, 0)
    to.get("3", "1", "2"); to.get(); q.get()
    # the same with consumers
    q, to = dead_letters(k)
    q.publish("1", "2", "3")
    a, b = Consumer(q), Consumer(to)
    a.next("1")
    two = a.next("2")
    a.next("3")
    q.nack(two, True, True)
    a.next("1")
    q.nack(a.next("2"), True)
    b.next("3"); b.next("1")
    last = b.next("2"); to.has(3, 0, 3)
    q.ack(last, True)
    q.has(0, 0, 0); to.has(0, 0, 0)


@dead
def many_that_die(k):
    q, to = dead_letters(k)
    all_ = [str(i) for i in range(100)]
    q.publish(*all_)
    c = Consumer(q)
    for b in all_: q.reject(c.next(b))
    to.has(100, 100, 0)
    to.get(*all_)


@dead
def around_and_back(k):
    names = ["round-%s-%d" % (k, i) for i in range(3)]
    qs = [Queue(KINDS[k], names[i], x_dead_letter_exchange="", x_dead_letter_routing_key=names[(i + 1) % 3],
        **({"x_message_ttl": 5} if i else {})) for i in range(3)]
    q = qs[0]
    q.publish("msg"); q.has(1, 1, 0)
    for _ in range(2):
        q.reject(q.get("msg"))
        q.has(1, 1, 0)
    # one that nobody refuses goes around once
    a = Queue(KINDS[k], x_message_ttl=1, x_dead_letter_exchange="")
    a.publish("1", "2")
    a.has(*((2, 0, 0) if k == "at_least_once" else (0, 0, 0)))
    a.get()
    b = Queue(KINDS[k], x_dead_letter_exchange="")
    b.publish("1")
    for n in [None, 1, 2]:
        b.has(1, 1, 0)
        t = b.get("1")
        assert n is None and not b.died() or b.died()[0]["count"] == n, b.header
        b.nack(t)


@dead
def what_gets_old_dies(k):
    was = counted("expired", k)
    q, to = dead_letters(k, x_message_ttl=1)
    q.publish("1"); to.has(1, 1, 0)
    q.get(); to.get("1")
    d, = to.died()
    assert d["reason"] == "expired" and "original-expiration" not in d, d
    until(lambda: counted("expired", k) == was + 1)
    q, to = dead_letters(k)
    q.publish("1", expiration="1")
    q.publish("2"); to.has(1, 1, 0)
    to.get("1")
    d, = to.died()
    assert d["reason"] == "expired" and d["original-expiration"] == "1", d
    assert to.header.expiration is None


@both
def what_has_no_room_dies(k):
    was = counted("maxlen", k)
    q, to = dead_letters(k, x_max_length=1)
    q.publish("1", "2", "3"); q.has(1, 1, 0)
    q.get("3"); q.get()
    to.has(2, 2, 0)
    to.get("1")
    assert to.died()[0]["reason"] == "maxlen"
    to.get("2"); to.get()
    until(lambda: counted("maxlen", k) == was + 2)
    q = Queue(KINDS[k], x_max_length=1, x_dead_letter_exchange="")
    q.publish("1", "2"); q.has(1, 1, 0)
    q.get("2", ack=True); q.has(0, 0, 0)


@test("classic")
def the_newest_die(k):
    q, to = dead_letters(k, x_max_length=1, x_overflow="reject-publish-dlx")
    q.publish("1", "2", "3"); q.has(1, 1, 0)
    q.get("1"); q.get()
    to.has(2, 2, 0)
    to.get("2", "3")


@dead
def without_an_exchange_or_a_way(k):
    q, to = dead_letters(k)
    q.ch.exchange_delete(q.x)
    q.publish("1")
    q.reject(q.get("1"))
    q.has(*((1, 0, 0) if k == "at_least_once" else (0, 0, 0)))
    to.get()
    q.ch.exchange_declare(q.x)
    q.ch.queue_bind(to.name, q.x, to.name)
    q.publish("2")
    q.reject(q.get("2"))
    if k == "at_least_once":
        to.has(2, 2, 0)
        assert {to.ch.basic_get(to.name)[2] for _ in range(2)} == {b"1", b"2"}
    else:
        to.has(1, 1, 0)
        to.get("2")
    # by its own key
    q, to = dead_letters(k, key=False)
    q.publish("1")
    q.nack(q.get("1"))
    q.has(*((1, 0, 0) if k == "at_least_once" else (0, 0, 0)))
    was = counted("confirmed", k)
    q.ch.queue_bind(to.name, q.x, q.name)
    q.publish("2")
    q.nack(q.get("2"))
    if k == "at_least_once":
        to.has(2, 2, 0)
        assert {to.ch.basic_get(to.name)[2] for _ in range(2)} == {b"1", b"2"}
        until(lambda: counted("confirmed", k) == was + 2)
    else:
        to.has(1, 1, 0)
        to.get("2")
    q.get()


@dead
def the_other_keys(k):
    for name in ["CC", "BCC"]:
        q, to = dead_letters(k, key=False)
        q.ch.queue_bind(to.name, q.x, to.name)
        q.publish("1")
        q.publish("2", headers={name: [to.name]}); q.has(2, 2, 0)
        last = q.get("1", "2")
        assert not q.died()
        to.get("2")
        assert not to.died()
        q.nack(last, True)
        until(lambda: to.counts()[0] == 2, to.counts)
        to.get("2")
        assert to.died() and "BCC" not in to.header.headers
        if name == "CC": assert to.header.headers["CC"] == [to.name]
        to.get()
    q, to = dead_letters(k)
    q.publish("1", headers={"CC": ["cc 1", "cc 2"], "BCC": ["bcc 1", "bcc 2"]})
    q.nack(q.get("1")); to.has(1, 1, 0)
    to.get("1")
    assert sorted(to.died()[0]["routing-keys"]) == ["cc 1", "cc 2", q.name], to.died()
    assert "BCC" not in to.header.headers and to.header.headers["CC"] == ["cc 1", "cc 2"], to.header.headers
    # with a key of the queue's own
    q, to = dead_letters(k)
    q.ch.queue_bind(to.name, q.x, q.name)
    q.publish("1", headers={"CC": [to.name]})
    to.get("1")
    q.nack(q.get("1")); to.has(2, 1, 1)
    to.get("1")
    assert to.died(), to.header.headers


@dead
def what_is_told_of_a_death(k):
    q, to = dead_letters(k)
    q.publish("1")
    q.nack(q.get("1"))
    to.get("1")
    d, = to.died()
    assert (d["queue"], d["reason"], d["exchange"], d["count"], d["routing-keys"]) == (q.name, "rejected", "", 1, [q.name]), d
    assert "time" in d
    # one after the other
    c = Queue(KINDS[k])
    b = Queue(KINDS[k], x_dead_letter_exchange="", x_dead_letter_routing_key=c.name)
    a = Queue(KINDS[k], x_dead_letter_exchange="", x_dead_letter_routing_key=b.name)
    a.publish("1")
    a.nack(a.get("1")); b.has(1, 1, 0)
    t = b.get("1")
    assert [d["queue"] for d in b.died()] == [a.name]
    b.nack(t); c.has(1, 1, 0)
    c.get("1")
    assert [d["queue"] for d in c.died()] == [b.name, a.name]
    h = c.header.headers
    assert (h["x-first-death-queue"], h["x-first-death-reason"], h["x-first-death-exchange"]) == (a.name, "rejected", "")
    assert (h["x-last-death-queue"], h["x-last-death-reason"], h["x-last-death-exchange"]) == (b.name, "rejected", "")
    # headers that a client sends again are no history
    a.ch.queue_delete(a.name)
    a = Queue(KINDS[k], a.name, x_dead_letter_exchange="", x_dead_letter_routing_key=c.name, x_message_ttl=1)
    time.sleep(0.2)
    a.publish("2", headers=h); until(lambda: c.counts()[1] == 1)
    c.get("2")
    assert [d["reason"] for d in c.died()] == ["expired"], c.died()


@dead
def the_first_death_shows_the_way(k):
    ch = C.channel()
    x = "deaths-" + k
    ch.exchange_declare(x, "headers")
    one, two = [Queue(KINDS[k], channel=ch, x_dead_letter_exchange=x) for _ in range(2)]
    old, refuse = Queue(CLASSIC, channel=ch), Queue(CLASSIC, channel=ch)
    ch.queue_bind(old.name, x, "", {"x-match": "all-with-x", "x-first-death-reason": "expired", "x-first-death-queue": one.name})
    ch.queue_bind(refuse.name, x, "", {"x-match": "any-with-x", "x-first-death-reason": "rejected"})
    if k == "at_least_once": time.sleep(0.2)
    one.publish("1", expiration="0"); old.has(1, 1, 0)
    old.get("1", ack=True); one.has(0, 0, 0)
    two.publish("2", expiration="0")
    time.sleep(0.3)
    old.get()
    two.publish("3")
    two.has(*((2, 1, 0) if k == "at_least_once" else (1, 1, 0)))
    two.reject(two.get("3")); refuse.has(1, 1, 0)
    refuse.get("3", ack=True); refuse.get()
    ch.queue_delete(two.name)


@dead
def policies_say_where(k):
    args = {a: v for a, v in KINDS[k].items() if a == "x-queue-type"}
    ch = C.channel()
    x = "by-policy-" + k
    ch.exchange_declare(x)
    q, to = Queue(args, "from-" + k, ch), Queue(CLASSIC, channel=ch)
    ch.queue_bind(to.name, x, to.name)
    q.publish("1", "2")
    a, b = q.get("1"), q.get("2")
    q.nack(a); q.has(1, 0, 1)
    policy = {"dead-letter-exchange": x, "dead-letter-routing-key": to.name}
    if k == "at_least_once": policy.update({"dead-letter-strategy": "at-least-once", "overflow": "reject-publish"})
    tool("set_policy", "dlx", "^from-", json.dumps(policy), "--apply-to", "queues")
    time.sleep(0.3)
    q.nack(b); q.has(0, 0, 0)
    to.has(1, 1, 0); to.get("2", ack=True)
    # the queue's own word goes before that
    policy.update({"dead-letter-exchange": "", "dead-letter-routing-key": "nowhere"})
    tool("set_policy", "dlx", "^", json.dumps(policy), "--apply-to", "queues")
    q, to = dead_letters(k)
    q.publish("1")
    q.nack(q.get("1")); to.has(1, 1, 0)
    tool("clear_policy", "dlx")


@both
def deaths_without_a_place_are_counted(k):
    t = "rabbit_%s_queue" % k
    def disabled(what):
        with urllib.request.urlopen("http://127.0.0.1:%d/metrics" % METRICS) as r: text = r.read().decode()
        m = re.search(r'dead_lettered_%s_total\{queue_type="%s",dead_letter_strategy="disabled"\} (\d+)' % (what, t), text)
        assert m, [x for x in text.splitlines() if "dead_lettered_" + what in x]
        return int(m[1])
    was = {w: disabled(w) for w in ["maxlen", "rejected", "expired"]}
    Queue(KINDS[k], x_max_length=1, x_overflow="drop-head").publish(*map(str, range(1000)))
    until(lambda: disabled("maxlen") == was["maxlen"] + 999)
    q = Queue(KINDS[k])
    q.publish(*map(str, range(1000)))
    q.nack(q.get(*map(str, range(1000))), True)
    until(lambda: disabled("rejected") == was["rejected"] + 1000)
    Queue(KINDS[k], x_message_ttl=0).publish(*map(str, range(1000)))
    until(lambda: disabled("expired") == was["expired"] + 1000)
    q.publish(*map(str, range(1000)), expiration="0")
    until(lambda: disabled("expired") == was["expired"] + 2000)


@test()
def into_a_stream(_):
    ch = C.channel()
    s = Queue({"x-queue-type": "stream"}, channel=ch)
    two = Queue(QUORUM, channel=ch, x_message_ttl=500, x_dead_letter_exchange="", x_dead_letter_routing_key=s.name)
    one = Queue(CLASSIC, channel=ch, x_dead_letter_exchange="", x_dead_letter_routing_key=two.name)
    one.publish("mine", expiration="0", headers={"CC": ["cc 1", "cc 2"], "BCC": ["bcc 1", "bcc 2"]})
    ch.basic_qos(prefetch_count=1)
    c = Consumer(s, arguments={"x-stream-offset": "first"})
    until(lambda: C.process_data_events(0) or c.came)
    m, p, b = c.came.pop()
    h = p.headers
    assert (h["x-first-death-queue"], h["x-first-death-reason"], h["x-last-death-queue"], h["x-last-death-reason"]) == (
        one.name, "expired", two.name, "expired")
    second, first = h["x-death"]
    assert (first["queue"], first["reason"], first["count"], first["routing-keys"], first["original-expiration"]) == (
        one.name, "expired", 1, [one.name, "cc 1", "cc 2"], "0"), first
    assert (second["queue"], second["routing-keys"]) == (two.name, [two.name]) and "original-expiration" not in second, second


# ---- single_active_consumer_SUITE

@both
def one_active_consumer(k):
    q = Queue(KINDS[k], x_single_active_consumer=True)
    c = [Consumer(q, auto_ack=True) for _ in range(3)]
    q.publish("1", "2")
    c[0].next("1"); c[0].next("2")
    c[1].quiet(); assert not c[2].came
    q.ch.basic_cancel(c[0].tag)
    q.publish("3"); c[1].next("3")
    q.ch.basic_cancel(c[1].tag)
    q.publish("4"); c[2].next("4")
    if k == "quorum": refused(405, q.ch.basic_get, q.name)
    else: refused(403, q.ch.basic_consume, q.name, lambda *_: None, exclusive=True)


@both
def one_active_consumer_that_acknowledges(k):
    q = Queue(KINDS[k], x_single_active_consumer=True)
    q.ch.basic_qos(prefetch_count=1)
    a, b = Consumer(q), Consumer(q)
    q.publish("1", "2")
    t = a.next("1")
    q.ch.basic_cancel(a.tag)
    if k == "quorum": b.quiet()
    q.ack(t)
    b.next("2")
    q = Queue(KINDS[k], x_single_active_consumer=True)
    c = [Consumer(q) for _ in range(3)]
    q.publish("1", "2")
    t1, t2 = c[0].next("1"), c[0].next("2"); q.has(2, 0, 2)
    q.ch.basic_cancel(c[0].tag); q.has(2, 0, 2)
    q.publish("3", "4"); q.has(4, 0, 4)
    q.ack(t1); q.ack(t2); q.has(2, 0, 2)


@both
def one_active_consumer_whose_channel_closes(k):
    q = Queue(KINDS[k], x_single_active_consumer=True)
    c = [Consumer(q, C.channel(), auto_ack=True) for _ in range(3)]
    for i, one in enumerate(c):
        q.publish("m%d" % i)
        one.next("m%d" % i)
        one.ch.close()


# ---- queue_length_limits_SUITE

LIMITS = [({"x_max_length": 1}, "123"), ({"x_max_length_bytes": 100}, ["1" * 80, "2" * 80, "3" * 80])]


@both
def limits_that_drop_the_oldest(k):
    for limit, (a, b, c) in LIMITS:
        for more in [{}, {"x_overflow": "drop-head"}]:
            q = Queue(KINDS[k], **limit, **more)
            q.ch.confirm_delivery()
            q.publish(a); q.get(a, ack=True); q.get()
            q.publish(a, b); q.get(b, ack=True); q.get()
            q.publish(a, b, c); q.get(c, ack=True); q.get()


def nacked(q, *bodies):
    for b in bodies:
        try: q.publish(b)
        except pika.exceptions.NackError: continue
        raise AssertionError("not refused: " + b[:10])


@test("classic")
def limits_that_refuse_the_newest(k):
    for limit, (a, b, c) in LIMITS:
        q = Queue(KINDS[k], x_overflow="reject-publish", **limit)
        q.ch.confirm_delivery()
        q.publish(a); q.get(a, ack=True); q.get()
        q.publish(a); nacked(q, b, c); q.get(a, ack=True)
        q.publish(b); q.get(b, ack=True)
        # one that comes back finds room
        q.publish(a)
        t = q.get(a)
        q.publish(b)
        q.nack(t, requeue=True)
        q.get(a, b, ack=True); q.get()


@test("quorum")
def a_quorum_queue_refuses_the_newest(k):
    for limit, (a, b, c) in LIMITS:
        q = Queue(KINDS[k], x_overflow="reject-publish", **limit)
        q.ch.confirm_delivery()
        for _ in range(3):
            n = 0
            try:
                while n < 20:
                    q.publish(a)
                    n += 1
            except pika.exceptions.NackError: pass
            assert 1 <= n <= 3, n
            q.has(n, n, 0)
            q.get(*[a] * n, ack=True); q.has(0, 0, 0)
            def there():
                try: q.publish(b)
                except pika.exceptions.NackError: return False
                return True
            until(there, "room again")
            q.get(b, ack=True)


def run(tests, name, config="", advanced=None):
    """Runs the ones that the command line chooses, each with a connection of its own, on one broker."""
    global B, C
    wanted = sys.argv[1] if len(sys.argv) > 1 else "all"
    logs = sys.argv[2] if len(sys.argv) > 2 else "."
    os.makedirs(logs, exist_ok=True)
    chosen = [(f, k) for f, k in tests if wanted == "all" or f.__name__ in wanted.split(",") or f.__name__ + ":" + k in wanted.split(",")]
    failed = 0
    B = Broker(os.path.join(logs, "%s_%d.log" % (name, os.getpid())), plugins=["rabbitmq_prometheus"],
        config="prometheus.tcp.port = %d\n%s" % (METRICS, config), start=False)
    if advanced:
        with open(os.path.join(B.home, "advanced.config"), "w") as f: f.write(advanced)
    with B:
        B.start()
        for f, k in chosen:
            name = f.__name__ + (":" + k if k else "")
            start = time.time()
            try:
                C = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port))
                f(k)
                print("ok   %s (%.1f s)" % (name, time.time() - start), flush=True)
            except Exception:
                failed += 1
                print("FAIL %s\n%s" % (name, traceback.format_exc()), flush=True)
            try: C.is_open and C.close()
            except pika.exceptions.AMQPError: pass
            if not B.alive():
                print("the broker is gone: " + B.log.name)
                failed += 1
                break
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


# (as upstream's suite has it: what has no way is tried again after two seconds, not after three minutes)
if __name__ == "__main__": run(TESTS, "core_queues", advanced=LETTERS)
