#!/usr/bin/env python3
"""The broker as pika (a real AMQP 0-9-1 client) sees it. Needs `pip install pika`; run tools/build.sh first."""
import socket, struct, sys, threading, time, traceback
import pika
from pika.exceptions import (AMQPConnectionError, ChannelClosedByBroker, ConnectionClosedByBroker, NackError,
                             ProbableAuthenticationError, UnroutableError, ProbableAccessDeniedError)
from broker import Broker

B = None
TESTS = []


def test(f):
    TESTS.append(f)
    return f


def connect(user="guest", password="guest", **kw):
    return pika.BlockingConnection(pika.ConnectionParameters(
        "127.0.0.1", B.port, credentials=pika.PlainCredentials(user, password), **kw))


def drain(ch, q, auto_ack=True):
    out = []
    while True:
        m, p, b = ch.basic_get(q, auto_ack=auto_ack)
        if m is None:
            return out
        out.append((m, p, b))


def bodies(ch, q):
    return [b.decode() for _, _, b in drain(ch, q)]


def refused(code, text, f):
    try:
        f()
    except (ChannelClosedByBroker, ConnectionClosedByBroker) as e:
        assert e.reply_code == code and text in e.reply_text, (e.reply_code, e.reply_text)
        return
    raise AssertionError("not refused: " + text)


def wait_for(cond, seconds=5):
    end = time.time() + seconds
    while time.time() < end:
        if cond():
            return
        time.sleep(0.01)
    raise AssertionError("timed out")


def listen(c, seconds):
    """Handles what comes for this long (`process_data_events` alone comes back after the first of it)."""
    end = time.time() + seconds
    while time.time() < end:
        c.process_data_events(max(0.01, end - time.time()))


@test
def hello(c):
    ch = c.channel()
    ch.queue_declare("hello", exclusive=True)
    props = pika.BasicProperties(content_type="text/plain", headers={"a": 1, "b": "x", "c": [1, {"d": True}], "e": None},
                                 delivery_mode=2, priority=3, correlation_id="c", message_id="m", timestamp=12345,
                                 type="t", user_id="guest", app_id="app")
    ch.basic_publish("", "hello", b"world", props)
    m, p, b = ch.basic_get("hello", auto_ack=True)
    assert b == b"world" and m.exchange == "" and m.routing_key == "hello" and not m.redelivered
    assert p == props, (p, props)
    assert ch.basic_get("hello")[0] is None


@test
def sizes(c):
    ch = c.channel()
    ch.confirm_delivery()
    q = ch.queue_declare("", exclusive=True).method.queue
    assert q.startswith("amq.gen-") and len(q) == 30, q
    for n in (0, 1, 131063, 131064, 131065, 1000000, 16777216):
        body = bytes(i * 7 % 251 for i in range(min(n, 1000))) * (n // 1000 + 1)
        body = body[:n]
        ch.basic_publish("", q, body)
        assert ch.basic_get(q, auto_ack=True)[2] == body, n
    refused(406, "message size 16777217 is larger than configured max size 16777216",
            lambda: ch.basic_publish("", q, b"x" * 16777217))
    assert c.channel().queue_declare(q, passive=True).method.message_count == 0


@test
def exchanges(c):
    ch = c.channel()
    ch.exchange_declare("t", "topic", auto_delete=True)
    ch.exchange_declare("f", "fanout")
    ch.exchange_declare("h", "headers")
    ch.exchange_bind("f", "t", "x.#")
    for q in ("q1", "q2", "q3", "q4"):
        ch.queue_declare(q, exclusive=True)
    ch.queue_bind("q1", "t", "a.*.c")
    ch.queue_bind("q1", "t", "a.#")
    ch.queue_bind("q2", "t", "#.c")
    ch.queue_bind("q3", "f")
    ch.queue_bind("q4", "h", arguments={"x-match": "any", "k": 1, "l": "v"})
    ch.queue_bind("q4", "h", arguments={"x-match": "all", "m": 1, "n": "v"})
    for k in ("a.b.c", "a", "c", "b", "x", "x.y.c"):
        ch.basic_publish("t", k, k)
    for h in ({"k": 1}, {"k": 2}, {"l": "v", "k": 2}, {"m": 1}, {"m": 1, "n": "v"}):
        ch.basic_publish("h", "", repr(h), pika.BasicProperties(headers=h))
    assert bodies(ch, "q1") == ["a.b.c", "a"]
    assert bodies(ch, "q2") == ["a.b.c", "c", "x.y.c"]
    assert bodies(ch, "q3") == ["x", "x.y.c"]
    assert bodies(ch, "q4") == ["{'k': 1}", "{'l': 'v', 'k': 2}", "{'m': 1, 'n': 'v'}"]
    ch.exchange_unbind("f", "t", "x.#")
    ch.queue_unbind("q1", "t", "a.*.c")
    ch.queue_unbind("q1", "t", "a.#")
    ch.queue_unbind("q1", "t", "nothing")
    ch.exchange_declare("t", passive=True)
    ch.queue_unbind("q2", "t", "#.c")
    refused(404, "NOT_FOUND - no exchange 't' in vhost '/'", lambda: ch.exchange_declare("t", passive=True))
    ch = c.channel()
    refused(406, "PRECONDITION_FAILED - exchange 'f' in vhost '/' in use", lambda: ch.exchange_delete("f", if_unused=True))
    ch = c.channel()
    ch.exchange_delete("f")
    ch.exchange_delete("h")
    ch.exchange_delete("never")


@test
def alternate_and_mandatory(c):
    ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare("ae", "fanout", auto_delete=True)
    ch.exchange_declare("main", "direct", arguments={"alternate-exchange": "ae"})
    q = ch.queue_declare("", exclusive=True).method.queue
    ch.queue_bind(q, "ae")
    ch.basic_publish("main", "nobody", b"1", mandatory=True)
    assert bodies(ch, q) == ["1"]
    ch.exchange_delete("main")
    try:
        ch.basic_publish("", "nobody", b"2", mandatory=True)
        raise AssertionError("routed")
    except UnroutableError as e:
        r = e.messages[0]
        assert (r.method.reply_code, r.method.reply_text, r.body) == (312, "NO_ROUTE", b"2")


@test
def errors(c):
    def fails(code, text, f):
        ch = c.channel()
        refused(code, text, lambda: f(ch))
    fails(404, "NOT_FOUND - no queue 'nope' in vhost '/'", lambda ch: ch.queue_declare("nope", passive=True))
    fails(404, "NOT_FOUND - no queue 'nope' in vhost '/'", lambda ch: ch.basic_consume("nope", print))
    fails(404, "NOT_FOUND - no exchange 'nope' in vhost '/'", lambda ch: ch.queue_bind(
        ch.queue_declare("", exclusive=True).method.queue, "nope"))
    fails(403, "ACCESS_REFUSED - queue name 'amq.x' contains reserved prefix 'amq.*'",
          lambda ch: ch.queue_declare("amq.x", durable=True))
    fails(403, "ACCESS_REFUSED - operation not permitted on the default exchange",
          lambda ch: ch.exchange_declare("", "direct"))
    fails(403, "ACCESS_REFUSED - deletion of system exchange 'amq.topic' in vhost '/' not allowed",
          lambda ch: ch.exchange_delete("amq.topic"))
    fails(406, "PRECONDITION_FAILED - unknown delivery tag 5", lambda ch: (ch.basic_ack(5), ch.queue_declare("x", passive=True)))
    c.channel().queue_declare("d", durable=True)
    fails(406, "PRECONDITION_FAILED - inequivalent arg 'x-max-length' for queue 'd' in vhost '/': received the value '5' of"
          " type 'signedint' but current is none", lambda ch: ch.queue_declare("d", durable=True, arguments={"x-max-length": 5}))
    fails(406, "PRECONDITION_FAILED - inequivalent arg 'auto_delete' for queue 'd' in vhost '/': received 'true' but current is"
          " 'false'", lambda ch: ch.queue_declare("d", durable=True, auto_delete=True))
    fails(406, "PRECONDITION_FAILED - invalid arg 'x-message-ttl' for queue 'e' in vhost '/': {value_negative,-1}",
          lambda ch: ch.queue_declare("e", durable=True, arguments={"x-message-ttl": -1}))
    fails(406, "PRECONDITION_FAILED - Topic binding key '#.#.#' uses 3 '#' wildcards, at most 2 are allowed",
          lambda ch: ch.queue_bind("d", "amq.topic", "#.#.#"))
    fails(406, "PRECONDITION_FAILED - unknown exchange type 'odd'", lambda ch: ch.exchange_declare("o", "odd"))
    c.channel().queue_delete("d")


@test
def connection_errors(c):
    x = connect()
    refused(541, "INTERNAL_ERROR - Feature `transient_nonexcl_queues` is deprecated.",
            lambda: x.channel().queue_declare("t"))
    x = connect()
    ch = x.channel()
    ch.basic_consume(ch.queue_declare("", exclusive=True).method.queue, print, consumer_tag="t")
    refused(530, "NOT_ALLOWED - access to vhost 'other' refused for user 'guest'",
            lambda: vhost_error())
    x.close()


def vhost_error():
    try:
        connect(virtual_host="other")
    except (AMQPConnectionError, ProbableAccessDeniedError) as e:
        while not isinstance(e, ConnectionClosedByBroker) and getattr(e, "args", None) and isinstance(e.args[0], Exception):
            e = e.args[0]
        if not isinstance(e, ConnectionClosedByBroker):
            raise ConnectionClosedByBroker(530, str(e).split('"')[-2] if '"' in str(e) else str(e))
        raise e


@test
def bad_login(c):
    for user, password in (("guest", "wrong"), ("nobody", "x")):
        try:
            connect(user, password)
            raise AssertionError("let in")
        except ProbableAuthenticationError as e:
            assert "Login was refused using authentication mechanism PLAIN" in str(e), e


@test
def consume_prefetch_ack(c):
    ch = c.channel()
    ch.queue_declare("work", durable=True)
    ch.basic_qos(prefetch_count=3)
    got = []
    ch.basic_consume("work", lambda ch, m, p, b: got.append((m.delivery_tag, b.decode(), m.redelivered)))
    for i in range(10):
        ch.basic_publish("", "work", str(i))
    listen(c, 0.3)
    assert got == [(1, "0", False), (2, "1", False), (3, "2", False)], got
    ch.basic_ack(2, multiple=True)
    listen(c, 0.3)
    assert [g[1] for g in got] == ["0", "1", "2", "3", "4"], got
    ch.basic_nack(3, requeue=True)
    listen(c, 0.3)
    assert got[-1][1:] == ("2", True), got
    ch.close()
    ch = c.channel()
    left = drain(ch, "work")
    assert [b.decode() for _, _, b in left] == [str(i) for i in range(2, 10)], left
    assert [m.redelivered for m, _, _ in left] == [True] * 3 + [False] * 5
    ch.queue_delete("work")


@test
def two_consumers_across_connections(c):
    a, b = connect(), connect()
    ch = c.channel()
    ch.queue_declare("shared", durable=True)
    got = {"a": [], "b": []}
    for name, conn in (("a", a), ("b", b)):
        k = conn.channel()
        k.basic_consume("shared", lambda ch, m, p, body, name=name: got[name].append(body), auto_ack=True)
    for i in range(20):
        ch.basic_publish("", "shared", str(i))
    c.process_data_events(0.1)
    a.process_data_events(0.3)
    b.process_data_events(0.3)
    assert len(got["a"]) == 10 and len(got["b"]) == 10, got
    ch.queue_delete("shared")
    a.close()
    b.close()


@test
def confirms(c):
    ch = c.channel()
    ch.confirm_delivery()
    ch.queue_declare("full", durable=True, arguments={"x-max-length": 1, "x-overflow": "reject-publish"})
    ch.basic_publish("", "full", b"1")
    try:
        ch.basic_publish("", "full", b"2")
        raise AssertionError("taken")
    except NackError:
        pass
    ch.queue_delete("full")


@test
def dead_letters(c):
    ch = c.channel()
    ch.exchange_declare("dlx", "direct", auto_delete=True)
    ch.queue_declare("dead", durable=True)
    ch.queue_bind("dead", "dlx", "gone")
    ch.queue_declare("src", durable=True, arguments={"x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "gone",
                                                     "x-max-length": 2})
    ch.basic_publish("", "src", b"ttl", pika.BasicProperties(expiration="50", headers={"mine": 1}))
    time.sleep(0.3)
    (m, p, b), = drain(ch, "dead")
    d = p.headers["x-death"][0]
    assert b == b"ttl" and p.expiration is None and p.headers["mine"] == 1
    assert (d["count"], d["reason"], d["queue"], d["exchange"], d["routing-keys"], d["original-expiration"]) == \
        (1, "expired", "src", "", ["src"], "50"), d
    assert p.headers["x-first-death-reason"] == "expired" and p.headers["x-last-death-queue"] == "src"
    assert m.exchange == "dlx" and m.routing_key == "gone"
    ch.basic_publish("", "src", b"no")
    m = ch.basic_get("src")[0]
    ch.basic_reject(m.delivery_tag, requeue=False)
    for i in range(3):
        ch.basic_publish("", "src", str(i))
    out = drain(ch, "dead")
    assert [(b, p.headers["x-death"][0]["reason"]) for _, p, b in out] == [(b"no", "rejected"), (b"0", "maxlen")], out
    ch.queue_delete("src")
    ch.queue_delete("dead")


@test
def retry_cycle_counts(c):
    ch = c.channel()
    ch.queue_declare("work2", durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "wait2"})
    ch.queue_declare("wait2", durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "work2",
                                                       "x-message-ttl": 20})
    ch.basic_publish("", "work2", b"again")
    for turn in range(3):
        got = []
        wait_for(lambda: got.append(ch.basic_get("work2")) or got[-1][0])
        m, p, b = got[-1]
        if turn:
            assert {(d["queue"], d["reason"]): d["count"] for d in p.headers["x-death"]} == \
                {("work2", "rejected"): turn, ("wait2", "expired"): turn}, p.headers
        ch.basic_reject(m.delivery_tag, requeue=False)
    ch.queue_delete("work2")
    ch.queue_delete("wait2")


@test
def queue_life(c):
    x = connect()
    ch = x.channel()
    ch.queue_declare("mine", exclusive=True)
    refused(405, "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue 'mine' in vhost '/'",
            lambda: c.channel().queue_declare("mine", passive=True))
    ch.queue_declare("auto", durable=True, auto_delete=True)
    tag = ch.basic_consume("auto", print)
    ch.basic_cancel(tag)
    # (the queue answers first and goes then, which shows when it is on another node)
    time.sleep(0.1)
    refused(404, "no queue 'auto'", lambda: ch.queue_declare("auto", passive=True))
    x.close()
    refused(404, "no queue 'mine'", lambda: c.channel().queue_declare("mine", passive=True))
    ch = c.channel()
    ch.queue_declare("short", durable=True, arguments={"x-expires": 50})
    time.sleep(0.3)
    refused(404, "no queue 'short'", lambda: ch.queue_declare("short", passive=True))
    ch = c.channel()
    ch.queue_declare("p", durable=True)
    ch.basic_publish("", "p", b"1")
    assert ch.queue_purge("p").method.message_count == 1
    ch.basic_publish("", "p", b"1")
    refused(406, "queue 'p' in vhost '/' not empty", lambda: ch.queue_delete("p", if_empty=True))
    assert c.channel().queue_delete("p").method.message_count == 1


@test
def abrupt_close_requeues(c):
    ch = c.channel()
    ch.queue_declare("r", durable=True)
    ch.basic_publish("", "r", b"1")
    x = connect()
    assert x.channel().basic_get("r")[2] == b"1"
    x._impl._transport._sock.shutdown(socket.SHUT_RDWR) if hasattr(x._impl._transport, "_sock") else x._impl._transport.abort()
    got = []
    wait_for(lambda: got.append(ch.basic_get("r", auto_ack=True)) or got[-1][0])
    assert got[-1][0].redelivered and got[-1][2] == b"1"
    ch.queue_delete("r")


@test
def consumer_cancel_notify(c):
    ch = c.channel()
    ch.queue_declare("k", durable=True)
    told = []
    ch.add_on_cancel_callback(lambda m: told.append(m.method.consumer_tag))
    ch.basic_consume("k", print, consumer_tag="me")
    c.channel().queue_delete("k")
    c.process_data_events(0.3)
    assert told == ["me"], told


@test
def transactions(c):
    ch = c.channel()
    ch.queue_declare("tx", exclusive=True)
    ch.tx_select()
    ch.basic_publish("", "tx", b"1")
    assert ch.queue_declare("tx", passive=True).method.message_count == 0
    ch.tx_commit()
    ch.basic_publish("", "tx", b"2")
    ch.tx_rollback()
    m, _, b = ch.basic_get("tx")
    assert b == b"1" and ch.basic_get("tx")[0] is None
    ch.basic_ack(m.delivery_tag)
    ch.tx_rollback()
    ch.basic_nack(m.delivery_tag, requeue=True)
    ch.tx_commit()
    assert ch.basic_get("tx")[2] == b"1"
    refused(406, "cannot switch from tx to confirm mode", ch.confirm_delivery)


@test
def direct_reply_to(c):
    server = connect()
    s = server.channel()
    s.queue_declare("rpc", exclusive=True)
    s.basic_consume("rpc", lambda ch, m, p, b: ch.basic_publish("", p.reply_to, b"re:" + b), auto_ack=True)
    ch = server.channel()
    got = []
    ch.basic_consume("amq.rabbitmq.reply-to", lambda ch, m, p, b: got.append(b), auto_ack=True)
    ch.basic_publish("", "rpc", b"q", pika.BasicProperties(reply_to="amq.rabbitmq.reply-to"))
    server.process_data_events(0.3)
    server.process_data_events(0.3)
    assert got == [b"re:q"], got
    server.close()
    k = c.channel()
    refused(406, "fast reply consumer does not exist", lambda: (
        k.basic_publish("", "rpc", b"q", pika.BasicProperties(reply_to="amq.rabbitmq.reply-to")),
        k.queue_declare("zz", passive=True)))


@test
def cc_and_bcc(c):
    ch = c.channel()
    for q in ("c1", "c2", "c3"):
        ch.queue_declare(q, exclusive=True)
    ch.basic_publish("", "c1", b"x", pika.BasicProperties(headers={"CC": ["c2"], "BCC": ["c3", "c1"]}))
    for q in ("c1", "c2", "c3"):
        (m, p, b), = drain(ch, q)
        assert p.headers == {"CC": ["c2"]}, p.headers


def raw(data, seconds=5):
    s = socket.create_connection(("127.0.0.1", B.port), seconds)
    s.settimeout(seconds)
    s.sendall(data)
    return s


@test
def protocol_headers(c):
    for sent, want in ((b"AMQP\x00\x00\x0a\x00", b"AMQP\x00\x00\x09\x01"), (b"AMQP\x00\x00\x08\x00", b"AMQP\x03\x01\x00\x00"),
                       (b"GET / HTTP/1.1\r\n\r\n", b"AMQP\x03\x01\x00\x00")):
        s = raw(sent)
        got = b""
        while True:
            d = s.recv(100)
            if not d:
                break
            got += d
        assert got == want, (sent, got)
    s = raw(b"AMQP\x00\x00\x09\x01")
    assert s.recv(7)[:3] == b"\x01\x00\x00"
    s.close()


@test
def heartbeats(c):
    x = connect(heartbeat=1)
    ch = x.channel()
    q = ch.queue_declare("", exclusive=True).method.queue
    x.sleep(3.5)
    ch.basic_publish("", q, b"still here")
    assert ch.basic_get(q)[2] == b"still here"
    x.close()


@test
def backlog_to_a_slow_reader(c):
    ch = c.channel()
    ch.queue_declare("slow", durable=True)
    ch.confirm_delivery()
    body = b"z" * 100000
    for _ in range(300):
        ch.basic_publish("", "slow", body)
    x = connect()
    got = []
    k = x.channel()
    k.basic_consume("slow", lambda ch, m, p, b: got.append(len(b)), auto_ack=False)
    time.sleep(0.5)
    end = time.time() + 20
    while len(got) < 300 and time.time() < end:
        x.process_data_events(0.2)
    assert got == [100000] * 300, len(got)
    x.close()
    ch.queue_delete("slow")


@test
def some_queues_are_through_with_it_at_once(c):
    """A persistent message for queues that send it on without acknowledgements, and for others."""
    ch = c.channel()
    ch.confirm_delivery()
    got = []
    ch.exchange_declare("many", "fanout")
    for q in ["m1", "m2", "m3"]:
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, "many")
    for q in ["m1", "m3"]:
        ch.basic_consume(q, lambda ch, m, p, b: got.append(b), auto_ack=True)
    # (what comes and the confirm that waits for the disk are more than a small buffer)
    body = b"x" * 20000
    for _ in range(5):
        ch.basic_publish("many", "", body, pika.BasicProperties(delivery_mode=2))
    c.process_data_events(0.2)
    assert got == [body] * 10, len(got)
    assert ch.queue_declare("m2", passive=True).method.message_count == 5
    ch.exchange_delete("many")
    for q in ["m1", "m2", "m3"]:
        ch.queue_delete(q)


@test
def dead_clients_are_dropped(c):
    """A client that stops reading (and sending) goes after its heartbeat time, and its messages come back."""
    ch = c.channel()
    ch.queue_declare("stuck", durable=True)
    before = B.open_files()
    ch.confirm_delivery()
    for _ in range(200):
        ch.basic_publish("", "stuck", b"z" * 100000)
    x = connect(heartbeat=1)
    x.channel().basic_consume("stuck", print, auto_ack=False)
    ready = lambda: ch.queue_declare("stuck", passive=True).method.message_count
    wait_for(lambda: ready() < 200)
    wait_for(lambda: ready() == 200, 8)
    wait_for(lambda: B.open_files() == before, 8)
    # and one that never says anything
    s = raw(b"")
    s.settimeout(15)
    t = time.time()
    assert s.recv(10) == b"" and 8 < time.time() - t < 13, time.time() - t
    ch.queue_delete("stuck")
    x._impl._transport.abort()


@test
def an_unused_queue_goes_first(c):
    """Who declares an auto-delete queue that just lost its last consumer gets a new one, not the one that is about to go."""
    spec, frame = pika.spec, pika.frame.Method
    for i in range(20):
        w, name = connect(), "unused-%d" % i
        one, two, gone = w.channel(), w.channel(), []
        two.add_on_cancel_callback(gone.append)
        one.queue_declare(name, durable=True, auto_delete=True, arguments={"x-max-length": 5})
        one.basic_consume(name, lambda *a: None)
        # all at once: the broker has not deleted the queue yet when it reads the second declaration
        w._impl._transport.write(b"".join(frame(n, m).marshal() for n, m in [
            (one.channel_number, spec.Channel.Close(200, "", 0, 0)),
            (two.channel_number, spec.Queue.Declare(queue=name, durable=True, auto_delete=True, nowait=True)),
            (two.channel_number, spec.Basic.Publish(routing_key=name))]) + pika.frame.Header(two.channel_number, 0, spec.BasicProperties()).marshal())
        got = []
        two.basic_consume(name, lambda ch, m, p, b: got.append(b), auto_ack=True)
        wait_for(lambda: listen(w, 0.01) or got or gone)
        assert got == [b""] and not gone, (i, got, gone)
        # (pika does not know that a channel is closed, and could not close the connection)
        w._impl._transport.abort()


def main():
    global B
    B = Broker(sys.argv[2] if len(sys.argv) > 2 else None)
    failed = 0
    only = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] != "all" else None
    try:
        for t in TESTS:
            if only and t.__name__ != only:
                continue
            try:
                c = connect()
                t(c)
                if c.is_open:
                    c.close()
                print("ok    " + t.__name__, flush=True)
            except Exception:
                failed += 1
                print("FAIL  " + t.__name__)
                traceback.print_exc(limit=-3)
                if not B.alive():
                    print("the broker died with", B.process.returncode)
                    break
        print("%d failed; broker memory %d KB" % (failed, B.rss_kb() if B.alive() else -1))
    finally:
        B.stop()
    sys.exit(1 if failed else 0)


main()
