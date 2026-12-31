#!/usr/bin/env python3
"""Who may do what over AMQP 1.0, and by which addresses: the cases of upstream's amqp_auth, amqp_address, direct_reply_to_amqp,
amqp_filter_*, unit_amqp_management, unit_amqp_reader and amqp10_connection_max suites that amqp10.py leaves out. Run tools/build.sh first; needs
`pip install pika`. Usage: amqp10_access.py all|<test>… LOGDIR"""
import struct, time, urllib.parse
import pika
import amqp10 as base
from amqp10 import allow, amqp, client, ctl, declare, delete, denied, limited, message, ready, refused, test, until, with_limited
from amqp10_client import *
from broker import Broker

base.TESTS.clear()   # (its own are not run)
AT = " in vhost 'tests'"
UNAUTHORIZED = "amqp:unauthorized-access"
first = lambda: {Sym("rabbitmq:stream-offset-spec"): D(Sym("rabbitmq:stream-offset-spec"), "first")}
volatile = lambda: D(SOURCE, [None, None, Sym("link-detach"), None, True, None, None, None, None, None, Arr(["rabbitmq:volatile-queue"])])
own_target = lambda: D(TARGET, [None, None, None, None, True, None, Arr(["temporary-queue"])])
own_source = lambda: D(SOURCE, [None, None, None, None, True, None, None, None, None, None, Arr(["temporary-queue"])])
quoted = lambda name: urllib.parse.quote(name, safe="")


def bodies(ms): return [m.body.decode() for m in ms]
def names(p="/"): return ctl("list_queues", "-p", p, "-q", "name").split()[1:]


class Old:
    """A node that takes the addresses of version 1 as well."""
    def __init__(self, more=""):
        import os, sys
        self.b = Broker(os.path.join(sys.argv[-1], "amqp10-old.log"), config="deprecated_features.permit.amqp_address_v1 = true\n" + more)
    def __enter__(self):
        self.was, base.B = base.B, self.b
        return self.b
    def __exit__(self, *e):
        base.B = self.was
        self.b.stop()


def with_old(f):
    def run():
        with Old():
            ctl("add_user", "limited", "secret")
            ctl("add_vhost", "tests")
            f()
    run.__name__ = f.__name__
    return test(run)


def fresh(f):
    """`f` with a session of a new connection: the one before ends as its user's rights change."""
    c = limited()
    try: return f(c.session())
    finally: c.drop()


# ---- rights, addresses of version 1

@with_old
def old_targets():
    allow()
    to = lambda s: s.sender("/queue/test queue")
    denied("configure access to queue 'test queue'" + AT, lambda: fresh(to))
    allow("test queue")
    denied("write access to exchange 'amq.default'" + AT, lambda: fresh(to))
    allow("test queue", "amq\\.default")
    fresh(to)
    assert "test queue" in ctl("list_queues", "-p", "tests", "-q", "name")


@with_old
def old_sources():
    """An exchange as source makes a queue, which needs all three rights, and that to read the exchange."""
    allow()
    go = lambda s: s.receiver("/exchange/amq.fanout/ignored")
    def no(what):
        try: fresh(go)
        except Refused as e:
            assert e.condition == UNAUTHORIZED and e.description.startswith(what), e
            return
        raise AssertionError("allowed")
    no("configure access to queue 'amq.gen")
    allow("^amq\\.gen"); no("write access to queue 'amq.gen")
    allow("^amq\\.gen", "^amq\\.gen"); no("read access to exchange 'amq.fanout'" + AT)
    allow("^amq\\.gen", "^amq\\.gen", "amq\\.fanout"); no("read access to queue 'amq.gen")
    allow("^amq\\.gen", "^amq\\.gen", "^(amq\\.gen|amq\\.fanout)")
    fresh(go)


@with_old
def old_topics():
    for address in "/topic/tests.limited.a.b", "/exchange/amq.topic/tests.limited.a.b":
        allow(".*", ".*", ".*")
        ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^$", "^$")
        what = " access to topic 'tests.limited.a.b' in exchange 'amq.topic'" + AT
        def send(s):
            l = s.sender(address)
            l.put("x")
            return s.expect(DISPOSITION)[4]
        denied("write" + what, lambda: fresh(send))
        denied("read" + what, lambda: fresh(lambda s: s.receiver(address)))
        mine = "^{vhost}\\.{username}\\.a\\.b$"
        ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", mine, mine)
        assert fresh(send).descriptor == RELEASED
        fresh(lambda s: s.receiver(address))
        for q in names("tests"): ctl("delete_queue", "-p", "tests", q)   # (it stays when its link goes)


@with_old
def old_subjects():
    allow(".*", ".*", ".*")
    ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^\\.a$", "^$")
    s = limited().session()
    l = s.sender("/exchange/amq.topic")
    assert l.go("", message=message("m", properties=[None, None, None, ".a"])).descriptor == RELEASED
    l.put("", message=message("m", properties=[None, None, None, ".a.b"]))
    denied("write access to topic '.a.b' in exchange 'amq.topic'" + AT, lambda: s.expect(DISPOSITION))


@with_old
def old_internal_exchanges_and_limits():
    conn, ch = amqp()
    ch.exchange_declare("inner", "fanout", internal=True)
    c = client()
    refused(lambda: c.session().sender("/exchange/inner/key"), UNAUTHORIZED,
        "forbidden to publish to internal exchange 'inner' in vhost '/'")
    ctl("set_vhost_limits", "-p", "tests", '{"max-queues": 0}')
    allow("q1")
    fresh(lambda s: refused(lambda: s.sender("/queue/q1"), "amqp:resource-limit-exceeded",
        "cannot declare queue 'q1': queue limit in vhost 'tests' (0) is reached"))
    c.session(1).sender("/queue/q1")
    conn.close()


# ---- rights

@with_limited
def targets_and_sources():
    """One link of a session after another; names beyond ASCII too."""
    allow()
    denied("write access to exchange 'amq.fanout'" + AT, lambda: fresh(lambda s: s.sender("/exchanges/amq.fanout")))
    denied("write access to exchange 'amq.fanout'" + AT, lambda: fresh(lambda s: s.sender("/exchanges/amq.fanout/some-key")))
    allow("🍿")
    c = limited()
    at = "/queues/" + quoted("🍿")
    assert Management(c.session())("PUT", at, {})[0] == 201
    denied("read access to queue '🍿'" + AT, lambda: c.session(1).receiver(at))
    denied("write access to exchange 'amq.default'" + AT, lambda: c.session(2).sender(at))


@with_limited
def queues_of_a_links_own():
    def no(right, start, go):
        try: fresh(go)
        except Refused as e:
            assert e.condition == UNAUTHORIZED and e.description.startswith("%s access to queue '%s" % (right, start)) \
                and e.description.endswith("'%s refused for user 'limited'" % AT), e
            return
        raise AssertionError("allowed")
    allow("", ".*", ".*")
    no("configure", "amq.dyn-", lambda s: s.receiver(None, source=own_source()))
    no("configure", "amq.dyn-", lambda s: s.sender(None, target=own_target()))
    allow(".*", ".*", "")
    no("read", "amq.rabbitmq.reply-to.", lambda s: s.receiver(None, source=volatile(), settled=True))
    allow(".*", "", ".*")
    denied("write access to exchange 'amq.default'" + AT, lambda: fresh(lambda s: s.sender(None, target=own_target())))
    assert names("tests") == []


@with_limited
def topics_message_by_message():
    allow(".*", ".*", ".*")
    ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^\\.a$", "^$")
    s = limited().session()
    l = s.sender(None)
    to = lambda a: message("m", properties=[None, None, a])
    assert l.go("", message=to("/exchanges/amq.topic/.a")).descriptor == RELEASED
    l.put("", message=to("/exchanges/amq.topic/.a.b"))
    denied("write access to topic '.a.b' in exchange 'amq.topic'" + AT, lambda: s.expect(DISPOSITION))


@with_limited
def x_cc_and_topics():
    """The rights hold for the keys of `x-cc` too."""
    allow(".*", ".*", ".*")
    ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^a", "^a")
    s = limited().session()
    l = s.sender("/exchanges/amq.topic/a.b")
    cc = lambda *k: message("m", annotations={Sym("x-cc"): list(k)})
    assert l.go("", message=cc("a.c", "a.d")).descriptor == RELEASED
    l.put("", message=cc("a.c", "x"))
    denied("write access to topic 'x' in exchange 'amq.topic'" + AT, lambda: s.expect(DISPOSITION))


@with_limited
def managing_is_limited_more():
    at = "/queues/" + quoted("🍿")
    allow("🍿", "🍿", "amq.direct")
    c = limited()
    m = Management(c.session())
    bind = {"source": "amq.direct", "destination_queue": "🍿", "binding_key": "k"}
    assert m("PUT", at, {})[0] == 201 and m("POST", "/bindings", bind)[0] == 204
    path = "/bindings/src=amq.direct;dstq=%s;key=k;args=" % quoted("🍿")
    listed = "/bindings?src=amq.direct&dstq=%s&key=k" % quoted("🍿")
    code, found = m("GET", listed)
    assert code == 200 and [(b["source"], b["destination_queue"], b["binding_key"]) for b in found] == [("amq.direct", "🍿", "k")], found
    def no(what, method, to, body=None):
        def go(s):
            x = Management(s)
            x.ask(method, to, body)
            x.receiver.get()
        denied(what + AT, lambda: fresh(go))
    allow("🍿", "🍿", "^$")
    no("read access to exchange 'amq.direct'", "DELETE", path)
    no("read access to exchange 'amq.direct'", "GET", listed)
    allow("🍿", "^$", "amq.direct")
    no("write access to queue '🍿'", "DELETE", path)
    no("write access to queue '🍿'", "GET", listed)
    allow()
    no("configure access to queue '🍿'", "GET", at)
    for rights in ("🍿", "", ""), ("", "🍿", ""), ("", "", "🍿"):
        allow(*rights)
        assert fresh(lambda s: Management(s)("GET", at))[0] == 200, rights
    allow(".*", ".*", ".*")
    ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^$", "a.b.🐇")
    topic = {"source": "amq.topic", "destination_exchange": "amq.direct", "binding_key": "a.b.🐇"}
    assert fresh(lambda s: Management(s)("POST", "/bindings", topic))[0] == 204
    ctl("set_topic_permissions", "-p", "tests", "limited", "amq.topic", "^$", "^$")
    no("read access to topic 'a.b.🐇' in exchange 'amq.topic'", "DELETE",
        "/bindings/src=amq.topic;dste=amq.direct;key=%s;args=" % quoted("a.b.🐇"))
    ctl("set_vhost_limits", "-p", "tests", '{"max-queues": 0}')
    code, why = fresh(lambda s: Management(s)("PUT", "/queues/new", {}))
    assert (code, why) == (403, "cannot declare queue 'new': queue limit in vhost 'tests' (0) is reached"), (code, why)


@test
def nobodys_name():
    """Without a name one is the guest, where the configuration lets one."""
    client(mechanism="ANONYMOUS").close()
    with Old("anonymous_login_user = none\n"):
        gone_or_refused(lambda: client(mechanism="ANONYMOUS"))
        gone_or_refused(lambda: client(password="wrong password"))
        gone_or_refused(lambda: client(vhost="this vhost does not exist"))
        client().close()


def gone_or_refused(f):
    try: c = f()
    except (AssertionError, EOFError, ConnectionError, Refused): return
    c.expect(CLOSE)


@test
def the_nodes_own_limit():
    with Old("connection_max = 2\n") as b:
        a = client(); d = client()
        gone_or_refused(client)
        try:
            amqp()
            raise SystemError("let in")
        except SystemError: raise
        except Exception: pass
        a.close()
        def room():
            try:
                client()
                return True
            except Exception: return False
        until(room, True)


# ---- addresses

@test
def names_in_addresses():
    conn, ch = amqp()
    for x, key in (("👉", "🗝️"), ("my/exchange", "my/key")):
        ch.exchange_declare(x, "direct")
        for q in "🎈", "my/queue":
            ch.queue_declare(q, durable=True)
            ch.queue_bind(q, x, key)
            c = client()
            s = c.session()
            r = s.receiver("/queues/" + quoted(q), 9)
            marks = {Sym("x-exchange"): "ignored", Sym("x-routing-key"): "ignored"}
            assert s.sender("/exchanges/%s/%s" % (quoted(x), quoted(key))).go("", message=message("body",
                annotations=marks)).descriptor == ACCEPTED
            assert r.get().body == b"body"
            assert s.sender("/queues/" + quoted(q)).go("to it").descriptor == ACCEPTED
            assert r.get().body == b"to it"
            c.close()
            ch.queue_delete(q)
        ch.exchange_delete(x)
    c = client()
    s = c.session()
    ch.queue_declare("a", durable=True)
    ch.queue_bind("a", "amq.fanout", "ignored")
    for address in "/exchanges/amq.fanout/", "/exchanges/amq.fanout": assert s.sender(address).go("m").descriptor == ACCEPTED
    assert ready("a") == 2
    for what, go in (("exchange", lambda: s.sender("/exchanges/" + quoted("🎈"))), ("queue", lambda: s.sender("/queues/" + quoted("🎈"))),
                     ("queue", lambda: s.receiver("/queues/" + quoted("🎈")))):
        refused(go, "amqp:not-found", "no %s '🎈' in vhost '/'" % what)
    ch.queue_delete("a")
    c.close(), conn.close()


BAD = ["/topic/mytopic", "/amq/queue/myqueue", "myqueue", "/queue", "", "\0", "/", "//", "/queues", "/queues/", "/queue/", "/exchanges",
    "/exchanges/", "/exchanges//", "/exchanges//mykey", "/exchanges/amq.default", "/exchanges/amq.default/", "/exchanges/amq.default/mykey",
    "/ex/✋", "/exchange", "/exchange/", "/exchange/amq.default", "/exchange//key/", "/exchange//key/mykey", "/exchange/amq.default/key/",
    "/exchange/amq.default/key/mykey", "/queues/missing%encoding", "/queues/missing/encoding", "/queues/✋", "/exchanges/missing%encoding",
    "/exchanges/missing/encoding/routingkey", "/exchanges/exchange/missing%encoding", "/exchanges/✋"]


@test
def addresses_that_are_none():
    c = client()
    s = c.session()
    l = s.sender(None)
    for bad in BAD:
        refused(lambda: s.sender(bad), "amqp:invalid-field")
        d = l.go("", message=message("m", properties=[None, None, bad]))
        assert d.descriptor == REJECTED and d[0][0] == "amqp:precondition-failed" and d[0][1].startswith("bad 'to' address"), (bad, d)
    d = l.go("m")
    assert d.descriptor == REJECTED and d[0][0] == "amqp:precondition-failed" \
        and d[0][1] == "anonymous terminus requires 'to' address to be set", d
    for bad in "/exchange/myroutingkey", "/topic/mytopic", "/amq/queue/myqueue", "myqueue", "/qqq/🎈":
        refused(lambda: s.receiver(bad), "amqp:invalid-field")
    refused(lambda: s.receiver(None), "amqp:invalid-field", "Attach refused: {bad_address,undefined}")
    refused(lambda: s.sender("/qqq/🎈"), "amqp:invalid-field")
    c.close()


@test
def addresses_by_message():
    declare("a"); declare("b")
    conn, ch = amqp()
    ch.queue_bind("a", "amq.direct", "🗝️1"); ch.queue_bind("a", "amq.direct", "🗝️2")
    ch.queue_bind("a", "amq.headers", "", {"my key": True, "x-match": "any"})
    c = client()
    s = c.session()
    l = s.sender(None)
    to = lambda a, **kw: l.go("", message=message("m", properties=[None, None, a], **kw))
    for key in "🗝️1", "🗝️2": assert to("/exchanges/amq.direct/" + quoted(key),
        annotations={Sym("x-exchange"): "ignored"}).descriptor == ACCEPTED
    assert to("/exchanges/amq.headers", application={"my key": True}).descriptor == ACCEPTED
    assert to("/queues/a").descriptor == ACCEPTED and to("/queues/b").descriptor == ACCEPTED and to("/queues/absent").descriptor == RELEASED
    until(lambda: (ready("a"), ready("b")), (4, 1))
    # the exchange goes while the link is there
    ch.exchange_declare("🎈", "fanout")
    at = "/exchanges/" + quoted("🎈")
    assert to(at).descriptor == RELEASED
    ch.exchange_delete("🎈")
    for _ in range(300):
        d = to(at)
        assert d.descriptor == REJECTED and d[0].value[:2] == ["amqp:not-found", "no exchange '🎈' in vhost '/'"], d
    l.put("", settled=True, tag=b"\2", message=message("m", properties=[None, None, at]))
    f = s.expect(DETACH)
    assert f[2].value == ["amqp:not-found", "no exchange '🎈' in vhost '/'", {"delivery-tag": b"\2"}], f
    c.close(), conn.close()
    delete("a", "b")


# ---- direct replies

@test
def asking_and_answering():
    declare("asked")
    asker, helper = client(container="asker"), client()
    s, t = asker.session(), helper.session()
    r = s.receiver(None, 3, source=volatile(), settled=True)
    asked = s.sender("/queues/asked")
    assert asked.go("", message=message("request-1", properties=["RPC message ID", None, None, None, r.address])).descriptor == ACCEPTED
    x = t.receiver("/queues/asked", 1)
    m = x.get()
    p = m.section(PROPERTIES)
    assert m.body == b"request-1" and p[0] == "RPC message ID" and p[4] == r.address, p
    x.accept(m)
    assert names() == ["asked"]
    manage = Management(helper.session(1))
    name = r.address[len("/queues/"):]
    code, q = manage("GET", "/queues/" + name)
    assert code == 200 and (q["durable"], q["type"], q["message_count"], q["consumer_count"], q["vhost"]) == (
        False, "rabbit_volatile_queue", 0, 1, "/"), q
    by_one, by_two = t.sender(r.address, settle=0), t.sender(r.address, settle=1)
    reply = lambda i, to: message("reply-%d" % i, properties=["reply %d" % i, None, to, None, None, "RPC message ID"])
    assert by_one.go("", message=reply(1, None)).descriptor == ACCEPTED and by_one.go("", message=reply(2,
        r.address)).descriptor == ACCEPTED
    by_two.put("", settled=True, message=reply(3, r.address))
    for i, m in enumerate(r.many(3)):
        p = m.section(PROPERTIES)
        assert m.body == b"reply-%d" % (i + 1) and p[0] == "reply %d" % (i + 1) and p[5] == "RPC message ID", m.sections
    by_two.put("", settled=True, message=reply(4, r.address))   # (without credit it is lost)
    assert asker.nothing(0.2, TRANSFER) == []
    r.flow(100000, drain=True)
    s.expect(FLOW)
    by_two.put("", settled=True, message=reply(5, r.address))
    assert asker.nothing(0.2, TRANSFER) == []
    r.detach()
    assert manage("GET", "/queues/" + name)[0] == 404
    e = refused(lambda: t.sender(r.address), "amqp:not-found")
    assert e.description.startswith("no queue 'amq.rabbitmq.reply-to."), e
    s.end()
    refused(lambda: t.sender(r.address), "amqp:not-found")
    asker.close(), helper.close()
    delete("asked")


@test
def questions_and_answers_in_two_protocols():
    declare("asked")
    # asked with AMQP 0-9-1, answered with 1.0
    k, ch = amqp()
    got = []
    tag = ch.basic_consume("amq.rabbitmq.reply-to", lambda _ch, m, p, body: got.append((m, p, body)), auto_ack=True)
    ch.basic_publish("", "asked", b"request", pika.BasicProperties(reply_to="amq.rabbitmq.reply-to", message_id="🥕"))
    c, other = client(), client(); s = c.session()
    r = s.receiver("/queues/asked", 1)
    m = r.get(); r.settle(m, D(ACCEPTED, [])); p = m.section(PROPERTIES)
    assert m.body == b"request" and p[0] == "🥕" and p[4].startswith("/queues/amq.rabbitmq.reply-to."), p
    manage = Management(other.session())
    code, q = manage("GET", p[4])
    assert code == 200 and (q["durable"], q["type"], q["message_count"], q["consumer_count"]) == (False, "rabbit_volatile_queue", 0, 1), q
    d = s.sender(p[4]).go("", message=message("reply", properties=["reply ID", None, None, None, None, "🥕"], header=[True, UByte(3)], application={"my key": "my val"}))
    assert d.descriptor == ACCEPTED, d
    until(lambda: (k.process_data_events(0.05), len(got))[1], 1)
    m, back, body = got[0]
    assert body == b"reply" and m.consumer_tag == tag and not m.redelivered and m.exchange == "" and "/queues/" + m.routing_key == urllib.parse.unquote(p[4]), m
    assert (back.message_id, back.correlation_id, back.priority, back.delivery_mode) == ("reply ID", "🥕", 3, 2), back
    assert back.headers["my key"] == "my val", back
    ch.basic_cancel(tag)
    name = p[4][len("/queues/"):]
    assert manage("GET", p[4]) == (404, "queue '%s' in vhost '/' not found" % urllib.parse.unquote(name))
    # the other way round
    r = s.receiver(None, 1, source=volatile(), settled=True)
    assert s.sender("/queues/asked").go("", message=message("request", properties=["🥕", None, None, None, r.address])).descriptor == ACCEPTED
    until(lambda: ch.queue_declare("asked", passive=True).method.message_count, 1)
    _, p, body = ch.basic_get("asked", auto_ack=True)
    assert body == b"request" and p.message_id == "🥕" and p.reply_to == urllib.parse.unquote(r.address[len("/queues/"):]), p
    there = ch.queue_declare(p.reply_to, durable=True).method
    assert (there.queue, there.message_count, there.consumer_count) == (p.reply_to, 0, 1), there
    ch.basic_publish("", p.reply_to, b"reply", pika.BasicProperties(message_id="msg ID reply", correlation_id="🥕"))
    m = r.get()
    assert m.body == b"reply" and m.section(PROPERTIES)[0] == "msg ID reply" and m.section(PROPERTIES)[5] == "🥕", m.sections
    c.close()
    until(lambda: manage("GET", r.address)[0], 404)
    try: ch.queue_declare(p.reply_to, durable=True)
    except pika.exceptions.ChannelClosedByBroker as e: assert e.reply_text == "NOT_FOUND - no queue '%s' in vhost '/'" % p.reply_to, e
    else: raise AssertionError("it is still there")
    k.close(), other.close()
    delete("asked")


@test
def several_askers():
    c, d = client(), client()
    s = c.session()
    a, b = s.receiver(None, 100, source=volatile(), settled=True), s.receiver(None, 1, source=volatile(), settled=True)
    assert a.address != b.address
    l = d.session().sender(None)
    to = lambda body, at, settled=False: l.put("", settled=settled, message=message(body, properties=[None, None, at]))
    to("1", a.address, True); to("2", b.address)
    l.settled(1)
    got = {}
    for _ in range(2): f = s.expect(TRANSFER); got[f[0]] = sections(f.payload)[-1].value
    assert got == {a.handle: b"1", b.handle: b"2"}, got
    a.count += 1; s.in_id += 2
    for i in range(99): to(str(i), a.address, True)
    assert bodies(a.many(99)) == [str(i) for i in range(99)]
    # only the session that made it reads it, by one link
    condition = "amqp:precondition-failed"
    refused(lambda: s.receiver(a.address, settled=True), condition)
    e = refused(lambda: c.session(1).receiver(a.address, settled=True), condition)
    assert e.description.startswith("only creator channel may consume from queue 'amq.rabbitmq.reply-to."), e
    c.close(), d.close()


@test
def copies():
    """Of `x-cc` there are 64 at most, and two of them may be replies."""
    declare("a")
    c = client()
    l = c.session().sender(None)
    cc = lambda to, keys: l.go("", message=message("m", properties=[None, None, to], annotations={Sym("x-cc"): keys}))
    assert cc("/queues/a", [str(i) for i in range(64)]).descriptor == ACCEPTED
    d = cc("/queues/a", [str(i) for i in range(65)])
    assert d.descriptor == REJECTED and d[0].value[:2] == ["amqp:invalid-field",
        "'x-cc' message-annotation has 65 entries, the limit is 64"], d
    until(lambda: ready("a"), 1)
    d = client()
    rs = [d.session(i).receiver(None, 2, source=volatile(), settled=True) for i in range(3)]
    own = [urllib.parse.unquote(r.address[len("/queues/"):]) for r in rs]
    assert cc(rs[0].address, own[1:]).descriptor == ACCEPTED and len(d.nothing(0.4, TRANSFER)) == 2
    assert cc("/queues/nowhere", own).descriptor == ACCEPTED and len(d.nothing(0.4, TRANSFER)) == 2
    c.close(), d.close()
    delete("a")


# ---- filters of streams

def stream(f):
    def run():
        declare("st", "stream")
        c = client()
        try: f(c, c.session())
        finally:
            c.drop()
            delete("st")
    run.__name__ = f.__name__
    return test(run)


def taken(s, name, by, value, n, more=None):
    """What comes of the filter: whether the server took it, and the first `n` (or as many as there are)."""
    f = dict(first(), **{Sym(name): D(by, value)})
    if more: f.update(more)
    r = s.receiver("/queues/st", filter=f, settled=True)
    r.flow(20, drain=True)
    r.count = 20
    ms = [sections(x.payload)[-1].value.decode() for x in iter(lambda: s.next_of(TRANSFER, FLOW, r.handle), None)]
    r.detach()
    assert len(ms) == n, (name, value, ms)
    return set(r.source[7] or {}) - {"rabbitmq:stream-offset-spec"}, ms


def next_of(self, code, end, handle):
    while True:
        f = self.c.frame()
        if f.code == code: self.in_id += 1; return f
        if f.code == end and f[4] == handle and f[8]: return None


Session.next_of = next_of


@stream
def filters_of_properties(c, s):
    now = int(time.time() * 1000)
    l = s.sender("/queues/st")
    whole = [ULong(999), b"guest", "/exchanges/some%20exchange/routing%20key", "🐇", "/queues/some%20queue", "corr-123", Sym("text/plain"),
        Sym("some encoding"), Timestamp(now + 100000), Timestamp(now), "my group ID", UInt(MAX), "other group ID"]
    for m in (message("m1", properties=whole), message("m2"), message("m3", properties=[None] * 10 + ["my group ID"])):
        assert l.go("", message=m).descriptor == ACCEPTED
    fields = ["message-id", "user-id", "to", "subject", "reply-to", "correlation-id", "content-type", "content-encoding",
        "absolute-expiry-time",
        "creation-time", "group-id", "group-sequence", "reply-to-group-id"]
    P = Sym("amqp:properties-filter")
    assert taken(s, "props", P, dict(zip(map(Sym, fields), whole)), 1) == ({"props"}, ["m1"])
    assert taken(s, "p", P, {Sym("group-id"): "my group ID"}, 2) == ({"p"}, ["m1", "m3"])
    assert taken(s, "p", P, {Sym("group-id"): "no match"}, 0) == ({"p"}, [])
    assert taken(s, "p", P, {Sym("group-id"): UInt(3)}, 3) == (set(), ["m1", "m2", "m3"])   # (of a wrong type: not taken)
    for text, n in (("&s:group ID", 2), ("&p:my", 2), ("&p:our", 0), ("&s:id", 0)):
        assert len(taken(s, "p", P, {Sym("group-id"): text}, n)[1]) == n
    S = Sym("amqp:sql-filter")
    sql = ("header.priority = 4 AND p.message_id = 999 AND p.user_id = 0x6775657374 AND p.to LIKE"
        " '/exch_nges/some=%20exchange/rout%' ESCAPE '='"
        " AND p.subject = '🐇' AND p.reply_to LIKE '/queues/some%' AND p.correlation_id IN ('corr-345', 'corr-123')"
        " AND p.content_type = 'text/plain' AND p.content_encoding = 'some encoding' AND p.absolute_expiry_time > UTC()"
        " AND p.creation_time > UTC() - 60000 AND p.group_id IS NOT NULL AND p.group_sequence = 4294967295"
        " AND p.reply_to_group_id = 'other group ID' AND k5 IS NULL")
    assert taken(s, "sql-filter", S, sql, 1) == ({"sql-filter"}, ["m1"])


@stream
def filters_of_application_properties(c, s):
    l = s.sender("/queues/st")
    for m in (message("m1", application={"k1": Int(-2), "k2": Int(10), "k3": False, "k4": True, "k5": "hey"}), message("m2",
        application={"k2": 10.1}),
              message("m3"), message("m4", application={"k2": 10.0})):
        assert l.go("", message=m).descriptor == ACCEPTED
    A = Sym("amqp:application-properties-filter")
    for value, wanted in (({"k5": Sym("no match")}, []), ({"k1": Int(-2), "k5": Sym("hey"), "k4": True, "k3": False}, ["m1"]),
                          ({"k2": UInt(10)}, ["m1", "m4"]), ({"k2": None}, ["m1", "m2", "m4"])):
        assert taken(s, "a", A, value, len(wanted)) == ({"a"}, wanted)
    for value in {Sym("k2"): UInt(10)}, {str(i): UInt(1) for i in range(17)}:   # (keys of a wrong type; too many)
        assert taken(s, "a", A, value, 4) == (set(), ["m1", "m2", "m3", "m4"])
    both = {Sym("p"): D(Sym("amqp:properties-filter"), {Sym("subject"): "none"})}
    assert taken(s, "a", A, {"k2": UInt(10)}, 0, both) == ({"a", "p"}, [])


@stream
def filters_in_sql(c, s):
    l = s.sender("/queues/st")
    l.go("", message=message("first", properties=[None] * 10 + ["g"]))
    for i in range(5000): l.put(str(i), settled=True)
    l.go("", message=message("last", properties=[None] * 10 + ["g"]))
    S = Sym("amqp:sql-filter")
    f = dict(first(), **{Sym("sql-filter"): D(S, "properties.group_id IS NOT NULL")})
    a, b = s.receiver("/queues/st", filter=f, settled=True), s.receiver("/queues/st", filter=f, settled=True)
    a.flow(3, drain=True); b.flow(3)
    got = {a.handle: [], b.handle: []}
    for _ in range(4): x = s.expect(TRANSFER, timeout=20); got[x[0]].append(sections(x.payload)[-1].value)
    assert list(got.values()) == [[b"first", b"last"]] * 2, got
    l.go("", message=message("one more", properties=[None] * 10 + ["g"]))
    x = s.expect(TRANSFER); assert x[0] == b.handle and sections(x.payload)[-1].value == b"one more"
    def left(filters):
        r = s.receiver("/queues/st", filter=filters)
        r.detach()
        return set(r.source[7] or {})
    by = lambda v, d=ULong(0x120): {Sym("sql-filter"): D(d, v)}
    assert left(by("TRUE")) == {"sql-filter"}, left(by("TRUE"))
    for bad in "@#$%^&", "FALSE FALSE": assert left(by(bad)) == set(), bad
    assert left(by("TRUE", Sym("apache.org:invalid:string"))) == set()
    both = dict(by("TRUE"), **{Sym("prop name"): D(Sym("amqp:properties-filter"), {Sym("subject"): "some subject"})})
    assert left(both) == {"sql-filter", "prop name"} or len(left(both)) == 1, left(both)


@stream
def sql_and_bloom_filter(c, s):
    l = s.sender("/queues/st")
    m = message("msg", header=[None, UByte(12)], annotations={Sym("x-stream-filter-value"): "v1"}, properties=[None, None, None, "v1"])
    assert l.go("", message=m).descriptor == ACCEPTED
    more = {Sym("my bloom filter"): D(Sym("rabbitmq:stream-filter"), "v1")}
    assert taken(s, "sql-filter", Sym("amqp:sql-filter"), "properties.subject = 'v1' AND header.priority > 10", 1, more) == (
        {"sql-filter", "my bloom filter"}, ["msg"])


# ---- requests to the management node, and frames, that are wrong

@test
def requests_that_are_wrong():
    """Each gets its answer, which stays short, whatever was in the request."""
    c = client()
    ask = Management(c.session())
    deep = Uuid(bytes(16))
    for _ in range(60): deep = [deep]
    X, Q = "/exchanges/x", "/queues/q"
    args = lambda a: {"arguments": a}
    for method, to, body, code in (
            ("PUT", X, args({"alternate-exchange": Int(42)}), 400), ("PUT", Q, args({"x-dead-letter-exchange": Int(42)}), 400),
            ("PUT", Q, args({"x-arg": Uuid(bytes(16))}), 400), ("PUT", Q, args({"k" * 256: "v"}), 400),
            ("PUT", Q, args({"x-arg": {"nested": Uuid(bytes(16))}}), 400), ("PUT", Q, args({"x-arg": deep}), 400),
            ("PUT", Q, {"not-a-real-property": deep}, 400), ("PUT", X, {"not-a-real-property": deep}, 400),
            ("POST", "/bindings", {"not-a-real-property": deep}, 400), ("GET", "/bindings?src=x&key=k", None, 400),
            ("GET", "/bindings?src=x&key=k&junk=" + "x" * 5000, None, 400), ("GET", "/" + "x" * 5000 + "%zz", None, 400),
            ("DELETE", "/bindings/" + "x" * 5000, None, 400), ("PUT", X, {"type": "x~p"}, 400)):
        got, why = ask(method, to, body)
        assert got == code and isinstance(why, str) and len(why.encode()) < 1000, (method, to[:40], got, str(why)[:300])
    assert why == "unknown exchange type 'x~p'", why
    for name in "%FF", "a%C3", "%C0%AF":
        assert ask("PUT", "/exchanges/" + name, {"type": "direct"}) == (400, "Bad name: not valid UTF-8")
    c.close()


@test
def frames_that_are_wrong():
    for raw, condition, text in ((struct.pack(">IBBH", 0, 2, 0, 0), "amqp:connection:framing-error", None),
                                 (struct.pack(">IBBH", 9, 2, 0, 0) + b"\xff", None, None)):
        c = client()
        c.raw(raw)
        f = c.expect(CLOSE)
        assert condition is None or f[0][0] == condition, f
        c.drop()
    c = client()
    c.raw(struct.pack(">IBBH", 8, 2, 0, 0) + struct.pack(">IBBHI", 12, 3, 0, 0, 7))   # empty ones, one with a longer header
    c.session()
    c.close()


if __name__ == "__main__": base.main()
