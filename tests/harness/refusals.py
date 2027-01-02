# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""What the broker refuses leaves nothing in its memory, nor what the management API does by a client within the broker.

    refusals.py all|<test>[,<test>] LOGDIR"""
import base64
import http.client
import json
import socket
import struct
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pika
from pika import frame, spec

import amqp10_client as amqp10
import stream_client as streams
from amqp10_client import Client, Refused as Refused10
from broker import Broker
from mqtt_client import Gone, Mqtt, Refused as RefusedMqtt
from ports import free_port
from stomp_client import Stomp

ROUNDS = 3
# What one refusal may leave, in bytes (new pages for other things are counted along).
MOST = 60
PLUGINS = ["rabbitmq_stomp", "rabbitmq_mqtt", "rabbitmq_stream", "rabbitmq_management", "rabbitmq_shovel_management",
           "rabbitmq_federation_management", "rabbitmq_stream_management", "rabbitmq_top", "rabbitmq_tracing"]
TESTS = {}


def test(rounds):
    def keep(f):
        TESTS[f.__name__] = (f, rounds)
        return f
    return keep


def connection(**kw): return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, **kw))


def refused_connection(**kw):
    try: connection(**kw)
    except pika.exceptions.AMQPError: return
    raise AssertionError("it was let in")


def at_once(n, act):
    """For what is only answered after a while."""
    with ThreadPoolExecutor(100) as pool: list(pool.map(act, range(n)))


def on_channels(n, code, act, **kw):
    """`act` on a channel, which it closes, of connection after connection: what refers to a connection would keep it, too."""
    for _ in range(n):
        c = connection(**kw)
        ch = c.channel()
        try:
            act(ch)
            c.process_data_events(time_limit=5)
            assert not ch.is_open, "nothing was refused"
        except pika.exceptions.ChannelClosed as e: assert e.reply_code == code, e
        c.close()


@test(600)
def unknown_vhost(n):
    for _ in range(n): refused_connection(virtual_host="nope")


@test(600)
def forbidden_vhost(n):
    for _ in range(n): refused_connection(credentials=pika.PlainCredentials("nobody", "nobody"))


@test(600)
def wrong_password(n):
    for _ in range(n): refused_connection(credentials=pika.PlainCredentials("guest", "no"))


@test(1500)
def unknown_queue(n): on_channels(n, 404, lambda ch: ch.queue_declare("nope", passive=True))


@test(1500)
def other_arguments(n): on_channels(n, 406, lambda ch: ch.queue_declare("q", durable=True, arguments={"x-max-length": 5}))


LITTLE = pika.PlainCredentials("little", "little")


@test(1500)
def forbidden_queue(n): on_channels(n, 403, lambda ch: ch.queue_declare("mine", durable=True), credentials=LITTLE)


@test(1500)
def forbidden_exchange(n):
    on_channels(n, 403, lambda ch: ch.basic_publish("amq.direct", "k", b"x"), credentials=LITTLE)


@test(1500)
def forbidden_topic(n):
    on_channels(n, 403, lambda ch: ch.basic_publish("amq.topic", "k", b"x"), credentials=LITTLE)


@test(1500)
def unknown_exchange_to_bind(n): on_channels(n, 404, lambda ch: ch.queue_bind("q", "nope", "k"))


def typed(*methods):
    """The bytes of a client that says all this without waiting for answers."""
    out = b"AMQP\x00\x00\x09\x01" + frame.Method(0, spec.Connection.StartOk({}, "PLAIN", b"\0guest\0guest", "en_US")).marshal()
    for m in spec.Connection.TuneOk(256, 131072, 0), spec.Connection.Open("/"): out += frame.Method(0, m).marshal()
    for m in (spec.Channel.Open(),) + methods: out += frame.Method(1, m).marshal()
    return out


# (Queues that come and go are written to the log of definitions, which grows until there is enough for a snapshot, so it takes many.)
@test(40000)
def unknown_exchange_to_bind_to_own(n):
    said = typed(spec.Queue.Declare(queue="", exclusive=True), spec.Queue.Bind(queue="", exchange="nope", routing_key="k"))
    closing = struct.pack(">HHH", spec.Channel.Close.INDEX >> 16, spec.Channel.Close.INDEX & 0xffff, 404)
    for _ in range(n):
        with socket.create_connection(("127.0.0.1", B.port), timeout=10) as s:
            s.sendall(said)
            heard = b""
            while closing not in heard:
                more = s.recv(65536)
                assert more, heard
                heard += more


@test(1500)
def unknown_queue_to_consume(n): on_channels(n, 404, lambda ch: ch.basic_consume("nope", lambda *a: None))


@test(1500)
def unknown_exchange_to_publish(n): on_channels(n, 404, lambda ch: ch.basic_publish("nope", "key", b"body"))


@test(1500)
def unknown_delivery_tag(n): on_channels(n, 406, lambda ch: ch.basic_ack(77))


@test(3000)
def links(n):
    def some(_):
        c = Client(B.port)
        s = c.session()
        for i in range(30):
            try: (s.sender if i % 2 else s.receiver)("/queues/absent")
            except Refused10: continue
            raise AssertionError("it was not refused")
        s.end()
        c.close()
    at_once(n // 30, some)


@test(600)
def unknown_vhost_1_0(n):
    def one(_):
        try: Client(B.port, vhost="nope")
        except Exception: return
        raise AssertionError("it was let in")
    at_once(n, one)


def stomp_errors(n, command, headers):
    for _ in range(n):
        c = Stomp(B.stomp_port)
        c.send(command, headers)
        c.expect("ERROR")
        c.close()


@test(3000)
def stomp_subscriptions(n): stomp_errors(n, "SUBSCRIBE", {"destination": "/amq/queue/nope", "id": "1"})


# (A queue is made for it, and goes again. What is written down of that is kept until there is enough for a snapshot,
# so it takes many.)
@test(20000)
def stomp_subscriptions_to_exchanges(n): stomp_errors(n, "SUBSCRIBE", {"destination": "/exchange/nope/k", "id": "1"})


@test(3000)
def stomp_messages(n): stomp_errors(n, "SEND", {"destination": "/exchange/nope/k"})


@test(3000)
def stomp_acknowledgements(n): stomp_errors(n, "ACK", {"id": "nope"})


@test(600)
def mqtt_passwords(n):
    def one(i):
        try: Mqtt(B.mqtt_port, "c%d" % i, password="no")
        except (RefusedMqtt, Gone): return
        raise AssertionError("it was let in")
    at_once(n, one)


# ---- the stream protocol

@test(3000)
def stream_passwords(n):
    def one(_):
        c = streams.StreamClient(B.stream_port, open=False)
        c.hello()
        c.handshake()
        assert c.login("guest", "no") == streams.AUTH_FAILURE
        c.drop()
    at_once(n, one)


@test(3000)
def stream_vhosts(n):
    def one(_):
        c = streams.StreamClient(B.stream_port, open=False)
        c.hello()
        c.handshake()
        assert c.login() == streams.OK
        c.expect(streams.TUNE)
        c.tune(1 << 20, 0)
        assert c.ask(streams.OPEN, streams.text("nope"))[0] == streams.NO_VHOST
        c.drop()
    at_once(n, one)


def on_stream(name, code, act, user="guest", rounds=6000):
    """`act` again and again, on connections that each do it a hundred times."""
    def run(n):
        for _ in range(n // 100):
            c = streams.StreamClient(B.stream_port, user=user, password=user)
            for _ in range(100):
                got = act(c)
                assert got == code, got
            c.close()
    TESTS["stream_" + name] = (run, rounds)


def first(answer): return answer[0]


on_stream("subscribe", streams.NO_STREAM, lambda c: c.subscribe(1, "nope"))
on_stream("subscribe_queue", streams.NO_STREAM, lambda c: c.subscribe(1, "q"))
on_stream("subscribe_forbidden", streams.REFUSED, lambda c: c.subscribe(1, "s"), "little")
on_stream("unsubscribe", streams.NO_ID, lambda c: c.unsubscribe(9))
on_stream("declare", streams.NO_STREAM, lambda c: c.declare(1, "nope", "me"))
on_stream("declare_forbidden", streams.REFUSED, lambda c: c.declare(1, "s", "me"), "little")
on_stream("undeclare", streams.NO_PUBLISHER, lambda c: c.undeclare(9))
on_stream("create", streams.PRECONDITION, lambda c: c.create("other", max_age="nonsense"))
on_stream("create_again", streams.EXISTS, lambda c: c.create("s"))
on_stream("create_forbidden", streams.REFUSED, lambda c: c.create("mine"), "little")
on_stream("delete", streams.NO_STREAM, lambda c: c.delete("nope"))
on_stream("delete_forbidden", streams.REFUSED, lambda c: c.delete("s"), "little")
on_stream("create_super", streams.PRECONDITION, lambda c: c.create_super("many", ["a", "a"], ["0", "1"]))
on_stream("delete_super", streams.NO_STREAM, lambda c: c.delete_super("nope"))
on_stream("metadata", streams.NO_STREAM, lambda c: c.metadata("nope")[1]["nope"][0])
on_stream("sequence", streams.NO_STREAM, lambda c: first(c.sequence("me", "nope")))
on_stream("offset", streams.NO_STREAM, lambda c: first(c.stored("me", "nope")))
on_stream("no_offset", streams.NO_OFFSET, lambda c: first(c.stored("me", "s")))
on_stream("stats", streams.NO_STREAM, lambda c: first(c.ask(streams.STATS, streams.text("nope"))))
on_stream("route", streams.NO_STREAM, lambda c: first(c.ask(streams.ROUTE, streams.text("k") + streams.text("nope"))))
on_stream("partitions", streams.NO_STREAM, lambda c: first(c.ask(streams.PARTITIONS, streams.text("nope"))))


def published(c):
    c.publish(7, [b"a", b"b"])
    return c.errors()[1][0][1]


def credited(c):
    c.credit(7, 1)
    return c.credit_refused()[0]


on_stream("publish", streams.NO_PUBLISHER, published)
on_stream("credit", streams.NO_ID, credited)


@test(3000)
def stream_unknown_frames(n):
    def one(_):
        c = streams.StreamClient(B.stream_port)
        c.send(999, b"what")
        n, code = struct.unpack_from(">IH", c.expect(streams.CLOSE).body)
        assert code == streams.UNKNOWN_FRAME
        c.send(streams.CLOSE | 0x8000, struct.pack(">IH", n, streams.OK))
        c.drop()
    at_once(n, one)


# ---- the management API

def on_api(name, code, method, path, body=None, user="guest", password=None, rounds=4000):
    def run(n):
        said = base64.b64encode(("%s:%s" % (user, password or user)).encode()).decode()
        text = body if body is None or isinstance(body, str) else json.dumps(body)
        for _ in range(n // 100):
            c = http.client.HTTPConnection("127.0.0.1", B.management_port, timeout=10)
            for _ in range(100):
                c.request(method, "/api" + path, body=text, headers={"Authorization": "Basic " + said, "Content-Type": "application/json"})
                r = c.getresponse()
                heard = r.read()
                assert r.status == code, (r.status, heard)
            c.close()
    TESTS["api_" + name] = (run, rounds)


on_api("password", 401, "GET", "/overview", password="no", rounds=600)
on_api("user", 401, "GET", "/overview", user="nobody", rounds=1500)
on_api("administrators", 401, "GET", "/users", user="little", rounds=4000)
on_api("vhost", 404, "GET", "/queues/other", user="little")
on_api("path", 404, "GET", "/nope")
on_api("method", 405, "PUT", "/overview", {})
on_api("queue", 404, "GET", "/queues/%2F/nope")
on_api("queue_of_vhost", 404, "GET", "/queues/nope/nope")
on_api("queue_delete", 404, "DELETE", "/queues/%2F/nope")
on_api("queue_other", 400, "PUT", "/queues/%2F/q", {"durable": True, "arguments": {"x-max-length": 5}}, rounds=12000)
on_api("queue_arguments", 400, "PUT", "/queues/%2F/new", {"durable": True, "arguments": {"x-max-length": "many"}}, rounds=12000)
on_api("queue_json", 400, "PUT", "/queues/%2F/new", "{\"durable\": tru")
on_api("queue_kind", 400, "PUT", "/queues/%2F/new", {"durable": True, "arguments": {"x-queue-type": "nope"}}, rounds=12000)
on_api("queue_get", 404, "POST", "/queues/%2F/nope/get", {"count": 1, "ackmode": "ack_requeue_true", "encoding": "auto"})
on_api("queue_get_lacks", 400, "POST", "/queues/%2F/q/get", {"count": 1})
on_api("queue_purge", 404, "DELETE", "/queues/%2F/nope/contents")
on_api("exchange", 404, "GET", "/exchanges/%2F/nope")
on_api("exchange_kind", 400, "PUT", "/exchanges/%2F/new", {"type": "nope"}, rounds=12000)
on_api("publish", 404, "POST", "/exchanges/%2F/nope/publish", {"properties": {}, "routing_key": "k", "payload": "x", "payload_encoding": "string"})
on_api("publish_encoding", 400, "POST", "/exchanges/%2F/amq.direct/publish",
       {"properties": {}, "routing_key": "k", "payload": "%%", "payload_encoding": "base64"})
PUBLISHED = {"properties": {}, "routing_key": "k", "payload": "x", "payload_encoding": "string"}
on_api("publish_payload", 400, "POST", "/exchanges/%2F/amq.direct/publish", dict(PUBLISHED, payload=5))
on_api("publish_kind", 400, "POST", "/exchanges/%2F/amq.direct/publish", dict(PUBLISHED, payload_encoding="nope"))
on_api("publish_property", 400, "POST", "/exchanges/%2F/amq.direct/publish", dict(PUBLISHED, properties={"app_id": "a", "delivery_mode": "x"}))
on_api("publish_headers", 400, "POST", "/exchanges/%2F/amq.direct/publish", dict(PUBLISHED, properties={"headers": "x"}))
on_api("publish_lacks", 400, "POST", "/exchanges/%2F/amq.direct/publish", {"properties": {}})
on_api("queue_table", 400, "PUT", "/queues/%2F/new", {"durable": True, "arguments": "none"})
on_api("queue_flag", 400, "PUT", "/queues/%2F/new", {"durable": "maybe"})
on_api("queue_node", 400, "PUT", "/queues/%2F/new", {"durable": True, "node": "nope@nowhere"})
on_api("queue_action", 400, "POST", "/queues/%2F/q/actions", {"action": "nope"})
on_api("user_tags", 400, "PUT", "/users/new", {"password": "x", "tags": 5})
on_api("vhost_kind", 400, "PUT", "/vhosts/new", {"default_queue_type": "nope"})
on_api("vhosts_limit", 400, "PUT", "/vhost-limits/%2F/max-queues", {"value": "many"})
on_api("topic_permission", 400, "PUT", "/topic-permissions/%2F/guest", {"exchange": "amq.topic", "write": "("})
on_api("vhost_permissions", 404, "GET", "/vhosts/nope/permissions")
on_api("binding", 404, "POST", "/bindings/%2F/e/amq.direct/q/nope", {"routing_key": "k"}, rounds=12000)
on_api("connection", 404, "GET", "/connections/nope")
on_api("channel", 404, "GET", "/channels/nope")
on_api("node", 404, "GET", "/nodes/nope@nowhere")
on_api("policy", 400, "PUT", "/policies/%2F/p", {"pattern": "^a", "definition": {"nope": 1}})
on_api("policy_pattern", 400, "PUT", "/policies/%2F/p", {"pattern": "(", "definition": {"max-length": 1}})
on_api("parameter", 400, "PUT", "/parameters/nope/%2F/p", {"value": {}})
on_api("limit", 400, "PUT", "/vhost-limits/%2F/nope", {"value": 1})
on_api("user_lacks", 400, "PUT", "/users/new", {"password": "x"})
on_api("permission", 400, "PUT", "/permissions/%2F/nope", {"configure": ".*", "write": ".*", "read": ".*"})
on_api("definitions", 400, "POST", "/definitions", {"queues": [{"name": "x"}]}, rounds=1500)
on_api("sort", 400, "GET", "/queues?page=nope&page_size=10")
on_api("shovel", 404, "GET", "/shovels/vhost/%2F/nope")
on_api("shovel_restart", 404, "DELETE", "/shovels/vhost/%2F/nope/restart")
on_api("shovel_uri", 400, "PUT", "/parameters/shovel/%2F/new", {"value": {"src-uri": "nope://", "dest-uri": "amqp://", "src-queue": "a",
                                                                          "dest-queue": "b"}})
on_api("federation_restart", 404, "DELETE", "/federation-links/vhost/%2F/nope/node/restart")
on_api("stream_connection", 404, "GET", "/stream/connections/%2F/nope")
on_api("stream_publishers", 404, "GET", "/stream/publishers/%2F/nope")
on_api("top", 404, "GET", "/top/nope@nowhere")
on_api("process", 404, "GET", "/process/nope")
on_api("trace", 404, "GET", "/traces/%2F/nope")
on_api("trace_format", 400, "PUT", "/traces/%2F/new", {"format": "nope", "pattern": "#"})
on_api("trace_file", 404, "GET", "/trace-files/nope")
on_api("trace_file_delete", 404, "DELETE", "/trace-files/nope")
on_api("flag", 400, "PUT", "/feature-flags/nope/enable", {})
on_api("sessions", 404, "GET", "/connections/nope/sessions")


def does(name, *asked, rounds=8000):
    """Requests that are granted."""
    def run(n):
        said = {"Authorization": "Basic " + base64.b64encode(b"guest:guest").decode(), "Content-Type": "application/json"}
        for _ in range(n // 100):
            c = http.client.HTTPConnection("127.0.0.1", B.management_port, timeout=10)
            for _ in range(100):
                for method, path, body in asked:
                    c.request(method, "/api" + path, body=None if body is None else json.dumps(body), headers=said)
                    r = c.getresponse()
                    heard = r.read()
                    assert r.status < 300, (r.status, heard)
            c.close()
    TESTS["done_" + name] = (run, rounds)


GOT = {"count": 1, "ackmode": "ack_requeue_false", "encoding": "auto"}
does("aliveness", ("GET", "/aliveness-test/%2F", None), rounds=12000)
does("get", ("POST", "/queues/%2F/q/get", GOT))
does("publish", ("POST", "/exchanges/%2F/amq.default/publish", dict(PUBLISHED, routing_key="q")), ("POST", "/queues/%2F/q/get", GOT))
does("unrouted", ("POST", "/exchanges/%2F/amq.direct/publish", PUBLISHED))
does("queue_again", ("PUT", "/queues/%2F/q", {"durable": True}))
does("purge", ("DELETE", "/queues/%2F/q/contents", None))
does("queue", ("PUT", "/queues/%2F/x", {"durable": True}), ("DELETE", "/queues/%2F/x", None))
does("exchange", ("PUT", "/exchanges/%2F/x", {"type": "direct"}), ("DELETE", "/exchanges/%2F/x", None))
does("binding", ("POST", "/bindings/%2F/e/amq.direct/q/q", {"routing_key": "k"}), ("DELETE", "/bindings/%2F/e/amq.direct/q/q/k", None))

# ---- AMQP 1.0

def on_10(name, act, rounds=3000, user="guest"):
    """`act(client)` is refused, and does for the session or the connection."""
    def run(n):
        def one(_):
            c = Client(B.port, user=user, password=user)
            act(c)
            c.drop()
        with ThreadPoolExecutor(8) as pool: list(pool.map(one, range(n)))
    TESTS["amqp10_" + name] = (run, rounds)


def ends(c, code, condition):
    f = c.expect(code)
    assert f[0].value[0] == condition, f


def unknown_handle(c):
    s = c.session()
    s.send(amqp10.TRANSFER, [amqp10.UInt(9), amqp10.UInt(0), b"t", amqp10.UInt(0), True], b"")
    ends(c, amqp10.END, "amqp:session:unattached-handle")


def handle_twice(c):
    s = c.session()
    s.sender("/queues/q", handle=3)
    try: s.sender("/queues/q", handle=3, name="b")
    except Refused10 as e: assert "handle-in-use" in str(e), e
    else: raise AssertionError("it was not refused")


def no_message(c):
    l = c.session().sender("/queues/q")
    l.put("", message=b"\x00\x53\x75\xff")
    f = c.next(amqp10.DETACH) if c.nothing(0) else c.next()
    assert f.code in (amqp10.DETACH, amqp10.END), f


def no_frame(c):
    c.raw(struct.pack(">IBBH", 11, 2, 0, 0) + b"\xff\xff\xff")
    f = c.next(amqp10.CLOSE)
    assert f[0] is not None, f


on_10("unknown_handle", unknown_handle)
on_10("handle_twice", handle_twice)
on_10("no_message", no_message)
on_10("no_frame", no_frame)


def in_session(name, act, rounds=6000, user="guest"):
    def run(n):
        def some(_):
            c = Client(B.port, user=user, password=user)
            s = c.session()
            act(s, n // 40)
            s.end()
            c.close()
        with ThreadPoolExecutor(8) as pool: list(pool.map(some, range(40)))
    TESTS["amqp10_" + name] = (run, rounds)


def asks(code, method, to, body=None):
    def act(s, n):
        m = amqp10.Management(s, credit=100)
        for i in range(n):
            got = m(method, to, body)
            assert got[0] == code, got
            m.receiver.flow(100)
    return act


ARGUMENTS = {"durable": True, "exclusive": False, "auto_delete": False, "arguments": {"x-max-length": amqp10.ULong(5)}}
in_session("ask_queue", asks(404, "GET", "/queues/nope"))
in_session("ask_other", asks(409, "PUT", "/queues/q", ARGUMENTS))
in_session("ask_purge", asks(404, "DELETE", "/queues/nope/messages"))
in_session("ask_exchange_kind", asks(400, "PUT", "/exchanges/new", {"type": "nope", "durable": True, "auto_delete": False, "internal": False,
                                                                      "arguments": {}}))
in_session("ask_binding", asks(400, "POST", "/bindings", {"source": "nope", "binding_key": "k", "destination_queue": "q", "arguments": {}}))


def unrouted(s, n):
    l = s.sender("/exchanges/amq.direct/nothing")
    for _ in range(n): assert l.go("x").descriptor == amqp10.RELEASED


def unaddressed(s, n):
    l = s.sender(None, target=amqp10.D(amqp10.TARGET, [None]))
    for _ in range(n):
        got = l.go("", message=amqp10.message(b"x", properties=[None, None, "/queues/nope"]))
        assert got.descriptor in (amqp10.RELEASED, amqp10.REJECTED), got


def too_long(s, n):
    l = s.sender("/queues/full")
    for _ in range(n): assert l.go("x").descriptor == amqp10.REJECTED


in_session("unrouted", unrouted)
in_session("unaddressed", unaddressed)
in_session("too_long", too_long)


def forbidden_link(c):
    c.session().send(amqp10.ATTACH, ["r", amqp10.UInt(0), amqp10.RECEIVER, amqp10.UByte(0), None, amqp10.D(amqp10.SOURCE, ["/queues/q"]),
                                     amqp10.D(amqp10.TARGET, [])])
    ends(c, amqp10.END, "amqp:unauthorized-access")


def unknown_request(c):
    m = amqp10.Management(c.session())
    m.ask("GET", "/nope")
    ends(c, amqp10.END, "amqp:internal-error")


on_10("forbidden_link", forbidden_link, user="little")
on_10("unknown_request", unknown_request)


def main():
    global B
    names = list(TESTS) if sys.argv[1] == "all" else sys.argv[1].split(",")
    if len(names) > 1:
        # (each in a program of its own, with a broker of its own)
        with ThreadPoolExecutor(3) as pool:
            codes = list(pool.map(lambda n: subprocess.run([sys.executable, "-W", "ignore", __file__, n, sys.argv[2]]).returncode, names))
        print("%d of %d failed" % (sum(c != 0 for c in codes), len(codes)))
        return any(codes)
    failed = 0
    for name in names:
        act, n = TESTS[name]
        stomp, mqtt = free_port(), free_port()
        ports = "stomp.listeners.tcp.1 = 127.0.0.1:%d\nmqtt.listeners.tcp.1 = 127.0.0.1:%d\n" % (stomp, mqtt)
        with Broker("%s/refusals-%s.log" % (sys.argv[2], name), plugins=PLUGINS, config=ports) as B:
            B.stomp_port, B.mqtt_port = stomp, mqtt
            B.tool("add_user", "nobody", "nobody")
            B.tool("add_user", "little", "little")
            B.tool("set_user_tags", "little", "management")
            B.tool("set_permissions", "little", "^$", "^amq.topic$", "^$")
            B.tool("set_topic_permissions", "little", "amq.topic", "^other$", "^$")
            c = connection()
            ch = c.channel()
            ch.queue_declare("q", durable=True)
            ch.queue_declare("full", durable=True, arguments={"x-max-length": 0, "x-overflow": "reject-publish"})
            ch.queue_declare("s", durable=True, arguments={"x-queue-type": "stream"})
            c.close()
            act(n)
            left = []
            for _ in range(ROUNDS):
                time.sleep(3)
                was = B.own_kb()
                act(n)
                time.sleep(3)
                left.append((B.own_kb() - was) * 1024 // n)
            isFine = sorted(left)[ROUNDS // 2] <= MOST
            failed += not isFine
            print("%s %s: bytes for each %s" % ("ok  " if isFine else "FAIL", name, left), flush=True)
    return failed > 0


if __name__ == "__main__": sys.exit(main())
