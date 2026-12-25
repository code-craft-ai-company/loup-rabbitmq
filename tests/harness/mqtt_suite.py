#!/usr/bin/env python3
"""MQTT, after upstream's v5_SUITE, mqtt_shared_SUITE, auth_SUITE, reader_SUITE, retainer_SUITE, protocol_interop_SUITE and others.
Needs `pip install pika`; run tools/build.sh first.

    mqtt_suite.py all|<test> LOGDIR [web]

With `web`, all that these say goes by WebSockets."""
import functools, json, os, socket, struct, sys, threading, time, traceback, urllib.parse, urllib.request
import pika
from broker import Broker
from mqtt_client import (CONNACK, CONNECT, DISCONNECT, PINGRESP, PUBLISH, PUBACK, SUBSCRIBE, UNSUBSCRIBE, Gone, Mqtt, Refused,
    packet,
                         props, text, varint)

TESTS = []
OVER_WEB = sys.argv[3:] == ["web"]
FOREVER = 0xffffffff


def test(f=None, tcp_only=False, versions=None, **conf):
    def add(f):
        for v in versions or [None]:
            name = f.__name__ + ("_v%d" % v if v else "")
            TESTS.append((name, functools.partial(f, version=v) if v else f, conf, tcp_only))
        return f
    return add(f) if f else add


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def eventually(f, want, seconds=10):
    until = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        assert time.time() < until, (got, want)
        time.sleep(0.05)


class MqttBroker(Broker):
    def __init__(self, log, config="", plugins=()):
        self.mqtt_port, self.metrics_port, self.web_port = free_port(), free_port(), free_port()
        plugins = list(plugins)
        if OVER_WEB:
            plugins += ["rabbitmq_web_mqtt"]
            config += "\nweb_mqtt.tcp.port = %d\n" % self.web_port
        super().__init__(log, plugins=["rabbitmq_mqtt", "rabbitmq_management", "rabbitmq_prometheus"] + plugins,
                         config="mqtt.listeners.tcp.1 = 127.0.0.1:%d\nprometheus.tcp.port = %d\n%s"
                                % (self.mqtt_port, self.metrics_port, config))
        self.amqp, self.log_file = None, log

    def client(self, id="", version=5, **more):
        return Mqtt(self.web_port if OVER_WEB else self.mqtt_port, id, version, web=OVER_WEB, **more)

    def refused(self, code, id="c", version=5, **more):
        begun = time.time()
        try:
            self.client(id, version, **more)
        except Refused as e:
            assert e.code == code, (e.code, code)
            return time.time() - begun
        raise AssertionError("let in")

    @property
    def channel(self):
        if self.amqp is None or self.amqp.is_closed:
            self.amqp = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", self.port))
        return self.amqp.channel()

    def ctl(self, *args, **more):
        code, out, err = self.tool(*args, **more)
        assert code == 0, (args, out, err)
        return out

    def api(self, path, method="GET", body=None):
        r = urllib.request.Request("http://127.0.0.1:%d/api/%s" % (self.management_port, path), method=method,
                                   data=None if body is None else json.dumps(body).encode(),
                                   headers={"Authorization": "Basic Z3Vlc3Q6Z3Vlc3Q=", "Content-Type": "application/json"})
        data = urllib.request.urlopen(r, timeout=10).read()
        return json.loads(data) if data else None

    def queues(self, vhost="/"):
        out = self.ctl("list_queues", "-q", "-p", vhost, "--formatter", "json", "name", "type", "durable", "exclusive",
            "auto_delete",
                       "messages_ready", "messages_unacknowledged", "consumers", "arguments")
        return {q["name"]: q for q in json.loads(out)}

    def expires(self, id, qos):
        return self.queues()["mqtt-subscription-%sqos%d" % (id, qos)]["arguments"].get("x-expires")

    def bindings(self, vhost="/"):
        out = json.loads(self.ctl("list_bindings", "-q", "-p", vhost, "--formatter", "json"))
        return sorted((b["destination_name"], b["routing_key"]) for b in out if b["source_name"] == "amq.topic")

    def metrics(self):
        return urllib.request.urlopen("http://127.0.0.1:%d/metrics" % self.metrics_port, timeout=10).read().decode()

    def counter(self, name, protocol, kind=None):
        want = 'rabbitmq_global_%s{protocol="%s"' % (name, protocol)
        if kind:
            want += ',queue_type="%s"' % kind
        for line in self.metrics().split("\n"):
            if line.startswith(want + "}"):
                return float(line.split(" ")[-1])
        raise AssertionError((name, want))

    def dead(self, why, strategy="disabled"):
        want = 'rabbitmq_global_messages_dead_lettered_%s_total{queue_type="rabbit_classic_queue",dead_letter_strategy="%s"}' % (why, strategy)
        for line in self.metrics().split("\n"):
            if line.startswith(want):
                return float(line.split(" ")[-1])
        raise AssertionError(want)

    def logged(self, *texts):
        def found():
            with open(self.log_file, errors="replace") as f:
                all = f.read()
            return [t for t in texts if t not in all]
        eventually(found, [], 5)

    def set(self, *args):
        self.ctl("set_permissions", "guest", *args)

    def full(self):
        self.set(".*", ".*", ".*")


# ---- packets

@test(versions=[3, 4, 5])
def hello(b, version):
    c = b.client("me", version)
    assert not c.present
    if version == 5:
        assert c.props == {"max_qos": 1, "alias_max": 16, "max_packet": 16777216, "shared": 0, "session_expiry": 0}, c.props
    assert c.subscribe(("a/b", 1), ("c/#", 0)) == [1, 0]
    assert c.publish("a/b", "one", 1) == 0
    c.publish("c/d/e", "two")
    m = c.message("one")
    assert (m.topic, m.qos, m.retain, m.dup, m.props) == ("a/b", 1, False, False, {}), m
    m = c.message("two")
    assert (m.topic, m.qos, m.retain, m.dup) == ("c/d/e", 0, False, False), m
    c.ping()
    assert c.unsubscribe("a/b", "nope") == ([0, 17] if version == 5 else [])
    c.publish("a/b", "three", 1)
    c.nothing()
    c.disconnect()
    eventually(b.queues, {})
    b.logged("Accepted %sMQTT connection 127.0.0.1:" % ("Web " if OVER_WEB else ""), " for client ID me")


@test(tcp_only=True)
def packets_in_pieces(b):
    c = b.client("c", connects=False)
    for x in packet(CONNECT, 0, text("MQTT") + b"\5\xc2\0\0" + b"\0" + text("c") + text("guest") + text("guest")):
        c.raw(bytes([x]))
    assert c._await(CONNACK).b[:2] == b"\0\0"
    body = b"x" * 70000
    whole = packet(SUBSCRIBE, 2, b"\0\7\0" + text("a") + b"\0") + packet(PUBLISH, 0, text("a") + b"\0" + body) * 3
    for i in range(0, len(whole), 9999):
        c.raw(whole[i:i + 9999])
        time.sleep(0.002)
    for _ in range(3):
        c.message(body)
    c.disconnect()


@test
def broken_packets(b):
    ok = lambda: b.client("x")
    # what is first has to be a CONNECT
    c = b.client("x", connects=False)
    c.raw(packet(PUBLISH, 0, text("a") + b"\0"))
    c.gone()
    # the version is not known
    c = b.client("x", connects=False)
    c.raw(packet(CONNECT, 0, text("MQTT") + b"\6\2\0\0" + text("x")))
    c.gone()
    # a second CONNECT
    c = ok()
    c.raw(packet(CONNECT, 0, text("MQTT") + b"\5\2\0\0\0" + text("x")))
    try:
        c.gone()
    except AssertionError as e:
        assert e.args[0][0] is not None
    # topics that are not UTF-8, or with a wildcard, or empty without an alias; a packet that is too short
    for body in [struct.pack("!H", 2) + b"\xff\xfe\0", b"\0\5ab"]:
        c = ok()
        c.raw(packet(PUBLISH, 0, body))
        try:
            c.gone()
        except AssertionError as e:
            assert e.args[0][0] in (129, 130, 144), e
    # properties that are not for a PUBLISH
    for more in [{"request_problem": 1}, {"request_response": 1}, {"response_info": "x"}, {"server_reference": "x"},
                 {"session_expiry": 60}, {"will_delay": 60}, {"subscription_id": 1}]:
        c = ok()
        c.publish("t", "no", **more)
        try:
            c.gone()
        except AssertionError as e:
            assert e.args[0][0] in (129, 130), (more, e)
    ok().disconnect()
    assert b.client("c", connects=False)


@test(config="mqtt.max_packet_size_authenticated = 500")
def packets_too_large(b):
    c = b.client("c")
    assert c.props["max_packet"] == 500
    c.publish("t", b"x" * 501)
    c.gone(149)
    for v in [3, 4]:
        c = b.client("c", v)
        c.publish("t", b"x" * 501)
        c.gone()


@test(config="mqtt.max_packet_size_unauthenticated = 500")
def packets_too_large_before(b):
    b.client("c", will=("w", b"x" * 250)).disconnect()
    c = b.client("c", connects=False)
    c.connect(will=("w", b"x" * 501), reads=False)
    c.gone()
    big = b.client("c")
    big.subscribe("t")
    big.publish("t", b"x" * 100000)
    big.message(b"x" * 100000)


@test(config="mqtt.max_topic_filters_per_packet = 2", versions=[4, 5])
def many_filters(b, version):
    c = b.client("c", version)
    assert c.subscribe("t/1", "t/2") == [0, 0]
    try:
        c.subscribe("t/3", "t/4", "t/5")
        assert False
    except Gone as e:
        assert e.code == (151 if version == 5 else None), e.code


# ---- who may come in

@test
def logins(b):
    b.ctl("add_user", "ann", "secret")
    assert b.refused(134, user="ann", password="wrong") > 2.5
    b.logged("MQTT connection failed: access refused for user 'ann':", "with Connect Reason Code 134" if not OVER_WEB else ": 134")
    assert b.refused(4, version=4, user="ann", password="wrong") > 2.5
    b.refused(134, user="ann", password=None)
    b.logged("MQTT login failed for user 'ann': no password provided")
    b.refused(134, user="ann", password="")
    # she has no permissions for the virtual host
    b.refused(135, user="ann", password="secret")
    b.logged("MQTT connection failed: access refused for user 'ann' to vhost '/'")
    b.refused(5, version=4, user="ann", password="secret")
    b.refused(134, user="nope:guest")
    b.logged("MQTT connection failed: virtual host 'nope' does not exist")
    b.ctl("add_vhost", "v")
    b.ctl("set_permissions", "-p", "v", "ann", ".*", ".*", ".*")
    c = b.client("c", user="v:ann", password="secret")
    c.subscribe("t")
    assert list(b.queues("v")) == ["mqtt-subscription-cqos0"]
    c.disconnect()
    b.client("c", user=None, password=None).disconnect()
    b.refused(140, auth_method="OTP", auth_data=b"1")
    b.logged('Extended authentication (method <<"OTP">>) is not supported')


@test(config="mqtt.allow_anonymous = false")
def no_anonymous(b):
    b.refused(134, user=None, password=None)
    b.logged("MQTT login failed: no credentials provided")


@test(config="mqtt.vhost = other")
def vhosts(b):
    b.refused(134)
    b.ctl("add_vhost", "other")
    b.ctl("set_permissions", "-p", "other", "guest", ".*", ".*", ".*")
    b.ctl("add_vhost", "a:b")
    b.ctl("set_permissions", "-p", "a:b", "guest", ".*", ".*", ".*")
    c = b.client("c")
    c.subscribe("t")
    assert len(b.queues("other")) == 1
    d = b.client("c", user="a:b:guest")
    d.subscribe("t")
    # (the client id is its own in each virtual host)
    c.ping()
    assert len(b.queues("a:b")) == 1
    b.ctl("add_vhost", "mapped")
    b.ctl("set_permissions", "-p", "mapped", "guest", ".*", ".*", ".*")
    b.ctl("set_global_parameter", "mqtt_port_to_vhost_mapping",
        json.dumps({str(b.web_port if OVER_WEB else b.mqtt_port): "mapped", "1": "x"}))
    e = b.client("c")
    e.subscribe("t")
    assert len(b.queues("mapped")) == 1
    f = b.client("f", user="other:guest")
    f.subscribe("t")
    assert len(b.queues("other")) == 2


@test
def client_ids(b):
    for v in [3, 4]:
        b.refused(2, "", v, clean=False)
    b.logged("MQTT client ID must be provided for non-clean session in MQTT v4")
    c, d = b.client("", clean=False), b.client("")
    assert len(c.props["client_id"]) == 22 and c.props["client_id"] != d.props["client_id"], (c.props, d.props)
    assert "client_id" not in b.client("x").props
    b.client("", 4)
    b.client("ü/" * 30).ping()


@test
def limits(b):
    b.ctl("set_vhost_limits", json.dumps({"max-connections": 1}))
    c = b.client("a")
    b.refused(151, "b")
    b.refused(5, "b", 4)
    b.logged("MQTT connection failed: connection limit 1 is reached for vhost '/'")
    b.ctl("clear_vhost_limits")
    b.ctl("set_user_limits", "guest", json.dumps({"max-connections": 1}))
    b.refused(151, "b")
    b.logged("MQTT connection failed: connection limit 1 is reached for user guest")
    b.ctl("clear_user_limits", "guest", "all")
    b.ctl("set_vhost_limits", json.dumps({"max-queues": 1}))
    assert c.subscribe("t") == [0]
    d = b.client("d")
    d.raw(packet(SUBSCRIBE, 2, b"\0\1\0" + text("a") + b"\0" + text("b") + b"\1"))
    r = d._await(9)
    assert r.b == b"\0\1\0\x97\x97", r.b
    d.gone()
    b.logged("cannot declare queue 'mqtt-subscription-dqos0': queue limit")


@test(tcp_only=True)
def strangers(b):
    s = socket.create_connection(("127.0.0.1", b.mqtt_port))
    s.sendall(b"\x16\x03\x01\x02\x00\x01\x00")
    s.settimeout(5)
    assert s.recv(10) == b""
    b.logged("MQTT detected TLS ClientHello from 127.0.0.1:")
    s = socket.create_connection(("127.0.0.1", b.mqtt_port))
    s.settimeout(15)
    begun = time.time()
    assert s.recv(10) == b"" and 9 < time.time() - begun < 12
    b.logged("(login timeout)")


# ---- sessions

@test(versions=[3, 4, 5])
def sessions(b, version):
    keep = {"session_expiry": 100} if version == 5 else {}
    p = b.client("p", version)
    c = b.client("c", version, clean=False, **keep)
    assert not c.present
    assert c.subscribe(("t/0", 0), ("t/1", 1)) == [0, 1]
    c.disconnect()
    for t in ["t/0", "t/1"]:
        for qos in [0, 1]:
            p.publish(t, "%s %d" % (t, qos), qos)
    c = b.client("c", version, clean=False, **keep)
    assert c.present
    got = sorted((c.message().payload.decode() for _ in range(4)))
    assert got == ["t/0 0", "t/0 1", "t/1 0", "t/1 1"], got
    p.publish("t/1", "more", 1)
    c.expect("t/1", "more")
    assert b.expires("c", 1) == (100000 if version == 5 else 86400000), b.expires("c", 1)
    c.disconnect()
    c = b.client("c", version, clean=True)
    assert not c.present and b.queues() == {}
    c.subscribe("x", ("y", 1))
    q = b.queues()
    assert {(k, v["type"], v["exclusive"], v["durable"], v["auto_delete"]) for k, v in q.items()} == {
        ("mqtt-subscription-cqos0", "MQTT QoS 0", True, True, False), ("mqtt-subscription-cqos1", "classic", True, True, False)}, q
    c.drop()
    eventually(b.queues, {})


@test
def session_expiry(b):
    # zero stays zero
    c = b.client("c", session_expiry=0)
    c.subscribe(("t", 1))
    c.disconnect(0, session_expiry=60)
    assert not b.client("c", clean=False).present
    b.logged("MQTT protocol error: Ignoring requested Session Expiry Interval 60 in DISCONNECT because it was 0 in CONNECT.")
    # less, none, for ever
    c = b.client("c", session_expiry=100)
    assert c.props["session_expiry"] == 100
    c.subscribe(("t/0", 0), ("t/1", 1))
    assert b.expires("c", 0) == b.expires("c", 1) == 100000
    c.disconnect(0, session_expiry=1)
    eventually(b.queues, {}, 5)
    c = b.client("c", session_expiry=60)
    c.subscribe(("t/0", 0), ("t/1", 1))
    c.disconnect(0, session_expiry=0)
    eventually(b.queues, {}, 5)
    c = b.client("c", clean=False, session_expiry=60)
    c.subscribe(("t/0", 0), ("t/1", 1))
    c.disconnect()
    c = b.client("c", clean=False, session_expiry=1)
    assert c.present and b.expires("c", 0) == b.expires("c", 1) == 1000
    time.sleep(1.5)
    assert len(b.queues()) == 2
    c.disconnect()
    eventually(b.queues, {}, 5)


@test(config="mqtt.max_session_expiry_interval_seconds = infinity")
def session_for_ever(b):
    c = b.client("c", session_expiry=FOREVER)
    assert c.props["session_expiry"] == FOREVER
    c.subscribe(("t/0", 0), ("t/1", 1))
    assert b.expires("c", 0) is None and b.expires("c", 1) is None
    c.disconnect()
    c = b.client("c", clean=False)
    assert c.present and b.expires("c", 0) == 0
    c.disconnect()
    eventually(b.queues, {}, 5)
    c = b.client("c", session_expiry=1)
    c.subscribe(("t/0", 0), ("t/1", 1))
    c.disconnect(0, session_expiry=FOREVER)
    eventually(lambda: b.expires("c", 1), None)
    assert b.client("c", clean=False).present


@test(config="mqtt.max_session_expiry_interval_seconds = 1")
def session_is_limited(b):
    c = b.client("c", session_expiry=FOREVER)
    assert c.props["session_expiry"] == 1
    d = b.client("d", 4, clean=False)
    d.subscribe(("t/0", 0), ("t/1", 1))
    d.disconnect()
    time.sleep(0.3)
    assert len(b.queues()) == 2
    eventually(b.queues, {}, 5)


@test
def sessions_survive_a_restart(b):
    c = b.client("c", clean=False, session_expiry=500)
    c.subscribe(("t1", 0, {"nl": 1}), ("t2", 1, {"rap": 1}), subscription_id=99)
    n = b.client("n", will=("w", "will", 1, True))
    n.subscribe(("t2", 1))
    n.publish("t2", "kept", 1)
    n.publish("t2", "gone", 0)
    c.expect("t2", "kept", "gone")
    c.disconnect()
    n.publish("t2", "waits", 1)
    b.restart()
    eventually(lambda: list(b.queues()), ["mqtt-subscription-cqos0", "mqtt-subscription-cqos1"])
    c = b.client("c", clean=False)
    assert c.present
    m = c.message("waits")
    assert m.props == {"subscription_id": [99]} and m.qos == 1, m
    c.publish("t1", "mine")
    c.publish("t2", "m2", retain=True)
    m = c.message("m2")
    assert (m.retain, m.qos, m.props) == (True, 0, {"subscription_id": [99]}), m
    c.nothing()


@test
def taken_over(b):
    a = b.client("c", session_expiry=60)
    a.subscribe(("t", 1))
    c = b.client("c", clean=False, session_expiry=60)
    assert c.present
    a.gone(142)
    b.logged("MQTT disconnecting client" if not OVER_WEB else "Web MQTT disconnecting a client with duplicate ID 'c'")
    c.publish("t", "x", 1)
    c.expect("t", "x")
    d = b.client("c", 4)
    c.gone(142)
    assert not d.present and b.queues() == {}
    e = b.client("c")
    d.gone()
    for i in range(30):
        f = b.client("c", clean=False, session_expiry=60)
        f.subscribe(("t", i % 2))
        e.gone(142)
        e = f


@test
def versions_change(b):
    p = b.client("p")
    for old, new in [(3, 5), (5, 3), (4, 5), (5, 4)]:
        for qos in [0, 1]:
            c = b.client("c", old, clean=False, **({"session_expiry": 60} if old == 5 else {}))
            assert c.subscribe(("t", qos)) == [qos]
            c.disconnect()
            p.publish("t", "between", 1)
            c = b.client("c", new, clean=False, **({"session_expiry": 60} if new == 5 else {}))
            assert c.present
            p.publish("t", "after", 1)
            c.expect("t", "between", "after")
            c.nothing(0.1)
            assert b.bindings() == [("mqtt-subscription-cqos%d" % qos, "t")]
            if new == 5:
                assert c.subscribe(("t", 1, {"nl": 1})) == [1]
                c.publish("t", "local", 1)
                c.nothing(0.1)
            assert c.unsubscribe("t") == ([0] if new == 5 else [])
            p.publish("t", "nobody's", 1)
            c.nothing(0.1)
            assert b.bindings() == []
            b.client("c").disconnect()
    c = b.client("c", 4, clean=False)
    c.subscribe("t")
    c.disconnect()
    b.set(".*", "", ".*")
    b.refused(135, "c", clean=False, session_expiry=60)
    b.full()
    assert b.client("c", clean=False).present


# ---- subscriptions

@test
def topics(b):
    c = b.client("c")
    assert c.subscribe("+/+", "a/#", "/x", "$SYS/y", "うさぎ", "a.b/c") == [0] * 6
    for t in ["a/b", "x/y", "/x", "うさぎ", "a.b/c", "a"]:
        c.publish(t, "m")
        m = c.message("m")
        # (a dot is a slash to AMQP 0-9-1, so it comes as one)
        assert m.topic == t.replace(".", "/") if "." not in t else m.topic in (t, "a/b/c"), m
    c.publish("a/b/c/d", "deep")
    c.expect("a/b/c/d", "deep")
    c.publish("b", "none")
    c.nothing()


@test
def subscribe_again(b):
    c = b.client("c")
    c.publish("t", "retained", 1, retain=True)
    for qos in [0, 0, 1, 1, 0]:
        assert c.subscribe(("t", qos)) == [qos]
        m = c.message("retained")
        assert m.retain and m.qos == qos and m.topic == "t", m
        c.publish("t", "new", 1)
        m = c.message("new")
        assert not m.retain and m.qos == qos, m
        c.nothing(0.1)
    assert b.queues()["mqtt-subscription-cqos1"]["consumers"] == 1
    # without a pause in the messages, and none are lost
    p, going, n = b.client("p"), [True], [0]

    def publish():
        while going[0]:
            n[0] += 1
            assert p.publish("s", str(n[0]), 1) == 0
    c.subscribe(("s", 1))
    t = threading.Thread(target=publish)
    t.start()
    for i in range(1, 20):
        c.subscribe(("s", 1), subscription_id=i)
        time.sleep(0.01)
    going[0] = False
    t.join()
    got = [int(c.message().payload) for _ in range(n[0])]
    assert sorted(set(got)) == list(range(1, n[0] + 1)), (len(got), n)


@test
def options(b):
    c, other = b.client("c"), b.client("o")
    # no-local
    c.subscribe(("t/1", 0, {"nl": 1}), ("t/2", 0, {"nl": 0}))
    other.subscribe(("t/1", 0, {"nl": 1}))
    c.publish("t/1", "m1")
    c.publish("t/2", "m2")
    other.expect("t/1", "m1")
    c.expect("t/2", "m2")
    c.subscribe(("w/+", 0, {"nl": 1}), ("w/1/#", 0, {"nl": 0}), ("+/w", 1, {"nl": 1}), ("z/w/#", 0, {"nl": 1}))
    c.publish("w/1", "one of them")
    c.expect("w/1", "one of them")
    c.publish("z/w", "none of them")
    c.nothing()
    other.nothing(0.1)
    # retain as published
    c.subscribe(("r/1", 0, {"rap": 1}), ("r/2", 0), ("+/3", 0), ("r/3/#", 0, {"rap": 1}))
    for i, want in [(1, True), (2, False), (3, True)]:
        c.publish("r/%d" % i, "m", retain=True)
        m = c.message("m")
        assert m.retain is want, (i, m)
    # retain handling
    d = b.client("d", session_expiry=60)
    for i in "123":
        d.publish("h/" + i, "m" + i, 1, retain=True)
    want = lambda qos: [("h/%d" % (i + 1), qos, {"rh": i}) for i in range(3)]
    d.subscribe(*want(1))
    d.expect("h/1", "m1")
    d.expect("h/2", "m2")
    d.nothing()
    for qos in [1, 0]:
        d.subscribe(*want(qos))
        d.expect("h/1", "m1")
        d.nothing(0.2)
    d.disconnect()
    d = b.client("d", clean=False)
    d.subscribe(*want(0))
    d.expect("h/1", "m1")
    d.nothing(0.2)


@test
def subscription_ids(b):
    c = b.client("c")
    c.subscribe("t/1", "+/1", subscription_id=1)
    c.subscribe("t/2", subscription_id=1)
    c.subscribe("+/2", "t/3", subscription_id=0xfffffff)
    c.subscribe("t/2/#")
    for t, want in [("t/1", [1, 1]), ("t/2", [1, 0xfffffff]), ("t/3", [0xfffffff]), ("t/2/xyz", None)]:
        c.publish(t, "m")
        m = c.message("m")
        assert sorted(m.props.get("subscription_id") or []) == (want or []), (t, m)
    b.channel.basic_publish("amq.topic", "t.3", b"amqp", pika.BasicProperties(headers={"CC": ["t.4"]}))
    m = c.message("amqp")
    assert m.props == {"subscription_id": [0xfffffff]} and m.topic == "t/3", m
    c.subscribe("t/3", subscription_id=5)
    c.publish("t/3", "m")
    assert c.message("m").props == {"subscription_id": [5]}


# ---- messages

@test
def properties(b):
    c = b.client("c")
    c.subscribe(("t", 1))
    for more in [{"content_type": "text/plain😎"}, {"payload_format": 0}, {"payload_format": 1},
                 {"response_topic": "🗣️/response", "correlation": b"\0\xff" + b"x" * 65500},
                 {"user": [("k1", "v2"), ("k1", "v2"), ("k1", "v1"), ("k0", "v0"), ("", ""), ("k" * 65000 + "🐇", "v" * 65000
                     + "🐇")]},
                 {"payload_format": 1, "content_type": "a", "response_topic": "b/c", "correlation": b"", "user": [("a", "b")]}]:
        assert c.publish("t", "m", 1, **more) == 0
        m = c.message("m")
        assert m.props == more, (m, more)


@test
def expiry(b):
    before = b.dead("expired")
    s = b.client("s", session_expiry=60)
    s.subscribe(("t", 1))
    s.disconnect()
    p = b.client("p")
    p.publish("t", "m1", 1, message_expiry=1)
    p.publish("t", "m2", 1)
    p.publish("t", "m3", 1, message_expiry=10)
    p.publish("t", "m4", 1, message_expiry=2)
    time.sleep(2.1)
    s = b.client("s", clean=False)
    assert s.message("m2").props == {}
    assert s.message("m3").props["message_expiry"] in (7, 8)
    s.nothing()
    assert b.dead("expired") - before == 2
    # at most ten years
    ch = b.channel
    q = ch.queue_declare("", exclusive=True).method.queue
    ch.queue_bind(q, "amq.topic", "t")
    p.publish("t", "m", 1, retain=True, message_expiry=FOREVER)
    s.message("m")
    _, h, _ = ch.basic_get(q, True)
    assert h.expiration == "315360000000", h
    s.subscribe(("t", 1))
    assert s.message("m").props["message_expiry"] in (315359999, 315360000)


@test
def aliases(b):
    s, p = b.client("s"), b.client("p")
    s.subscribe("t/1", "t/2")
    for topic, alias, want in [("t/1", 5, "t/1"), ("", 5, "t/1"), ("t/1", 7, "t/1"), ("t/2", 5, "t/2"), ("", 5, "t/2"), ("", 7,
        "t/1")]:
        assert p.publish(topic, "m", 1, alias=alias) == 0
        s.expect(want, "m")
    p.publish("t/1", "m", alias=17)
    p.gone(148)
    p = b.client("p")
    p.publish("t/1", "m", alias=0)
    p.gone(148)
    p = b.client("p")
    p.publish("", "m", alias=1)
    p.gone(130)
    b.logged("Invalid Topic Alias: 17. Disconnecting MQTT client p", "Unknown Topic Alias: 1. Disconnecting MQTT client p")


@test(config="mqtt.topic_alias_maximum = 2")
def aliases_out(b):
    c = b.client("c", alias_max=0xffff)
    assert c.props["alias_max"] == 2
    c.subscribe(("#", 1))
    got = []
    for i, t in enumerate(["t/1", "t", "t/2", "t/3", "t/1", "t/2"]):
        c.publish(t, str(i), 1)
        m = c.message(str(i))
        got.append((m.topic, m.props.get("alias")))
    assert got == [("t/1", 1), ("t", None), ("t/2", 2), ("t/3", None), ("", 1), ("", 2)], got
    # a message that is too large does not use one up
    d = b.client("d", alias_max=1, max_packet=500)
    d.subscribe(("t/9", 1))
    c.publish("t/9", b"x" * 501, 1)
    c.publish("t/9", "small", 1)
    m = d.message("small")
    assert (m.topic, m.props) == ("t/9", {"alias": 1}), m


@test(config="mqtt.topic_alias_maximum = 0")
def aliases_off(b):
    c = b.client("c", alias_max=10)
    assert c.props["alias_max"] == 0
    c.publish("t", "m", alias=1)
    c.gone(148)


@test
def small_packets(b):
    before = b.dead("rejected")
    c = b.client("c", max_packet=500)
    c.subscribe(("t", 1))
    assert c.publish("t", b"x" * 501, 1) == 0
    c.nothing()
    assert b.dead("rejected") - before == 1
    c.publish("t", "fits", 1)
    c.expect("t", "fits")
    c = b.client("d", connects=False)
    c.connect(max_packet=2, reads=False)
    try:
        c.pump(0.5)
        assert False
    except TimeoutError:
        pass
    c = b.client("e", connects=False)
    c.connect(max_packet=0, reads=False)
    try:
        c._await(CONNACK, timeout=2)
        assert False
    except Gone:
        pass


@test
def qos2(b):
    c = b.client("c")
    c.publish("t", "m", 2, waits=False)
    c.gone(155)
    b.logged("Received a PUBLISH with QoS2. Disconnecting MQTT client c")
    b.refused(155, will=("t", "w", 2))
    c = b.client("c", 4, will=("t", "w", 2))
    assert c.subscribe(("t", 2)) == [1]
    assert c.publish("t", "m", 2) == 0
    assert c.message("m").qos == 1


@test
def receive_maximum(b):
    c = b.client("c", receive_max=1, acks=False)
    c.subscribe(("t", 1))
    c.publish("t", "m1", 1)
    c.publish("t", "m2", 1)
    m = c.message("m1")
    c.nothing()
    c.puback(m.id)
    c.message("m2")
    c = b.client("d", receive_max=1000, acks=False)
    c.subscribe(("u", 1))
    for i in range(12):
        c.publish("u", str(i), 1)
    c.expect("u", *[str(i) for i in range(10)])
    c.nothing()
    c = b.client("e", connects=False)
    c.connect(receive_max=0, reads=False)
    try:
        c._await(CONNACK, timeout=2)
        assert False
    except Gone:
        pass


@test
def redelivered(b):
    c = b.client("c", session_expiry=60, acks=False)
    c.subscribe(("t", 1))
    c.publish("t", "m1", 1)
    c.publish("t", "m0", 0)
    assert not c.message("m1").dup
    c.message("m0")
    c.drop()
    time.sleep(0.2)
    c = b.client("c", clean=False)
    m = c.message("m1")
    assert m.dup and m.qos == 1, m
    c.nothing()
    before = b.dead("rejected")
    c.acks = False
    c.publish("t", "no", 1)
    c.puback(c.message("no").id, 128)
    c.nothing()
    assert b.dead("rejected") - before == 1


@test
def acknowledged_at_the_end(b):
    """What a client acknowledges in one breath with its goodbye does not come again."""
    p = b.client("p")
    for ends in [lambda c: packet(DISCONNECT, 0, b""), lambda c: b""]:
        c = b.client("c", session_expiry=60, acks=False)
        c.subscribe(("t", 1))
        for i in range(10):
            p.publish("t", str(i), 1)
        ids = [c.message(str(i)).id for i in range(10)]
        c.raw(b"".join(packet(PUBACK, 0, struct.pack("!H", i)) for i in ids) + ends(c))
        c.drop()
        time.sleep(0.2)
        c = b.client("c", clean=False)
        assert c.present
        c.nothing()
        c.disconnect()


@test
def duplicates(b):
    # one that is not answered yet comes again
    b.ctl("set_policy", "none", "^full$", '{"max-length":0,"overflow":"reject-publish"}', "--apply-to", "queues")
    ch = b.channel
    ch.queue_declare("full", durable=True)
    ch.queue_bind("full", "amq.topic", "full")
    c, old = b.client("c"), b.client("old", 4)
    assert c.publish("full", "m", 1) == 151
    old.publish("full", "m", 1, waits=False)
    try:
        old.answer(1, 0.5)
        assert False
    except TimeoutError:
        pass
    assert c.publish("no/queue", "m", 1) == 16
    assert old.publish("no/queue", "m", 1) == 0
    for i in [1, 65535, 1]:
        assert c.publish("t", "m", 1, id=i) == 16


@test
def many(b):
    n = 0xffff + 100
    c = b.client("c", receive_max=0xffff)
    c.subscribe(("t", 1))
    begun = time.time()

    def publish():
        some = b""
        for i in range(n):
            some += packet(PUBLISH, 2, text("t") + struct.pack("!H", i % 65535 + 1) + b"\0" + str(i).encode())
            if i % 500 == 499 or i == n - 1:
                c.raw(some)
                some = b""
                while i - answers[0] > 20000:
                    time.sleep(0.001)
    answers = [0]
    t = threading.Thread(target=publish)
    t.start()
    for i in range(n):
        while not c.messages:
            if c.pump() == PUBACK:
                answers[0] += 1
                c.others.clear()
        m = c.messages.pop(0)
        assert m.payload == str(i).encode(), (m, i)
    t.join()
    while answers[0] < n:
        assert c.pump() == PUBACK
        answers[0] += 1
        c.others.clear()
    print("   %d messages in %.1f s" % (n, time.time() - begun))
    eventually(lambda: b.queues()["mqtt-subscription-cqos1"]["messages_unacknowledged"], 0)


@test
def large(b):
    c = b.client("c", timeout=60)
    c.subscribe(("t", 1))
    body = b"x" * 8000000 + b"y"
    assert c.publish("t", body, 1) == 0
    c.message(body)
    b.channel.basic_publish("amq.topic", "t", body)
    c.message(body)


@test(config="mqtt.mailbox_soft_limit = 100")
def slow_reader(b):
    c = b.client("c")
    c.subscribe("t")
    p = b.client("p")
    body = b"x" * 10000
    for i in range(5000):
        p.publish("t", body)
    p.ping()
    time.sleep(0.5)
    n = 0
    try:
        while True:
            c.message(timeout=1)
            n += 1
    except TimeoutError:
        pass
    assert 100 < n < 5000, n
    p.publish("t", "again")
    c.message("again")
    print("   %d of 5000 messages came" % n)


# ---- wills

@test(versions=[4, 5])
def wills(b, version):
    s = b.client("s")
    s.subscribe(("w", 1))
    b.client("c", version, will=("w", "none")).disconnect()
    s.nothing()
    for qos in [0, 1]:
        c = b.client("c", version, will=("w", "will", qos))
        c.drop()
        m = s.message("will")
        assert m.qos == qos, m
    if version == 5:
        b.client("c", will=("w", "asked")).disconnect(4)
        s.expect("w", "asked")
        more = {"payload_format": 1, "content_type": "a😎", "response_topic": "b/c", "correlation": b"x" * 65000,
                "user": [("k1", "v2"), ("", ""), ("k1", "v1")]}
        for delay in [0, 1]:
            b.client("c", session_expiry=1, will=("w", "will", 0, False, dict(more, will_delay=delay))).disconnect(4)
            if delay:
                s.nothing(0.7)
            m = s.message("will")
            assert m.props == more, m
        c = b.client("c", will=("w", "long", 1, False, {"message_expiry": FOREVER}))
        c.drop()
        assert s.message("long").props["message_expiry"] in (315359999, 315360000)
    c = b.client("c", version, will=("w", "keep", 1, True))
    c.drop()
    s.expect("w", "keep")
    s.subscribe(("w", 1))
    assert s.message("keep").retain


@test
def delayed_wills(b):
    s = b.client("s")
    s.subscribe("w")
    for delay, session in [(1, 5), (1, 1), (5, 1)]:
        c = b.client("c", session_expiry=session, will=("w", "will", 0, False, {"will_delay": delay}))
        c.drop()
        s.nothing(0.75)
        s.message("will", 3)
        eventually(lambda: b.queues().keys() <= {"mqtt-subscription-sqos0", "mqtt-will-c"}, True)
        b.client("c").disconnect()
        eventually(lambda: list(b.queues()), ["mqtt-subscription-sqos0"])
    # without a session there is nothing to wait for
    b.client("c", will=("w", "at once", 0, False, {"will_delay": 60})).drop()
    s.message("at once", 2)
    # who comes back in time takes it back
    c = b.client("c", session_expiry=FOREVER, will=("w", "will", 0, False, {"will_delay": 1}))
    c.drop()
    s.nothing(0.2)
    assert "mqtt-will-c" in b.queues()
    c = b.client("c", clean=False, session_expiry=60, will=("w", "will 2", 0, False, {"will_delay": 1}))
    assert "mqtt-will-c" not in b.queues()
    s.nothing(1.2)
    c.disconnect(4)
    s.nothing(0.7)
    s.message("will 2", 2)
    b.client("c").disconnect()


@test
def wills_when_taken_over(b):
    s = b.client("s")
    s.subscribe("w")
    c1 = b.client("c1", session_expiry=120, will=("w", "1a", 0, False, {"will_delay": 30}))
    old = [c1] + [b.client("c%d" % i, will=("w", "%da" % i)) for i in [2, 3, 4]]
    later = {"session_expiry": 120, "will": ("w", "b", 0, False, {"will_delay": 30})}
    new = [b.client("c1", clean=False, **later), b.client("c2", clean=False, **later), b.client("c3", **later),
           b.client("c4", clean=False, will=("w", "b"))]
    for c in old:
        c.gone(142)
    assert sorted(s.message().payload for _ in range(2)) == [b"3a", b"4a"]
    s.nothing()
    for c in new:
        c.disconnect()
    s.nothing(0.1)


@test
def expiry_of_delayed_wills(b):
    s = b.client("s", session_expiry=60)
    s.subscribe(("w", 1))
    s.disconnect()
    b.client("c", session_expiry=2, will=("w", "will", 1, False, {"will_delay": 2, "message_expiry": 20})).disconnect(4)
    time.sleep(3.5)
    m = b.client("s", clean=False).message("will")
    assert m.props.keys() == {"message_expiry"} and 17 <= m.props["message_expiry"] <= 19, m
    ch = b.channel
    ch.queue_declare("d1", durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "d2"})
    ch.queue_bind("d1", "amq.topic", "my.topic")
    ch.queue_declare("d2", durable=True)
    b.client("c", session_expiry=1, will=("my/topic", "msg", 0, False, {"will_delay": 1, "message_expiry": 1})).disconnect(4)
    eventually(lambda: ch.basic_get("d2", True)[2], b"msg")


# ---- retained messages

@test
def retained(b):
    p = b.client("p")
    more = {"payload_format": 1, "content_type": "a", "response_topic": "b/c", "correlation": b"x", "user": [("k1", "v2"), ("",
        "")]}
    p.publish("t/1", "m1", 1, retain=True, **more)
    p.publish("t/2", "old", retain=True)
    p.publish("t/2", "m2", retain=True)
    p.publish("t/3", "m3", retain=True)
    p.publish("t/3", "", retain=True)
    p.publish("t/4", "m4", 1, retain=True, message_expiry=1)
    p.publish("t/5", "m5", 1, retain=True, message_expiry=100)
    p.publish("t/6", "m6", 1, retain=True, message_expiry=1)
    p.publish("t/6", "m7", 1, retain=True)
    p.ping()
    time.sleep(2)
    for restarted in [False, True]:
        s = b.client("s")
        assert s.subscribe(*[("t/%d" % i, 1) for i in range(1, 7)]) == [1] * 6
        m = s.message("m1")
        assert (m.topic, m.qos, m.retain, m.props) == ("t/1", 1, True, more), m
        m = s.message("m2")
        assert (m.topic, m.qos, m.retain, m.props) == ("t/2", 0, True, {}), m
        m = s.message("m5")
        assert m.props["message_expiry"] in range(80, 99), m
        assert s.message("m7").props == {}
        s.nothing(0.1)
        s.disconnect()
        if not restarted:
            b.restart()
    # (with a wildcard there are none, as upstream)
    s = b.client("s")
    s.subscribe("t/+", "#")
    s.nothing()


@test(config="mqtt.retained_message_store.max_messages = 2")
def retained_at_most(b):
    c = b.client("c")
    for i in [1, 2, 3, 2]:
        c.publish("t/%d" % i, "m%d" % i, 1, retain=True)
    b.logged("MQTT retained message store for virtual host '/' reached its limit (max_messages: 2, max_size_bytes: 1073741824), new "
             "retained messages are dropped")
    c.publish("t/1", "", 1, retain=True)
    c.publish("t/4", "m4", 1, retain=True)
    c.subscribe("t/1", "t/2", "t/3", "t/4")
    assert sorted(c.message().payload for _ in range(2)) == [b"m2", b"m4"]
    c.nothing()


@test(config="mqtt.retained_message_store = rabbit_mqtt_retained_msg_store_noop")
def retained_off(b):
    c = b.client("c")
    c.publish("t", "m", 1, retain=True)
    c.subscribe("t")
    c.nothing()


# ---- permissions

@test
def permissions(b):
    # who is there when they change has to come again
    c = b.client("c")
    b.set(".*", ".*", "")
    c.gone()
    b.logged("reason: permissions of user 'guest' in vhost '/' were changed")
    c = b.client("c")
    c.raw(packet(SUBSCRIBE, 2, b"\0\1\0" + text("a") + b"\0" + text("b") + b"\1"))
    assert c._await(9).b == b"\0\1\0\x87\x87"
    c.gone()
    b.logged("MQTT resource access refused:", "Failed to add binding between exchange 'amq.topic' in vhost '/' and queue "
             "'mqtt-subscription-cqos0' in vhost '/' for topic filter a: access_refused")
    b.set("", ".*", ".*")
    c = b.client("c", 4)
    c.raw(packet(SUBSCRIBE, 2, b"\0\1" + text("a") + b"\0"))
    assert c._await(9).b == b"\0\1\x80"
    c.gone()
    b.set(".*", "mqtt.*", ".*")
    c = b.client("c")
    c.publish("t", "m")
    c.gone()
    b.full()
    # topics
    b.ctl("set_topic_permissions", "guest", "amq.topic", "^{username}\\.{client_id}\\.w$", "^{username}\\..*")
    c = b.client("me")
    assert c.subscribe("guest/#") == [0]
    c.publish("guest/me/w", "yes")
    c.expect("guest/me/w", "yes")
    c.publish("guest/other/w", "no")
    c.gone()
    b.logged("MQTT topic access refused: write access to topic 'guest.other.w' in exchange 'amq.topic' in vhost '/' refused for user 'guest'")
    c = b.client("me")
    c.raw(packet(SUBSCRIBE, 2, b"\0\1\0" + text("x") + b"\0"))
    assert c._await(9).b == b"\0\1\0\x87"
    c.gone()


@test(config="mqtt.disconnect_on_unauthorized = false")
def unauthorized_may_stay(b):
    b.ctl("set_topic_permissions", "guest", "amq.topic", "^w", "^r")
    c = b.client("c")
    assert c.subscribe("no", ("r/1", 1), "no/2") == [0x87, 1, 0x87]
    assert c.publish("no", "m", 1) == 0x87
    assert c.publish("w", "m", 1) == 16
    c.publish("no", "m")
    c.ping()
    d = b.client("d", 4)
    assert d.subscribe("no", "r/1") == [0x80, 0]
    d.publish("no", "m", 1, waits=False)
    d.ping()


@test
def unsubscribe_refused(b):
    b.client("c", session_expiry=60).subscribe("a", "b")
    b.set(".*", "amq.topic", ".*")
    c = b.client("c", clean=False, session_expiry=60)
    assert c.unsubscribe("a", "nope", "b") == [0x87, 17, 0x87]
    b.full()
    assert b.client("c", clean=False).unsubscribe("a", "b") == [0, 0]


@test(versions=[4, 5])
def sessions_and_permissions(b, version):
    no = 135 if version == 5 else 5
    keep = {"clean": False, "session_expiry": 60} if version == 5 else {"clean": False}
    for qos in [0, 1]:
        b.ctl("clear_topic_permissions", "guest")
        c = b.client("c", version, **keep)
        assert c.subscribe(("public/t", qos), ("secret/t", qos)) == [qos, qos]
        c.disconnect()
        b.ctl("set_topic_permissions", "guest", "amq.topic", ".*", "^public\\..*")
        b.refused(no, "c", version, **keep)
        assert len(b.bindings()) == 2
        b.ctl("clear_topic_permissions", "guest")
        b.client("c", version, clean=True).disconnect()
        eventually(b.queues, {})
    # another user does not get at the topics of a session
    b.ctl("add_user", "ann", "x")
    b.ctl("set_permissions", "ann", ".*", ".*", ".*")
    b.ctl("set_topic_permissions", "ann", "amq.topic", ".*", "")
    c = b.client("c", version, **keep)
    c.subscribe(("secret/t", 1))
    c.disconnect()
    b.refused(no, "c", version, user="ann", password="x", **keep)
    c = b.client("c", version, **keep)
    c.publish("secret/t", "m", 1)
    c.expect("secret/t", "m")
    c.disconnect()
    # its queue may not be read, or deleted
    b.set(".*", ".*", "^amq\\.topic")
    b.refused(no, "c", version, **keep)
    b.logged("MQTT resource access refused: read access to queue 'mqtt-subscription-cqos1' in vhost '/' refused for user 'guest'")
    b.set("^mqtt-will-", ".*", ".*")
    b.refused(no, "c", version)
    b.logged("MQTT resource access refused: configure access to queue 'mqtt-subscription-cqos1' in vhost '/' refused for user 'guest'")
    # a client id that is a wildcard
    b.full()
    c = b.client("*", version, **keep)
    c.subscribe(("devices/+/inbox", 1))
    c.disconnect()
    b.ctl("set_topic_permissions", "guest", "amq.topic", "^{client_id}-sensors$", "^devices\\.{client_id}\\.")
    b.refused(no, "*", version, **keep)
    b.client("d1", version).subscribe(("devices/d1/inbox", 1))
    c = b.client(".*", version)
    assert c.publish(".*-sensors", "m", 1) == (16 if version == 5 else 0)
    c.publish("anything-sensors", "m", 1, waits=False)
    c.gone()


@test
def permissions_changed(b):
    """Who is there when they change goes."""
    set = lambda x: b.ctl("set_topic_permissions", "guest", "amq.topic", x, x)
    c = b.client("c")
    c.subscribe("orders/#")
    set("^public\\.")
    c.gone()
    set("^orders\\.")
    c = b.client("c")
    c.subscribe("orders/#")
    set("^orders\\.")
    c.publish("orders/new", "m")
    c.expect("orders/new", "m")
    b.ctl("clear_permissions", "guest")
    c.gone()


@test
def permissions_of_wills(b):
    later = {"clean": False, "session_expiry": 60, "will": ("my/topic", "m", 0, False, {"will_delay": 5})}
    exchange = "MQTT resource access refused: write access to exchange '%s' in vhost '/' refused for user 'guest'"
    for i, (permissions, topics, text) in enumerate([
            ((".*", ".*", ""), None,
                "MQTT resource access refused: read access to queue 'mqtt-will-w0' in vhost '/' refused for user 'guest'"),
            ((".*", "", ".*"), None, exchange % "amq.topic"),
            ((".*", "amq.topic", ".*"), None, exchange % "amq.default"),
            ((".*", ".*", ".*"), ("", ".*"),
                "MQTT topic access refused: write access to topic 'my.topic' in exchange 'amq.topic' in vhost '/' "
             "refused for user 'guest'")]):
        b.set(*permissions)
        if topics:
            b.ctl("set_topic_permissions", "guest", "amq.topic", *topics)
        b.client("w%d" % i, **later).disconnect(4)
        b.logged(text)
        assert "mqtt-will-w%d" % i not in b.queues() or i > 1, i
    b.ctl("clear_topic_permissions", "guest")
    b.client("c", **later).disconnect(4)
    eventually(lambda: "mqtt-will-c" in b.queues(), True)
    b.set("", ".*", ".*")
    b.refused(135, clean=False)
    b.logged("MQTT resource access refused: configure access to queue 'mqtt-will-c' in vhost '/' refused for user 'guest'")


# ---- with others

@test
def amqp(b):
    c = b.client("c")
    c.subscribe(("in/#", 1))
    ch = b.channel
    ch.queue_declare("q", durable=True)
    ch.queue_bind("q", "amq.topic", "out.#")
    c.publish("out/a", b"\1\2", 1, content_type="text/x", correlation=b"corr", response_topic="re/ply", message_expiry=60,
              user=[("k", "v"), ("x-k", "w"), ("k", "again")])
    m, h, body = ch.basic_get("q", True)
    assert (m.exchange, m.routing_key, body) == ("amq.topic", "out.a", b"\1\2")
    assert (h.content_type, h.correlation_id, h.expiration, h.delivery_mode) == ("text/x", "corr", "60000", 2), h
    assert h.headers["k"] and h.headers["x-k"] == "w", h.headers
    c.publish("out/a", "zero")
    m, h, body = ch.basic_get("q", True)
    assert h.delivery_mode in (None, 1), h
    ch.basic_publish("amq.topic", "in.x.y", b"hi", pika.BasicProperties(delivery_mode=2, content_type="a/b", correlation_id="c1",
                                                                          headers={"a": "b", "n": 5}))
    m = c.message("hi")
    assert (m.topic, m.qos, m.retain) == ("in/x/y", 1, False), m
    assert m.props["content_type"] == "a/b" and m.props["correlation"] == b"c1" and ("a", "b") in m.props["user"], m
    ch.basic_publish("amq.topic", "in.x", b"transient")
    assert c.message("transient").qos == 0
    # through other exchanges
    ch.exchange_declare("h", "headers", durable=True)
    ch.exchange_bind("h", "amq.topic", "my.topic")
    ch.queue_bind("q", "h", "", {"x-match": "all-with-x", "k1": "v1", "x-k3": "🐇"})
    c.publish("my/topic", "m1", 1, user=[("k1", "v1"), ("x-k3", "🐇")])
    assert ch.basic_get("q", True)[2] == b"m1"
    assert c.publish("my/topic", "m2", 1, user=[("k1", "nope")]) == 16


@test
def queues_deleted(b):
    for kind, more, qos in [("qos0", {"session_expiry": 60}, 0), ("qos1", {"session_expiry": 60}, 1)]:
        c = b.client("c", **more)
        c.subscribe(("t", qos))
        c.publish("t", "m", 1)
        c.expect("t", "m")
        b.ctl("delete_queue", "mqtt-subscription-c" + kind)
        c.gone()
        b.logged("Terminating %sMQTT connection because consuming queue 'mqtt-subscription-c%s' in vhost '/' is down."
                 % ("Web " if OVER_WEB else "", kind))


@test(config="mqtt.durable_queue_type = quorum")
def quorum_queues(b):
    c = b.client("c", session_expiry=60, acks=False)
    assert c.subscribe(("t/1", 1), ("t/0", 0)) == [1, 0]
    q = b.queues()
    assert {k: v["type"] for k, v in q.items()} == {"mqtt-subscription-cqos0": "classic", "mqtt-subscription-cqos1": "quorum"}, q
    for i in range(3):
        assert c.publish("t/1", str(i), 1) == 0
    ids = [c.message(str(i)).id for i in range(3)]
    c.puback(ids[0])
    c.drop()
    time.sleep(0.3)
    c = b.client("c", clean=False, session_expiry=60)
    assert c.present
    for i in [1, 2]:
        m = c.message(str(i))
        assert m.dup, m
    c.disconnect(0, session_expiry=1)
    eventually(b.queues, {}, 5)
    d = b.client("d")
    d.subscribe(("t", 1))
    assert b.queues()["mqtt-subscription-dqos1"]["type"] == "classic"


@test(config="mqtt.durable_queue_type = quorum")
def consumer_timeout(b):
    b.ctl("set_policy", "p", ".*", '{"consumer-timeout":1000}', "--apply-to", "quorum_queues")
    p = b.client("p")
    c = b.client("c", session_expiry=60, acks=False)
    c.subscribe(("t", 1))
    p.publish("t", "m", 1)
    c.message("m")
    c.gone(timeout=20)
    b.logged("connection because consumer on queue 'mqtt-subscription-cqos1' in vhost '/' timed out")


# ---- the broker

@test(versions=[3, 4, 5])
def counters(b, version):
    c = b.client("c", version)
    name = {3: "mqtt310", 4: "mqtt311", 5: "mqtt50"}[version]
    c.subscribe(("t0", 0))
    c.subscribe(("t1", 1))
    c.subscribe(("t2", 1))
    c.publish("t0", "m0")
    c.publish("t1", "m1")
    c.publish("t2", "m2", 1)
    c.publish("no/queue", "dropped")
    c.publish("no/queue", "returned", 1)
    for _ in range(3):
        c.message()
    c.ping()
    want = {"publishers": 1, "consumers": 1, "messages_confirmed_total": 2, "messages_received_confirm_total": 2,
            "messages_received_total": 5, "messages_routed_total": 3, "messages_unroutable_dropped_total": 1,
            "messages_unroutable_returned_total": 1}
    look = lambda: {k: b.counter(k, name) for k in want}
    eventually(look, want)
    for kind, more in [("rabbit_classic_queue", (2, 2, 0, 2)), ("rabbit_mqtt_qos0_queue", (1, 0, 1, 0))]:
        got = tuple(b.counter(k, name, kind) for k in [
            "messages_delivered_total", "messages_acknowledged_total", "messages_delivered_consume_auto_ack_total",
            "messages_delivered_consume_manual_ack_total"])
        assert got == more, (kind, got)
    c.unsubscribe("t1")
    assert b.counter("consumers", name) == 1
    c.disconnect()
    eventually(look, dict(want, publishers=0, consumers=0))


@test
def shown(b):
    web = OVER_WEB
    c = b.client("me", 4, keepalive=99, will=("w", "x"))
    v5 = b.client("five")
    command = "list_web_mqtt_connections" if web else "list_mqtt_connections"
    out = b.ctl(command)
    assert "Listing %sMQTT connections ..." % ("Web " if web else "") in out and "\nme\t127.0.0.1:" in out, out
    rows = json.loads(b.ctl(command, "-q", "--formatter", "json", "--verbose"))
    row = [r for r in rows if r["client_id"] == "me"][0]
    assert (row["vhost"], row["user"], row["clean_sess"], row["exchange"], row["prefetch"], row["connection_state"]) == (
        "/", "guest", True, "amq.topic", 10, "running"), row
    out = b.ctl(command, "-q", "client_id", "protocol")
    title = "Web MQTT" if web else "MQTT"
    assert ("me\t{'%s', {3,1,1}}" % title) in out, out
    out = json.loads(b.ctl("list_connections", "-q", "--formatter", "json", "name", "protocol", "user", "timeout", "channels"))
    # (it has only those of AMQP)
    assert out == [], out

    def look():
        return sorted((x["protocol"], x["timeout"], x["node"], x["client_properties"]["client_id"], x["state"], x["auth_mechanism"])
                      for x in b.api("connections"))
    eventually(look, sorted([(title + " 3-1-1", 99, "rabbit@localhost", "me", "running", "none"),
                             (title + " 5-0", 0, "rabbit@localhost", "five", "running", "none")]))
    c.subscribe(("t", 1))
    c.publish("t", "m", 1)
    consumer = json.loads(b.ctl("list_consumers", "-q", "--formatter", "json"))
    assert len(consumer) == 1 and consumer[0]["consumer_tag"] == "mqtt", consumer
    assert "Connection count: 2" in b.ctl("status")
    name = [x["name"] for x in b.api("connections") if x["client_properties"]["client_id"] == "me"][0]
    b.api("connections/" + urllib.parse.quote(name, safe=""), "DELETE")
    c.gone()
    b.ctl("close_all_connections", "bye")
    v5.gone()
    b.logged("reason: bye")
    eventually(lambda: b.api("connections"), [])
    out = b.ctl("listeners", script="rabbitmq-diagnostics")
    assert ("protocol: http/web-mqtt" if web else "protocol: mqtt") in out.lower(), out


@test
def queue_kinds(b):
    ch = b.channel
    for q, kind in [("cq", "classic"), ("qq", "quorum"), ("sq", "stream")]:
        ch.queue_declare(q, durable=True, arguments={"x-queue-type": kind})
        ch.queue_bind(q, "amq.topic", "mine")
    c = b.client("c")
    n = 1000
    for qos in [0, 1]:
        for i in range(n):
            c.publish("mine", str(i), qos, waits=False)
        if qos:
            for i in range(n):
                assert c.answer(i + 1) == 0
        eventually(lambda: [b.queues()[q]["messages_ready"] for q in ["cq", "qq", "sq"]], [n * (qos + 1)] * 3)
    # a quorum queue that refuses
    b.ctl("set_policy", "p", "^full", '{"max-length":1,"overflow":"reject-publish"}', "--apply-to", "queues")
    ch.queue_declare("full", durable=True, arguments={"x-queue-type": "quorum"})
    ch.queue_bind("full", "amq.topic", "full")
    assert [c.publish("full", "m%d" % i, 1) for i in range(3)] == [0, 0, 151]
    # queues that go while messages come
    ids = [c.publish("mine", str(i), 1, waits=False) for i in range(50)]
    ch.queue_delete("cq")
    ch.queue_delete("qq")
    for i in range(50):
        assert c.answer(1000 + 3 + i + 1) == 0


@test(plugins=["rabbitmq_event_exchange"])
def events(b):
    ch = b.channel
    ch.queue_declare("ev", durable=True)
    ch.queue_bind("ev", "amq.rabbitmq.event", "#")

    def some(n):
        got = []

        def more():
            m, h, _ = ch.basic_get("ev", True)
            if m and not m.routing_key.startswith("queue.stats"):
                got.append((m.routing_key, h.headers))
            return len(got) >= n
        eventually(more, True)
        time.sleep(0.2)
        assert ch.basic_get("ev", True)[0] is None, got
        return got
    time.sleep(0.3)
    while ch.basic_get("ev", True)[0]:
        pass
    c = b.client("me", keepalive=60)
    a, made = some(2)
    assert a[0] == "user.authentication.success" and a[1]["name"] == "guest", a
    assert made[0] == "connection.created", made
    x = made[1]
    assert (x["vhost"], x["user"], x["timeout"], x["node"]) == ("/", "guest", 60, "rabbit@localhost"), x
    assert "client_id" in str(x["client_properties"]), x
    assert x["protocol"] == "{'%s',{5,0}}" % ("Web MQTT" if OVER_WEB else "MQTT"), x
    c.subscribe("my/topic")
    q, bound = some(2)
    assert q[0] == "queue.created" and (q[1]["durable"], q[1]["exclusive"], q[1]["auto_delete"]) == (True, True, False), q
    assert bound[0] == "binding.created" and bound[1]["routing_key"] == "my.topic", bound
    c.unsubscribe("my/topic")
    assert [e[0] for e in some(1)] == ["binding.deleted"]
    c.disconnect()
    assert [e[0] for e in some(2)] == ["connection.closed", "queue.deleted"]


@test
def message_sizes(b):
    c = b.client("c")
    c.subscribe("t")
    all = [2000000, 5000, 500, 1, 500]
    for n in all:
        c.publish("t", b"x" * n)
    for n in all:
        c.message(b"x" * n)

    def at(le):
        for line in b.metrics().split("\n"):
            if line.startswith("rabbitmq_message_size_bytes_bucket{") and 'protocol="mqtt50"' in line and 'le="%s"' % le in line:
                return float(line.split(" ")[-1])
    assert [at(le) for le in ["100", "1000", "10000", "100000", "1000000", "10000000"]] == [1, 3, 4, 4, 4, 5], b.metrics()


@test
def keepalive(b):
    s = b.client("s")
    s.subscribe("w")
    c = b.client("c", keepalive=1, will=("w", "dead"))
    idle = b.client("idle")
    for _ in range(6):
        time.sleep(0.5)
        c.ping()
    begun = time.time()
    c.gone(141)
    assert 0.7 < time.time() - begun < 4, time.time() - begun
    s.expect("w", "dead")
    b.logged("keepalive timeout in Web MQTT connection" if OVER_WEB else "(keepalive timeout)")
    idle.ping()


@test
def alarms(b):
    con, sub, pub, both = [b.client(n) for n in ["con", "sub", "pub", "both"]]
    sub.subscribe(("t", 1))
    both.subscribe(("t", 1))
    pub.publish("t", "1", 1)
    both.publish("t", "2", 1)
    for c in [sub, both]:
        c.expect("t", "1", "2")
    b.ctl("set_vm_memory_high_watermark", "0.00000001")
    eventually(lambda: "memory" in b.ctl("status").lower().split("alarms")[1][:200], True)
    time.sleep(1)
    for c in [pub, both]:
        try:
            c.ping(0.4)
            assert False
        except TimeoutError:
            pass
    con.ping()
    sub.ping()
    assert con.publish("t", "3", 1) == 0
    sub.expect("t", "3")
    con.publish("t", "4", 1, waits=False)
    try:
        con.answer(2, 0.4)
        assert False
    except TimeoutError:
        pass
    states = {x["client_properties"]["client_id"]: x["state"] for x in b.api("connections")}
    assert states == {"con": "blocked", "sub": "running", "pub": "blocked", "both": "blocked"}, states
    b.ctl("set_vm_memory_high_watermark", "0.6")
    con.answer(2)
    sub.expect("t", "4")
    for c in [pub, both]:
        c._await(PINGRESP)
        c.ping()


@test
def drained(b):
    s = b.client("s", session_expiry=60, will=("w", "x"))
    old = b.client("o", 4)
    b.ctl("drain", script="rabbitmq-upgrade")
    s.gone(139)
    old.gone()
    b.logged("Closed 2 local (Web) MQTT client connections")
    b.ctl("revive", script="rabbitmq-upgrade")

    def isOpen():
        try:
            return b.client("s") is not None
        except OSError:
            return False
    eventually(isOpen, True)
    b.client("s").ping()


@test
def plugin_off_and_on(b):
    c = b.client("c")
    c.subscribe("t")
    b.ctl("disable", "rabbitmq_mqtt", script="rabbitmq-plugins")
    c.gone()
    eventually(b.queues, {})
    b.ctl("enable", "rabbitmq_mqtt", *(["rabbitmq_web_mqtt"] if OVER_WEB else []), script="rabbitmq-plugins")
    b.client("c").ping()


@test
def random_clients(b):
    """Many that come and go at once; at the end nothing is left."""
    import random
    failures = []

    def run(k):
        try:
            r = random.Random(k)
            for i in range(25):
                v = r.choice([3, 4, 5])
                try:
                    c = b.client("c%d" % r.randrange(30), v, clean=r.random() < 0.5, will=("w", "x") if r.random() < 0.5 else None)
                    c.subscribe(("t/%d" % r.randrange(5), r.randrange(2)), ("#" if r.random() < 0.2 else "u", 1))
                    for j in range(10):
                        c.publish("t/%d" % r.randrange(5), str(j), r.randrange(2))
                    c.disconnect() if r.random() < 0.5 else c.drop()
                except (Gone, Refused, ConnectionError, OSError, AssertionError):
                    # (another took the client id, or was about to)
                    pass
        except Exception:
            failures.append(traceback.format_exc())
    all = [threading.Thread(target=run, args=(k,)) for k in range(12)]
    for t in all:
        t.start()
    for t in all:
        t.join()
    assert not failures, failures[0]
    for i in range(30):
        b.client("c%d" % i).disconnect()
    eventually(b.queues, {})
    eventually(b.bindings, [])
    eventually(lambda: b.api("connections"), [])


def main():
    what, logs = sys.argv[1], sys.argv[2]
    failed = 0
    for name, f, conf, tcp_only in TESTS:
        if what not in ("all", name) and not name.startswith(what + "_v"):
            continue
        if OVER_WEB and tcp_only:
            continue
        begun = time.time()
        b = MqttBroker(os.path.join(logs, "mqtt_%s.log" % name), **conf)
        try:
            f(b)
            assert b.alive(), "the broker is gone"
            print("PASS %s (%.1f s)" % (name, time.time() - begun), flush=True)
        except Exception:
            failed += 1
            print("FAIL %s" % name, flush=True)
            traceback.print_exc()
        finally:
            b.stop()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
