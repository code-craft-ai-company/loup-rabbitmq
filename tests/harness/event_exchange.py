#!/usr/bin/env python3
"""Events as messages (rabbitmq_event_exchange), after upstream's system_SUITE. Needs `pip install pika`; run tools/build.sh first."""
import os, sys, threading, time, traceback
import urllib.request, base64, json
import pika
from broker import Broker
from cluster import Cluster

X = "amq.rabbitmq.event"
NODE = "rabbit@localhost"
PLUGINS = ["rabbitmq_event_exchange", "rabbitmq_management", "rabbitmq_shovel"]
B = None
TESTS, ALONE = [], []


def test(f):
    TESTS.append(f)
    return f


def alone(f):
    ALONE.append(f)
    return f


def connect(port=None, user="guest", vhost="/"):
    return pika.BlockingConnection(pika.ConnectionParameters(
        "127.0.0.1", port or B.port, vhost, pika.PlainCredentials(user, user)))


class Ear:
    """Hears events of some kinds."""
    def __init__(self, *keys, port=None):
        self.c = connect(port)
        self.ch = self.c.channel()
        self.q = self.ch.queue_declare("", exclusive=True).method.queue
        for k in keys:
            self.ch.queue_bind(self.q, X, k)

    def next(self, seconds=8):
        end = time.time() + seconds
        while time.time() < end:
            m, p, b = self.ch.basic_get(self.q, auto_ack=True)
            if m is not None:
                assert b == b"", b
                assert m.exchange == X
                return m.routing_key, p
            time.sleep(0.02)
        raise AssertionError("no event")

    def all(self):
        """What comes until nothing does for a while."""
        out = [self.next()]
        while True:
            try: out.append(self.next(0.7))
            except AssertionError: return out

    def hears(self, key, **want):
        """The next event is this, and says at least so much."""
        got, p = self.next()
        assert got == key, (got, p.headers, "is not", key)
        for k, v in want.items():
            assert k in p.headers and p.headers[k] == v and isinstance(p.headers[k], type(v)), (key, k, p.headers.get(k), "is not", v)
        return p.headers

    def nothing(self, seconds=0.4):
        time.sleep(seconds)
        m, p, b = self.ch.basic_get(self.q, auto_ack=True)
        assert m is None, (m, p)

    def close(self):
        self.c.close()


def ctl(*args, broker=None):
    code, out, err = (broker or B).tool(*args)
    assert code == 0, (args, code, out, err)
    return out


@test
def queue_created():
    e = Ear("queue.*")
    c = connect(); ch = c.channel()
    now = time.time()
    ch.queue_declare("q1", durable=True, arguments={"x-queue-type": "classic", "x-max-length": 5})
    key, p = e.next()
    h = p.headers
    assert key == "queue.created" and p.delivery_mode == 2 and abs(p.timestamp - now) < 5, (key, p)
    assert abs(h["timestamp_in_ms"] / 1000 - now) < 5
    assert h["name"] == "q1" and h["vhost"] == "/" and h["durable"] is True and h["auto_delete"] is False and h["exclusive"] is False, h
    assert h["type"] == "rabbit_classic_queue" and h["user_who_performed_action"] == "guest", h
    assert sorted(h["arguments"]) == ['{<<"x-max-length">>,signedint,5}', '{<<"x-queue-type">>,longstr,<<"classic">>}'] \
        or sorted(h["arguments"]) == ['{<<"x-max-length">>,long,5}', '{<<"x-queue-type">>,longstr,<<"classic">>}'], h["arguments"]
    ch.queue_delete("q1")
    e.hears("queue.deleted", name="q1", vhost="/", type="rabbit_classic_queue", user_who_performed_action="guest")
    ch.queue_declare("q2", durable=True, arguments={"x-queue-type": "quorum"})
    e.hears("queue.created", name="q2", type="rabbit_quorum_queue")
    ch.queue_declare("q3", durable=True, arguments={"x-queue-type": "stream"})
    e.hears("queue.created", name="q3", type="rabbit_stream_queue")
    ch.queue_delete("q2")
    e.hears("queue.deleted", name="q2", type="rabbit_quorum_queue")
    ch.queue_delete("q3")
    e.hears("queue.deleted", name="q3", type="rabbit_stream_queue")
    ch.queue_declare("q4", exclusive=True)
    e.hears("queue.created", name="q4", exclusive=True)
    c.close()
    e.hears("queue.deleted", name="q4")
    e.close()


@test
def exchanges_and_bindings():
    e = Ear("exchange.*", "binding.*")
    h = e.hears("binding.created", source_name=X, destination_name=e.q, routing_key="binding.*", destination_kind="queue")
    c = connect(); ch = c.channel()
    ch.exchange_declare("x1", "direct", durable=True)
    h = e.hears("exchange.created", name="x1", vhost="/", type="direct", durable=True, auto_delete=False, internal=False,
                user_who_performed_action="guest", arguments=[])
    ch.queue_declare("bq", durable=True)
    ch.queue_bind("bq", "x1", "k", arguments={"a": "b"})
    e.hears("binding.created", source_name="x1", source_kind="exchange", destination_name="bq", destination_kind="queue",
            routing_key="k", vhost="/", arguments=['{<<"a">>,longstr,<<"b">>}'], user_who_performed_action="guest")
    ch.queue_unbind("bq", "x1", "k", arguments={"a": "b"})
    e.hears("binding.deleted", source_name="x1", destination_name="bq", routing_key="k")
    ch.queue_bind("bq", "x1", "l")
    e.hears("binding.created", routing_key="l")
    ch.exchange_delete("x1")
    heard = sorted(e.next()[0] for i in range(2))
    assert heard == ["binding.deleted", "exchange.deleted"], heard
    ch.queue_delete("bq")
    e.nothing()
    c.close(); e.close()


@test
def vhosts():
    e = Ear("vhost.#", "permission.*", "topic.permission.*", "queue.*", "user.deleted")
    ctl("add_vhost", "v1", "--description", "words", "--tags", "a,b")
    e.hears("vhost.created", name="v1", description="words", tags=["a", "b"], user_who_performed_action="rmq-cli")
    ctl("add_user", "v1u", "v1u")
    ctl("set_permissions", "-p", "v1", "v1u", ".*", "", ".*")
    e.hears("permission.created", user="v1u", vhost="v1", configure=".*", write="", read=".*", user_who_performed_action="rmq-cli")
    ctl("set_vhost_tags", "v1", "c")
    e.hears("vhost.tags.set", name="v1", tags=["c"])
    ctl("set_vhost_limits", "-p", "v1", '{"max-queues": 7}')
    e.hears("vhost.limits.set", name="limits", vhost="v1", user_who_performed_action="rmq-cli")
    ctl("clear_vhost_limits", "-p", "v1")
    e.hears("vhost.limits.cleared", name="limits", vhost="v1")
    ctl("delete_vhost", "v1")
    e.hears("permission.deleted", user="v1u", vhost="v1")
    e.hears("vhost.deleted", name="v1", user_who_performed_action="rmq-cli")
    ctl("delete_user", "v1u")
    e.hears("user.deleted", name="v1u")
    e.nothing()
    e.close()


@test
def users():
    e = Ear("user.#", "permission.*", "topic.permission.*")
    # (its own login may be heard, too)
    ctl("add_user", "u1", "pw")
    e.hears("user.created", name="u1", user_who_performed_action="rmq-cli")
    ctl("change_password", "u1", "pw2")
    e.hears("user.password.changed", name="u1")
    ctl("clear_password", "u1")
    e.hears("user.password.cleared", name="u1")
    ctl("set_user_tags", "u1", "management", "x")
    e.hears("user.tags.set", name="u1", tags=["management", "x"])
    ctl("set_user_limits", "u1", '{"max-connections": 3}')
    h = e.hears("user.limits.set", username="u1", name="limits")
    assert h["max-connections"] == 3
    ctl("clear_user_limits", "u1", "all")
    e.hears("user.limits.cleared", username="u1", name="limits")
    ctl("set_permissions", "u1", "a", "b", "c")
    e.hears("permission.created", user="u1", vhost="/", configure="a", write="b", read="c")
    ctl("clear_permissions", "u1")
    e.hears("permission.deleted", user="u1", vhost="/")
    ctl("set_topic_permissions", "u1", "amq.topic", "b", "c")
    e.hears("topic.permission.created", user="u1", vhost="/", exchange="amq.topic", write="b", read="c")
    ctl("clear_topic_permissions", "u1")
    e.hears("topic.permission.deleted", user="u1", vhost="/")
    ctl("set_permissions", "u1", "a", "b", "c")
    e.next()
    ctl("delete_user", "u1")
    e.hears("user.deleted", name="u1", user_who_performed_action="rmq-cli")
    e.nothing()
    e.close()


@test
def logins():
    e = Ear("user.authentication.*")
    c = connect()
    h = e.hears("user.authentication.success", name="guest", connection_type="network", peer_host="{127,0,0,1}", protocol="{0,9,1}",
                auth_mechanism="PLAIN", ssl=False)
    assert " -> " in h["connection_name"] and isinstance(h["peer_port"], int), h
    c.close()
    try:
        pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, "/", pika.PlainCredentials("nobody", "x")))
        assert False
    except pika.exceptions.AMQPConnectionError:
        pass
    e.hears("user.authentication.failure", name="nobody", connection_type="network")
    e.close()


@test
def connections_and_channels():
    e = Ear("connection.*", "channel.*", "consumer.*")
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port, client_properties={"connection_name": "mine"}))
    h = e.hears("connection.created", user="guest", vhost="/", type="network", protocol="{0,9,1}", ssl=False, channel_max=256,
                user_provided_name="mine", node=NODE, user_who_performed_action="guest", port=B.port)
    pid = h["pid"]
    assert '{<<"connection_name">>,longstr,<<"mine">>}' in h["client_properties"], h
    ch = c.channel()
    h = e.hears("channel.created", connection=pid, number=1, user="guest", vhost="/")
    chan = h["pid"]
    assert h["name"].endswith(" (1)"), h
    ch.queue_declare("cq", durable=True)
    ch.basic_qos(prefetch_count=9)
    ch.basic_consume("cq", lambda *a: None, consumer_tag="t")
    e.hears("consumer.created", consumer_tag="t", queue="cq", vhost="/", channel=chan, ack_required=True, exclusive=False,
            prefetch_count=9, arguments=[])
    ch.basic_cancel("t")
    e.hears("consumer.deleted", consumer_tag="t", queue="cq", channel=chan)
    ch.basic_consume("cq", lambda *a: None, consumer_tag="t2")
    e.hears("consumer.created", consumer_tag="t2")
    ctl("delete_queue", "cq")
    e.hears("consumer.deleted", consumer_tag="t2", queue="cq")
    ch.close()
    e.hears("channel.closed", pid=chan, consumer_count=0)
    c.close()
    e.hears("connection.closed", pid=pid, user_provided_name="mine", node=NODE)
    e.nothing()
    e.close()


@test
def direct_connections():
    """What a shovel within the broker does is told, too."""
    ctl("add_user", "mover", "mover")
    ctl("set_permissions", "mover", ".*", ".*", ".*")
    e = Ear("connection.*", "channel.*", "user.authentication.*")
    ctl("set_parameter", "shovel", "s", '{"src-uri":"amqp://mover:mover@/%2f","src-queue":"s1","dest-uri":"amqp://mover:mover@/%2f",'
        '"dest-queue":"s2"}')
    # (those of its two connections come in any order)
    told = e.all()
    of = lambda key: [p.headers for k, p in told if k == key]
    logins, opened, channels = of("user.authentication.success"), of("connection.created"), of("channel.created")
    assert len(logins) == len(opened) == 2, told
    for h in logins: assert (h["connection_type"], h["name"]) == ("direct", "mover"), h
    for h in opened:
        assert (h["type"], h["user"], h["vhost"], h["protocol"], h["node"], h["user_provided_name"], h["user_who_performed_action"]) == \
            ("direct", "mover", "/", "{'Direct',{0,9,1}}", NODE, "Shovel", "mover"), h
        assert not {"ssl", "peer_host", "port"} & set(h), h
    pids = {h["pid"] for h in opened}
    assert {h["connection"] for h in channels} == pids and all(h["user"] == "mover" for h in channels), channels
    ctl("clear_parameter", "shovel", "s")
    told += e.all()
    assert {h["pid"] for h in of("connection.closed")} == pids, told
    assert sorted(h["pid"] for h in of("channel.closed")) == sorted(h["pid"] for h in of("channel.created")), told
    e.close()
    ctl("delete_user", "mover")


@test
def parameters_and_policies():
    e = Ear("parameter.*", "policy.*", "operator.policy.*", "queue.policy.*")
    ctl("set_global_parameter", "g", '"v"')
    h = e.hears("parameter.set", name="g", component="global", user_who_performed_action="rmq-cli")
    assert "value" not in h and "vhost" not in h, h
    ctl("clear_global_parameter", "g")
    e.hears("parameter.cleared", name="g", component="global")
    ctl("set_policy", "p", "^pq", '{"max-length": 5}', "--priority", "2", "--apply-to", "queues")
    h = e.hears("policy.set", name="p", vhost="/", pattern="^pq", priority=2, definition={"max-length": 5})
    assert h["apply-to"] == "queues", h
    c = connect(); ch = c.channel(); ch.queue_declare("pq", durable=True)
    ctl("set_policy", "p", "^pq", '{"max-length": 6}', "--priority", "2", "--apply-to", "queues")
    e.hears("queue.policy.updated", name="pq", vhost="/", type="rabbit_classic_queue", definition={"max-length": 6})
    e.hears("policy.set", name="p")
    ctl("clear_policy", "p")
    e.hears("queue.policy.cleared", name="pq")
    e.hears("policy.cleared", name="p", vhost="/")
    ctl("set_operator_policy", "o", "^zz", '{"max-length": 5}')
    e.hears("parameter.set", component="operator_policy", name="o")
    e.hears("policy.set", name="o")
    ctl("clear_operator_policy", "o")
    e.hears("parameter.cleared", component="operator_policy", name="o")
    e.hears("operator.policy.cleared", name="o")
    ch.queue_delete("pq")
    c.close(); e.close()


@test
def by_management():
    e = Ear("exchange.*", "queue.*")
    r = urllib.request.Request("http://127.0.0.1:%d/api/exchanges/%%2F/mx" % B.management_port, method="PUT",
                               data=json.dumps({"type": "fanout"}).encode())
    r.add_header("Authorization", "Basic " + base64.b64encode(b"guest:guest").decode())
    urllib.request.urlopen(r).read()
    e.hears("exchange.created", name="mx", user_who_performed_action="guest")
    c = connect(); c.channel().exchange_delete("mx"); c.close()
    e.hears("exchange.deleted", name="mx")
    e.close()


@test
def alarms():
    e = Ear("alarm.*")
    ctl("set_vm_memory_high_watermark", "0.000001")
    e.hears("alarm.set", source="memory", node=NODE)
    ctl("set_vm_memory_high_watermark", "0.6")
    e.hears("alarm.cleared", source="memory")
    e.close()


@test
def consumed_by_the_tool():
    out = []
    t = threading.Thread(target=lambda: out.append(B.tool("consume_event_stream", "--duration", "2", "--pattern", "^queue|^vhost",
                                                          script="rabbitmq-diagnostics")))
    t.start()
    time.sleep(1)
    c = connect(); ch = c.channel()
    ch.queue_declare("told", durable=True, arguments={"x-max-length": 5}); ch.queue_delete("told")
    c.close()
    ctl("add_vhost", "tv", "--tags", "a,b"); ctl("delete_vhost", "tv")
    t.join()
    code, text, err = out[0]
    assert code == 0, out
    rows = [json.loads(l) for l in text.splitlines() if l]
    assert [r["event"] for r in rows] == ["queue.created", "queue.deleted", "vhost.created", "vhost.deleted"], rows
    assert rows[0]["name"] == "told" and rows[0]["vhost"] == "/" and rows[0]["durable"] is True, rows[0]
    assert '{<<"x-max-length">>,signedint,5}' in rows[0]["arguments"] or '{<<"x-max-length">>,long,5}' in rows[0]["arguments"], rows[0]
    assert rows[2]["tags"] == ["a", "b"] and rows[2]["user_who_performed_action"] == "rmq-cli", rows[2]


@test
def plugin_goes_and_comes():
    e = Ear("plugins.changed")
    code, out, err = B.tool("disable", "rabbitmq_event_exchange", script="rabbitmq-plugins")
    assert code == 0, (out, err)
    end = time.time() + 5
    while X in ctl("list_exchanges", "name"):
        assert time.time() < end
        time.sleep(0.1)
    code, out, err = B.tool("enable", "rabbitmq_event_exchange", script="rabbitmq-plugins")
    assert code == 0, (out, err)
    end = time.time() + 5
    while X not in ctl("list_exchanges", "name"):
        assert time.time() < end
        time.sleep(0.1)
    e.close()
    e = Ear("plugins.changed")
    code, out, err = B.tool("enable", "rabbitmq_random_exchange", script="rabbitmq-plugins")
    e.hears("plugins.changed", enabled=["rabbitmq_random_exchange"], disabled=[])
    e.close()


@alone
def configured(logs):
    b = Broker(os.path.join(logs, "event10"), plugins=PLUGINS, config="event_exchange.vhost = events\n"
               "event_exchange.protocol = amqp_1_0\nevent_exchange.runtime_parameters.include_value = true\n")
    try:
        ctl("set_permissions", "-p", "events", "guest", ".*", ".*", ".*", broker=b)
        c = connect(b.port, vhost="events"); ch = c.channel()
        ch.queue_declare("s", durable=True, arguments={"x-queue-type": "stream"})
        ch.queue_bind("s", X, "queue.*"); ch.queue_bind("s", X, "parameter.*")
        ch.queue_declare("d", durable=True, arguments={"x-max-length": 3})
        ctl("set_global_parameter", "g", '{"a": "b", "c": [1, 2]}', broker=b)
        ctl("set_global_parameter", "h", '"%s"' % ("y" * 20000), broker=b)
        time.sleep(0.3)
        ch.basic_qos(prefetch_count=10)
        got = []
        for m, p, body in ch.consume("s", arguments={"x-stream-offset": "first"}, inactivity_timeout=1):
            if m is None:
                break
            got.append((p, body)); ch.basic_ack(m.delivery_tag)
        assert len(got) == 3, got
        p, body = got[0]
        h = p.headers
        assert body == b"" and h["x-opt-name"] == "d" and h["x-opt-vhost"] == "events" and h["x-opt-durable"] is True, h
        assert h["x-opt-user-who-performed-action"] == "guest" and h["x-opt-arguments"]["x-max-length"] == 3, h
        assert abs(p.timestamp - time.time()) < 30, p
        assert got[1][0].headers["x-opt-value"] == {"a": "b", "c": [1, 2]}, got[1]
        assert got[2][0].headers["x-opt-value"] == "y" * 20000
        c.close()
    finally:
        b.stop()


@alone
def in_cluster(logs):
    with Cluster(3, plugins=PLUGINS[:1]) as k:
        a, b = k.nodes[0], k.nodes[1]
        e = Ear("queue.*", "node.*", port=a.port)
        c = connect(b.port); ch = c.channel()
        ch.queue_declare("there", durable=True)
        e.hears("queue.created", name="there", user_who_performed_action="guest")
        ctl("add_vhost", "w", broker=b)
        e.nothing()
        ch.queue_delete("there")
        e.hears("queue.deleted", name="there")
        e.nothing()
        c.close(); e.close()


def run(f, *args):
    try:
        f(*args)
        print("ok  ", f.__name__, flush=True)
        return 0
    except Exception:
        print("FAIL", f.__name__, flush=True)
        traceback.print_exc()
        return 1


def main():
    global B
    which, logs = sys.argv[1], sys.argv[2]
    os.makedirs(logs, exist_ok=True)
    failed = 0
    mine = [f for f in TESTS if which in ("all", f.__name__)]
    if mine:
        B = Broker(os.path.join(logs, "event_exchange"), plugins=PLUGINS)
        for f in mine:
            failed += run(f)
        B.stop()
    for f in ALONE:
        if which in ("all", f.__name__):
            failed += run(f, logs)
    print(failed, "failed")
    sys.exit(failed > 0)


if __name__ == "__main__":
    main()
