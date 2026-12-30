#!/usr/bin/env python3
"""The endpoint for Prometheus, after upstream's rabbit_prometheus_http_SUITE. Needs `pip install pika`; run tools/build.sh first.

    prometheus.py all|<test> LOGDIR"""
import base64, gzip, os, re, socket, sys, time, traceback, urllib.error, urllib.parse, urllib.request
import pika
from broker import Broker
from stream_client import FIRST, StreamClient
from ports import free_port

TESTS = []
NONE = frozenset()


def test(f):
    TESTS.append(f)
    return f


class Metrics(Broker):
    def __init__(self, log, config="", plugins=()):
        self.metrics_port = free_port()
        super().__init__(log, plugins=["rabbitmq_prometheus"] + list(plugins),
                         config="prometheus.tcp.port = %d\n%s" % (self.metrics_port, config))

    def get(self, path="/metrics", status=200, port=None, method="GET", **headers):
        r = urllib.request.Request("http://127.0.0.1:%d%s" % (port or self.metrics_port, path), method=method,
                                   headers={k.replace("_", "-"): v for k, v in headers.items()})
        try:
            a = urllib.request.urlopen(r, timeout=10)
        except urllib.error.HTTPError as e:
            a = e
        body = a.read().decode()
        assert a.status == status, (path, a.status, body[:300])
        self.headers = a.headers
        return body

    def families(self, path="/metrics"):
        return parsed(self.get(path))

    def connect(self, vhost="/"):
        return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", self.port, vhost))

    def ctl(self, *args):
        code, out, err = self.tool(*args)
        assert code == 0, (args, out, err)
        return out


LINE = re.compile(r'([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})? (\S+)')
LABEL = re.compile(r'([a-zA-Z_]\w*)="((?:[^"\\]|\\["\\n])*)"(?:,|$)')


def parsed(text):
    """By name of the family (or the sample) and labels; and that the text is what the format allows."""
    out, types, family, helped = {}, {}, None, None
    assert text.endswith("\n\n"), text[-20:]
    for l in text[:-2].split("\n"):
        if l.startswith("# TYPE "):
            _, _, family, kind = l.split(" ")
            assert family not in types, "twice: " + family
            assert kind in ("counter", "gauge", "histogram", "summary"), l
            types[family] = kind
        elif l.startswith("# HELP "):
            assert l.split(" ")[2] == family and len(l.split(" ")) > 3, l
        else:
            m = LINE.fullmatch(l)
            assert m and m[1].startswith(family), l
            labels = m[2] or ""
            its = LABEL.findall(labels)
            assert ",".join('%s="%s"' % x for x in its) == labels, l
            key = frozenset(its)
            assert key not in out.setdefault(m[1], {}), "twice: " + l
            out[m[1]][key] = float(m[3])
    out["types"] = types
    return out


def labels(**its):
    return frozenset(its.items())


def one(m, name, **its):
    return m[name][labels(**its)]


def until(what, f, patience=10):
    end = time.time() + patience
    while True:
        try:
            v = f()
            if v:
                return v
        except (AssertionError, KeyError):
            if time.time() > end:
                raise
        assert time.time() < end, what
        time.sleep(0.05)


def quorum_and_all(b):
    """As upstream's init_aggregated_metrics."""
    c = b.connect()
    ch = c.channel()
    ch.queue_declare("prometheus_test_queue", durable=True, arguments={"x-queue-type": "quorum"})
    ch.basic_publish("", "prometheus_test_queue", b"msg")
    until("a message", lambda: ch.basic_get("prometheus_test_queue")[0])
    ch.basic_consume("prometheus_test_queue", lambda *_: None)
    c.process_data_events(0.1)
    return c


@test
def the_page(log):
    with Metrics(log) as b:
        t = b.get()
        assert "TYPE" in t and b.headers["content-type"] == "text/plain; version=0.0.4", b.headers
        b.get("/metricsooops", 404)
        b.get("/", 404)
        assert b.get("/metrics/nothing", 404) == "Unknown Registry"
        b.get(accept="text/plain, text/html")
        b.get(accept="*/*")
        b.get(accept="text/xdvi", status=406)
        b.get(accept="application/vnd.google.protobuf", status=406)
        b.get(accept_encoding="deflate")
        assert b.headers["content-encoding"] is None and b.headers["vary"] == "accept-encoding"
        r = urllib.request.Request("http://127.0.0.1:%d/metrics" % b.metrics_port, headers={"accept-encoding": "gzip"})
        a = urllib.request.urlopen(r, timeout=10)
        packed = a.read()
        assert a.headers["content-encoding"] == "gzip" and int(a.headers["content-length"]) == len(packed)
        assert b"rabbitmq_build_info" in gzip.decompress(packed) and len(packed) * 3 < len(t), (len(packed), len(t))
        b.get(status=405, method="POST")
        m = b.families("/metrics/")
        info = dict(next(iter(m["rabbitmq_build_info"])))
        assert info["rabbitmq_version"] == "4.4.2" and info["prometheus_plugin_version"] == "4.4.2", info
        assert {"prometheus_client_version", "erlang_version"} <= set(info), info
        info = dict(next(iter(m["rabbitmq_identity_info"])))
        assert info["rabbitmq_node"].startswith("rabbit@") and info["rabbitmq_cluster"] and info["rabbitmq_endpoint"] == "aggregated"
        assert info["rabbitmq_cluster_permanent_id"].startswith("rabbitmq-cluster-id-"), info
        assert m["types"]["rabbitmq_build_info"] == "gauge" and set(m["rabbitmq_build_info"].values()) == {1}
        # the telemetry is of the requests before
        who = dict(registry="default", content_type="text/plain; version=0.0.4")
        n = one(m, "telemetry_scrape_size_bytes_count", **who)
        assert one(b.families(), "telemetry_scrape_duration_seconds_count", **who) == n + 1
        assert one(m, "telemetry_scrape_size_bytes_sum", **who) > n * 10000


@test
def another_path(log):
    with Metrics(log, "prometheus.path = /bunnieshop\n") as b:
        b.families("/bunnieshop")
        b.families("/bunnieshop/per-object")
        b.get("/metrics", 404)


ALWAYS = """channel_consumers channel_messages_published_total exchange_messages_published_total channel_process_reductions_total
 channel_get_ack_total queue_get_ack_total connections_opened_total connection_incoming_bytes_total connection_incoming_packets_total
 queue_messages_published_total queue_exchange_messages_published_total process_open_fds process_max_fds io_read_ops_total
 queue_messages_ready queue_consumers erlang_uptime_seconds io_read_time_seconds_total connections""".split()
OF_NODE = """connections_opened_total process_open_fds process_max_fds io_read_ops_total erlang_uptime_seconds
 io_read_time_seconds_total connections""".split()


@test
def aggregated(log):
    with Metrics(log) as b:
        c = quorum_and_all(b)
        t = b.get()
        m = parsed(t)
        assert "prometheus_test_queue" not in t
        for n in ALWAYS:
            assert list(m["rabbitmq_" + n]) == [NONE], n
        assert "rabbitmq_auth_attempts_total" in m["types"] and "rabbitmq_auth_attempts_detailed_total" not in m["types"]
        assert one(m, "rabbitmq_auth_attempts_succeeded_total", protocol="amqp091") == 1
        assert "rabbitmq_raft_commit_latency_seconds" in m and one(m, "rabbitmq_raft_max_commit_latency_seconds", ra_system="quorum_queues") >= 0
        assert one(m, "rabbitmq_channel_messages_published_total") == 1 and one(m, "rabbitmq_queue_messages_unacked") == 1
        assert one(m, "rabbitmq_connections") == 1 and one(m, "rabbitmq_channels") == 1 and one(m, "rabbitmq_consumers") == 1
        assert one(m, "rabbitmq_queues") == 1 and one(m, "rabbitmq_queue_get_ack_total") == 1
        assert one(m, "rabbitmq_process_resident_memory_bytes") > 1e6 and one(m, "rabbitmq_disk_space_available_bytes") > 0
        assert one(m, "rabbitmq_alarms_free_disk_space_watermark") == 0 == one(m, "rabbitmq_alarms_memory_used_watermark")
        assert one(m, "rabbitmq_unreachable_cluster_peers_count") == 0
        assert abs(one(m, "process_start_time_seconds") - time.time()) < 60
        assert "rabbitmq_queue_info" not in m["types"]
        c.close()
        # what channels did stays when they are gone; what they are does not
        m = until("no channel", lambda: (lambda x: one(x, "rabbitmq_channels") == 0 and x)(b.families()))
        assert one(m, "rabbitmq_channel_messages_published_total") == 0 and one(m, "rabbitmq_exchange_messages_published_total") == 1
        assert one(m, "rabbitmq_queue_get_ack_total") == 1 and one(m, "rabbitmq_queue_exchange_messages_published_total") == 1
        b.ctl("delete_queue", "prometheus_test_queue")
        assert one(until("gone", lambda: (lambda x: one(x, "rabbitmq_queues") == 0 and x)(b.families())), "rabbitmq_queue_get_ack_total") == 0


def is_per_object(b, path):
    c = quorum_and_all(b)
    m = b.families(path)
    for n in ALWAYS:
        if n in OF_NODE:
            assert list(m["rabbitmq_" + n]) == [NONE], n
        else:
            assert m["rabbitmq_" + n] and NONE not in m["rabbitmq_" + n], n
    q = dict(vhost="/", queue="prometheus_test_queue")
    assert one(m, "rabbitmq_queue_messages_unacked", **q) == 1 and one(m, "rabbitmq_raft_term", **q) >= 1
    assert one(m, "rabbitmq_raft_commit_latency_seconds", **q) >= 0
    assert one(m, "rabbitmq_raft_commit_index", ra_system="coordination", module="rabbit_khepri") > 0
    assert one(m, "rabbitmq_queue_info", queue_type="rabbit_quorum_queue", membership="leader", **q) == 1
    assert one(m, "rabbitmq_queue_exchange_messages_published_total", exchange="", **q) == 1
    assert {"rabbitmq_auth_attempts_total", "rabbitmq_auth_attempts_detailed_total"} <= set(m["types"])
    assert dict(next(iter(m["rabbitmq_identity_info"])))["rabbitmq_endpoint"] == "per-object"
    c.close()


@test
def per_object_endpoint(log):
    with Metrics(log) as b:
        is_per_object(b, "/metrics/per-object")


@test
def per_object_by_configuration(log):
    with Metrics(log, "prometheus.return_per_object_metrics = true\n") as b:
        is_per_object(b, "/metrics")


@test
def memory_breakdown(log):
    with Metrics(log) as b:
        m = b.families("/metrics/memory-breakdown")
        assert "rabbitmq_memory_quorum_queue_erlang_process_bytes" in m and "rabbitmq_memory_binary_heap_bytes" in m
        assert "rabbitmq_memory_classic_queue_erlang_process_bytes" in m and "rabbitmq_queues" not in m
        assert one(m, "rabbitmq_memory_other_system_bytes") > 0


def g(m, name, *more, protocol="amqp091"):
    its = dict(protocol=protocol)
    if more:
        its["queue_type"] = "rabbit_%s_queue" % more[0]
    return one(m, "rabbitmq_global_" + name, **its)


@test
def global_counters(log):
    with Metrics(log) as b:
        m = b.families()
        for p in ("amqp091", "amqp10"):
            for n in ("received", "received_confirm", "routed", "unroutable_dropped", "unroutable_returned", "confirmed"):
                assert g(m, "messages_%s_total" % n, protocol=p) == 0
            for n in ("publishers", "consumers"):
                assert g(m, n, protocol=p) == 0
            for q in ("classic", "quorum", "stream", "volatile"):
                for n in ("delivered", "delivered_consume_manual_ack", "delivered_consume_auto_ack", "delivered_get_manual_ack",
                          "delivered_get_auto_ack", "get_empty", "redelivered", "acknowledged"):
                    assert g(m, "messages_%s_total" % n, q, protocol=p) == 0
        assert " 0.0\n" in b.get()
        c = b.connect()
        ch = c.channel()
        ch.queue_declare("c", durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "dead"})
        ch.queue_declare("q", durable=True, arguments={"x-queue-type": "quorum", "x-delivery-limit": 1})
        ch.queue_declare("dead", durable=True)
        ch.basic_publish("", "c", b"1")
        ch.basic_publish("", "nowhere", b"2" * 100)
        ch.basic_publish("", "nowhere", b"3" * 101, mandatory=True)
        c.process_data_events(0.1)
        m = b.families()
        assert g(m, "messages_received_total") == 3 and g(m, "messages_received_confirm_total") == 0 and g(m, "publishers") == 1
        assert g(m, "messages_routed_total") == 1 and g(m, "messages_unroutable_dropped_total") == 1
        assert g(m, "messages_unroutable_returned_total") == 1
        size = lambda le, p="amqp091": one(m, "rabbitmq_message_size_bytes_bucket", protocol=p, le=le)
        assert [size(x) for x in ("100", "1000", "10000", "100000", "1000000", "10000000", "50000000", "100000000", "+Inf")] == [2] + [3] * 8
        assert size("+Inf", "amqp10") == 0 and one(m, "rabbitmq_message_size_bytes_sum", protocol="amqp091") == 202
        assert one(m, "rabbitmq_message_size_bytes_count", protocol="amqp091") == 3
        ch.confirm_delivery()
        for q in ("q", "q", "c", "c"):
            ch.basic_publish("", q, b"x")
        m = b.families()
        assert g(m, "messages_received_confirm_total") == 4 == g(m, "messages_confirmed_total") and g(m, "messages_received_total") == 7
        # gets, manual and automatic, and one of nothing
        d, _, _ = ch.basic_get("c")
        ch.basic_nack(d.delivery_tag, requeue=True)
        d, _, _ = ch.basic_get("c")
        assert d.redelivered
        ch.basic_reject(d.delivery_tag, requeue=False)
        ch.basic_get("c", auto_ack=True)
        d, _, _ = ch.basic_get("c")
        ch.basic_ack(d.delivery_tag)
        assert ch.basic_get("c")[0] is None
        m = b.families()
        assert g(m, "messages_delivered_get_manual_ack_total", "classic") == 3 and g(m, "messages_delivered_get_auto_ack_total", "classic") == 1
        assert g(m, "messages_get_empty_total", "classic") == 1 and g(m, "messages_redelivered_total", "classic") == 1
        assert g(m, "messages_acknowledged_total", "classic") == 1 and g(m, "messages_delivered_total", "classic") == 4
        death = lambda reason, kind, how: one(m, "rabbitmq_global_messages_dead_lettered_%s_total" % reason,
                                              queue_type="rabbit_%s_queue" % kind, dead_letter_strategy=how)
        assert death("rejected", "classic", "at_most_once") == 1 and death("rejected", "classic", "disabled") == 0
        # a quorum queue without a dead letter exchange drops at its delivery limit
        for _ in range(2):
            d = until("a message", lambda: ch.basic_get("q")[0])
            ch.basic_nack(d.delivery_tag, requeue=True)
        ch.basic_qos(prefetch_count=1)
        ch.basic_consume("q", lambda c_, d_, p, x: c_.basic_ack(d_.delivery_tag))
        ch.basic_consume("dead", lambda *_: None, auto_ack=True)
        for _ in range(20):
            c.process_data_events(0.05)
        m = b.families()
        assert g(m, "consumers") == 2 and g(m, "messages_delivered_consume_auto_ack_total", "classic") == 1
        assert g(m, "messages_delivered_consume_manual_ack_total", "quorum") == g(m, "messages_acknowledged_total", "quorum") >= 1, m
        assert death("rejected", "quorum", "at_most_once") == 0
        c.close()
        m = b.families()
        assert g(m, "consumers") == 0 == g(m, "publishers") and g(m, "messages_received_total") == 7


@test
def dead_letters_at_least_once(log):
    with Metrics(log) as b, b.connect() as c:
        ch = c.channel()
        ch.queue_declare("to", durable=True)
        ch.queue_declare("q", durable=True, arguments={"x-queue-type": "quorum", "x-dead-letter-exchange": "", "x-overflow": "reject-publish",
                                                       "x-dead-letter-routing-key": "to", "x-dead-letter-strategy": "at-least-once",
                                                       "x-message-ttl": 1})
        for _ in range(3):
            ch.basic_publish("", "q", b"x")
        n = lambda reason: one(b.families(), "rabbitmq_global_messages_dead_lettered_%s_total" % reason, queue_type="rabbit_quorum_queue",
                               dead_letter_strategy="at_least_once")
        until("letters", lambda: n("confirmed") == 3)
        assert n("expired") == 3


def three_vhosts(b):
    """As upstream's detailed_metrics."""
    out = []
    for v, n, name in (("/", 3, "default"), ("vhost-1", 7, "vhost-1"), ("vhost-2", 11, "vhost-2")):
        if v != "/":
            b.ctl("add_vhost", v)
            b.ctl("set_permissions", "-p", v, "guest", ".*", ".*", ".*")
        c = b.connect(v)
        ch = c.channel()
        for q in (name + "-queue-with-messages", name + "-queue-with-consumer"):
            ch.queue_declare(q, durable=True)
            for _ in range(n):
                ch.basic_publish("", q, b"msg")
            ch.exchange_declare(q + "-direct-exchange", "direct")
            ch.exchange_declare(q + "-topic-exchange", "topic")
            ch.queue_bind(q, q + "-direct-exchange", q)
            for i in range(n):
                ch.queue_bind(q, q + "-topic-exchange", str(i + 1))
        if v == "/":
            ch.queue_declare("a_quorum_queue", durable=True, arguments={"x-queue-type": "quorum"})
        ch.basic_consume(name + "-queue-with-consumer", lambda *_: None)
        c.process_data_events(0.1)
        out.append(c)
    return out


def queues_of(m, name):
    return {(dict(k)["vhost"], dict(k)["queue"]): v for k, v in m.get(name, {}).items()}


V1 = {("vhost-1", "vhost-1-queue-with-consumer"), ("vhost-1", "vhost-1-queue-with-messages")}
V2 = {("vhost-2", "vhost-2-queue-with-consumer"), ("vhost-2", "vhost-2-queue-with-messages")}
D = {("/", "default-queue-with-consumer"), ("/", "default-queue-with-messages"), ("/", "a_quorum_queue")}


@test
def detailed(log):
    with Metrics(log) as b:
        kept = three_vhosts(b)
        get = lambda q: b.families("/metrics/detailed?" + q)
        m = b.families("/metrics/detailed")
        assert set(m["types"]) == {"rabbitmq_build_info", "rabbitmq_identity_info", "telemetry_scrape_duration_seconds",
                                   "telemetry_scrape_size_bytes"}, m["types"]
        # how many consumers, and what queues they are
        m = get("vhost=vhost-1&family=queue_consumer_count&per-object=1")
        assert queues_of(m, "rabbitmq_detailed_queue_consumers") == dict(zip(sorted(V1), (1, 0)))
        assert {(dict(k)["queue"], dict(k)["queue_type"], dict(k)["membership"]) for k in m["rabbitmq_detailed_queue_info"]} == {
            (q, "rabbit_classic_queue", "leader") for _, q in V1}
        for q in ("", "&vhost=vhost-1&vhost=vhost-2&vhost=%2f"):
            m = get("family=queue_consumer_count" + q)
            assert set(queues_of(m, "rabbitmq_detailed_queue_consumers")) == V1 | V2 | D
            assert queues_of(m, "rabbitmq_detailed_queue_info").keys() == V1 | V2 | D
        # how many messages
        count = lambda q: queues_of(get(q + "family=queue_coarse_metrics"), "rabbitmq_detailed_queue_messages")
        assert count("vhost=vhost-1&") == {q: 7 for q in V1}
        assert count("vhost=vhost-1&vhost=vhost-2&") == {**{q: 7 for q in V1}, **{q: 11 for q in V2}}
        assert count("") == {**{q: 7 for q in V1}, **{q: 11 for q in V2}, **{q: 3 for q in D}, ("/", "a_quorum_queue"): 0}
        assert count("vhost=there-is-none&") == {}
        # what was delivered, and published
        for v, n in (("vhost-1", 7), ("vhost-2", 11)):
            m = get("vhost=%s&family=queue_delivery_metrics" % v)
            assert queues_of(m, "rabbitmq_detailed_queue_messages_delivered_ack_total") == {(v, v + "-queue-with-consumer"): n}
            m = get("vhost=%s&family=exchange_metrics" % v)
            assert m["rabbitmq_detailed_exchange_messages_published_total"] == {labels(vhost=v, exchange=""): 2 * n}
            m = get("vhost=%s&family=queue_exchange_metrics" % v)
            assert m["rabbitmq_detailed_queue_exchange_messages_published_total"] == {
                labels(vhost=v, exchange="", queue=v + x): n for x in ("-queue-with-messages", "-queue-with-consumer")}
        m = get("vhost=vhost-1&family=queue_metrics")
        assert set(queues_of(m, "rabbitmq_detailed_queue_messages_ram")) == V1
        assert queues_of(m, "rabbitmq_detailed_queue_messages_bytes") == {q: 21 for q in V1}
        m = get("vhost=vhost-1&family=queue_consumer_count&family=queue_metrics")
        assert queues_of(m, "rabbitmq_detailed_queue_consumers") == dict(zip(sorted(V1), (1, 0)))
        # of the cluster
        m = get("family=vhost_status")
        assert m["rabbitmq_cluster_vhost_status"] == {labels(vhost=v): 1 for v in ("/", "vhost-1", "vhost-2")}
        m = get("family=exchange_bindings")["rabbitmq_cluster_exchange_bindings"]
        assert m[labels(vhost="vhost-2", exchange="vhost-2-queue-with-messages-topic-exchange", type="topic")] == 11
        assert m[labels(vhost="vhost-2", exchange="vhost-2-queue-with-messages-direct-exchange", type="direct")] == 1
        m = get("family=exchange_names")["rabbitmq_cluster_exchange_name"]
        mine = {(dict(k)["vhost"], dict(k)["exchange"]) for k in m if not dict(k)["exchange"].startswith("amq.")}
        assert len(mine) == 12 and set(m.values()) == {1}, mine
        # Raft
        assert "rabbitmq_detailed_raft_term" not in get("family=ra_metrics&vhost=foo")
        assert get("family=ra_metrics&vhost=/")["rabbitmq_detailed_raft_term"] == {labels(vhost="/", queue="a_quorum_queue"): 1}
        # only queues whose names match
        assert count("queue=quorum&") == {("/", "a_quorum_queue"): 0}
        assert count("queue=%5Evhost-1&") == {q: 7 for q in V1}
        assert count("queue=nonexistent_pattern&") == {} and len(count("queue=&")) == 7
        m = get("family=queue_consumer_count&queue=with-consumer")
        assert set(queues_of(m, "rabbitmq_detailed_queue_consumers").values()) == {1} and len(m["rabbitmq_detailed_queue_info"]) == 3
        m = get("family=queue_delivery_metrics&queue=vhost-1")
        assert queues_of(m, "rabbitmq_detailed_queue_messages_delivered_ack_total") == {("vhost-1", "vhost-1-queue-with-consumer"): 7}
        assert get("family=ra_metrics&queue=quorum")["rabbitmq_detailed_raft_term"]
        assert "rabbitmq_detailed_raft_term" not in get("family=ra_metrics&queue=default")
        bad = lambda q: b.get("/metrics/detailed?family=queue_coarse_metrics&" + q, 400)
        assert bad("queue=a&queue=b") == "Only one 'queue' query parameter is allowed"
        assert bad("queue=" + "a" * 2001) == "'queue' regex too long"
        assert bad("queue=" + urllib.parse.quote("*(")).startswith("Invalid 'queue' regex")
        for c in kept:
            c.close()


@test
def odd_names(log):
    with Metrics(log) as b:
        v, q, x = 'vhost"\n\\', 'queue"\\', 'exchange"\\'
        b.ctl("add_vhost", v)
        b.ctl("set_permissions", "-p", v, "guest", ".*", ".*", ".*")
        with b.connect(v) as c:
            ch = c.channel()
            ch.queue_declare(q, durable=True)
            ch.exchange_declare(x)
            ch.queue_bind(q, x, q)
            ch.basic_publish(x, q, b"msg")
            c.process_data_events(0.1)
            V, Q, X = 'vhost\\"\\n\\\\', 'queue\\"\\\\', 'exchange\\"\\\\'
            get = lambda f: b.families("/metrics/detailed?family=" + f)
            assert get("queue_coarse_metrics")["rabbitmq_detailed_queue_messages"] == {labels(vhost=V, queue=Q): 1}
            (k, n), = get("channel_exchange_metrics")["rabbitmq_detailed_channel_messages_published_total"].items()
            assert n == 1 and dict(k)["vhost"] == V and dict(k)["exchange"] == X and dict(k)["channel"], k
            (k, n), = get("channel_queue_exchange_metrics")["rabbitmq_detailed_queue_messages_published_total"].items()
            assert n == 1 and set(dict(k)) == {"channel", "queue_vhost", "queue", "exchange_vhost", "exchange"}, k
            assert get("exchange_metrics")["rabbitmq_detailed_exchange_messages_published_total"] == {labels(vhost=V, exchange=X): 1}
            for f, name in (("exchange_names", "exchange_name"), ("exchange_bindings", "exchange_bindings")):
                assert get(f)["rabbitmq_cluster_" + name][labels(vhost=V, exchange=X, type="direct")] == 1


@test
def streams(log):
    with Metrics(log, plugins=["rabbitmq_stream"]) as b:
        assert g(b.families(), "messages_received_total", protocol="stream") == 0
        kept = []
        for s, n in (("s1", 2), ("s2", 3)):
            c = StreamClient(b.stream_port)
            c.create(s)
            c.declare(1, s)
            for i in range(2):
                c.publish(1, [b"m"] * n, first=i * n + 1)
            c.confirmed(2 * n)
            c.subscribe(1, s, FIRST, credit=1)
            c.subscribe(2, "none", FIRST, credit=1)
            kept.append(c)
        m = until("messages", lambda: (lambda x: g(x, "messages_confirmed_total", protocol="stream") == 10 and x)(b.families()))
        assert g(m, "messages_received_total", protocol="stream") == 10 == g(m, "messages_received_confirm_total", protocol="stream")
        assert g(m, "publishers", protocol="stream") == 2 == g(m, "consumers", protocol="stream")
        assert g(m, "stream_error_stream_does_not_exist_total", "stream", protocol="stream") == 2
        assert g(m, "messages_delivered_total", "stream", protocol="stream") > 0
        lag = one(m, "rabbitmq_stream_consumer_max_offset_lag")
        m = b.families("/metrics/detailed?family=stream_consumer_metrics")
        assert set(queues_of(m, "rabbitmq_detailed_stream_consumer_max_offset_lag")) == {("/", "s1"), ("/", "s2")}, m
        assert lag >= 0
        for c in kept:
            c.close()


@test
def authentication(log):
    with Metrics(log, "prometheus.authentication.enabled = true\n") as b:
        for u, tag in (("monitor", "monitoring"), ("manager", "management")):
            b.ctl("add_user", u, u)
            b.ctl("set_user_tags", u, tag)
        auth = lambda u, p: {"Authorization": "Basic " + base64.b64encode((u + ":" + p).encode()).decode()}
        b.get(status=401)
        assert b.headers["www-authenticate"] == 'Basic realm="RabbitMQ Prometheus"'
        b.get(status=401, **auth("monitor", "wrong"))
        b.get(status=401, **auth("manager", "manager"))
        b.get(status=401, Authorization="Basic ???")
        b.get(**auth("monitor", "monitor"))
        b.get(**auth("guest", "guest"))


@test
def more_listeners(log):
    other = free_port()
    with Metrics(log, "prometheus.listeners.tcp.other = 127.0.0.1:%d\n" % other, plugins=["rabbitmq_management"]) as b:
        b.get()
        b.get(port=other)
        out = b.tool("listeners", script="rabbitmq-diagnostics")[1]
        assert out.count("http/prometheus") == 2, out
        import json
        r = urllib.request.Request("http://127.0.0.1:%d/api/overview" % b.management_port,
                                   headers={"Authorization": "Basic Z3Vlc3Q6Z3Vlc3Q="})
        o = json.load(urllib.request.urlopen(r, timeout=10))
        assert sorted((c["description"], c["path"]) for c in o["contexts"]) == [("RabbitMQ Management", "/"), ("RabbitMQ Prometheus", "/"),
                                                                              ("RabbitMQ Prometheus", "/")], o["contexts"]
        b.ctl("stop_app")
        try:
            b.get()
            assert False, "still there"
        except urllib.error.URLError:
            pass
        b.ctl("start_app")
        b.get()
        b.get(port=other)


def main():
    which, logs = sys.argv[1], sys.argv[2]
    os.makedirs(logs, exist_ok=True)
    bad = 0
    for f in TESTS:
        if which in ("all", f.__name__):
            try:
                f(os.path.join(logs, "prometheus-" + f.__name__ + ".log"))
                print("ok  ", f.__name__, flush=True)
            except Exception:
                bad += 1
                print("FAIL", f.__name__, flush=True)
                traceback.print_exc()
    print(bad, "failed")
    sys.exit(1 if bad else 0)


main()
