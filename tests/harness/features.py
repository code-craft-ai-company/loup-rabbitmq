#!/usr/bin/env python3
"""What the configuration turns on and off: deprecated features, types of queues, limits, the product's name, the reset guard.
python tests/harness/features.py [test[,test]|all] [log dir]. Needs `pip install pika`."""
import base64, hashlib, json, os, re, shutil, socket, struct, sys, tempfile, threading, time, traceback, zlib, urllib.error, urllib.request
import pika
from pika.exceptions import AMQPError, ChannelClosedByBroker, ConnectionClosedByBroker
from amqp10_client import ACCEPTED, SOURCE, TARGET, Client, D, Refused, Sym, UInt, enc, message, ANNOTATIONS, PROPERTIES, DATA
from broker import Broker
from cluster import Cluster
from mqtt_client import Mqtt
from ports import free_port
from stomp_client import Stomp
from raw_client import Raw

LOGS = None


def broker(name, config, plugins=(), start=True):
    return Broker(os.path.join(LOGS, "features-%s.log" % name) if LOGS else None, config=config, plugins=plugins, start=start)


def connect(b): return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port))


def refusal(b, f):
    """The code and the text with which the broker refuses it."""
    c = connect(b)
    try:
        f(c.channel())
        c.process_data_events()
    except (ChannelClosedByBroker, ConnectionClosedByBroker) as e:
        return e.reply_code, e.reply_text
    finally:
        if c.is_open: c.close()
    return None


def ctl(b, *args, script="rabbitmqctl", code=0):
    got, out, err = b.tool(*args, script=script)
    assert got == code, (args, got, out, err)
    return out if code == 0 else err


def api(b, path, method="GET", body=None):
    r = urllib.request.Request("http://127.0.0.1:%d/api%s" % (b.management_port, path), method=method,
                               data=None if body is None else json.dumps(body).encode(),
                               headers={"content-type": "application/json",
                                        "authorization": "Basic " + base64.b64encode(b"guest:guest").decode()})
    try:
        with urllib.request.urlopen(r) as a: return a.status, json.loads(a.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def logged(b):
    with open(b.log.name) as f: return f.read()


def test_global_qos():
    for permitted in (True, False):
        b = broker("qos-%s" % permitted, "deprecated_features.permit.global_qos = %s\n" % str(permitted).lower())
        try:
            c = connect(b)
            ch = c.channel()
            for q in "one", "two":
                ch.queue_declare(q, durable=True)
                for i in range(5): ch.basic_publish("", q, b"%d" % i)
            got = []
            ch.basic_qos(prefetch_count=3, global_qos=True)
            for q in "one", "two": ch.basic_consume(q, lambda _, m, p, body: got.append(m.delivery_tag))
            c.process_data_events(0.5)
            # together three, or three each
            assert len(got) == (3 if permitted else 6), got
            if permitted:
                ch.basic_ack(got[0])
                c.process_data_events(0.3)
                assert len(got) == 4, got
                ch.basic_nack(got[3], multiple=True, requeue=False)
                c.process_data_events(0.3)
                assert len(got) == 7, got
                # what `basic.get` gives does not count
                ch.queue_declare("three", durable=True)
                ch.basic_publish("", "three", b"x")
                tag = ch.basic_get("three")[0].delivery_tag
                ch.basic_ack(tag)
                c.process_data_events(0.3)
                assert len(got) == 7, got
                ch.basic_qos(prefetch_count=0, global_qos=True)
                c.process_data_events(0.3)
                assert len(got) == 10, got
                ch.basic_nack(0, multiple=True, requeue=True)
                c.process_data_events(0.3)
                assert len(got) == 16, got
                quorum = refusal(b, lambda x: (x.queue_declare("q", durable=True, arguments={"x-queue-type": "quorum"}),
                                               x.basic_qos(prefetch_count=1, global_qos=True), x.basic_consume("q", print)))
                assert quorum == (540, "NOT_IMPLEMENTED - queue 'q' in vhost '/' does not support global qos"), quorum
            c.close()
            assert logged(b).count("Deprecated features: `global_qos`: Feature `global_qos` is deprecated.") == 1
        finally:
            b.stop()


def test_queue_types():
    b = broker("types", "queue_types.quorum.enabled = false\nqueue_types.stream.enabled = false\n"
               "exchange_types.local_random.enabled = false\n", ["rabbitmq_management"])
    try:
        for t in "quorum", "stream":
            code, text = refusal(b, lambda ch: ch.queue_declare("a", durable=True, arguments={"x-queue-type": t}))
            assert code == 541 and text == ("INTERNAL_ERROR - Cannot declare a queue 'queue 'a' in vhost '/'' of type 'rabbit_%s_queue' "
                "on node 'rabbit@localhost': the corresponding feature flag is disabled" % t), (code, text)
        assert refusal(b, lambda ch: ch.queue_declare("a", durable=True)) is None
        assert refusal(b, lambda ch: ch.exchange_declare("x", "x-local-random")) == (
            406, "PRECONDITION_FAILED - x-local-random exchange is disabled by configuration")
        code, said = api(b, "/queues/%2F/b", "PUT", {"durable": True, "arguments": {"x-queue-type": "quorum"}})
        assert code == 400 and "feature flag is disabled" in said["reason"], (code, said)
    finally:
        b.stop()


def test_deprecated_features():
    b = broker("deprecated", "deprecated_features.permit.transient_nonexcl_queues = true\n", ["rabbitmq_management"])
    try:
        rows = json.loads(ctl(b, "list_deprecated_features", "--formatter", "json"))
        states = {r["name"]: (r["deprecation_phase"], r["state"]) for r in rows}
        assert states["transient_nonexcl_queues"] == ("denied_by_default", "permitted"), states
        assert states["global_qos"] == ("denied_by_default", "denied"), states
        assert states["ram_node_type"] == ("removed", "denied"), states
        assert states["management_metrics_collection"] == ("permitted_by_default", "permitted"), states
        check = "check_if_any_deprecated_features_are_used"
        assert "no deprecated features in use" in ctl(b, check, script="rabbitmq-diagnostics")
        assert api(b, "/deprecated-features/used") == (200, [])
        c = connect(b)
        c.channel().queue_declare("t", durable=False)
        assert "transient_nonexcl_queues" in ctl(b, check, script="rabbitmq-diagnostics", code=69)
        assert [r["name"] for r in api(b, "/deprecated-features/used")[1]] == ["transient_nonexcl_queues"]
        assert len(api(b, "/deprecated-features")[1]) == 8
        c.close()
        # the older name for the leader's place
        code, text = refusal(b, lambda ch: ch.queue_declare("m", durable=True, arguments={"x-queue-master-locator": "min-masters"}))
        assert code == 541 and "Feature `queue_master_locator` is deprecated." in text, (code, text)
        said = ctl(b, "set_policy", "p", "x", '{"queue-master-locator":"client-local"}', code=69)
        assert "use of deprecated queue-master-locator argument is not permitted" in said, said
    finally:
        b.stop()
    b = broker("locator", "deprecated_features.permit.queue_master_locator = true\n"
               "deprecated_features.permit.management_metrics_collection = false\n", ["rabbitmq_management"])
    try:
        assert refusal(b, lambda ch: ch.queue_declare("m", durable=True, arguments={"x-queue-master-locator": "min-masters"})) is None
        assert "is not a valid master locator" in ctl(b, "set_policy", "p", "x", '{"queue-master-locator":"here"}', code=69)
        ctl(b, "set_policy", "p", "x", '{"queue-master-locator":"client-local"}')
        assert "queue_totals" not in api(b, "/overview")[1]
    finally:
        b.stop()


def test_limits():
    b = broker("limits", "policies.max_name_length = 10\npolicies.max_definition_size = 60\nruntime_parameters.limits.policy = 2\n"
               "runtime_parameters.global.max_name_length = 20\n", ["rabbitmq_management"])
    try:
        policy = '{"max-length":1}'
        assert "policy name exceeds the maximum length of 10 bytes" in ctl(b, "set_policy", "p" * 11, "x", policy, code=69)
        big = json.dumps({"dead-letter-exchange": "x" * 100})
        assert "policy definition exceeds the maximum size of 60 bytes" in ctl(b, "set_policy", "p", "x", big, code=69)
        ctl(b, "add_vhost", "other")
        ctl(b, "set_policy", "a", "x", policy)
        ctl(b, "set_policy", "-p", "other", "b", "x", policy)
        assert "component policy is limited to 2" in ctl(b, "set_policy", "c", "x", policy, code=69)
        code, said = api(b, "/policies/%2F/d", "PUT", {"pattern": "x", "definition": {"max-length": 1}})
        assert code == 400 and "component policy is limited to 2" in said["reason"], (code, said)
        assert "Limit reached: component policy is limited to 2" in logged(b)
        ctl(b, "set_global_parameter", "short", "1")
        assert "exceeds the maximum" in ctl(b, "set_global_parameter", "much_longer_than_that_is", "1", code=69)
        # what was there before is there again
        b.restart()
        assert "a" in ctl(b, "list_policies")
    finally:
        b.stop()


def test_product():
    b = broker("product", "product.name = Hare\nproduct.version = 7.1\n", ["rabbitmq_management", "rabbitmq_prometheus"], start=False)
    motd = os.path.join(b.home, "today")
    with open(motd, "w") as f: f.write("carrots\n\nare good\n")
    with open(b.options[-1], "a") as f: f.write("motd_file = %s\nprometheus.tcp.port = %d\n" % (motd, b.stream_port))
    try:
        b.start()
        o = api(b, "/overview")[1]
        assert (o["product_name"], o["product_version"], o["rabbitmq_version"]) == ("Hare", "7.1", "4.4.2"), o
        assert api(b, "/version") == (200, "7.1")
        said = ctl(b, "status")
        assert "Product name: Hare\nProduct version: 7.1\nRabbitMQ version: 4.4.2\n" in said, said
        assert "Hare 7.1 on" in ctl(b, "cluster_status")
        text = urllib.request.urlopen("http://127.0.0.1:%d/metrics" % b.stream_port).read().decode()
        assert 'product_name="Hare",product_version="7.1",rabbitmq_version="4.4.2"' in text
        for line in "Starting Hare 7.1", "Based on RabbitMQ 4.4.2", "carrots", "are good", "data dir       : " + b.data:
            assert line in logged(b), line
    finally:
        b.stop()


def test_reset_guard():
    b = broker("guard", "prevent_startup_if_node_was_reset = true\n")
    try:
        assert os.path.exists(os.path.join(b.data, "node_initialized.marker"))
        ctl(b, "add_vhost", "kept")
        b.restart()
        assert "kept" in ctl(b, "list_vhosts")
        b.kill()
        for f in os.listdir(b.data):
            if f == "node_initialized.marker": continue
            path = os.path.join(b.data, f)
            shutil.rmtree(path) if os.path.isdir(path) else os.unlink(path)
        try:
            b.start()
        except Exception:
            pass
        else:
            raise AssertionError("it started")
        assert "cluster_already_initialized_but_tables_empty" in logged(b)
        assert "Node has already been initialized, but database appears empty." in logged(b)
    finally:
        b.stop()


def subject(text, body):
    return enc(D(PROPERTIES, [None, None, None, text])) + enc(D(DATA, body))


def test_old_addresses():
    b = broker("addresses", "deprecated_features.permit.amqp_address_v1 = true\n")
    try:
        c = Client(b.port)
        s = c.session()
        # a queue that is made
        to = s.sender("/queue/made")
        assert to.go("1").descriptor == ACCEPTED
        assert s.receiver("made", credit=1).get().body == b"1"
        assert s.receiver("/amq/queue/made").address == "/amq/queue/made"
        durable = s.sender(None, target=D(TARGET, ["/queue/kept", UInt(2)]))
        assert durable.go("2").descriptor == ACCEPTED
        assert ("made\tfalse" in ctl(b, "list_queues", "name", "durable")) and ("kept\ttrue" in ctl(b, "list_queues", "name", "durable"))
        # one that is bound
        there = s.receiver("/topic/a.*", credit=5)
        other = s.receiver("/exchange/amq.fanout/ignored", credit=5)
        assert s.sender("/topic/a.b").go("3").descriptor == ACCEPTED
        assert there.get().body == b"3"
        assert s.sender("/exchange/amq.topic").go("", message=subject("a.c", b"4")).descriptor == ACCEPTED
        assert there.get().body == b"4"
        assert s.sender("/queue").go("", message=subject("kept", b"5")).descriptor == ACCEPTED
        assert s.sender("/exchange/amq.fanout").go("6").descriptor == ACCEPTED
        assert other.get().body == b"6"
        assert ctl(b, "list_queues", "name").count("amq.gen") == 2
        for address, what in (("/exchange/none/k", "no exchange 'none' in vhost '/'"),
                              ("/amq/queue/none", "no queue 'none' in vhost '/'"),
                              ("/what/ever", 'Attach refused: {unknown_destination,"/what/ever"}'),
                              ("/exchange/a/b/c", 'Attach refused: {invalid_destination,exchange,"/a/b/c"}')):
            for f in s.sender, s.receiver:
                try:
                    f(address)
                except Refused as e:
                    assert e.description == what, e
                else:
                    raise AssertionError("not refused: " + address)
        # those of version 2 as ever
        assert s.sender("/queues/kept").go("7").descriptor == ACCEPTED
        c.close()
    finally:
        b.stop()


def test_filters_without_descriptor():
    for permitted in (True, False):
        b = broker("filters-%s" % permitted, "deprecated_features.permit.amqp_filter_set_bug = %s\n" % str(permitted).lower())
        try:
            conn = connect(b)
            ch = conn.channel()
            ch.queue_declare("s", durable=True, arguments={"x-queue-type": "stream"})
            ch.confirm_delivery()
            for i in range(5): ch.basic_publish("", "s", b"%d" % i)
            conn.close()
            c = Client(b.port)
            r = c.session().receiver("/queues/s", credit=5, settled=True, filter={Sym("rabbitmq:stream-offset-spec"): UInt(3)})
            if permitted:
                assert [m.body for m in r.many(2)] == [b"3", b"4"]
            else:
                assert not r.source[7], r.source
            c.close()
        finally:
            b.stop()


def test_policies_place_queues():
    with Cluster(3) as c:
        first = c.nodes[0]
        ctl(first, "set_policy", "spread", "^spread", '{"queue-leader-locator":"balanced"}')
        ctl(first, "set_policy", "small", "^small", '{"initial-cluster-size":1}')
        ch = first.connect().channel()
        def leaders(name, kind, n=6):
            for i in range(n): ch.queue_declare("%s-%s-%d" % (name, kind, i), durable=True, arguments={"x-queue-type": kind})
            out = ctl(first, "-q", "list_queues", "name", "leader" if kind != "classic" else "pid", "members", "--no-table-headers")
            return [l.split("\t")[1:] for l in out.splitlines() if l.startswith("%s-%s-" % (name, kind))]
        for kind in "quorum", "stream", "classic":
            here, there = leaders("here", kind), leaders("spread", kind)
            assert len({l[0].split(".")[0] for l in here}) == 1, (kind, here)
            assert len({l[0].split(".")[0] for l in there}) > 1, (kind, there)
        members = leaders("small", "stream", 1)[0][1]
        assert members.count("@") == 1, members

def got(ch, queue):
    for _ in range(50):
        m, p, body = ch.basic_get(queue, auto_ack=True)
        if m: return p, body
        time.sleep(0.1)
    raise AssertionError("nothing in " + queue)


def is_now(ms): return abs(ms - time.time() * 1000) < 5000


def test_headers_that_the_broker_sets():
    config = "message_interceptors.incoming.set_header_routing_node.overwrite = %s\n" \
             "message_interceptors.incoming.set_header_timestamp.overwrite = %s\n"
    for again in (True, False):
        b = broker("headers-%s" % again, config % ((str(again).lower(),) * 2))
        try:
            c = connect(b)
            ch = c.channel()
            args = {"q": {}, "quorum": {"x-queue-type": "quorum"}, "s": {"x-queue-type": "stream"}}
            for q, a in args.items():
                ch.queue_declare(q, durable=True, arguments=a)
                ch.queue_bind(q, "amq.fanout")
            ch.confirm_delivery()
            own = {"timestamp_in_ms": 1000, "x-routed-by": "rabbit@my-node"}
            client = Client(b.port)
            session = client.session()
            to = session.sender("/exchanges/amq.fanout")

            def is_marked(p):
                assert set(p.headers) == {"timestamp_in_ms", "x-routed-by"}, p.headers
                assert is_now(p.headers["timestamp_in_ms"]) and p.timestamp == p.headers["timestamp_in_ms"] // 1000, p
                assert "@" in p.headers["x-routed-by"] and p.headers["x-routed-by"] != "rabbit@my-node", p.headers
            ch.basic_publish("amq.fanout", "", b"1")
            for q in "q", "quorum": is_marked(got(ch, q)[0])
            ch.basic_publish("amq.fanout", "", b"2", pika.BasicProperties(timestamp=1, headers=own))
            for q in "q", "quorum":
                p = got(ch, q)[0]
                if again: is_marked(p)
                else: assert (p.timestamp, p.headers) == (1, own), p
            # from AMQP 1.0, to it and to others
            assert to.go("3").descriptor == ACCEPTED
            for q in "q", "quorum": is_marked(got(ch, q)[0])
            assert to.go("4").descriptor == ACCEPTED
            seen = []
            for q in "q", "quorum":
                r = session.receiver("/queues/" + q, credit=1)
                m = r.get()
                r.accept(m)
                seen.append(m.section(ANNOTATIONS))
            spec = Sym("rabbitmq:stream-offset-spec")
            r = session.receiver("/queues/s", credit=9, settled=True, filter={spec: D(spec, "first")})
            seen += [m.section(ANNOTATIONS) for i, m in enumerate(r.many(4)) if again or i != 1]
            for a in seen:
                assert is_now(a["x-opt-rabbitmq-received-time"]) and "@" in a["x-routed-by"], a
            assert to.go("", message=message("5", annotations={Sym("x-routed-by"): "me"})).descriptor == ACCEPTED
            assert (got(ch, "q")[0].headers["x-routed-by"] == "me") != again
            client.close()
            c.close()
        finally:
            b.stop()


def test_when_it_was_sent():
    mqtt, stomp = free_port(), free_port()
    b = broker("sent", "message_interceptors.outgoing.timestamp.enabled = true\n"
               "message_interceptors.incoming.set_header_timestamp.overwrite = false\n"
               "mqtt.message_interceptors.incoming.set_client_id_annotation.enabled = true\n"
               "mqtt.listeners.tcp.1 = 127.0.0.1:%d\nstomp.listeners.tcp.1 = 127.0.0.1:%d\n" % (mqtt, stomp),
               ["rabbitmq_mqtt", "rabbitmq_stomp"])
    try:
        c = connect(b)
        ch = c.channel()
        for q, a in ("q", {}), ("s", {"x-queue-type": "stream"}):
            ch.queue_declare(q, durable=True, arguments=a)
            ch.queue_bind(q, "amq.topic", "t")
        name = "\U0001f194"
        m = Mqtt(mqtt, name)
        m.subscribe(("t", 1))
        m.publish("t", b"1", qos=1, user=[("x-opt-mqtt-client-id", "another")])

        def is_marked(p, more=frozenset()):
            h = p.headers
            assert set(h) == {"timestamp_in_ms", "x-opt-mqtt-client-id", "x-opt-rabbitmq-sent-time"} | more, h
            assert h["x-opt-mqtt-client-id"] == name and is_now(h["timestamp_in_ms"]) and is_now(h["x-opt-rabbitmq-sent-time"]), h
        p, body = got(ch, "q")
        assert body == b"1"
        assert p.timestamp == p.headers["timestamp_in_ms"] // 1000, p
        is_marked(p)
        ch.basic_qos(prefetch_count=1)
        for how, p, body in ch.consume("s", arguments={"x-stream-offset": "first"}, inactivity_timeout=5):
            assert how, "nothing in the stream"
            is_marked(p, {"x-stream-offset"})
            break
        ch.cancel()
        # its own clients see what was sent
        assert dict(m.message(b"1").props).get("user") == [("x-opt-mqtt-client-id", "another")]
        # clients of STOMP and AMQP 1.0
        m.publish("t", b"2", qos=1)
        s = Stomp(stomp)
        s.send("SUBSCRIBE", {"destination": "/amq/queue/q", "id": "0", "ack": "auto"})
        f = s.expect("MESSAGE")
        assert is_now(int(f.headers["x-opt-rabbitmq-sent-time"])) and f.headers["x-opt-mqtt-client-id"] == name, f
        s.close()
        # (until it is gone, it may still take one)
        while ch.queue_declare("q", passive=True).method.consumer_count: time.sleep(0.05)
        m.publish("t", b"3", qos=1)
        client = Client(b.port)
        r = client.session().receiver("/queues/q", credit=1)
        a = r.get().section(ANNOTATIONS)
        assert is_now(a["x-opt-rabbitmq-sent-time"]) and is_now(a["x-opt-rabbitmq-received-time"]), a
        assert a["x-opt-mqtt-client-id"] == name, a
        client.close()
        m.disconnect()
        c.close()
    finally:
        b.stop()


def test_access_log():
    home = tempfile.mkdtemp()
    told, other, port = home + "/logs/http", home + "/not-this", free_port()
    b = broker("access", "http_dispatch.access_log_dir = %s\nmanagement.http_log_dir = %s\nprometheus.tcp.port = %d\n"
               "prometheus.authentication.enabled = true\n" % (told, other, port), ["rabbitmq_management", "rabbitmq_prometheus"])

    def ask(path, port=b.management_port, user="guest:guest", **headers):
        r = urllib.request.Request("http://127.0.0.1:%d%s" % (port, path), headers={k.replace("_", "-"): v for k, v in headers.items()})
        if user: r.add_header("authorization", "Basic " + base64.b64encode(user.encode()).decode())
        try:
            with urllib.request.urlopen(r) as a: return a.status, len(a.read())
        except urllib.error.HTTPError as e:
            return e.code, len(e.read())
    try:
        assert os.path.getsize(told + "/access.log") == 0 and not os.path.exists(other)
        got = [ask("/api/overview?columns=node", user_agent='a "b" \\c', referer="http://there/"), ask("/api/whoami", user="nobody:x"),
               ask("/js/main.js", user=None), ask("/api/nothing"), ask("/metrics", port), ask("/elsewhere", port),
               ask("/metrics", port, user="somebody:x")]
        with open(told + "/access.log") as f: lines = f.read().split("\n")
        want = [("guest", "/api/overview", "http://there/", 'a \\"b\\" \\\\c'), ("nobody", "/api/whoami"), ("-", "/js/main.js"),
                ("-", "/api/nothing"), ("guest", "/metrics"), ("-", "/elsewhere"), ("somebody", "/metrics")]
        assert [g[0] for g in got] == [200, 401, 200, 404, 200, 404, 401] and len(lines) == len(want) + 1, (got, lines)
        for line, w, (code, size) in zip(lines, want, got):
            referer, agent = w[2:] or ("", "Python-urllib/%d.%d" % sys.version_info[:2])
            m = re.fullmatch(r'127\.0\.0\.1 - (\S+) \[\d\d/[A-Z][a-z]{2}/\d{4}:\d\d:\d\d:\d\d \+0000\] '
                r'"GET (\S+) HTTP/1\.1" (\d+) (\d+) (.*)', line)
            assert m and m.groups() == (w[0], w[1], str(code), str(size), '"%s" "%s"' % (referer, agent)), (line, w, code, size)
        # nothing of it is in the node's own log
        assert "/api/overview" not in logged(b)
    finally:
        b.stop()
        shutil.rmtree(home)


def test_config_files():
    """What files include, take from other files and say after each other."""
    home = tempfile.mkdtemp()
    os.makedirs(home + "/more/deeper")
    os.mkdir(home + "/conf.d")

    def put(name, text):
        with open(os.path.join(home, name), "w") as f: f.write(text)
    put("rabbitmq.conf", "cluster_name = first\nheartbeat = 11\ninclude more/*.conf  # all of them\nmax_message_size = $(<sizes/one )\n"
        "include nowhere/*.conf\ninclude more/none.conf\n")
    os.mkdir(home + "/sizes")
    put("sizes/one", "1000\n")
    put("more/b.conf", "heartbeat = 13\nproduct.name = From B\n")
    put("more/a.conf", "heartbeat = 12\ninclude deeper/c.conf\nproduct.name = From A\n")
    put("more/deeper/c.conf", "product.version = $(<version)\n")
    put("more/deeper/version", "7.7\n")
    put("more/.hidden.conf", "nonsense\n")
    put("more/other.txt", "nonsense\n")
    put("conf.d/20.conf", "cluster_name = last\n")
    put("conf.d/10.conf", "cluster_name = middle\n")

    def started(more, main=home + "/rabbitmq.conf"):
        b = broker("files", "", start=False)
        usual = b.environment
        b.environment = lambda: dict(usual(), RABBITMQ_CONFIG_FILE=main, RABBITMQ_CONFIG_FILES=more)
        return b
    try:
        for more, name in ((home + "/conf.d/1*.conf", "middle"), (home + "/conf.d", "last"), (home + "/conf.d/x*", "first")):
            b = started(more)
            try:
                b.start()
                c = connect(b)
                its = {k: getattr(v, "decode", lambda: v)() for k, v in c._impl.server_properties.items()}
                assert its["cluster_name"] == name and "Starting From B 7.7" in logged(b), its
                assert c._impl._heartbeat_checker._timeout == 13
                ch = c.channel()
                try:
                    ch.basic_publish("", "q", bytes(1001))
                    ch.queue_declare("q", passive=True)
                    raise AssertionError("it is too large")
                except AMQPError: pass
                c.close()
            finally: b.stop()
        for text, why in (("include rabbitmq.conf", "files include each other without end"), ("heartbeat = $(<none)", "unable to open"),
                          ("include a b", "is not of the form")):
            put("rabbitmq.conf", text + "\n")
            b = started("")
            b.launch()
            assert b.process.wait(20) != 0 and why in logged(b), (text, logged(b))
            b.stop()
    finally: shutil.rmtree(home)


def test_systemd():
    home = tempfile.mkdtemp()
    for at in home + "/notify", "\0loup-rabbitmq-%d" % os.getpid():
        s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        s.bind(at)
        s.settimeout(10)
        os.environ.update(NOTIFY_SOCKET=at.replace("\0", "@"), WATCHDOG_USEC="400000")
        try:
            b = broker("systemd", "", start=False)
            usual = b.environment
            b.environment = lambda: dict(usual(), RABBITMQ_ALLOW_INPUT="1")
            b.start()
            beats = []

            def next_():
                while True:
                    t = s.recv(4096).decode()
                    if t != "WATCHDOG=1\n": return t
                    beats.append(time.time())
            assert [next_() for _ in range(3)] == ["STATUS=Startup in progress\n",
                "STATUS=Startup in progress (core ready, starting plugins)\n", "READY=1\nSTATUS=\n"]
            ctl(b, "stop_app")
            assert [next_() for _ in range(2)] == ["STATUS=\n", "STATUS=Standing by\n"]
            time.sleep(1)
            ctl(b, "start_app")
            assert [next_() for _ in range(3)][2] == "READY=1\nSTATUS=\n"
            del beats[:]
            s.settimeout(0.1)
            end = time.time() + 1.5
            while time.time() < end:
                try: assert next_() is None
                except TimeoutError: pass
            s.settimeout(10)
            assert len(beats) >= 5 and all(0.1 < y - x < 0.4 for x, y in zip(beats[1:], beats[2:])), beats
            b.process.terminate()
            assert [next_() for _ in range(3)] == ["STATUS=\n", "STATUS=Standing by\n", "STOPPING=1\n"]
            b.process.wait(10)
            if "\0" not in at: assert "\u2014 RabbitMQ 4.4.2: booting\7" in logged(b), logged(b)[:300]
        finally:
            for k in "NOTIFY_SOCKET", "WATCHDOG_USEC": os.environ.pop(k, None)
            b.stop()
            s.close()
    shutil.rmtree(home)


# auth_SUITE: RABBIT-CR-DEMO asks for the password after the client gave a name
def test_login_in_two_steps():
    b = broker("two-steps", "auth_mechanisms.1 = PLAIN\nauth_mechanisms.2 = RABBIT-CR-DEMO\n")
    try:
        demo = b"RABBIT-CR-DEMO"
        def old(second): return Raw(socket.create_connection(("127.0.0.1", b.port)), demo, b"guest", second)
        c = old(b"My password is guest")
        assert c.challenge == b"Please tell me your password", c.challenge
        c.there_and_back(b"x")
        # (a client that does not say that it knows better sees only the end)
        for second, said in (b"My password is wrong", "'guest' - invalid credentials"), (b"guest", "Invalid response 'guest'"):
            try: old(second)
            except EOFError: pass
            else: raise AssertionError("taken: %r" % second)
            until = time.time() + 5
            while said not in logged(b) and time.time() < until: time.sleep(0.1)
            assert said in logged(b), logged(b)
        n = Client(b.port, open=False)
        n.sasl("RABBIT-CR-DEMO", b"guest", b"My password is guest")
        assert n.challenge == b"Please tell me your password", n.challenge
        n.header()
        n.drop()
        try: Client(b.port, open=False).sasl("RABBIT-CR-DEMO", b"guest", b"My password is wrong")
        except Refused as e: assert "1" in str(e), e
        else: raise AssertionError("taken with a wrong password")
        assert ctl(b, "-q", "list_connections", "auth_mechanism", "--no-table-headers").split() == ["RABBIT-CR-DEMO"]
    finally:
        b.stop()


# rabbit_queue_location, member_placement_az
def test_members_in_zones():
    class Zoned(Cluster):
        zones = ["a", "a", "a", "b", "c"]
        def __init__(self, *a, **kw):
            super().__init__(*a, start=False, **kw)
            for n, z in zip(self.nodes, self.zones):
                with open(n.options[-1], "a") as f: f.write("node_tags.availability_zone = %s\n" % z)
            try: self.start()
            except Exception:
                self.stop()
                raise
    with Zoned(5, conf="quorum_queue.member_placement_tag = availability_zone\n") as c:
        first = c.nodes[0]
        ch = first.connect().channel()
        def zones(q):
            rows = json.loads(ctl(first, "quorum_status", q, "--formatter", "json", script="rabbitmq-queues"))
            for r in rows: assert r["AZ"] == Zoned.zones[int(r["Node Name"][7])], r
            return sorted(r["AZ"] for r in rows)
        for i in range(8):
            ch.queue_declare("q%d" % i, durable=True, arguments={"x-queue-type": "quorum"})
            assert zones("q%d" % i) == ["a", "b", "c"], (i, zones("q%d" % i))
        ch.queue_declare("five", durable=True, arguments={"x-queue-type": "quorum", "x-quorum-initial-group-size": 5})
        assert zones("five") == ["a", "a", "a", "b", "c"]
        # a tag that nobody has does nothing
        ctl(first, "set_policy", "none", "^none", '{"member-placement-tag":"rack"}')
        ch.queue_declare("none", durable=True, arguments={"x-queue-type": "quorum"})
        out = json.loads(ctl(first, "quorum_status", "none", "--formatter", "json", script="rabbitmq-queues"))
        assert len(out) == 3, out


def test_startup_delay():
    b = broker("delay", "listeners.startup_delay = 3\n", start=False)
    try:
        began = time.time()
        b.launch(); b.wait()
        assert 2.9 < time.time() - began < 8, time.time() - began
        out = logged(b)
        assert "Delaying startup of client connection listeners by 3 seconds" in out and "Ready to start client connection listeners" in out, out
    finally:
        b.stop()


def test_connections_close_one_by_one():
    with Cluster(2) as c:
        a, d = c.nodes
        all_ = [n.connect() for n in (a, d) for _ in range(3)]
        until = time.time() + 10
        while len(ctl(a, "-q", "list_connections", "name", "--no-table-headers").splitlines()) < 6 and time.time() < until: time.sleep(0.2)
        began = time.time()
        out = ctl(a, "close_all_connections", "--per-connection-delay", "300", "--limit", "5", "enough")
        took = time.time() - began
        assert "Closed 5 connections" in out and 1.4 < took < 6, (took, out)
        left = 0
        for x in all_:
            try:
                x.process_data_events(0.2)
                left += 1
            except ConnectionClosedByBroker as e: assert e.reply_code == 320 and "enough" in e.reply_text, e
        assert left == 1, left


def test_how_long_nodes_may_be_silent():
    def notices(conf):
        with Cluster(3, conf=conf) as c:
            a, b, d = c.nodes
            def up(): return len(json.loads(ctl(a, "cluster_status", "--formatter", "json"))["running_nodes"])
            until = time.time() + 15
            while up() < 3 and time.time() < until: time.sleep(0.2)
            began = time.time()
            d.pause()
            while up() == 3 and time.time() - began < 15: time.sleep(0.1)
            took = time.time() - began
            d.go_on()
            return took
    assert 1 < notices("net_ticktime = 2\n") < 4.5
    assert notices("net_ticktime = 10\n") > 8


def test_small_batches():
    with Cluster(3, conf="quorum_queue.max_append_entries_rpc_batch_size = 2\n") as c:
        a, b, d = c.nodes
        ch = a.connect().channel()
        ch.confirm_delivery()
        ch.queue_declare("q", durable=True, arguments={"x-queue-type": "quorum"})
        d.kill()
        for i in range(500): ch.basic_publish("", "q", b"%d" % i)
        d.launch(); d.wait()
        # the one that was away has all of it, and can do without the other
        until = time.time() + 20
        while time.time() < until:
            rows = json.loads(ctl(a, "quorum_status", "q", "--formatter", "json", script="rabbitmq-queues"))
            if len({r["Last Log Index"] for r in rows}) == 1 and len(rows) == 3: break
            time.sleep(0.2)
        assert len({r["Last Log Index"] for r in rows}) == 1, rows
        other = d.connect().channel()
        assert [int(other.basic_get("q", auto_ack=True)[2]) for _ in range(500)] == list(range(500))


def test_slow_hashes():
    module = "rabbit_password_hashing_pbkdf2_sha256"
    port = free_port()
    with broker("slow-hashes", "password_hashing_module = %s\nmqtt.listeners.tcp.1 = %d\n" % (module, port),
                ["rabbitmq_management", "rabbitmq_mqtt"]) as b:
        salt = bytes(range(16))
        mine = base64.b64encode(salt + hashlib.pbkdf2_hmac("sha256", "pässword".encode(), salt, 600000)).decode()
        assert api(b, "/users/ours", "PUT", {"password_hash": mine, "hashing_algorithm": module, "tags": ""})[0] == 201
        ctl(b, "add_user", "theirs", "secret")
        got = api(b, "/users/theirs")[1]
        assert got["hashing_algorithm"] == module, got
        users = json.loads(ctl(b, "export_definitions", "-"))["users"]
        raw = base64.b64decode([u for u in users if u["name"] == "theirs"][0]["password_hash"])
        assert len(raw) == 48 and raw[16:] == hashlib.pbkdf2_hmac("sha256", b"secret", raw[:16], 600000)
        for u in ("ours", "theirs"): ctl(b, "set_permissions", u, ".*", ".*", ".*")

        def login(user, password):
            try: pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, credentials=pika.PlainCredentials(user, password))).close()
            except AMQPError: return False
            return True
        assert login("ours", "pässword") and login("theirs", "secret")
        assert not login("ours", "password") and not login("theirs", "secret ") and not login("nobody", "x")
        # whoever is there already is served meanwhile, and equal logins wait for one hash
        c = connect(b)
        ch = c.channel()
        ch.queue_declare("q", durable=True)
        done, longest, began = [], 0, time.time()
        ts = [threading.Thread(target=lambda: done.append(login("theirs", "secret"))) for _ in range(20)]
        for t in ts: t.start()
        while any(t.is_alive() for t in ts):
            at = time.time()
            ch.basic_publish("", "q", b"x")
            while ch.basic_get("q", auto_ack=True)[0] is None: pass
            longest = max(longest, time.time() - at)
        took = time.time() - began
        assert done == [True] * 20 and longest < 0.3 and took < 15, (done, longest, took)
        print("   20 logins in %.1f s, others waited %.0f ms at most" % (took, longest * 1000))
        c.close()
        # other protocols and the management interface ask in the same way
        Mqtt(port, "one", user="theirs", password="secret").drop()
        r = urllib.request.Request("http://127.0.0.1:%d/api/whoami" % b.management_port,
                                   headers={"authorization": "Basic " + base64.b64encode(b"theirs:secret").decode()})
        try: urllib.request.urlopen(r).read()
        except urllib.error.HTTPError as e: assert b"Not management user" in e.read()
        ctl(b, "authenticate_user", "theirs", "secret")
        ctl(b, "authenticate_user", "theirs", "wrong", code=65)
        ctl(b, "change_password", "theirs", "other")
        assert login("theirs", "other") and not login("theirs", "secret")
        out = ctl(b, "hash_password", "abc", "--hashing-algorithm", "pbkdf2_sha256", "-q").strip()
        raw = base64.b64decode(out)
        assert raw[16:] == hashlib.pbkdf2_hmac("sha256", b"abc", raw[:16], 600000)
        web = base64.b64decode(api(b, "/auth/hash_password", "POST", {"password": "abc"})[1]["ok"])
        assert web[16:] == hashlib.pbkdf2_hmac("sha256", b"abc", web[:16], 600000)


def test_channel_interceptors():
    name = "rabbit_sharding_interceptor"
    with broker("channel-interceptors", "channel_interceptor.priorities.%s = 7\nchannel_interceptor.priorities.other = 1\n" % name,
                ["rabbitmq_sharding"]) as b:
        assert "modules that are not registered as channel interceptors: [other]. These entries have no effect" in logged(b)
        out = ctl(b, "list_channel_interceptors")
        methods = "basic.consume, basic.get, queue.delete, queue.declare, queue.bind, queue.unbind, queue.purge"
        assert out.splitlines() == ["Listing channel interceptors ...", "name\tapplies_to\tpriority", "\t".join([name, methods, "7"])], out
        assert ctl(b, "list_channel_interceptors", "--formatter", "json", script="rabbitmq-diagnostics").count(name) == 1
        out = ctl(b, "set_channel_interceptor_priorities", name, "3")
        assert out == "Setting channel interceptor priorities to [%s=3] ...\n" % name, out
        assert ctl(b, "list_channel_interceptors", "-q").splitlines()[1].endswith("\t3")
        err = ctl(b, "set_channel_interceptor_priorities", "a", "1", name, "5", code=69)
        assert 'the following are not registered as channel interceptors: [<<"a">>]' in err, err
        assert ctl(b, "list_channel_interceptors", "-q").splitlines()[1].endswith("\t3")
        assert "must be provided as <interceptor> <priority> pairs" in ctl(b, "set_channel_interceptor_priorities", name, code=65)
        assert 'Priority "high" is not a valid integer' in ctl(b, "set_channel_interceptor_priorities", name, "high", code=65)


def term(data):
    """Python's value of Erlang's external term format."""
    assert data[0] == 131
    data = data[1:]
    if data[0] == 80:
        plain = zlib.decompress(data[5:])
        assert len(plain) == int.from_bytes(data[1:5], "big")
        data = plain
    at = 0

    def take(n):
        nonlocal at
        at += n
        return data[at - n:at]

    def num(n): return int.from_bytes(take(n), "big")

    def one():
        k = num(1)
        if k == 97: return num(1)
        if k == 98: return int.from_bytes(take(4), "big", signed=True)
        if k == 110:
            n, sign = num(1), num(1)
            return (-1 if sign else 1) * int.from_bytes(take(n), "little")
        if k == 70: return struct.unpack(">d", take(8))[0]
        if k == 119:
            word = take(num(1)).decode()
            return {"true": True, "false": False, "null": None}.get(word, Atom(word))
        if k == 109: return take(num(4)).decode()
        if k == 106: return []
        if k == 108:
            out = [one() for _ in range(num(4))]
            assert num(1) == 106
            return out
        if k == 116: return {one(): one() for _ in range(num(4))}
        raise AssertionError(k)
    out = one()
    assert at == len(data)
    return out


class Atom(str): pass


def ext(v):
    """The other way, with atoms for the keys on top, as the Erlang tools write it."""
    def one(v, top=False):
        if v is None or isinstance(v, (bool, Atom)):
            w = {None: "null", True: "true", False: "false"}[v] if v is None or isinstance(v, bool) else v
            return b"\x77" + bytes([len(w)]) + w.encode()
        if isinstance(v, float): return b"\x46" + struct.pack(">d", v)
        if isinstance(v, int) and v >= 2 ** 31: return b"\x6e\x08\x00" + v.to_bytes(8, "little")
        if isinstance(v, int): return b"\x62" + v.to_bytes(4, "big", signed=True)
        if isinstance(v, str): return b"\x6d" + len(v.encode()).to_bytes(4, "big") + v.encode()
        if isinstance(v, list): return (b"\x6c" + len(v).to_bytes(4, "big") + b"".join(map(one, v)) if v else b"") + b"\x6a"
        return b"\x74" + len(v).to_bytes(4, "big") + b"".join(one(Atom(k) if top else k) + one(x) for k, x in v.items())
    plain = one(v, True)
    return b"\x83\x50" + len(plain).to_bytes(4, "big") + zlib.compress(plain, 9)


def test_erlang_definitions():
    with broker("erlang-definitions", "") as b:
        c = connect(b)
        ch = c.channel()
        for i in range(200): ch.queue_declare("queue %d" % i, durable=True, arguments={"x-max-length": 70000 + i, "x-expires": 2 ** 31})
        ch.exchange_declare("é", "topic", durable=True)
        ch.queue_bind("queue 1", "é", "a.#", {"x": 1.5, "l": ["a", True, -3]})
        ctl(b, "set_policy", "p", ".*", '{"max-length":5}')
        d = tempfile.mkdtemp(dir=b.home)
        said = ctl(b, "export_definitions", d + "/d.etf", "--format", "erlang")
        assert said == 'Exporting definitions in Erlang term format to a file at "%s/d.etf" ...\n' % d, said
        ctl(b, "export_definitions", d + "/d.json")
        with open(d + "/d.etf", "rb") as f: raw = f.read()
        with open(d + "/d.json") as f: plain = json.load(f)
        assert os.stat(d + "/d.etf").st_mode & 0o777 == 0o600
        got = term(raw)
        assert got == plain and len(raw) < os.path.getsize(d + "/d.json") / 3, len(raw)
        assert all(isinstance(k, Atom) for k in got) and not isinstance(next(iter(got["queues"][0])), Atom)
        assert isinstance(got["users"][0]["hashing_algorithm"], Atom) and isinstance(got["exchanges"][0]["type"], Atom)
        # the same on the way out, and back in from what others wrote
        p = b.raw_tool("export_definitions", "-", "--format", "erlang")
        assert p.returncode == 0 and term(p.stdout) == plain, p
        for i in range(200): ch.queue_delete("queue %d" % i)
        ch.exchange_delete("é")
        with open(d + "/other.etf", "wb") as f: f.write(ext(plain))
        assert "Successfully started definition import" in ctl(b, "import_definitions", d + "/other.etf", "--format", "erlang")
        until = time.time() + 10
        while len(ctl(b, "list_queues", "name", "-q").splitlines()) != 201 and time.time() < until: time.sleep(0.2)
        ctl(b, "export_definitions", d + "/again.json")
        with open(d + "/again.json") as f: again = json.load(f)
        key = lambda x: json.dumps(x, sort_keys=True)
        for k in plain:
            if isinstance(plain[k], list): assert sorted(again[k], key=key) == sorted(plain[k], key=key), k
        ch.queue_delete("queue 7")
        p = b.raw_tool("import_definitions", "--format", "erlang", input=raw)
        assert p.returncode == 0, p
        ch.queue_declare("queue 7", passive=True)
        for bad in (b"{}", raw[:-20], raw + b"x", b"\x83\x6a"):
            with open(d + "/bad", "wb") as f: f.write(bad)
            err = ctl(b, "import_definitions", d + "/bad", "--format", "erlang", code=65)
            assert "Failed to deserialise input (format: Erlang term format) (error: " in err, err
        assert "Format should be either json or erlang" in ctl(b, "export_definitions", "-", "--format", "xml", code=65)
        c.close()


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("TMPDIR", "/tmp")
    bad = 0
    tests = [(n, f) for n, f in list(globals().items()) if n.startswith("test_") and (only == "all" or n[5:] in only.split(","))]
    for n, f in tests:
        try:
            f()
            print("ok", n[5:], flush=True)
        except BaseException:
            bad += 1
            print("FAILED", n[5:] + "\n" + traceback.format_exc(), flush=True)
    print(len(tests), "tests,", bad, "failed")
    sys.exit(1 if bad or not tests else 0)
