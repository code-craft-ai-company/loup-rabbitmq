#!/usr/bin/env python3
"""The firehose in every protocol, `rabbitmqctl trace_on`, the `tracing` flag of virtual hosts, the plugins rabbitmq_tracing and
rabbitmq_top. After upstream's amqp_client_SUITE (trace), direct_reply_to_amqpl_SUITE (trace), rabbit_mgmt_http_SUITE
(vhosts_trace_test), rabbit_tracing_SUITE and rabbit_tracing_path_traversal_SUITE. Needs `pip install pika`; run tools/build.sh first.
Usage: tracing.py all|<test>… LOGDIR"""
import base64, glob, json, os, shutil, socket, sys, tempfile, time, traceback, urllib.error, urllib.request
import pika
import amqp10_client as A, mqtt_client as M, stomp_client as ST
from broker import Broker
from ports import free_port

TESTS = []


def test(f):
    TESTS.append((f.__name__, f))
    return f


class Node(Broker):
    def __init__(self, plugins=("rabbitmq_management",), config=""):
        self.mqtt, self.stomp = free_port(), free_port()
        self.traces = tempfile.mkdtemp(prefix="loup-rabbitmq-traces-")
        os.rmdir(self.traces)
        config += "log.console.level = debug\n"
        if "rabbitmq_tracing" in plugins: config += "tracing.dir = %s\n" % self.traces
        if "rabbitmq_mqtt" in plugins: config += "mqtt.listeners.tcp.1 = 127.0.0.1:%d\n" % self.mqtt
        if "rabbitmq_stomp" in plugins: config += "stomp.listeners.tcp.1 = 127.0.0.1:%d\n" % self.stomp
        super().__init__(tempfile.mktemp(dir=LOGS), plugins=list(plugins), config=config)
        self.api = "http://127.0.0.1:%d/api" % self.management_port

    def stop(self):
        super().stop()
        shutil.rmtree(self.traces, ignore_errors=True)

    def amqp(self): return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", self.port))

    def http(self, method, path, body=None, code=200, user="guest", raw=False):
        r = urllib.request.Request(self.api + path, method=method, data=None if body is None else json.dumps(body).encode(),
            headers={"authorization": "Basic " + base64.b64encode(("%s:%s" % (user, user)).encode()).decode()})
        try:
            with urllib.request.urlopen(r, timeout=20) as a: status, text, fields = a.status, a.read(), a.headers
        except urllib.error.HTTPError as e: status, text, fields = e.code, e.read(), e.headers
        codes = (200, 201, 204) if code == 2 else (code,)
        assert status in codes, (method, path, status, text)
        if raw: return text.decode(), fields
        return json.loads(text) if text else None

    def ctl(self, *args, code=0):
        c, out, err = self.tool(*args)
        assert c == code, (args, c, out, err)
        return out

    def said(self):
        self.log.flush()
        return open(self.log.name).read()


def until(f, seconds=10):
    end = time.time() + seconds
    while True:
        x = f()
        if x: return x
        assert time.time() < end, "it does not come"
        time.sleep(0.05)


def got(ch, queue, seconds=5):
    def one():
        m, p, body = ch.basic_get(queue, auto_ack=True)
        return (m.routing_key, p.headers, body, p) if m else None
    return until(one, seconds)


def has(headers, **what):
    for k, v in what.items(): assert headers.get(k) == v, (k, v, headers)


def trace_queue(ch, key="#", name="traces"):
    ch.queue_declare(name, durable=True)
    ch.queue_bind(name, "amq.rabbitmq.trace", key)
    return name


@test
def firehose():
    """AMQP 0-9-1: what is published, delivered, got, and got again."""
    with Node() as b, b.amqp() as c:
        ch = c.channel()
        t = trace_queue(ch)
        ch.queue_declare("a", durable=True)
        ch.queue_declare("b", durable=True, arguments={"x-queue-type": "quorum"})
        for q in "ab": ch.queue_bind(q, "amq.direct", "k")
        ch.basic_publish("amq.direct", "k", b"before")
        time.sleep(0.2)
        assert ch.basic_get(t)[0] is None
        for q in "ab": ch.queue_purge(q)
        assert b.ctl("trace_on") == 'Starting tracing for vhost "/" ...\nTrace enabled for vhost /\n', b.ctl("trace_on")
        ch.basic_publish("amq.direct", "k", b"hello", pika.BasicProperties(content_type="text/plain", priority=3, delivery_mode=2,
            headers={"x": 1, "CC": ["other"]}))
        key, h, body, p = got(ch, t)
        assert key == "publish.amq.direct" and body == b"hello", (key, body)
        port = c._impl._transport._sock.getsockname()[1]
        node = b.http("GET", "/overview")["node"]
        has(h, exchange_name="amq.direct", routing_keys=["k", "other"], node=node, vhost="/", channel=1, user="guest")
        assert sorted(h["routed_queues"]) == ["a", "b"], h
        assert h["connection"] == "127.0.0.1:%d -> 127.0.0.1:%d" % (port, b.port), h
        assert h["properties"] == {"content_type": "text/plain", "priority": 3, "delivery_mode": 2,
            "headers": {"x": 1, "CC": ["other"]}}, h
        for q in "ab":
            m, _, _ = until(lambda: (lambda x: x if x[0] else None)(ch.basic_get(q)))
            key, h, body, _ = got(ch, t)
            assert key == "deliver." + q and body == b"hello", key
            has(h, redelivered=0, routing_keys=["k", "other"], user="guest", channel=1)
            assert "routed_queues" not in h
            ch.basic_nack(m.delivery_tag, requeue=True)
            for m, _, _ in ch.consume(q, auto_ack=True, inactivity_timeout=5): break
            ch.cancel()
            key, h, body, _ = got(ch, t)
            assert key == "deliver." + q
            has(h, redelivered=1)
        # nobody gets it
        ch.basic_publish("amq.fanout", "", b"lost")
        key, h, body, _ = got(ch, t)
        assert (key, h["routed_queues"], h["routing_keys"]) == ("publish.amq.fanout", [], [""]), h
        # traces are not traced
        assert ch.basic_get(t)[0] is None
        assert b.ctl("trace_off") == 'Stopping tracing for vhost "/" ...\nTrace disabled for vhost /\n'
        ch.basic_publish("amq.direct", "k", b"after")
        time.sleep(0.2)
        assert ch.basic_get(t)[0] is None
        log = b.said()
        assert "Enabling tracing for vhost '/'" in log and "Disabling tracing for vhost '/'" in log
        assert "already" in b.ctl("trace_off") or "Tracing is already disabled for vhost '/'" in b.said()


@test
def direct_reply():
    with Node() as b, b.amqp() as c, b.amqp() as d:
        ch, other = c.channel(), d.channel()
        t = trace_queue(ch, "publish.#")
        b.ctl("trace_on")
        ch.queue_declare("requests", durable=True)
        answers = []
        ch.basic_consume("amq.rabbitmq.reply-to", lambda _c, m, p, body: answers.append(body), auto_ack=True)
        ch.basic_publish("", "requests", b"my-request", pika.BasicProperties(reply_to="amq.rabbitmq.reply-to", correlation_id="i"))
        c.process_data_events()
        m, p, _ = until(lambda: (lambda x: x if x[0] else None)(other.basic_get("requests", auto_ack=True)))
        other.basic_publish("", p.reply_to, b"my-reply", pika.BasicProperties(correlation_id="i"))
        until(lambda: (c.process_data_events(0.05), answers)[1])
        key, h, body, _ = got(ch, t)
        assert (key, body) == ("publish.", b"my-request")
        has(h, exchange_name="", routing_keys=["requests"], routed_queues=["requests"], user="guest")
        key, h, body, _ = got(ch, t)
        assert (key, body) == ("publish.", b"my-reply")
        assert h["routing_keys"][0].startswith("amq.rabbitmq.reply-to.") and h["routed_queues"][0].startswith("amq.rabbitmq.reply-to.")
        assert h["properties"] == {"correlation_id": "i"}, h


@test
def amqp10():
    """Sessions from before and after it was turned on; classic, quorum queues and streams."""
    with Node() as b, b.amqp() as c:
        ch = c.channel()
        t = trace_queue(ch)
        for kind in "classic", "quorum", "stream":
            ch.queue_declare(kind, durable=True, arguments={"x-queue-type": kind})
            ch.queue_bind(kind, "amq.direct", "my routing key " + kind)
        n = A.Client(b.port)
        sends = n.session(0)
        b.ctl("trace_on")
        gets = n.session(1)
        for kind in "classic", "quorum", "stream":
            r = gets.receiver("/queues/" + kind, credit=10, settled=kind == "stream")
            s = sends.sender("/exchanges/amq.direct/my%20routing%20key%20" + kind)
            s.go(None, message=A.message(b"my payload", annotations={A.Sym("x-cc"): ["my CC key"]},
                properties=[None, None, None, None, None, "my correlation \U0001f440"]))
            r.get()
            key, h, body, _ = got(ch, t)
            assert (key, body) == ("publish.amq.direct", b"my payload"), (key, body)
            has(h, exchange_name="amq.direct", routing_keys=["my routing key " + kind, "my CC key"], vhost="/", channel=0, user="guest",
                routed_queues=[kind])
            assert h["connection"].startswith("127.0.0.1:"), h
            assert h["properties"]["correlation_id"] == "my correlation \U0001f440", h
            key, h, body, _ = got(ch, t)
            assert (key, body) == ("deliver." + kind, b"my payload"), (key, body)
            has(h, routing_keys=["my routing key " + kind, "my CC key"], channel=1, redelivered=0, user="guest")
            assert h["properties"]["correlation_id"] == "my correlation \U0001f440", h
        b.ctl("trace_off")
        s.go(b"more")
        r.get()
        assert ch.basic_get(t)[0] is None


@test
def mqtt_and_stomp():
    with Node(["rabbitmq_management", "rabbitmq_mqtt", "rabbitmq_stomp"]) as b, b.amqp() as c:
        ch = c.channel()
        t = trace_queue(ch)
        b.ctl("trace_on")
        for version in 4, 5:
            m = M.Mqtt(b.mqtt, "me%d" % version, version=version)
            m.subscribe(("a/b", 1))
            m.publish("a/b", b"hi", qos=1)
            m.expect("a/b", b"hi")
            keys = []
            for _ in range(2):
                key, h, body, _ = got(ch, t)
                assert body == b"hi", body
                has(h, exchange_name="amq.topic", routing_keys=["a.b"], user="guest", vhost="/", channel=0)
                keys.append(key.split(":")[0])
            assert keys == ["publish.amq.topic", "deliver.mqtt-subscription-me%dqos1" % version], keys
            m.disconnect()
        s = ST.Stomp(b.stomp)
        s.send("SUBSCRIBE", {"id": "0", "destination": "/queue/q", "ack": "auto"})
        s.send("SEND", {"destination": "/queue/q", "content-type": "text/x"}, b"yo")
        s.expect("MESSAGE")
        key, h, body, _ = got(ch, t)
        assert (key, body) == ("publish.", b"yo"), (key, body)
        has(h, routing_keys=["q"], routed_queues=["q"], user="guest", channel=0)
        assert h["properties"]["content_type"] == "text/x", h
        key, h, body, _ = got(ch, t)
        assert key == "deliver.q", key
        s.close()


@test
def vhost_flag():
    with Node() as b:
        def flag(name): return b.http("GET", "/vhosts/" + name)["tracing"]
        for on in False, True, True, False:
            b.http("PUT", "/vhosts/myvhost", {"tracing": on}, code=2)
            assert flag("myvhost") is on
        b.http("PUT", "/vhosts/myvhost", {"tracing": True}, code=2)
        assert ["myvhost", "true"] in [l.split("\t") for l in b.ctl("list_vhosts", "name", "tracing", "-q").splitlines()]
        b.ctl("trace_off", "--vhost", "myvhost")
        assert flag("myvhost") is False and flag("%2F") is False
        b.http("DELETE", "/vhosts/myvhost", code=204)


ARGS = {"format": "json", "pattern": "#"}


def tracing(**more): return Node(["rabbitmq_management", "rabbitmq_tracing"], **more)


@test
def plugin():
    with tracing() as b, b.amqp() as c:
        ch = c.channel()
        assert b.http("GET", "/traces/%2f/") == [] and b.http("GET", "/trace-files/") == []
        b.http("PUT", "/traces/%2f/test", ARGS, code=201)
        assert b.http("GET", "/vhosts/%2F")["tracing"] is True
        t, = b.http("GET", "/traces/%2f/")
        assert (t["name"], t["vhost"], t["format"], t["pattern"]) == ("test", "/", "json", "#"), t
        assert t["queue"]["name"].startswith("amq.gen-") and t["queue"]["exclusive"] is True, t
        node = b.http("GET", "/overview")["node"]
        for path in "/traces/%2f/test", "/traces/node/%s/%%2f/test" % node:
            t = b.http("GET", path)
            assert (t["name"], t["format"], t["pattern"], "queue" in t) == ("test", "json", "#", True), t
        assert len(b.http("GET", "/traces/node/" + node)) == len(b.http("GET", "/traces")) == 1
        ch.basic_publish("amq.topic", "key", b"Hello world", pika.BasicProperties(headers={"n": 1.5}, priority=2))
        until(lambda: os.path.getsize(b.traces + "/test.log") > 0)
        b.http("DELETE", "/traces/%2f/test", code=204)
        assert b.http("GET", "/vhosts/%2F")["tracing"] is False
        assert b.http("GET", "/traces/%2f/") == []
        b.http("GET", "/traces/%2f/test", code=404)
        b.http("GET", "/traces/nowhere/test", code=404)
        f, = b.http("GET", "/trace-files/")
        text, _ = b.http("GET", "/trace-files/test.log", raw=True)
        assert f == {"name": "test.log", "size": len(text)}, f
        one, = [json.loads(l) for l in text.splitlines()]
        assert one["type"] == "published" and one["exchange"] == "amq.topic" and one["routing_keys"] == ["key"], one
        assert base64.b64decode(one["payload"]) == b"Hello world", one
        assert (one["queue"], one["routed_queues"], one["user"], one["node"]) == ("none", [], "guest", node), one
        assert one["properties"] == {"headers": {"n": 1.5}, "priority": 2}, one
        assert len(b.http("GET", "/trace-files/node/" + node)) == 1
        b.http("DELETE", "/trace-files/test.log", code=204)
        b.http("DELETE", "/trace-files/test.log", code=404)
        b.http("GET", "/trace-files/test.log", code=404)
        log = b.said()
        assert 'Tracer opened log file "%s/test.log" with format json' % b.traces in log and "Tracer closed log file" in log
        # only the tracer's connection is gone, and nothing is left of its queue
        until(lambda: len(b.http("GET", "/queues")) == 0)


@test
def validation():
    with tracing() as b:
        def bad(args, why, path="/traces/%2f/test"):
            said = b.http("PUT", path, args, code=400)
            assert said == {"error": "bad_request", "reason": why}, said
        b.http("PUT", "/traces/%2f/test", {"pattern": "#"}, code=400)
        b.http("PUT", "/traces/%2f/test", {"format": "json"}, code=400)
        bad({"format": "ebcdic", "pattern": "#"}, "format not json or text")
        bad({"format": "text", "pattern": "#", "max_payload_bytes": "abc"}, "max_payload_bytes not integer")
        for name in "..%2f..%2fetc%2fcron.d%2fpwned", "..%2f..%2ftmp%2fevil", "foo%2f..%2f..%2fbar":
            bad(ARGS, "invalid trace name", "/traces/%2f/" + name)
        assert b.http("GET", "/traces/%2f/") == []
        b.http("PUT", "/traces/nowhere/test", ARGS, code=404)
        b.http("GET", "/traces/node/other@nowhere", code=400)
        b.http("GET", "/trace-files/..%2f..%2fetc%2fpasswd", code=404)
        b.http("PUT", "/traces/%2f/safe-trace", ARGS, code=201)
        assert b.http("GET", "/traces/%2f/safe-trace")["name"] == "safe-trace"
        # the same again changes nothing
        b.http("PUT", "/traces/%2f/safe-trace", ARGS, code=400)
        b.http("DELETE", "/traces/%2f/safe-trace", code=204)
        b.ctl("add_user", "boss", "boss")
        b.ctl("set_user_tags", "boss", "monitoring")
        b.http("GET", "/traces", code=401, user="boss")
        # someone who may not log in
        said = b.http("PUT", "/traces/%2f/no", dict(ARGS, tracer_connection_username="nobody", tracer_connection_password="x"), code=400)
        assert said["reason"].startswith("Something went wrong trying to start the trace"), said
        t = b.http("GET", "/traces/%2f/no")
        assert "queue" not in t and "tracer_connection_password" not in t and t["tracer_connection_username"] == "nobody", t
        b.http("DELETE", "/traces/%2f/no", code=204)


@test
def text_format():
    with tracing() as b, b.amqp() as c:
        ch = c.channel()
        b.http("PUT", "/traces/%2f/cut", dict(ARGS, format="text", max_payload_bytes=4, pattern="publish.#"), code=201)
        b.http("PUT", "/traces/%2f/all", dict(ARGS, format="text"), code=201)
        ch.queue_declare("q", durable=True)
        ch.basic_publish("", "q", "Grüße".encode())
        until(lambda: (lambda x: x if x[0] else None)(ch.basic_get("q", auto_ack=True)))
        until(lambda: "Message received" in open(b.traces + "/all.log").read())
        b.http("DELETE", "/traces/%2f/cut", code=204)
        assert b.http("GET", "/vhosts/%2F")["tracing"] is True
        b.http("DELETE", "/traces/%2f/all", code=204)
        text, fields = b.http("GET", "/trace-files/all.log", raw=True)
        assert fields["content-type"].startswith("text/plain") and "charset=utf-8" in fields["content-type"], fields
        assert text.count("=" * 80) == 2 and "\nQueue:        q\n" in text and "\nRouted queues: [<<\"q\">>]\n" in text, text
        assert text.endswith("\nPayload: \nGrüße\n"), text
        text, _ = b.http("GET", "/trace-files/cut.log", raw=True)
        assert text.count("=" * 80) == 1 and text.endswith("\nPayload: \nGrü\n"), text


@test
def many_messages():
    """Nothing is lost, and memory does not grow."""
    with tracing() as b, b.amqp() as c:
        ch = c.channel()
        ch.queue_declare("q", durable=True)
        b.http("PUT", "/traces/%2f/t", ARGS, code=201)
        def some(n):
            for i in range(n): ch.basic_publish("", "q", b"x" * 100)
            left = n
            for m in ch.consume("q", auto_ack=True, inactivity_timeout=5):
                left -= 1
                if not left: break
            ch.cancel()
        def lines(n): until(lambda: sum(1 for _ in open(b.traces + "/t.log")) >= n, 60)
        # (always as many at a time, so that they need as much)
        def rounds(first, last):
            for i in range(first, last):
                some(1000)
                lines(2000 * (i + 1))
        rounds(0, 8)
        time.sleep(6)
        before = b.rss_kb()
        rounds(8, 20)
        grown = b.rss_kb() - before
        print("     %d KB more after 24000 traces" % grown)
        assert sum(1 for _ in open(b.traces + "/t.log")) == 40000
        assert grown < 6000, grown
        before = b.rss_kb()
        for i in range(40):
            b.http("PUT", "/traces/%2f/u", ARGS, code=201)
            b.http("GET", "/traces")
            b.http("DELETE", "/traces/%2f/u", code=204)
        grown = b.rss_kb() - before
        print("     %d KB more after 40 traces were made" % grown)
        assert grown < 3000, grown


@test
def top():
    with Node(["rabbitmq_management", "rabbitmq_top"]) as b, b.amqp() as c:
        ch = c.channel()
        ch.queue_declare("q", durable=True)
        for _ in range(50): ch.basic_publish("", "q", b"x" * 1000)
        node = b.http("GET", "/overview")["node"]
        t = b.http("GET", "/top/%s?sort=memory&row_count=50" % node)
        assert t["node"] == node and t["row_count"] == 50, t
        sizes = [p["memory"] for p in t["processes"]]
        assert sizes == sorted(sizes, reverse=True) and sizes[0] > 1000000, sizes
        kinds = {p["name"].get("supertype", p["name"].get("name")): p for p in t["processes"]}
        assert set(kinds) == {"rabbit", "connection", "channel", "queue"}, kinds
        assert kinds["queue"]["name"] == {"supertype": "queue", "type": "rabbit_amqqueue_process", "queue_name": "q", "vhost": "/"}
        assert kinds["queue"]["memory"] > 50000 and kinds["connection"]["reductions"] > 0, kinds
        p = b.http("GET", "/process/" + urllib.request.quote(kinds["channel"]["pid"], safe=""))
        assert p["name"] == kinds["channel"]["name"] and p["links"] == [kinds["connection"]["pid"]], p
        assert len(b.http("GET", "/top/%s?row_count=2" % node)["processes"]) == 2
        assert b.http("GET", "/top/ets/" + node) == {"node": node, "row_count": 20, "ets_tables": []}
        b.http("GET", "/top/other@nowhere", code=404)
        b.http("GET", "/process/%3C0.1.0%3E", code=404)
        for name in "top.js", "top-ejs.js":
            with urllib.request.urlopen("http://127.0.0.1:%d/js/%s" % (b.management_port, name)) as r: assert r.status == 200


def main():
    global LOGS
    *wanted, LOGS = sys.argv[1:]
    LOGS = os.path.abspath(LOGS)
    os.makedirs(LOGS, exist_ok=True)
    failed = 0
    chosen = [t for t in TESTS if wanted in ([], ["all"]) or t[0] in wanted]
    for name, f in chosen:
        start = time.time()
        try:
            f()
            print("ok   %s (%.1f s)" % (name, time.time() - start), flush=True)
        except Exception:
            failed += 1
            print("FAIL %s\n%s" % (name, traceback.format_exc()), flush=True)
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


if __name__ == "__main__": main()
