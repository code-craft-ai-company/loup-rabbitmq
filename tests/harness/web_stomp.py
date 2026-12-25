#!/usr/bin/env python3
"""STOMP over WebSockets, after upstream's suites of rabbitmq_web_stomp and what Cowboy does with WebSockets. Needs `pip
install pika`; run tools/build.sh first. (`stomp_suite.py all LOGDIR web` has all of STOMP go by them.)

    web_stomp.py all|<test> LOGDIR"""
import base64, http.client, json, os, socket, struct, sys, time, traceback, urllib.request
from broker import Broker
from stomp_client import Stomp, WebStomp, encoded
from stomp_suite import StompBroker, eventually, free_port
from web_socket import BINARY, CLOSE, PING, PONG, TEXT, Refused, WebSocket

TESTS = []


def test(config="", plugins=(), stomp=True):
    def add(f):
        TESTS.append((f.__name__, f, config, plugins))
        return f
    return add


class WebBroker(StompBroker):
    def __init__(self, log, config="", plugins=()):
        self.web_port = free_port()
        port = self.web_port
        super().__init__(log, "web_stomp.tcp.listener = 127.0.0.1:%d\n%s" % (port, config), ["rabbitmq_web_stomp"] + list(plugins))
        self.web_port = port

    def socket(self, **more):
        return WebSocket(self.web_port, **more)

    def web(self, version="1.2", kind=TEXT, web=None, **more):
        class Client(WebStomp):
            pass
        Client.web, Client.kind = web or {}, kind
        return Client(self.web_port, version, **more)

    def refusal(self, **more):
        try:
            self.socket(**more)
        except Refused as e:
            return e.status, e.headers
        raise AssertionError("was let in")

    def logged(self):
        with open(self.log_path) as f:
            return f.read()


# ---- the handshake

@test()
def connection(b):
    assert b.socket().close() == (1000, "")
    assert b.socket(path="/ws/").close() == (1000, "")
    ws = b.socket()
    assert "sec-websocket-protocol" not in ws.headers and "sec-websocket-extensions" not in ws.headers, ws.headers
    # (its own code comes back, and none if it had none)
    assert ws.close(0) == (None, "")
    assert b.socket().close(4711, "enough") == (4711, "")


@test()
def sub_protocols(b):
    ws = b.socket(protocols=["v11.stomp", "v10.stomp", "v12.stomp"])
    assert ws.headers["sec-websocket-protocol"] == "v12.stomp", ws.headers
    ws = b.socket(protocols=["v11.stomp", "v10.stomp"])
    assert ws.headers["sec-websocket-protocol"] == "v11.stomp", ws.headers
    ws = b.socket(protocols=["mqtt"])
    assert "sec-websocket-protocol" not in ws.headers, ws.headers


@test()
def not_a_web_socket(b):
    assert b.refusal(path="/")[0] == 404
    status, headers = b.refusal(Upgrade=None, Connection=None)
    assert status == 426 and headers["upgrade"] == "websocket" and headers["connection"] == "upgrade", headers
    assert b.refusal(version="1.0")[0] == 501
    assert b.refusal(method="POST")[0] == 426
    assert b.refusal(Sec_WebSocket_Version="12")[0] == 400
    assert b.refusal(Sec_WebSocket_Version=None)[0] == 400
    assert b.refusal(Sec_WebSocket_Key=None)[0] == 400
    # the connection goes on after what is refused
    c = http.client.HTTPConnection("127.0.0.1", b.web_port, timeout=5)
    for i in range(3):
        c.request("GET", "/nowhere")
        r = c.getresponse()
        assert r.status == 404 and r.read() == b"", r.status
    b.socket(Sec_WebSocket_Version="8").close()


@test("web_stomp.ws_path = /stomp/here\nweb_stomp.hsts.policy = max-age=31536000")
def path_and_hsts(b):
    assert b.refusal()[0] == 404
    ws = b.socket(path="/stomp/here?x=y")
    assert ws.headers["strict-transport-security"] == "max-age=31536000", ws.headers
    assert b.refusal(path="/stomp/here", Upgrade=None)[1]["strict-transport-security"] == "max-age=31536000"


@test("web_stomp.allow_origins.1 = https://good.example.com\nweb_stomp.allow_origins.2 = https://fine.example.com")
def origins(b):
    status, headers = b.refusal(Origin="https://evil.example.com")
    assert status == 403 and headers["connection"] == "close", headers
    assert b.socket(Origin="https://good.example.com").close()[0] == 1000
    assert b.socket(Origin="https://fine.example.com").close()[0] == 1000
    assert b.socket().close()[0] == 1000
    eventually(lambda: "Web STOMP: WebSocket connection rejected, origin not in allow_origins: https://evil.example.com" in b.logged(), True)


@test()
def any_origin(b):
    c = b.web(web={"Origin": "https://evil.example.com"})
    c.send("DISCONNECT")
    assert c.closing()[0] == 1000


# ---- STOMP

def headers_of(b, kind):
    c = b.web(kind=kind)
    c.send("SUBSCRIBE", {"destination": "/topic/t", "id": "s0", "durable": "true"})
    custom = {"x-custom-hdr-1": "value1", "x-custom-hdr-2": "value2", "custom-hdr-3": "value3"}
    c.send("SEND", dict(custom, destination="/topic/t"), b"a\0a")
    m = c.expect("MESSAGE")
    assert m.body == b"a\0a" and m.headers["destination"] == "/topic/t", m
    assert {k: m.headers[k] for k in custom} == custom, m
    c.over.send(struct.pack("!H", 1000), op=CLOSE)
    assert c.closing() == (1000, "")
    return c.over.kind


@test()
def pubsub_text(b):
    assert headers_of(b, TEXT) == TEXT
    assert headers_of(b, BINARY) == TEXT


@test("web_stomp.ws_frame = binary")
def pubsub_binary(b):
    assert headers_of(b, BINARY) == BINARY
    assert headers_of(b, TEXT) == BINARY


@test()
def bad_credentials(b):
    c = b.web(connect=False)
    c.send("CONNECT", {"login": "foo", "passcode": "bar", "accept-version": "1.0,1.1,1.2"})
    f = c.expect("ERROR", "Bad CONNECT")
    assert f.body == b"Access refused for user 'foo'", f


@test("stomp.default_user = guest\nstomp.default_pass = guest")
def default_user(b):
    c = b.web(connect=False)
    c.send("CONNECT", {})
    c.expect("CONNECTED")


@test()
def disconnect(b):
    c = b.web()
    c.send("DISCONNECT")
    assert c.closing() == (1000, "STOMP died")
    c = b.web()
    c.send("DISCONNECT", receipt="bye")
    c.receipt("bye")
    assert c.closing() == (1000, "STOMP died")


@test()
def error_and_counters(b):
    def counters():
        return b.counter("publishers", "1.2"), b.counter("consumers", "1.2")
    before = counters()
    for command, destination in [("DISCONNECT", None), ("SUBSCRIBE", "/exchange/doesnotexist")]:
        c = b.web()
        c.send("SUBSCRIBE", destination="/topic/t", id="s0")
        c.send("SEND", {"destination": "/topic/t"}, "a")
        assert c.expect("MESSAGE").body == b"a"
        assert counters() != before
        if destination:
            c.refused("not_found", command, destination=destination, id="s1")
        else:
            c.send(command)
        assert c.closing()[0] == 1000
        eventually(counters, before)


@test()
def transaction_body_limit(b):
    c = b.web()
    c.send("BEGIN", transaction="tx")
    body = b"x" * (2 * 1024 * 1024)
    for i in range(64):
        c.send("SEND", {"destination": "/topic/t", "transaction": "tx"}, body)
    c.refused("Transaction too large", "SEND", {"destination": "/topic/t", "transaction": "tx"}, "x")
    assert c.closing()[0] == 1000


@test("web_stomp.use_http_auth = true\nstomp.default_user = guest\nstomp.default_pass = guest")
def http_auth(b):
    def said(who):
        return {"Authorization": "Basic " + base64.b64encode(who.encode()).decode()}
    b.ctl("add_user", "ann", "secret")
    b.ctl("set_permissions", "ann", ".*", ".*", ".*")
    c = b.web(web=said("ann:secret"), user="bad", password="bad")
    eventually(lambda: "ann" in b.ctl("list_stomp_connections", "user") or [x["user"] for x in b.api("connections")] == ["ann"], True)
    c.over.close()
    c = b.web(web=said("ann:wrong"), connect=False)
    c.send("CONNECT", {"login": "guest", "passcode": "guest"})
    c.expect("ERROR", "Bad CONNECT")
    # without it, whoever the settings say
    b.web(user="bad", password="bad").over.close()
    assert b.socket(Authorization="Basic !!").closing()[0] == 1011


@test("web_stomp.use_http_auth = true\nstomp.default_user = bad-default\nstomp.default_pass = bad-default")
def http_auth_default(b):
    c = b.web(connect=False)
    c.send("CONNECT", {"login": "guest", "passcode": "guest"})
    c.expect("ERROR", "Bad CONNECT")


@test("stomp.login_timeout = 1000")
def login_timeout(b):
    begun = time.time()
    assert b.socket().closing() == (1000, "STOMP died")
    assert 0.8 < time.time() - begun < 4, time.time() - begun
    eventually(lambda: "Web STOMP: closing connection (login timeout)" in b.logged(), True)


@test()
def heartbeats(b):
    c = b.web(heart_beat="1000,1000")
    assert c.connected.headers["heart-beat"] == "1000,1000", c.connected
    for i in range(2):
        assert c.over.read(4) == b"\n"
        c.raw(b"\n")
    code, reason = c.over.closing()
    assert code == 1000, (code, reason)


@test()
def alarms(b):
    d = b.web()
    d.ask("SUBSCRIBE", destination="/topic/alarm", id="s")
    c = b.web()
    b.ctl("set_vm_memory_high_watermark", "0.000001")
    time.sleep(1)
    # (the first is read, and then it is known that this one publishes)
    c.send("SEND", {"destination": "/topic/alarm"}, "one")
    assert d.expect("MESSAGE").body == b"one"
    c.send("SEND", {"destination": "/topic/alarm"}, "two")
    c.raw(encoded("SEND", {"destination": "/topic/alarm"}, "three") + encoded("SEND", {"destination": "/topic/alarm"}, "four"))
    c.send("DISCONNECT", receipt="r")
    assert d.is_quiet(1)
    b.ctl("set_vm_memory_high_watermark", "0.6")
    assert [d.expect("MESSAGE").body for i in range(3)] == [b"two", b"three", b"four"]
    c.receipt("r")
    assert c.closing()[0] == 1000


# ---- how long

@test("stomp.max_frame_size_unauthenticated = 4096\nstomp.max_frame_size = 8192")
def frame_sizes(b):
    # in small messages, before CONNECT
    ws = b.socket()
    for i in range(6):
        ws.send(b"SEND\nx:" + b"A" * 1500 if i == 0 else b"A" * 1500)
    code, reason = ws.closing()
    assert code == 1007 and "frame_too_big" in reason, (code, reason)
    # one message that is too long: it is not even read
    ws = b.socket()
    ws.send(b"x" * 9000)
    assert ws.closing()[0] == 1009
    b.web().over.close()
    # a client that is in may send more
    c = b.web()
    c.send("SUBSCRIBE", destination="/topic/t", id="s")
    c.send("SEND", {"destination": "/topic/t"}, "A" * 7000)
    assert len(c.expect("MESSAGE").body) == 7000
    c.raw(b"SEND\ndestination:/topic/t\n\n")
    for i in range(4):
        c.raw(b"A" * 4096)
    code, reason = c.closing()
    assert code == 1007 and "frame_too_big" in reason, (code, reason)
    eventually(lambda: "STOMP detected framing error '" in b.logged(), True)


@test("web_stomp.ws_opts.max_frame_size = 500")
def message_size_before_login(b):
    ws = b.socket()
    ws.send(b"x" * 501)
    assert ws.closing() == (1009, "")
    c = b.web()
    c.send("SUBSCRIBE", destination="/topic/t", id="s")
    c.send("SEND", {"destination": "/topic/t"}, "A" * 100000)
    assert len(c.expect("MESSAGE").body) == 100000


@test()
def long_framing_error(b):
    ws = b.socket()
    ws.send(b"SEND\n" + b"\x01" * 4000 + b"\n\n")
    code, reason = ws.closing()
    assert code == 1007 and 0 < len(reason) <= 123, (code, reason)


@test("max_message_size = 1024")
def max_message_size(b):
    d = b.web()
    d.send("SUBSCRIBE", destination="/topic/t", id="s")
    c = b.web()
    c.send("SEND", {"destination": "/topic/t"}, "A" * 2000)
    assert c.closing() == (1007, "{max_body_length,2000}")
    d.send("SEND", {"destination": "/topic/t"}, "A" * 100)
    assert d.expect("MESSAGE").body == b"A" * 100


# ---- the frames of WebSockets

@test()
def broken_rules(b):
    frame = WebSocket.frame
    for what, code, data in [
            ("a reserved bit", 1002, frame(TEXT, b"x", rsv=1)),
            ("compression that was not agreed on", 1002, frame(TEXT, b"x", rsv=4)),
            ("reserved kinds", 1002, frame(3, b"x")),
            ("reserved kinds", 1002, frame(11, b"x")),
            ("a ping in pieces", 1002, frame(PING, b"x", fin=False)),
            ("a long ping", 1002, frame(PING, b"x" * 126)),
            ("no mask", 1002, frame(TEXT, b"x", masked=False)),
            ("nothing to go on with", 1002, frame(0, b"x")),
            ("a message in another", 1002, frame(TEXT, b"x", fin=False) + frame(TEXT, b"y")),
            ("more bytes for the length than needed", 1002, frame(TEXT, b"x", length=2)),
            ("more bytes for the length than needed", 1002, frame(TEXT, b"x" * 200, length=8)),
            ("half a code", 1002, frame(CLOSE, b"x")),
            ("a code that is not to be sent", 1002, frame(CLOSE, struct.pack("!H", 1005))),
            ("a code that is not to be sent", 1002, frame(CLOSE, struct.pack("!H", 999))),
            ("a code that is not to be sent", 1002, frame(CLOSE, struct.pack("!H", 2000))),
            ("a reason that is not text", 1007, frame(CLOSE, struct.pack("!H", 1000) + b"\xff")),
            ("text that is not", 1007, frame(TEXT, b"\xff\xfe")),
            ("half a character", 1007, frame(TEXT, "é".encode()[:1])),
            ("too long", 1009, frame(TEXT, b"x" * 100000)),
    ]:
        ws = b.socket()
        ws.socket.sendall(data)
        got = ws.closing()
        assert got == (code, ""), (what, got)
    assert b.alive()


@test()
def in_pieces(b):
    c = b.web()
    c.send("SUBSCRIBE", destination="/topic/t", id="s")
    data = encoded("SEND", {"destination": "/topic/t"}, "héllo wörld")
    cut = data.index("é".encode()) + 1
    ws = c.over
    # pieces that cut a character, with a ping between them
    ws.send(data[:cut], fin=False)
    ws.send(b"are you there", op=PING)
    assert ws.read_frame() == (PONG, b"are you there")
    ws.send(b"", op=0, fin=False)
    ws.send(data[cut:], op=0)
    assert c.expect("MESSAGE").body.decode() == "héllo wörld"
    # byte by byte
    for x in WebSocket.frame(TEXT, data) + WebSocket.frame(PING, b""):
        ws.socket.sendall(bytes([x]))
    assert c.expect("MESSAGE").body.decode() == "héllo wörld"
    assert ws.read_frame() == (PONG, b"")
    # a frame of STOMP in many messages, and many in one message
    for i in range(0, len(data), 7):
        ws.send(data[i:i + 7], op=BINARY)
    assert c.expect("MESSAGE").body.decode() == "héllo wörld"
    ws.send(data * 50)
    for i in range(50):
        assert c.expect("MESSAGE").body.decode() == "héllo wörld"
    # what nobody asked for
    ws.send(b"unasked", op=PONG)
    c.ask("SEND", {"destination": "/queue/q"}, "x")


@test()
def early_words(b):
    """What comes right behind the handshake is not lost."""
    s = socket.create_connection(("127.0.0.1", b.web_port), 5)
    s.sendall(b"GET /ws HTTP/1.1\r\nhost: x\r\nupgrade: WebSocket\r\nconnection: keep-alive, Upgrade\r\nsec-websocket-version: 13\r\n"
              b"sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
              + WebSocket.frame(TEXT, encoded("CONNECT", {"login": "guest", "passcode": "guest"})))
    data = b""
    while b"CONNECTED" not in data:
        data += s.recv(4096)
    assert b"sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n" in data, data


@test()
def compression(b):
    for offer, answer in [
            ("permessage-deflate", ""),
            ("permessage-deflate; client_max_window_bits", ""),
            ("x-webkit-deflate-frame, permessage-deflate; server_max_window_bits=10", "; server_max_window_bits=10"),
            ("permessage-deflate; server_max_window_bits=99, permessage-deflate", ""),
            ("permessage-deflate; server_no_context_takeover; client_no_context_takeover; client_max_window_bits=12", "")]:
        class Client(WebStomp):
            web = {"deflate": offer}
        c = Client(b.web_port)
        assert c.over.headers["sec-websocket-extensions"] == \
            "permessage-deflate; server_no_context_takeover; client_no_context_takeover" + answer, c.over.headers
        c.send("SUBSCRIBE", destination="/topic/t", id="s")
        body = "all work and no play " * 5000
        c.over.send_deflated(encoded("SEND", {"destination": "/topic/t"}, body))
        op, data = c.over.read_frame()
        assert op == TEXT and c.over.was_deflated and data.endswith(body.encode() + b"\0\n"), data[:200]
        # what cannot get shorter goes as it is
        noise = base64.b85encode(os.urandom(20000))
        c.send("SEND", {"destination": "/topic/t"}, noise)
        assert c.expect("MESSAGE").body == noise
        c.over.send_deflated(b"")
        c.ask("SEND", {"destination": "/queue/q"}, "x")
        c.over.close()
    for offer in ["permessage-deflate; server_max_window_bits=99", "permessage-deflate; whatever", "gzip"]:
        assert "sec-websocket-extensions" not in b.socket(deflate=offer).headers, offer
    ws = b.socket(deflate="permessage-deflate")
    ws.send(b"\xff\xff\xff", rsv=4)
    assert ws.closing()[0] in (1002, 1007)
    # a little that is a lot
    ws = b.socket(deflate="permessage-deflate")
    ws.send_deflated(b"x" * 10000000)
    assert ws.closing()[0] == 1009


@test("web_stomp.ws_opts.compress = false")
def no_compression(b):
    assert "sec-websocket-extensions" not in b.socket(deflate="permessage-deflate").headers


@test("web_stomp.ws_opts.idle_timeout = 2000")
def idle_timeout(b):
    c = b.web()
    for i in range(4):
        time.sleep(1)
        c.over.send(b"", op=PING)
        assert c.over.read_frame() == (PONG, b"")
    begun = time.time()
    assert c.closing(6) == (1000, "")
    assert 1.5 < time.time() - begun < 5
    # (connections that are blocked may be silent)
    c = b.web()
    b.ctl("set_vm_memory_high_watermark", "0.000001")
    time.sleep(1)
    c.send("SEND", {"destination": "/queue/q"}, "one")
    time.sleep(4)
    b.ctl("set_vm_memory_high_watermark", "0.6")
    c.ask("SEND", {"destination": "/queue/q"}, "two")


# ---- around it

@test("stomp.max_connections = 2")
def node_connection_limit(b):
    a, c = b.web(), b.client()
    for f in [b.web, b.client]:
        x = f(connect=False)
        x.send("CONNECT", {"login": "guest", "passcode": "guest"})
        x.expect("ERROR", "Bad CONNECT")
        x.close()
    a.over.close()
    c.close()
    eventually(lambda: len(b.api("connections")), 0)
    b.web(), b.client()


@test("web_stomp.max_connections = 1")
def listener_connection_limit(b):
    c = b.web()
    s = socket.create_connection(("127.0.0.1", b.web_port), 5)
    s.sendall(b"GET /nowhere HTTP/1.1\r\nhost: x\r\n\r\n")
    s.settimeout(1)
    try:
        assert not s.recv(10), "was let in"
    except socket.timeout:
        pass
    c.over.close()
    s.settimeout(5)
    assert s.recv(12) == b"HTTP/1.1 404"


@test()
def seen_and_closed(b):
    c = b.web()
    eventually(lambda: [(x["protocol"], x["user"]) for x in b.api("connections")], [("STOMP 1.2", "guest")])
    begun = time.time()
    b.tool("disable", "rabbitmq_web_stomp", script="rabbitmq-plugins")
    b.tool("enable", "rabbitmq_web_stomp", script="rabbitmq-plugins")
    c, begun = b.web(), time.time() - begun
    assert begun < 5, begun
    assert "http/web-stomp" in b.ctl("status"), b.ctl("status")
    listed = [(x["protocol"], x["port"]) for x in b.api("overview")["listeners"]]
    assert ("http/web-stomp", b.web_port) in listed, listed
    b.tool("check_protocol_listener", "web-stomp", script="rabbitmq-diagnostics")
    b.ctl("close_all_connections", "for a test")
    assert c.closing() == (1000, "for a test")
    eventually(lambda: b.api("connections"), [])
    c = b.web()
    eventually(lambda: len(b.api("connections")), 1)
    b.api("connections/" + urllib.request.quote(b.api("connections")[0]["name"]), "DELETE")
    assert c.closing()[0] == 1000
    # those that say nothing go as well when the plugin does
    c, ws = b.web(), b.socket()
    b.tool("disable", "rabbitmq_web_stomp", script="rabbitmq-plugins")
    for x in (c.over, ws):
        try:
            x.closing()
        except (ConnectionError, AssertionError):
            pass
    eventually(lambda: any(x["protocol"] == "http/web-stomp" for x in b.api("overview")["listeners"]), False)
    b.client().close()
    b.tool("enable", "rabbitmq_web_stomp", script="rabbitmq-plugins")
    b.web()


@test()
def maintenance(b):
    c = b.web()
    b.tool("drain", script="rabbitmq-upgrade")
    code, reason = c.closing()
    assert (code, reason) == (1000, "node is being put into maintenance mode"), (code, reason)


@test(plugins=["rabbitmq_web_stomp_examples"])
def examples(b):
    def get(path):
        c = http.client.HTTPConnection("127.0.0.1", 15670, timeout=5)
        c.request("GET", path)
        r = c.getresponse()
        return r.status, r.getheader("content-type"), r.read()
    status, kind, body = get("/")
    assert status == 200 and b'<li><a href="/web-stomp-examples/">WEB-STOMP: examples</a></li>' in body, body
    here = os.path.join(os.path.dirname(__file__), "../../source/rabbitmq_web_stomp_examples/www")
    for f, k in [("index.html", "text/html"), ("bunny.html", "text/html"), ("bunny.png", "image/png"), ("main.css", "text/css"),
                 ("stomp.umd.min.js", "application/javascript")]:
        with open(os.path.join(here, f), "rb") as x:
            assert get("/web-stomp-examples/" + f) == (200, k, x.read()), f
    assert get("/web-stomp-examples")[0] == 200 and get("/web-stomp-examples/")[0] == 200
    assert get("/web-stomp-examples/none")[0] == 404 and get("/none")[0] == 404
    assert get("/web-stomp-examples/../index.html")[0] == 404
    b.tool("disable", "rabbitmq_web_stomp_examples", script="rabbitmq-plugins")

    def is_there():
        try:
            return bool(get("/"))
        except OSError:
            return False
    eventually(is_there, False)
    assert b.api("overview")["node"]


@test()
def many_messages(b):
    n = 20000
    class Client(WebStomp):
        web = {"deflate": "permessage-deflate"}
    c, d = b.web(), Client(b.web_port)
    d.ask("SUBSCRIBE", destination="/queue/many", id="s")
    begun = time.time()
    batch = b"".join(encoded("SEND", {"destination": "/queue/many"}, b"%d " % i * 20) for i in range(100))
    for i in range(n // 100):
        c.raw(batch)
    for i in range(n):
        assert d.expect("MESSAGE").body == b"%d " % (i % 100) * 20
    print("   %d messages in %.1f s" % (n, time.time() - begun))


def main():
    what, logs = sys.argv[1], sys.argv[2]
    failed = 0
    for name, f, config, plugins in TESTS:
        if what not in ("all", name):
            continue
        begun = time.time()
        log = os.path.join(logs, "web_stomp_%s.log" % name)
        b = WebBroker(log, config, plugins)
        b.log_path = log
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
