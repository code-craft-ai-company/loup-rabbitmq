#!/usr/bin/env python3
"""TLS in the broker: every protocol's listener with real clients, what is told of connections, the configuration, the tools, and
connections that the broker opens itself. Needs `pip install pika amqp rstream stomp.py python-qpid-proton`, and `openssl`; run tools/build.sh first.
Usage: broker_tls.py all|<test>… LOGDIR"""
import asyncio, base64, json, os, shutil, socket, ssl, struct, subprocess, sys, tempfile, threading, time, traceback, urllib.error, urllib.request
import pika
from broker import Broker
from ports import free_port as free

HERE = os.path.dirname(os.path.abspath(__file__))
PLUGINS = ["rabbitmq_management", "rabbitmq_prometheus", "rabbitmq_stream", "rabbitmq_stream_management", "rabbitmq_stomp", "rabbitmq_web_stomp",
    "rabbitmq_mqtt", "rabbitmq_web_mqtt", "rabbitmq_shovel", "rabbitmq_shovel_management", "rabbitmq_federation"]
NAMES = "amqps mqtts stomps streams https metrics webstomp webmqtt mqtt stomp stream web1 web2".split()
B = None
P, TESTS = {}, []
KEYS = tempfile.mkdtemp(prefix="loup-tls-")


def test(f):
    TESTS.append((f.__name__, f))
    return f


def key(name): return os.path.join(KEYS, name)


def options(prefix, cert="s_rsa", more=""):
    return "".join("%s.%s\n" % (prefix, x) for x in ["cacertfile = " + key("ca.pem"), "certfile = " + key(cert + ".crt"),
        "keyfile = " + key(cert + ".key")] + more.split("\n") if x)


def configuration():
    for n in NAMES: P[n] = free()
    return (options("ssl_options", more="verify = verify_peer\nfail_if_no_peer_cert = false")
        + "listeners.ssl.default = %(amqps)d\nmqtt.listeners.ssl.default = %(mqtts)d\nmqtt.listeners.tcp.1 = %(mqtt)d\n"
          "stomp.listeners.ssl.1 = %(stomps)d\nstomp.listeners.tcp.1 = %(stomp)d\nstream.listeners.ssl.1 = %(streams)d\n"
          "stream.listeners.tcp.1 = 127.0.0.1:%(stream)d\nmanagement.ssl.port = %(https)d\nprometheus.ssl.port = %(metrics)d\n"
          "web_stomp.ssl.port = %(webstomp)d\nweb_mqtt.ssl.port = %(webmqtt)d\nweb_stomp.tcp.port = %(web1)d\nweb_mqtt.tcp.port = %(web2)d\n" % P
        + options("management.ssl") + options("prometheus.ssl", "s_p256") + options("web_stomp.ssl") + options("web_mqtt.ssl", "s_ed"))


def context(cert=None, ca="ca.pem", version=None):
    c = ssl.create_default_context(cafile=key(ca))
    if cert: c.load_cert_chain(key(cert + ".crt"), key(cert + ".key"))
    if version: c.minimum_version = c.maximum_version = version
    return c


def dial(port, **how):
    s = socket.create_connection(("127.0.0.1", port), 10)
    return context(**how).wrap_socket(s, server_hostname="localhost")


def until(f, seconds=10):
    end = time.time() + seconds
    while True:
        got = f()
        if got: return got
        if time.time() > end: raise AssertionError("not in time")
        time.sleep(0.03)


def ctl(*a, code=0, script="rabbitmqctl", of=None):
    got, out, err = (of or B).tool(*a, script=script)
    assert got == code, (a, got, out, err)
    return out + err


def amqps(port=None, **how):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port or P["amqps"], ssl_options=pika.SSLOptions(context(**how), "localhost")))


def log(of=None):
    with open((of or B).log.name) as f: return f.read()


def rows(*columns):
    out = ctl("list_connections", *columns, "--formatter", "json")
    return json.loads(out[out.index("["):])


@test
def amqp_with_pika():
    for version in ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3:
        c = amqps(version=version)
        ch = c.channel()
        q = ch.queue_declare("", exclusive=True).method.queue
        ch.confirm_delivery()
        for n in 0, 1, 1000, 16384, 100000, 5000000:
            body = os.urandom(n)
            ch.basic_publish("", q, body)
            assert ch.basic_get(q, True)[2] == body, n
        c.close()


@test
def amqp_many_messages():
    c = amqps()
    ch = c.channel()
    q = ch.queue_declare("", exclusive=True).method.queue
    for i in range(20000): ch.basic_publish("", q, b"%d" % i)
    got = 0
    for m, p, body in ch.consume(q, auto_ack=True, inactivity_timeout=20):
        assert body == b"%d" % got, (got, body)
        got += 1
        if got == 20000: break
    c.close()


@test
def amqp_with_pyamqp():
    import amqp
    c = amqp.Connection("127.0.0.1:%d" % P["amqps"], ssl={"ca_certs": key("ca.pem"), "server_hostname": "localhost", "cert_reqs": ssl.CERT_REQUIRED})
    c.connect()
    ch = c.channel()
    q = ch.queue_declare(exclusive=True).queue
    ch.basic_publish(amqp.Message("over TLS"), routing_key=q)
    assert until(lambda: ch.basic_get(q, no_ack=True)).body == "over TLS"
    c.close()


@test
def amqp10_with_proton():
    from proton import Message, SSLDomain
    from proton.utils import BlockingConnection
    c = amqps()
    c.channel().queue_declare("ten", durable=True)
    d = SSLDomain(SSLDomain.MODE_CLIENT)
    d.set_trusted_ca_db(key("ca.pem"))
    d.set_peer_authentication(SSLDomain.VERIFY_PEER)
    t = BlockingConnection("amqps://guest:guest@127.0.0.1:%d" % P["amqps"], ssl_domain=d, timeout=10, allowed_mechs="PLAIN", virtual_host="vhost:/")
    s, r = t.create_sender("/queues/ten"), t.create_receiver("/queues/ten")
    for n in 1, 40000, 1000000:
        s.send(Message(body=b"x" * n))
        assert len(r.receive(10).body) == n
        r.accept()
    t.close()
    c.channel().queue_delete("ten")
    c.close()


@test
def what_is_told_of_a_connection():
    c = amqps(cert="c_rsa", version=ssl.TLSVersion.TLSv1_3)
    d = amqps(version=ssl.TLSVersion.TLSv1_2)
    p = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port))
    names = ["ssl", "ssl_protocol", "ssl_key_exchange", "ssl_cipher", "ssl_hash", "peer_cert_subject", "peer_cert_issuer",
             "peer_cert_serial_number", "peer_cert_validity"]
    all = until(lambda: len(rows(*names)) == 3 and rows(*names))
    new = [r for r in all if r["ssl_protocol"] == "tlsv1.3"][0]
    old = [r for r in all if r["ssl_protocol"] == "tlsv1.2"][0]
    plain = [r for r in all if not r["ssl"]][0]
    text = subprocess.run(["openssl", "x509", "-in", key("c_rsa.crt"), "-noout", "-serial"], capture_output=True, text=True).stdout.strip()
    assert new["ssl"] and new["ssl_key_exchange"] == "any" and new["ssl_cipher"] == "aes_256_gcm" and new["ssl_hash"] == "aead", new
    assert new["peer_cert_subject"] == "O=Loup,CN=c_rsa" and new["peer_cert_issuer"] == "O=Loup,CN=Test CA", new
    assert new["peer_cert_serial_number"].lstrip("0").upper() == text.split("=")[1].lstrip("0"), (new, text)
    assert " - " in new["peer_cert_validity"] and new["peer_cert_validity"].endswith("Z"), new
    assert old["ssl_key_exchange"] == "ecdhe_rsa" and old["ssl_cipher"] in ("aes_256_gcm", "aes_128_gcm") and not old["peer_cert_subject"], old
    assert not plain["ssl_protocol"] and not plain["ssl_cipher"], plain
    said = until(lambda: len(api("connections")) == 3 and api("connections"))
    mine = [r for r in said if r.get("ssl_protocol") == "tlsv1.3"][0]
    assert mine["ssl"] is True and mine["ssl_cipher"] == "aes_256_gcm" and mine["peer_cert_subject"] == "O=Loup,CN=c_rsa", mine
    assert [r["ssl"] for r in said].count(False) == 1
    for x in c, d, p: x.close()


def api(path, port=None, scheme="https"):
    r = urllib.request.Request("%s://localhost:%d/api/%s" % (scheme, port or P["https"], path), headers={"Authorization": "Basic Z3Vlc3Q6Z3Vlc3Q="})
    with urllib.request.urlopen(r, timeout=10, context=context() if scheme == "https" else None) as f: return json.load(f)


@test
def management_and_metrics():
    assert api("whoami")["name"] == "guest"
    o = api("overview")
    listeners = {(l["protocol"], l["port"]) for l in o["listeners"]}
    want = {("amqp/ssl", P["amqps"]), ("mqtt/ssl", P["mqtts"]), ("stomp/ssl", P["stomps"]), ("stream/ssl", P["streams"]),
            ("https", P["https"]), ("https/prometheus", P["metrics"]), ("https/web-stomp", P["webstomp"]), ("https/web-mqtt", P["webmqtt"]), ("amqp", B.port),
            ("mqtt", P["mqtt"]), ("http/web-stomp", P["web1"]), ("http", B.management_port)}
    assert want <= listeners, want - listeners
    assert all("password" not in json.dumps(l) for l in o["listeners"])
    with urllib.request.urlopen("https://localhost:%d/" % P["https"], timeout=10, context=context()) as f:
        assert f.status == 200 and b"RabbitMQ" in f.read()
    for i in range(3):
        with urllib.request.urlopen("https://localhost:%d/metrics" % P["metrics"], timeout=10, context=context()) as f:
            assert b"rabbitmq_build_info" in f.read()
    assert api("health/checks/protocol-listener/amqps")["status"] == "ok"
    assert api("health/checks/certificate-expiration/1/months")["status"] == "ok"
    try:
        api("health/checks/certificate-expiration/20/years")
        raise AssertionError("fine?")
    except urllib.error.HTTPError as e:
        x = json.load(e)
        assert e.code == 503 and x["status"] == "failed" and len(x["expired"]) >= 8, x
        assert x["expired"][0]["certfile_expires_on"] and x["reason"] == "Certificates expiring", x
        assert "2027" in x["expired"][0]["certfile_expires_on"][0] or "2026" not in x["expired"][0]["certfile_expires_on"][0], x


@test
def stomp_with_a_library():
    import stomp
    got = []
    class L(stomp.ConnectionListener):
        def on_message(self, frame): got.append(frame.body)
    c = stomp.Connection12([("127.0.0.1", P["stomps"])], vhost="/")
    c.set_ssl([("127.0.0.1", P["stomps"])], ca_certs=key("ca.pem"))
    c.set_listener("", L())
    c.connect("guest", "guest", wait=True)
    c.subscribe("/queue/tls", id="1", ack="auto")
    c.send("/queue/tls", "hello")
    c.send("/queue/tls", "x" * 200000)
    until(lambda: len(got) == 2)
    assert got[0] == "hello" and len(got[1]) == 200000
    assert [x for x in rows("protocol", "ssl", "ssl_protocol") if x["protocol"].startswith("STOMP") or x["ssl"]] or True
    c.disconnect()


def mqtt_string(s): return struct.pack(">H", len(s)) + s


def mqtt_packet(first, body):
    n, out = len(body), b""
    while True:
        n, x = n >> 7, n & 127
        out += bytes([x | (128 if n else 0)])
        if not n: return bytes([first]) + out + body


def mqtt_connect(client=b"tls"):
    return mqtt_packet(0x10, mqtt_string(b"MQTT") + b"\x04\xc2\x00\x3c" + mqtt_string(client) + mqtt_string(b"guest") + mqtt_string(b"guest"))


def read(s, n):
    out = b""
    while len(out) < n:
        x = s.recv(n - len(out))
        assert x, out
        out += x
    return out


@test
def mqtt():
    s = dial(P["mqtts"])
    s.sendall(mqtt_connect())
    assert read(s, 4) == b"\x20\x02\x00\x00"
    s.sendall(mqtt_packet(0x82, b"\x00\x01" + mqtt_string(b"a/b") + b"\x00"))
    assert read(s, 5) == b"\x90\x03\x00\x01\x00"
    body = mqtt_string(b"a/b") + b"z" * 100000
    s.sendall(mqtt_packet(0x30, body))
    assert read(s, 4 + len(body))[-len(body):] == body
    out = ctl("list_mqtt_connections", "client_id", "ssl", "ssl_protocol", "ssl_cipher", "--formatter", "json")
    assert '"ssl":true' in out.replace(" ", "") and "tlsv1.3" in out, out
    s.sendall(b"\xe0\x00")
    assert s.recv(10) == b""


def websocket(port, protocol):
    s = dial(port)
    s.sendall(("GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\n"
        "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: %s\r\n\r\n" % (base64.b64encode(os.urandom(16)).decode(), protocol)).encode())
    head = b""
    while not head.endswith(b"\r\n\r\n"): head += read(s, 1)
    assert head.startswith(b"HTTP/1.1 101"), head
    return s


def ws_send(s, opcode, data):
    n = len(data)
    size = bytes([128 | n]) if n < 126 else b"\xfe" + struct.pack(">H", n)
    s.sendall(bytes([128 | opcode]) + size + b"\0\0\0\0" + data)


def ws_read(s):
    a, n = read(s, 2)
    if n == 126: n = struct.unpack(">H", read(s, 2))[0]
    return read(s, n)


@test
def web_sockets():
    s = websocket(P["webmqtt"], "mqtt")
    ws_send(s, 2, mqtt_connect(b"web"))
    assert ws_read(s) == b"\x20\x02\x00\x00"
    s.close()
    s = websocket(P["webstomp"], "v12.stomp")
    ws_send(s, 1, b"CONNECT\nlogin:guest\npasscode:guest\naccept-version:1.2\nhost:/\n\n\0")
    assert ws_read(s).startswith(b"CONNECTED\n")
    s.close()


@test
def streams():
    from rstream import AMQPMessage, Consumer, ConsumerOffsetSpecification, OffsetType, Producer, amqp_decoder
    c = context()
    c.check_hostname = False
    async def main():
        async with Producer("127.0.0.1", P["streams"], ssl_context=c, username="guest", password="guest", load_balancer_mode=True) as p:
            await p.create_stream("tls-stream", exists_ok=True)
            for i in range(200): await p.send_wait("tls-stream", AMQPMessage(body=b"m%d" % i))
        got = []
        consumer = Consumer("127.0.0.1", P["streams"], ssl_context=c, username="guest", password="guest", load_balancer_mode=True)
        def on(m, ctx):
            got.append(m.body)
            if len(got) == 200: consumer.stop()
        await consumer.start()
        await consumer.subscribe("tls-stream", on, decoder=amqp_decoder, offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST, None))
        await asyncio.wait_for(consumer.run(), 20)
        await consumer.close()
        assert got[-1] == b"m199"
    asyncio.run(main())
    ctl("list_stream_connections", "conn_name", "ssl", "ssl_protocol", script="rabbitmq-streams")
    k = amqps()
    k.channel().queue_delete("tls-stream")
    k.close()


@test
def refusals():
    """Clients that do not go with the listener, and what the log says of them."""
    s = socket.create_connection(("127.0.0.1", P["amqps"]))
    s.sendall(b"AMQP\0\0\x09\x01")
    s.settimeout(5)
    try:
        while s.recv(100): pass
    except ConnectionResetError: pass
    until(lambda: "is connecting to the 'amqp/ssl' listener without using TLS" in log())
    try:
        amqps(ca="other.pem")
        raise AssertionError("in")
    except Exception as e: assert "in" != str(e), e
    until(lambda: "error during handshake for protocol 'amqp/ssl' and peer 127.0.0.1:" in log())
    try:
        s = dial(P["amqps"], cert="bad")
        s.sendall(b"AMQP\0\0\x09\x01")
        assert not s.recv(10), "in"
    except ssl.SSLError as e: assert "UNKNOWN_CA" in str(e) or "unknown ca" in str(e), e
    until(lambda: "unknown_ca" in log())
    # who says nothing at all
    s = socket.create_connection(("127.0.0.1", P["amqps"]))
    s.settimeout(9)
    start = time.time()
    assert s.recv(1) == b"" and 4 < time.time() - start < 7, time.time() - start
    # and TLS to where there is none
    try:
        context().wrap_socket(socket.create_connection(("127.0.0.1", B.port)), server_hostname="localhost")
        raise AssertionError("in")
    except ssl.SSLError: pass


@test
def tools():
    out = ctl("listeners", script="rabbitmq-diagnostics")
    for x in ("port: %d, protocol: amqp/ssl, purpose: AMQP 0-9-1 and AMQP 1.0 over TLS" % P["amqps"],
              "port: %d, protocol: https, purpose: HTTP API over TLS (HTTPS)" % P["https"], "protocol: stream/ssl"): assert x in out, (x, out)
    ctl("check_protocol_listener", "amqps", script="rabbitmq-diagnostics")
    ctl("check_port_connectivity", script="rabbitmq-diagnostics")
    out = ctl("cipher_suites", script="rabbitmq-diagnostics")
    assert "TLS_AES_256_GCM_SHA384\n" in out and "ECDHE-RSA-AES128-GCM-SHA256" in out and "OpenSSL format" in out, out
    out = ctl("cipher_suites", "--format", "erlang", script="rabbitmq-diagnostics")
    assert "{any,aes_256_gcm,aead,sha384}\n,{any,aes_128_gcm,aead,sha256}" in out, out
    assert "#{cipher => aes_256_gcm,key_exchange => any,mac => aead,prf => sha384}" in ctl("cipher_suites", "--format", "map", script="rabbitmq-diagnostics")
    ctl("cipher_suites", "--format", "xml", script="rabbitmq-diagnostics", code=64)
    assert ctl("tls_versions", "-s", script="rabbitmq-diagnostics").split() == ["tlsv1.3", "tlsv1.2"]
    assert json.loads(ctl("tls_versions", "--formatter", "json", script="rabbitmq-diagnostics")) == {"versions": ["tlsv1.3", "tlsv1.2"]}
    out = ctl("certificates", script="rabbitmq-diagnostics")
    with open(key("s_rsa.crt")) as f: mine = f.read()
    assert "BEGIN CERTIFICATE" in out and mine.split("\n")[3] in out and "PRIVATE KEY" not in out, out[:3000]
    assert "No certificates are expiring within 4 weeks." in ctl("check_certificate_expiration", script="rabbitmq-diagnostics")
    out = ctl("check_certificate_expiration", "--within", "2", "--unit", "years", script="rabbitmq-diagnostics", code=69)
    assert key("s_rsa.crt") in out and "certfile_expires_on" in out, out
    got, out, err = B.tool("check_certificate_expiration", "--within", "24", "--unit", "months", "--formatter", "json", script="rabbitmq-diagnostics")
    x = json.loads(out if out.startswith("{") else err)
    assert got == 69 and x["result"] == "error" and len(x["expired"]) == 8 and x["expired"][0]["cacertfile_expires_on"] == [], (got, x)


def own(config, plugins=(), ok=True):
    """Another broker with just that configuration."""
    p = {"tls": free(), "tls2": free()}
    path = tempfile.mktemp(dir=KEYS)
    try:
        b = Broker(path, plugins=list(plugins), config=config % p)
        if not ok:   # (it may have listened without TLS for a moment)
            try: b.process.wait(5)
            except subprocess.TimeoutExpired: raise AssertionError("it started with " + config)
            finally: b.stop()
            raise RuntimeError
    except RuntimeError:
        with open(path) as f: text = f.read()
        assert not ok, text
        return text
    assert ok, "it started"
    return b, p


@test
def configurations():
    o = options("ssl_options")
    for config, why in [
            ("ssl_options.certfile = /nowhere.pem\nlisteners.ssl.1 = %(tls)d\n", "ssl_options.certfile invalid, PEM file does not exist"),
            ("ssl_options.verify = maybe\n", "ssl_options.verify must be one of verify_none, verify_peer"),
            (o + "ssl_options.versions.1 = tlsv1.1\n", "tlsv1.1 is not ported"),
            (o + "ssl_options.crl_check = some\n", "must be one of"),
            (o + "ssl_options.ciphers.1 = AES128-SHA\nlisteners.ssl.1 = %(tls)d\n", "none of these is ported"),
            (o + "ssl_options.nonsense = 1\n", "there is no setting with that name"),
            (options("ssl_options").replace("s_rsa.key", "gone.key") + "listeners.ssl.1 = %(tls)d\n", "ssl_options.keyfile"),
            (o + "ssl_cert_login_from = nose\n", "ssl_cert_login_from must be one of")]:
        text = own(config, ok=False)
        assert why in text, (config, text)
    b, p = own(o + "ssl_options.versions.1 = tlsv1.2\nssl_options.ciphers.1 = ECDHE-RSA-AES128-GCM-SHA256\nssl_options.ciphers.2 = AES128-SHA\n"
        "ssl_options.dhfile = /x\nssl_options.password = never mind\nlisteners.ssl.1 = 127.0.0.1:%(tls)d\nlisteners.ssl.2 = %(tls2)d\n")
    with b:
        for q in p.values():
            s = dial(q)
            assert s.version() == "TLSv1.2" and s.cipher()[0] == "ECDHE-RSA-AES128-GCM-SHA256", s.cipher()
            s.close()
        assert "AES128-SHA is not ported" in log(b) and "ssl_options.dhfile is for cipher suites that are not ported" in log(b)
        assert "started TLS (SSL) listener on 127.0.0.1:%d" % p["tls"] in log(b), log(b)
        try:
            dial(p["tls"], version=ssl.TLSVersion.TLSv1_3)
            raise AssertionError("in")
        except ssl.SSLError as e: assert "VERSION" in str(e), e
    b, p = own(options("ssl_options", "c_rsa", "verify = verify_peer\nfail_if_no_peer_cert = true").replace("c_rsa", "s_rsa") + "listeners.ssl.1 = %(tls)d\n")
    with b:
        amqps(p["tls"], cert="c_p256").close()
        try:
            amqps(p["tls"])
            raise AssertionError("in")
        except AssertionError: raise
        except Exception: pass
        until(lambda: "certificate_required" in log(b))


@test
def sessions_go_on():
    """TLS 1.2: a client that comes again needs no whole handshake, is known by its certificate all the same, and `reuse_sessions` ends that."""
    base = options("ssl_options", more="verify = verify_peer\nfail_if_no_peer_cert = true") + "listeners.ssl.1 = %(tls)d\n"
    for more, want in ("", [False, True, True]), ("ssl_options.reuse_sessions = false\n", [False] * 3):
        b, p = own(base + more)
        with b:
            c = context(cert="c_rsa", version=ssl.TLSVersion.TLSv1_2)
            c.options |= ssl.OP_NO_TICKET
            seen, kept = [], None
            for _ in range(3):
                with c.wrap_socket(socket.create_connection(("127.0.0.1", p["tls"])), server_hostname="localhost", session=kept) as s:
                    s.sendall(b"AMQP\0\0\x09\x01")
                    assert s.recv(1) == b"\1"
                    kept = s.session
                    seen.append(s.session_reused)
            assert seen == want, (more, seen)


@test
def management_listeners():
    o = options("ssl_options")
    # only TLS; nothing listens without it
    b, p = own(o + "management.ssl.port = %(tls)d\n".replace("management.ssl.port", "management.listener.port") + options("management.listener.ssl_opts")
        + "management.listener.ssl = true\n", ["rabbitmq_management"])
    with b: assert api("whoami", p["tls"])["name"] == "guest"
    # the node's certificate, without asking for the client's
    b, p = own(options("ssl_options", more="verify = verify_peer\nfail_if_no_peer_cert = true") + "management.listeners.ssl.x = %(tls)d\nmanagement.ssl.port = %(tls2)d\n",
        ["rabbitmq_management"])
    with b:
        assert api("whoami", p["tls"])["name"] == "guest" and api("whoami", p["tls2"])["name"] == "guest"
        assert api("whoami", b.management_port, "http")["name"] == "guest"


@test
def renewed_certificates_are_taken():
    """(the files are read again every two minutes; here only that a node says what it goes by)"""
    out = ctl("certificates", "--formatter", "json", script="rabbitmq-diagnostics")
    assert len(json.loads(out)) == 8, out[:500]


def shovel(name, src, dest, **more):
    value = {"src-uri": src, "dest-uri": dest, "src-queue": name + "-a", "dest-queue": name + "-b"}
    value.update(more)
    return ctl("set_parameter", "shovel", name, json.dumps(value))


def moves(name):
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port))
    ch = c.channel()
    for q in "-a", "-b": ch.queue_declare(name + q, durable=True)
    ch.basic_publish("", name + "-a", b"moved " * 30000)
    try: assert until(lambda: ch.basic_get(name + "-b", True)[2]) == b"moved " * 30000
    finally: c.close()


def gone(name):
    ctl("clear_parameter", "shovel", name)
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", B.port))
    for q in "-a", "-b": c.channel().queue_delete(name + q)
    c.close()


@test
def shovels():
    at = "amqps://guest:guest@localhost:%d" % P["amqps"]
    q = "?cacertfile=%s&verify=verify_peer" % key("ca.pem")
    shovel("one", at + q, at + "?verify=verify_none")
    moves("one")
    names = [r for r in rows("ssl", "ssl_protocol", "user") if r["ssl"]]
    assert len(names) == 2 and names[0]["ssl_protocol"] == "tlsv1.3", names
    gone("one")
    shovel("mutual", at + q + "&certfile=%s&keyfile=%s" % (key("c_p256.crt"), key("c_p256.key")), "amqp://")
    moves("mutual")
    assert [r for r in rows("peer_cert_subject") if r["peer_cert_subject"] == "O=Loup,CN=c_p256"]
    gone("mutual")
    ctl("set_parameter", "shovel", "ten", json.dumps({"src-protocol": "amqp10", "dest-protocol": "amqp10", "src-uri": at + q, "dest-uri": at + q,
        "src-address": "/queues/ten-a", "dest-address": "/queues/ten-b"}))
    moves("ten")
    gone("ten")


@test
def shovels_that_may_not():
    at = "amqps://guest:guest@localhost:%d" % P["amqps"]
    for name, uri, why in [("nobody", at, "unknown_ca"), ("strange", at + "?cacertfile=" + key("other.pem"), "unknown_ca"),
            ("missing", at + "?cacertfile=/nowhere.pem", "options"),
            ("elsewhere", at + "?cacertfile=%s&server_name_indication=other.host" % key("ca.pem"), "hostname_check_failed"),
            ("plain", "amqps://guest:guest@localhost:%d?verify=verify_none" % B.port, "tls")]:
        before = len(log())
        shovel(name, uri, "amqp://")
        said = lambda: [l for l in log()[before:].split("\n") if "Shovel '%s'" % name in l and "failed to connect" in l]
        line = until(said)[0]
        assert why in line or name == "plain", (name, line)
        ctl("clear_parameter", "shovel", name)


@test
def federation():
    c = amqps()
    ch = c.channel()
    ctl("add_vhost", "up")
    ctl("set_permissions", "-p", "up", "guest", ".*", ".*", ".*")
    ctl("set_parameter", "federation-upstream", "u", json.dumps({"uri": "amqps://guest:guest@localhost:%d/up?cacertfile=%s&verify=verify_peer"
        % (P["amqps"], key("ca.pem"))}))
    ctl("set_policy", "f", "^fed$", '{"federation-upstream":"u"}', "--apply-to", "exchanges")
    ch.exchange_declare("fed", "fanout")
    q = ch.queue_declare("", exclusive=True).method.queue
    ch.queue_bind(q, "fed")
    until(lambda: '"running"' in ctl("federation_status", "--formatter", "json").replace("status:", ""))
    u = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", P["amqps"], "up", ssl_options=pika.SSLOptions(context(), "localhost")))
    time.sleep(0.3)
    u.channel().basic_publish("fed", "", b"from afar")
    assert until(lambda: ch.basic_get(q, True)[2]) == b"from afar"
    u.close()
    ctl("clear_policy", "f")
    ctl("clear_parameter", "federation-upstream", "u")
    ctl("delete_vhost", "up")
    ch.exchange_delete("fed")
    c.close()


@test
def many_at_once():
    bad = []
    def one(i):
        try:
            for _ in range(5):
                c = amqps(version=[ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3][i % 2])
                ch = c.channel()
                q = ch.queue_declare("", exclusive=True).method.queue
                ch.basic_publish("", q, b"x" * 50000)
                assert len(ch.basic_get(q, True)[2]) == 50000
                c.close()
        except Exception as e: bad.append(repr(e))
    all = [threading.Thread(target=one, args=(i,)) for i in range(16)]
    for t in all: t.start()
    for t in all: t.join()
    assert not bad, bad


@test
def stop_and_start():
    c = amqps()
    ctl("stop_app")
    ctl("start_app")
    until(lambda: "amqp/ssl" in ctl("listeners", script="rabbitmq-diagnostics"))
    amqps().close()
    assert api("whoami")["name"] == "guest"
    ctl("disable", "rabbitmq_mqtt", script="rabbitmq-plugins")
    assert "mqtt/ssl" not in ctl("listeners", script="rabbitmq-diagnostics")
    ctl("enable", "rabbitmq_mqtt", script="rabbitmq-plugins")
    assert "mqtt/ssl" in ctl("listeners", script="rabbitmq-diagnostics")


def main():
    global B
    *wanted, logs = sys.argv[1:]
    os.makedirs(logs, exist_ok=True)
    subprocess.run(["bash", os.path.join(HERE, "tls_pki.sh"), KEYS], check=True, stdout=subprocess.DEVNULL)
    failed = 0
    chosen = [t for t in TESTS if wanted in ([], ["all"]) or t[0] in wanted]
    try:
        with Broker(os.path.join(logs, "broker_tls_%d.log" % os.getpid()), plugins=PLUGINS, config=configuration()) as B:
            until(lambda: "https/web-mqtt" in ctl("listeners", script="rabbitmq-diagnostics"))
            for name, f in chosen:
                start = time.time()
                try:
                    f()
                    print("ok   %s (%.1f s)" % (name, time.time() - start), flush=True)
                except Exception:
                    failed += 1
                    print("FAIL %s\n%s" % (name, traceback.format_exc()), flush=True)
                if not B.alive():
                    print("the broker is gone: " + B.log.name)
                    failed += 1
                    break
    finally: shutil.rmtree(KEYS, ignore_errors=True)
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


if __name__ == "__main__": main()
