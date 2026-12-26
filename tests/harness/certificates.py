#!/usr/bin/env python3
"""Logins by certificate, after upstream's system_SUITE of rabbitmq_auth_mechanism_ssl and the cases about TLS of auth_SUITE of
rabbitmq_mqtt: EXTERNAL for AMQP 0-9-1, AMQP 1.0, the stream protocol and shovels, and what MQTT and STOMP have instead;
    and the trust store. Needs `pip install pika
python-qpid-proton`, and `openssl`; run tools/build.sh first. Usage: certificates.py all|<test>… LOGDIR"""
import http.server, json, os, re, shutil, socket, ssl, struct, subprocess, sys, tempfile, threading, time, traceback
import pika, pika.exceptions
import broker_tls as T
from broker import Broker
from broker_tls import KEYS, free, key, mqtt_packet, mqtt_string, options, read, until

PLUGINS = ["rabbitmq_auth_mechanism_ssl", "rabbitmq_mqtt", "rabbitmq_stomp", "rabbitmq_stream", "rabbitmq_shovel",
    "rabbitmq_web_mqtt"]
TESTS = []


def test(f):
    TESTS.append((f.__name__, f))
    return f


def certificate(name, subject, names):
    run = lambda *a: subprocess.run(a, check=True, capture_output=True, cwd=KEYS)
    run("openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", name + ".key")
    run("openssl", "req", "-new", "-key", name + ".key", "-subj", subject, "-out", name + ".csr")
    with open(key(name + ".ext"), "w") as f: f.write("extendedKeyUsage=clientAuth\n"
        + ("subjectAltName=%s\n" % names if names else ""))
    run("openssl", "x509", "-req", "-in", name + ".csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-days", "30",
        "-extfile", name + ".ext", "-out", name + ".crt")


class node:
    """A broker that takes certificates, and its ports."""
    def __init__(self, more="", verify="verify_peer", plugins=PLUGINS, external=True):
        self.ports = p = {k: free() for k in ("amqps", "mqtts", "stomps", "streams", "web", "mqtt", "stomp")}
        config = options("ssl_options", more="verify = %s\nfail_if_no_peer_cert = false" % verify) \
            + "listeners.ssl.1 = %(amqps)d\n" % p
        if "rabbitmq_mqtt" in plugins: config += "mqtt.listeners.ssl.1 = %(mqtts)d\nmqtt.listeners.tcp.1 = %(mqtt)d\n" % p
        if "rabbitmq_stomp" in plugins: config += "stomp.listeners.ssl.1 = %(stomps)d\nstomp.listeners.tcp.1 = %(stomp)d\n" % p
        if "rabbitmq_web_mqtt" in plugins:
            config += "web_mqtt.ssl.port = %d\nweb_mqtt.tcp.port = %d\n" % (p["web"], free())
            config += options("web_mqtt.ssl", more="verify = verify_peer\nfail_if_no_peer_cert = false")
        if "rabbitmq_stream" in plugins: config += "stream.listeners.ssl.1 = %(streams)d\nstream.listeners.tcp.1 = %%d\n" % p % free()
        if external: config += "auth_mechanisms.1 = PLAIN\nauth_mechanisms.2 = EXTERNAL\n"
        self.b = Broker(tempfile.mktemp(dir=LOGS), plugins=plugins, config=config + more)
        T.B = self.b

    def __enter__(self): return self
    def __exit__(self, *x): self.b.stop()

    def ctl(self, *a, code=0): return T.ctl(*a, code=code, of=self.b)
    def log(self): return T.log(self.b)

    def user(self, name, vhost="/"):
        self.ctl("add_user", name, "never used")
        self.ctl("set_permissions", "-p", vhost, name, ".*", ".*", ".*")

    def amqp(self, cert, vhost="/", port=None):
        how = pika.SSLOptions(T.context(cert=cert), "localhost")
        return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port or self.ports["amqps"], vhost,
            pika.credentials.ExternalCredentials(), ssl_options=how))

    def mqtt(self, cert, client=b"c", user=None, password=None, version=4):
        """The connection, or the code it is refused with."""
        s = T.dial(self.ports["mqtts"], cert=cert)
        return mqtt_on(s, client, user, password, version)


def mqtt_on(s, client, user=None, password=None, version=4):
    flags = 2 | (0x80 if user is not None else 0) | (0x40 if password is not None else 0)
    s.sendall(mqtt_packet(0x10, mqtt_string(b"MQTT") + bytes([version, flags]) + b"\x00\x3c" + mqtt_string(client)
        + (mqtt_string(user) if user is not None else b"") + (mqtt_string(password) if password is not None else b"")))
    s.settimeout(10)
    x = read(s, 4)
    assert x[:2] == b"\x20\x02", x
    if x[3] == 0: return s
    s.close()
    return x[3]


def refused(f, *a, **k):
    try: f(*a, **k)
    except (pika.exceptions.AMQPError, ssl.SSLError, ConnectionError) as e: return repr(e)
    raise AssertionError("it was let in")


def mechanisms(port, cert=None, tls=True):
    s = T.dial(port, cert=cert) if tls else socket.create_connection(("127.0.0.1", port))
    s.sendall(b"AMQP\0\0\x09\x01")
    data = read(s, 7)
    body = read(s, struct.unpack(">I", data[3:7])[0])
    s.close()
    n = struct.unpack(">I", body[6:10])[0]
    k = struct.unpack(">I", body[10 + n:14 + n])[0]
    return body[14 + n:14 + n + k].decode().split()


@test
def external():
    with node("ssl_cert_login_from = distinguished_name\n") as n:
        assert mechanisms(n.ports["amqps"]) == ["PLAIN", "EXTERNAL"], mechanisms(n.ports["amqps"])
        assert mechanisms(n.b.port, tls=False) == ["PLAIN"]
        refused(n.amqp, "c_rsa")
        until(lambda: "EXTERNAL login refused: user 'O=Loup,CN=c_rsa' - invalid credentials" in n.log())
        n.user("O=Loup,CN=c_rsa")
        c = n.amqp("c_rsa")
        ch = c.channel()
        q = ch.queue_declare("", exclusive=True).method.queue
        ch.basic_publish("", q, b"x", pika.BasicProperties(user_id="O=Loup,CN=c_rsa"))
        assert ch.basic_get(q, True)[2] == b"x"
        out = n.ctl("list_connections", "user", "auth_mechanism", "ssl", "peer_cert_subject", "--formatter", "json")
        assert json.loads(out[out.index("["):]) == [{"user": "O=Loup,CN=c_rsa", "auth_mechanism": "EXTERNAL", "ssl": True,
            "peer_cert_subject": "O=Loup,CN=c_rsa"}], out
        # nobody else
        refused(n.amqp, "c_p256")
        refused(n.amqp, None)
        until(lambda: "EXTERNAL login refused: connection peer presented no TLS (x.509) certificate" in n.log())
        n.ctl("clear_permissions", "O=Loup,CN=c_rsa")
        refused(n.amqp, "c_rsa")
        # without the plugin there is no such mechanism
        T.ctl("disable", "rabbitmq_auth_mechanism_ssl", script="rabbitmq-plugins")
        until(lambda: mechanisms(n.ports["amqps"]) == ["PLAIN"])


@test
def not_configured():
    with node("ssl_cert_login_from = common_name\n", external=False) as n:
        assert "EXTERNAL" not in mechanisms(n.ports["amqps"])
    with node() as n:
        n.user("c_rsa")
        refused(n.amqp, "c_rsa")
        until(lambda: "EXTERNAL login refused: no name found" in n.log())


@test
def unsafe():
    with node("ssl_cert_login_from = common_name\n", verify="verify_none") as n:
        n.user("c_rsa")
        refused(n.amqp, "c_rsa")


@test
def names():
    for more, name in [("common_name\n", "tester"), ("subject_alternative_name\nssl_cert_login_san_type = dns\n", "one.example"),
            ("subject_alternative_name\nssl_cert_login_san_index = 1\n", "two.example"),
            ("subject_alt_name\nssl_cert_login_san_type = email\n", "me@b.example"),
            ("subject_alternative_name\nssl_cert_login_san_type = uri\n", "urn:x:1")]:
        with node("ssl_cert_login_from = " + more, plugins=PLUGINS[:1]) as n:
            n.user(name)
            n.amqp("rich").close()
            refused(n.amqp, "c_rsa")


@test
def amqp10_and_streams():
    from proton import SSLDomain
    from proton.utils import BlockingConnection
    with node("ssl_cert_login_from = common_name\n") as n:
        n.user("c_rsa")
        d = SSLDomain(SSLDomain.MODE_CLIENT)
        d.set_trusted_ca_db(key("ca.pem"))
        d.set_credentials(key("c_rsa.crt"), key("c_rsa.key"), None)
        c = BlockingConnection("amqps://localhost:%d" % n.ports["amqps"], ssl_domain=d, timeout=10, allowed_mechs="EXTERNAL")
        out = n.ctl("list_connections", "user", "auth_mechanism")
        assert "c_rsa\tEXTERNAL" in out, out
        c.close()
        # the stream protocol: properties, the mechanisms, and EXTERNAL without a word more
        s = T.dial(n.ports["streams"], cert="c_rsa")
        s.settimeout(10)
        def ask(k, rest):
            body = struct.pack(">HHI", k, 1, 7) + rest
            s.sendall(struct.pack(">I", len(body)) + body)
            x = read(s, struct.unpack(">I", read(s, 4))[0])
            assert x[:2] == struct.pack(">H", 0x8000 | k), x
            return struct.unpack(">H", x[8:10])[0], x[10:]
        assert ask(0x11, struct.pack(">I", 0))[0] == 1
        code, x = ask(0x12, b"")
        assert code == 1 and b"EXTERNAL" in x, x
        code, x = ask(0x13, struct.pack(">H", 8) + b"EXTERNAL" + struct.pack(">i", 0))
        assert code == 1, (code, x)
        s.close()


@test
def shovel():
    with node("ssl_cert_login_from = common_name\n") as n:
        n.user("c_p256")
        uri = "%s://localhost:%d?cacertfile=%s&certfile=%s&keyfile=%s&verify=verify_peer&%s"
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", n.b.port))
        ch = c.channel()
        for q in "ab": ch.queue_declare(q, durable=True)
        for kind, how in ("amqp091", "auth_mechanism=external"), ("amqp10", "sasl=external"):
            at = uri % ("amqps", n.ports["amqps"], key("ca.pem"), key("c_p256.crt"), key("c_p256.key"), how)
            value = {"src-protocol": kind, "dest-protocol": kind, "src-uri": at, "dest-uri": at}
            value.update({"src-queue": "a", "dest-queue": "b"} if kind == "amqp091" else {"src-address": "/queues/a",
                "dest-address": "/queues/b"})
            n.ctl("set_parameter", "shovel", "s", json.dumps(value))
            ch.basic_publish("", "a", b"by certificate")
            assert until(lambda: ch.basic_get("b", True)[2]) == b"by certificate"
            assert "c_p256\tEXTERNAL" in n.ctl("list_connections", "user", "auth_mechanism")
            n.ctl("clear_parameter", "shovel", "s")
        c.close()


@test
def mqtt():
    with node("ssl_cert_login_from = common_name\nmqtt.ssl_cert_login = true\nmqtt.allow_anonymous = false\n") as n:
        assert n.mqtt("c_rsa") == 5 or n.mqtt("c_rsa") == 4
        n.user("c_rsa")
        s = n.mqtt("c_rsa")
        out = n.ctl("list_mqtt_connections", "user", "ssl_login_name", "ssl")
        assert "c_rsa\tc_rsa\ttrue" in out, out
        s.close()
        # words win over the certificate
        assert n.mqtt("c_rsa", user=b"guest", password=b"wrong") in (4, 5)
        s = n.mqtt("c_rsa", user=b"guest", password=b"guest")
        assert "guest\tc_rsa" in n.ctl("list_mqtt_connections", "user", "ssl_login_name")
        s.close()
        assert n.mqtt("c_rsa", user=b"c_rsa") in (4, 5)
        assert n.mqtt(None) in (4, 5)
        # its colon is no virtual host
        n.user("up:colon")
        n.mqtt("colon").close()
        # a virtual host for the certificate
        n.ctl("add_vhost", "own")
        n.ctl("add_vhost", "ports")
        n.ctl("set_global_parameter", "mqtt_default_vhosts", '{"c_rsa": "own"}')
        assert n.mqtt("c_rsa") in (4, 5)
        n.ctl("set_permissions", "-p", "own", "c_rsa", ".*", ".*", ".*")
        n.ctl("set_global_parameter", "mqtt_port_to_vhost_mapping", json.dumps({str(n.ports["mqtts"]): "ports"}))
        s = n.mqtt("c_rsa")
        assert "c_rsa\town" in n.ctl("list_mqtt_connections", "user", "vhost")
        s.close()
        n.ctl("set_global_parameter", "mqtt_default_vhosts", '{"c_rsa": "nowhere"}')
        assert n.mqtt("c_rsa") in (4, 5)
        n.ctl("set_global_parameter", "mqtt_default_vhosts", '{}')
        assert n.mqtt("c_rsa") in (4, 5)
        n.ctl("set_permissions", "-p", "ports", "c_rsa", ".*", ".*", ".*")
        n.mqtt("c_rsa").close()
    with node("ssl_cert_login_from = common_name\nmqtt.ssl_cert_login = false\nmqtt.allow_anonymous = false\n") as n:
        n.user("c_rsa")
        assert n.mqtt("c_rsa") in (4, 5)


@test
def mqtt_client_ids():
    for how, right in [("subject_alternative_name\nmqtt.ssl_cert_login_san_type = dns\n", b"one.example"),
            ("subject_alternative_name\nmqtt.ssl_cert_login_san_index = 1\n", b"two.example"),
            ("subject_alternative_name\nmqtt.ssl_cert_login_san_type = email\n", b"me@b.example"), ("distinguished_name\n",
                b"CN=tester")]:
        with node("ssl_cert_login_from = common_name\nmqtt.ssl_cert_login = true\nmqtt.ssl_cert_client_id_from = " + how,
                plugins=PLUGINS[:2]) as n:
            n.user("tester")
            n.mqtt("rich", client=right).close()
            assert n.mqtt("rich", client=b"somebody") == 2
            until(lambda: "client_id in the certificate" in n.log())


@test
def web_mqtt():
    with node("ssl_cert_login_from = common_name\nmqtt.ssl_cert_login = true\nmqtt.allow_anonymous = false\n") as n:
        n.user("c_rsa")
        T.dial, dial = lambda port: dial(port, cert="c_rsa"), T.dial
        try: s = T.websocket(n.ports["web"], "mqtt")
        finally: T.dial = dial
        T.ws_send(s, 2, mqtt_packet(0x10, mqtt_string(b"MQTT") + b"\x04\x02\x00\x3c" + mqtt_string(b"w")))
        assert T.ws_read(s) == b"\x20\x02\x00\x00"
        s.close()


def stomp(s, *headers):
    s.sendall(("CONNECT\naccept-version:1.2\nhost:/\n" + "".join(h + "\n" for h in headers) + "\n\0").encode())
    s.settimeout(10)
    return s.recv(4096).split(b"\n")[0]


@test
def stomp_logins():
    with node("ssl_cert_login_from = common_name\nstomp.ssl_cert_login = true\nstomp.default_user = guest\nstomp.default_pass = guest\n") as n:
        at = lambda cert: T.dial(n.ports["stomps"], cert=cert)
        assert stomp(at("c_rsa")) == b"ERROR"
        n.user("c_rsa")
        s = at("c_rsa")
        assert stomp(s) == b"CONNECTED"
        out = n.ctl("list_stomp_connections", "user", "auth_mechanism", "auth_login", "ssl")
        assert "c_rsa\tssl\tc_rsa\ttrue" in out, out
        s.close()
        s = at("c_rsa")
        assert stomp(s, "login:guest", "passcode:guest") == b"CONNECTED"
        assert "guest\tstomp_headers" in n.ctl("list_stomp_connections", "user", "auth_mechanism")
        s.close()
        # without a certificate it is the default user
        s = at(None)
        assert stomp(s) == b"CONNECTED"
        assert "guest\tconfig" in n.ctl("list_stomp_connections", "user", "auth_mechanism")
        s.close()
        assert stomp(at("c_rsa"), "login:c_rsa", "passcode:wrong") == b"ERROR"
    with node("ssl_cert_login_from = common_name\n") as n:
        n.user("c_rsa")
        assert stomp(T.dial(n.ports["stomps"], cert="c_rsa")) == b"ERROR"


# ---- the trust store, after upstream's system_SUITE of rabbitmq_trust_store

class listed(http.server.ThreadingHTTPServer):
    """A web server with certificates: `there` has their paths and what is there."""
    def __init__(self, tls=False):
        outer = self
        self.there, self.asked, self.isOld, self.raw = {}, [], False, None
        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, *a): pass
            def do_GET(self):
                outer.asked.append((self.path, dict(self.headers)))
                since = self.headers.get("If-Modified-Since")
                if self.path == "/store/list":
                    if since and outer.isOld: return self.say(304, b"")
                    ids = [{"id": k, "path": "/certs/" + k} for k in outer.there]
                    return self.say(200, outer.raw or json.dumps({"certificates": ids}).encode(), True)
                body = outer.there.get(self.path[len("/store/list/certs/"):]) if self.path.startswith("/store/list/certs/") else None
                self.say(200 if body else 404, body or b"none")
            def say(self, code, body, chunked=False):
                self.send_response(code)
                self.send_header("Last-Modified", "Mon, 21 Dec 2026 10:00:00 GMT")
                if chunked:
                    self.send_header("Transfer-Encoding", "chunked")
                    self.end_headers()
                    for i in range(0, len(body), 7): self.wfile.write(b"%x\r\n%s\r\n" % (len(body[i:i + 7]), body[i:i + 7]))
                    self.wfile.write(b"0\r\n\r\n")
                else:
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
        super().__init__(("127.0.0.1", 0), Handler)
        if tls:
            c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            c.load_cert_chain(key("s_rsa.crt"), key("s_rsa.key"))
            self.socket = c.wrap_socket(self.socket, server_side=True)
        threading.Thread(target=self.serve_forever, daemon=True).start()


def selfsigned(name):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key(name + ".key"), "-out", key(name
        + ".crt"),
        "-subj", "/O=self/CN=" + name, "-days", "30"], check=True, capture_output=True)


TRUST = PLUGINS + ["rabbitmq_trust_store"]


def passes(n, cert):
    how = pika.SSLOptions(T.context(cert=cert), "localhost")
    try: pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", n.ports["amqps"], ssl_options=how)).close()
    except (pika.exceptions.AMQPError, ssl.SSLError, ConnectionError): return False
    return True


def entries(n, tool="rabbitmqctl"):
    out = T.ctl("list_trust_store_certificates", "--formatter", "json", script=tool, of=n.b)
    return json.loads(out[out.index("["):])


@test
def trusted_files():
    for name in "alice", "bob": selfsigned(name)
    d = tempfile.mkdtemp(dir=LOGS)
    put = lambda c, name=None: shutil.copy(key(c + ".crt"), os.path.join(d, name or c + ".pem"))
    put("alice")
    put("c_p256")
    with open(os.path.join(d, "corrupt"), "w") as f: f.write("nonsense")
    with node("trust_store.providers.1 = file\ntrust_store.directory = %s\ntrust_store.refresh_interval = 1\n" % d,
        plugins=TRUST) as n:
        assert "Unable to load CA certificate corrupt with provider rabbit_trust_store_file_provider" in n.log()
        assert passes(n, "alice") and passes(n, "c_p256")
        # the authority of the listener is as good as ever, and nobody else is
        assert passes(n, "c_rsa")
        assert not passes(n, "bob")
        until(lambda: "Trust store: certificate is not whitelisted (subject: " in n.log())
        assert re.search(r"subject: [^,]*CN=bob[^)]*fingerprint: ([0-9A-F]{2}:){31}[0-9A-F]{2}, issuer: ", n.log()), n.log()
        have = {c["name"]: c for c in entries(n)}
        assert sorted(have) == ["alice.pem", "c_p256.pem"], have
        assert have["alice.pem"]["subject"] == "CN=alice,O=self" == have["alice.pem"]["issuer"]
        assert have["alice.pem"]["serial"][:2] == "0x"
        assert sorted(have["alice.pem"]) == ["issuer", "name", "serial", "subject", "validity"]
        serial = subprocess.run(["openssl", "x509", "-noout", "-serial", "-in", key("alice.crt")], capture_output=True,
            text=True).stdout
        assert int(have["alice.pem"]["serial"], 16) == int(serial.split("=")[1], 16)
        assert len(entries(n, "rabbitmq-diagnostics")) == 2
        # it follows the directory
        put("bob")
        until(lambda: passes(n, "bob"))
        os.remove(os.path.join(d, "alice.pem"))
        until(lambda: not passes(n, "alice"))
        # another certificate under the name of the first
        put("alice", "bob.pem")
        until(lambda: passes(n, "alice"))
        assert not passes(n, "bob")
        # the same one under two names
        put("alice", "other.pem")
        until(lambda: "loading certificate 'other.pem'" in n.log())
        os.remove(os.path.join(d, "bob.pem"))
        time.sleep(2.5)
        assert passes(n, "alice")


@test
def trusted_by_hand():
    selfsigned("carol")
    d = os.path.join(tempfile.mkdtemp(dir=LOGS), "made", "here")
    more = "trust_store.providers.1 = file\ntrust_store.directory = %s\ntrust_store.refresh_interval = 0\nssl_cert_login_from = common_name\n"
    with node(more % d, plugins=TRUST) as n:
        assert os.path.isdir(d)
        shutil.copy(key("carol.crt"), d)
        time.sleep(1.5)
        assert not passes(n, "carol")
        assert "Refreshing trust store certificates on node " in n.ctl("refresh_trust_store")
        assert passes(n, "carol")
        n.user("carol")
        n.amqp("carol").close()
        # with other protocols it is the same store
        assert n.mqtt("carol", user=b"guest", password=b"guest").close() is None
        T.ctl("disable", "rabbitmq_trust_store", script="rabbitmq-plugins")
        until(lambda: not passes(n, "carol"))


@test
def trusted_from_the_web():
    for name in "dora", "emil": selfsigned(name)
    for tls in False, True:
        with listed(tls) as web:
            pem = lambda c: open(key(c + ".crt"), "rb").read()
            web.there = {"1": pem("dora"), "2": b"nonsense"}
            more = "trust_store.providers.1 = http\ntrust_store.refresh_interval = 1\n"
            more += "trust_store.url = %s://localhost:%d/store/list\n" % ("https" if tls else "http", web.server_port)
            if tls: more += "trust_store.ssl_options.cacertfile = %s\n" % key("ca.pem")
            # (certificates are at the URL and their path, so that the list has to be there, too)
            with node(more, plugins=TRUST) as n:
                until(lambda: passes(n, "dora"))
                assert not passes(n, "emil")
                assert [c["name"] for c in entries(n)] == ['<<"1">>'], entries(n)
                assert "Unable to load CA certificate 2 with provider rabbit_trust_store_http_provider" in n.log()
                web.there = {"3": pem("emil")}
                until(lambda: passes(n, "emil"))
                assert not passes(n, "dora")
                web.isOld = True
                n.ctl("refresh_trust_store")
                assert web.asked[-1][1].get("If-Modified-Since") == "Mon, 21 Dec 2026 10:00:00 GMT", web.asked[-1]
                assert passes(n, "emil")
                # a server that is out of its mind changes nothing for good
                web.isOld, web.raw = False, b"{"
                until(lambda: "failed to decode an HTTP[S] response: JSON parser failed" in n.log())
                web.raw = None
                until(lambda: passes(n, "emil"))
                web.shutdown()
                web.server_close()
                until(lambda: "Trust store HTTP[S] provider request failed: " in n.log())
                assert passes(n, "emil")


def main():
    global LOGS
    *wanted, LOGS = sys.argv[1:]
    LOGS = os.path.abspath(LOGS)
    os.makedirs(LOGS, exist_ok=True)
    subprocess.run(["bash", os.path.join(T.HERE, "tls_pki.sh"), KEYS], check=True, stdout=subprocess.DEVNULL)
    certificate("rich", "/CN=tester", "DNS:one.example,DNS:two.example,email:me@b.example,URI:urn:x:1")
    certificate("colon", "/CN=up:colon", "")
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
    shutil.rmtree(KEYS, ignore_errors=True)
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


if __name__ == "__main__": main()
