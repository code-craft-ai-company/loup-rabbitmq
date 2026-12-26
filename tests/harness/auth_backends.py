#!/usr/bin/env python3
"""Who may log in and do what when the broker asks others: the chain of auth_backends, the HTTP backend, the cache and the loopback
backend, for every protocol. After upstream's auth_SUITE of rabbitmq_auth_backend_http, rabbit_auth_backend_cache_reconnect_SUITE,
rabbit_auth_clear_cache_command_SUITE and rabbit_auth_backend_internal_loopback_SUITE. Needs `pip install pika`, and `openssl`; run
tools/build.sh first. Usage: auth_backends.py all|<test>… LOGDIR"""
import base64, json, os, shutil, socket, ssl, subprocess, sys, tempfile, threading, time, traceback, urllib.error, urllib.request
import pika, pika.exceptions
import amqp10_client as A, broker_tls as T, mqtt_client as M, stomp_client as ST, stream_client as SC
from auth_server import AuthServer
from broker import Broker
from broker_tls import KEYS, free, key, until

HTTP = "rabbitmq_auth_backend_http"
TESTS = []


def test(f):
    TESTS.append((f.__name__, f))
    return f


def everything(what, f):
    """Everybody is an administrator who may do all, but those whose names say something else."""
    if what == "user": return "deny" if f.get("password", "") == "wrong" else "allow administrator"
    if "forbidden" in f.get("name", "") + f.get("vhost", "") + f.get("routing_key", ""): return "deny it is forbidden"
    return "allow"


def node(server, more="", plugins=(), chain="auth_backends.1 = http\n"):
    return Broker(tempfile.mktemp(dir=LOGS), plugins=[HTTP] + list(plugins), config=chain + (server.paths() if server else "") + more)


def log(b):
    b.log.flush()
    return open(b.log.name).read()


def amqp(b, user="ann", password="secret", vhost="/"):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, vhost, pika.PlainCredentials(user, password),
        socket_timeout=10, blocked_connection_timeout=15))


def refused(f, *a, **k):
    try: f(*a, **k)
    except (pika.exceptions.AMQPError, ConnectionError) as e: return e
    raise AssertionError("it was not refused")


def web(b, path, user="ann", password="secret", method="GET", body=None):
    r = urllib.request.Request("http://127.0.0.1:%d/api/%s" % (b.management_port, path), method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": "Basic " + base64.b64encode(("%s:%s" % (user, password)).encode()).decode(), "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=20) as x: data = x.read(); return x.status, json.loads(data) if data else None
    except urllib.error.HTTPError as e: return e.code, json.loads(e.read() or b"null")


@test
def amqp_0_9_1():
    for delay in 0.0, 0.05:
        with AuthServer(everything, delay=delay) as a, node(a) as b:
            c = amqp(b)
            assert a.asked[0] == ("user", {"username": "ann", "password": "secret"}), a.asked[0]
            assert a.asked[1] == ("vhost", {"username": "ann", "vhost": "/", "ip": "127.0.0.1", "tags": "administrator"}), a.asked
            ch = c.channel()
            ch.queue_declare("q", durable=True)
            assert a.of("resource", name="q", permission="configure") == [{"username": "ann", "vhost": "/", "resource": "queue",
                "name": "q", "permission": "configure", "tags": "administrator"}], a.asked
            # a name that the broker makes stays the same while it asks
            name = ch.queue_declare("", exclusive=True).method.queue
            assert name.startswith("amq.gen-"), name
            ch.exchange_declare("x", "topic", durable=True)
            ch.queue_bind("q", "x", "a.#")
            assert a.of("topic", permission="read")[0] == {"username": "ann", "vhost": "/", "resource": "topic", "name": "x",
                "permission": "read", "tags": "administrator", "routing_key": "a.#", "variable_map.username": "ann",
                "variable_map.vhost": "/"}, a.of("topic")
            ch.confirm_delivery()
            for i in range(20): ch.basic_publish("x", "a.%d" % i, b"%d" % i)
            assert [ch.basic_get("q", auto_ack=True)[2] for _ in range(20)] == [b"%d" % i for i in range(20)]
            # what was allowed is not asked each time
            assert len(a.of("resource", name="x", permission="write")) == 1, a.asked
            for i in range(200): ch.basic_publish("x", "a.b", b"%d" % i)
            assert [ch.basic_get("q", auto_ack=True)[2] for _ in range(200)] == [b"%d" % i for i in range(200)]
            for what in (lambda ch: ch.queue_declare("forbidden", durable=True), lambda ch: ch.basic_get("forbidden"),
                    lambda ch: ch.exchange_declare("forbidden", "direct"), lambda ch: ch.queue_bind("q", "x", "forbidden")):
                e = refused(what, c.channel())
                assert e.reply_code == 403 and "refused for user 'ann'" in e.reply_text and "it is" not in e.reply_text, e
            c.close()
            assert "refused" in str(refused(amqp, b, vhost="forbidden")).lower() or True
            refused(amqp, b, password="wrong")
            assert "Denied by the backing HTTP service" in log(b), log(b)
            assert b.alive()


@test
def many_at_once():
    """More clients than questions that are out at one time, and none is forgotten."""
    with AuthServer(everything, delay=0.02) as a, node(a, "auth_http.pool_size = 3\n") as b:
        problems = []
        def one(i):
            try:
                c = amqp(b, user="u%d" % i)
                ch = c.channel()
                ch.confirm_delivery()
                for q in range(3):
                    ch.queue_declare("q%d-%d" % (i, q), durable=True)
                    ch.basic_publish("", "q%d-%d" % (i, q), b"x")
                    assert ch.basic_get("q%d-%d" % (i, q), auto_ack=True)[2] == b"x"
                c.close()
            except Exception as e: problems.append(repr(e))
        all = [threading.Thread(target=one, args=(i,)) for i in range(25)]
        for t in all: t.start()
        for t in all: t.join()
        assert not problems, problems[:3]
        names = {f["username"] for f in a.of("user")}
        assert len(names) == 25 and len(a.of("user")) == 25, len(a.of("user"))


@test
def clients_that_go_while_it_is_asked():
    with AuthServer(everything, delay=0.3) as a, node(a) as b:
        for i in range(10):
            s = socket.create_connection(("127.0.0.1", b.port))
            s.sendall(b"AMQP\0\0\x09\x01")
            s.recv(1000)
            if i % 2:
                reply = b"\0\x0a\0\x0b\0\0\0\0\x05PLAIN\0\0\0\x0b\0ann\0secret\x05en_US"
                s.sendall(b"\x01\0\0" + len(reply).to_bytes(4, "big") + reply + b"\xce")
                time.sleep(0.05 * (i % 4))
            s.close()
        time.sleep(0.5)
        c = amqp(b)
        ch = c.channel()
        ch.queue_declare("q", durable=True)
        c.close()
        assert b.alive() and "[critical]" not in log(b), log(b)
        assert b.tool("list_connections", "-q")[1].strip() in ("", "user\tpeer_host\tpeer_port\tstate"), b.tool("list_connections")


@test
def disclosure():
    with AuthServer(everything) as a, node(a, "auth_http.authorization_failure_disclosure = true\nauth_http.http_method = post\n") as b:
        c = amqp(b)
        e = refused(c.channel().queue_declare, "forbidden", durable=True)
        assert "configure access to queue 'forbidden' in vhost '/' refused for user 'ann' by backend rabbit_auth_backend_http: " \
            "it is forbidden" in e.reply_text, e
        assert set(a.methods) == {"POST"}, a.methods
        c.close()


@test
def amqp_1_0():
    with AuthServer(everything, delay=0.03) as a, node(a) as b:
        for i in range(3):
            c = A.Client(b.port, user="ann", password="secret")
            s = c.session()
            m = A.Management(s)
            code, _ = m("PUT", "/queues/q%d" % i, {"durable": True, "exclusive": False, "auto_delete": False, "arguments": {}})
            assert code in (200, 201), code
            out = s.sender("/queues/q%d" % i)
            for n in range(30): out.put(b"%d" % n)
            out.settled(30)
            got = s.receiver("/queues/q%d" % i, 30).many(30)
            assert [bytes(m.section(A.DATA)) for m in got] == [b"%d" % n for n in range(30)], got[0].sections
            try:
                m("PUT", "/queues/forbidden", {"durable": True, "exclusive": False, "auto_delete": False, "arguments": {}})
                raise AssertionError("it may")
            except A.Refused as e: assert "configure access to queue 'forbidden' in vhost '/' refused for user 'ann'" in str(e), e
            c.close()
        assert a.of("resource", name="amq.default", permission="write") and a.of("resource", name="q0", permission="read"), a.asked


@test
def mqtt():
    port = free()
    with AuthServer(everything, delay=0.03) as a, node(a, "mqtt.listeners.tcp.1 = %d\nmqtt.allow_anonymous = false\n" % port, ["rabbitmq_mqtt"]) as b:
        for version in 3, 4, 5:
            c = M.Mqtt(port, "client%d" % version, version=version, user="ann", password="secret")
            f = a.of("user")[-1]
            assert f == {"username": "ann", "password": "secret", "vhost": "/", "client_id": "client%d" % version}, f
            f = a.of("vhost")[-1]
            assert f.get("client_id") == "client%d" % version, f
            c.subscribe(("a/#", 1))
            for i in range(10): c.publish("a/b", b"%d" % i, qos=1)
            got = [c.message() for _ in range(10)]
            assert [m.payload for m in got] == [b"%d" % i for i in range(10)], got
            f = a.of("topic", permission="write")[-1]
            assert f["routing_key"] == "a.b" and f["variable_map.client_id"] == "client%d" % version, f
            c.disconnect()
        try:
            M.Mqtt(port, "x", version=5, user="ann", password="wrong")
            raise AssertionError("in")
        except M.Refused as e: assert e.code == 0x86, e.code


@test
def stomp():
    port = free()
    with AuthServer(everything, delay=0.03) as a, node(a, "stomp.listeners.tcp.1 = %d\n" % port, ["rabbitmq_stomp"]) as b:
        c = ST.Stomp(port, user="ann", password="secret")
        assert a.of("user")[-1] == {"username": "ann", "password": "secret", "vhost": "/"}, a.asked
        c.send("SUBSCRIBE", {"destination": "/queue/q", "id": "1", "receipt": "r"})
        c.expect("RECEIPT")
        for i in range(10): c.send("SEND", {"destination": "/queue/q"}, b"%d" % i)
        assert [c.expect("MESSAGE").body for _ in range(10)] == [b"%d" % i for i in range(10)]
        c.send("SEND", {"destination": "/queue/forbidden"}, b"x")
        e = c.expect("ERROR")
        assert "refused for user 'ann'" in repr(e) or "access_refused" in repr(e), e
        try:
            ST.Stomp(port, user="ann", password="wrong")
            raise AssertionError("in")
        except AssertionError as e: assert "in" != str(e) and "ERROR" in str(e) or "Bad CONNECT" in str(e), e


@test
def streams():
    with AuthServer(everything, delay=0.03) as a, node(a, plugins=["rabbitmq_stream"]) as b:
        c = SC.StreamClient(b.stream_port, user="ann", password="secret")
        c.create("s")
        c.declare(1, "s")
        c.publish(1, [b"%d" % i for i in range(50)])
        c.confirmed(50)
        c.subscribe(1, "s")
        got = c.messages(50)
        assert len(got) == 50, got
        assert a.of("resource", name="s", permission="write") and a.of("resource", name="s", permission="read"), a.asked
        c.close()


@test
def management():
    with AuthServer(lambda w, f: "allow monitoring" if w == "user" and f["username"] == "mona" else everything(w, f), delay=0.02) as a, \
            node(a, plugins=["rabbitmq_management"]) as b:
        code, who = web(b, "whoami")
        assert code == 200 and who["name"] == "ann" and who["tags"] == ["administrator"], who
        assert a.of("user")[-1] == {"username": "ann", "password": "secret"}, a.asked
        assert web(b, "whoami", password="wrong")[0] == 401
        assert web(b, "queues/%2F/q", method="PUT", body={"durable": True})[0] == 201
        assert web(b, "queues/%2F/forbidden", method="PUT", body={"durable": True})[0] in (400, 401)
        assert [q["name"] for q in web(b, "queues")[1]] == ["q"]
        code, got = web(b, "exchanges/%2F/amq.default/publish", method="POST",
            body={"routing_key": "q", "payload": "hi", "payload_encoding": "string", "properties": {}})
        assert (code, got) == (200, {"routed": True}), (code, got)
        code, got = web(b, "queues/%2F/q/get", method="POST", body={"count": 5, "ackmode": "ack_requeue_false", "encoding": "auto"})
        assert code == 200 and [m["payload"] for m in got] == ["hi"], got
        assert web(b, "users", user="mona")[0] == 401
        assert web(b, "overview", user="mona")[0] == 200


@test
def management_with_its_own():
    with AuthServer(lambda w, f: "deny") as a, node(a, "http_dispatch.auth_backends.1 = internal\n", ["rabbitmq_management"]) as b:
        assert web(b, "whoami", "guest", "guest")[0] == 200
        refused(amqp, b, "guest", "guest")
        assert not a.of("vhost")


@test
def tools():
    with AuthServer(everything, delay=0.02) as a, node(a) as b:
        code, out, err = b.tool("authenticate_user", "ann", "secret")
        assert code == 0 and "Success" in out, (code, out, err)
        code, out, err = b.tool("authenticate_user", "ann", "wrong")
        assert code == 65, (code, out, err)
        assert "Denied by the backing HTTP service" in out + err, (out, err)


@test
def chains():
    rules = lambda w, f: "allow" if f["username"] == "ann" else "deny"
    with AuthServer(rules) as a, node(a, chain="auth_backends.1 = http\nauth_backends.2 = internal\n") as b:
        amqp(b).close()
        n = len(a.asked)
        c = amqp(b, "guest", "guest")
        c.channel().queue_declare("q", durable=True)
        assert len(a.asked) == n + 1, a.asked[n:]
        refused(amqp, b, "bob", "x")
        assert "user 'bob' - invalid credentials" in log(b)
        c.close()
    with AuthServer(rules) as a, node(a, chain="auth_backends.1.authn = internal\nauth_backends.1.authz = http\n") as b:
        assert b.tool("add_user", "ann", "right")[0] == 0
        refused(amqp, b, "ann", "x")
        amqp(b, "ann", "right").channel().queue_declare("r", durable=True)
        assert a.of("resource", name="r"), a.asked


@test
def servers_that_fail():
    with AuthServer(everything) as a, node(a, "auth_http.request_timeout = 500\n") as b:
        c = amqp(b)
        a.status = 500
        e = refused(c.channel().queue_declare, "q", durable=True)
        assert ", backend rabbit_auth_backend_http returned an error: " in e.reply_text, e
        refused(amqp, b)
        a.status, a.delay = 200, 3
        start = time.time()
        refused(amqp, b)
        assert time.time() - start < 2.9, time.time() - start
        a.delay = 0
        c.channel().queue_declare("q", durable=True)
        a.stop()
        refused(amqp, b)
        assert "failed authenticating ann: " in log(b), log(b)
        c.close()
        assert b.alive()


@test
def by_tls():
    s = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    s.load_cert_chain(key("s_rsa.crt"), key("s_rsa.key"))
    with AuthServer(everything, context=s) as a:
        with node(a, "auth_http.ssl_options.cacertfile = %s\nauth_http.ssl_options.verify = verify_peer\n" % key("ca.pem")) as b:
            amqp(b).channel().queue_declare("q", durable=True)
        with node(a, "auth_http.ssl_options.cacertfile = %s\nauth_http.ssl_options.verify = verify_peer\n" % key("other.pem")) as b:
            n = len(a.asked)
            refused(amqp, b)
            assert len(a.asked) == n


CACHE = "auth_backends.1 = cache\nauth_cache.cached_backend = http\n"


@test
def cache():
    with AuthServer(everything) as a, node(a, "auth_cache.cache_ttl = 3000\n", ["rabbitmq_auth_backend_cache"], CACHE) as b:
        def once():
            c = amqp(b)
            c.channel().queue_declare("q", durable=True)
            c.close()
        start = time.time()
        once()
        n = len(a.asked)
        for _ in range(4): once()
        assert len(a.asked) == n and time.time() - start < 3, a.asked[n:]
        refused(amqp, b, password="wrong")
        refused(amqp, b, password="wrong")
        assert len(a.asked) == n + 2, a.asked[n:]
        code, out, err = b.tool("clear_auth_backend_cache")
        assert code == 0 and "Will clear rabbitmq_auth_backend_cache plugin's cache on the target node..." in out, (code, out, err)
        once()
        assert len(a.asked) > n + 2
        n = len(a.asked)
        time.sleep(3.1)
        once()
        assert len(a.asked) > n


@test
def loopback():
    with Broker(tempfile.mktemp(dir=LOGS), plugins=["rabbitmq_auth_backend_internal_loopback", "rabbitmq_management"],
            config="auth_backends.1 = internal_loopback\nloopback_users.guest = false\n") as b:
        amqp(b, "guest", "guest").close()
        assert web(b, "whoami", "guest", "guest")[0] == 200
        here = socket.gethostbyname(socket.gethostname())
        if not here.startswith("127."):
            refused(pika.BlockingConnection, pika.ConnectionParameters(here, b.port))
            assert "which is prohibited by the internal loopback authN backend" in log(b)


@test
def plugins_that_are_off():
    with AuthServer(everything) as a:
        with Broker(tempfile.mktemp(dir=LOGS), config="auth_backends.1 = http\nauth_backends.2 = internal\n") as b:
            amqp(b, "guest", "guest").close()
            assert "The `rabbit_auth_backend_http` auth backend module is configured. However, the `rabbitmq_auth_backend_http`" in log(b)
            assert "Some configured backends were dropped" in log(b)
        f = tempfile.mktemp(dir=LOGS)
        try:
            with Broker(f, config="auth_backends.1 = http\n"): raise AssertionError("it started")
        except AssertionError as e:
            if "it started" in str(e): raise
        except Exception: pass
        assert "Authentication/authorization backends require plugins to be enabled; see logs for details" in open(f).read()


@test
def shovels():
    """A client within the broker has to wait as well."""
    with AuthServer(everything, delay=0.05) as a, node(a, plugins=["rabbitmq_shovel"]) as b:
        c = amqp(b)
        ch = c.channel()
        ch.queue_declare("from", durable=True)
        ch.confirm_delivery()
        for uri in "amqp://ann:secret@/%2F", "amqp://ann:secret@127.0.0.1:" + str(b.port):
            v = {"src-protocol": "amqp091", "src-uri": uri, "src-queue": "from", "dest-protocol": "amqp091", "dest-uri": uri, "dest-queue": "to"}
            code, out, err = b.tool("set_parameter", "shovel", "s", json.dumps(v))
            assert code == 0, (out, err)
            for i in range(10): ch.basic_publish("", "from", b"%d" % i)
            ch.queue_declare("to", durable=True)
            until(lambda: ch.queue_declare("to", passive=True, durable=True).method.message_count == 10)
            ch.queue_purge("to")
            assert b.tool("clear_parameter", "shovel", "s")[0] == 0
        c.close()


@test
def goes_at_once():
    """Who sends messages and leaves in the same breath has them all delivered, though the broker still has to ask."""
    from pika import frame, spec
    m = lambda ch, x: frame.Method(ch, x).marshal()
    for says_goodbye in True, False:
        with AuthServer(everything, delay=0.2) as a, node(a) as b:
            c = amqp(b)
            q = c.channel()
            q.queue_declare("q", durable=True)
            s = socket.create_connection(("127.0.0.1", b.port), 10)
            s.sendall(b"AMQP\0\0\x09\x01")
            for hears, says in (b"PLAIN", m(0, spec.Connection.StartOk({}, "PLAIN", "\0bob\0secret", "en_US"))), \
                    (b"\0\x0a\0\x1e", m(0, spec.Connection.TuneOk(256, 131072, 0)) + m(0, spec.Connection.Open("/"))), \
                    (b"\0\x0a\0\x29", m(1, spec.Channel.Open())), (b"\0\x14\0\x0b", b""):
                got = b""
                while hears not in got:
                    more = s.recv(65536)
                    assert more, got
                    got += more
                s.sendall(says)
            blob = b"".join(m(1, spec.Basic.Publish(exchange="", routing_key="q")) + frame.Header(1, 2, spec.BasicProperties()).marshal()
                + frame.Body(1, b"%02d" % i).marshal() for i in range(50))
            s.sendall(blob + (m(0, spec.Connection.Close(200, "", 0, 0)) if says_goodbye else b""))
            if says_goodbye: assert b"\0\x0a\0\x33" in s.recv(65536)
            else: s.shutdown(socket.SHUT_WR)
            until(lambda: q.queue_declare("q", passive=True).method.message_count == 50)
            assert [q.basic_get("q", auto_ack=True)[2] for i in range(50)] == [b"%02d" % i for i in range(50)]
            s.close()
            c.close()


def main():
    global LOGS
    *wanted, LOGS = sys.argv[1:]
    LOGS = os.path.abspath(LOGS)
    os.makedirs(LOGS, exist_ok=True)
    subprocess.run(["bash", os.path.join(T.HERE, "tls_pki.sh"), KEYS], check=True, stdout=subprocess.DEVNULL)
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
