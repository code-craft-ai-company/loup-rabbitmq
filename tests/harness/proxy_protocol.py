#!/usr/bin/env python3
"""The PROXY protocol at every listener, after upstream's proxy_protocol_SUITE of each plugin, and `tcp_listen_options`.
python tests/harness/proxy_protocol.py [test[,test]|all] [log dir]. Needs `pip install pika` and `openssl`."""
import ctypes, json, os, shutil, socket, ssl, struct, subprocess, sys, tempfile, threading, time, traceback, urllib.request
import pika
from pika.exceptions import AMQPError
from broker import Broker
from mqtt_client import Mqtt
from ports import free_port
from stomp_client import Stomp, WebStomp
from stream_client import StreamClient

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = None
SIGNATURE = b"\r\n\r\n\0\r\nQUIT\n"
V1 = b"PROXY TCP4 192.168.1.1 192.168.1.2 80 81\r\n"
SEEN = "192.168.1.1:80 -> 192.168.1.2:81"


def v2(source, port, to, to_port, extra=b"", command=1):
    body = socket.inet_aton(source) + socket.inet_aton(to) + struct.pack(">HH", port, to_port) + extra
    return SIGNATURE + bytes([0x20 | command, 0x11]) + struct.pack(">H", len(body)) + body


def tlv(kind, value): return bytes([kind]) + struct.pack(">H", len(value)) + value


class Balancer:
    """Passes connections on, with a header before what the client says."""
    def __init__(self, port, header, host="127.0.0.1"):
        self.to, self.header = (host, port), header
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try: c, _ = self.server.accept()
            except OSError: return
            s = socket.create_connection(self.to, source_address=(self.to[0], 0))
            if self.header: s.sendall(self.header)
            for a, b in (c, s), (s, c): threading.Thread(target=self.pass_on, args=(a, b), daemon=True).start()

    def pass_on(self, a, b):
        try:
            while True:
                x = a.recv(65536)
                if not x: break
                b.sendall(x)
            b.shutdown(socket.SHUT_WR)
        except OSError: pass


def broker(name, config, plugins=()):
    return Broker(os.path.join(LOGS, "proxy-%s.log" % name), config=config, plugins=plugins)


def ctl(b, *args, script="rabbitmqctl"):
    got, out, err = b.tool(*args, script=script)
    assert got == 0, (args, got, out, err)
    return out


def rows(b, *args, **kw):
    return [l.split("\t") for l in ctl(b, "-q", *args, "--no-table-headers", "--formatter", "table", **kw).splitlines() if l]


def connections(b):
    """What the management API calls them."""
    r = urllib.request.Request("http://127.0.0.1:%d/api/connections" % b.management_port)
    r.add_header("authorization", "Basic Z3Vlc3Q6Z3Vlc3Q=")
    with urllib.request.urlopen(r) as a: return [c["name"] for c in json.load(a)]


def until(f, seconds=10):
    end = time.time() + seconds
    while True:
        x = f()
        if x or time.time() > end: return x
        time.sleep(0.1)


def pika_at(port, tls=None):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port, ssl_options=tls, blocked_connection_timeout=5,
                                                             socket_timeout=5, connection_attempts=1))


def outside():
    """An address of this machine that is not a loopback one, or None."""
    try: a = socket.gethostbyname(socket.gethostname())
    except OSError: a = "127.0.0.1"
    if a.startswith("127."):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("192.0.2.1", 9))
            a = s.getsockname()[0]
        except OSError: return None
        finally: s.close()
    return None if a.startswith("127.") else a


def raw(b, header, host="127.0.0.1"):
    """How a connection that begins with this header is called; None if it was closed."""
    s = socket.create_connection((host, b.port), 5, source_address=(host, 0))
    s.settimeout(6)
    own = s.getsockname()
    try:
        s.sendall(header + b"AMQP\0\0\x09\x01")
        if not s.recv(1): return None, own
        return until(lambda: rows(b, "list_connections", "name"))[0][0], own
    except ConnectionError:
        return None, own
    finally:
        s.close()
        assert until(lambda: not rows(b, "list_connections", "name"))


def logged(b):
    with open(b.log.name) as f: return f.read()


def test_amqp():
    b = broker("amqp", "proxy_protocol = true\nloopback_users = none\nlog.console.level = debug\n")
    try:
        assert raw(b, V1)[0] == SEEN
        name, own = raw(b, SIGNATURE + b"\x20\0\0\0")
        assert name == "127.0.0.1:%d -> 127.0.0.1:%d" % (own[1], b.port), name
        assert raw(b, b"PROXY UNKNOWN\r\n")[0].startswith("127.0.0.1:")
        assert raw(b, v2("10.1.2.3", 4000, "10.1.2.4", 5672))[0] == "10.1.2.3:4000 -> 10.1.2.4:5672"
        assert raw(b, v2("10.1.2.3", 4000, "10.1.2.4", 5672, tlv(4, bytes(3000))))[0] == "10.1.2.3:4000 -> 10.1.2.4:5672"
        assert raw(b, b"PROXY TCP6 2001:db8::1 2001:db8::2 80 81\r\n")[0] == "[2001:db8::1]:80 -> [2001:db8::2]:81"
        # none, a wrong one, and one that never comes
        assert raw(b, b"")[0] is None
        assert "error when receiving proxy header: 'The PROXY protocol header signature was not recognized. (PP 2.1, PP 2.2)'" in logged(b)
        assert raw(b, b"PROXY TCP4 1.2.3 1.2.3.4 1 1\r\n")[0] is None
        s = socket.create_connection(("127.0.0.1", b.port), 5)
        s.settimeout(8)
        at = time.time()
        s.sendall(b"PROXY TC")
        assert s.recv(1) == b"" and 2.5 < time.time() - at < 5, time.time() - at
        # both protocols, and the facts
        way = Balancer(b.port, V1)
        c = pika_at(way.port)
        got = rows(b, "list_connections", "peer_host", "peer_port", "host", "port", "ssl")
        assert got == [["192.168.1.1", "80", "192.168.1.2", "81", "false"]], got
        c.close()
    finally: b.stop()


def refused(port):
    try: pika_at(port).close()
    except AMQPError: return True
    return False


def test_loopback_users():
    b = broker("loopback", "proxy_protocol = true\n")
    try:
        # guest may only come from this machine: a proxy on it that names a client on it may
        local = b"PROXY TCP4 127.0.0.1 127.0.0.1 40000 5672\r\n"
        assert not refused(Balancer(b.port, local).port)
        assert refused(Balancer(b.port, V1).port)
        here = outside()
        if not here: return
        # and one elsewhere cannot make itself local
        assert refused(Balancer(b.port, local, here).port)
        name, own = raw(b, b"PROXY TCP4 127.0.0.1 " + here.encode() + b" 80 81\r\n", here)
        assert name == "%s:%d -> %s:%d" % (here, own[1], here, b.port), name
    finally: b.stop()


def test_tls():
    keys = tempfile.mkdtemp(prefix="loup-proxy-")
    b = None
    try:
        subprocess.run(["bash", os.path.join(HERE, "tls_pki.sh"), keys], check=True, capture_output=True)
        port = free_port()
        files = "".join("ssl_options.%s = %s\n" % (k, os.path.join(keys, f)) for k, f in
                        (("cacertfile", "ca.pem"), ("certfile", "s_rsa.crt"), ("keyfile", "s_rsa.key")))
        b = broker("tls", "proxy_protocol = true\nloopback_users = none\nlisteners.ssl.1 = %d\n%s" % (port, files))
        context = ssl.create_default_context(cafile=os.path.join(keys, "ca.pem"))
        context.check_hostname = False
        c = pika_at(Balancer(port, V1).port, pika.SSLOptions(context))
        assert rows(b, "list_connections", "name", "ssl", "ssl_protocol") == [[SEEN, "true", "tlsv1.3"]]
        c.close()
        # TLS that ended at the proxy
        def facts(version, cipher):
            extra = tlv(0x20, b"\x01\0\0\0\0" + tlv(0x21, version) + tlv(0x23, cipher))
            c = pika_at(Balancer(b.port, v2("10.1.2.3", 1, "10.1.2.4", 2, extra)).port)
            try: return rows(b, "list_connections", "ssl", "ssl_protocol", "ssl_key_exchange", "ssl_cipher", "ssl_hash")[0]
            finally:
                c.close()
                assert until(lambda: not rows(b, "list_connections", "name"))
        assert facts(b"TLSv1.2", b"ECDHE-RSA-AES128-GCM-SHA256") == ["true", "tlsv1.2", "ecdhe_rsa", "aes_128_gcm", "aead"]
        assert facts(b"TLSv1.3", b"TLS_AES_256_GCM_SHA384") == ["true", "tlsv1.3", "any", "aes_256_gcm", "aead"]
        assert facts(b"TLSv1.2", b"AES128-SHA")[1:] == ["tlsv1.2", "rsa", "aes_128_cbc", "sha"]
        assert facts(b"TLSv1.2", b"what")[0] == "false"
    finally:
        if b: b.stop()
        shutil.rmtree(keys, ignore_errors=True)


def test_plugins():
    ports = {n: free_port() for n in ("mqtt", "stomp", "web_mqtt", "web_stomp")}
    b = broker("plugins", "loopback_users = none\nmqtt.listeners.tcp.1 = 127.0.0.1:%(mqtt)d\nstomp.listeners.tcp.1 = 127.0.0.1:%(stomp)d\n"
               "web_mqtt.tcp.listener = 127.0.0.1:%(web_mqtt)d\nweb_stomp.tcp.listener = 127.0.0.1:%(web_stomp)d\n"
               "mqtt.proxy_protocol = true\nstomp.proxy_protocol = true\nweb_mqtt.proxy_protocol = true\n"
               "web_stomp.proxy_protocol = true\n" % ports,
               ["rabbitmq_mqtt", "rabbitmq_stomp", "rabbitmq_web_mqtt", "rabbitmq_web_stomp", "rabbitmq_management"])
    try:
        def name(command): return [r[0] for r in until(lambda: rows(b, command, "conn_name"))]
        m = Mqtt(Balancer(ports["mqtt"], V1).port, "one")
        assert name("list_mqtt_connections") == [SEEN]
        m.disconnect()
        assert until(lambda: not rows(b, "list_mqtt_connections", "conn_name"))
        m = Mqtt(Balancer(ports["web_mqtt"], V1).port, "two", web=True)
        assert name("list_web_mqtt_connections") == [SEEN]
        m.disconnect()
        s = Stomp(Balancer(ports["stomp"], V1).port)
        assert name("list_stomp_connections") == [SEEN]
        s.close()
        assert until(lambda: not rows(b, "list_stomp_connections", "conn_name"))
        s = WebStomp(Balancer(ports["web_stomp"], V1).port)
        assert until(lambda: connections(b)) == [SEEN]
        # without a header
        for p in ports.values():
            c = socket.create_connection(("127.0.0.1", p), 5)
            c.settimeout(5)
            c.sendall(b"GET /ws HTTP/1.1\r\nhost: x\r\n\r\n")
            try: assert c.recv(10) == b""
            except ConnectionResetError: pass
        # AMQP has none here
        pika_at(b.port).close()
    finally: b.stop()


def test_stream():
    b = Broker(os.path.join(LOGS, "proxy-stream.log"), config="loopback_users = none\n", plugins=["rabbitmq_stream"], start=False)
    try:
        with open(os.path.join(b.home, "advanced.config"), "w") as f: f.write("[{rabbitmq_stream, [{proxy_protocol, true}]}].\n")
        b.start()
        way = Balancer(b.stream_port, V1)
        c = StreamClient(way.port)
        got = until(lambda: rows(b, "list_stream_connections", "conn_name", script="rabbitmq-streams"))
        assert got == [[SEEN]], got
        c.s.close()
    finally: b.stop()


def sockets(b, port):
    """Copies of the broker's sockets that have this port."""
    libc = ctypes.CDLL(None, use_errno=True)
    process = os.pidfd_open(b.process.pid)
    out = []
    for fd in os.listdir("/proc/%d/fd" % b.process.pid):
        try:
            if not os.readlink("/proc/%d/fd/%s" % (b.process.pid, fd)).startswith("socket:"): continue
        except OSError: continue
        n = libc.syscall(438, process, int(fd), 0)  # (pidfd_getfd)
        assert n >= 0, os.strerror(ctypes.get_errno())
        s = socket.socket(fileno=n)
        if s.family == socket.AF_INET and s.type == socket.SOCK_STREAM and s.getsockname()[1] == port: out.append(s)
    os.close(process)
    return out


def test_listen_options():
    port = free_port()
    options = ("backlog = 7\nnodelay = false\nkeepalive = true\nrecbuf = 20000\nsndbuf = 30000\ntos = 16\npriority = 3\n"
               "linger.on = true\nlinger.timeout = 0\n")
    b = broker("options", "".join("%stcp_listen_options.%s\n" % (p, l) for p in ("", "stomp.") for l in options.splitlines())
               + "stomp.listeners.tcp.1 = 127.0.0.1:%d\ntcp_listen_options.high_watermark = 1\n" % port, ["rabbitmq_stomp"])
    level = socket.SOL_SOCKET
    try:
        assert "tcp_listen_options.high_watermark has no meaning for loup-rabbitmq and does nothing" in logged(b)
        for p in b.port, port:
            s, = sockets(b, p)
            assert struct.unpack_from("I", s.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 104), 28)[0] == 7
        c = pika_at(b.port)
        both = sockets(b, b.port)
        assert len(both) == 2
        for s in both:
            for name, value in ((socket.SO_KEEPALIVE, 1), (socket.SO_RCVBUF, 40000), (socket.SO_SNDBUF, 60000), (socket.SO_PRIORITY, 3)):
                assert s.getsockopt(level, name) == value, (name, s.getsockopt(level, name))
            assert struct.unpack("ii", s.getsockopt(level, socket.SO_LINGER, 8)) == (1, 0)
            assert s.getsockopt(socket.IPPROTO_IP, socket.IP_TOS) == 16
            assert s.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY) == 0
            s.close()
        c.close()
    finally: b.stop()
    b = broker("usual", "")
    try:
        c = pika_at(b.port)
        for s in sockets(b, b.port):
            listens = s.getsockopt(level, socket.SO_ACCEPTCONN)
            assert listens or s.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
            assert not s.getsockopt(level, socket.SO_KEEPALIVE)
        c.close()
    finally: b.stop()


def test_send_timeout():
    b = broker("timeout", "tcp_listen_options.send_timeout = 2000\ntcp_listen_options.sndbuf = 10000\n")
    try:
        c = pika_at(b.port)
        ch = c.channel()
        ch.queue_declare("q", durable=True)
        for _ in range(40): ch.basic_publish("", "q", bytes(100000))
        slow = pika_at(b.port)
        name = [r[0] for r in rows(b, "list_connections", "name")]
        assert len(name) == 2
        slow.channel().basic_consume("q", lambda *_: None)
        # (from here on it reads nothing)
        assert until(lambda: len(rows(b, "list_connections", "name")) == 1, 15)
        assert "took nothing for 2000 ms (send_timeout)" in logged(b)
        assert until(lambda: ch.queue_declare("q", passive=True).method.message_count == 40)
        # those that are idle stay
        time.sleep(3)
        c.process_data_events()
        assert len(rows(b, "list_connections", "name")) == 1
    finally: b.stop()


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
