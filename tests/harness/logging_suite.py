#!/usr/bin/env python3
"""The log: files that make way for new ones, formats, categories, the log exchange, and the tools that read it.
python tests/harness/logging_suite.py [test[,test]|all] [log dir]. Needs `pip install pika`."""
import gzip, json, os, re, socket, ssl, subprocess, sys, threading, time, traceback
import pika
from broker import ROOT, Broker

LOGS = None
LINE = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{6}\+00:00 \[(\w+)\] <\S+>(?: (.*))?$")


def broker(name, config, **kw):
    b = Broker(os.path.join(LOGS, "logging-%s.log" % name) if LOGS else None, config=config, start=False, **kw)
    b.log_file = os.path.join(b.data, "log", "rabbit@localhost.log")
    return b


def connect(b):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port))


def read(path):
    with open(path) as f:
        return f.read()


def diag(b, *args, code=0):
    got, out, err = b.tool(*args, script="rabbitmq-diagnostics")
    assert got == code, (args, got, out, err)
    return out if code == 0 else err


def until(what, seconds=5):
    end = time.time() + seconds
    while not what():
        assert time.time() < end, "still not so"
        time.sleep(0.05)


def test_a_file():
    b = broker("file", "log.console = false\nlog.connection.level = debug\n")
    b.start()
    try:
        connect(b).close()
        until(lambda: "AMQP connection" in read(b.log_file))
        for line in read(b.log_file).splitlines():
            assert LINE.match(line), line
        assert diag(b, "log_location", "-q") == b.log_file + "\n"
        assert json.loads(diag(b, "log_location", "--formatter", "json"))["paths"] == [b.log_file]
        assert b.log_file in diag(b, "status")
        all_ = read(b.log_file).splitlines()
        assert diag(b, "log_tail", "-q", "-N", "3").splitlines() == all_[-3:]
        assert diag(b, "log_tail", "-q", "-N", "100000").splitlines()[:len(all_)] == all_
        # something else moves the file away
        os.rename(b.log_file, b.log_file + ".old")
        assert b.tool("add_vhost", "after")[0] == 0
        until(lambda: os.path.exists(b.log_file) and "after" in read(b.log_file))
    finally:
        b.stop()


def test_following():
    b = broker("following", "log.file = follow.log\n")
    b.start()
    try:
        tail = subprocess.Popen([os.path.join(ROOT, "build", "rabbitmq-diagnostics"), "log_tail_stream", "-q", "--duration", "4"],
                                env=b.environment(), stdout=subprocess.PIPE, text=True)
        time.sleep(1.5)
        for i in range(3):
            assert b.tool("add_vhost", "v%d" % i)[0] == 0
        out = tail.communicate(timeout=15)[0]
        assert tail.returncode == 0 and all("v%d" % i in out for i in range(3)), out
        assert "started TCP listener" not in out, out
    finally:
        b.stop()


def test_rotation():
    b = broker("rotation", "log.file = r.log\nlog.file.rotation.size = 3000\nlog.file.rotation.count = 3\n"
               "log.file.rotation.compress = true\n")
    path = os.path.join(b.data, "log", "r.log")
    os.makedirs(os.path.dirname(path))
    for n in range(2, 6):
        with open("%s.%d" % (path, n), "w") as f:
            f.write("old %d\n" % n)
    b.start()
    try:
        assert not os.path.exists(path + ".3") and not os.path.exists(path + ".5"), os.listdir(os.path.dirname(path))
        assert gzip.open(path + ".2.gz", "rt").read() == "old 2\n"
        for i in range(120):
            assert b.tool("add_vhost", "rotated-%d" % i)[0] == 0
        names = sorted(os.listdir(os.path.dirname(path)))
        assert names == ["r.log", "r.log.0.gz", "r.log.1.gz", "r.log.2.gz"], names
        text = "".join(gzip.open("%s.%d.gz" % (path, n), "rt").read() for n in (2, 1, 0)) + read(path)
        seen = [int(n) for n in re.findall(r"added vhost 'rotated-(\d+)'", text)]
        assert seen and seen == list(range(seen[0], 120)), seen
        assert all(os.path.getsize(p) <= 3000 for p in [path])
        subprocess.run(["gzip", "-t", path + ".0.gz"], check=True)
    finally:
        b.stop()


def test_json_and_categories():
    b = broker("json", "log.file = main.log\nlog.file.formatter = json\nlog.file.formatter.time_format = epoch_usecs\n"
               "log.connection.file = connections.log\nlog.connection.level = debug\nlog.console = true\n")
    b.start()
    try:
        connect(b).close()
        folder = os.path.join(b.data, "log")
        until(lambda: "AMQP connection" in read(os.path.join(folder, "connections.log")))
        main = [json.loads(l) for l in read(os.path.join(folder, "main.log")).splitlines()]
        assert main and not [m for m in main if m.get("domain") == "rabbitmq.connection"], main
        assert all(list(m)[:3] == ["time", "level", "msg"] and abs(m["time"] / 1e6 - time.time()) < 60 for m in main), main
        mine = [json.loads(l) for l in read(os.path.join(folder, "connections.log")).splitlines()]
        assert all(m["domain"] == "rabbitmq.connection" for m in mine), mine
        where = diag(b, "log_location", "-q", "--all").splitlines()
        assert where == [os.path.join(folder, "connections.log"), os.path.join(folder, "main.log"), "<stdout>"], where
    finally:
        b.stop()


def test_exchange():
    b = broker("exchange", "log.exchange = true\nlog.exchange.level = info\nlog.console = true\n")
    b.start()
    try:
        c = connect(b)
        ch = c.channel()
        ch.exchange_declare("amq.rabbitmq.log", "topic", durable=True, internal=True)
        ch.queue_declare("info", exclusive=True)
        ch.queue_bind("info", "amq.rabbitmq.log", "info")
        assert b.tool("add_vhost", "told")[0] == 0
        got = []
        end = time.time() + 5
        while not any("told" in g[2] for g in got) and time.time() < end:
            m, p, body = ch.basic_get("info", auto_ack=True)
            if m:
                got.append((m, p, body.decode()))
        m, p, body = [g for g in got if "told" in g[2]][0]
        assert (m.exchange, m.routing_key, p.content_type) == ("amq.rabbitmq.log", "info", "text/plain"), (m, p)
        assert p.headers == {"node": "rabbit@localhost"} and abs(p.timestamp - time.time()) < 10, p
        assert LINE.match(body.rstrip("\n")) and body.endswith("\n"), body
        c.close()
    finally:
        b.stop()


def test_environment_and_refusals():
    b = broker("environment", "")
    inside = b.environment()
    path = os.path.join(b.home, "elsewhere", "x.log")
    b.environment = lambda: dict(inside, RABBITMQ_LOGS=path, RABBITMQ_LOG="debug,+json")
    b.start()
    try:
        assert all(json.loads(l)["level"] for l in read(path).splitlines())
        assert diag(b, "log_location", "-q") == path + "\n"
    finally:
        b.stop()
    b = broker("console", "log.console = true\n")
    b.start()
    try:
        # (as there: what is no file cannot be read)
        assert "enoent" in diag(b, "log_tail", code=69)
    finally:
        b.stop()
    for config, why in (("log.file = /proc/x/y.log\n", "cannot_log_to_file"), ("log.file.level = loud\n", "there is no level loud"),
                        ("log.file.rotation.date = $Q\n", "Failed to parse rotation date spec"), ("log.nothing = 1\n", "no setting")):
        b = broker("refused", config)
        try:
            r = subprocess.run(b.command(), env=b.environment(), capture_output=True, text=True, timeout=10)
            assert r.returncode == 1 and why in r.stdout, r
        finally:
            b.stop()


class Server(threading.Thread):
    """Takes messages with their lengths before them."""

    def __init__(self, context=None, port=0):
        super().__init__(daemon=True)
        self.listener = socket.create_server(("127.0.0.1", port))
        self.port = self.listener.getsockname()[1]
        self.context, self.got, self.open = context, [], None
        self.start()

    def run(self):
        while True:
            try:
                c = self.listener.accept()[0]
                self.open = self.context.wrap_socket(c, server_side=True) if self.context else c
                data = b""
                while True:
                    more = self.open.recv(65536)
                    if not more:
                        break
                    data += more
                    while b" " in data and len(data) > data.index(b" ") + int(data[:data.index(b" ")]):
                        at = data.index(b" ") + 1
                        end = at + int(data[:at])
                        self.got.append(data[at:end].decode())
                        data = data[end:]
            except OSError:
                if self.listener.fileno() < 0:
                    return


def test_syslog_udp():
    u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    u.bind(("127.0.0.1", 0))
    u.settimeout(5)
    b = broker("udp", "log.syslog = true\nlog.syslog.host = localhost\nlog.syslog.port = %d\nlog.syslog.facility = local0\n"
               "log.connection.level = none\n" % u.getsockname()[1])
    b.start()
    try:
        assert b.tool("add_vhost", "told")[0] == 0
        line = ""
        while "told" not in line:
            line = u.recv(70000).decode()
            assert re.match(r"^<13\d>[A-Z][a-z]{2} [ \d]\d \d\d:\d\d:\d\d \S+ rabbit\[%d\] <0.0.0> -( |$)" % b.process.pid, line), line
        assert diag(b, "log_location", "-q") == "syslog:localhost\n"
    finally:
        b.stop()


def syslog_over(transport, context, more=""):
    s = Server(context)
    b = broker(transport, "log.syslog = true\nlog.syslog.ip = 127.0.0.1\nlog.syslog.port = %d\nlog.syslog.transport = %s\n"
               "log.syslog.protocol = rfc5424\nlog.syslog.identity = me\nlog.console = true\n%s" % (s.port, transport, more))
    b.start()
    try:
        assert b.tool("add_vhost", "told")[0] == 0
        until(lambda: any("told" in g for g in s.got))
        assert all(re.match(r"^<\d+>1 \d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z \S+ me %d <0.0.0> - ." % b.process.pid, g)
                   for g in s.got), s.got
        # what comes before the connection is there is not lost
        assert any("listens for other nodes" in g for g in s.got), s.got
        s.open.shutdown(socket.SHUT_RDWR)
        s.open.close()
        time.sleep(1.5)
        assert b.tool("add_vhost", "again")[0] == 0
        until(lambda: any("'again'" in g for g in s.got))
        # the last words get there, too
        assert b.tool("stop")[0] == 0
        until(lambda: any("RabbitMQ is stopped" in g for g in s.got))
    finally:
        b.stop()
        s.listener.close()


def test_syslog_tcp():
    syslog_over("tcp", None)


def test_syslog_tls():
    pki = os.path.join(LOGS or "/tmp", "logging-pki")
    os.makedirs(pki, exist_ok=True)
    subprocess.run(["bash", os.path.join(ROOT, "tests", "harness", "tls_pki.sh"), pki], check=True, capture_output=True)
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    c.load_cert_chain(os.path.join(pki, "s_rsa.crt"), os.path.join(pki, "s_rsa.key"))
    syslog_over("tls", c, "log.syslog.ssl_options.cacertfile = %s\nlog.syslog.ssl_options.verify = verify_peer\n"
                % os.path.join(pki, "ca.pem"))


def test_journal():
    """Needs to be root, on a machine without systemd."""
    path = "/run/systemd/journal/socket"
    if os.path.exists(path) or os.geteuid():
        print("skipped", end=" ")
        return
    made = [d for d in ("/run/systemd", "/run/systemd/journal") if not os.path.exists(d)]
    for d in made:
        os.mkdir(d)
    j = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    j.bind(path)
    j.settimeout(5)
    try:
        b = broker("journal", "log.journald = true\n")
        b.start()
        try:
            assert b.tool("add_vhost", "told")[0] == 0
            got = b""
            while b"told" not in got:
                got = j.recv(100000)
                assert got.startswith(b"MESSAGE"), got
            lines = got.decode().splitlines()
            assert lines[1:2] + lines[3:5] == ["SYSLOG_IDENTIFIER=rabbitmq-server", "SYSLOG_PID=%d" % b.process.pid, "PRIORITY=6"], lines
            assert diag(b, "log_location", "-q") == "<journald>\n"
        finally:
            b.stop()
    finally:
        j.close()
        os.unlink(path)
        for d in reversed(made):
            os.rmdir(d)


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else None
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
