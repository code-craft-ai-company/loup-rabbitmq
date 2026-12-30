#!/usr/bin/env python3
"""Clients that come by a Unix domain socket: python tests/harness/unix_sockets.py [test[,test]|all] [log dir]. Needs `pip install pika`."""
import json, os, socket, ssl, subprocess, sys, tempfile, time, traceback
import pika
from broker import Broker
from features import ctl
from raw_client import Raw

LOGS = None


class Own(Broker):
    """Listens only where its configuration says."""
    def command(self):
        c = super().command()
        i = c.index("--port")
        return c[:i] + c[i + 2:]


def broker(name, config, **kw):
    return Own(os.path.join(LOGS, "unix-%s.log" % name) if LOGS else None, config=config, **kw)


def place(b, name="r.sock"): return os.path.join(b, name)


def logged(b):
    with open(b.log.name) as f: return f.read()


def connected(path):
    s = socket.socket(socket.AF_UNIX)
    s.connect(path)
    return s


# unix_domain_socket_SUITE
def test_clients():
    home = tempfile.mkdtemp(prefix="unix-")
    a, z = place(home), place(home, "caf\u00e9.sock")
    # guest may come only from this machine, and so it does
    b = broker("clients", "listeners.tcp.unix = unix:%s:0\nlisteners.tcp.other = local:%s:0\nlisteners.tcp.usual = 127.0.0.1:%s\n"
                          "loopback_users.guest = true\ntrack_auth_attempt_source = true\n" % (a, z, "%d"), start=False)
    with_port(b)
    try:
        c = Raw(connected(a))
        c.there_and_back(b"Hello over Unix Sockets")
        d = Raw(connected(z))
        d.there_and_back(os.urandom(100000))
        assert "started TCP listener on %s:0" % a in logged(b), logged(b)
        until = time.time() + 10
        while True:
            rows = json.loads(ctl(b, "-q", "list_connections", "name", "peer_host", "peer_port", "host", "port", "--formatter", "json"))
            if len(rows) == 2 or time.time() > until: break
            time.sleep(0.2)
        rows.sort(key=lambda r: r["name"])
        assert [r["name"] for r in rows] == sorted(":0 -> %s:0" % p for p in (a, z)), rows
        assert all(r["peer_host"] == "" and r["peer_port"] == 0 and r["port"] == 0 for r in rows), rows
        assert {r["host"] for r in rows} == {a, z}, rows
        out = ctl(b, "listeners", script="rabbitmq-diagnostics")
        assert "Interface: %s, port: 0, protocol: amqp, purpose: AMQP 0-9-1 and AMQP 1.0" % a in out, out
        ctl(b, "check_local_alarms", script="rabbitmq-diagnostics")
        # and by TCP all the same
        usual = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port))
        usual.close()
        # the sockets go with the listeners, and come again with them
        ctl(b, "stop_app")
        assert not os.path.exists(a) and not os.path.exists(z)
        ctl(b, "start_app")
        Raw(connected(a)).there_and_back(b"again")
    finally:
        b.stop()
    assert not os.path.exists(a), "the socket is left"


def with_port(b):
    conf = b.options[-1]
    with open(conf) as f: text = f.read() % b.port
    with open(conf, "w") as f: f.write(text)
    b.start()


def fails_to_start(name, config):
    b = broker(name, config, start=False)
    b.launch()
    try: b.process.wait(15)
    finally:
        out = logged(b)
        b.stop()
    return out


def test_what_is_in_the_way():
    home = tempfile.mkdtemp(prefix="unix-")
    a = place(home)
    open(a, "w").write("somebody's file")
    out = fails_to_start("taken", "listeners.tcp.unix = unix:%s:0\n" % a)
    assert a in out and "address already in use" in out, out
    assert open(a).read() == "somebody's file"
    out = fails_to_start("nowhere", "listeners.tcp.unix = unix:%s/none/r.sock:0\n" % home)
    assert "no such file or directory" in out, out
    out = fails_to_start("long", "listeners.tcp.unix = unix:/tmp/%s:0\n" % ("x" * 120))
    assert "the path is longer than 107 bytes" in out, out
    out = fails_to_start("port", "listeners.tcp.unix = unix:%s:1\n" % a)
    assert "cannot be converted" in out, out


def test_tls():
    home = tempfile.mkdtemp(prefix="unix-")
    pki = tempfile.mkdtemp(prefix="pki-")
    subprocess.run(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "tls_pki.sh"), pki], check=True, capture_output=True)
    a = place(home)
    b = broker("tls", "listeners.ssl.unix = local:%s:0\nssl_options.cacertfile = %s/ca.pem\nssl_options.certfile = %s/s_rsa.crt\n"
                      "ssl_options.keyfile = %s/s_rsa.key\nlisteners.tcp.usual = 127.0.0.1:%s\n" % (a, pki, pki, pki, "%d"), start=False)
    with_port(b)
    try:
        how = ssl.create_default_context(cafile=pki + "/ca.pem")
        all_ = [Raw(how.wrap_socket(connected(a), server_hostname="localhost")) for _ in range(3)]
        for c in all_: c.there_and_back(b"in secret")
        rows = json.loads(ctl(b, "-q", "list_connections", "name", "ssl", "--formatter", "json"))
        assert len(rows) == 3 and all(r["ssl"] is True and r["name"] == ":0 -> %s:0" % a for r in rows), rows
        assert "started TLS (SSL) listener on %s:0" % a in logged(b), logged(b)
    finally:
        b.stop()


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
