#!/usr/bin/env python3
"""Clients whose certificates were taken back: `ssl_options.crl_check` with lists from a web server and from a directory.
python tests/harness/revocation.py [test[,test]|all] [log dir]. Needs `pip install pika` and `openssl`."""
import http.server, os, shutil, socket, ssl, subprocess, sys, tempfile, threading, time, traceback
import pika
from broker import Broker
from ports import free_port

LOGS, KEYS, SERVED, ASKED = None, None, {}, []


class Web(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        ASKED.append(self.path)
        if self.path == "/slow.crl": time.sleep(3)
        body = SERVED.get(self.path)
        self.send_response(200 if body else 404)
        self.send_header("content-length", str(len(body or b"")))
        self.end_headers()
        try: self.wfile.write(body or b"")
        except OSError: pass

    def log_message(self, *_): pass


WEB = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Web)


def key(name): return os.path.join(KEYS, name)


def openssl(*args): subprocess.run(["openssl"] + list(args), cwd=KEYS, check=True, capture_output=True)


def certificate(name, by=None, extensions="", days="30"):
    """One that `by` signs, or itself."""
    with open(key(name + ".ext"), "w") as f: f.write(extensions)
    openssl("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", name + ".key")
    openssl("req", "-new", "-key", name + ".key", "-subj", "/CN=" + name, "-out", name + ".csr")
    who = ["-CA", by + ".pem", "-CAkey", by + ".key", "-CAcreateserial"] if by else ["-signkey", name + ".key"]
    openssl("x509", "-req", "-in", name + ".csr", *who, "-days", days, "-extfile", name + ".ext", "-out", name + ".pem")


def taken_back(by, *names, to, extensions="", days="7", form="PEM", until=None):
    """The list of `by`, in the file `to`."""
    with open(key("index.txt"), "w") as f: pass
    with open(key("crlnumber"), "w") as f: f.write("01\n")
    with open(key("ca.cnf"), "w") as f:
        f.write("[ca]\ndefault_ca = x\n[x]\ndatabase = index.txt\ncrlnumber = crlnumber\ndefault_md = sha256\ncrl_extensions = e\n"
                "unique_subject = no\n[e]\nauthorityKeyIdentifier = keyid:always\n" + extensions)
    who = ["-config", "ca.cnf", "-cert", by + ".pem", "-keyfile", by + ".key"]
    for n in names: openssl("ca", *who, "-revoke", n + ".pem", "-crl_reason", "keyCompromise")
    when = ["-crl_lastupdate", "20200101000000Z", "-crl_nextupdate", until] if until else ["-crldays", days]
    openssl("ca", *who, "-gencrl", *when, "-out", "list.pem")
    openssl("crl", "-in", "list.pem", "-outform", form, "-out", to)
    with open(key(to), "rb") as f: return f.read()


def make_keys():
    authority = "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n"
    at = "crlDistributionPoints=URI:http://127.0.0.1:%d/%%s\n" % WEB.server_port
    certificate("root", None, authority)
    certificate("mid", "root", authority + at % "root.crl")
    certificate("lost", "root", authority + at % "root.crl")
    certificate("server", "root", "subjectAltName=DNS:localhost\n")
    certificate("good", "root", at % "root.crl")
    certificate("gone", "root", at % "root.crl")
    certificate("silent", "root")
    certificate("late", "root", at % "slow.crl")
    certificate("under", "mid", at % "mid.crl")
    certificate("undergone", "mid", at % "mid.crl")
    certificate("orphan", "lost", at % "lost.crl")
    for n in "under", "undergone", "orphan":
        with open(key(n + ".pem"), "a") as f, open(key("lost.pem" if n == "orphan" else "mid.pem")) as g: f.write(g.read())
    SERVED["/root.crl"] = SERVED["/slow.crl"] = taken_back("root", "gone", "lost", to="root.crl", form="DER")
    SERVED["/mid.crl"] = taken_back("mid", "undergone", to="mid.crl")
    SERVED["/lost.crl"] = taken_back("lost", to="lost.crl")


class Checked:
    """A broker that goes by these settings."""
    def __init__(self, name, settings):
        self.port = free_port()
        self.broker = Broker(os.path.join(LOGS, "revocation-%s.log" % name) if LOGS else tempfile.mktemp(), config=
            "listeners.ssl.1 = 127.0.0.1:%d\nssl_options.cacertfile = %s\nssl_options.certfile = %s\nssl_options.keyfile = %s\n"
            "ssl_options.verify = verify_peer\nssl_options.fail_if_no_peer_cert = false\n%s"
            % (self.port, key("root.pem"), key("server.pem"), key("server.key"), settings))

    def __enter__(self): return self

    def __exit__(self, *_): self.broker.stop()

    def lets(self, who, version=None):
        """"" if that client may come in, or else what it and the log are told."""
        c = ssl.create_default_context(cafile=key("root.pem"))
        if version: c.minimum_version = c.maximum_version = version
        if who: c.load_cert_chain(key(who + ".pem"), key(who + ".key"))
        with open(self.broker.log.name) as f: before = len(f.read())
        try:
            s = c.wrap_socket(socket.create_connection(("127.0.0.1", self.port), 10), server_hostname="localhost")
            s.sendall(b"AMQP\0\0\x09\x01")
            if s.recv(1): return ""
            said = "closed"
        except ssl.SSLError as e: said = e.reason
        except ConnectionError: said = "closed"
        for _ in range(100):
            with open(self.broker.log.name) as f: now = f.read()[before:]
            if "tls_alert" in now: break
            time.sleep(0.02)
        return said + " " + now[now.index("tls_alert"):].split(",")[1]

    def check(self, **want):
        for version in ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3:
            got = {n: self.lets(None if n == "nobody" else n, version) for n in want}
            wrong = {n: g for n, g in got.items() if (want[n] or g) and (not want[n] or want[n] not in g)}
            assert not wrong, (version, wrong)


REVOKED, UNKNOWN = "REVOKED {certificate_revoked", "BAD_CERTIFICATE {revocation_status_undetermined"
HTTP = "ssl_options.crl_sources.0 = http\nssl_options.crl_sources.0.timeout = 1500\n"


def test_from_the_web():
    with Checked("web", "ssl_options.crl_check = true\n" + HTTP) as b:
        b.check(good="", gone=REVOKED, silent=UNKNOWN, under="", undergone=REVOKED, orphan=REVOKED, nobody="", late=UNKNOWN)
        del ASKED[:]
        b.check(under="")
        assert ASKED == ["/mid.crl", "/root.crl"] * 2, ASKED
        # what was let in stays, and who comes later is judged by the newer list
        tls = pika.SSLOptions(client("good"), "localhost")
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, ssl_options=tls))
        old = SERVED["/root.crl"]
        SERVED["/root.crl"] = taken_back("root", "good", to="newer.crl", form="DER")
        b.check(good=REVOKED, gone="")
        c.channel().queue_declare("", exclusive=True)
        c.close()
        SERVED["/root.crl"] = b"nothing of use"
        b.check(good=UNKNOWN)
        SERVED["/root.crl"] = None
        b.check(good=UNKNOWN)
        SERVED["/root.crl"] = old


def client(who):
    c = ssl.create_default_context(cafile=key("root.pem"))
    c.load_cert_chain(key(who + ".pem"), key(who + ".key"))
    return c


def test_peer():
    with Checked("peer", "ssl_options.crl_check = peer\n" + HTTP) as b:
        # nobody asks about the authority between
        b.check(good="", gone=REVOKED, silent=UNKNOWN, under="", undergone=REVOKED, orphan="")


def test_best_effort():
    with Checked("effort", "ssl_options.crl_check = best_effort\n" + HTTP) as b:
        b.check(good="", gone=REVOKED, silent="", undergone=REVOKED, orphan=REVOKED, late="")
        old = SERVED["/root.crl"]
        SERVED["/root.crl"] = None
        b.check(gone="", undergone=REVOKED, orphan="")
        SERVED["/root.crl"] = old


def test_from_a_directory():
    lists = key("lists")
    os.mkdir(lists)
    for n in "root.crl", "mid.crl", "lost.crl": shutil.copy(key(n), lists)
    with open(lists + "/readme", "w") as f: f.write("no list")
    del ASKED[:]
    settings = "ssl_options.crl_check = true\nssl_options.crl_sources.1 = dir\nssl_options.crl_sources.1.path = %s\n" % lists
    with Checked("directory", settings) as b:
        b.check(good="", gone=REVOKED, silent="", under="", undergone=REVOKED, orphan=REVOKED, late="")
    assert not ASKED
    # what the directory lacks comes from the web
    os.remove(lists + "/mid.crl")
    with Checked("both", settings + HTTP) as b:
        b.check(good="", gone=REVOKED, under="", undergone=REVOKED)
    assert ASKED == ["/mid.crl"] * 4, ASKED


def test_lists_that_do_not_count():
    there = "http://127.0.0.1:%d/" % WEB.server_port
    old = SERVED["/root.crl"]
    point = "issuingDistributionPoint = critical,@p\n[p]\n"
    try:
        with Checked("lists", "ssl_options.crl_check = peer\n" + HTTP) as b:
            for want, how in (
                    (UNKNOWN, dict(until="20210101000000Z")), (UNKNOWN, dict(extensions=point + "onlyCA = TRUE\n")),
                    ("", dict(extensions=point + "onlyuser = TRUE\n")), (UNKNOWN, dict(extensions=point + "indirectCRL = TRUE\n")),
                    (UNKNOWN, dict(extensions=point + "onlysomereasons = keyCompromise\n")),
                    ("", dict(extensions=point + "fullname = URI:%sroot.crl\n" % there)),
                    (UNKNOWN, dict(extensions=point + "fullname = URI:%selsewhere.crl\n" % there)),
                    (UNKNOWN, dict(extensions="2.5.29.27 = critical,DER:020101\n"))):
                SERVED["/root.crl"] = taken_back("root", "gone", to="odd.crl", **how)
                b.check(good=want, gone=want and UNKNOWN or REVOKED)
            # another authority's word, and one that somebody has changed
            SERVED["/root.crl"] = taken_back("mid", to="odd.crl")
            b.check(good=UNKNOWN)
            forged = bytearray(taken_back("root", to="odd.crl", form="DER"))
            forged[-1] ^= 1
            SERVED["/root.crl"] = bytes(forged)
            b.check(good=UNKNOWN)
    finally: SERVED["/root.crl"] = old


def test_nowhere_to_look():
    with Checked("nowhere", "ssl_options.crl_check = true\n") as b: b.check(good=UNKNOWN, silent=UNKNOWN, nobody="")
    with Checked("off", HTTP) as b: b.check(good="", gone="")


def test_settings():
    for config, why in (("crl_check = maybe", "must be one of"), ("crl_sources.0 = ftp", "must be one of"),
                        ("crl_sources.0 = http\nssl_options.crl_sources.0.path = /x", "http source only supports 'timeout' option"),
                        ("crl_sources.0 = dir\nssl_options.crl_sources.0.timeout = 5", "dir source only supports 'path' option")):
        log = os.path.join(LOGS or tempfile.gettempdir(), "revocation-settings.log")
        b = Broker(log, config="ssl_options." + config + "\n", start=False)
        b.launch()
        assert b.process.wait(20) != 0
        with open(log) as f: said = f.read()
        b.stop()
        assert why in said, (config, said)


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else None
    if LOGS: os.makedirs(LOGS, exist_ok=True)
    KEYS = tempfile.mkdtemp(prefix="loup-revoked-")
    threading.Thread(target=WEB.serve_forever, daemon=True).start()
    make_keys()
    bad = 0
    tests = [(n, f) for n, f in list(globals().items()) if n.startswith("test_") and (only == "all" or n[5:] in only.split(","))]
    for n, f in tests:
        try:
            f()
            print("ok", n[5:], flush=True)
        except BaseException:
            bad += 1
            print("FAILED", n[5:] + "\n" + traceback.format_exc(), flush=True)
    shutil.rmtree(KEYS, ignore_errors=True)
    print(len(tests), "tests,", bad, "failed")
    sys.exit(1 if bad or not tests else 0)
