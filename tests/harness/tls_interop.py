#!/usr/bin/env python3
"""The TLS library against OpenSSL and Python's `ssl`, as server and as client.

    tls_interop.py PROBE DIRECTORY [word]

PROBE is the program built from tests/harness/tls_probe, DIRECTORY has what tls_pki.sh made; `word` picks the cases with it in their name.
"""
import socket, ssl, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor

PROBE, PKI = sys.argv[1], sys.argv[2]
WORD = sys.argv[3] if len(sys.argv) > 3 else ""
KINDS = ["rsa", "p256", "p384", "p521", "ed", "pss"]
SUITES13 = ["TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256", "TLS_CHACHA20_POLY1305_SHA256"]
SUITES12 = ["AES256-GCM-SHA384", "CHACHA20-POLY1305", "AES128-GCM-SHA256"]
GROUPS = {"X25519": 29, "P-256": 23, "P-384": 24, "P-521": 25}
CASES = []


def case(f):
    def add(*a):
        CASES.append((f.__name__ + " " + " ".join(str(x) for x in a), f, a))
    return add


def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


class Server:
    """The probe as a server."""
    def __init__(self, *words):
        self.port = free_port()
        self.p = subprocess.Popen([PROBE, "server", f"port={self.port}", f"clock={int(time.time())}", *words], stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True)
        assert self.p.stdout.readline() == "listening\n"

    def said(self):
        try:
            return self.p.communicate(timeout=20)[0].strip().splitlines()
        except subprocess.TimeoutExpired:
            self.p.kill(); return ["hangs"] + self.p.communicate()[0].splitlines()


def cert(name):
    return f"cert={PKI}/{name}.crt", f"key={PKI}/{name}.key"


def openssl(port, data, *options, wait=0.6):
    p = subprocess.Popen(["openssl", "s_client", "-connect", f"127.0.0.1:{port}", "-CAfile", f"{PKI}/ca.pem", "-verify_return_error", *options],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        for d in data:
            time.sleep(wait); p.stdin.write(d); p.stdin.flush()
        time.sleep(wait)
    except OSError:
        pass
    try:
        p.stdin.close()
    except OSError:
        pass
    out = p.stdout.read().decode("latin1"); p.wait(20)
    return out


@case
def server_openssl(kind, version, suite, group):
    s = Server(*cert("s_" + kind))
    opts = ["-tls1_3", "-ciphersuites", suite] if version == 13 else ["-tls1_2", "-cipher", ("ECDHE-RSA-" if kind in ("rsa", "pss") else "ECDHE-ECDSA-") + suite]
    out = openssl(s.port, [b"hello there\n"], *opts, "-groups", group, "-servername", "localhost", "-verify_hostname", "localhost")
    said = s.said()
    assert "Verify return code: 0 (ok)" in out and out.count("hello there") == 1, (said, out[-600:])
    assert said[0].startswith(f"agreed 77{version - 11} ") and suite in said[0] and said[1] == "ended", said


@case
def server_retry(offered, taken):
    s = Server(*cert("s_rsa"), f"group={GROUPS[taken]}")
    out = openssl(s.port, [b"again\n"], "-tls1_3", "-groups", offered + ":" + taken)
    said = s.said()
    assert "again" in out and said[0].startswith("agreed 772") and said[1] == "ended", (said, out[-500:])


@case
def server_update(which):
    """KeyUpdate from the client, with and without asking for one back."""
    s = Server(*cert("s_rsa"))
    out = openssl(s.port, [b"one\n", which.encode() + b"\n", b"two\n", b"three\n"], "-tls1_3")
    said = s.said()
    assert "one" in out and "two" in out and "three" in out and said[1] == "ended", (said, out[-500:])


@case
def server_asks(kind, version, who):
    """Certificates of clients: good, missing and from somewhere else."""
    s = Server(*cert("s_rsa"), f"trust={PKI}/ca.pem", "need=1")
    opts = [f"-tls1_{version - 10}"]
    if who == "good":
        opts += ["-cert", f"{PKI}/c_{kind}.crt", "-key", f"{PKI}/c_{kind}.key"]
    if who == "strange":
        opts += ["-cert", f"{PKI}/bad.crt", "-key", f"{PKI}/bad.key"]
    out = openssl(s.port, [b"mine\n"], *opts)
    said = s.said()
    if who == "good":
        assert "mine" in out and said[0].startswith("agreed") and not said[0].endswith(" 0"), (said, out[-500:])
    elif who == "none":
        assert said == ["problem " + ("certificate_required" if version == 13 else "no_client_certificate_provided")], said
        assert ("alert number 116" if version == 13 else "alert number 40") in out, out[-500:]
    else:
        assert said == ["problem unknown_ca"] and "alert number 48" in out, (said, out[-500:])


@case
def server_refuses(what, *opts):
    s = Server(*cert("s_rsa"))
    out = openssl(s.port, [b"x\n"], *opts)
    said = s.said()
    assert said == ["problem " + what], (said, out[-300:])


def context(server, name=None, version=None, trust="ca", suites=None, asks=False, group=None):
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
    if name:
        c.load_cert_chain(f"{PKI}/{name}.crt", f"{PKI}/{name}.key")
    if trust:
        c.load_verify_locations(f"{PKI}/{trust}.pem")
    if asks:
        c.verify_mode = ssl.CERT_REQUIRED
    if version:
        c.minimum_version = c.maximum_version = {12: ssl.TLSVersion.TLSv1_2, 13: ssl.TLSVersion.TLSv1_3}[version]
    if suites:
        c.set_ciphers(suites)
    if group:
        c.set_ecdh_curve(group)
    return c


@case
def server_large(version, size, piece):
    s = Server(*cert("s_p256"))
    c = context(False, version=version)
    with c.wrap_socket(socket.create_connection(("127.0.0.1", s.port)), server_hostname="localhost") as k:
        data = bytes(range(256)) * (size // 256 + 1)
        data = data[:size]
        t = threading.Thread(target=lambda: [k.sendall(data[i:i + piece]) for i in range(0, size, piece)])
        t.start(); got = bytearray()
        while len(got) < size:
            d = k.recv(65536)
            assert d, len(got)
            got += d
        t.join(); assert got == data
        # both sides say goodbye
        try: k.unwrap()
        except ssl.SSLError as e: raise AssertionError(e)
    assert s.said()[1] == "ended"


class Echo:
    """A server with Python's `ssl` for one connection."""
    def __init__(self, c):
        self.l = socket.create_server(("127.0.0.1", 0)); self.port = self.l.getsockname()[1]
        self.c = c; self.error = None; self.peer = None; self.cipher = None
        self.t = threading.Thread(target=self.run); self.t.start()

    def run(self):
        s, _ = self.l.accept()
        try:
            with self.c.wrap_socket(s, server_side=True) as k:
                self.cipher = k.cipher(); self.peer = k.getpeercert()
                while d := k.recv(65536):
                    k.sendall(d)
        except (ssl.SSLError, OSError) as e:
            self.error = str(e)


def client(port, *words, trust="ca", name="localhost"):
    words = [PROBE, "client", f"port={port}", f"clock={int(time.time())}", f"name={name}", *words]
    if trust: words.append(f"trust={PKI}/{trust}.pem")
    try:
        return subprocess.run(words, capture_output=True, text=True, timeout=30).stdout.strip().splitlines()
    except subprocess.TimeoutExpired as e:
        return ["hangs", str(e.stdout)]


@case
def client_python(kind, version, suite):
    if version == 12:
        full = ("ECDHE-RSA-" if kind in ("rsa", "pss") else "ECDHE-ECDSA-") + suite
        e = Echo(context(True, "s_" + kind, version, suites=full))
        said = client(e.port)
    else:
        full = suite
        e = Echo(context(True, "s_" + kind, version))
        said = client(e.port, f"suite={suite}")
    e.t.join(20)
    assert said and said[0].startswith("agreed ") and full in said[0] and said[1:] == ["got 1000"], (said, e.error)
    assert e.cipher[0] == full and e.error is None, (e.cipher, e.error)


@case
def client_group(version, group):
    e = Echo(context(True, "s_rsa", version, group={"P-256": "prime256v1", "P-384": "secp384r1", "P-521": "secp521r1", "X25519": "X25519"}[group]))
    said = client(e.port); e.t.join(20)
    assert said and said[0].startswith("agreed ") and said[1:] == ["got 1000"], (said, e.error)


@case
def client_certified(kind, version, by):
    e = Echo(context(True, "s_rsa", version, asks=True))
    said = client(e.port, *(cert("c_" + kind) if by == "good" else cert("bad") if by == "strange" else [])); e.t.join(20)
    if by == "good":
        assert said[1:] == ["got 1000"] and e.peer["subject"], (said, e.error)
    else:
        assert any("problem" in x or "got 0" in x or "broken" in x for x in said) and e.error, (said, e.error)


@case
def client_judges(name, trust, host, want):
    e = Echo(context(True, name))
    said = client(e.port, trust=trust, name=host); e.t.join(20)
    if want == "":
        assert said[0].startswith("agreed ") and said[1:] == ["got 1000"], (said, e.error)
    else:
        assert said == ["problem " + want] and e.error, (said, e.error)


@case
def client_large(version, size, piece):
    e = Echo(context(True, "s_p256", version))
    said = client(e.port, f"bytes={size}", f"piece={piece}"); e.t.join(20)
    assert said[1:] == [f"got {size}"] and e.error is None, (said, e.error)


@case
def client_openssl_update():
    """OpenSSL's server asks for new keys while data comes."""
    port = free_port()
    p = subprocess.Popen(["openssl", "s_server", "-accept", str(port), "-cert", f"{PKI}/s_rsa.crt", "-key", f"{PKI}/s_rsa.key", "-naccept", "1"],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    time.sleep(0.5); said = []
    t = threading.Thread(target=lambda: said.extend(client(port, "bytes=39"))); t.start()
    for d in [b"twelve bytes\n", b"K\n", b"twelve bytes\n", b"k\n", b"more bytes..\n"]:
        time.sleep(0.4); p.stdin.write(d); p.stdin.flush()
    t.join(20); p.stdin.close(); p.wait(10)
    assert said[1:] == ["got 39"], said


@case
def client_loup(version, suite):
    s = Server(*cert("s_rsa"))
    said = client(s.port, f"version={version}", f"suite={suite}", "bytes=300000", "piece=50000")
    assert said[0].startswith("agreed ") and said[1:] == ["got 300000"], (said, s.said())


@case
def server_nonsense(name, data):
    s = Server(*cert("s_rsa"))
    k = socket.create_connection(("127.0.0.1", s.port)); k.sendall(bytes.fromhex(data)); k.settimeout(5)
    if name.startswith("short"): k.shutdown(socket.SHUT_WR)
    try:
        while k.recv(1000): pass
    except ConnectionResetError: pass
    k.close(); said = s.said()
    assert len(said) == 1 and (said[0].startswith("problem ") and "internal" not in said[0]), said


for i, kind in enumerate(KINDS):
    for j, suite in enumerate(SUITES13):
        server_openssl(kind, 13, suite, list(GROUPS)[(i + j) % 4]); client_python(kind, 13, suite)
    for j, suite in enumerate(SUITES12):
        # (OpenSSL's client wants the curve of the certificate among its groups)
        own = {"p256": "P-256", "p384": "P-384", "p521": "P-521"}.get(kind)
        group = list(GROUPS)[(i + j) % 4]
        server_openssl(kind, 12, suite, group if own in (None, group) else group + ":" + own)
        client_python(kind, 12, suite)
    for v in (12, 13):
        for who in ["good", "strange", "none"] if i == 0 else ["good"]:
            server_asks(kind, v, who); client_certified(kind, v, who)
for a in GROUPS:
    for b in GROUPS:
        if a != b: server_retry(a, b)
    for v in (12, 13): client_group(v, a)
for w in "kK": server_update(w)
server_refuses("protocol_version", "-tls1_1", "-cipher", "ALL:@SECLEVEL=0")
server_refuses("no_suitable_ciphers", "-tls1_2", "-cipher", "AES128-SHA")
for v in (12, 13):
    server_large(v, 3000000, 65536); server_large(v, 100000, 777); server_large(v, 20000000, 1000000); client_large(v, 5000000, 65536); client_large(v, 50000, 100)
    for s in (SUITES13 if v == 13 else ["ECDHE-RSA-" + x for x in SUITES12]): client_loup(v, s)
for n, t, h, w in [("s_rsa", "ca", "localhost", ""), ("s_rsa", "ca", "127.0.0.1", ""), ("s_rsa", "ca", "a.example.org", ""),
                   ("s_rsa", "ca", "a.b.example.org", "hostname_check_failed"), ("s_rsa", "ca", "example.org", "hostname_check_failed"),
                   ("s_rsa", "ca", "127.0.0.2", "hostname_check_failed"), ("named", "ca", "localhost", "hostname_check_failed"),
                   ("named", "ca", "named", "hostname_check_failed"), ("c_rsa", "ca", "c_rsa", "key_usage_mismatch"),
                   ("deep", "ca", "localhost", ""), ("bad", "ca", "localhost", "unknown_ca"), ("old", "ca", "localhost", "cert_expired"),
                   ("s_rsa", None, "localhost", "")]:
    client_judges(n, t, h, w)
client_openssl_update()
server_nonsense("http", b"GET / HTTP/1.1\r\n\r\n".hex()); server_nonsense("short", "160301"); server_nonsense("long", "1603034900")
server_nonsense("hello", "160301000401000000"); server_nonsense("data", "1703030001ff"); server_nonsense("large", "160301000501ffffff00")
server_nonsense("change", "140303000101"); server_nonsense("empty", "1603030000"); server_nonsense("alert", "15030300020228")
server_nonsense("amqp", "414d515000000901")


def run(c):
    try:
        c[1](*c[2]); return c[0], None
    except Exception as e:
        return c[0], f"{type(e).__name__}: {e}"


chosen = [c for c in CASES if WORD in c[0]]
bad = 0
with ThreadPoolExecutor(12) as pool:
    for name, wrong in pool.map(run, chosen):
        if wrong: bad += 1; print("FAIL", name, "\n    ", wrong[:900])
print(f"{len(chosen)} cases, {bad} failed")
sys.exit(bad > 0)
