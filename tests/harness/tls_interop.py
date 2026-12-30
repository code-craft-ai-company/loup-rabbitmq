#!/usr/bin/env python3
"""The TLS library against OpenSSL and Python's `ssl`, as server and as client.

    tls_interop.py PROBE DIRECTORY [word]

PROBE is the program built from tests/harness/tls_probe, DIRECTORY has what tls_pki.sh made; `word` picks the cases with it in their name.
"""
import os, random, socket, ssl, subprocess, sys, tempfile, threading, time
from concurrent.futures import ThreadPoolExecutor
from ports import free_port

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


@case
def server_locked(name, password, *want):
    """Keys that a password protects."""
    port = free_port()
    p = subprocess.Popen([PROBE, "server", f"port={port}", f"clock={int(time.time())}", f"cert={PKI}/s_{'p256' if 'ec' in name.split('_') else 'rsa'}.crt",
                          f"key={PKI}/{name}.key", f"password={password}"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    first = p.stdout.readline()
    if want:
        assert want[0] in first + p.stdout.read(), first
    else:
        assert first == "listening\n", first + p.stdout.read()
        out = openssl(port, [b"opened\n"], "-tls1_3"); assert "opened" in out, out[-500:]
    p.kill()


def s_client(port, *options, session=None, save=None):
    """One connection, which says something and hears it."""
    more = (["-sess_in", session] if session else []) + (["-sess_out", save] if save else [])
    return openssl(port, [b"hello there\n"], "-tls1_2", *options, *more, wait=0.3)


@case
def server_resumes(suite):
    """OpenSSL's client goes on with its session, twice, and the server says so."""
    s = Server(*cert("s_rsa"), "times=3"); f = tempfile.mktemp(dir=PKI)
    options = ["-cipher", "ECDHE-RSA-" + suite, "-no_ticket"]
    outs = [s_client(s.port, *options, save=f)] + [s_client(s.port, *options, session=f) for _ in range(2)]
    said = s.said(); os.remove(f)
    assert ["Reused, TLSv1.2" in o for o in outs] == [False, True, True] and all("hello there" in o for o in outs), (said, outs[1][-900:])
    assert [x.endswith(" again") for x in said if x.startswith("agreed")] == [False, True, True] and said.count("ended") == 3, said


@case
def server_resumes_certified(how):
    """The client's certificate is known again; with resumption off nothing is."""
    s = Server(*cert("s_rsa"), f"trust={PKI}/ca.pem", "need=1", "times=2", *(["resumes=0"] if how == "off" else [])); f = tempfile.mktemp(dir=PKI)
    mine = ["-cert", f"{PKI}/c_rsa.crt", "-key", f"{PKI}/c_rsa.key", "-no_ticket"]
    s_client(s.port, *mine, save=f); out = s_client(s.port, *mine, **({"session": f} if how == "good" else {}))
    said = [x for x in s.said() if x.startswith("agreed")]
    if os.path.exists(f): os.remove(f)
    assert "hello there" in out and [x.split()[3] for x in said] == ["2", "2"], said
    assert said[1].endswith(" again") == (how == "good"), said


@case
def server_resumes_by_secret(first, then):
    """Whether the secret comes from the whole handshake ("extended") has to be the same both times."""
    s = Server(*cert("s_rsa"), "times=2"); kept = None; seen = []
    c = context(False, version=12); c.options |= ssl.OP_NO_TICKET; usual = c.options
    for how in first, then:
        c.options = usual | (how == "plain")  # (1 is SSL_OP_NO_EXTENDED_MASTER_SECRET)
        try:
            with c.wrap_socket(socket.create_connection(("127.0.0.1", s.port)), server_hostname="localhost", session=kept) as k:
                k.sendall(b"hey"); assert k.recv(9) == b"hey"
                kept = k.session; seen.append(k.session_reused)
        except ssl.SSLError: seen.append("refused")
    said = s.said(); assert seen == [False, {"plain plain": True, "plain extended": False, "extended plain": "refused"}[first + " " + then]], (seen, said)


@case
def server_resumes_not(why):
    """A session of another server, or with a suite that the client does not offer any more: a whole handshake."""
    a, b = Server(*cert("s_rsa"), "times=2"), Server(*cert("s_rsa")); f = tempfile.mktemp(dir=PKI)
    s_client(a.port, "-no_ticket", "-cipher", "ECDHE-RSA-AES256-GCM-SHA384", save=f)
    suite = "AES128-GCM-SHA256" if why == "suite" else "AES256-GCM-SHA384"
    out = s_client((b if why == "another" else a).port, "-no_ticket", "-cipher", "ECDHE-RSA-" + suite, session=f); os.remove(f)
    for s in a, b: s.p.kill()
    assert "New, TLSv1.2" in out and "hello there" in out, out[-900:]


@case
def client_resumes(suite, whose):
    if whose == "openssl":
        c = context(True, "s_rsa", 12, suites="ECDHE-RSA-" + suite); c.options |= ssl.OP_NO_TICKET
        l = socket.create_server(("127.0.0.1", 0)); reused = []

        def serve():
            for _ in range(3):
                s, _a = l.accept()
                with c.wrap_socket(s, server_side=True) as k:
                    reused.append(k.session_reused)
                    while d := k.recv(65536): k.sendall(d)
        t = threading.Thread(target=serve, daemon=True); t.start()
        said = client(l.getsockname()[1], "times=3"); t.join(10)
        assert reused == [False, True, True], (reused, said)
    else:
        s = Server(*cert("s_rsa"), "times=3"); said = client(s.port, "times=3", "version=12", f"suite=ECDHE-RSA-{suite}"); s.said()
    assert [x.endswith(" again") for x in said if x.startswith("agreed")] == [False, True, True] and said.count("got 1000") == 3, said


@case
def client_resumes_off():
    s = Server(*cert("s_rsa"), "times=2"); said = client(s.port, "times=2", "version=12", "resumes=0"); s.said()
    assert len(said) == 4 and "again" not in str(said), said


def first_flight(version):
    """What a client says first."""
    i, o = ssl.MemoryBIO(), ssl.MemoryBIO()
    k = context(False, version=version).wrap_bio(i, o, server_hostname="localhost")
    try: k.do_handshake()
    except ssl.SSLWantReadError: pass
    return o.read()


@case
def server_mangled(version, seed):
    """Hellos with some bytes changed: refused or answered, and nothing breaks."""
    r = random.Random(seed); n = 150
    s = Server(*cert("s_p256"), f"times={n}")
    for i in range(n):
        d = bytearray(first_flight(version))
        for _ in range(r.randint(1, 4)): d[r.randrange(5, len(d))] = r.choice([0, 1, 255, r.randrange(256)])
        if i % 10 == 0: d = d[:r.randrange(6, len(d))]; d[3:5] = (len(d) - 5).to_bytes(2, "big")
        with socket.create_connection(("127.0.0.1", s.port)) as k:
            k.sendall(d); k.shutdown(socket.SHUT_WR); k.settimeout(5)
            try:
                while k.recv(5000): pass
            except ConnectionResetError: pass
    said = s.said()
    assert len(said) == n and all(x.startswith("problem ") and "internal" not in x for x in said), [x for x in said if "problem " not in x or "internal" in x][:5]


@case
def meddled(side, version, seed):
    """Somebody between the two changes one byte: no side takes it for good."""
    r = random.Random(seed)
    for _ in range(12):
        s = Server(*cert("s_p256")) if side == "server" else None
        e = Echo(context(True, "s_p256", version)) if side == "client" else None
        l = socket.create_server(("127.0.0.1", 0)); port = l.getsockname()[1]
        where = r.randrange(5, 700)

        def between():
            a, _ = l.accept(); b = socket.create_connection(("127.0.0.1", (s or e).port))

            def pump(x, y, spoils):
                seen = 0
                try:
                    while d := bytearray(x.recv(65536)):
                        if spoils and seen <= where < seen + len(d): d[where - seen] ^= 1 << (where % 8)
                        seen += len(d); y.sendall(d)
                except OSError: pass
                try: y.shutdown(socket.SHUT_WR)
                except OSError: pass
            t = threading.Thread(target=pump, args=(a, b, side == "server")); t.start(); pump(b, a, side == "client"); t.join(10); a.close(); b.close()
        m = threading.Thread(target=between); m.start()
        if side == "server":
            try:
                with context(False, version=version).wrap_socket(socket.create_connection(("127.0.0.1", port)), server_hostname="localhost") as k:
                    k.sendall(b"x" * 1000); k.settimeout(10); got = 0
                    while got < 1000 and (d := k.recv(5000)): got += len(d)
                    assert got < 1000, where
            except (ssl.SSLError, ConnectionError): pass
            said = s.said()
        else:
            said = client(port); e.t.join(20)
        m.join(10); l.close()
        assert said and "got 1000" not in said and "hangs" not in said and "internal" not in str(said), (where, said)


for c in ["aes-128-cbc", "aes-192-cbc", "aes-256-cbc"]:
    for h in ["hmacWithSHA1", "hmacWithSHA256", "hmacWithSHA512", "old"]: server_locked(f"locked_{c}_{h}", "open-me")
server_locked("locked_ec_old", "open-me")
server_locked("locked_aes-256-cbc_hmacWithSHA256", "", "there is no password")
for n in ("locked_aes-256-cbc_hmacWithSHA256", "locked_aes-256-cbc_old"): server_locked(n, "wrong", "DerError")
for v in (12, 13):
    for n in range(2): server_mangled(v, n)
    for side in ("server", "client"): meddled(side, v, 5)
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
                   ("s_rsa", None, "localhost", ""), ("fake", "ca", "localhost", "missing_basic_constraint"),
                   ("far", "ca", "localhost", "path_len_constraint_violated"), ("close", "ca", "localhost", ""),
                   ("forged", "ca", "localhost", "invalid_signature")]:
    client_judges(n, t, h, w)
for n in "l_in l_ip l_net l_dir l_mail l_deep".split(): client_judges(n, "ca", "localhost", "")
for n in "l_out l_ex l_star l_nonet l_no6 l_nodir l_exdir l_nomail l_nomail2 l_nouri l_nodeep".split(): client_judges(n, "ca", "localhost", "name_not_permitted")
client_judges("l_common", "ca", "www.elsewhere.com", "name_not_permitted")
for suite in SUITES12:
    server_resumes(suite)
    client_resumes(suite, "openssl"); client_resumes(suite, "loup")
for a, b in ("plain", "plain"), ("plain", "extended"), ("extended", "plain"): server_resumes_by_secret(a, b)
server_resumes_certified("good"); server_resumes_certified("off"); server_resumes_not("another"); server_resumes_not("suite"); client_resumes_off()
for n in "des3 des3_sha1 des3_old md5_des sha1_des des_old".split(): server_locked("locked_" + n, "open-me"); server_locked("locked_" + n, "wrong", "DerError")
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
