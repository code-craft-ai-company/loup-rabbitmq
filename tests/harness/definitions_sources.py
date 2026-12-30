#!/usr/bin/env python3
"""Definitions that a node takes when it starts: from files, directories and web servers, and only if they are new.
python tests/harness/definitions_sources.py [test[,test]|all] [log dir]. Needs `openssl`."""
import base64, contextlib, http.server, json, os, shutil, ssl, subprocess, sys, tempfile, threading, traceback, urllib.request
from broker import Broker

LOGS = None
KEYS = None
HERE = os.path.dirname(os.path.abspath(__file__))


def definitions(vhost, **more):
    d = {"rabbitmq_version": "4.4.2", "vhosts": [{"name": vhost}],
         "users": [{"name": "guest", "password": "guest", "tags": ["administrator"]}],
         "permissions": [{"user": "guest", "vhost": vhost, "configure": ".*", "write": ".*", "read": ".*"}],
         "queues": [{"name": "q-" + vhost, "vhost": vhost, "durable": True, "auto_delete": False, "arguments": {}}]}
    d.update(more)
    return json.dumps(d)


@contextlib.contextmanager
def running(name, config, plugins=(), fails=None):
    b = Broker(os.path.join(LOGS, "definitions-%s.log" % name), config=config, plugins=plugins, start=False)
    try:
        if fails is None:
            b.start()
        else:
            try:
                b.start()
            except RuntimeError:
                assert fails in logged(b), logged(b)[-3000:]
            else:
                raise AssertionError("it started")
        yield b
    finally:
        b.stop()


def logged(b):
    with open(b.log.name) as f: return f.read()


def ctl(b, *args, code=0):
    got, out, err = b.tool(*args)
    assert got == code, (args, got, out, err)
    return out


def vhosts(b): return sorted(ctl(b, "list_vhosts", "--silent", "--no-table-headers").split())


@contextlib.contextmanager
def files(**named):
    d = tempfile.mkdtemp(prefix="definitions-")
    try:
        for n, text in named.items():
            with open(os.path.join(d, n), "w") as f: f.write(text)
        yield d
    finally:
        shutil.rmtree(d)


class Web(http.server.BaseHTTPRequestHandler):
    says, asked = {}, []
    def log_message(self, *a): pass
    def do_GET(self):
        self.asked.append((self.path, self.headers.get("authorization")))
        status, headers, body = self.says.get(self.path, (404, {}, ""))
        self.send_response(status)
        for k, v in headers.items(): self.send_header(k, v)
        self.send_header("content-length", str(len(body.encode())))
        self.end_headers()
        self.wfile.write(body.encode())


@contextlib.contextmanager
def web(says, certificate="s_rsa"):
    Web.says, Web.asked = says, []
    s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Web)
    if certificate:
        c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        c.load_cert_chain(os.path.join(KEYS, certificate + ".crt"), os.path.join(KEYS, certificate + ".key"))
        s.socket = c.wrap_socket(s.socket, server_side=True)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    try:
        yield s.server_address[1]
    finally:
        s.shutdown()
        s.server_close()


def test_directory():
    # whatever the files are called, in the order of their names
    with files(b_=definitions("two"), **{"a.json": definitions("one")}) as d:
        with running("directory", "load_definitions = %s\n" % d) as b:
            assert vhosts(b) == ["one", "two"], vhosts(b)
            text = logged(b)
            assert "Applying definitions from directory " + d in text
            assert text.index("from file at '%s/a.json'" % d) < text.index("from file at '%s/b_'" % d)
            assert "Asked to import definitions. Acting user: rmq-internal" in text and "Importing concurrently 1 vhosts..." in text
        with open(os.path.join(d, "c"), "w") as f: f.write("[")
        with running("bad", "load_definitions = %s\n" % d, fails="cannot import the definitions"): pass


def test_backend():
    with files(a=definitions("one"), m=definitions("managed")) as d:
        with running("local", "definitions.import_backend = local_filesystem\ndefinitions.local.path = %s/a\n" % d) as b:
            assert vhosts(b) == ["one"], vhosts(b)
        with running("two", "load_definitions = %s/a\nmanagement.load_definitions = %s/m\n" % (d, d), ["rabbitmq_management"]) as b:
            assert vhosts(b) == ["managed", "one"], vhosts(b)
        with running("none", "definitions.local.path = %s/a\n" % d,
                     fails="definition import source is configured but definitions.import_backend is not set"): pass


def test_skip_if_unchanged():
    for algorithm in "sha", "sha256":
        with files(a=definitions("one")) as d:
            config = ("definitions.import_backend = local\ndefinitions.local.path = %s/a\ndefinitions.skip_if_unchanged = true\n"
                      "definitions.hashing.algorithm = %s\n" % (d, algorithm))
            with running("skip-" + algorithm, config, ["rabbitmq_management"]) as b:
                ctl(b, "delete_vhost", "one")
                b.restart()
                assert vhosts(b) == []
                assert "Hash value of imported definitions matches current contents" in logged(b)
                with open(os.path.join(d, "a"), "w") as f: f.write(definitions("three"))
                b.restart()
                assert vhosts(b) == ["three"], vhosts(b)
                # it is kept to itself
                assert "imported_definition_hash_value" not in ctl(b, "export_definitions", "-")
                # what an administrator sends is hashed by what it says
                path = os.path.join(d, "sent.json")
                sent = json.loads(definitions("sent"))
                with open(path, "w") as f: json.dump(sent, f)
                ctl(b, "import_definitions", path, "--skip-if-unchanged")
                ctl(b, "delete_vhost", "sent")
                with open(path, "w") as f: json.dump(sent, f, indent=2, sort_keys=True)
                ctl(b, "import_definitions", path, "--skip-if-unchanged")
                assert vhosts(b) == ["three"], vhosts(b)
                assert "Submitted definition content hash matches the stored one: " in logged(b)
                ctl(b, "import_definitions", path)
                assert vhosts(b) == ["sent", "three"], vhosts(b)
    # without it they are taken each time
    with files(a=definitions("one")) as d:
        with running("again", "load_definitions = %s/a\n" % d) as b:
            ctl(b, "delete_vhost", "one")
            b.restart()
            assert vhosts(b) == ["one"]


def test_cluster_size():
    with files(a=definitions("one")) as d:
        config = "load_definitions = %s/a\ncluster_formation.target_cluster_size_hint = 3\n" % d
        with running("size", config) as b:
            assert vhosts(b) == ["one"]
            assert ctl(b, "list_queues", "-p", "one", "--silent", "--no-table-headers") == ""
            assert ("There are fewer than target cluster size (3) nodes online, skipping queue and binding import from definitions"
                    in logged(b))


def test_https():
    says = {"/d.json": (200, {}, definitions("web")), "/away": (302, {"location": "/d.json"}, "")}
    base = "definitions.import_backend = https\ndefinitions.tls.versions.1 = tlsv1.2\ndefinitions.tls.log_level = error\n"
    trusted = "definitions.tls.cacertfile = %s\ndefinitions.tls.verify = verify_peer\n" % os.path.join(KEYS, "ca.pem")
    with web(says) as port:
        url = "definitions.https.url = https://%slocalhost:%d/%s\n"
        with running("https", base + trusted + url % ("me:s3cret@", port, "d.json") + "definitions.skip_if_unchanged = true\n") as b:
            assert vhosts(b) == ["web"], vhosts(b)
            assert Web.asked == [("/d.json", "Basic " + base64.b64encode(b"me:s3cret").decode())], Web.asked
            assert ctl(b, "list_queues", "-p", "web", "--silent", "--no-table-headers").split() == ["q-web", "0"]
            ctl(b, "delete_vhost", "web")
            b.restart()
            assert vhosts(b) == [] and "matches current contents" in logged(b)
            says["/d.json"] = (200, {}, definitions("newer"))
            b.restart()
            assert vhosts(b) == ["newer"], vhosts(b)
            assert "s3cret" not in logged(b)
        with running("redirected", base + trusted + url % ("", port, "away")) as b:
            assert vhosts(b) == ["newer"], vhosts(b)
        with running("absent", base + trusted + url % ("", port, "none"), fails="URL request failed with response code 404"): pass
        says["/away"] = (302, {"location": "http://localhost:1/d.json"}, "")
        with running("insecure", base + trusted + url % ("", port, "away"),
                     fails='{redirect_to_insecure_uri,"http://localhost:1/d.json"}'): pass
        says["/away"] = (302, {}, "")
        with running("nowhere", base + trusted + url % ("", port, "away"), fails="could_not_read_defs"): pass
        # an authority that nobody knows
        with running("unknown", base + url % ("", port, "d.json"), fails="could_not_read_defs"): pass
        with running("unasked", base + "definitions.tls.verify = verify_none\n" + url % ("", port, "d.json")) as b:
            assert vhosts(b) == ["newer"]


def test_http():
    with web({"/d.json": (200, {}, definitions("plain"))}, None) as port:
        with running("http", "definitions.import_backend = http\ndefinitions.https.url = http://127.0.0.1:%d/d.json\n" % port) as b:
            assert vhosts(b) == ["plain"]


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("TMPDIR", "/tmp")
    KEYS = tempfile.mkdtemp(prefix="definitions-keys-")
    subprocess.run(["bash", os.path.join(HERE, "tls_pki.sh"), KEYS], check=True, stdout=subprocess.DEVNULL)
    bad = 0
    tests = [(n, f) for n, f in list(globals().items()) if n.startswith("test_") and (only == "all" or n[5:] in only.split(","))]
    for n, f in tests:
        try:
            f()
            print("ok", n[5:], flush=True)
        except BaseException:
            bad += 1
            print("FAILED", n[5:] + "\n" + traceback.format_exc(), flush=True)
    shutil.rmtree(KEYS)
    print(len(tests), "tests,", bad, "failed")
    sys.exit(1 if bad or not tests else 0)
