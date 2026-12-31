#!/usr/bin/env python3
"""Peer discovery with a real etcd and a real Consul, and with an AWS and a name server that are played here.
Usage: peer_discovery.py [all|<test>,...] LOGDIR, as root; `etcd`, `etcdctl` and `consul` have to be on the PATH or in DISCOVERY_TOOLS.
Runs in a mount namespace of its own, where this file is the only name server and its authority is the only one that is trusted."""
import json, os, shutil, socket, ssl, struct, subprocess, sys, tempfile, threading, time, traceback, urllib.parse, urllib.request
from broker import Broker
from cluster import until
from ports import free_port

HERE = os.path.dirname(os.path.abspath(__file__))
TESTS, LOGS, KEYS = [], None, None
PATH = os.environ.get("DISCOVERY_TOOLS", "") + ":" + os.environ["PATH"]


def test(f):
    TESTS.append(f)
    return f


def program(name):
    p = shutil.which(name, path=PATH)
    assert p, "there is no " + name + " here"
    return p


class Peer(Broker):
    """A node that knows of no other one but by its backend. Without an `address` it is told apart by its port."""

    def __init__(self, name, config, plugins, address="", port=0, more=None):
        self.name, self.more = name, more or {}
        super().__init__(os.path.join(LOGS, name + ".log"), plugins=plugins, config=config + (
            "distribution.listener.interface = %s\n" % address if address else ""), start=False)
        if port: self.node_port = port
        self.log_path = self.log.name

    def environment(self):
        e = super().environment()
        # (they come before what the configuration says)
        e = {k: v for k, v in e.items() if not k.startswith("AWS_") and k not in ("HTTP_PROXY", "HTTPS_PROXY", "PROXY_EXCLUSIONS")}
        e.update(RABBITMQ_NODENAME=self.name, RABBITMQ_ERLANG_COOKIE="a secret for tests", **self.more)
        return e

    def logged(self, text):
        self.log.flush()
        with open(self.log_path) as f:
            return text in f.read()

    def running(self):
        code, out, err = self.tool("cluster_status", "--formatter", "json")
        assert code == 0, err
        s = json.loads(out)
        return sorted(s["running_nodes"]), sorted(s["disk_nodes"])


class Peers:
    def __init__(self, *peers):
        self.all = peers

    def __enter__(self):
        try:
            for p in self.all: p.launch()
            for p in self.all: p.wait()
        except BaseException:
            self.__exit__()
            raise
        return self.all

    def __exit__(self, *_):
        for p in self.all: p.stop()


def together(peers, seconds=40):
    names = sorted(p.name for p in peers)
    for p in peers:
        def look():
            try: return p.running()
            except AssertionError as e: return str(e)
        until(look, (names, names), seconds)


class Server:
    """etcd or Consul."""

    def __init__(self, name, args, port, ready, env=None):
        self.name, self.args, self.port, self.ready, self.env = name, args, port, ready, dict(os.environ, **(env or {}))
        self.home = tempfile.mkdtemp(prefix="loup-rabbitmq-")
        self.start()

    def start(self):
        with open(os.path.join(LOGS, self.name + ".log"), "a") as log:
            self.process = subprocess.Popen([program(self.name)] + self.args, cwd=self.home, stdout=log, stderr=subprocess.STDOUT,
                                            env=self.env)
        end = time.time() + 30
        while True:
            try:
                if self.ready(): return
            except (OSError, subprocess.CalledProcessError):
                pass
            assert self.process.poll() is None and time.time() < end, self.name + " does not start"
            time.sleep(0.1)

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            self.process.wait(20)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()
        shutil.rmtree(self.home, ignore_errors=True)


class Etcd(Server):
    def __init__(self, tls=False):
        port, other = free_port(), free_port()
        self.url = "%s://localhost:%d" % ("https" if tls else "http", port)
        args = ["--listen-client-urls", self.url.replace("localhost", "127.0.0.1"), "--advertise-client-urls", self.url,
                "--listen-peer-urls", "http://127.0.0.1:%d" % other, "--initial-advertise-peer-urls", "http://127.0.0.1:%d" % other,
                "--initial-cluster", "default=http://127.0.0.1:%d" % other, "--data-dir", "data"]
        self.flags = ["--endpoints", self.url]
        if tls:
            args += ["--cert-file", KEYS + "/s_rsa.crt", "--key-file", KEYS + "/s_rsa.key", "--client-cert-auth",
                     "--trusted-ca-file", KEYS + "/ca.pem"]
            self.flags += ["--cert", KEYS + "/c_rsa.crt", "--key", KEYS + "/c_rsa.key", "--cacert", KEYS + "/ca.pem"]
        super().__init__("etcd", args, port, lambda: self.ctl("endpoint", "health") is not None)

    def ctl(self, *args):
        return subprocess.run([program("etcdctl")] + self.flags + list(args), check=True, capture_output=True, text=True,
                              env=dict(os.environ, ETCDCTL_API="3"), timeout=20).stdout

    def nodes(self, prefix="/rabbitmq/discovery/rabbitmq/clusters/default/nodes"):
        out = self.ctl("get", prefix, "--prefix", "--print-value-only").split("\n")
        return sorted(json.loads(x)["node"] for x in out if x)


BACKEND = "cluster_formation.peer_discovery_backend = %s\n"


def etcd_peer(etcd, i, more=""):
    return Peer("etcd-%d@localhost" % i, BACKEND % "etcd" + "cluster_formation.etcd.host = localhost\ncluster_formation.etcd.port = %d\n"
                "log.console.level = debug\n" % etcd.port + more, ["rabbitmq_peer_discovery_etcd"])


@test
def etcd_brings_nodes_together():
    with Etcd() as etcd, Peers(*[etcd_peer(etcd, i, "cluster_formation.etcd.node_ttl = 6\n") for i in range(3)]) as peers:
        together(peers)
        names = [p.name for p in peers]
        assert etcd.nodes() == names, etcd.nodes()
        locks = etcd.ctl("get", "/rabbitmq/locks", "--prefix", "--keys-only").strip()
        assert locks == "", "a lock is left: " + locks
        time.sleep(8)
        assert etcd.nodes() == names, "a lease was not renewed"
        peers[2].kill()
        until(etcd.nodes, names[:2], 15)
        peers[2].start()
        together(peers)
        until(etcd.nodes, names)
        # etcd is gone for a while
        etcd.stop()
        time.sleep(4)
        together(peers, 1)
        etcd.start()
        until(etcd.nodes, names, 20)


@test
def etcd_with_tls_and_a_user():
    with Etcd(tls=True) as etcd:
        for c in (["user", "add", "root:top"], ["user", "add", "rmq:secret"], ["role", "add", "r"],
                  ["role", "grant-permission", "r", "--prefix=true", "readwrite", "/rabbitmq"], ["user", "grant-role", "rmq", "r"],
                  ["user", "grant-role", "root", "root"], ["auth", "enable"]):
            etcd.ctl(*c)
        etcd.flags += ["--user", "root:top"]
        more = "cluster_formation.etcd.username = rmq\ncluster_formation.etcd.password = %s\n"
        for k, v in dict(cacertfile="ca.pem", certfile="c_p256.crt", keyfile="c_p256.key").items():
            more += "cluster_formation.etcd.ssl_options.%s = %s/%s\n" % (k, KEYS, v)
        more += "cluster_formation.etcd.ssl_options.verify = verify_peer\ncluster_formation.etcd.key_prefix = own\n" \
                "cluster_formation.etcd.cluster_name = blue\ncluster_formation.discovery_retry_limit = 2\n"
        with Peers(*[etcd_peer(etcd, i, more % "secret") for i in range(2)]) as peers:
            together(peers)
            assert etcd.nodes("/rabbitmq/discovery/own/clusters/blue/nodes") == [p.name for p in peers]
        with Peers(etcd_peer(etcd, 7, more % "wrong")) as (p,):
            until(lambda: p.logged("could not discover and join another node; proceeding as a standalone node"), True, 30)
            assert not p.logged("password wrong")


@test
def no_etcd_there():
    class Nobody: port = free_port()
    with Peers(etcd_peer(Nobody, 0, "cluster_formation.discovery_retry_limit = 2\n")) as (p,):
        until(lambda: p.logged("proceeding as a standalone node"), True, 30)
        together([p])
        assert p.logged("failed to connect to endpoint localhost:%d" % Nobody.port)


class Consul(Server):
    def __init__(self):
        port, others = free_port(), [free_port() for _ in range(3)]
        super().__init__("consul", ["agent", "-dev", "-node", "this", "-bind", "127.0.0.1", "-client", "127.0.0.1", "-http-port", str(port),
                                    "-dns-port", "-1", "-grpc-port", "-1", "-grpc-tls-port", "-1", "-server-port", str(others[0]),
                                    "-serf-lan-port", str(others[1]), "-serf-wan-port", str(others[2])], port,
                         lambda: self.get("/v1/status/leader") != "", {"CONSUL_CHECKPOINT_DISABLE": "1"})

    def get(self, path):
        with urllib.request.urlopen("http://127.0.0.1:%d%s" % (self.port, path), timeout=5) as r:
            return json.load(r)

    def nodes(self, query="?passing"):
        return sorted(x["Service"]["Meta"]["erlang-node-name"] for x in self.get("/v1/health/service/rabbitmq" + query))


def consul_peer(consul, i, more=""):
    return Peer("consul-%d@localhost" % i, BACKEND % "consul" + "cluster_formation.consul.host = localhost\n"
                "cluster_formation.consul.port = %d\ncluster_formation.consul.svc_id = node-%d\n"
                "cluster_formation.consul.svc_ttl = 10\nlog.console.level = debug\n" % (consul.port, i) + more,
                ["rabbitmq_peer_discovery_consul"])


@test
def consul_brings_nodes_together():
    with Consul() as consul, Peers(*[consul_peer(consul, i, "cluster_formation.consul.svc_tags.a = one\n") for i in range(3)]) as peers:
        together(peers)
        names = [p.name for p in peers]
        until(consul.nodes, names)
        one = consul.get("/v1/health/service/rabbitmq")[0]["Service"]
        assert one["Port"] == 5672 and one["Tags"] == ["one"], one
        time.sleep(12)
        assert consul.nodes() == names, "a check was not passed"
        held = [k for k in consul.get("/v1/kv/?recurse") if k.get("Session")]
        assert held == [], held
        peers[1].process.terminate()
        peers[1].process.wait(10)
        assert consul.nodes("") == [names[0], names[2]], "it did not leave"
        peers[1].start()
        together(peers)
        # Consul forgets all of it
        consul.stop()
        consul.start()
        # (an agent whose word to its server failed says it again only within a minute)
        until(consul.nodes, names, 100)


@test
def consul_and_two_clusters():
    of = lambda i, c: consul_peer(consul, i, "cluster_formation.consul.cluster_name = %s\n" % c)
    with Consul() as consul, Peers(of(0, "red"), of(1, "blue"), of(2, "red"), of(3, "blue")) as (a, b, c, d):
        together([a, c])
        together([b, d])


class Names:
    """A name server: `have` maps a name to addresses, and an address to its name."""

    def __init__(self):
        self.have, self.asked = {}, []
        self.listener = socket.create_server(("127.0.0.1", 53))
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            c, _ = self.listener.accept()
            threading.Thread(target=self.answer, args=(c,), daemon=True).start()

    def answer(self, c):
        with c, c.makefile("rb") as f:
            while True:
                head = f.read(2)
                if len(head) < 2: return
                q = f.read(struct.unpack(">H", head)[0])
                words, i = [], 12
                while q[i]:
                    words.append(q[i + 1:i + 1 + q[i]].decode())
                    i += 1 + q[i]
                name, kind = ".".join(words), struct.unpack(">H", q[i + 1:i + 3])[0]
                self.asked.append((name, kind))
                found = self.have.get(name)
                data = []
                if kind == 1: data = [socket.inet_aton(a) for a in found or []]
                elif kind == 12 and found: data = [b"".join(bytes([len(w)]) + w.encode() for w in found.split(".")) + b"\0"]
                a = q[:2] + (b"\x81\x80" if found else b"\x81\x83") + struct.pack(">HHHH", 1, len(data), 0, 0) + q[12:i + 5]
                for d in data: a += b"\xc0\x0c" + struct.pack(">HHIH", kind, 1, 1, len(d)) + d
                c.sendall(struct.pack(">H", len(a)) + a)

    def host(self, name, address):
        self.have[name] = [address]
        self.have[".".join(reversed(address.split("."))) + ".in-addr.arpa"] = name


@test
def names_bring_nodes_together():
    port = free_port()
    hosts = ["one.internal", "two.internal", "three.internal"]
    for i, h in enumerate(hosts): NAMES.host(h, "127.0.1.%d" % (i + 1))
    NAMES.have["seed.internal"] = ["127.0.1.%d" % (i + 1) for i in range(3)]
    config = BACKEND % "dns" + "cluster_formation.dns.hostname = seed.internal\n"
    with Peers(*[Peer("rabbit@" + h, config, [], "127.0.1.%d" % (i + 1), port) for i, h in enumerate(hosts)]) as peers:
        together(peers)


@test
def a_stateful_set():
    port = free_port()
    hosts = ["srv-%d.nodes.default" % i for i in range(3)]
    for i, h in enumerate(hosts): NAMES.host(h, "127.0.2.%d" % (i + 1))
    config = BACKEND % "k8s" + "cluster_formation.k8s.host = ignored\n"
    a, b, c = [Peer("rabbit@" + h, config, ["rabbitmq_peer_discovery_k8s"], "127.0.2.%d" % (i + 1), port) for i, h in enumerate(hosts)]
    try:
        for p in (b, c): p.launch()
        time.sleep(8)
        for p in (b, c):
            assert p.alive() and not p.logged("vhost"), "it began without the first"
        with Peers(a): together([a, b, c])
    finally:
        for p in (b, c): p.stop()


class Aws:
    """A proxy behind which are EC2, its autoscaling and the web server that every instance has."""

    def __init__(self):
        self.instances, self.asked, self.fails, self.key = [], [], 0, "AKIDEXAMPLE"
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.load_cert_chain(KEYS + "/aws.crt", KEYS + "/aws.key")
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            c, a = self.listener.accept()
            threading.Thread(target=self.answer, args=(c,), daemon=True).start()

    def read(self, c):
        data = b""
        while b"\r\n\r\n" not in data:
            more = c.recv(65536)
            if not more: return "", {}
            data += more
        lines = data.split(b"\r\n\r\n")[0].decode().split("\r\n")
        return lines[0], {k.lower(): v.strip() for k, v in (x.split(":", 1) for x in lines[1:])}

    def answer(self, c):
        try:
            with c:
                line, headers = self.read(c)
                if line.startswith("CONNECT "):
                    self.asked.append(line)
                    c.sendall(b"HTTP/1.1 200 OK\r\n\r\n")
                    c = self.context.wrap_socket(c, server_side=True)
                    line, headers = self.read(c)
                if not line: return
                status, body = self.say(line, headers)
                c.sendall(("HTTP/1.1 %d X\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s" % (status, len(body), body)).encode())
        except OSError:
            pass

    def say(self, line, headers):
        method, target, _ = line.split(" ")
        self.asked.append(method + " " + target)
        u = urllib.parse.urlsplit(target)
        if u.netloc == "169.254.169.254":
            what = u.path[len("/latest/"):]
            if what == "api/token": return 200, "imds-token"
            if headers.get("x-aws-ec2-metadata-token") != "imds-token": return 401, ""
            if what == "meta-data/placement/availability-zone": return 200, "us-east-1b"
            if what == "meta-data/instance-id": return 200, self.instances[0][0]
            if what == "meta-data/iam/security-credentials": return 200, "Bob"
            if what.endswith("/Bob"):
                return 200, json.dumps(dict(AccessKeyId=self.key, SecretAccessKey="s", Token="t", Expiration=time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600))))
            return 404, ""
        if self.fails:
            self.fails -= 1
            return 503, "later"
        if not headers.get("authorization", "").startswith("AWS4-HMAC-SHA256 Credential=" + self.key + "/"): return 403, "who?"
        q = dict(urllib.parse.parse_qsl(u.query))
        if q["Action"] == "DescribeAutoScalingInstances":
            members = "".join("<member><InstanceId>%s</InstanceId><AutoScalingGroupName>%s</AutoScalingGroupName></member>" % (i, g)
                              for i, g, _ in self.instances)
            return 200, "<R><DescribeAutoScalingInstancesResult><AutoScalingInstances>%s</AutoScalingInstances>" \
                        "</DescribeAutoScalingInstancesResult></R>" % members
        ids = [v for k, v in q.items() if k.startswith("InstanceId.")]
        items = "".join("<item><instancesSet><item><instanceId>%s</instanceId><privateIpAddress>%s</privateIpAddress></item>"
                        "</instancesSet></item>" % (i, a) for i, _, a in self.instances if not ids or i in ids)
        return 200, "<R><reservationSet>%s</reservationSet></R>" % items


def aws_peers(aws, net, count, more):
    port = free_port()
    config = BACKEND % "aws" + "cluster_formation.aws.use_private_ip = true\nlog.console.level = debug\n" + more + \
        "cluster_formation.proxy.http_proxy = 127.0.0.1:%d\ncluster_formation.proxy.https_proxy = 127.0.0.1:%d\n" % (aws.port, aws.port)
    addresses = ["127.0.%d.%d" % (net, i + 1) for i in range(count)]
    return [Peer("rabbit@" + a, config, ["rabbitmq_peer_discovery_aws"], a, port) for a in addresses]


@test
def aws_by_tags_and_without_those_that_are_gone():
    aws = Aws()
    aws.instances = [("i-%d" % i, "", "127.0.3.%d" % (i + 1)) for i in range(3)]
    aws.fails = 2
    peers = aws_peers(aws, 3, 3, "cluster_formation.aws.region = eu-west-1\ncluster_formation.aws.access_key_id = AKIDEXAMPLE\n"
                      "cluster_formation.aws.secret_key = s\ncluster_formation.aws.instance_tags.service = rabbitmq\n"
                      "cluster_formation.node_cleanup.interval = 3\ncluster_formation.node_cleanup.only_log_warning = false\n")
    with Peers(*peers):
        together(peers)
        assert "CONNECT ec2.eu-west-1.amazonaws.com:443 HTTP/1.1" in aws.asked, aws.asked[:9]
        peers[2].kill()
        time.sleep(8)
        assert len(peers[0].running()[1]) == 3, "it is known to AWS"
        aws.instances.pop()
        names = [p.name for p in peers[:2]]
        until(lambda: peers[0].running(), (names, names), 30)
        assert any(p.logged("removing unknown node rabbit@127.0.3.3 from the cluster") for p in peers[:2])


@test
def aws_by_autoscaling_groups():
    aws = Aws()
    aws.instances = [("i-0", "mine", "127.0.4.1"), ("i-1", "mine", "127.0.4.2"), ("i-2", "other", "127.0.4.3")]
    peers = aws_peers(aws, 4, 2, "cluster_formation.aws.use_autoscaling_group = true\n")
    with Peers(*peers):
        together(peers)
        assert "PUT http://169.254.169.254/latest/api/token" in aws.asked
        assert not any(p.logged("127.0.4.3") for p in peers)


@test
def refusals():
    for config, want in ((BACKEND % "consul", "the plugin rabbitmq_peer_discovery_consul is not enabled"),
                         (BACKEND % "zookeeper", "there is no backend zookeeper"),
                         ("cluster_formation.consul.port = x\n", "cluster_formation.consul.port")):
        p = Peer("refused@localhost", config, [])
        try:
            p.launch()
            assert p.process.wait(10) == 1
            assert p.logged(want), open(p.log_path).read()
        finally:
            p.stop()


if __name__ == "__main__":
    if os.environ.get("DISCOVERY_ALONE") != "1":
        os.execvpe("unshare", ["unshare", "-m", sys.executable] + sys.argv, dict(os.environ, DISCOVERY_ALONE="1"))
    sys.stdout.reconfigure(line_buffering=True)
    wanted, LOGS = sys.argv[1].split(","), os.path.abspath(sys.argv[2])
    os.makedirs(LOGS, exist_ok=True)
    KEYS = tempfile.mkdtemp(prefix="loup-rabbitmq-")
    subprocess.run(["bash", os.path.join(HERE, "tls_pki.sh"), KEYS], check=True, stdout=subprocess.DEVNULL)
    subprocess.run("""cd %s; openssl req -new -newkey rsa:2048 -nodes -keyout aws.key -subj /CN=aws -out aws.csr 2>/dev/null
        echo 'subjectAltName=DNS:*.eu-west-1.amazonaws.com,DNS:*.us-east-1.amazonaws.com' > aws.ext
        openssl x509 -req -in aws.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 -extfile aws.ext -out aws.crt 2>/dev/null
        echo 'nameserver 127.0.0.1' > resolv.conf""" % KEYS, shell=True, check=True)
    subprocess.run(["mount", "--make-rprivate", "/"], check=True)
    subprocess.run(["mount", "--bind", KEYS + "/resolv.conf", "/etc/resolv.conf"], check=True)
    subprocess.run(["mount", "--bind", KEYS + "/ca.pem", os.path.realpath("/etc/ssl/certs/ca-certificates.crt")], check=True)
    NAMES = Names()
    unknown = set(wanted) - {t.__name__ for t in TESTS} - {"all"}
    if unknown: sys.exit("no such test: " + ", ".join(sorted(unknown)))
    failed = 0
    for t in TESTS:
        if wanted != ["all"] and t.__name__ not in wanted: continue
        at = time.time()
        try:
            t()
            print("ok %s (%.1f s)" % (t.__name__, time.time() - at))
        except Exception:
            failed += 1
            print("FAILED " + t.__name__)
            traceback.print_exc()
    shutil.rmtree(KEYS, ignore_errors=True)
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)
