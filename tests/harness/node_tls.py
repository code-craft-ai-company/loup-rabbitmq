#!/usr/bin/env python3
"""A cluster whose nodes and tools speak TLS among themselves: python tests/harness/node_tls.py [test[,test]|all] [log dir]. Needs
`pip install pika` and the program openssl."""
import json, os, socket, ssl, subprocess, sys, tempfile, time, traceback
import cluster
from cluster import Cluster, Q, bodies, until
from members import confirmed, put

LOGS = None
PKI = None
HERE = os.path.dirname(os.path.abspath(__file__))


def option_file(ca="ca.pem", server="s_rsa", client="c_rsa", extra="", more_client=""):
    f = tempfile.NamedTemporaryFile("w", suffix=".config", delete=False)
    side = '{cacertfile, "%s/%s"}, {certfile, "%s/%s.crt"}, {keyfile, "%s/%s.key"}, {verify, verify_peer}, {secure_renegotiate, true}'
    f.write("[{server, [%s, {fail_if_no_peer_cert, true}%s]},\n {client, [%s%s]}].\n" % (
        side % (PKI, ca, PKI, server, PKI, server), extra, side % (PKI, ca, PKI, client, PKI, client), more_client))
    f.close()
    return f.name


def by_tls(options): return "-pa /usr/lib/ssl/ebin -proto_dist inet_tls -ssl_dist_optfile " + options


class Secret(Cluster):
    """`how`: the arguments of each node, "" for one without TLS."""
    def __init__(self, how, **kw):
        super().__init__(len(how), start=False, **kw)
        for n, a in zip(self.nodes, how): self.tell(n, a)

    def tell(self, n, arguments, tool=None):
        usual = type(n).environment
        n.environment = lambda: dict(usual(n), RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=arguments,
                                     RABBITMQ_CTL_ERL_ARGS=arguments if tool is None else tool)

    def launch(self):
        for n in self.nodes: n.launch()


def log_of(n):
    with open(n.log.name) as f: return f.read()


def running(n):
    code, out, err = n.tool("cluster_status", "--formatter", "json")
    return sorted(json.loads(out)["running_nodes"]) if code == 0 else (code, out, err)


def test_cluster():
    good = by_tls(option_file())
    with Secret([good] * 3) as c:
        c.start()
        a, b, d = c.nodes
        until(lambda: running(a), [n.name for n in c.nodes], 20)
        ch = confirmed(a)
        ch.queue_declare("q", durable=True, arguments=Q)
        ch.queue_declare("big", durable=True, arguments=dict(Q))
        put(ch, "q", "one", "two")
        # larger than a record of TLS, and than a buffer
        text = "x" * 3000000
        put(ch, "big", text, text[:16384], text[:16385])
        assert bodies(b.connect().channel(), "q") == ["one", "two"]
        assert [len(x) for x in bodies(d.connect().channel(), "big")] == [3000000, 16384, 16385]
        code, out, err = a.tool("listeners", script="rabbitmq-diagnostics")
        assert "protocol: clustering/ssl, purpose: inter-node and CLI tool communication over TLS" in out, (out, err)
        # what goes over the wire is TLS, and only for those who have a certificate
        how = ssl.create_default_context(cafile=PKI + "/ca.pem")
        how.load_cert_chain(PKI + "/c_rsa.crt", PKI + "/c_rsa.key")
        with socket.create_connection(("127.0.0.1", a.node_port), 5) as s, how.wrap_socket(s, server_hostname="localhost") as t:
            assert t.version() == "TLSv1.3"
        # a node goes and comes again
        b.kill()
        put(ch, "q", "three")
        b.launch(); b.wait()
        until(lambda: running(a), [n.name for n in c.nodes], 20)
        until(lambda: bodies(b.connect().channel(), "q"), ["three"], 20)


def test_tools():
    good, plain = by_tls(option_file()), ""
    with Secret([good]) as c:
        c.start()
        a = c.nodes[0]
        assert a.tool("status")[0] == 0
        for tool, why in ((plain, ""), (by_tls(option_file(ca="other.pem")), "unknown_ca"), (by_tls("/nowhere.config"), "cannot read /nowhere.config"),
                          (good.replace("inet_tls", "inet_tls -ssl_dist_opt client_depth x"), "client.depth")):
            c.tell(a, good, tool)
            code, out, err = a.tool("status")
            assert code != 0, (tool, out)
            if why: assert why in out + err, (why, out, err)
        c.tell(a, good)
        assert a.tool("status")[0] == 0
        assert "is connecting to the 'clustering/ssl' listener without using TLS" in log_of(a), log_of(a)


def test_who_may_not_join():
    good = by_tls(option_file())
    other = by_tls(option_file(ca="other.pem", server="bad", client="bad"))
    with Secret([good, good, other, ""]) as c:
        c.launch()
        a = c.nodes[0]
        # the good ones know each other, and wait for the others in vain
        until(lambda: "waiting to hear from rabbit-2@localhost, rabbit-3@localhost before beginning a cluster" in log_of(a), True, 25)
        assert "unknown_ca" in log_of(a) and "listener without using TLS" in log_of(a), log_of(a)


def test_names_must_match():
    # the node's certificate is of another host
    named = by_tls(option_file(server="named"))
    with Secret([named, named]) as c:
        c.launch()
        time.sleep(6)
        code, out, err = c.nodes[0].tool("status")
        assert code != 0 and "hostname_check_failed" in out + err or "handshake_failure" in out + err, (code, out, err)
    # unless nobody looks
    lax = by_tls(option_file(server="named", more_client=", {server_name_indication, disable}"))
    with Secret([lax, lax]) as c:
        c.start()
        until(lambda: running(c.nodes[0]), [n.name for n in c.nodes], 20)


def test_cannot_start():
    for arguments, why in ((by_tls("/nowhere.config"), "cannot read /nowhere.config"),
                           ("-proto_dist inet_tls -ssl_dist_opt server_certfile /nowhere.pem", "ssl_dist_opt.server.certfile invalid"),
                           ("-proto_dist inet_tls -ssl_dist_opt server_dhfile /x", "not ported")):
        with Secret([arguments]) as c:
            c.launch()
            n = c.nodes[0]
            assert n.process.wait(10) == 1
            assert "cannot start with TLS between nodes" in log_of(n) and why in log_of(n), log_of(n)


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else tempfile.mkdtemp()
    cluster.LOGS = LOGS
    PKI = tempfile.mkdtemp(prefix="pki-")
    subprocess.run(["bash", os.path.join(HERE, "tls_pki.sh"), PKI], check=True, capture_output=True)
    bad = 0
    tests = [(n, f) for n, f in list(globals().items()) if n.startswith("test_") and (only == "all" or n[5:] in only.split(","))]
    for n, f in tests:
        for old in os.listdir(LOGS):
            if old.startswith("node") and old.endswith(".log"): os.remove(os.path.join(LOGS, old))
        try:
            f()
            print("ok", n[5:], flush=True)
        except BaseException:
            bad += 1
            print("FAILED", n[5:] + "\n" + traceback.format_exc(), flush=True)
    print(len(tests), "tests,", bad, "failed")
    sys.exit(1 if bad or not tests else 0)
