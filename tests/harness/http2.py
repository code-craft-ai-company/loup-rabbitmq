#!/usr/bin/env python3
"""HTTP/2 at the web listeners, with real clients: the management interface and the metrics without TLS, by prior knowledge and by an
upgrade, and Web MQTT and Web STOMP with TLS, where WebSockets are streams of one connection. Needs `node`, `curl` and `openssl`; run
tools/build.sh first. Usage: http2.py all|<test>… LOGDIR"""
import json, os, shutil, ssl, socket, subprocess, sys, tempfile, threading, time, traceback
from broker import Broker
from ports import free_port

HERE = os.path.dirname(os.path.abspath(__file__))
KEYS = tempfile.mkdtemp(prefix="loup-http2-")
P = {n: free_port() for n in "api apis metrics mqtts stomps".split()}
B, TESTS = None, []


def test(f):
    TESTS.append((f.__name__, f))
    return f


def key(name): return os.path.join(KEYS, name)


def options(prefix):
    files = [("cacertfile", "ca.pem"), ("certfile", "s_rsa.crt"), ("keyfile", "s_rsa.key")]
    return "".join("%s.%s = %s\n" % (prefix, k, key(f)) for k, f in files)


def node(name, **more):
    more.setdefault("ca", key("ca.pem"))
    r = subprocess.run(["node", os.path.join(HERE, "http2_client.cjs"), name, json.dumps(more)],
        capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr + r.stdout


def curl(*args):
    r = subprocess.run(["curl", "-sS", "--noproxy", "*", "-m", "10", "-u", "guest:guest", "-w", " %{http_version} %{http_code}", *args],
        capture_output=True, text=True)
    return (r.stdout + r.stderr).strip()


def agreed(port, *offered, version=None):
    c = ssl.create_default_context(cafile=key("ca.pem"))
    if offered: c.set_alpn_protocols(list(offered))
    if version: c.minimum_version = c.maximum_version = version
    with c.wrap_socket(socket.create_connection(("127.0.0.1", port), 10), server_hostname="localhost") as s:
        return s.selected_alpn_protocol()


@test
def management(): node("management", port=P["api"])
@test
def large_bodies(): node("large_bodies", port=P["api"])
@test
def metrics(): node("metrics", port=P["metrics"])
@test
def web_mqtt(): node("web_mqtt", port=P["mqtts"], api=P["api"])
@test
def web_stomp(): node("web_stomp", port=P["stomps"], api=P["api"])
@test
def refusals(): node("refusals", port=P["mqtts"], stomp=P["stomps"])


@test
def with_curl():
    url = "http://127.0.0.1:%d/api/whoami" % P["api"]
    for how in ["--http2", "--http2-prior-knowledge"]:
        out = curl(how, url)
        assert out.startswith('{"name":"guest"') and out.endswith(" 2 200"), (how, out)
    # (a body is not to come with the request that asks for the change)
    out = curl("--http2", "-X", "PUT", "-H", "content-type: application/json", "-d", "{}", "http://127.0.0.1:%d/api/vhosts/two" % P["api"])
    assert out.endswith("1.1 201"), out
    # the management interface agrees on nothing over TLS
    out = curl("--http2", "--cacert", key("ca.pem"), "https://localhost:%d/api/whoami" % P["apis"])
    assert out.startswith('{"name":"guest"') and out.endswith(" 1.1 200"), out


@test
def what_is_agreed_on():
    for version in [ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3]:
        for port in [P["mqtts"], P["stomps"]]:
            assert agreed(port, "http/1.1", "h2", version=version) == "h2"
            assert agreed(port, "http/1.1", version=version) == "http/1.1"
            assert agreed(port, version=version) is None
            try:
                agreed(port, "spdy/3", version=version)
                raise AssertionError("a protocol that is not spoken")
            except ssl.SSLError as e: assert "no application protocol" in str(e).lower().replace("_", " "), e
        assert agreed(P["apis"], "h2", "http/1.1", version=version) is None


@test
def one_that_only_speaks_http_is_in_no_list():
    for name in ["http/1.1", "h2"]:
        c = ssl.create_default_context(cafile=key("ca.pem"))
        c.set_alpn_protocols([name])
        with c.wrap_socket(socket.create_connection(("127.0.0.1", P["stomps"]), 10), server_hostname="localhost"):
            time.sleep(0.3)
            for path in ["connections", "channels", "consumers", "overview", "vhosts/%2F/connections"]:
                out = curl("http://127.0.0.1:%d/api/%s" % (P["api"], path))
                assert out.endswith("1.1 200"), (path, out)
                if "connections" in path: assert out.startswith("[]"), out
            for command in ["list_connections", "list_stomp_connections", "list_mqtt_connections"]:
                rc, out, err = B.tool(command, "-q")
                assert rc == 0 and "->" not in out, (out, err)
            assert "200" in curl("http://127.0.0.1:%d/metrics/per-object" % P["metrics"])[-5:]


@test
def an_alarm():
    ready, over = key("ready"), key("over")
    failed = []
    def client():
        try: node("alarm", port=P["mqtts"], ready=ready, over=over)
        except Exception as e: failed.append(e)
    t = threading.Thread(target=client)
    t.start()
    while t.is_alive() and not os.path.exists(ready + ".go"): time.sleep(0.02)
    B.tool("set_vm_memory_high_watermark", "0.00000001")
    time.sleep(1)
    open(ready, "w").close()
    while t.is_alive() and not os.path.exists(over): time.sleep(0.02)
    B.tool("set_vm_memory_high_watermark", "0.6")
    t.join()
    if failed: raise failed[0]


def growth(rounds, most, f):
    """How much of its own memory the broker keeps, a round."""
    for _ in range(2): f()
    time.sleep(7)
    before = B.own_kb()
    f()
    time.sleep(7)
    grown = (B.own_kb() - before) / rounds
    print("     %.2f KB more a round" % grown)
    assert grown < most, grown


@test
def nothing_is_left_of_requests(): growth(2000, 0.3, lambda: node("many_requests", port=P["api"], count=2000))
@test
def nothing_is_left_of_sockets(): growth(600, 1.5, lambda: node("socket_rounds", port=P["mqtts"], rounds=60))


def main():
    global B
    *wanted, logs = sys.argv[1:]
    os.makedirs(logs, exist_ok=True)
    subprocess.run(["bash", os.path.join(HERE, "tls_pki.sh"), KEYS], check=True, stdout=subprocess.DEVNULL)
    chosen = [t for t in TESTS if wanted in ([], ["all"]) or t[0] in wanted]
    failed = 0
    config = ("management.tcp.port = %(api)d\nmanagement.ssl.port = %(apis)d\nprometheus.tcp.port = %(metrics)d\n"
              "web_mqtt.ssl.port = %(mqtts)d\nweb_stomp.ssl.port = %(stomps)d\n"
              "web_mqtt.tcp.listener = none\nweb_stomp.tcp.listener = none\n" % P
              + options("management.ssl") + options("web_mqtt.ssl") + options("web_stomp.ssl"))
    try:
        with Broker(os.path.join(logs, "http2_%d.log" % os.getpid()), config=config,
                plugins=["rabbitmq_management", "rabbitmq_prometheus", "rabbitmq_web_mqtt", "rabbitmq_web_stomp"]) as B:
            for name, f in chosen:
                start = time.time()
                try:
                    f()
                    print("ok   %s (%.1f s)" % (name, time.time() - start), flush=True)
                except Exception:
                    failed += 1
                    print("FAIL %s\n%s" % (name, traceback.format_exc()), flush=True)
                if not B.alive():
                    print("the broker is gone: " + B.log.name)
                    failed += 1
                    break
    finally: shutil.rmtree(KEYS, ignore_errors=True)
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


if __name__ == "__main__": main()
