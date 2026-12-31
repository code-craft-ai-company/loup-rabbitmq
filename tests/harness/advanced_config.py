#!/usr/bin/env python3
"""A node whose settings stand in `advanced.config`, as RabbitMQ's applications call them.
python tests/harness/advanced_config.py [test[,test]|all] [log dir]"""
import base64, contextlib, json, os, socket, ssl, subprocess, sys, tempfile, traceback, urllib.error, urllib.request
import pika
from broker import Broker, free_port

LOGS = None


@contextlib.contextmanager
def running(name, advanced, config="", plugins=(), fails=None):
    b = Broker(os.path.join(LOGS, "advanced-%s.log" % name), config=config, plugins=plugins, start=False)
    with open(os.path.join(b.home, "advanced.config"), "w") as f: f.write(advanced)
    try:
        if fails is None:
            b.start()
        else:
            try:
                b.start()
            except RuntimeError:
                with open(b.log.name) as f: text = f.read()
                assert fails in text, text[-3000:]
            else:
                raise AssertionError("it started")
        yield b
    finally:
        b.stop()


def ctl(b, *args, **how):
    code, out, err = b.tool(*args, **how)
    assert code == 0, (args, code, out, err)
    return out


def test_broker():
    """What `rabbitmq.conf` says of the same settings no longer counts, all else does."""
    log = os.path.join(LOGS, "advanced-its-own.log")
    if os.path.exists(log): os.remove(log)
    advanced = """%% as in RabbitMQ's guides
[
  {rabbit, [
    {heartbeat, 17},
    {default_user, <<"ann">>}, {default_pass, <<"secret">>}, {default_vhost, <<"there">>},
    {default_user_tags, [monitoring]},
    {default_permissions, [<<"^a">>, <<".*">>, <<".*">>]},
    {loopback_users, []},
    {auth_mechanisms, ['PLAIN']},
    {vm_memory_high_watermark, {absolute, "3GB"}},
    {disk_free_limit, 12345678},
    {channel_max, 33},
    {tcp_listen_options, [{backlog, 128}, {nodelay, true}, {linger, {true, 0}}]},
    {log, [{file, [{file, "%s"}, {level, warning}]}]}
  ]}
].
""" % log
    with running("broker", advanced, "heartbeat = 5\nloopback_users.ann = true\nframe_max = 70000\nauth_mechanisms.1 = AMQPLAIN\n") as b:
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, "there", pika.PlainCredentials("ann", "secret")))
        tuned = c._impl.params
        assert (tuned.heartbeat, tuned.channel_max, tuned.frame_max) == (17, 33, 70000), tuned
        ch = c.channel()
        ch.queue_declare("a1", exclusive=True)
        try:
            ch.queue_declare("b1", exclusive=True)
        except pika.exceptions.ChannelClosedByBroker as e:
            assert e.reply_code == 403
        else:
            raise AssertionError("allowed")
        c.close()
        assert json.loads(ctl(b, "list_users", "--formatter", "json")) == [{"user": "ann", "tags": ["monitoring"]}]
        status = json.loads(ctl(b, "status", "--formatter", "json"))
        assert status["disk_free_limit"] == 12345678 and status["vm_memory_high_watermark_limit"] == 3 * 10 ** 9, status
        assert ctl(b, "log_location", script="rabbitmq-diagnostics").split()[-1] == log
        with open(log) as f: assert "[info]" not in f.read()


def test_what_no_other_file_says():
    advanced = """[{rabbit, [{default_consumer_prefetch, {false, 3}}, {trace_vhosts, [<<"/">>]},
      {server_properties, [{product, "Mine"}, {<<"number">>, signedint, 5}]}]}]."""
    with running("only", advanced) as b:
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port))
        told = c._impl.server_properties
        assert told["product"] == "Mine" and told["number"] == 5 and told["version"] and told["capabilities"]["basic.nack"], told
        ch = c.channel()
        ch.queue_declare("traces", exclusive=True)
        ch.queue_bind("traces", "amq.rabbitmq.trace", "publish.#")
        ch.queue_declare("q", exclusive=True)
        for i in range(5): ch.basic_publish("", "q", b"%d" % i)
        came = []
        ch.basic_consume("q", lambda _ch, m, _p, body: came.append((m.delivery_tag, body)))
        c.process_data_events(0.5)
        assert len(came) == 3, came
        ch.basic_ack(3, True)
        c.process_data_events(0.5)
        assert [x[1] for x in came] == [b"0", b"1", b"2", b"3", b"4"], came
        assert ch.queue_declare("traces", passive=True).method.message_count == 5
        ch.basic_qos(prefetch_count=0)
        c.close()
    with running("only-shared", "[{rabbit, [{default_consumer_prefetch, {true, 2}}]}].", "deprecated_features.permit.global_qos = true\n") as b:
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port))
        ch = c.channel()
        ch.queue_declare("q", exclusive=True)
        for i in range(5): ch.basic_publish("", "q", b"%d" % i)
        came = []
        for _ in range(2): ch.basic_consume("q", lambda _ch, m, _p, body: came.append(body))
        c.process_data_events(0.5)
        assert len(came) == 2, came
        c.close()


def test_plugins():
    http, other = free_port(), free_port()
    advanced = """[{rabbitmq_management, [{tcp_config, [{port, %d}, {ip, "127.0.0.1"}]}, {path_prefix, "/rabbit"}, {cors_allow_origins, ["http://a"]}]},
 {rabbitmq_mqtt, [{tcp_listeners, [{"127.0.0.1", %d}]}]}].""" % (http, other)
    with running("plugins", advanced, plugins=["rabbitmq_management", "rabbitmq_mqtt"]) as b:
        r = urllib.request.Request("http://127.0.0.1:%d/rabbit/api/overview" % http, headers={
            "Authorization": "Basic " + base64.b64encode(b"guest:guest").decode(), "Origin": "http://a"})
        with urllib.request.urlopen(r) as got:
            assert got.headers["access-control-allow-origin"] == "http://a", got.headers
            on = {(x["protocol"], x["port"]) for x in json.load(got)["listeners"]}
        assert ("http", http) in on and ("mqtt", other) in on, on


def test_new_virtual_hosts():
    advanced = """[{rabbit, [
 {default_users, [{<<"extra">>, [{<<"password">>, <<"p">>}, {<<"tags">>, [monitoring]}, {<<"vhost_pattern">>, "^st"}]}]},
 {default_limits, [{vhosts, [{<<"1">>, [{<<"pattern">>, "^st"}, {<<"max_queues">>, 1}]}]}]},
 {default_policies, [{operator, [{<<"short">>, [{<<"queue_pattern">>, <<"^s">>}, {<<"expires">>, 700}]}]}]},
 {message_interceptors, [{rabbit_msg_interceptor_timestamp, #{incoming => true, overwrite => false}}]}]}]."""
    with running("vhosts", advanced) as b:
        code, out, err = b.tool("add_vhost", "start"); assert code == 0, err
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, "start", pika.PlainCredentials("extra", "p")))
        ch = c.channel()
        ch.queue_declare("s1", durable=True)
        ch.basic_publish("", "s1", b"x")
        assert "timestamp_in_ms" in ch.basic_get("s1", True)[1].headers
        code, out, err = b.tool("list_operator_policies", "-p", "start"); assert "short" in out and '"expires":700' in out, out
        try: ch.queue_declare("s2", durable=True)
        except pika.exceptions.ChannelClosedByBroker as e: assert "limit" in e.reply_text, e
        else: raise AssertionError("two queues")
        c.close()


def binary(der): return "<<%s>>" % ",".join(str(b) for b in der)


def der(path, *how):
    return binary(subprocess.run(["openssl", *how, "-in", path, "-outform", "DER"], check=True, capture_output=True).stdout)


def test_certificates_in_the_file():
    """`cert`, `key` and `cacerts` hold what files would, and count more than those."""
    with tempfile.TemporaryDirectory(prefix="loup-keys-") as keys:
        subprocess.run(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "tls_pki.sh"), keys], check=True, capture_output=True)
        path = lambda name: os.path.join(keys, name)
        for name, kind, how in (("s_rsa", "RSAPrivateKey", ("rsa", "-traditional")), ("s_p256", "ECPrivateKey", ("ec",)),
                                ("s_ed", "PrivateKeyInfo", ("pkcs8", "-topk8", "-nocrypt"))):
            port, web = free_port(), free_port()
            advanced = """[{rabbit, [{ssl_listeners, [%d]}, {ssl_options, [{cacerts, [%s]}, {cert, %s}, {key, {'%s', %s}},
              {certfile, "/not/there.pem"}, {verify, verify_peer}, {fail_if_no_peer_cert, true}]}]}].""" % (
                port, der(path("ca.pem"), "x509"), der(path(name + ".crt"), "x509"), kind, der(path(name + ".key"), *how))
            with running("keys-" + name, advanced) as b:
                c = ssl.create_default_context(cafile=path("ca.pem"))
                c.load_cert_chain(path("c_rsa.crt"), path("c_rsa.key"))
                with c.wrap_socket(socket.create_connection(("127.0.0.1", port), 10), server_hostname="localhost") as s:
                    assert dict(x[0] for x in s.getpeercert()["subject"])["commonName"] == name, s.getpeercert()
                o = pika.SSLOptions(c, "localhost")
                pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port, ssl_options=o)).close()
                c = ssl.create_default_context(cafile=path("ca.pem"))
                try:
                    pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port, ssl_options=pika.SSLOptions(c, "localhost")))
                except Exception: pass
                else: raise AssertionError("without a certificate")
                assert "BEGIN" not in ctl(b, "environment") + ctl(b, "status")
                ctl(b, "check_certificate_expiration", "--unit", "weeks", "--within", "1", script="rabbitmq-diagnostics")
        with running("keys-bad", "[{rabbit, [{ssl_listeners, [%d]}, {ssl_options, [{cert, <<1,2,3>>}]}]}]." % free_port(),
                     fails="a certificate is expected as DER"): pass


def test_formatters():
    log = os.path.join(LOGS, "advanced-formatted.log")
    if os.path.exists(log): os.remove(log)
    json_ = """[{rabbit, [{log, [{console, [{enabled, true}, {formatter, {rabbit_logger_text_fmt, #{time_format => {epoch, secs, binary},
        level_format => uc4, single_line => true, prefix_format => ["<", level, "> ", time, " "], line_format => [msg, "!"], use_colors => false}}}]},
      {file, [{file, "%s"}, {formatter, {rabbit_logger_json_fmt, #{time_format => {epoch, usecs, int}, level_format => lc3,
        field_map => [{time, t}, {level, l}, {msg, msg}, {'$REST', false}], verbosity_map => #{info => 6}}}}]}]}]}].""" % log
    with running("formatters", json_) as b:
        with open(b.log.name) as f: shown = [l for l in f.read().split("\n") if l.startswith("<INFO> ")]
        assert shown and all(l.endswith("!") and float(l.split()[1]) > 1.7e9 for l in shown), shown[:3]
        with open(log) as f: lines = [json.loads(l) for l in f]
        assert lines and all(set(l) == {"t", "l", "msg"} and l["t"] > 1.7e15 for l in lines), lines[:3]
        assert "inf" in {l["l"] for l in lines}, lines[:3]
    with running("formatter-other", "[{rabbit, [{log, [{file, [{formatter, {logger_formatter, #{}}}]}]}]}].", fails="there is no {logger_formatter,#{}}"): pass


def test_what_stops_it():
    with running("unknown", "[{rabbit, [{colour, red}]}].", fails="rabbit: colour is not ported to loup-rabbitmq in this file"): pass
    with running("wrong", "[{rabbit, [{heartbeat, 70000}]}].", fails="heartbeat must be from 0 to 65535"): pass
    with running("broken", "[{rabbit, [{heartbeat, 7}]}", fails="advanced.config"): pass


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
