#!/usr/bin/env python3
"""The command line tools against a live broker, judged by exit code and output: python tests/harness/cli.py [test|all] [log dir].
The expected texts are upstream's, read from deps/rabbitmq_cli (no Erlang broker was there to compare with)."""
import base64, hashlib, json, os, sys, time, traceback, urllib.request
from concurrent.futures import ThreadPoolExecutor
import pika
from broker import Broker
import cluster

LOGS = None
LOCAL = "rabbit@localhost"


class Node:
    """A broker with a shorter way to run commands."""
    def __init__(self, name, **kw):
        self.b = Broker(os.path.join(LOGS, "cli-%s.log" % name) if LOGS else None, **kw)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.b.stop()

    def ctl(self, *args, code=0, **kw):
        got, out, err = self.b.tool(*args, **kw)
        assert got == code, (args, got, out, err)
        return out if code == 0 else err

    def diag(self, *args, **kw):
        return self.ctl(*args, script="rabbitmq-diagnostics", **kw)

    def rows(self, *args):
        """The lines of a table, without its header."""
        return [l.split("\t") for l in self.ctl(*args, "-q").splitlines()[1:]]

    def json(self, *args, **kw):
        return json.loads(self.ctl(*args, "--formatter", "json", **kw))

    def connect(self, **kw):
        return pika.BlockingConnection(pika.ConnectionParameters(host="127.0.0.1", port=self.b.port, **kw))


def until(what, seconds=10):
    end = time.time() + seconds
    while not what():
        assert time.time() < end, "still not so"
        time.sleep(0.1)


def has(text, *parts):
    for p in parts:
        assert p in text, "%r is not in:\n%s" % (p, text)


def test_users():
    with Node("users") as n:
        assert n.ctl("add_user", "alice", "secret").startswith('Adding user "alice" ...\n')
        has(n.ctl("add_user", "alice", "secret", code=70), "already exists")
        n.ctl("set_user_tags", "alice", "administrator", "monitoring")
        assert n.rows("list_users") == [["alice", "[administrator, monitoring]"], ["guest", "[administrator]"]]
        assert n.json("list_users")[0] == {"user": "alice", "tags": ["administrator", "monitoring"]}
        n.ctl("authenticate_user", "alice", "secret")
        n.ctl("authenticate_user", "alice", "wrong", code=65)
        n.ctl("change_password", "alice", input="new\n")
        n.ctl("authenticate_user", "alice", "new")
        n.ctl("set_user_limits", "alice", '{"max-connections": 7}')
        has(n.ctl("list_user_limits", "--user", "alice"), '{"max-connections":7}')
        n.ctl("clear_user_limits", "alice", "all")
        n.ctl("delete_user", "alice")
        n.ctl("delete_user", "alice", code=67)


def test_vhosts_and_permissions():
    with Node("vhosts") as n:
        n.ctl("add_user", "alice", "secret")
        n.ctl("add_vhost", "test", "--description", "a test", "--default-queue-type", "quorum")
        assert ["test", "a test", "quorum"] in n.rows("list_vhosts", "name", "description", "default_queue_type")
        n.ctl("set_permissions", "-p", "test", "alice", ".*", "^a", ".*")
        n.ctl("set_permissions", "-p", "nope", "alice", ".*", "^a", ".*", code=69)
        assert ["alice", ".*", "^a", ".*"] in n.rows("list_permissions", "-p", "test")
        assert n.rows("list_user_permissions", "alice") == [["test", ".*", "^a", ".*"]]
        n.ctl("set_topic_permissions", "alice", "amq.topic", "a", "b")
        assert ["alice", "amq.topic", "a", "b"] in n.rows("list_topic_permissions")
        n.ctl("clear_topic_permissions", "alice")
        n.ctl("set_vhost_limits", "-p", "test", '{"max-queues": 5}')
        has(n.ctl("list_vhost_limits", "-p", "test"), '{"max-queues":5}')
        n.ctl("enable_vhost_deletion_protection", "test")
        code, _, err = n.b.tool("delete_vhost", "test")
        assert code != 0, err
        n.ctl("disable_vhost_deletion_protection", "test")
        n.ctl("delete_vhost", "test")


def test_policies_parameters_definitions():
    with Node("policies") as n:
        n.ctl("set_policy", "ttl", "^q", '{"message-ttl":1000}', "--apply-to", "queues", "--priority", "3")
        code, _, err = n.b.tool("set_policy", "ttl", "^q", '{"nonsense":1000}')
        assert code != 0, err
        assert n.rows("list_policies") == [["/", "ttl", "^q", "queues", '{"message-ttl":1000}', "3"]]
        n.connect().channel().queue_declare("q1", durable=True)
        has(n.diag("list_policies_that_match", "q1"), "ttl")
        n.ctl("set_global_parameter", "x", '{"a":[1,2,null]}')
        assert ["x", '{"a":[1,2,null]}'] in n.rows("list_global_parameters")
        n.ctl("clear_global_parameter", "x")
        path = os.path.join(n.b.home, "d.json")
        n.ctl("export_definitions", path)
        n.ctl("clear_policy", "ttl")
        n.ctl("import_definitions", path)
        assert len(n.rows("list_policies")) == 1
        n.ctl("import_definitions", os.path.join(n.b.home, "none.json"), code=65)


def test_lists():
    with Node("lists") as n:
        c = n.connect()
        h = c.channel()
        h.queue_declare("a", durable=True)
        h.queue_declare("q1", durable=True, arguments={"x-queue-type": "quorum"})
        h.queue_bind("a", "amq.topic", "x.*", {"n": 1})
        h.exchange_declare("e2", "fanout", durable=True)
        h.exchange_bind("e2", "amq.direct", "k")
        h.confirm_delivery()
        for _ in range(3):
            h.basic_publish("", "a", b"hey")
            h.basic_publish("", "q1", b"hello")
        h.basic_qos(prefetch_count=1)
        h.basic_consume("a", lambda *x: None, consumer_tag="tagged")
        h.basic_consume("q1", lambda *x: None, consumer_tag="qt")
        c.process_data_events(0.3)
        out = n.ctl("list_queues")
        assert out.startswith("Timeout: 60.0 seconds ...\nListing queues for vhost / ...\nname\tmessages\n"), out
        rows = n.rows("list_queues", "name", "durable", "type", "messages_ready", "messages_unacknowledged", "messages",
                      "consumers", "state", "leader", "members")
        assert rows == [[q, "true", t, "2", "1", "3", "1", "running", LOCAL, "[%s]" % LOCAL]
                        for q, t in (("a", "classic"), ("q1", "quorum"))], rows
        assert n.rows("list_queues", "--offline") == []
        assert ["e2", "fanout", "false"] in n.rows("list_exchanges", "name", "type", "internal")
        assert ["amq.topic", "exchange", "a", "queue", "x.*", "#{n => 1}"] in n.rows("list_bindings")
        # the same connection and channel under the same names everywhere
        (name, pid, user, state, channels), = n.rows("list_connections", "name", "pid", "user", "state", "channels")
        assert name.endswith("-> 127.0.0.1:%d" % n.b.port) and (user, state, channels) == ("guest", "running", "1"), name
        (channel, of, confirm, unacked), = n.rows("list_channels", "pid", "connection", "confirm", "messages_unacknowledged")
        assert (of, confirm, unacked) == (pid, "true", "2")
        assert [r[:5] for r in n.rows("list_consumers")] == [["a", channel, "tagged", "true", "1"], ["q1", channel, "qt", "true",
            "1"]]
        assert n.rows("list_unresponsive_queues") == []
        has(n.ctl("list_channels", "nonsense", code=64), "Info key(s) nonsense are not supported")
        # what they do to queues and connections
        n.ctl("purge_queue", "a")
        assert dict(n.rows("list_queues")) == {"a": "1", "q1": "3"}
        n.ctl("purge_queue", "nope", code=65)
        has(n.ctl("delete_queue", "q1", "--if-empty", code=64), "The queue is not empty")
        has(n.ctl("delete_queue", "q1", "--if-unused", code=64), "The queue is in use")
        has(n.ctl("delete_queue", "q1"), "Queue was successfully deleted with 2 ready messages")
        n.ctl("delete_queue", "q1", code=64)
        has(n.ctl("close_connection", pid, "bye"), "Closing connection")
        try:
            c.process_data_events(1)
            assert False, "still open"
        except pika.exceptions.ConnectionClosedByBroker as e:
            assert e.reply_code == 320 and "bye" in e.reply_text
        end = time.time() + 5
        while n.rows("list_connections") and time.time() < end:
            time.sleep(0.05)
        assert n.rows("list_connections") == []


def test_status_and_checks():
    with Node("status") as n:
        s = n.json("status")
        assert (s["rabbitmq_version"], s["os"], s["pid"], s["alarms"]) == ("4.4.2", "Linux", n.b.process.pid, [])
        rss = n.b.rss_kb() * 1024
        assert abs(s["memory"]["total"]["rss"] - rss) < 4 << 20, (s["memory"], rss)
        assert s["vm_memory_high_watermark_limit"] == int(s["memory_total"] * 0.6)
        assert s["vm_memory_high_watermark_setting"] == {"relative": 0.6} and s["disk_free_limit"] == 50000000
        assert s["disk_free"] > 0 and s["data_directory"] == n.b.data
        assert [x["port"] for x in s["listeners"]] == [n.b.node_port, n.b.port]
        has(n.ctl("status"), "Totals\n\nConnection count: 0\nQueue count: 0\nVirtual host count: 1\n")
        has(n.ctl("cluster_status"), "Running Nodes\n\n%s\n" % LOCAL, "Flag: khepri_db, state: enabled")
        assert n.json("cluster_status")["disk_nodes"] == [LOCAL]
        for check in ("check_running", "check_alarms", "check_virtual_hosts", "check_port_connectivity", "ping",
                      "check_if_metadata_store_is_initialized", "check_certificate_expiration"):
            n.diag(check)
        has(n.diag("check_port_listener", str(n.b.port)), "Asking node")
        has(n.diag("check_port_listener", "1", code=69), "No listener for port 1 is active on node")
        has(n.diag("check_protocol_listener", "amqp091"), "A listener for protocol amqp is running")
        n.diag("check_protocol_listener", "mqtt", code=69)
        has(n.diag("metadata_store_status"), "Raft State", "leader", "voter")
        has(n.diag("server_version"), "4.4.2")
        # what is not there is an error
        has(n.ctl("no_such", code=64), "not found")
        n.ctl("eval", "1.", code=69)
        n.diag("erlang_version", code=69)
        n.ctl("-n", "rabbit@localhost:1", "list_users", code=69)
        n.ctl("--erlang-cookie", "wrong", "list_users", code=69)


def test_alarms():
    with Node("alarms") as n:
        seen = []

        def heard(who):
            c = n.connect()
            c.add_on_connection_blocked_callback(lambda _, f: seen.append((who, f.method.reason)))
            c.add_on_connection_unblocked_callback(lambda *_: seen.append((who, "free")))
            return c
        c, idle = heard("publisher"), heard("idle")
        h = c.channel()
        h.queue_declare("a", durable=True)
        h.basic_publish("", "a", b"1")
        c.process_data_events(0.1)
        n.ctl("set_vm_memory_high_watermark", "absolute", "1MB")
        has(n.diag("check_alarms", code=69), "Memory alarm on node " + LOCAL)
        assert n.rows("list_connections", "state") == [["blocking"], ["blocking"]]
        h.basic_publish("", "a", b"2")
        c.process_data_events(1)
        assert seen == [("publisher", "low on memory")], seen
        assert sorted(n.rows("list_connections", "state")) == [["blocked"], ["blocking"]]
        assert n.rows("list_queues") == [["a", "1"]], "nothing gets in"
        assert idle.channel().basic_get("a", auto_ack=True)[2] == b"1", "but out"
        n.ctl("set_disk_free_limit", "mem_relative", "100000")
        n.ctl("set_vm_memory_high_watermark", "0.6")
        assert n.json("alarms", script="rabbitmq-diagnostics")["local"] == ["Free disk space alarm on node " + LOCAL]
        n.ctl("set_disk_free_limit", "50MB")
        c.process_data_events(1)
        idle.process_data_events(0)
        assert seen == [("publisher", "low on memory"), ("publisher", "free")], seen
        # (the broker says that it goes on before it reads what waited)
        until = time.time() + 5
        while n.rows("list_queues") != [["a", "1"]]: assert time.time() < until, "what waited is not in"
        n.ctl("set_vm_memory_high_watermark", "1.5", code=65)


def test_cluster():
    """Lists and alarms reach every node of a cluster, whichever is asked."""
    c = cluster.Cluster(conf="queue_leader_locator = balanced\n")
    try:
        names = sorted(n.name for n in c.nodes)

        def ctl(i, *args, code=0, **kw):
            got, out, err = c.nodes[i].tool(*args, **kw)
            assert got == code, (args, got, out, err)
            return out if code == 0 else err

        def rows(i, *args):
            return [l.split("\t") for l in ctl(i, *args, "-q").splitlines()[1:]]
        cs = [pika.BlockingConnection(pika.ConnectionParameters(host="127.0.0.1", port=n.port)) for n in c.nodes]
        heard = []
        for i, x in enumerate(cs):
            x.add_on_connection_blocked_callback(lambda _, f, i=i: heard.append((i, f.method.reason)))
            x.add_on_connection_unblocked_callback(lambda *_, i=i: heard.append((i, "free")))
        hs = [x.channel() for x in cs]
        for i, h in enumerate(hs):
            h.queue_declare("c%d" % i, durable=True)
            h.basic_publish("", "c%d" % i, b"x")
        hs[0].queue_declare("q", durable=True, arguments={"x-queue-type": "quorum"})
        time.sleep(0.5)
        expected = [["c0", "1"], ["c1", "1"], ["c2", "1"], ["q", "0"]]
        for i in range(3):
            assert rows(i, "list_queues") == expected, rows(i, "list_queues")
            assert len(rows(i, "list_connections")) == 3 and len(rows(i, "list_channels")) == 3
        local = [rows(i, "list_queues", "--local") for i in range(3)]
        assert sorted(sum(local, [])) == expected, local
        s = json.loads(ctl(1, "cluster_status", "--formatter", "json"))
        assert sorted(s["running_nodes"]) == names and sorted(s["disk_nodes"]) == names, s
        # low memory on one node stops the publishers of every node
        ctl(2, "set_vm_memory_high_watermark", "absolute", "1MB")
        time.sleep(0.3)
        has(ctl(0, "check_alarms", code=69, script="rabbitmq-diagnostics"), "Memory alarm on node " + c.nodes[2].name)
        for h in hs:
            h.basic_publish("", "c0", b"y")
        for x in cs:
            x.process_data_events(0.5)
        assert sorted(heard) == [(i, "low on memory") for i in range(3)], heard
        assert rows(0, "list_queues") == expected
        # and an alarm goes with its node
        c.nodes[2].kill()
        for x in cs[:2]:
            end = time.time() + 20
            while len([h for h in heard if h == (cs.index(x), "free")]) == 0 and time.time() < end:
                x.process_data_events(0.2)
        assert (0, "free") in heard and (1, "free") in heard, heard
        s = json.loads(ctl(1, "cluster_status", "--formatter", "json"))
        assert len(s["running_nodes"]) == 2 and len(s["disk_nodes"]) == 3, s
    finally:
        c.stop()


def test_plugins():
    with Node("plugins", config="\n") as n:
        def tool(*args, **kw):
            return n.ctl(*args, script="rabbitmq-plugins", **kw)

        def http():
            try:
                urllib.request.urlopen("http://127.0.0.1:%d/" % n.b.management_port, timeout=5)
                return True
            except OSError:
                return False
        all_ = ["rabbitmq_management", "rabbitmq_management_agent", "rabbitmq_web_dispatch"]
        file = n.b.plugins_file
        assert tool("list", "management", "-m", "-s").split() == ["rabbitmq_federation_management"] + all_[:2] + ["rabbitmq_shovel_management", "rabbitmq_stream_management"]
        assert "running" in tool("list", "--formatter", "json") and not http()
        out = tool("enable", "rabbitmq_management")
        has(out, "Enabling plugins on node %s:\nrabbitmq_management\n" % LOCAL, "configured:\n  rabbitmq_management\n",
            "Applying plugin configuration to %s...\nThe following plugins have been enabled:\n" % LOCAL, "\nstarted 3 plugins.\n")
        assert open(file).read() == "[rabbitmq_management].\n"
        until(http)
        out = tool("list")
        has(out, "[E*] rabbitmq_management                     4.4.2\n", "[e*] rabbitmq_web_dispatch                   4.4.2\n",
            " | Status: * = running on " + LOCAL)
        has(tool("enable", "rabbitmq_web_dispatch"), "Plugin configuration unchanged.")
        assert tool("is_enabled", "rabbitmq_web_dispatch").endswith("Plugin rabbitmq_web_dispatch is enabled on node %s\n" % LOCAL)
        has(tool("is_enabled", "x", "--offline", code=69), "Plugin x is not enabled. Enabled plugins and dependencies: "
            + ", ".join(all_))
        has(tool("directories"), "Enabled plugins file: %s\n" % file)
        has(tool("disable", "rabbitmq_management_agent"), "disabled:\n  rabbitmq_management\n", "stopped 3 plugins.\n")
        until(lambda: not http())
        assert open(file).read() == "[].\n"
        # a node that runs does not look at the file by itself
        has(tool("set", "rabbitmq_web_dispatch", "--offline"), "set 1 plugins.")
        has(tool("list", "dispatch"), "[E ] rabbitmq_web_dispatch 4.4.2")
        has(tool("enable", "--all", "--online"), "Enabling ALL plugins on node " + LOCAL, "  rabbitmq_management\n", "\nstarted ")
        until(http)
        has(tool("enable", code=64), "not enough arguments")
        n.b.environment = (lambda e: lambda: dict(e(), RABBITMQ_ENABLED_PLUGINS_FILE=file + "2"))(n.b.environment)
        has(tool("enable", "rabbitmq_web_dispatch", code=65), "uses a different path (%s)" % file)


def test_auth_attempts():
    with Node("attempts") as n:
        assert n.diag("list_node_auth_attempt_stats", "-q") == "Node %s reported no authentication attempt stats\n" % LOCAL
        n.connect().close()
        got = n.json("list_node_auth_attempt_stats", script="rabbitmq-diagnostics")
        assert (got["result"], got["node"]) == ("ok", LOCAL)
        assert got["attempts"] == [{"protocol": "amqp091", "auth_attempts": 1, "auth_attempts_failed": 0,
            "auth_attempts_succeeded": 1}], got
        n.diag("enable_auth_attempt_source_tracking")
        n.connect().close()
        by = n.json("list_node_auth_attempt_stats", "--by-source", script="rabbitmq-diagnostics")["attempts"]
        assert [(r["remote_address"], r["username"], r["auth_attempts"]) for r in by] == [("127.0.0.1", "guest", 1)], by
        n.diag("disable_auth_attempt_source_tracking")
        n.diag("reset_node_auth_attempt_metrics")
        assert n.json("list_node_auth_attempt_stats", script="rabbitmq-diagnostics")["attempts"] == []


def test_machine():
    with Node("machine") as n:
        with open(os.path.join(n.b.home, ".erlang.cookie"), "rb") as f:
            cookie = f.read()
        want = base64.b64encode(hashlib.md5(cookie).digest()).decode()
        assert n.diag("erlang_cookie_hash", "-q").strip() == want
        assert n.json("erlang_cookie_hash", script="rabbitmq-diagnostics")["value"] == want
        got = n.json("erlang_cookie_sources", script="rabbitmq-diagnostics")
        assert got["os_env_cookie_set"] is False and got["cookie_file_size"] == len(cookie) and got["switch_cookie_set"] is False, got
        assert got["cookie_file_path"].endswith("/.erlang.cookie"), got
        has(n.diag("erlang_cookie_sources"), "Cookie File\n", "\n\nCookie CLI Switch\n--erlang-cookie value set? false\n")
        for more in ([], ["--offline"]):
            nics = n.json("list_network_interfaces", *more, script="rabbitmq-diagnostics")["interfaces"]
            assert nics["lo"]["addr"] == "127.0.0.1" and nics["lo"]["netmask"] == "255.0.0.0", nics
            assert "loopback" in nics["lo"]["flags"].split(", "), nics
            has(n.diag("list_network_interfaces", *more), "Interface lo\n\n")
            assert n.diag("resolve_hostname", "localhost", "-q", *more).split() == ["127.0.0.1"]
            assert n.diag("resolve_hostname", "::1", "-q", "-a", "ipv6", *more).split() == ["::1"]
        assert n.diag("discover_peers") == "Discovering peers nodes ...\nNo peers discovered\n"


def test_sizes_and_reports():
    with Node("sizes") as n:
        c = n.connect()
        ch = c.channel()
        ch.queue_declare("a queue", durable=True)
        for size in (1, 100, 101, 5000): ch.basic_publish("", "a queue", b"x" * size)
        assert ch.queue_declare("a queue", passive=True).method.message_count == 4
        rows = n.json("message_size_stats", script="rabbitmq-diagnostics")
        assert [(r["Count"], r["Percentage"]) for r in rows] == [(2, "50.00"), (1, "25.00"), (1, "25.00")] + [(0, "0.00")] * 6, rows
        has(n.diag("message_size_stats"), "Message Size", "between 1KB and 10KB")
        has(n.diag("environment"), "[{rabbit,\n", "{channel_max,", "{default_user,<<\"guest\">>}")
        assert "default_pass" not in n.diag("environment")
        n.ctl("add_vhost", "other")
        for script in ("rabbitmqctl", "rabbitmq-diagnostics"):
            report = n.ctl("report", script=script)
            has(report, "Reporting server status of node " + LOCAL, "\nStatus of node ", "\nCluster status of node ",
                "\nApplication environment of node ", "\nListing connections ...\n", "\nListing queues for vhost / ...\n",
                "\nListing queues for vhost other ...\n", "a queue", "\nListing bindings for vhost other...\n")
        c.close()


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else None
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and only in ("all", n[5:], n)]

    def run(t):
        try:
            t[1]()
            return t[0], None
        except BaseException:
            return t[0], traceback.format_exc()
    bad = 0
    with ThreadPoolExecutor(3) as pool:
        for name, why in pool.map(run, tests):
            print(name[5:], "ok" if why is None else "FAILED\n" + why)
            bad += why is not None
    print(len(tests), "tests,", bad, "failed")
    sys.exit(1 if bad or not tests else 0)
