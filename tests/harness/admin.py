"""Checks users, permissions, policies, limits, definition files and the configuration file with pika.

    python tests/harness/admin.py [test] [log directory]

Every test has a broker of its own; they run side by side.
"""
import base64, hashlib, json, os, sys, tempfile, time
from concurrent.futures import ThreadPoolExecutor

import pika
from pika import exceptions as ex

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from broker import Broker

LOGS = None


def hashed(password, digest):
    salt = b"\x90\x8d\xc6\x0a"
    return base64.b64encode(salt + hashlib.new(digest, salt + password.encode()).digest()).decode()


class Setup:
    """A broker with a configuration and definitions."""

    def __init__(self, name, conf="", definitions=None, keep_port=True):
        self.dir = tempfile.mkdtemp(prefix="loup-rabbitmq-conf-")
        self.conf = os.path.join(self.dir, "rabbitmq.conf")
        self.defs = os.path.join(self.dir, "definitions.json")
        if definitions is not None:
            self.define(definitions)
            conf = "load_definitions = " + self.defs + "\n" + conf
        with open(self.conf, "w") as f:
            f.write(conf)
        self.log = os.path.join(LOGS or self.dir, name + ".log")
        self.broker = Broker(self.log, ["--config", self.conf])

    def define(self, definitions):
        with open(self.defs, "w") as f:
            json.dump(definitions, f)

    def connect(self, user="guest", password="guest", vhost="/", **more):
        return pika.BlockingConnection(pika.ConnectionParameters(
            "127.0.0.1", self.broker.port, vhost, pika.PlainCredentials(user, password), blocked_connection_timeout=20,
            socket_timeout=20, connection_attempts=1, **more))

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.broker.stop()
        for f in os.listdir(self.dir):
            os.unlink(os.path.join(self.dir, f))
        os.rmdir(self.dir)


def refused(kind, text, what):
    try:
        what()
    except kind as e:
        got = " ".join(str(x) for x in ([getattr(e, "reply_code", "")] + [getattr(e, "reply_text", "")] + list(e.args)))
        assert text in got, "expected %r in %r" % (text, got)
        return
    raise AssertionError("not refused: " + text)


def eventually(what, seconds=5):
    end = time.time() + seconds
    while time.time() < end:
        if what():
            return
        time.sleep(0.05)
    raise AssertionError("did not come true")


USERS = [
    {"name": "sha256", "password_hash": hashed("one", "sha256"), "hashing_algorithm": "rabbit_password_hashing_sha256",
     "tags": ["administrator"], "limits": {}},
    {"name": "sha512", "password_hash": hashed("two", "sha512"), "hashing_algorithm": "rabbit_password_hashing_sha512",
     "tags": "monitoring, management"},
    {"name": "md5", "password_hash": hashed("three", "md5"), "hashing_algorithm": "rabbit_password_hashing_md5", "tags": []},
    {"name": "plain", "password": "pässwörd \u20ac", "tags": []},
    {"name": "nobody", "password_hash": "", "tags": []},
]


def everything(user, vhost="/"):
    return {"user": user, "vhost": vhost, "configure": ".*", "write": ".*", "read": ".*"}


DEFINITIONS = {
    "rabbit_version": "4.4.2", "rabbitmq_version": "4.4.2", "product_name": "RabbitMQ", "product_version": "4.4.2",
    "users": USERS,
    "vhosts": [{"name": "/", "description": "Default virtual host", "metadata": {"description": "Default virtual host",
                "tags": []}, "tags": []}, {"name": "other", "metadata": {"tags": ["a", "b"], "default_queue_type": "classic"}}],
    "permissions": [everything(u["name"]) for u in USERS] + [
        {"user": "sha512", "vhost": "other", "configure": "^mine-", "write": "^mine-|^amq\\.default$", "read": ""}],
    "topic_permissions": [], "parameters": [], "global_parameters": [
        {"name": "cluster_name", "value": "the-cluster"}, {"name": "some", "value": {"x": [1, 2.5, None, "\u00e9\n"]}}],
    "policies": [
        {"vhost": "/", "name": "ttl", "pattern": "^ttl", "apply-to": "queues", "definition": {"message-ttl": 200,
         "dead-letter-exchange": "", "dead-letter-routing-key": "dead"}, "priority": 1},
        {"vhost": "/", "name": "ae", "pattern": "^with-ae$", "apply-to": "exchanges",
         "definition": {"alternate-exchange": "amq.fanout"}, "priority": 0}],
    "exchanges": [
        {"name": "with-ae", "vhost": "/", "type": "direct", "durable": True, "auto_delete": False, "internal": False,
         "arguments": {}},
        {"name": "hdr", "vhost": "/", "type": "headers", "durable": True, "auto_delete": False, "internal": False,
         "arguments": {"x-custom": [1, True, {"deep": 1.5}]}}],
    "queues": [
        {"name": "dead", "vhost": "/", "durable": True, "auto_delete": False, "arguments": {}},
        {"name": "caught", "vhost": "/", "durable": True, "auto_delete": False, "arguments": {"x-queue-type": "classic"}},
        {"name": "ttl-1", "vhost": "/", "durable": True, "auto_delete": False, "arguments": {"x-max-length": 5}}],
    "bindings": [
        {"source": "amq.fanout", "vhost": "/", "destination": "caught", "destination_type": "queue", "routing_key": "",
         "arguments": {}},
        {"source": "hdr", "vhost": "/", "destination": "caught", "destination_type": "queue", "routing_key": "",
         "arguments": {"x-match": "all", "n": 7}},
        {"source": "", "vhost": "/", "destination": "dead", "destination_type": "queue", "routing_key": "dead",
         "arguments": {}}],
}


def body_of(ch, queue):
    got = []

    def look():
        m, p, b = ch.basic_get(queue, auto_ack=True)
        if m:
            got.append((m, p, b))
        return bool(m)
    eventually(look)
    return got[0]


def test_definitions():
    with Setup("definitions", definitions=DEFINITIONS) as s:
        for again in (False, True):
            for user, password in (("sha256", "one"), ("sha512", "two"), ("md5", "three"), ("plain", "pässwörd \u20ac")):
                s.connect(user, password).close()
            refused(ex.ProbableAuthenticationError, "ACCESS_REFUSED", lambda: s.connect("sha512", "one"))
            refused(ex.ProbableAuthenticationError, "ACCESS_REFUSED", lambda: s.connect("nobody", "x"))
            refused(ex.ProbableAuthenticationError, "ACCESS_REFUSED", lambda: s.connect("guest", "guest"))
            c = s.connect("sha256", "one")
            assert c._impl.server_properties["cluster_name"] == b"the-cluster" or \
                c._impl.server_properties["cluster_name"] == "the-cluster", c._impl.server_properties
            ch = c.channel()
            ch.exchange_declare("hdr", "headers", durable=True, arguments={"x-custom": [1, True, {"deep": 1}]})
            # by policy: time to live, dead lettering, an alternate exchange
            ch.basic_publish("", "ttl-1", b"t")
            m, p, b = body_of(ch, "dead")
            assert b == b"t" and p.headers["x-death"][0]["reason"] == "expired", p
            ch.basic_publish("with-ae", "nowhere", b"alt")
            assert body_of(ch, "caught")[2] == b"alt"
            ch.basic_publish("hdr", "", b"h", pika.BasicProperties(headers={"n": 7}))
            assert body_of(ch, "caught")[2] == b"h"
            c.close()
            c = s.connect("sha512", "two", "other")
            ch = c.channel()
            ch.queue_declare("mine-1", durable=True)
            refused(ex.ChannelClosedByBroker, "configure access to queue 'not-mine' in vhost 'other' refused for user 'sha512'",
                    lambda: ch.queue_declare("not-mine", durable=True))
            ch = c.channel()
            refused(ex.ChannelClosedByBroker, "read access to queue 'mine-1' in vhost 'other' refused for user 'sha512'",
                    lambda: ch.basic_get("mine-1"))
            c.close()
            refused(ex.ProbableAccessDeniedError, "access to vhost 'other' refused for user 'md5'",
                    lambda: s.connect("md5", "three", "other"))
            if not again:
                s.broker.restart()


def test_kept_without_the_file():
    """What was imported stays when the file is not there any more."""
    with Setup("kept", definitions=DEFINITIONS) as s:
        with open(s.conf, "w") as f:
            f.write("log.console.level = debug\n")
        s.broker.restart()
        c = s.connect("sha512", "two", "other")
        c.close()
        refused(ex.ProbableAuthenticationError, "ACCESS_REFUSED", s.connect)
        c = s.connect("md5", "three")
        ch = c.channel()
        ch.basic_publish("", "ttl-1", b"t")
        assert body_of(ch, "dead")[2] == b"t"
        ch.basic_publish("with-ae", "nowhere", b"alt")
        assert body_of(ch, "caught")[2] == b"alt"
        c.close()


def test_topic_permissions():
    d = {"users": [{"name": "t.user", "password": "x", "tags": ""}], "vhosts": [{"name": "/"}],
         "permissions": [everything("t.user")],
         "topic_permissions": [{"user": "t.user", "vhost": "/", "exchange": "amq.topic", "write": "^{username}\\.",
                                "read": "^{vhost}|^{username}\\.|^open"}]}
    with Setup("topics", definitions=d) as s:
        c = s.connect("t.user", "x")
        ch = c.channel()
        ch.confirm_delivery()
        ch.queue_declare("q", durable=True)
        ch.queue_bind("q", "amq.topic", "t.user.#")
        ch.queue_bind("q", "amq.topic", "open.*")
        ch.basic_publish("amq.topic", "t.user.a", b"1")
        assert body_of(ch, "q")[2] == b"1"
        for key in ("txuser.a", "other"):
            def publish():
                x = c.channel()
                x.confirm_delivery()
                x.basic_publish("amq.topic", key, b"2")
            refused(ex.ChannelClosedByBroker, "write access to topic '" + key + "' in exchange 'amq.topic' in vhost '/' "
                    "refused for user 't.user'", publish)
        refused(ex.ChannelClosedByBroker, "read access to topic '#' in exchange 'amq.topic' in vhost '/' refused for user",
                lambda: c.channel().queue_bind("q", "amq.topic", "#"))
        c.channel().queue_bind("q", "amq.direct", "whatever")
        refused(ex.ChannelClosedByBroker, "write access to topic 'nope' in exchange 'amq.topic'",
                lambda: c.channel().queue_declare("q2", durable=True, arguments={
                    "x-dead-letter-exchange": "amq.topic", "x-dead-letter-routing-key": "nope"}))
        c.close()


def test_policies():
    def policy(name, pattern, definition, priority=0, apply_to="all"):
        return {"vhost": "/", "name": name, "pattern": pattern, "definition": definition, "priority": priority,
                "apply-to": apply_to}
    d = {"users": [{"name": "guest", "password": "guest", "tags": "administrator"}], "vhosts": [{"name": "/"}],
         "permissions": [everything("guest")],
         "policies": [policy("low", "^p", {"max-length": 9}), policy("high", "^p", {"max-length": 3}, 5, "queues"),
                      policy("ex", "^p", {"alternate-exchange": "amq.fanout"}, 9, "exchanges"),
                      policy("notours", "^p", {"max-length": 1, "delivery-limit": 2}, 7)],
         "parameters": [{"vhost": "/", "component": "operator_policy", "name": "op", "value": {
             "pattern": "^pop", "definition": {"max-length": 2, "message-ttl": 60000}, "priority": 0, "apply-to": "queues"}}]}
    with Setup("policies", definitions=d) as s:
        c = s.connect()
        ch = c.channel()

        def holds(queue, args=None):
            ch.queue_declare(queue, durable=True, arguments=args or {})
            for i in range(12):
                ch.basic_publish("", queue, b"%d" % i)
            return ch.queue_declare(queue, passive=True).method.message_count
        assert holds("p1") == 3
        assert holds("pop1") == 2
        assert holds("p2", {"x-max-length": 1}) == 1
        assert holds("p3", {"x-max-length": 7}) == 3
        assert holds("x1") == 12
        # another file changes them for the queues that are there
        d["policies"] = [policy("high", "^x", {"max-length": 4, "overflow": "reject-publish"}, 5, "classic_queues")]
        s.define(d)
        c.close()
        s.broker.restart()
        c = s.connect()
        ch = c.channel()
        assert holds("x1") == 4
        assert holds("p4") == 9
        c.close()


def test_quorum_queues():
    """What definitions, policies and the configuration say of them."""
    def policy(name, pattern, definition, priority=0, apply_to="all"):
        return {"vhost": "/", "name": name, "pattern": pattern, "definition": definition, "priority": priority,
                "apply-to": apply_to}
    quorum = {"x-queue-type": "quorum"}
    d = {"users": [{"name": "guest", "password": "guest", "tags": "administrator"}], "vhosts": [{"name": "/"}],
         "permissions": [everything("guest")],
         "queues": [{"name": "made", "vhost": "/", "durable": True, "auto_delete": False,
                     "arguments": {"x-queue-type": "quorum", "x-max-length": 4}}],
         "policies": [policy("q", "^p", {"max-length": 3}, 5, "quorum_queues"),
                      policy("c", "^p", {"max-length": 6}, 9, "classic_queues"),
                      policy("late", "^late", {"delayed-retry-type": "all", "delayed-retry-min": 400}),
                      policy("drop", "^drop", {"delivery-limit": 0, "dead-letter-exchange": "",
                          "dead-letter-routing-key": "dead"})]}
    conf = "consumer_timeout = 300\nconsumer_timeout_response = close_channel\nquorum_queue.initial_cluster_size = 5\n"
    with Setup("quorum", conf, d) as s:
        c = s.connect()
        ch = c.channel()
        ch.confirm_delivery()

        def holds(queue, args=None):
            if args is not None:
                ch.queue_declare(queue, durable=True, arguments=args)
            for i in range(12):
                ch.basic_publish("", queue, b"%d" % i)
            return ch.queue_declare(queue, passive=True).method.message_count
        assert holds("made") == 4
        assert holds("p1", quorum) == 3
        assert holds("p2", {}) == 6
        # a message that comes back waits
        ch.queue_declare("late", durable=True, arguments=quorum)
        ch.basic_publish("", "late", b"x")
        ch.basic_nack(ch.basic_get("late")[0].delivery_tag)
        assert ch.basic_get("late")[0] is None
        time.sleep(0.5)
        m = ch.basic_get("late")[0]
        assert m and m.redelivered
        ch.basic_ack(m.delivery_tag)
        # not a single delivery may fail
        ch.queue_declare("dead", durable=True)
        ch.queue_declare("drop", durable=True, arguments=quorum)
        ch.basic_publish("", "drop", b"x")
        k = c.channel()
        k.basic_get("drop")
        k.close()
        eventually(lambda: ch.queue_declare("dead", passive=True).method.message_count == 1)
        # a consumer that takes too long
        ch.queue_declare("slow", durable=True, arguments=quorum)
        ch.basic_publish("", "slow", b"x")
        k = c.channel()
        k.basic_consume("slow", lambda *a: 0)

        def wait():
            end = time.time() + 5
            while time.time() < end:
                c.process_data_events(0.1)
        refused(ex.ChannelClosedByBroker, "delivery acknowledgement on channel 2 timed out", wait)
        # policies change for queues that are there
        d["policies"] = [policy("q", "^p", {"max-length": 2}, 5, "quorum_queues")]
        s.define(d)
        c.close()
        s.broker.restart()
        c = s.connect()
        ch = c.channel()
        eventually(lambda: ch.queue_declare("p1", passive=True).method.message_count == 2)
        c.close()
    for key, value in (("delayed-retry-type", "some"), ("delayed-retry-type", "all"), ("delayed-retry-min", 0)):
        try:
            with Setup("quorum-bad", "", dict(d, policies=[policy("x", "x", {key: value})])):
                raise AssertionError("taken: %s %s" % (key, value))
        except RuntimeError:
            pass


def test_limits():
    d = {"users": [{"name": "few", "password": "x", "tags": "", "limits": {"max-connections": 2, "max-channels": 3}},
                   {"name": "guest", "password": "guest", "tags": ""}],
         "vhosts": [{"name": "/"}, {"name": "small"}, {"name": "shut"}],
         "permissions": [everything("few"), everything("guest"), everything("guest", "small"), everything("guest", "shut")],
         "parameters": [{"vhost": "small", "component": "vhost-limits", "name": "limits",
                         "value": {"max-connections": 1, "max-queues": 2}},
                        {"vhost": "shut", "component": "vhost-limits", "name": "limits", "value": {"max-connections": 0}}]}
    with Setup("limits", "max_connections = 5\n", d) as s:
        a, b = s.connect("few", "x"), s.connect("few", "x")
        refused(ex.ProbableAccessDeniedError, "connection refused for user 'few': user connection limit (2) is reached",
                lambda: s.connect("few", "x"))
        a.channel(), a.channel(), b.channel()
        refused(ex.ConnectionClosedByBroker,
                "number of channels opened for user 'few' has reached the maximum allowed user limit of 3", b.channel)
        a.close()
        s.connect("few", "x").close()
        c = s.connect(vhost="small")
        refused(ex.ProbableAccessDeniedError, "access to vhost 'small' refused for user 'guest': connection limit (1) is reached",
                lambda: s.connect(vhost="small"))
        refused(ex.ProbableAccessDeniedError, "access to vhost 'shut' refused for user 'guest': connection limit (0) is reached",
                lambda: s.connect(vhost="shut"))
        ch = c.channel()
        ch.queue_declare("1", durable=True)
        ch.queue_declare("2", durable=True)
        refused(ex.ChannelClosedByBroker, "cannot declare queue '3': queue limit in vhost 'small' (2) is reached",
                lambda: ch.queue_declare("3", durable=True))
        more = [s.connect() for _ in range(4)]
        refused(ex.ProbableAccessDeniedError, "connection refused: node connection limit (5) is reached", s.connect)
        for x in more:
            x.close()


CONF = """# comment
default_user = admin
default_pass = 'se#cret'   # another
default_vhost = start
default_user_tags.monitoring = true
default_permissions.configure = ^a
default_permissions.write = .*
default_permissions.read = .*
loopback_users = none
heartbeat = 17
channel_max = 5
frame_max = 64KB
max_message_size = 1000
consumer_max_per_channel = 2
channel_tx_message_max = 3
anonymous_login_user = none
auth_mechanisms.1 = AMQPLAIN
auth_mechanisms.2 = PLAIN
cluster_name = named
deprecated_features.permit.transient_nonexcl_queues = true
default_limits.vhosts.1.pattern = ^start$
default_limits.vhosts.1.max_queues = 3
default_policies.operator.short.queue_pattern = ^a-short
default_policies.operator.short.apply_to = classic_queues
default_policies.operator.short.expires = 1s
default_users.extra.vhost_pattern = ^st
default_users.extra.password = $(EXTRA_PASSWORD)
default_users.extra.tags = policymaker,monitoring
vm_memory_high_watermark.relative = 0.4
auth_ldap.port = 389
"""


def test_configuration():
    os.environ["EXTRA_PASSWORD"] = "from-outside"
    with Setup("configuration", CONF) as s:
        refused(ex.ProbableAuthenticationError, "ACCESS_REFUSED", s.connect)
        c = s.connect("admin", "se#cret", "start")
        p = c._impl.server_properties
        assert c._impl.params is not None and p["cluster_name"] in ("named", b"named")
        assert c._impl.params.channel_max == 5 and c._impl.params.frame_max == 65536, c._impl.params
        assert c._impl.params.heartbeat == 17, c._impl.params.heartbeat
        ch = c.channel()
        ch.queue_declare("a1")
        for t in ("x", "y"):
            ch.basic_consume("a1", lambda *_: None, consumer_tag=t)
        refused(ex.ConnectionClosedByBroker, "reached maximum (2) of consumers per channel",
                lambda: ch.basic_consume("a1", lambda *_: None))
        c = s.connect("admin", "se#cret", "start")
        ch = c.channel()
        ch.tx_select()

        def four():
            for _ in range(4):
                ch.basic_publish("", "a1", b"")
            ch.tx_commit()
        refused(ex.ChannelClosedByBroker, "transaction has reached the maximum of 3 uncommitted publishes", four)
        ch = c.channel()
        ch.confirm_delivery()
        refused(ex.ChannelClosedByBroker, "message size 1001 is larger than configured max size 1000",
                lambda: ch.basic_publish("", "a1", b"x" * 1001))
        refused(ex.ChannelClosedByBroker, "configure access to queue 'b' in vhost 'start' refused for user 'admin'",
                lambda: c.channel().queue_declare("b"))
        c.channel().queue_declare("a-short", durable=True)

        def gone():
            try:
                c.channel().queue_declare("a-short", passive=True)
            except ex.ChannelClosedByBroker:
                return True
            time.sleep(1.2)
            return False
        eventually(gone, 8)
        c.close()
        c = s.connect("extra", "from-outside", "start")
        c.channel().queue_declare("anything", durable=True)
        refused(ex.ChannelClosedByBroker, "queue limit in vhost 'start' (3) is reached",
                lambda: [c.channel().queue_declare("more%d" % i, durable=True) for i in range(3)])
        c.close()
        log = open(s.log).read()
        assert "vm_memory_high_watermark" not in log, log
        assert "auth_ldap.port is for a plugin" in log, log
        assert "se#cret" not in log and "from-outside" not in log


def test_listeners():
    import socket
    import subprocess
    ports = []
    for _ in range(2):
        with socket.socket() as x:
            x.bind(("127.0.0.1", 0))
            ports.append(x.getsockname()[1])
    with tempfile.TemporaryDirectory() as d:
        conf = os.path.join(d, "conf.d")
        os.mkdir(conf)
        with open(os.path.join(conf, "10-a.conf"), "w") as f:
            f.write("listeners.tcp.local = 127.0.0.1:%d\nheartbeat = 1\n" % ports[0])
        with open(os.path.join(conf, "20-b.conf"), "w") as f:
            f.write("listeners.tcp.any = %d\nheartbeat = 2\n" % ports[1])
        import broker as b
        p = subprocess.Popen([os.path.join(b.ROOT, "build", "loup-rabbitmq"), "--config", conf, "--data", os.path.join(d, "x")],
                             stdout=subprocess.DEVNULL)
        try:
            for port in ports:
                def up():
                    try:
                        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port))
                    except ex.AMQPConnectionError:
                        return False
                    assert c._impl.params.heartbeat == 2
                    c.close()
                    return True
                eventually(up)
        finally:
            p.kill()
            p.wait()


def test_refused_to_start():
    import subprocess
    import broker as b
    cases = [
        ("conf", "nonsense.key = 1", "You've tried to set nonsense.key, but there is no setting with that name."),
        ("conf", "heartbeat = soon", 'Error transforming datatype for: heartbeat\n"soon" cannot be converted to an integer'),
        ("conf", "just words", "line 1 is not of the form"),
        ("conf", "listeners.ssl.default = 5671\nssl_options.certfile = /nowhere.pem", "ssl_options.certfile invalid, PEM file does not exist"),
        ("conf", "auth_backends.1 = ldap", "only the internal authentication backend"),
        ("conf", "load_definitions = /nowhere/x.json", "file does not exist"),
        ("json", "[1,", "not_json"),
        ("json", '{"users": [{"name": "a"}]}', "tags_not_present"),
        ("json", '{"queues": [{"name": "a"}]}', "missing the virtual host field"),
        ("json", '{"queues": [{"name": "a", "vhost": "v"}]}', 'Please create virtual host "v" prior to importing definitions.'),
        ("json", '{"vhosts":[{"name":"/"}],"policies":[{"vhost":"/","name":"p","pattern":"(","definition":{"max-length":1}}]}',
         "pattern should be regular expression but is invalid"),
        ("json", '{"vhosts":[{"name":"/"}],"policies":[{"vhost":"/","name":"p","pattern":"x","definition":{"max-length":-1}}]}',
         "-1 is not a valid maximum length"),
        ("json", '{"vhosts":[{"name":"/"}],"policies":[{"vhost":"/","name":"p","pattern":"x","definition":{"what":1}}]}',
         '[{<<"what">>,1}] are not recognised policy settings'),
        ("json", '{"vhosts":[{"name":"/"}],"parameters":[{"vhost":"/","component":"shovel","name":"p","value":{}}]}',
         "component shovel not found"),
        ("json", '{"vhosts":[{"name":"/"}],"queues":[{"vhost":"/","name":"p","arguments":{"x-max-length":-1}}]}',
            "invalid arg 'x-max-length'"),
    ]
    for kind, text, expected in cases:
        with tempfile.TemporaryDirectory() as d:
            conf = os.path.join(d, "c.conf")
            defs = os.path.join(d, "d.json")
            with open(conf, "w") as f:
                f.write(text if kind == "conf" else "load_definitions = " + defs)
            with open(defs, "w") as f:
                f.write(text)
            r = subprocess.run([os.path.join(b.ROOT, "build", "loup-rabbitmq"), "--config", conf, "--data", os.path.join(d, "x"),
                                "--port", "1"], capture_output=True, text=True, timeout=20)
            assert r.returncode == 1 and expected in r.stdout, (text, r.returncode, r.stdout, r.stderr)


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else None
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and only in ("all", n[5:], n)]

    def run(t):
        try:
            t[1]()
            return t[0], None
        except BaseException as e:
            import traceback
            return t[0], traceback.format_exc()
    bad = 0
    with ThreadPoolExecutor(4) as pool:
        for name, why in pool.map(run, tests):
            print(name[5:], "ok" if why is None else "FAILED\n" + why)
            bad += why is not None
    print(len(tests), "tests,", bad, "failed")
    sys.exit(1 if bad or not tests else 0)
