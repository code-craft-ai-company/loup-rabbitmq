#!/usr/bin/env python3
"""The management plugin's HTTP API, checked over HTTP. Needs `pip install pika`; run tools/build.sh first.

    python tests/harness/management.py [test|all] [log directory]

Most of these are the cases of upstream's rabbit_mgmt_http_SUITE (deps/rabbitmq_management/test), written again in
Python: the paths, the bodies, the status codes and the values that are expected are upstream's.
Every test has a broker of its own; they run side by side.
"""
import base64, contextlib, http.client, json, os, re, socket, sys, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

import pika
from pika import exceptions as ex

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from broker import Broker

LOGS = None
OK2 = (200, 201, 202, 204)
ALL = {"configure": ".*", "write": ".*", "read": ".*"}
PLUGINS = ("rabbitmq_management",)


class Api(Broker):
    """A broker with the management plugin, and a client of its API. Every call gives what was sent back, read as JSON."""

    def __init__(self, name, config=""):
        super().__init__(os.path.join(LOGS, "management-" + name + ".log") if LOGS else None, plugins=PLUGINS, config=config)
        self.name = name

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()

    def raw(self, method, path, body=None, user="guest:guest", headers=None, base="/api", port=None):
        """(status, headers in lower case, body)"""
        h = {} if user is None else {"authorization": "Basic " + base64.b64encode(user.encode()).decode()}
        if body is not None and not isinstance(body, (bytes, str)):
            body = json.dumps(body)
        if body is not None and "content-type" not in (headers or {}):
            h["content-type"] = "application/json"
        h.update({k: v for k, v in (headers or {}).items() if v is not None})
        c = http.client.HTTPConnection("127.0.0.1", port or self.management_port, timeout=20)
        try:
            c.request(method, base + path, body.encode() if isinstance(body, str) else body, h)
            r = c.getresponse()
            return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
        finally:
            c.close()

    def call(self, method, path, body, codes, user, headers=None):
        codes = (codes,) if isinstance(codes, int) else codes
        s, h, b = self.raw(method, path, body, user, headers)
        assert s in codes, "%s %s: %d instead of %s: %s" % (method, path, s, codes, b[:300])
        self.headers = h
        return json.loads(b) if b and "json" in h.get("content-type", "") else b

    def get(self, path, codes=200, user="guest:guest"):
        return self.call("GET", path, None, codes, user)

    def put(self, path, body=None, codes=OK2, user="guest:guest"):
        return self.call("PUT", path, body, codes, user)

    def post(self, path, body=None, codes=OK2, user="guest:guest", headers=None):
        return self.call("POST", path, body, codes, user, headers)

    def delete(self, path, codes=OK2, user="guest:guest", body=None):
        return self.call("DELETE", path, body, codes, user)

    def user(self, name, tags="management", vhosts=()):
        self.put("/users/" + name, {"password": name, "tags": tags})
        for v in vhosts:
            self.put("/permissions/%s/%s" % (urllib.parse.quote(v, ""), name), ALL)
        return name + ":" + name

    def vhost(self, name):
        self.put("/vhosts/" + name)
        self.put("/permissions/%s/guest" % name, ALL)

    def queue(self, name, vhost="%2F", kind=None, **arguments):
        if kind:
            arguments["x-queue-type"] = kind
        self.put("/queues/%s/%s" % (vhost, name), {"durable": True, "arguments": arguments})

    def publish(self, queue, payload="Hello world", **more):
        return self.post("/exchanges/%2F/amq.default/publish", message(queue, payload, **more), 200)

    @contextlib.contextmanager
    def amqp(self, user="guest:guest", vhost="/", **more):
        c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", self.port, vhost, pika.PlainCredentials(*user.split(":")), **more))
        try:
            yield c
        finally:
            if c.is_open:
                c.close()


def message(key, payload="Hello world", headers=None, encoding="string"):
    return {"exchange": "", "routing_key": key, "properties": {"delivery_mode": 2, "headers": headers or {}}, "payload": payload,
            "payload_encoding": encoding}


def holds(expected, got):
    """What is expected is there; more may be. Lists are held to their length and order."""
    if isinstance(expected, dict):
        return isinstance(got, dict) and all((v is None or k in got) and holds(v, got.get(k)) for k, v in expected.items())
    if isinstance(expected, list):
        return isinstance(got, list) and len(got) == len(expected) and all(holds(a, b) for a, b in zip(expected, got))
    return type(expected) is type(got) and expected == got


def expect(expected, got):
    assert holds(expected, got), "expected %s, got %s" % (json.dumps(expected), json.dumps(got)[:1500])


def expect_all(expected, got):
    """As `expect`, in any order."""
    left = list(got)
    for e in expected:
        found = [g for g in left if holds(e, g)]
        assert found, "expected %s in %s" % (json.dumps(e), json.dumps(got)[:1500])
        left.remove(found[0])
    assert not left, "not expected: %s" % json.dumps(left)[:1500]


def eventually(check, seconds=20):
    until = time.time() + seconds
    while True:
        try:
            r = check()
            assert r is None or r, "it stayed %r" % (r,)
            return r
        except AssertionError:
            if time.time() > until:
                raise
        time.sleep(0.1)


GET = {"ackmode": "ack_requeue_false", "count": 1, "encoding": "auto"}
KEEP = {"ackmode": "ack_requeue_true", "count": 1, "encoding": "auto"}


def test_overview(b):
    assert b.get("/overview")["listeners"]
    u = b.user("myuser")
    b.get("/overview", user=u)
    b.put("/cluster-name", {"name": "foo"}, 401, u)
    b.put("/cluster-name", {"name": "foo"})
    assert b.get("/cluster-name", user=u) == {"name": "foo"}
    assert b.get("/version") == "4.4.2"
    assert b.get("/extensions") == [{"javascript": "dispatcher.js"}]
    o = b.get("/overview")
    assert o["definitions"]["require_definition_json_extension"] is False and o["require_definition_json_extension"] is False


def test_nodes(b):
    user, monitor = b.user("user"), b.user("monitor", "monitoring")
    node = {"type": "disc", "running": True}
    expect([node], b.get("/nodes"))
    expect([node], b.get("/nodes", user=monitor))
    b.get("/nodes", 401, user)
    b.get("/nodes/does-not-exist", 404)
    path = "/nodes/" + b.get("/nodes")[0]["name"]
    expect(node, b.get(path))
    expect(node, b.get(path, user=monitor))
    b.get(path, 401, user)
    keys = {"total", "connection_readers", "connection_writers", "connection_channels", "connection_other", "queue_procs", "plugins",
            "other_proc", "mnesia", "mgmt_db", "msg_index", "other_ets", "binary", "code", "atom", "other_system", "allocated_unused",
            "reserved_unallocated"}
    m = b.get(path + "/memory")["memory"]
    assert not keys - set(m), keys - set(m)
    r = b.get(path + "/memory/relative")["memory"]
    assert r["total"] == 100 and not keys - set(r)
    assert 60 <= sum(v for k, v in r.items() if k != "total") <= 140, r
    b.get("/nodes/nonode/memory", 404)
    b.get("/nodes/nonode/memory/relative", 404)
    b.get("/nodes/nonode/memory/ets", 404)
    assert b.get(path + "/memory/ets/blahblah")["ets_tables_memory"] == "no_tables"


def test_auth(b):
    u = b.user("user", "")
    s, h, _ = b.raw("GET", "/overview", user=None)
    assert s == 401 and "www-authenticate" in h
    s, h, body = b.raw("GET", "/queues", user="user_no_access:password_no_access")
    assert s == 401 and h["content-type"] == "application/json"
    expect({"error": "not_authorized", "reason": "Not_Authorized"}, json.loads(body))
    b.get("/overview", 401, u)
    b.get("/overview")
    s, h, body = b.raw("POST", "/login", "username=user&password=wrong", None, {"content-type": "application/x-www-form-urlencoded"})
    assert s == 401 and "set-cookie" not in h
    m = b.user("myuser")
    form = {"content-type": "application/x-www-form-urlencoded"}
    s, h, body = b.raw("POST", "/login", "username=myuser&password=myuser", None, form)
    assert s == 200 and "set-cookie" not in h, (s, body)
    body = json.loads(body)
    assert body["token"] == {"type": "basic", "value": base64.b64encode(m.encode()).decode()} and body["user"]["name"] == "myuser", body
    s, h, body = b.raw("POST", "/login", "username=myuser&password=my&=user", None, form)
    assert s == 400 and json.loads(body)["error"] == "bad_request"
    assert b.raw("POST", "/login", "access_token=root-login-marker&=x", None, form, base="")[0] == 400
    expect({"name": "guest", "tags": ["administrator"]}, b.get("/whoami"))


def test_vhosts(b):
    expect([{"name": "/"}], b.get("/vhosts"))
    b.put("/vhosts/myvhost", codes=201)
    b.put("/vhosts/myvhost", codes=204)
    expect_all([{"name": "/"}, {"name": "myvhost"}], b.get("/vhosts"))
    expect({"name": "/"}, b.get("/vhosts/%2F"))
    expect({"name": "myvhost", "cluster_state": {"rabbit@localhost": "running"}}, b.get("/vhosts/myvhost"))
    b.post("/vhosts/myvhost/start/rabbit@localhost", [])
    b.post("/vhosts/myvhost/start/does-not-exist", [], 400)
    b.delete("/vhosts/myvhost")
    b.get("/vhosts/myvhost", 404)
    b.delete("/vhosts/myvhost", 404)
    b.put("/vhosts/myvhost", {"description": "vhost description", "tags": "tag1,tag2"})
    expect({"name": "myvhost", "metadata": {"description": "vhost description", "default_queue_type": "classic", "tags": ["tag1", "tag2"]}},
           b.get("/vhosts/myvhost"))
    for on in (True, True, False):
        b.put("/vhosts/myvhost", {"tracing": on})
        expect({"name": "myvhost", "tracing": on}, b.get("/vhosts/myvhost"))
    for bad in ("", "made-up-queue-type"):
        b.put("/vhosts/dqt", {"default_queue_type": bad}, 400)
        b.get("/vhosts/dqt", 404)
        b.put("/vhosts/dqt", {"default_queue_type": "classic"})
        b.put("/vhosts/dqt", {"default_queue_type": bad}, 400)
        assert b.get("/vhosts/dqt")["metadata"]["default_queue_type"] == "classic"
        b.delete("/vhosts/dqt")
    b.put("/vhosts/qv", {"default_queue_type": "quorum"})
    b.put("/permissions/qv/guest", ALL)
    b.put("/queues/qv/q", {"durable": True})
    assert b.get("/queues/qv/q")["type"] == "quorum"


def test_vhost_deletion_protection(b):
    b.put("/vhosts/kept")
    b.post("/vhosts/kept/deletion/protection", codes=OK2)
    expect({"protected_from_deletion": True}, b.get("/vhosts/kept"))
    b.delete("/vhosts/kept", 412)
    b.delete("/vhosts/kept/deletion/protection")
    b.post("/vhosts/kept/deletion/protection", codes=OK2)
    b.delete("/vhosts/kept", 412)
    b.delete("/vhosts/kept/deletion/protection")
    b.delete("/vhosts/kept")


def test_users(b):
    p = "/users/users_test"
    sha, md5 = "rabbit_password_hashing_sha256", "rabbit_password_hashing_md5"
    h = "IECV6PZI/Invh0DL187KFpkO5Jc="
    b.get(p, 404)
    b.put(p, "Something not JSON", 400)
    b.put(p, {"flim": "flam"}, 400)
    b.put(p, {"tags": ["management"], "password": "users_test"})
    b.put(p, {"password_hash": "not_hash"}, 400)
    for more, algorithm in (({}, sha), ({"hashing_algorithm": md5}, md5)):
        b.put(p, dict(more, password_hash=h, tags="management"))
        u = b.get(p)
        expect({"name": "users_test", "tags": ["management"], "has_password": True, "hashing_algorithm": algorithm}, u)
        assert "password_hash" not in u
    b.put(p, {"password_hash": "", "tags": ["management"]})
    expect({"has_password": False}, b.get(p))
    b.put(p, {"password": "password", "tags": ["administrator", "foo"]})
    expect({"name": "users_test", "tags": ["administrator", "foo"]}, b.get(p))
    users = b.get("/users")
    expect_all([{"name": "users_test", "tags": ["administrator", "foo"]}, {"name": "guest", "tags": ["administrator"]}], users)
    assert not any("password_hash" in u for u in users)
    assert all(sorted(u) == ["has_password", "name"] for u in b.get("/users?columns=name,has_password"))
    b.get("/overview", user="users_test:password")
    b.put(p, {"password": "password", "tags": []})
    assert b.get(p)["tags"] == []
    b.delete(p)
    b.get("/overview", 401, "users_test:password")
    b.get(p, 404)
    b.put("/users/one", {"administrator": "true", "password": "one"})
    b.put("/users/two", {"administrator": "false", "password": "two"})
    assert b.get("/users/one")["tags"] == ["administrator"] and b.get("/users/two")["tags"] == []
    b.put("/users/no-tags", {"password": "password"}, 400)
    b.put("/users/both", {"password": "password", "password_hash": "password_hash"}, 400)
    b.put("/users/both", {"tags": "management", "password": "password", "password_hash": "password_hash"}, 400)
    b.put("/users/no-pwd", {"tags": "management"})
    expect({"tags": ["management"], "has_password": False, "hashing_algorithm": sha}, b.get("/users/no-pwd"))
    b.put("/users/one", {"tags": "management"})
    assert b.get("/users/one")["has_password"] is False
    hashed = b.post("/auth/hash_password", {"password": "some_password"}, 200)["ok"]
    b.put("/users/user12", {"tags": "administrator", "password_hash": hashed})
    b.get("/users/user12", user="user12:some_password")
    b.get("/auth/hash_password/some_password", 404)
    b.post("/auth/hash_password", {"password": 12345}, 400)
    most = 0
    for n in (16, 32, 64, 100, 128, 256):
        if b.raw("PUT", "/users/many", {"password": "x", "tags": ",".join("t%d" % i for i in range(n + 1))})[0] == 400:
            most = n
            break
    assert most, "any number of tags is taken"
    b.put("/users/many", {"password": "x", "tags": ",".join("t%d" % i for i in range(most))})


def test_users_deleted_together(b):
    b.user("plain", vhosts=["/"])
    for n in ("one", "two", "three"):
        b.user(n)
    b.user("kept", "management,protected")
    assert sorted(u["name"] for u in b.get("/users/without-permissions")) == ["kept", "one", "three", "two"]
    b.put("/users/kept", {"password": "new", "tags": "management,protected"}, 400)
    b.delete("/users/kept", 400)
    b.post("/users/bulk-delete", {"users": ["one", "two", "kept"]})
    assert sorted(u["name"] for u in b.get("/users")) == ["guest", "kept", "plain", "three"]


def test_user_with_permissions(b):
    b.put("/vhosts/vhost42")
    b.put("/vhosts/vhost43")
    b.put("/users/u", {"password": "u", "tags": "management", "permissions": {"vhost42": ALL, "vhost43": ALL}})
    u = "u:u"
    expect_all([{"name": "vhost42", "tracing": False}, {"name": "vhost43", "tracing": False}], b.get("/vhosts", user=u))
    for v in ("vhost42", "vhost43"):
        b.put("/queues/%s/myqueue" % v, {"durable": True}, user=u)
        for path in ("/exchanges/%s/", "/exchanges/%s/amq.direct", "/queues/%s/", "/queues/%s/myqueue", "/bindings/%s/",
                     "/queues/%s/myqueue/bindings", "/exchanges/%s/amq.default/bindings/source",
                     "/exchanges/%s/amq.default/bindings/destination", "/bindings/%s/e/amq.default/q/myqueue",
                     "/bindings/%s/e/amq.default/q/myqueue/myqueue"):
            b.get(path % v, user=u)


def test_credential_validator(b):
    b.put("/users/abc", {"password": "_", "tags": "management"}, 400)
    b.put("/users/abc", {"password": "password", "tags": "management"})


test_credential_validator.config = "credential_validator.validation_backend = rabbit_credential_validator_min_password_length\ncredential_validator.min_length = 5\n"


def test_permissions(b):
    b.put("/permissions/wrong/guest", ALL, 400)
    b.put("/permissions/%2F/wrong", ALL, 400)
    b.put("/permissions/%2F/guest", dict(ALL, configure="["), 400)
    b.put("/permissions/%2F/guest", ALL)
    own = dict(ALL, user="guest", vhost="/")
    assert own in b.get("/permissions")
    foo = {"configure": "foo", "write": "foo", "read": "foo"}
    for u in ("u1", "u2"):
        b.put("/users/" + u, {"password": u, "tags": "administrator"})
    for v in ("v1", "v2"):
        b.put("/vhosts/" + v)
    before = len(b.get("/permissions"))
    b.put("/permissions/v1/u1", foo)
    b.put("/permissions/v2/u1", foo)
    b.put("/permissions/v1/u2", foo)
    assert len(b.get("/permissions")) == before + 3
    assert len(b.get("/users/u1/permissions")) == 2 and len(b.get("/users/u2/permissions")) == 1
    assert b.get("/permissions/v1/u1") == dict(foo, user="u1", vhost="v1")
    b.get("/users/notmyuser/permissions", 404)
    b.get("/vhosts/notmyvhost/permissions", 404)
    b.delete("/permissions/v1/u1")
    b.get("/permissions/v1/u1", 404)
    t = {"exchange": "amq.topic", "write": "^a", "read": "^b"}
    b.put("/topic-permissions/v1/u1", t)
    b.put("/topic-permissions/v2/u1", t)
    b.put("/topic-permissions/v1/u2", t)
    b.put("/topic-permissions/v1/u1", dict(t, exchange="amq.direct"))
    count = lambda p: len(b.get(p))
    assert [count(p) for p in ("/topic-permissions", "/users/u1/topic-permissions", "/users/u2/topic-permissions",
                               "/vhosts/v1/topic-permissions", "/vhosts/v2/topic-permissions", "/topic-permissions/v1/u1")] == [4, 3, 1, 3, 1, 2]
    b.get("/users/notmyuser/topic-permissions", 404)
    b.get("/vhosts/notmyvhost/topic-permissions", 404)
    b.get("/topic-permissions/v1/notmyuser", 404)
    b.get("/topic-permissions/notmyvhost/u2", 404)
    b.delete("/topic-permissions/v1/u1/amq.direct")
    assert count("/topic-permissions") == 3
    b.delete("/topic-permissions/v1/u1")
    assert count("/topic-permissions") == 2


def test_exchanges(b):
    good = {"type": "direct", "durable": "true"}
    b.vhost("myvhost")
    b.get("/exchanges/myvhost/foo", 404)
    b.put("/exchanges/myvhost/foo", good, 201)
    b.put("/exchanges/myvhost/foo", good, 204)
    b.get("/exchanges/%2F/foo", 404)
    expect({"name": "foo", "vhost": "myvhost", "type": "direct", "durable": True, "auto_delete": False, "internal": False,
            "arguments": {}}, b.get("/exchanges/myvhost/foo"))
    b.put("/exchanges/badvhost/bar", good, 404)
    b.put("/exchanges/myvhost/bar", {"type": "bad_exchange_type"}, 400)
    b.put("/exchanges/myvhost/bar", {"type": "direct", "durable": "troo"}, 400)
    b.put("/exchanges/myvhost/foo", {"type": "direct", "durable": False}, 400)
    b.put("/exchanges/myvhost/x", {"type": "direct", "node": "a" * 256}, 400)
    b.delete("/exchanges/myvhost/foo")
    b.delete("/exchanges/myvhost/foo", 404)
    b.get("/exchanges/badvhost", 404)


def test_wrong_field_types(b):
    b.post("/exchanges/%2F/amq.default/publish", {"properties": "x", "routing_key": "q1", "payload": "x", "payload_encoding": "string"}, 400)
    b.put("/queues/%2F/wrong-types-q", {"durable": True, "arguments": "x"}, 400)
    b.post("/bindings/%2F/e/amq.topic/q/wrong-types-q", {"routing_key": "k", "arguments": "x"}, 400)
    b.put("/users/wrong-types-user", {"password": "p", "tags": 123}, 400)
    for body in ("[]", '"str"'):
        b.post("/bindings/%2F/e/amq.direct/q/myqueue", body, 400)


def test_queues(b):
    good = {"durable": True}
    b.get("/queues/%2F/foo", 404)
    b.put("/queues/%2F/foo", good, 201)
    b.put("/queues/%2F/foo", good, 204)
    b.put("/queues/badvhost/bar", good, 404)
    b.put("/queues/%2F/bar", {"durable": "troo"}, 400)
    b.put("/queues/%2F/foo", {"durable": False}, 400)
    b.put("/queues/%2F/baz", good)
    row = lambda n: {"name": n, "vhost": "/", "durable": True, "auto_delete": False, "exclusive": False,
                     "arguments": {"x-queue-type": "classic"}, "storage_version": 2}
    eventually(lambda: expect([row("baz"), row("foo")], b.get("/queues/%2F")))
    expect(row("foo"), b.get("/queues/%2F/foo"))
    b.delete("/queues/%2F/foo")
    b.delete("/queues/%2F/baz")
    b.delete("/queues/%2F/foo", 404)
    b.get("/queues/badvhost", 404)
    b.queue("q")
    b.post("/queues/%2F/q/actions", {"action": "change_colour"}, 400)
    b.queue("arguments-test", **{"x-expires": 1800000})
    assert b.get("/queues/%2F/arguments-test")["arguments"]["x-expires"] == 1800000


def test_quorum_queues(b):
    b.get("/queues/%2f/qq", 404)
    for _ in range(2):
        b.queue("qq", kind="quorum")
        ages = "?lengths_age=60&lengths_incr=5&msg_rates_age=60&msg_rates_incr=5&data_rates_age=60&data_rates_incr=5"
        eventually(lambda: b.get("/queues/%2f/qq" + ages).get("messages") == 0)
        with b.amqp() as c:
            ch = c.channel()
            for _ in range(2):
                ch.basic_publish("", "qq", b"message")
            eventually(lambda: b.get("/queues/%2f/qq" + ages)["messages"] == 2)
        [r] = b.get("/queues/quorum/%2f/qq/status")
        assert sorted(r) == sorted(["Commit Index", "Last Applied", "Last Log Index", "Last Written", "Machine Version", "Membership",
                                    "Node Name", "Raft State", "Snapshot Index", "Term"]), r
        b.delete("/queues/%2f/qq")
    b.queue("cq")
    expect({"reason": "classic_queue_not_supported", "status": "failed"}, b.get("/queues/quorum/%2f/cq/status", 503))
    b.put("/vhosts/other")
    u = b.user("u")
    b.put("/permissions/other/guest", ALL)
    b.queue("qq", "other", "quorum")
    b.get("/queues/quorum/other/qq/status", 404, u)
    b.put("/permissions/other/u", ALL)
    b.get("/queues/quorum/other/qq/status", 200, u)


def test_bindings(b):
    b.put("/exchanges/%2F/myexchange", {"type": "direct"})
    b.queue("myqueue")
    p = "/bindings/%2F/e/myexchange/q/myqueue"
    b.post(p, {"routing_key": "routing", "arguments": {}}, 201)
    b.get(p + "/rooting", 404)
    row = lambda source, key: {"source": source, "vhost": "/", "destination": "myqueue", "destination_type": "queue",
                               "routing_key": key, "arguments": {}, "properties_key": key}
    own = row("myexchange", "routing")
    assert b.get(p + "/routing") == own
    assert b.get(p) == [own]
    assert b.get("/exchanges/%2F/myexchange/bindings/source") == [own]
    expect_all([row("", "myqueue"), own], b.get("/queues/%2F/myqueue/bindings"))
    b.delete(p + "/routing")
    b.delete(p + "/routing", 404)
    body = {"routing_key": "routing", "arguments": {"foo": "bar"}}
    b.post("/bindings/%2F/e/myexchange/q/badqueue", body, 404)
    b.post("/bindings/%2F/e/badexchange/q/myqueue", body, 404)
    b.post(p, {}, 201)
    assert b.headers["location"] == "myqueue/~", b.headers
    b.post(p, body, 201)
    location = b.headers["location"]
    assert re.fullmatch(r"myqueue/routing~[A-Za-z0-9_-]+", location), location
    p1 = p[:p.rindex("/") + 1] + location
    expect({"source": "myexchange", "routing_key": "routing", "arguments": {"foo": "bar"}, "properties_key": location[8:]}, b.get(p1))
    b.get(p1 + "x", 404)
    b.delete(p1)
    b.post(p, {"routing_key": None, "arguments": {}}, 201)
    b.get("/bindings/badvhost", 404)
    b.get("/bindings/badvhost/myqueue/myexchange/routing", 404)


def test_bindings_between_exchanges(b):
    body = {"routing_key": "routing", "arguments": {}}
    b.post("/bindings/%2F/e/amq.direct/e/badexchange", body, 404)
    b.post("/bindings/%2F/e/badexchange/e/amq.fanout", body, 404)
    b.post("/bindings/%2F/e/amq.direct/e/amq.fanout", body, 201)
    assert b.headers["location"] == "amq.fanout/routing"
    row = {"source": "amq.direct", "vhost": "/", "destination": "amq.fanout", "destination_type": "exchange", "routing_key": "routing",
           "arguments": {}, "properties_key": "routing"}
    assert b.get("/bindings/%2F/e/amq.direct/e/amq.fanout/routing") == row
    assert b.get("/bindings/%2F/e/amq.direct/e/amq.fanout") == [row]
    assert b.get("/exchanges/%2F/amq.direct/bindings/source") == [row]
    assert b.get("/exchanges/%2F/amq.fanout/bindings/destination") == [row]
    b.delete("/bindings/%2F/e/amq.direct/e/amq.fanout/routing")
    b.get("/bindings/%2F/e/amq.direct/e/amq.headers/rooting", 404)


def test_who_sees_what(b):
    admin, user = b.user("isadmin", "administrator"), b.user("notadmin")
    for p in ("/vhosts/%2F", "/vhosts/%2F/permissions", "/users", "/users/guest", "/users/guest/permissions", "/permissions",
              "/permissions/%2F/guest"):
        b.get(p, 401, user)
        b.get(p, 200, admin)
    b.vhost("myvhost1")
    b.vhost("myvhost2")
    u, m = b.user("myuser", vhosts=["myvhost1"]), b.user("mymonitor", ["monitor", "management"], ["myvhost1"])
    b.queue("myqueue", "myvhost1")
    b.queue("myqueue", "myvhost2")
    for who in (u, m):
        expect([{"name": "myvhost1"}], b.get("/vhosts", user=who))
        for p in ("/exchanges", "/queues", "/bindings"):
            rows = b.get(p, user=who)
            assert rows and all(r["vhost"] == "myvhost1" for r in rows)
            b.get(p + "/myvhost1/", 200, admin)
        for p in ("/exchanges/%s/", "/exchanges/%s/amq.direct", "/queues/%s/", "/queues/%s/myqueue", "/bindings/%s/",
                  "/queues/%s/myqueue/bindings", "/exchanges/%s/amq.default/bindings/source",
                  "/exchanges/%s/amq.default/bindings/destination", "/bindings/%s/e/amq.default/q/myqueue",
                  "/bindings/%s/e/amq.default/q/myqueue/myqueue"):
            b.get(p % "myvhost1", 200, who)
            b.get(p % "myvhost2", 404, who)
    gone = {"error": "not_found", "reason": "Not Found"}
    policymaker = b.user("maker", "policymaker")
    for v in ("myvhost2", "nowhere"):
        assert b.get("/queues/%s/myqueue" % v, 404, u) == gone
        assert b.put("/queues/%s/other" % v, {"durable": True}, 404, u) == gone
        assert b.post("/queues/%s/myqueue/get" % v, {}, 404, u) == gone
        assert b.put("/policies/%s/p" % v, {"pattern": ".*", "definition": {"max-length": 1}}, 404, policymaker) == gone
        b.get("/consumers/" + v, 404, u)
    f = b.user("foo")
    b.put("/permissions/%2F/foo", {"configure": "foo.*", "write": "foo.*", "read": "foo.*"})
    b.put("/queues/%2F/bar-queue", {"durable": True}, 401, f)
    b.put("/queues/%2F/bar-queue", {"durable": True}, 401, "nonexistent:nonexistent")
    b.queue("bar-queue")
    b.delete("/queues/%2F/bar-queue", 401, f)
    b.post("/queues/%2F/bar-queue/get", GET, 404, u)


def test_connections_and_channels(b):
    user, monitor = b.user("user", vhosts=["/"]), b.user("monitor", "monitoring", ["/"])
    b.queue("test")
    who = [user, monitor, "guest:guest"]
    with b.amqp(user) as c1, b.amqp(monitor) as c2, b.amqp() as c3:
        for c in (c1, c2, c3):
            c.channel().basic_consume("test", lambda *_: None)
        def seen():
            for p in ("/connections", "/channels", "/consumers", "/consumers/%2F"):
                assert [len(b.get(p, user=w)) for w in who] == [1, 3, 3], (p, b.get(p))
        eventually(seen)
        rows = {r["user"]: r["name"] for r in b.get("/connections")}
        q = lambda n: urllib.parse.quote(n, "")
        conns = [q(rows[w.split(":")[0]]) for w in who]
        for i, n in enumerate(conns):
            for p in ("/connections/" + n, "/channels/" + n + "%20(1)", "/connections/" + n + "/channels"):
                b.get(p, 200 if i == 0 else 401, user)
                b.get(p, 200, monitor)
                r = b.get(p)
        expect({"user": "guest", "vhost": "/", "protocol": "AMQP 0-9-1", "state": "running", "type": "network",
                "client_properties": {"product": "Pika Python Client Library"}}, b.get("/connections/" + conns[2]))
        ch = b.get("/channels/" + conns[2] + "%20(1)")
        expect({"number": 1, "user": "guest", "vhost": "/", "consumer_count": 1, "confirm": False}, ch)
        expect([{"consumer_tag": ch["consumer_details"][0]["consumer_tag"], "queue": {"name": "test", "vhost": "/"}}], ch["consumer_details"])
        big = "?data_rates_age=1%s&data_rates_incr=1%s" % ("0" * 306, "0" * 306)
        b.get("/connections/" + conns[0] + big, 401, "user:wrong password")
        b.get("/connections/" + conns[0] + big, 400, user)
        b.get("/connections/" + conns[0] + "/channels?disable_stats=true&msg_rates_age=60&msg_rates_incr=0", 400, user)
        b.delete("/connections/" + conns[0], 401, monitor)
        b.delete("/connections/" + conns[1], 401, user)
        for n, w in ((conns[2], "guest:guest"), (conns[1], "guest:guest"), (conns[0], user)):
            b.delete("/connections/" + n, 204, w)
        for c in (c1, c2, c3):
            try:
                c.process_data_events(5)
                c.process_data_events(1)
                raise AssertionError("the connection is still open")
            except ex.ConnectionClosedByBroker as e:
                assert e.reply_code == 320 and "Closed via management plugin" in e.reply_text, e
    for p in ("/connections/foo", "/connections/foo/channels", "/channels/foo"):
        b.get(p, 401, user)
        b.get(p, 404)
    b.delete("/connections/foo", 401, user)
    b.delete("/connections/foo", 401, monitor)
    eventually(lambda: b.get("/connections") == [])


def test_connections_of_a_user(b):
    u = b.user("user", vhosts=["/"])
    with b.amqp(u) as c, b.amqp() as mine:
        eventually(lambda: len(b.get("/connections/username/user")) == 1)
        b.get("/connections/username/guest", 200)
        b.delete("/connections/username/user")
        try:
            c.process_data_events(5)
            raise AssertionError("the connection is still open")
        except ex.AMQPError:
            pass
        eventually(lambda: [r["user"] for r in b.get("/connections")] == ["guest"])


def test_consumers(b):
    for kind in ("classic", "quorum"):
        b.queue(kind, kind=kind)
        b.queue("sac-" + kind, kind=kind, **{"x-single-active-consumer": True})
        with b.amqp() as c:
            c.channel().basic_consume(kind, lambda *_: None, consumer_tag="my-ctag")
            row = {"exclusive": False, "ack_required": True, "active": True, "activity_status": "up", "consumer_tag": "my-ctag"}
            eventually(lambda: expect([row], b.get("/consumers")))
        eventually(lambda: b.get("/consumers") == [])
        with b.amqp() as c:
            one, two = c.channel(), c.channel()
            one.basic_consume("sac-" + kind, lambda *_: None, auto_ack=True, consumer_tag="1")
            two.basic_consume("sac-" + kind, lambda *_: None, auto_ack=True, consumer_tag="2")
            r1 = {"exclusive": False, "ack_required": False, "active": True, "activity_status": "single_active", "consumer_tag": "1"}
            eventually(lambda: expect_all([r1, dict(r1, active=False, activity_status="waiting", consumer_tag="2")], b.get("/consumers")))
            one.close()
            eventually(lambda: expect([dict(r1, consumer_tag="2")], b.get("/consumers")))
        eventually(lambda: b.get("/consumers") == [])


def test_definitions(b):
    def round_trip(key, path, body, method="PUT", vhost=None):
        paths = [(path.replace("<vhost>", v), dict(body, **({"vhost": n} if "<vhost>" in path else {})))
                 for v, n in (("%2F", "/"), ("test", "test"))][:2 if "<vhost>" in path else 1]
        for p, row in paths:
            if method == "POST":
                b.post(p, body, 201)
                p = p[:p.rindex("/") + 1] + b.headers["location"]
            else:
                b.put(p, body)
            d = b.get("/definitions")
            assert any(holds(row, r) for r in d[key]), (row, d[key])
            b.delete(p)
            b.get(p, 404)
            b.post("/definitions", d)
            got = b.get(p)
            expect({k: v for k, v in row.items() if k != "password_hash"}, got)
            b.delete(p)
    b.vhost("test")
    round_trip("queues", "/queues/<vhost>/my-queue", {"name": "my-queue", "durable": True})
    round_trip("exchanges", "/exchanges/<vhost>/my-exchange", {"name": "my-exchange", "type": "direct"})
    round_trip("bindings", "/bindings/<vhost>/e/amq.direct/e/amq.fanout", {"routing_key": "routing", "arguments": {}}, "POST")
    round_trip("policies", "/policies/<vhost>/my-policy", {"name": "my-policy", "pattern": ".*", "definition": {"max-length": 3}, "priority": 1})
    round_trip("global_parameters", "/global-parameters/good", {"name": "good", "value": {"a": "b"}})
    round_trip("users", "/users/myuser", {"name": "myuser", "password_hash": "WAbU0ZIcvjTpxM3Q3SbJhEAM2tQ=",
                                          "hashing_algorithm": "rabbit_password_hashing_sha256", "tags": ["management"]})
    round_trip("vhosts", "/vhosts/myvhost", {"name": "myvhost"})
    round_trip("permissions", "/permissions/test/guest", {"user": "guest", "vhost": "test", "configure": "c", "write": "w", "read": "r"})
    b.post("/definitions", {"exchanges": [{"name": "not.direct", "vhost": "/", "type": "definitely not direct", "durable": True,
                                           "auto_delete": False, "arguments": {}}]}, 400)
    expect({"error": "bad_request", "reason": "invalid_definitions_file"},
           b.post("/definitions", {"queues": [{"name": "vhost-scoped-queue", "durable": True}]}, 400))
    b.post("/definitions", b.get("/definitions"), 204, headers={"content-type": "application/json; charset=utf-8"})
    for version, algorithm in (("3.5.4", "md5"), ("3.6.0", "sha256")):
        b.post("/definitions", {"rabbit_version": version, "users": [
            {"name": "old", "password_hash": "WAbU0ZIcvjTpxM3Q3SbJhEAM2tQ=", "tags": "management"}]})
        assert any(holds({"name": "old", "hashing_algorithm": "rabbit_password_hashing_" + algorithm, "tags": ["management"]}, u)
                   for u in b.get("/definitions")["users"])


def test_definitions_of_a_vhost(b):
    b.vhost("other")
    b.queue("q", "other")
    b.put("/exchanges/other/x", {"type": "direct"})
    b.post("/bindings/other/e/x/q/q", {"routing_key": "k"})
    b.put("/policies/other/p", {"pattern": ".*", "definition": {"max-length": 3}, "priority": 1})
    b.put("/parameters/vhost-limits/other/limits", {"value": {"max-connections": 100}})
    d = b.get("/definitions/other")
    expect({"rabbitmq_definition_format": "single_virtual_host", "original_vhost_name": "other", "queues": [{"name": "q"}],
            "exchanges": [{"name": "x"}], "bindings": [{"source": "x"}], "policies": [{"name": "p"}],
            "parameters": [{"name": "limits", "component": "vhost-limits", "value": {"max-connections": 100}}]}, d)
    for k in ("queues", "exchanges", "bindings", "policies", "parameters"):
        assert not any("vhost" in r for r in d[k]), d[k]
    assert "default_queue_type" in d["metadata"]
    b.post("/definitions/%2F", d)
    e = b.get("/definitions/%2F")
    expect({k: d[k] for k in ("queues", "exchanges", "bindings", "policies", "parameters")}, e)
    b.post("/definitions/othervhost", {"queues": []}, 404)
    b.vhost("dqt")
    b.put("/vhosts/dqt", {"default_queue_type": "quorum", "description": "d", "tags": ["one", "tag-two"]})
    b.post("/definitions/dqt", {"queues": [{"name": "test-queue", "durable": True}]})
    assert b.get("/queues/dqt/test-queue")["type"] == "quorum"
    all = b.get("/definitions")
    expect({"rabbitmq_definition_format": "cluster", "original_cluster_name": "rabbit@localhost"}, all)
    [v] = [v for v in all["vhosts"] if v["name"] == "dqt"]
    expect({"limits": {}, "metadata": {"description": "d", "default_queue_type": "quorum", "tags": ["one", "tag-two"]}}, v)


def test_large_definitions(b):
    b.vhost("large")
    n = 2200
    b.post("/definitions/large", {"queues": [{"name": "lq-%d" % i, "durable": True} for i in range(n)],
                                  "bindings": [{"source": "amq.direct", "destination": "lq-%d" % i, "destination_type": "queue",
                                                "routing_key": "rk-%d" % i, "arguments": {}} for i in range(n)]})
    d = b.get("/definitions/large")
    assert len(d["queues"]) == n == len({q["name"] for q in d["queues"]}) == len(d["bindings"])
    assert all("type" in q and "vhost" not in q for q in d["queues"])
    b.delete("/vhosts/large")
    b.post("/definitions", {"vhosts": [{"name": "long_definitions_test-%d" % i} for i in range(120)]})
    assert len(b.get("/vhosts")) == 121


def multipart(name, data, boundary="------------x"):
    return ("--%s\r\nContent-Disposition: form-data; name=\"file\"; filename=\"%s\"\r\nContent-Type: application/json\r\n\r\n%s\r\n--%s--\r\n"
            % (boundary, name, data, boundary)).encode(), {"content-type": "multipart/form-data; boundary=" + boundary}


def test_uploaded_definitions(b):
    body, h = multipart("definitions.txt", json.dumps({"users": [], "vhosts": [{"name": "test"}]}))
    b.post("/definitions", body, headers=h)
    b.get("/vhosts/test")
    big, h = multipart("definitions.json", json.dumps({"vhosts": [{"name": "long-" + "X" * 524288 + str(i)} for i in range(16)]}))
    s = b.raw("POST", "/definitions", big, headers=h)
    assert s[0] in OK2, s
    # what a browser sends from another site
    evil, h = multipart("definitions.json", json.dumps({"users": [{"name": "cross_site_user", "password": "s3kRe7", "tags": "administrator"}]}))
    for more in ({"sec-fetch-site": "cross-site", "origin": "https://example.com"}, {"sec-fetch-site": "same-site", "origin": "https://example.com"},
                 {"sec-fetch-site": "cross-site"}):
        s, _, r = b.raw("POST", "/definitions", evil, headers=dict(h, **more))
        assert s == 403 and json.loads(r) == {"error": "forbidden", "reason": "HTTP access denied: cross-site request"}, (s, r)
        b.get("/users/cross_site_user", 404)
    b.post("/definitions", evil, 204, headers=dict(h, **{"sec-fetch-site": "same-origin"}))
    b.get("/users/cross_site_user")
    assert b.raw("GET", "/overview", headers={"sec-fetch-site": "cross-site"})[0] == 200


def test_definitions_and_exclusive_queues(b):
    with b.amqp() as c:
        ch = c.channel()
        ch.queue_declare("mine", exclusive=True)
        named = ch.queue_declare("", durable=True).method.queue
        ch.queue_declare("regular", durable=True)
        for q in ("mine", named, "regular"):
            ch.queue_bind(q, "amq.direct", "definitions-test")
        b.get("/queues/%2F/mine")
        d = b.get("/definitions")
        to = lambda d: sorted(r["destination"] for r in d["bindings"] if r["source"] == "amq.direct")
        assert to(d) == sorted([named, "regular"]) == to(b.get("/definitions/%2F")), to(d)
        assert "mine" not in [q["name"] for q in d["queues"]]
        b.delete("/queues/%2F/mine", 400)
        b.delete("/queues/%2F/mine/contents", 400)
    p = "/queues/%2F/" + urllib.parse.quote(named, "")
    b.delete(p)
    b.delete("/queues/%2F/regular")
    b.post("/definitions", d)
    b.get(p, 404)
    assert len(b.get("/bindings/%2F/e/amq.direct/q/regular")) == 1


def test_definitions_etag(b):
    b.queue("etag-queue")
    s, h, _ = b.raw("GET", "/definitions")
    v = b.raw("GET", "/definitions/%2F")[1]["etag"]
    assert s == 200 and h["etag"] != v
    s, h2, body = b.raw("GET", "/definitions", headers={"if-none-match": h["etag"]})
    assert s == 304 and body == b"" and h2["cache-control"] == "no-cache", (s, h2)
    assert b.raw("GET", "/definitions/%2F", headers={"if-none-match": v})[0] == 304
    assert b.raw("GET", "/definitions/none", headers={"if-none-match": h["etag"]})[0] == 400
    b.queue("etag-queue-2")
    s, h3, _ = b.raw("GET", "/definitions", headers={"if-none-match": h["etag"]})
    assert s == 200 and h3["etag"] != h["etag"]


def test_strange_names(b):
    b.put("/queues/%2F/%FF", {"durable": True}, 400)
    b.put("/exchanges/%2F/%FF", {"type": "direct"}, 400)
    b.queue("a%2Fb%20c%3F%C3%A9")
    assert b.get("/queues/%2F/a%2Fb%20c%3F%C3%A9")["name"] == "a/b c?é"
    b.put("/exchanges/%2F/x")
    b.post("/bindings/%2F/e/x/q/a%2Fb%20c%3F%C3%A9", {"routing_key": "k/ü ~"}, 201)
    p = b.headers["location"]
    expect({"routing_key": "k/ü ~"}, b.get("/bindings/%2F/e/x/q/" + p))
    b.delete("/bindings/%2F/e/x/q/" + p)


def test_purge(b):
    b.queue("myqueue")
    with b.amqp() as c:
        ch = c.channel()
        ch.basic_publish("", "myqueue", b"message")
        ch.basic_publish("", "myqueue", b"message")
        assert ch.basic_get("myqueue")[2] == b"message"
        b.delete("/queues/%2F/myqueue/contents")
        b.delete("/queues/%2F/badqueue/contents", 404)
        assert ch.basic_get("myqueue")[0] is None


def test_pages(b):
    b.vhost("vh1")
    for v, n in (("%2F", "test0"), ("vh1", "test1"), ("%2F", "test2_reg"), ("vh1", "reg_test3")):
        b.queue(n, v)
        b.put("/exchanges/%s/%s" % (v, n))
    def page(path, total, filtered, items, page, size, pages, names):
        r = b.get(path)
        assert (r["total_count"], r["filtered_count"], r["item_count"], r["page"], r["page_size"], r["page_count"]) == \
            (total, filtered, items, page, size, pages), (path, {k: v for k, v in r.items() if k != "items"})
        assert [q["name"] for q in r["items"]] == names, (path, [q["name"] for q in r["items"]])
        return r["items"]
    eventually(lambda: b.get("/queues?page=1&page_size=2")["total_count"] == 4)
    page("/queues?page=1&page_size=2", 4, 4, 2, 1, 2, 2, ["test0", "test2_reg"])
    page("/queues?sort=name&page=1&page_size=2", 4, 4, 2, 1, 2, 2, ["reg_test3", "test0"])
    items = page("/queues?page=1", 4, 4, 4, 1, 100, 1, ["test0", "test2_reg", "reg_test3", "test1"])
    assert not any("garbage_collection" in q for q in items)
    page("/queues?page=2&page_size=2&sort=name&sort_reverse=true", 4, 4, 2, 2, 2, 2, ["test0", "reg_test3"])
    page("/queues?page=1&page_size=2&name=reg", 4, 2, 2, 1, 2, 1, ["test2_reg", "reg_test3"])
    page("/queues?page=1&page_size=2&name=%5Ereg&use_regex=true", 4, 1, 1, 1, 2, 1, ["reg_test3"])
    items = page("/queues?columns=name,vhost&page=2&page_size=2", 4, 4, 2, 2, 2, 2, ["reg_test3", "test1"])
    assert all(sorted(q) == ["name", "vhost"] for q in items)
    page("/queues/vh1?columns=name&page=1&page_size=2", 2, 2, 2, 1, 2, 1, ["reg_test3", "test1"])
    eventually(lambda: all("garbage_collection" in q for q in b.get("/queues?columns=name,garbage_collection&page=2&page_size=2")["items"]))
    n = len(b.get("/exchanges"))
    page("/exchanges?page=1&page_size=2&name=reg", n, 2, 2, 1, 2, 1, ["test2_reg", "reg_test3"])
    page("/exchanges?page=1&page_size=2&name=%5Ereg&use_regex=true", n, 1, 1, 1, 2, 1, ["reg_test3"])
    for bad in ("page=1000", "page=-1", "page=not_an_integer_value", "page=1&page_size=not_an_integer_value", "page=1&page_size=501",
                "page=-1&page_size=-2"):
        b.get("/queues?" + bad, 400)
        b.get("/exchanges?" + bad, 400)
    u = b.user("u", vhosts=["vh1"])
    r = b.get("/queues?page=1&page_size=1&name=", user=u)
    assert (r["total_count"], r["filtered_count"], r["item_count"], r["page_count"]) == (2, 2, 1, 2), r
    with b.amqp() as c1, b.amqp() as c2, b.amqp() as c3:
        for c in (c1, c2, c3):
            c.channel()
        def three():
            for p in ("/connections", "/channels"):
                r = b.get(p + "?page=2&page_size=2")
                assert (r["total_count"], r["filtered_count"], r["item_count"], r["page"], r["page_count"]) == (3, 3, 1, 2, 2), r
        eventually(three)


def test_sorting_and_columns(b):
    b.vhost("vh19")
    for v, n in (("%2F", "test0"), ("vh19", "test1"), ("%2F", "test2"), ("vh19", "test3")):
        b.queue(n, v)
    names = lambda q: "".join(r["name"][4:] for r in b.get("/queues" + q))
    eventually(lambda: names("") == "0213")
    for q, want in (("?sort=name", "0123"), ("?sort=vhost", "0213"), ("?sort_reverse=true", "3120"), ("?sort=name&sort_reverse=true", "3210"),
                    ("?sort=vhost&sort_reverse=true", "3120")):
        assert names(q) == want, (q, names(q))
    b.get("/queues?sort=owner_pid_details.name")
    eventually(lambda: expect({"consumer_capacity": 0, "consumer_utilisation": 0, "exclusive_consumer_tag": None}, b.get("/queues/%2F")[0]))
    b.queue("columns.test", **{"x-message-ttl": 30000})
    item = {"arguments": {"x-message-ttl": 30000, "x-queue-type": "classic"}, "name": "columns.test"}
    assert b.get("/queues/%2F/columns.test?columns=arguments.x-message-ttl,name") == item, b.get("/queues/%2F/columns.test?columns=arguments.x-message-ttl,name")
    d = b.get("/queues/detailed")
    assert all("garbage_collection" in q for q in d) and any("single_active_consumer_tag" in q for q in d)
    r = b.get("/queues")
    assert not any(k in q for q in r for k in ("garbage_collection", "backing_queue_status", "single_active_consumer_tag"))


def test_ranges(b):
    b.queue("q")
    b.publish("q")
    for p in ("/overview", "/queues/%2F/q", "/exchanges/%2F/amq.default", "/vhosts/%2F", "/nodes/rabbit@localhost", "/queues", "/nodes"):
        r = b.get(p + "?lengths_age=60&lengths_incr=1&msg_rates_age=60&msg_rates_incr=1&data_rates_age=60&data_rates_incr=1&node_stats_age=60&node_stats_incr=1")
    eventually(lambda: 60 <= len(b.get("/overview?lengths_age=60&lengths_incr=1")["queue_totals"].get("messages_details", {}).get("samples", [])) <= 61)
    b.get("/overview?lengths_age=60&lengths_incr=0", 400)
    b.get("/overview?lengths_age=6000&lengths_incr=1", 400)


def test_get(b):
    b.queue("myqueue")
    def publish(*payloads):
        for p in payloads:
            b.publish("myqueue", p, headers={"x-forwarding": [{"uri": "amqp://localhost/%2F/upstream"}]})
    get = lambda **m: b.post("/queues/%2F/myqueue/get", dict(GET, **m), 200)
    publish("1aaa", "2aaa", "3aaa")
    [m] = get(truncate=1)
    expect({"redelivered": False, "exchange": "", "routing_key": "myqueue", "payload": "1", "payload_bytes": 4, "message_count": 2,
            "properties": {"headers": {"x-forwarding": [{"uri": "amqp://localhost/%2F/upstream"}]}}}, m)
    assert [m["payload"] for m in get(ackmode="ack_requeue_true", count=5)] == ["2aaa", "3aaa"]
    assert len(get(count=5)) == 2
    publish("4aaa", "5aaa")
    assert [m["payload"] for m in get(ackmode="reject_requeue_true", count=5)] == ["4aaa", "5aaa"]
    assert [m["payload"] for m in get(ackmode="reject_requeue_false", count=5)] == ["4aaa", "5aaa"]
    assert get(count=5) == []
    publish("abc")
    for n, code in ((0, 400), (-1, 400), (1001, 400), (1, 200), (1000, 200)):
        r = b.post("/queues/%2F/myqueue/get", dict(KEEP, count=n), code)
        assert code == 400 or len(r) == 1
    get()
    text, data = "Loïc was here!", base64.b64encode(b"\0" * 8 + b"\xff\xfd" + b"\0" * 8).decode()
    for _ in range(2):
        b.publish("myqueue", base64.b64encode(text.encode()).decode(), encoding="base64")
        b.publish("myqueue", data, encoding="base64")
    r = get(count=2)
    assert [(m["payload_encoding"], m["payload"]) for m in r] == [("string", text), ("base64", data)]
    r = get(count=2, encoding="base64")
    assert [(m["payload_encoding"], m["payload"]) for m in r] == [("base64", base64.b64encode(text.encode()).decode()), ("base64", data)]


def test_publish(b):
    x = "/exchanges/%2F/amq.default/publish"
    b.queue("q")
    m = message("q", headers={"x-forwarding": [{"uri": "amqp://localhost/%2F/upstream"}]})
    for _ in range(2):
        assert b.post(x, m, 200) == {"routed": True}
        [got] = b.post("/queues/%2F/q/get", GET, 200)
        expect(m, got)
        m = {k: got[k] for k in ("exchange", "routing_key", "properties", "payload", "payload_encoding")}
    assert b.publish("hmmm") == {"routed": False}
    big = message("q", "a" * 5000000)
    assert b.post(x, big, 200) == {"routed": True}
    assert b.post("/queues/%2F/q/get", GET, 200)[0]["payload"] == big["payload"]
    b.publish("q", "YWJjZA==", encoding="base64")
    assert b.post("/queues/%2F/q/get", GET, 200)[0]["payload"] == "abcd"
    b.post(x, message("q", "flibble", encoding="base64"), 400)
    b.post(x, message("q", "YWJjZA==", encoding="base99"), 400)
    b.post(x, message("a" * 256), 400)
    b.post(x, message("a" * 255), 200)
    for h in ("CC", "BCC"):
        b.post(x, message("q", headers={h: ["a" * 16385]}), 400)
    b.post(x, message("q", ["not a string"]), 400)
    for bad in ({"user_id": "foo"}, {"priority": "really high"}, {"timestamp": "recently"}, {"expiration": 1234}, {"message_id": "a" * 256},
                {"headers": {"a" * 256: "v"}}, {"headers": "x"}):
        b.post(x, dict(message("q"), properties=bad), 400)
    assert b.post("/queues/%2F/q/get", GET, 200) == []
    b.post(x, message("q"), 404, b.user("myuser"))
    assert b.raw("POST", x, message("q", "a" * 35000000))[0] == 400


def test_a_small_body_limit(b):
    b.queue("q")
    b.post("/exchanges/%2F/amq.default/publish", message("q", "a" * 300), 400)
    b.put("/queues/%2F/r", {"durable": True, "arguments": {"padding": "x" * 300}}, 400)
    body, h = multipart("definitions.json", json.dumps({"vhosts": [{"name": "test"}]}) + " " * 300)
    b.post("/definitions", body, 400, headers=h)


test_a_small_body_limit.config = "management.http.max_body_size = 200\n"


def test_content_types(b):
    b.put("/exchanges/%2F/orders", {"type": "topic", "durable": True})
    b.queue("fulfilment")
    b.user("ci-runner", "")
    binding, bulk = "/bindings/%2F/e/orders/q/fulfilment", "/users/bulk-delete"
    kinds = ("text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x", "", None)
    for path, body in ((binding, {"routing_key": "orders.created", "arguments": {}}), ("/queues/%2F/fulfilment/actions", {"action": "sync"}),
                       (bulk, {"users": ["ci-runner"]}), ("/exchanges/%2F/orders/publish", message("orders.created")),
                       ("/queues/%2F/fulfilment/get", GET)):
        for kind in kinds:
            s, _, r = b.raw("POST", path, json.dumps(body), headers={"content-type": kind})
            assert s == 415, (path, kind, s, r)
    assert b.get(binding) == []
    b.get("/users/ci-runner")
    b.post(binding, {"routing_key": "orders.created"}, 201, headers={"content-type": "application/json; charset=utf-8"})
    b.post("/queues/%2F/fulfilment/actions", {"action": "sync"}, 400)
    b.post(bulk, {"users": ["ci-runner"]}, 204)


def test_if_empty_if_unused(b):
    b.put("/exchanges/%2F/test")
    b.queue("test")
    b.post("/bindings/%2F/e/test/q/test", {})
    b.publish("test")
    b.delete("/queues/%2F/test?if-empty=true", 400)
    b.delete("/exchanges/%2F/test?if-unused=true", 400)
    b.delete("/queues/%2F/test/contents")
    with b.amqp() as c:
        c.channel().basic_consume("test", lambda *_: None)
        b.delete("/queues/%2F/test?if-unused=true", 400)
    eventually(lambda: b.get("/consumers") == [])
    b.delete("/queues/%2F/test?if-empty=true")
    b.delete("/exchanges/%2F/test?if-unused=true")


def test_global_parameters(b):
    maker = b.user("maker", "policymaker")
    first = b.get("/global-parameters")
    b.put("/global-parameters/good", {"value": {"a": "b"}})
    b.put("/global-parameters/maybe", {"value": {"c": "d"}})
    expect_all(first + [{"name": "good", "value": {"a": "b"}}, {"name": "maybe", "value": {"c": "d"}}], b.get("/global-parameters"))
    b.get("/global-parameters/oops", 404)
    assert b.get("/global-parameters/good") == {"name": "good", "value": {"a": "b"}}
    b.delete("/global-parameters/good")
    b.delete("/global-parameters/bad", 404)
    b.put("/global-parameters/cluster_name", {"value": "rabbit@evil"}, 401, maker)
    b.put("/global-parameters/internal_cluster_id", {"value": "rabbitmq-cluster-id-0000"}, 401, maker)
    b.delete("/global-parameters/internal_cluster_id", 401, maker)
    b.put("/global-parameters/ops_notes", {"value": {"owner": "platform-team"}}, user=maker)
    b.delete("/global-parameters/ops_notes", user=maker)
    b.put("/cluster-name", {"name": "rabbit@prod-west"})
    assert b.get("/global-parameters/cluster_name")["value"] == "rabbit@prod-west"
    b.delete("/global-parameters/internal_cluster_id", 400)
    for n, v in (("imported_definition_hash_value", "0123456789abcdef"), ("cluster_tags", {"region": "eu"}),
                 ("mqtt_port_to_vhost_mapping", {"1883": "/"}), ("mqtt_default_vhosts", {"CN=client": "/"})):
        p = "/global-parameters/" + n
        b.put(p, {"value": v}, 401, maker)
        b.put(p, {"value": v})
        b.delete(p, 401, maker)
        if n.startswith("mqtt"):
            b.get(p, 401, maker)
            assert n not in [r["name"] for r in b.get("/global-parameters", user=maker)]
        assert n in [r["name"] for r in b.get("/global-parameters")]
        b.delete(p)
        b.get(p, 404)


def test_policies(b):
    for kind in ("/policies", "/operator-policies"):
        one = {"vhost": "/", "name": "one", "pattern": ".*", "definition": {"max-length": 10}, "priority": 10}
        two = dict(one, name="two", definition={"expires": 100000})
        b.put(kind + "/%2F/one", one, 201)
        b.put(kind + "/%2F/one", one, 204)
        b.put(kind + "/%2F/two", two)
        b.put(kind + "/absent_vhost/two", two, 404)
        b.get(kind + "/absent_vhost/two", 404)
        expect(one, b.get(kind + "/%2F/one"))
        expect_all([one, two], b.get(kind))
        expect_all([one, two], b.get(kind + "/%2F"))
        b.put(kind + "/%2F/bad", {"pattern": ".*", "definition": {"max-lengthh": 10}}, 400)
        b.put(kind + "/%2F/bad", {"pattern": "[", "definition": {"max-length": 10}}, 400)
        b.put(kind + "/%2F/limits", {"pattern": "^x$", "definition": {"dead-letter-routing-key": "a" * 65536}}, 400)
        b.put(kind + "/%2F/" + "n" * 1025, {"pattern": "^x$", "definition": {"max-length": 10}}, 400)
        b.put(kind + "/%2F/" + "m" * 1024, {"pattern": "^x$", "definition": {"max-length": 10}})
        for n in ("one", "two", "m" * 1024):
            b.delete(kind + "/%2F/" + n)
        assert b.get(kind) == [] == b.get(kind + "/%2F")
    who = {t: b.user(t, t) for t in ("administrator", "monitoring", "policymaker", "management")}
    b.vhost("v")
    for t in who:
        b.put("/permissions/v/" + t, ALL)
    p = {"pattern": ".*", "definition": {"max-length-bytes": 3000000}}
    b.put("/policies/%2F/HA", p)
    for t in ("administrator", "policymaker"):
        b.put("/policies/v/HA", p, user=who[t])
        for path in ("/policies", "/parameters", "/policies/v", "/policies/v/HA"):
            b.get(path, user=who[t])
    for t in ("monitoring", "management"):
        b.put("/policies/v/HA", p, 401, who[t])
        b.put("/policies/%2F/HA", p, 401, who[t])
        for path, code in (("/policies", 200), ("/policies/v", 200), ("/parameters", 401), ("/policies/v/HA", 401)):
            b.get(path, code, who[t])
    b.put("/policies/%2F/HA", p, 404, who["policymaker"])
    b.get("/policies/%2F/HA", 404, who["policymaker"])
    b.put("/policies/%2F/HA", p, user=who["administrator"])
    b.queue("q", "v")
    eventually(lambda: expect({"policy": "HA", "effective_policy_definition": {"max-length-bytes": 3000000}}, b.get("/queues/v/q")))


def test_restricted_parameters(b):
    maker = b.user("maker", "policymaker")
    b.vhost("v")
    b.put("/permissions/v/maker", ALL)
    op, limits = "/parameters/operator_policy/v/op", "/parameters/vhost-limits/v/limits"
    policy = {"value": {"pattern": ".*", "definition": {"max-length": 10}, "priority": 0, "apply-to": "queues"}}
    b.put(op, policy, 401, maker)
    b.put(limits, {"value": {"max-queues": 10}}, 401, maker)
    assert b.get("/operator-policies/v") == [] == b.get("/vhost-limits/v")
    b.put(op, policy)
    b.put(limits, {"value": {"max-queues": 10}})
    b.get(op, user=maker)
    b.get(limits, user=maker)
    b.delete(op, 401, maker)
    b.delete(limits, 401, maker)
    b.delete(op)
    b.delete(limits)
    b.put("/parameters/nothing/v/x", {"value": 1}, 400)
    b.get("/parameters/vhost-limits/oops", 404)


def test_operator_policy_changes_can_be_disabled(b):
    p = {"pattern": ".*", "definition": {"max-length": 10}}
    b.put("/operator-policies/%2F/p", p, 405)
    b.delete("/operator-policies/%2F/p", 405)
    b.put("/parameters/operator_policy/%2F/p", {"value": dict(p, **{"priority": 0, "apply-to": "queues"})}, 405)
    b.put("/parameters/vhost-limits/%2F/limits", {"value": {"max-queues": 10}})
    b.delete("/parameters/vhost-limits/%2F/limits")


test_operator_policy_changes_can_be_disabled.config = "management.restrictions.operator_policy_changes.disabled = true\n"


def test_replica_operations_can_be_disabled(b):
    body = {"node": "rabbit@localhost"}
    b.post("/queues/quorum/%2F/qq.whatever/replicas/add", body, 405)
    b.delete("/queues/quorum/%2F/qq.whatever/replicas/delete", 405, body=body)
    b.post("/queues/quorum/replicas/on/rabbit@localhost/grow", body, 405)
    b.delete("/queues/quorum/replicas/on/rabbit@localhost/shrink", 405)


test_replica_operations_can_be_disabled.config = "management.restrictions.quorum_queue_replica_operations.disabled = true\n"


def test_limits(b):
    assert b.get("/vhost-limits") == [] == b.get("/user-limits")
    b.get("/vhost-limits/v1", 404)
    b.vhost("v1")
    b.vhost("v2")
    assert b.get("/vhost-limits/v1") == []
    b.put("/vhost-limits/v1/max-queues", {"value": 100}, 204)
    b.put("/vhost-limits/v1/max-connections", {"value": 200}, 204)
    b.put("/vhost-limits/v2/max-connections", {"value": 200}, 204)
    one = [{"vhost": "v1", "value": {"max-connections": 200, "max-queues": 100}}]
    two = [{"vhost": "v2", "value": {"max-connections": 200}}]
    assert b.get("/vhost-limits") == one + two and b.get("/vhost-limits/v1") == one
    none, u = b.user("none"), b.user("u", vhosts=["v1"])
    assert b.get("/vhost-limits", user=none) == [] and b.get("/vhost-limits", user=u) == one == b.get("/vhost-limits/v1", user=u)
    b.get("/vhost-limits/v1", 404, none)
    b.get("/vhost-limits/v2", 404, u)
    b.delete("/vhost-limits/v1/max-connections", 204)
    assert b.get("/vhost-limits/v1") == [{"vhost": "v1", "value": {"max-queues": 100}}]
    b.delete("/vhost-limits/v1/max-queues", 401, u)
    b.put("/vhost-limits/v1/max-channels", {"value": 200}, 400)
    b.get("/user-limits/nobody", 404)
    assert b.get("/user-limits/u") == []
    b.put("/user-limits/u/max-channels", {"value": 100}, 204)
    b.put("/user-limits/u/max-connections", {"value": 200}, 204)
    row = [{"user": "u", "value": {"max-connections": 200, "max-channels": 100}}]
    assert b.get("/user-limits/u") == row == b.get("/user-limits") == b.get("/user-limits/u", user=u)
    b.get("/user-limits", 401, u)
    b.get("/user-limits/none", 401, u)
    b.put("/user-limits/u/max-unicorns", {"value": 200}, 400)
    b.delete("/user-limits/u/max-channels", 204)
    assert b.get("/user-limits/u") == [{"user": "u", "value": {"max-connections": 200}}]


def test_rates(b):
    b.queue("myqueue")
    with b.amqp() as c:
        ch = c.channel()
        def moving():
            for _ in range(200):
                ch.basic_publish("", "myqueue", b"x")
            o = b.get("/overview")
            q, m = o["queue_totals"], o.get("message_stats", {})
            assert q.get("messages_ready", 0) > 0 and q["messages"] > 0 and m.get("publish", 0) > 0, o
            assert m["publish_details"]["rate"] > 0 and q["messages_ready_details"]["rate"] > 0 and q["messages_details"]["rate"] > 0
        eventually(moving, 40)
        r = b.get("/queues/%2F/myqueue")
        assert r["message_stats"]["publish"] > 0
        x = b.get("/exchanges/%2F/amq.default")
        assert x["message_stats"]["publish_in"] > 0, x


def test_attempts(b):
    b.delete("/auth/attempts/rabbit@localhost")
    with b.amqp():
        pass
    p = "/auth/attempts/rabbit@localhost"
    rows = {r["protocol"]: r for r in b.get(p)}
    assert rows["amqp091"] == {"protocol": "amqp091", "auth_attempts": 1, "auth_attempts_succeeded": 1, "auth_attempts_failed": 0}
    assert rows["http"]["auth_attempts"] >= 1 and rows["http"]["auth_attempts_failed"] == 0
    [r] = [r for r in b.get(p + "/source") if r["protocol"] == "amqp091"]
    expect({"remote_address": "127.0.0.1", "username": "guest", "auth_attempts": 1}, r)
    b.get("/overview", 401, "guest:wrong")
    assert {r["protocol"]: r for r in b.get(p)}["http"]["auth_attempts_failed"] == 1
    for q in ("", "/source"):
        b.get("/auth/attempts/does-not-exist" + q, 404)
    b.delete("/auth/attempts/does-not-exist", 404)


test_attempts.config = "track_auth_attempt_source = true\n"


def test_headers(b):
    o = {"origin": "https://rabbitmq.com"}
    s, h, _ = b.raw("GET", "/overview", headers=o)
    assert h["access-control-allow-origin"] == "https://rabbitmq.com" and "access-control-allow-credentials" in h
    assert not {"access-control-expose-headers", "access-control-max-age", "access-control-allow-methods", "access-control-allow-headers"} & set(h)
    assert h["vary"] == "accept, accept-encoding, origin", h["vary"]
    s, h, _ = b.raw("OPTIONS", "/overview", user=None, headers=o)
    assert s == 200 and {"access-control-allow-origin", "access-control-allow-credentials", "access-control-max-age",
                         "access-control-allow-methods"} <= set(h) and "access-control-allow-headers" not in h, h
    h = b.raw("OPTIONS", "/overview", headers=dict(o, **{"access-control-request-headers": "x-piggy-bank"}))[1]
    assert h["access-control-allow-headers"] == "x-piggy-bank"
    assert "access-control-allow-origin" not in b.raw("GET", "/overview", headers={"origin": "https://evil.com"})[1]
    for path, base in (("/whoami", "/api"), ("/index.html", "")):
        h = b.raw("GET", path, base=base)[1]
        assert h["content-security-policy"] == "default-src 'self'" and h["referrer-policy"] == "no-referrer", h


test_headers.config = """management.cors.allow_origins.1 = https://rabbitmq.com
management.csp.policy = default-src 'self'
management.headers.referrer_policy = no-referrer
"""


def test_no_basic_auth(b):
    s, h, _ = b.raw("GET", "/overview", user=None)
    assert s == 401 and "www-authenticate" not in h
    for p in ("/overview", "/nodes", "/vhosts", "/vhost-limits", "/definitions"):
        b.get(p, 401)
    b.put("/queues/%2F/myqueue", {}, 401)


test_no_basic_auth.config = "management.disable_basic_auth = true\n"


def test_pages_of_the_user_interface(b):
    for path, to in (("/cli", "/cli/index.html"), ("/api", "/api/index.html"), ("/doc/stats.html", "/api/index.html")):
        s, h, _ = b.raw("GET", path, base="", user=None)
        assert s == 301 and h["location"].endswith(to), (s, h)
    s, h, body = b.raw("GET", "/", base="", user=None)
    assert s == 200 and b"RabbitMQ" in body and h["content-type"].startswith("text/html")
    assert b.raw("GET", "/", base="", user=None, headers={"if-none-match": h["etag"]})[0] == 304
    for bad in ("/nothing", "/../rabbitmq.conf", "/%2e%2e/rabbitmq.conf", "/js/%2e%2e/%2e%2e/x"):
        assert b.raw("GET", bad, base="", user=None)[0] in (400, 404), bad


def test_another_path(b):
    s, _, body = b.raw("GET", "/overview", base="/rmq/api")
    assert s == 200 and b.raw("GET", "/", base="/rmq", user=None)[0] == 200
    assert b.raw("GET", "/overview")[0] == 404


test_another_path.config = "management.path_prefix = /rmq\n"


def test_health(b):
    for p in ("alarms", "local-alarms", "virtual-hosts", "node-is-quorum-critical", "is-in-service", "below-node-connection-limit",
              "ready-to-serve-clients", "reached-target-cluster-size", "port-listener/%d" % b.port, "protocol-listener/amqp091",
              "protocol-listener/http", "certificate-expiration/1/weeks", "metadata-store/initialized",
              "quorum-queues-without-elected-leaders/all-vhosts"):
        r = b.get("/health/checks/" + p)
        assert r["status"] == "ok", (p, r)
    b.get("/health/checks/port-listener/bananas", 400)
    b.get("/health/checks/port-listener/1", 503)
    b.get("/health/checks/protocol-listener/mqtt", 503)
    b.get("/health/checks/certificate-expiration/1/foo", 400)
    assert b.tool("set_disk_free_limit", "1000000GB")[0] == 0
    eventually(lambda: b.raw("GET", "/health/checks/alarms")[0] == 503)
    r = b.get("/health/checks/local-alarms", 503)
    expect({"status": "failed", "alarms": [{"node": "rabbit@localhost", "resource": "disk"}]}, r)
    b.queue("q")
    b.post("/exchanges/%2F/amq.default/publish", message("q"), 503)
    assert b.tool("set_disk_free_limit", "1MB")[0] == 0
    eventually(lambda: b.raw("GET", "/health/checks/alarms")[0] == 200)
    assert b.post("/queues/%2F/q/get", GET, 200) == []
    assert b.publish("q") == {"routed": True}


def test_connections_kept_open(b):
    """Several requests on one connection, also sent without waiting."""
    a = "authorization: Basic " + base64.b64encode(b"guest:guest").decode()
    with socket.create_connection(("127.0.0.1", b.management_port)) as s:
        one = ("GET /api/version HTTP/1.1\r\nhost: x\r\n%s\r\n\r\n" % a).encode()
        s.sendall(one * 3 + ("PUT /api/queues/%%2F/q HTTP/1.1\r\nhost: x\r\n%s\r\ntransfer-encoding: chunked\r\ncontent-type: application/json\r\n\r\n"
                             "8\r\n{\"durabl\r\n8\r\ne\":true}\r\n0\r\n\r\n" % a).encode() + one.replace(b"\r\n\r\n", b"\r\nconnection: close\r\n\r\n"))
        got = b""
        while True:
            d = s.recv(65536)
            if not d:
                break
            got += d
    assert got.count(b'"4.4.2"') == 4 and b"201 Created" in got, got
    b.get("/queues/%2F/q")
    for bad in (b"nonsense\r\n\r\n", b"GET / HTTP/1.1\r\nbad header\r\n\r\n", b"GET /api/version HTTP/1.1\r\nx: " + b"y" * 100000 + b"\r\n\r\n"):
        with socket.create_connection(("127.0.0.1", b.management_port)) as s:
            s.sendall(bad)
            assert s.recv(65536).startswith(b"HTTP/1.1 4"), bad[:40]
    assert b.get("/version") == "4.4.2"


def test_login_and_default_queue_types(b):
    with urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:%d/api/login" % b.management_port,
                                                       data=b"username=guest&password=guest")) as r:
        got = json.load(r)
    assert got["user"] == {"name": "guest", "tags": ["administrator"], "is_internal_user": True}, got
    assert got["token"] == {"type": "basic", "value": base64.b64encode(b"guest:guest").decode()}
    kinds = {"dqt-1": "classic", "dqt-2": "classic", "dqt-3": "quorum", "dqt-4": "stream"}
    for name, kind in kinds.items():
        b.put("/vhosts/" + name, {} if name == "dqt-1" else {"default_queue_type": kind}, 201)
    listed = {v["name"]: v["default_queue_type"] for v in b.get("/vhosts")}
    for name, kind in kinds.items():
        assert listed[name] == kind == b.get("/vhosts/" + name)["default_queue_type"], (name, listed)
        b.delete("/vhosts/" + name)


def test_encrypted_logins(b):
    def login(code=200, password="my:p\u00e4ss"):
        got = b.raw("POST", "/login", urllib.parse.urlencode({"username": "myuser", "password": password}), None,
                    {"content-type": "application/x-www-form-urlencoded"})
        assert got[0] == code, got
        return json.loads(got[2])

    def who(token, code):
        got = b.raw("GET", "/whoami", None, None, {"authorization": "Bearer " + token})
        assert got[0] == code, got
        return json.loads(got[2])
    b.put("/users/myuser", {"password": "my:p\u00e4ss", "tags": "management"}, 201)
    token = login()["token"]
    assert token["type"] == "bearer" and token["value"].startswith("rmqe."), token
    token = token["value"]
    assert token != login()["token"]["value"]
    assert who(token, 200)["name"] == "myuser"
    login(401, "wrong")
    changed = token[:-8] + ("A" if token[-8] != "A" else "B") + token[-7:]
    assert who(changed, 401) == {"error": "not_authorised", "reason": "Invalid token"}
    who("something.else.entirely", 401)
    # others may still say their password
    assert b.get("/whoami", user="guest:guest")["name"] == "guest"
    b.put("/users/myuser", {"password": "another", "tags": "management"}, 204)
    who(token, 401)


test_encrypted_logins.config = "management.credential_encryption_secret = test-secret\nmanagement.login_session_timeout = 100\n"


def test_encrypted_logins_that_end_at_once(b):
    got = b.raw("POST", "/login", "username=guest&password=guest", None, {"content-type": "application/x-www-form-urlencoded"})
    token = json.loads(got[2])["token"]["value"]
    got = b.raw("GET", "/whoami", None, None, {"authorization": "Bearer " + token})
    assert got[0] == 401 and json.loads(got[2])["reason"] == "Invalid token: expired", got


test_encrypted_logins_that_end_at_once.config = "management.credential_encryption_secret = s\nmanagement.login_session_timeout = 0\n"


if __name__ == "__main__":
    only = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else None
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and only in ("all", n[5:], n)]

    def run(t):
        try:
            with Api(t[0][5:], getattr(t[1], "config", "")) as b:
                t[1](b)
                assert b.alive(), "the broker is gone"
            return t[0], None
        except BaseException:
            import traceback
            return t[0], traceback.format_exc()
    bad = 0
    with ThreadPoolExecutor(4) as pool:
        for name, why in pool.map(run, tests):
            print(name[5:], "ok" if why is None else "FAILED\n" + why, flush=True)
            bad += why is not None
    print(len(tests), "tests,", bad, "failed")
    sys.exit(1 if bad or not tests else 0)
