#!/usr/bin/env python3
"""The stream management plugin's part of the HTTP API: python tests/harness/stream_management.py [test…|all] [log directory].
After upstream's http_SUITE of rabbitmq_stream_management (and its Java client's HttpTest). Needs `pip install pika`; run
tools/build.sh first."""
import contextlib, os, sys, time, traceback, urllib.parse
import pika
import management
from management import Api, eventually, expect, expect_all
from stream_client import *

management.PLUGINS = ("rabbitmq_stream_management",)
TESTS = []
B = None


def test(f):
    TESTS.append(f)
    return f


def q(s):
    return urllib.parse.quote(s, "")


def path_of(row):
    return "/stream/connections/%s/%s" % (q(row["vhost"]), q(row["name"]))


@contextlib.contextmanager
def client(**kw):
    c = StreamClient(B.stream_port, **kw)
    try:
        yield c
    finally:
        try:
            c.close()
        except Exception:
            pass


def shown(n, path="/stream/connections", **kw):
    def look():
        got = B.get(path, **kw)
        assert len(got) == n, got
        return got or None
    return eventually(look)


@test
def connections():
    shown(0)
    B.vhost("other")
    m = B.user("viewer", "management", ["/", "other"])
    with client(properties={"connection_name": "mine"}) as a, client(vhost="other", user="viewer", password="viewer"):
        rows = shown(2)
        one = [r for r in rows if r["vhost"] == "/"][0]
        expect({"user": "guest", "protocol": "stream", "state": "running", "node": "rabbit@localhost", "auth_mechanism": "PLAIN",
                "frame_max": 1048576, "ssl": False, "type": "network", "channels": 0, "user_provided_name": "mine",
                "user_who_performed_action": "guest"}, one)
        assert "pid" not in one and one["port"] == B.stream_port and one["connected_at"] > 0, one
        # of other protocols there are only those of AMQP
        with B.amqp() as c:
            c.channel()
            eventually(lambda: len(B.get("/connections")) == 3)
            shown(2)
            amqp = [r for r in B.get("/connections") if r["protocol"] != "stream"][0]
            assert len(B.get("/connections/" + q(amqp["name"]) + "/channels")) == 1
            B.get(path_of(amqp), 404)
        page = B.get("/stream/connections?page=1&page_size=1&sort=user")
        expect({"page": 1, "page_count": 2, "total_count": 2, "filtered_count": 2, "item_count": 1}, page)
        assert [r["vhost"] for r in B.get("/stream/connections/other")] == ["other"]
        B.get("/stream/connections/nope", 404)
        expect({"name": one["name"], "vhost": "/"}, B.get(path_of(one)))
        B.get("/stream/connections/other/" + q(one["name"]), 404)
        assert B.get(path_of(one) + "?disable_stats=true") == {"name": one["name"]}
        # those who are no monitors see their own
        assert [r["user"] for r in B.get("/stream/connections", user=m)] == ["viewer"]
        B.get(path_of(one), 401, m)
        B.delete(path_of(one), 401, m)
        expect({"object_totals": {"connections": 2}}, B.get("/overview"))
        # they have counters, after the first look at them
        def counted():
            r = B.get(path_of(one))
            assert r["recv_oct"] > 0 and r["send_oct"] > 0 and "recv_oct_details" in r, r
        eventually(counted)
        # closing one
        assert B.raw("DELETE", path_of(one), headers={"x-reason": "enough"})[0] == 204
        a.closes()
        shown(1)
    shown(0)
    B.delete("/vhosts/other")
    B.delete("/users/viewer")


@test
def consumers_and_publishers():
    m = B.user("viewer", "management", ["/"])
    assert B.get("/stream/consumers") == [] and B.get("/stream/publishers") == []
    with client() as c, client(user="viewer", password="viewer") as d:
        for s in ("s1", "s2"):
            assert c.create(s) == OK
        c.declare(1, "s1", "ref")
        c.declare(2, "s2")
        c.publish(1, [b"m"] * 10)
        c.confirmed(10)
        c.subscribe(7, "s1", FIRST, 10, name="reader")
        c.messages(10)
        d.subscribe(0, "s2")
        rows = shown(2, "/stream/consumers")
        names = {r["connection_details"]["user"]: r for r in rows}
        def seen():
            r = [r for r in B.get("/stream/consumers") if r["subscription_id"] == 7][0]
            expect({"queue": {"name": "s1", "vhost": "/"}, "consumed": 10, "offset": 9, "offset_lag": 0, "active": True,
                    "activity_status": "up", "properties": {"name": "reader"},
                    "connection_details": {"user": "guest", "node": "rabbit@localhost", "peer_host": "127.0.0.1"}}, r)
            assert r["credits"] >= 9 and "->" in r["connection_details"]["name"] and "connection" not in r, r
        eventually(seen)
        rows = shown(2, "/stream/publishers")
        expect_all([{"queue": {"name": "s1", "vhost": "/"}, "publisher_id": 1, "reference": "ref", "published": 10, "confirmed": 10,
                     "errored": 0}, {"queue": {"name": "s2"}, "publisher_id": 2, "reference": "", "published": 0}], rows)
        assert [r["publisher_id"] for r in B.get("/stream/publishers/%2F")] == [1, 2]
        assert [r["publisher_id"] for r in B.get("/stream/publishers/%2F/s1")] == [1]
        assert len(B.get("/stream/consumers/%2F")) == 2
        for p in ("/stream/publishers/%2F/no", "/stream/publishers/nope", "/stream/consumers/nope"):
            B.get(p, 404)
        one = [r for r in B.get("/stream/connections") if r["user"] == "guest"][0]
        assert [r["publisher_id"] for r in B.get(path_of(one) + "/publishers")] == [1, 2]
        assert [r["subscription_id"] for r in B.get(path_of(one) + "/consumers")] == [7]
        B.get(path_of(one) + "/consumers", 401, m)
        # what is not one's own
        assert [r["subscription_id"] for r in B.get("/stream/consumers", user=m)] == [0]
        assert B.get("/stream/publishers", user=m) == []
        # without statistics
        assert B.get("/stream/publishers?disable_stats=true") == []
        assert B.get("/stream/consumers?disable_stats=true", 400)["reason"] == "Stats in management UI are disabled on this node"
        # among the consumers of queues
        expect_all([{"consumer_tag": "stream.subid-7", "queue": {"name": "s1"}, "ack_required": False, "active": True, "prefetch_count": 0,
                     "arguments": {"name": "reader"}, "channel_details": {"connection_name": one["name"], "name": "", "number": 0,
                     "user": "guest", "peer_host": "127.0.0.1"}}, {"consumer_tag": "stream.subid-0"}], B.get("/consumers"))
        eventually(lambda: expect({"consumers": 1, "consumer_details": [{"consumer_tag": "stream.subid-7"}]}, B.get("/queues/%2F/s1")))
        expect({"object_totals": {"consumers": 2}}, B.get("/overview"))
        c.unsubscribe(7), c.undeclare(1), c.undeclare(2)
        eventually(lambda: len(B.get("/stream/consumers")) == 1 and len(B.get("/stream/publishers")) == 0)
        for s in ("s1", "s2"):
            c.delete(s)
    B.delete("/users/viewer")


@test
def single_active_consumers():
    more = {"name": "group", "single-active-consumer": "true"}
    with client() as c, client() as d:
        c.create("sac")
        c.subscribe_with(1, "sac", FIRST, 10, more)
        c.updated(c.update()[0])
        d.subscribe_with(2, "sac", FIRST, 10, more)
        def seen():
            got = {r["subscription_id"]: (r["active"], r["activity_status"]) for r in B.get("/stream/consumers")}
            assert got == {1: (True, "single_active"), 2: (False, "waiting")}, got
            got = {r["consumer_tag"]: (r["active"], r["activity_status"]) for r in B.get("/consumers")}
            assert got == {"stream.subid-1": (True, "single_active"), "stream.subid-2": (False, "waiting")}, got
        eventually(seen)
        c.delete("sac")


@test
def tracking():
    B.queue("t", kind="stream")
    B.queue("classic")
    assert B.get("/stream/%2F/t/tracking") == {"offsets": {}, "writers": {}}
    with client() as c:
        c.declare(1, "t", "writer")
        c.publish(1, [b"a", b"b", b"c"], 40)
        c.confirmed(3)
        c.store("reader", "t", 42)
        want = {"offsets": {"reader": 42}, "writers": {"writer": 42}}
        eventually(lambda: B.get("/stream/%2F/t/tracking") == want)
        assert B.get("/stream/%2F/t/tracking?type=offset") == {"offsets": want["offsets"]}
        assert B.get("/stream/%2F/t/tracking?type=writer") == {"writers": want["writers"]}
        assert B.get("/stream/%2F/t/tracking?type=what") == want
    B.get("/stream/%2F/no/tracking", 404)
    B.get("/stream/nope/t/tracking", 404)
    assert B.get("/stream/%2F/classic/tracking", 503)["reason"] == "The stream leader is not available"
    B.get("/stream/%2F/t/tracking?disable_stats=true", 400)
    m = B.user("viewer", "management", ["/"])
    B.get("/stream/%2F/t/tracking", user=m)
    B.put("/permissions/%2F/viewer", {"configure": ".*", "write": ".*", "read": "^other"})
    assert B.get("/stream/%2F/t/tracking", 401, m)["reason"] == "Access refused."
    B.delete("/users/viewer"), B.delete("/queues/%2F/t"), B.delete("/queues/%2F/classic")


@test
def super_streams():
    at = "/stream/super-streams/%2F/"
    B.put(at + "orders", {"partitions": 3}, 204)
    assert sorted(r["name"] for r in B.get("/queues/%2F")) == ["orders-0", "orders-1", "orders-2"]
    got = B.get("/exchanges/%2F/orders/bindings/source")
    assert [(r["destination"], r["routing_key"], r["arguments"]) for r in got] == [
        ("orders-%d" % i, str(i), {"x-stream-partition-order": i}) for i in range(3)], got
    expect({"type": "direct", "durable": True, "arguments": {"x-super-stream": True}}, B.get("/exchanges/%2F/orders"))
    B.put(at + "keys", {"binding-keys": "amer, emea ,apac", "arguments": {"max-length-bytes": 1000000, "queue-leader-locator": "balanced"}}, 204)
    expect({"arguments": {"x-queue-type": "stream", "x-max-length-bytes": 1000000}}, B.get("/queues/%2F/keys-emea"))
    B.put(at + "text", {"partitions": "1", "node": "rabbit@localhost"}, 204)
    def refused(body, why, name="bad", code=400, user="guest:guest"):
        got = B.put(at + name, body, code, user)
        assert why in got["reason"], got
    refused({}, "Must specify partitions or binding keys")
    refused({"partitions": 2, "binding-keys": "a"}, "Specify partitions or binding keys, not both")
    refused({"binding-keys": " , "}, "The number of binding keys must be greater than 0")
    refused({"partitions": 0}, "The partition number must be greater than 0")
    refused({"partitions": "many"}, "The partitions must be a number")
    refused({"partitions": 1, "node": "rabbit@else"}, "Node rabbit@else is not a cluster member")
    refused({"partitions": 1, "node": 3}, "Invalid node name")
    refused({"partitions": 1, "arguments": {"max-age": "foo"}}, "{validation_failed,\"Invalid super stream arguments\"}")
    refused({"partitions": 1}, "{reference_already_exists,\"there is already an exchange named orders\"}", "orders")
    refused({"partitions": 1}, "Invalid super stream name", "amq.x")
    B.put("/stream/super-streams/nope/x", {"partitions": 1}, 404)
    m = B.user("viewer", "management", ["/"])
    B.put("/permissions/%2F/viewer", {"configure": "^mine", "write": ".*", "read": ".*"})
    refused({"partitions": 1}, "Access refused.", "other", 401, m)
    B.put(at + "mine", {"partitions": 1}, 204, m)
    B.delete("/users/viewer")


@test
def the_rest_of_the_management():
    B.queue("s", kind="stream")
    with B.amqp() as c:
        h = c.channel()
        h.confirm_delivery()
        for _ in range(10):
            h.basic_publish("", "s", b"x")
    def seen():
        expect({"type": "stream", "messages": 10, "messages_ready": 10, "messages_unacknowledged": 0, "leader": "rabbit@localhost",
                "members": ["rabbit@localhost"], "online": ["rabbit@localhost"], "state": "running", "readers": {"rabbit@localhost": 0}}, B.get("/queues/%2F/s"))
        expect({"messages": 10, "messages_ready": 10}, B.get("/overview")["queue_totals"])
        expect({"messages": 10}, B.get("/vhosts/%2F"))
    eventually(seen, 30)
    assert "javascript" in str(B.get("/extensions")) and "stream.js" in str(B.get("/extensions"))
    for f in ("stream.js", "stream_management-ejs.js"):
        assert B.raw("GET", "/js/" + f, base="")[0] == 200
    B.get("/health/checks/protocol-listener/stream")
    B.get("/health/checks/port-listener/%d" % B.stream_port)
    names = {l["protocol"] for l in B.get("/overview")["listeners"]}
    assert "stream" in names, names
    apps = {a["name"] for a in B.get("/nodes/rabbit@localhost")["applications"]}
    assert {"rabbitmq_stream", "rabbitmq_stream_management"} <= apps, apps
    # (else the management would go as well, with the last plugin that needs it)
    code, out, err = B.tool("set", "rabbitmq_management", "rabbitmq_stream", script="rabbitmq-plugins")
    assert code == 0, err
    eventually(lambda: B.raw("GET", "/stream/connections")[0] == 404)
    assert "stream.js" not in str(B.get("/extensions"))


if __name__ == "__main__":
    names = [a for a in sys.argv[1:] if not a.startswith("/")]
    management.LOGS = ([a for a in sys.argv[1:] if a.startswith("/")] or ["/tmp"])[0]
    failed = 0
    B = Api("streams")
    try:
        for t in TESTS:
            if names and names != ["all"] and t.__name__ not in names:
                continue
            at = time.time()
            try:
                t()
                print("ok      %s (%.1f s)" % (t.__name__, time.time() - at), flush=True)
            except Exception:
                failed += 1
                print("FAILED  " + t.__name__, flush=True)
                traceback.print_exc(limit=-3)
    finally:
        B.stop()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)
