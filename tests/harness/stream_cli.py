#!/usr/bin/env python3
"""The stream commands of the tools, after upstream's commands_SUITE: python tests/harness/stream_cli.py [test…|all] [log dir].
Run tools/build.sh first; needs `pip install pika`."""
import json, os, sys, time, traceback
from broker import Broker
from stream_client import *

B = None
TESTS = []
SAC = {"single-active-consumer": "true"}


def test(f):
    TESTS.append(f)
    return f


def run(*args, code=0, script="rabbitmq-streams"):
    got, out, err = B.tool(*args, script=script)
    assert got == code, (args, got, out, err)
    return out if code == 0 else err


def rows(*args):
    out = run(*args, "--formatter", "json", script="rabbitmq-streams")
    return json.loads(out) if out.strip() else []


def has(text, *parts):
    for p in parts:
        assert p in text, "%r is not in:\n%s" % (p, text)


def until(f, want, seconds=8):
    end = time.time() + seconds
    while True:
        got = f()
        if got == want:
            return
        if time.time() > end:
            raise AssertionError("%r, not %r" % (got, want))
        time.sleep(0.05)


def client(**kw):
    return StreamClient(B.stream_port, **kw)


@test
def connections():
    assert rows("list_stream_connections") == []
    a = client(properties={"connection_name": "one"})
    until(lambda: len(rows("list_stream_connections")), 1)
    b = client()
    until(lambda: len(rows("list_stream_connections")), 2)
    assert set(rows("list_stream_connections")[0]) == {"node", "conn_name"}
    r = rows("list_stream_connections", "--verbose")[0]
    assert len(r) == 25 and r["user"] == "guest" and r["vhost"] == "/" and r["connection_state"] == "running", r
    assert r["ssl"] is False and r["subscriptions"] == 0 and r["auth_mechanism"] == "PLAIN" and r["port"] == B.stream_port, r
    assert r["client_properties"], r
    r = rows("list_stream_connections", "user", "frame_max")
    assert r[0] == {"user": "guest", "frame_max": 1048576}, r
    for script in ("rabbitmqctl", "rabbitmq-diagnostics", "rabbitmq-streams"):
        out = run("list_stream_connections", "conn_name", script=script)
        has(out, "Listing stream connections ...", "conn_name", "->")
    has(run("list_stream_connections", "foo", code=64), "Info key(s) foo are not supported")
    a.close(), b.close()
    until(lambda: rows("list_stream_connections"), [])


@test
def consumers_and_publishers():
    c = client()
    c.create("cs")
    assert rows("list_stream_consumers") == [] and rows("list_stream_publishers") == []
    c.subscribe(1, "cs", credit=3, thing="value")
    c.declare(4, "cs", "ref")
    c.publish(4, [b"a", b"b"])
    c.confirmed(2)
    c.messages(2, credit=False)
    r = rows("list_stream_consumers")
    assert len(r) == 1 and len(r[0]) == 9 and r[0]["stream"] == "cs" and r[0]["subscription_id"] == 1, r
    assert r[0]["messages_consumed"] == 2 and r[0]["credits"] == 2 and r[0]["active"] is True and r[0]["activity_status"] == "up", r
    assert dict(r[0]["properties"]) == {"thing": "value"}, r
    assert len(rows("list_stream_consumers", "--verbose")[0]) == 11
    r = rows("list_stream_publishers")
    assert r == [{"publisher_id": 4, "stream": "cs", "reference": "ref", "messages_published": 2, "messages_confirmed": 2,
                  "messages_errored": 0}], r
    assert len(rows("list_stream_publishers", "--verbose")[0]) == 8
    run("add_vhost", "other", script="rabbitmqctl")
    assert rows("list_stream_consumers", "--vhost", "other") == [] and rows("list_stream_publishers", "--vhost", "other") == []
    has(run("list_stream_publishers", "--vhost", "none", code=65), "Virtual host 'none' does not exist")
    c.delete("cs"), c.close()


@test
def groups():
    c = client(properties={"connection_name": "grouped"})
    c.create("g1"), c.create("g2")
    assert rows("list_stream_consumer_groups") == []
    for i in range(3):
        c.subscribe(i, "g1", name="app", **SAC)
    for i in range(3, 6):
        c.subscribe(i, "g2", name="app", **SAC)
    want = [{"stream": s, "reference": "app", "partition_index": -1, "consumers": 3} for s in ("g1", "g2")]
    until(lambda: rows("list_stream_consumer_groups"), want)
    assert rows("list_stream_consumer_groups", "stream") == [{"stream": "g1"}, {"stream": "g2"}]
    who = ("--stream", "g2", "--reference", "app")
    want = [{"subscription_id": 3, "state": "active (connected)"}, {"subscription_id": 4, "state": "waiting (connected)"},
            {"subscription_id": 5, "state": "waiting (connected)"}]
    assert rows("list_stream_group_consumers", *who, "subscription_id", "state") == want
    assert "->" in rows("list_stream_group_consumers", *who)[0]["connection_name"]
    has(run("activate_stream_consumer", *who, script="rabbitmqctl"), "Activating a consumer in the group ...", "OK")
    assert rows("list_stream_group_consumers", *who, "subscription_id", "state") == want
    nobody = ("--stream", "g2", "--reference", "none")
    has(run("list_stream_group_consumers", *nobody, code=69), "The group does not exist")
    has(run("activate_stream_consumer", *nobody, code=69), "The group does not exist")
    has(run("activate_stream_consumer", "--stream", "g2", code=64), "not enough arguments")
    has(run("activate_stream_consumer", *who, "more", code=64), "too many arguments")
    has(run("list_stream_group_consumers", code=64), "not enough arguments")
    c.delete("g1"), c.delete("g2"), c.close()
    until(lambda: rows("list_stream_consumer_groups"), [])


@test
def tracking():
    has(run("list_stream_tracking", "tr", code=69), "The stream does not exist.")
    c = client()
    c.create("tr")
    assert rows("list_stream_tracking", "tr") == []
    c.store("foo", "tr", 42)
    foo = lambda n: [{"type": "offset", "name": "foo", "tracking_value": n}]
    until(lambda: rows("list_stream_tracking", "tr"), foo(42))
    assert rows("list_stream_tracking", "tr", "--offset") == foo(42) and rows("list_stream_tracking", "tr", "--writer") == []
    c.store("foo", "tr", 55)
    until(lambda: rows("list_stream_tracking", "tr", "--offset"), foo(55))
    c.declare(1, "tr", "pub")
    c.publish(1, [b"x"], 42)
    c.confirmed(1)
    pub = [{"type": "writer", "name": "pub", "tracking_value": 42}]
    assert rows("list_stream_tracking", "tr", "--writer") == pub
    assert sorted(rows("list_stream_tracking", "tr"), key=str) == sorted(foo(55) + pub, key=str)
    has(run("list_stream_tracking", "tr"), "Listing tracking information for stream tr ...", "tracking_value")
    has(run("list_stream_tracking", "tr", "--all", "--writer", code=64), "Specify only one of --all, --offset, --writer.")
    has(run("list_stream_tracking", code=64), "not enough arguments")
    c.delete("tr"), c.close()


@test
def reset():
    who = ("--stream", "rs", "--reference", "foo")
    has(run("reset_offset", *who, code=69), "The stream does not exist")
    c = client()
    c.create("rs")
    has(run("reset_offset", *who, code=69), "There is no stored offset for this reference, no need to reset")
    c.store("foo", "rs", 42)
    until(lambda: c.stored("foo", "rs"), (OK, 42))
    has(run("reset_offset", *who), "Resetting stored offset ...", "Done")
    until(lambda: c.stored("foo", "rs"), (OK, 0))
    assert run("reset_offset", *who, "--quiet").strip() == ""
    has(run("reset_offset", "--stream", "rs", "--reference", "r" * 256, code=64), "reference_too_long")
    has(run("reset_offset", "--stream", "rs", code=64), "not enough arguments")
    c.delete("rs"), c.close()


@test
def super_streams():
    has(run("add_super_stream", "invoices"), "Adding a super stream...", "Super stream invoices has been created")
    c = client()
    assert c.partitions("invoices") == (OK, ["invoices-0", "invoices-1", "invoices-2"]), c.partitions("invoices")
    has(run("add_super_stream", "invoices", code=70), "reference_already_exists")
    has(run("delete_super_stream", "invoices"), "Deleting a super stream...", "Super stream invoices has been deleted")
    has(run("delete_super_stream", "invoices", code=70), "stream_not_found")
    run("add_super_stream", "invoices", "--binding-keys", " amer,emea , apac")
    assert c.partitions("invoices") == (OK, ["invoices-amer", "invoices-emea", "invoices-apac"])
    assert c.route("emea", "invoices") == (OK, ["invoices-emea"])
    run("delete_super_stream", "invoices")
    run("add_super_stream", "invoices", "--partitions", "5", "--max-length-bytes", "50mb", "--max-age", "PT10M",
        "--stream-max-segment-size-bytes", "1mb", "--stream-initial-offset", "1000", "--leader-locator", "random",
        "--initial-cluster-size", "1")
    got = json.loads(run("list_queues", "name", "arguments", "--formatter", "json", script="rabbitmqctl"))
    got = [q for q in got if q["name"] == "invoices-4"][0]["arguments"]
    got = dict(got) if isinstance(got, dict) else {a[0]: a[-1] for a in got}
    want = {"x-queue-type": "stream", "x-max-length-bytes": 50000000, "x-max-age": "600s", "x-stream-max-segment-size-bytes": 1000000,
            "x-stream-initial-offset": 1000, "x-queue-leader-locator": "random", "x-initial-cluster-size": 1}
    assert got == want, got
    run("delete_super_stream", "invoices")
    for wrong, why in [(("--partitions", "5", "--binding-keys", "a"), "Specify --partitions or --binding-keys, not both."),
                       (("--partitions", "0"), "The partition number must be greater than 0"),
                       (("--routing-keys", "a", "--binding-keys", "b"), "Specify --binding-keys only."),
                       (("--max-length-bytes", "much"), "Invalid value for --max-length-bytes"),
                       (("--max-age", "10m"), "Invalid value for --max-age"),
                       (("--leader-locator", "me"), "Invalid value for --leader-locator"),
                       (("--stream-initial-offset", "-1"), "Invalid value for --stream-initial-offset"),
                       (("--initial-cluster-size", "0"), "Invalid value for --initial-cluster-size")]:
        has(run("add_super_stream", "x", *wrong, code=64), why)
    has(run("add_super_stream", code=64), "not enough arguments")
    c.close()


@test
def help_texts():
    has(run("help"), "Stream plugin:", "add_super_stream", "Add a super stream")
    has(run("help", "list_stream_consumers"), "must be one of active, activity_status, connection_pid", "docs/streams")
    assert "add_super_stream" not in run("help", script="rabbitmqctl")


@test
def without_the_plugin():
    run("disable", "rabbitmq_stream", script="rabbitmq-plugins")
    has(run("list_stream_connections", code=69), "rabbitmq_stream is not enabled")
    run("enable", "rabbitmq_stream", script="rabbitmq-plugins")


if __name__ == "__main__":
    names = [a for a in sys.argv[1:] if not a.startswith("/")]
    logs = ([a for a in sys.argv[1:] if a.startswith("/")] or ["/tmp"])[0]
    failed = 0
    B = Broker(os.path.join(logs, "stream_cli.log"), plugins=["rabbitmq_stream"])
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
                traceback.print_exc()
    finally:
        B.stop()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)
