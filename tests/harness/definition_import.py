#!/usr/bin/env python3
"""Definitions that somebody sends: the files and cases of upstream's definition_import_SUITE.
python tests/harness/definition_import.py [test[,test]|all] [log dir]."""
import base64, contextlib, json, os, sys, traceback, urllib.request
import pika
from broker import ROOT, Broker

LOGS = None
DATA = os.path.join(ROOT, "tests", "upstream", "deps", "rabbit", "test", "definition_import_SUITE_data")


@contextlib.contextmanager
def node(name, config="", **kw):
    b = Broker(os.path.join(LOGS, "import-%s.log" % name) if LOGS else None, config=config, **kw)
    try:
        yield b
    finally:
        b.stop()


def ctl(b, *args, code=0):
    got, out, err = b.tool(*args, timeout=60)
    assert got == code, (args, got, out, err)
    return out if code == 0 else err


def takes(b, name, *more):
    ctl(b, "import_definitions", os.path.join(DATA, name + ".json"), *more)


def refuses(b, name, *texts, code=69):
    err = ctl(b, "import_definitions", os.path.join(DATA, name + ".json"), code=code)
    for t in texts:
        assert t in err, (name, t, err)


def given(b, d, *more, code=0):
    path = os.path.join(b.home, "given.json")
    with open(path, "w") as f:
        json.dump(d, f)
    return ctl(b, "import_definitions", path, *more, code=code)


def exported(b):
    path = os.path.join(b.home, "exported.json")
    if os.path.exists(path):
        os.remove(path)
    ctl(b, "export_definitions", path)
    with open(path) as f:
        return json.load(f)


def rows(b, *args):
    return json.loads(ctl(b, *args, "--formatter", "json"))


def parameter(d, component, name):
    found = [p for p in d["parameters"] if p["component"] == component and p["name"] == name]
    assert len(found) == 1, (component, name, d["parameters"])
    return found[0]["value"]


def channel(b):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port)).channel()


def test_files():
    with node("files", "deprecated_features.permit.queue_master_locator = true\n") as b:
        for n in (2, 4, 6, 7, 8, 11, 14, 15, 23, 24, 25, 26):
            takes(b, "case%d" % n)
        takes(b, "case9/case9a")
        takes(b, "case9/case9b")
        takes(b, "case10/case10a")
        refuses(b, "case10/case10b", "component federation-upstream not found")
        refuses(b, "case1", "are not recognised", "(vhost: ", "key: \"d-ns\")")
        refuses(b, "case3", "are not recognised")
        takes(b, "case5")
        got = {p["name"]: p["value"] for p in rows(b, "list_global_parameters")}
        got = got["mqtt_port_to_vhost_mapping"]
        assert (json.loads(got) if isinstance(got, str) else got) == {"1883": "/", "1884": "vhost2"}, got


def test_what_comes_of_them():
    with node("contents") as b:
        takes(b, "case13")
        q, = [q for q in rows(b, "list_queues", "name", "type", "arguments") if q["name"] == "definitions.import.case13.qq.1"]
        assert q["type"] == "quorum", q
        assert "991" in json.dumps(q["arguments"]) and "x-max-length" in json.dumps(q["arguments"]), q
        takes(b, "case13a")
        assert q in rows(b, "list_queues", "name", "type", "arguments")
        takes(b, "case16")
        v, = [v for v in rows(b, "list_vhosts", "name", "description", "tags", "default_queue_type") if v["name"] == "tagged"]
        assert v == {"name": "tagged", "description": "A case16 description", "tags": ["multi_dc_replication", "ab", "cde"],
                     "default_queue_type": "quorum"}, v
        takes(b, "case18")
        assert [u["limits"] for u in exported(b)["users"] if u["name"] == "limited_guest"] == [{"max-connections": 2}]
        takes(b, "case22")
        got = {v["name"]: v["protected_from_deletion"] for v in rows(b, "list_vhosts", "name", "protected_from_deletion")}
        assert got["protected"] is True and got["non-protected"] is False, got
        takes(b, "case30")
        d = exported(b)
        assert "q_demo_30" in [q["name"] for q in d["queues"]] and "amq.gen-case30" not in [q["name"] for q in d["queues"]]
        assert [(x["destination"], x["routing_key"]) for x in d["bindings"] if x["source"] == "x_demo_30"] == [("q_demo_30", "k30")]


def test_what_is_refused():
    with node("refused") as b:
        refuses(b, "failing_case12", "precondition_failed: unknown exchange type 'definitly not direct'")
        refuses(b, "failing_case17", "policy in virtual host '/' has undefined name")
        refuses(b, "failing_case19", "twomincepies")
        refuses(b, "failing_case20", "Failed to deserialise input", code=65)
        refuses(b, "failing_case21", "invalid_definitions_file")
        refuses(b, "failing_case27", '<<"not_a_real_destination_type_27">> is not a valid binding destination_type')
        refuses(b, "failing_case28", "is not a valid binding destination_type")
        refuses(b, "failing_case29", "is not a valid binding destination_type")
        refuses(b, "failing_case31", '{resources_missing,[{not_found,{resource,<<"/">>,queue,<<"q_demo_31_missing">>}}]}')
        refuses(b, "failing_case32", '{resources_missing,[{not_found,{resource,<<"/">>,exchange,<<"x_demo_32_missing">>}},'
                                     '{not_found,{resource,<<"/">>,queue,<<"amq.gen-case32">>}}]}')
        assert "Please create virtual host \"none\"" in given(b, {"queues": [{"name": "q", "vhost": "none"}]}, code=69)


def test_byte_order_marks():
    with open(os.path.join(DATA, "case2.json"), "rb") as f:
        text = f.read()
    with node("marks", plugins=["rabbitmq_management"]) as b:
        for mark, status in ((b"\xef\xbb\xbf", 204), (b"", 204)):
            r = urllib.request.Request("http://127.0.0.1:%d/api/definitions" % b.management_port, mark + text, {
                "content-type": "application/json", "authorization": "Basic " + base64.b64encode(b"guest:guest").decode()})
            assert urllib.request.urlopen(r).status == status


def test_there_and_back():
    with node("back") as b:
        for case in ("case6", "case9/case9a", "case23", "case24", "case25", "case26"):
            takes(b, case)
            d = exported(b)
            if case == "case6":
                assert parameter(d, "vhost-limits", "limits") == {"max-queues": 456, "max-connections": 123}
            if case == "case23":
                x = parameter(d, "operator_policy", "transient-queue-ttl")["definition"]
                assert (x["expires"], x["message-ttl"], x["max-length"]) == (1800000, 60000, 1000), x
            if case == "case24":
                x = parameter(d, "operator_policy", "regulated-queues")["definition"]
                assert x == {"expires": 3600000, "message-ttl": 300000, "max-length": 10000, "max-length-bytes": 104857600}, x
            if case == "case25":
                for name in ("transient-queues", "limited-queues", "archive-queues"):
                    assert len(parameter(d, "operator_policy", name)["definition"]) >= 2
            if case == "case26":
                assert isinstance(parameter(d, "operator_policy", "temp-queues")["definition"], dict)
            given(b, d)
            again = exported(b)
            assert again == d, (case, again, d)


def test_exclusive_queues_stay_out():
    with node("exclusive") as b:
        ch = channel(b)
        ch.queue_declare("exclusive.q", exclusive=True)
        named = ch.queue_declare("", exclusive=True).method.queue
        ch.queue_declare("regular.q", durable=True)
        for q in ("exclusive.q", named, "regular.q"):
            ch.queue_bind(q, "amq.direct", "bindings.test")
        d = exported(b)
        assert [x["destination"] for x in d["bindings"]] == ["regular.q"], d["bindings"]
        ch.queue_delete("regular.q")
        given(b, d)
        assert [x["destination"] for x in exported(b)["bindings"]] == ["regular.q"]


def test_what_failed_is_not_taken_for_done():
    """Upstream's …_preserves_hash cases: what could not be taken is not skipped the next time."""
    bad = {"bindings": [{"vhost": "/", "source": "amq.direct", "destination": "q", "destination_type": "neither", "routing_key": ""}]}
    with node("hash", "definitions.skip_if_unchanged = true\ndefinitions.import_backend = local_filesystem\n"
                      "definitions.local.path = %s\n" % os.path.join(DATA, "case5.json")) as b:
        def kept():
            return [p["value"] for p in rows(b, "list_global_parameters") if p["name"] == "imported_definition_hash_value"]
        first = kept()
        assert len(first) == 1, first
        for d in (bad, {"queues": [{"name": "vhost-scoped-queue"}]}):
            for k in range(2):
                given(b, d, "--skip-if-unchanged", code=69)
                assert kept() == first


def test_too_many_queues():
    """The whole file is refused when it has more queues than the virtual host may have."""
    def queues(*names):
        return [{"name": n, "vhost": "limited", "durable": True, "auto_delete": False, "arguments": {}} for n in names]
    with node("limits") as b:
        ctl(b, "add_vhost", "limited")
        ctl(b, "set_vhost_limits", "-p", "limited", '{"max-queues": 3}')
        given(b, {"queues": queues("a", "b")})
        err = given(b, {"queues": queues("a", "b", "c", "d"), "exchanges": [
            {"name": "x", "vhost": "limited", "type": "direct"}]}, code=69)
        assert 'Adding 2 queue(s) to virtual host "limited" would exceed the limit of 3 queue(s).\n\n' \
               'This virtual host currently has 2 queue(s) defined.\n\nImport aborted!' in err, err
        d = exported(b)
        assert len(d["queues"]) == 2 and d["exchanges"] == [], d
        given(b, {"queues": queues("a", "b", "c")})
        assert len(exported(b)["queues"]) == 3


def main():
    global LOGS
    names = [n[5:] for n in globals() if n.startswith("test_")]
    want = sys.argv[1] if len(sys.argv) > 1 else "all"
    LOGS = sys.argv[2] if len(sys.argv) > 2 else None
    if LOGS:
        os.makedirs(LOGS, exist_ok=True)
    failed = 0
    for n in names if want == "all" else want.split(","):
        try:
            globals()["test_" + n]()
            print("ok     " + n, flush=True)
        except Exception:
            failed += 1
            print("FAILED " + n, flush=True)
            traceback.print_exc()
    print("%d failed" % failed)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
