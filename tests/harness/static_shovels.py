#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Shovels that a node has from its advanced.config, after upstream's amqp091_static_SUITE, amqp10_static_SUITE and local_static_SUITE.

    static_shovels.py all|<test,...> <directory for logs>"""
import json, os, pty, select, subprocess, sys, termios, time, traceback

import shovel as S
from broker import Broker
from ports import free_port
from shovel import Amqp, api, ctl, rows, state, status, until, uri

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def advanced(text):
    with open(os.path.join(S.B.home, "advanced.config"), "w") as f: f.write(text)


def shovels(more="", **all):
    """The node starts again with these."""
    advanced("[{rabbitmq_shovel, [{shovels, [%s]}%s]}]." % (", ".join("{%s, [%s]}" % kv for kv in all.items()), more))
    S.B.restart()


def legacy(source="", dest="", queue="src", more=""):
    return ('{sources, [{broker, "%s"}%s]}, {destinations, [{broker, "%s"}%s]}, {queue, <<"%s">>}%s'
            % (uri(), source, uri(), dest, queue, more))


def now(a="amqp091", b="amqp091", source="", dest="", more=""):
    u = lambda k: uri("ten" if k == "amqp10" else "local" if k == "local" else "net")
    return ('{source, [{protocol, %s}, {uris, ["%s"]}%s]}, {destination, [{protocol, %s}, {uris, ["%s"]}%s]}%s'
            % (a, u(a), source, b, u(b), dest, more))


def runs(name="test"):
    until(lambda: state(name) == "running")
    return status(name)


def log(): return open(S.B.log.name).read()


DECLARED = (", {declarations, [{'exchange.declare', [{exchange, <<\"sx\">>}, {type, <<\"direct\">>}, durable]}, "
            "{'queue.declare', [{queue, <<\"src\">>}, durable]}, "
            "{'queue.bind', [{exchange, <<\"sx\">>}, {queue, <<\"src\">>}, {routing_key, <<\"k\">>}]}]}")
DECLARED_THERE = (", {declarations, [{'queue.declare', [{queue, <<\"dst\">>}, {arguments, [{<<\"x-queue-type\">>, longstr, "
                  "<<\"quorum\">>}]}]}, {'queue.bind', [{exchange, <<\"amq.direct\">>}, {queue, <<\"dst\">>}, {routing_key, <<\"out\">>}]}]}")


@test
def as_before():
    """What it declares, what it changes of a message, and what is said of it."""
    shovels(test=legacy(DECLARED, DECLARED_THERE, more=", {publish_fields, [{exchange, <<\"amq.direct\">>}, {routing_key, <<\"out\">>}]}, "
                        "{publish_properties, [{delivery_mode, 2}, {cluster_id, <<\"mine\">>}, {content_type, <<\"text/x\">>}]}, "
                        "{add_forward_headers, true}, {add_timestamp_header, true}, {ack_mode, on_confirm}"))
    r = runs()
    assert r["type"] == "static" and "vhost" not in r and r["source_protocol"] == "amqp091", r
    with Amqp() as q:
        q.publish("k", "one", x="sx", content_type="other", headers={"a": 1})
        m, p, b = q.take("dst")
        assert (b, p.content_type, p.delivery_mode, p.cluster_id, p.headers["a"]) == (b"one", "text/x", 2, "mine", 1), p
        [h] = p.headers["x-shovelled"]
        assert h == {"shovelled-by": "rabbit@localhost", "shovel-type": "static", "shovel-name": "test",
                     "src-uri": "amqp://127.0.0.1:%d" % S.B.port, "dest-uri": "amqp://127.0.0.1:%d" % S.B.port}, h
        assert abs(p.headers["x-shovelled-timestamp"] - time.time()) < 5
        until(lambda: status()["forwarded"] == 1)


@test
def queue_named_by_the_server():
    d = (", {declarations, [{'queue.declare', [exclusive, auto_delete]}, "
         "{'queue.bind', [{exchange, <<\"amq.fanout\">>}, {queue, <<>>}]}]}")
    for a, b in ("amqp091", "amqp091"), ("local", "amqp091"):
        shovels(test=now(a, b, d + ", {queue, <<>>}", ", {declarations, [{'queue.declare', [{queue, <<\"dst\">>}]}]}, "
                         "{publish_fields, [{exchange, <<>>}, {routing_key, <<\"dst\">>}]}", ", {ack_mode, on_confirm}"))
        runs()
        with Amqp() as q:
            q.publish("", "hi", x="amq.fanout")
            assert q.bodies("dst", 1) == ["hi"]


@test
def other_methods():
    """Whatever may be called on a channel can be among the declarations."""
    d = (", {declarations, [{'queue.declare', [{queue, <<\"src\">>}]}, {'basic.qos', [{prefetch_count, 3}]}, {'channel.flow', [active]}, "
         "{'access.request', [active, read]}, {'basic.recover', [requeue]}, {'queue.purge', [{queue, <<\"src\">>}]}]}")
    with Amqp() as q: q.queue("dst")
    for kind in "amqp091", "local":
        shovels(test=now(kind, "amqp091", d + ', {queue, <<"src">>}', ", {declarations, ['confirm.select']}, "
                         '{publish_fields, [{exchange, <<>>}, {routing_key, <<"dst">>}]}'))
        runs()
        with Amqp() as q:
            q.publish("src", "a", "b")
            assert q.bodies("dst", 2) == ["a", "b"]


@test
def takes_beforehand():
    """The declarations take messages themselves, and consume from another queue, too."""
    q0, q1 = '{queue, <<"src">>}', '{queue, <<"src2">>}'
    d = (", {declarations, [{'basic.get', [%s]}, {'basic.get', [%s]}, {'basic.get', [%s]}, {'basic.get', [{queue, <<\"empty\">>}]}, "
         "{'basic.ack', [{delivery_tag, 1}]}, {'basic.reject', [{delivery_tag, 2}, {requeue, false}]}, {'basic.nack', [{delivery_tag, 3}]}, "
         "{'basic.recover', [requeue]}, {'basic.get', [%s, no_ack]}, {'basic.consume', [%s, {consumer_tag, <<\"gone\">>}]}, "
         "{'basic.cancel', [{consumer_tag, <<\"gone\">>}]}, "
         "{'basic.consume', [%s, {consumer_tag, <<\"also\">>}]}]}" % (q0, q0, q0, q0, q1, q1))
    for to in uri(), "amqp://":
        shovels()
        with Amqp() as q:
            for x in "src", "src2", "dst", "empty": q.queue(x)
            # (the node is killed next: only what was confirmed is sure to be there)
            q.ch.confirm_delivery()
            q.publish("src", *"abcdefg", delivery_mode=2)
            q.publish("src2", *"xyz", delivery_mode=2)
            until(lambda: q.count("src") == 7 and q.count("src2") == 3)
        shovels(test=now(source=d + ", " + q0, dest=", {declarations, [{'basic.get', [{queue, <<\"empty\">>}]}]}, "
                         '{publish_fields, [{exchange, <<>>}, {routing_key, <<"dst">>}]}', more=", {ack_mode, on_confirm}")
                .replace('{source, [{protocol, amqp091}, {uris, ["%s"]}' % uri(), '{source, [{protocol, amqp091}, {uris, ["%s"]}' % to))
        runs()
        with Amqp() as q:
            # (a was acknowledged, b rejected, and one was lost to no_ack, the one put back or the next)
            until(lambda: q.count("dst") == 7)
            got = q.bodies("dst", 7)
            assert [x for x in got if x in "xyz"] == ["x", "y", "z"] and "a" not in got and "b" not in got, got
            assert len([x for x in got if x in "cdefg"]) == 4, got
            until(lambda: q.count("src") == 0 and q.count("src2") == 0)
            q.publish("src2", "later")
            assert q.bodies("dst", 1) == ["later"]
            until(lambda: status()["forwarded"] == 8)


@test
def mandatory_and_immediate():
    """What nobody takes comes back, and only the log hears of it; nothing takes messages that must be delivered at once."""
    for to in uri(), "amqp://":
        with Amqp() as q: q.queue("src")
        f = ', {publish_fields, [{exchange, <<>>}, {routing_key, <<"nowhere">>}, {%s, true}]}'
        shovels(test=now(source=', {queue, <<"src">>}', dest=f % "mandatory", more=", {ack_mode, on_confirm}")
                .replace('{destination, [{protocol, amqp091}, {uris, ["%s"]}' % uri(), '{destination, [{protocol, amqp091}, {uris, ["%s"]}' % to))
        runs()
        was = len(log())
        with Amqp() as q:
            q.publish("src", "lost")
            until(lambda: status()["forwarded"] == 1 and q.count("src") == 0)
        until(lambda: "received {{'basic.return',312,<<\"NO_ROUTE\">>,<<>>,<<\"nowhere\">>},...} but there is no return handler registered"
              in log()[was:])
        assert state() == "running"
    shovels(test=now(source=', {queue, <<"src">>}', dest=f % "immediate", more=", {ack_mode, on_confirm}, {reconnect_delay, 0}"))
    runs()
    with Amqp() as q:
        q.publish("src", "kept", delivery_mode=2)
        until(lambda: state() == "terminated")
        assert "540" in status()["termination_reason"] and "immediate=true" in status()["termination_reason"], status()
        until(lambda: q.count("src") == 1)
        q.ch.queue_purge("src")


@test
def between_kinds():
    kinds = "amqp091", "amqp10", "local"
    source = {"amqp10": ', {source_address, <<"/queues/src">>}'}
    dest = {"amqp10": ', {target_address, <<"/queues/dst">>}', "local": ', {dest_exchange, <<>>}, {dest_routing_key, <<"dst">>}',
            "amqp091": ', {publish_fields, [{exchange, <<>>}, {routing_key, <<"dst">>}]}'}
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
    shovels(test=now(source=', {queue, <<"src">>}', dest=dest["amqp091"]))
    runs()
    for a in kinds:
        for b in kinds:
            for mode in "no_ack", "on_publish", "on_confirm":
                if mode != "on_confirm" and a != b: continue
                shovels(test=now(a, b, source.get(a, ', {queue, <<"src">>}'), dest[b] + ", {add_forward_headers, true}",
                                 ", {ack_mode, %s}" % mode))
                r = runs()
                assert (r["source_protocol"], r["destination_protocol"], r["type"]) == (a, b, "static"), r
                with Amqp() as q:
                    q.publish("src", *["%d" % i for i in range(50)])
                    got = [q.take("dst") for i in range(50)]
                    assert [int(x[2]) for x in got] == list(range(50))
                    if b != "amqp091": assert got[0][1].headers["x-opt-shovel-type"] == "static", got[0][1]
                    until(lambda: status()["forwarded"] == 50)
                    until(lambda: q.count("src") == 0)


@test
def predeclared():
    """The queue has to be there; it is looked for again and again."""
    shovels(", {topology, [{predeclared, true}]}", test=now(source=', {queue, <<"src">>}', more=", {reconnect_delay, 1}"))
    until(lambda: "Shovel 'test'" in log())
    until(lambda: state() in ("terminated", "starting"))
    with Amqp() as q: q.queue("src")
    runs()


@test
def not_predeclared():
    """Nothing is declared for it either."""
    shovels(test=now(source=', {queue, <<"src">>}', more=", {reconnect_delay, 1}"))
    time.sleep(1)
    assert state() != "running"
    with Amqp() as q:
        assert "src" not in ctl("list_queues", "-q", "name")
        q.queue("src")
    runs()


@test
def deletes_itself():
    """It ends when it has moved what was there, and then it begins again."""
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
        q.publish("src", *"abc", delivery_mode=2)
        until(lambda: q.count("src") == 3)
    shovels(test=now(source=', {queue, <<"src">>}, {delete_after, \'queue-length\'}',
                     dest=', {publish_fields, [{exchange, <<>>}, {routing_key, <<"dst">>}]}',
                     more=", {ack_mode, on_confirm}, {reconnect_delay, 0}"))
    with Amqp() as q:
        until(lambda: state() == "terminated")
        assert q.count("dst") == 3
        assert "Shovel 'test' is stopping: autodelete" in log()
        time.sleep(1.5)
        assert state() == "terminated"


@test
def beside_others():
    """With dynamic ones of the same name."""
    with Amqp() as q:
        q.queue("src")
        q.queue("dst")
    shovels(test=now(source=', {queue, <<"src">>}', dest=', {publish_fields, [{exchange, <<>>}, {routing_key, <<"dst">>}]}'))
    runs()
    S.set_(S.shovel("net", "src2", "dst2"), "test")
    until(lambda: sorted((r["type"], r["state"], r.get("vhost")) for r in rows()) ==
          [("dynamic", "running", "/"), ("static", "running", None)])
    ctl("clear_parameter", "shovel", "test")
    until(lambda: [r["type"] for r in rows()] == ["static"])
    assert S.B.tool("delete_shovel", "test")[0] != 0
    assert [r["type"] for r in rows()] == ["static"]


@test
def pages():
    with Amqp() as q: q.queue("static")
    shovels(**{"'my-static'": now(source=', {queue, <<"static">>}', dest=', {publish_fields, [{exchange, <<>>}, {routing_key, <<"static2">>}]}')})
    runs("my-static")
    code, all = api("GET", "/shovels")
    assert code == 200 and [(r["name"], r["type"], r["state"], "vhost" in r) for r in all] == [("my-static", "static", "running", False)], all
    assert all[0]["src_queue"] == "static" and "dest_exchange" not in all[0], all
    assert api("GET", "/shovels/%2f")[1] == []
    assert api("GET", "/shovels/vhost/%2f/my-static")[0] == 404
    # (whether there was one makes no difference)
    assert api("DELETE", "/shovels/vhost/%2f/my-static")[0] == 204
    assert api("DELETE", "/shovels/vhost/%2f/my-static/restart")[0] == 404
    assert state("my-static") == "running"
    names = {c["client_properties"].get("connection_name") for c in until(lambda: api("GET", "/connections")[1])}
    assert names == {"Shovel my-static"}, names
    ctl("add_user", "watcher", "watcher")
    ctl("set_user_tags", "watcher", "monitoring")
    ctl("set_permissions", "watcher", ".*", ".*", ".*")
    assert api("GET", "/shovels", user="watcher")[1] == []
    import urllib.request
    t = urllib.request.urlopen("http://127.0.0.1:%d/metrics" % S.B.prometheus_port).read().decode()
    assert 'rabbitmq_shovel_static{status="running"} 1' in t and "rabbitmq_shovel_dynamic{" not in t
    assert "advanced.config" in ctl("status")


@test
def plugin_turned_on_later():
    with Amqp() as q: q.queue("src")
    shovels(test=now(source=', {queue, <<"src">>}'))
    runs()
    ctl_plugins("disable", "rabbitmq_shovel")
    ctl_plugins("enable", "rabbitmq_shovel_management", "rabbitmq_shovel_prometheus")
    runs()
    ctl("stop_app")
    ctl("start_app")
    runs()


def ctl_plugins(*a):
    code, out, err = S.B.tool(*a, script="rabbitmq-plugins")
    assert code == 0, (out, err)


@test
def wrong():
    """The node doesn't start, and says why."""
    good = open(os.path.join(S.B.home, "advanced.config")).read()
    S.B.kill()
    for text, why in (
            ("[{rabbitmq_shovel, [{shovels, [{a, []}]}]}].", "{invalid_shovel_configuration,a,{missing_parameter,sources}}"),
            ("[{rabbitmq_shovel, [{shovels, invalid}]}].", "require_list_of_shovel_configurations"),
            ("[{rabbit, [{tcp_listener, []}]}].", "rabbit: tcp_listener is not ported"),
            ("[{rabbit, [", "advanced.config")):
        advanced(text)
        r = subprocess.run(S.B.command(), env=S.B.environment(), capture_output=True, text=True, timeout=20)
        assert r.returncode != 0 and why in r.stdout + r.stderr, (text, r)
    advanced(good)
    S.B.start()


def start_with(text, conf=""):
    """What a node says that does not start with that."""
    advanced(text)
    more = []
    if conf:
        path = os.path.join(S.B.home, "more.conf")
        with open(path, "w") as f: f.write(conf)
        more = ["--config", path]
    r = subprocess.run(S.B.command() + more, env=S.B.environment(), capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL)
    assert r.returncode != 0, r
    return r.stdout + r.stderr


def closed(term, *how, passphrase="hello"):
    code, out, err = S.B.tool("-q", "encode", term, passphrase, *how)
    assert code == 0, (out, err)
    assert out.startswith('{encrypted,<<"') and out.endswith('">>}\n'), out
    return out.strip()


# Upstream's own: rabbit_shovel_test.app of unit_config_value_encryption_SUITE, for the passphrase in rabbit_shovel_test.passphrase.
THEIRS = ("CfJXuka/uJYsqAtiJnwKpSY4moMPcOBh4sO8XDcdmhXbVYGKCDLKEilWPMfvOAQ2lN1BQneGn6bvDZi2+gDu6iHVKfafQAZSv8zcsVB3uYdBXFzqTCWO8TAsgG6LUMPT",
          "dBO6n+G1OiBwZeLXhvmNYeTE57nhBOmicUBF34zo4nQjerzQaNoEk8GA2Ts5PzMhYeO6U6Y9eEmheqIr9Gzh2duLZic65ZMQtIKNpWcZJllEhGpk7aV1COr23Yur9fWG")
LIKE_THEM = ("--cipher", "aes_256_cbc", "--hash", "sha512", "--iterations", "1000")
DECODER = "{rabbit, [{config_entry_decoder, [{cipher, aes_256_cbc}, {hash, sha512}, {iterations, 1000}%s]}]}"


@test
def encrypted_terms():
    """Of any kind that can be written: what `encode` closes, `decode` gives back."""
    for term in ("0.5", "-0.0", "12345678901234567890123", "#{a => [1.5,-2],<<\"b\">> => {}}", "<<255,0,65>>", "{x,<<\"text\">>,'A b'}"):
        text = closed(term)[len('{encrypted,<<"'):-len('">>}')]
        code, out, err = S.B.tool("-q", "decode", '<<"%s">>' % text, "hello")
        assert (code, out) == (0, term + "\n"), (term, code, out, err)
        code, out, err = S.B.tool("-q", "decode", closed(term), "hello")
        assert (code, out) == (0, term + "\n"), (term, code, out, err)
    code, out, err = S.B.tool("-q", "decode", closed("#{a => 1.5}"), "hello", "--formatter", "json")
    assert code == 0 and json.loads(out) == {"a": 1.5}, (code, out, err)


@test
def encrypted_uris():
    """The passphrase stands in a file or in the configuration itself; upstream's own values are opened too."""
    S.B.restart()
    for text, uri_ in zip(THEIRS, ("amqp://fred:secret@host1.domain/my_vhost", "amqp://john:secret@host2.domain/my_vhost")):
        code, out, err = S.B.tool("-q", "decode", '<<"%s">>' % text, "hello", *LIKE_THEM)
        assert (code, out) == (0, '"%s"\n' % uri_), (code, out, err)
    source, dest = closed('"%s"' % uri(), *LIKE_THEM), closed('<<"%s">>' % uri(), *LIKE_THEM)
    shovel = ('{source, [{protocol, amqp091}, {uris, [%s]}, {declarations, [{\'queue.declare\', [{queue, <<"src">>}, durable]}]}, '
              '{queue, <<"src">>}]}, {destination, [{protocol, amqp091}, {uris, [%s]}, {declarations, [{\'queue.declare\', '
              '[{queue, <<"dst">>}, durable]}]}, {publish_properties, [{delivery_mode, 2}]}, {publish_fields, [{routing_key, <<"dst">>}]}]}'
              % (source, dest))
    word = os.path.join(S.B.home, "word")
    with open(word, "w") as f: f.write("hello\r\nnot this\n")
    whole = "[{rabbitmq_shovel, [{shovels, [{test, [%s]}]}]}, %s]."
    for passphrase in ('{file, "%s"}' % word, '<<"hello">>', '"hello"'):
        advanced(whole % (shovel, DECODER % (", {passphrase, %s}" % passphrase)))
        S.B.restart()
        runs()
        with Amqp() as q:
            q.ch.basic_publish("", "src", b"secret")
            assert q.take("dst")[2] == b"secret"
    # (nobody ever sees them)
    assert uri() not in log() and "encrypted" not in log()
    S.B.kill()
    key = "Error while decrypting key 'shovels'. Please check encrypted value, passphrase, and encryption configuration"
    missing = "Missing passphrase or missing passphrase read method in `config_entry_decoder`"
    for passphrase, why in ((', {passphrase, "wrong"}', key), (', {passphrase, {file, "/no/such/file"}}', key),
                            (", {passphrase, prompt}", key), ("", missing)):
        said = start_with(whole % (shovel, DECODER % passphrase))
        assert why in said, (passphrase, said)
    assert missing in start_with("[{rabbitmq_shovel, [{shovels, [{test, [%s]}]}]}]." % shovel)
    # (nothing is encrypted: nobody asks)
    advanced("[%s]." % (DECODER % ", {passphrase, prompt}"))
    S.B.start()


@test
def encrypted_settings():
    """`encrypted:` in rabbitmq.conf, with the passphrase from advanced.config, also typed."""
    code, out, err = S.B.tool("-q", "encrypt_conf_value", '<<"typed">>', "hello", *LIKE_THEM)
    assert code == 0 and out.startswith("encrypted:"), (out, err)
    code, back, err = S.B.tool("-q", "decrypt_conf_value", '"%s"' % out.strip(), "hello", *LIKE_THEM)
    assert (code, back) == (0, '<<"typed">>\n'), (back, err)
    conf = "default_user = anna\ndefault_pass = %s" % out
    with_ = "[%s]." % DECODER
    said = start_with(with_ % ', {passphrase, "wrong"}', conf)
    assert "Error while decrypting key 'default_pass'" in said, said
    with Broker(S.B.log.name + ".typed", config=conf, start=False) as b:
        with open(os.path.join(b.home, "advanced.config"), "w") as f: f.write(with_ % ", {passphrase, prompt}")
        b.launch(typed="hello\n")
        b.wait()
        assert "Please enter the passphrase to unlock encrypted configuration entries." in open(b.log.name).read()
        assert b.tool("authenticate_user", "anna", "typed")[0] == 0
        assert b.tool("authenticate_user", "anna", "hello")[0] != 0
        # (asked once: the application can start again without anybody there)
        assert b.tool("stop_app")[0] == 0 and b.tool("start_app")[0] == 0
        assert b.tool("authenticate_user", "anna", "typed")[0] == 0


@test
def typed_at_a_terminal():
    """Nobody sees the passphrase while it is typed, and afterwards the terminal is as it was."""
    code, out, err = S.B.tool("-q", "encrypt_conf_value", '<<"typed">>', "hello")
    assert code == 0, err
    with Broker(S.B.log.name + ".terminal", config="default_user = anna\ndefault_pass = " + out, start=False) as b:
        with open(os.path.join(b.home, "advanced.config"), "w") as f: f.write("[{rabbit, [{config_entry_decoder, [{passphrase, prompt}]}]}].")
        ours, its = pty.openpty()

        def shows(): return bool(termios.tcgetattr(its)[3] & termios.ECHO)

        def said(what):
            seen, end = b"", time.time() + 10
            while what not in seen and time.time() < end:
                if select.select([ours], [], [], 0.1)[0]: seen += os.read(ours, 65536)
            assert what in seen, seen
            return seen
        assert shows()
        b.process = subprocess.Popen(b.command(), stdin=its, stdout=its, stderr=its, env=b.environment(), start_new_session=True)
        said(b"Please enter the passphrase")
        until(lambda: not shows())
        os.write(ours, b"hello\n")
        assert b"hello" not in said(b"started TCP listener")
        assert shows()
        b.wait()
        assert b.tool("authenticate_user", "anna", "typed")[0] == 0


def left_by_restarts():
    """KB, for each stop and start of the application."""
    def again(times):
        for _ in range(times): assert S.B.tool("stop_app")[0] == 0 and S.B.tool("start_app")[0] == 0
        time.sleep(1)
        return S.B.rss_kb()
    # (After about twenty the heap is as large as it needs to be. It grows in steps, but what a leak takes, it takes each time. What the log of
    # definitions gets stays, 10 KB with all else.)
    rss = [again(n) for n in (20, 12, 12)]
    return min(rss[1] - rss[0], rss[2] - rss[1]) // 12


@test
def encrypted_again_and_again():
    """What it takes to open them is let go of (stretching the key once lost a list in each of its iterations)."""
    there = closed('<<"%s">>' % uri(), *LIKE_THEM)
    one = ('{t%d, [{source, [{protocol, amqp091}, {uris, [%s]}, {declarations, [{\'queue.declare\', [{queue, <<"src">>}, durable]}]}, '
           '{queue, <<"src">>}]}, {destination, [{protocol, amqp091}, {uris, [%s]}]}]}')
    advanced("[{rabbitmq_shovel, [{shovels, [%s]}]}, %s]." % (", ".join(one % (i, there, there) for i in range(8)),
                                                            DECODER % ', {passphrase, "hello"}'))
    S.B.restart()

    left = left_by_restarts()
    assert left < 20, "%d KB each time" % left


@test
def application_again_and_again():
    """Neither the shovels nor anything else of the old broker stays (it once did, for an object that nobody let go of)."""
    advanced("[].")
    S.B.restart()
    left = left_by_restarts()
    assert left < 20, "%d KB each time" % left


def cleanup():
    advanced("[].")
    S.B.restart()
    until(lambda: not rows())
    S.cleanup()
    with Amqp() as q: q.ch.exchange_delete("sx")


def main():
    want, logs = sys.argv[1], sys.argv[2]
    os.makedirs(logs, exist_ok=True)
    metrics, bad = free_port(), 0
    with Broker(logs + "/static-shovels.log", plugins=["rabbitmq_shovel_management", "rabbitmq_shovel_prometheus"],
                config="prometheus.tcp.port = %d\n" % metrics) as S.B:
        S.B.prometheus_port = metrics
        for f in TESTS:
            if want != "all" and f.__name__ not in want.split(","): continue
            t = time.time()
            try:
                f()
                said = "ok"
            except Exception:
                traceback.print_exc()
                said, bad = "FAILED", bad + 1
            print("%-30s %s %.1f s" % (f.__name__, said, time.time() - t), flush=True)
            cleanup()
    print("%d failed" % bad)
    sys.exit(1 if bad else 0)


if __name__ == "__main__": main()
