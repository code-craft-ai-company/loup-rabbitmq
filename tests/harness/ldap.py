#!/usr/bin/env python3
"""The LDAP backend against OpenLDAP (slapd.py): who may log in and do what. After upstream's system_SUITE of rabbitmq_auth_backend_ldap.
Needs `pip install pika`, `openssl` and slapd; run tools/build.sh first. Usage: ldap.py all|<test>… LOGDIR"""
import os, shutil, subprocess, sys, tempfile, time, traceback
import pika, pika.exceptions
import auth_backends as H, broker_tls as T, mqtt_client as M
from broker import Broker
from broker_tls import key, until
from slapd import ADMIN, SUFFIX, Slapd

LDAP = "rabbitmq_auth_backend_ldap"
VHOST, PEOPLE, GROUPS = "test", "ou=People," + SUFFIX, "ou=groups," + SUFFIX
THERE = '{\'and\', [{exists, "ou=${vhost},ou=vhosts,%s"}]}' % SUFFIX  # (upstream takes no "exists" by itself there)
TAGS = "[{monitor, {constant, true}}, {administrator, {constant, false}}, {management, {constant, false}}]"
BY_ADMIN = {"other_bind.user_dn": ADMIN, "other_bind.password": "admin"}
RESOURCES = '''{for, [{resource, exchange, {for, [{permission, configure, {in_group, "cn=wheel,%s"}}, {permission, write, {constant, true}},
 {permission, read, {match, {string, "${name}"}, {string, "^xch-${username}-.*"}}}]}},
 {resource, queue, {for, [{permission, configure, {match, {attribute, "${user_dn}", "description"}, {string, "can-declare-queues"}}},
 {permission, write, {constant, true}}, {permission, read, {'or', [{'and', [{equals, "${name}", "test1"}, {equals, "${username}", "Alice"}]},
 {'and', [{equals, "${name}", "test2"}, {'not', {equals, "${username}", "Bob"}}]}, {match, "${name}", "^test$"}]}}]}}]}'''.replace("\n", "") % GROUPS
TESTS, L = [], None


def test(f):
    TESTS.append((f.__name__, f))
    return f


def node(more=(), chain="auth_backends.1 = ldap\n", plugins=(), server=None, given=True):
    c = {"servers.1": "127.0.0.1", "port": str((server or L).port), "user_dn_pattern": "cn=${username}," + PEOPLE, "queries.vhost_access": THERE,
        "queries.tags": TAGS} if given else {}
    c.update(more)
    text = chain + "".join("auth_ldap.%s = %s\n" % (k, v) for k, v in c.items() if v is not None)
    b = Broker(tempfile.mktemp(dir=H.LOGS), plugins=[LDAP] + list(plugins), config=text)
    for a in (["add_vhost", VHOST], ["add_vhost", "elsewhere"]): assert b.tool(*a)[0] == 0
    return b


def amqp(b, user="Alice", password="password", vhost=VHOST): return H.amqp(b, user, password, vhost)
def good(b, *who): amqp(b, *who).close()
def bad(b, *who): return H.refused(amqp, b, *who)


def may(b, user, *things):
    """Whether somebody may do all of it."""
    c = amqp(b, user)
    try:
        ch = c.channel()
        for (what, *a) in things: getattr(ch, what)(*a, **({"durable": True} if what == "queue_declare" else {}))
        return True
    except pika.exceptions.AMQPChannelError as e:
        assert e.args[0] == 403, e
        return False
    finally:
        if c.is_open: c.close()


def tags(b, user, *more):
    r = H.web(b, "whoami", user, "password")
    return r[1].get("tags", r)


@test
def logins():
    with node() as b:
        good(b)
        good(b, "Bob")
        for who in ("guest", "guest"), ("Alice",  "Alicja"), ("Alice", ""), ("Nobody", "password"), ("Alice", "password", "elsewhere"): bad(b, *who)
        e = bad(b, "Alice", "password", "elsewhere")
        assert "access to vhost 'elsewhere' refused for user 'Alice', backend rabbit_auth_backend_ldap returned an error: ldap_evaluate_error" in str(e), e
        # (it is no peter by this name)
        bad(b, "peter")
        assert "LDAP bind failed with invalid credentials for DN 'cn=Nobody,ou=People,dc=rabbitmq,dc=com'" in H.log(b)


@test
def names_that_are_looked_up():
    before = {"user_dn_pattern": "${username}", "dn_lookup_attribute": "cn", "dn_lookup_base": "OU=People,DC=rabbitmq,DC=com",
        "dn_lookup_bind.user_dn": ADMIN, "dn_lookup_bind.password": "admin"}
    with node(before) as b:
        good(b)
        good(b, "Peter")
        bad(b, "Alice", "wrong")
        bad(b, "Nobody")
        assert "Searching for DN for Nobody, got back []" in H.log(b)
        assert "LDAP DN lookup for 'Nobody' did not find a matching entry" in H.log(b)
    with node({"user_dn_pattern": "${username}@rabbitmq.com", "user_bind_pattern": "uid=${username}," + PEOPLE, "dn_lookup_attribute": "mail",
            "dn_lookup_base": PEOPLE, "queries.vhost_access": '{equals, {attribute, "${user_dn}", "uid"}, "peter"}'}) as b:
        # (nobody's address is that)
        bad(b, "peter")
    with node({"user_dn_pattern": "${username}.jones@rabbitmq.com", "user_bind_pattern": "uid=${username}," + PEOPLE, "dn_lookup_attribute": "mail",
            "dn_lookup_base": PEOPLE, "queries.vhost_access": '{equals, {attribute, "${user_dn}", "uid"}, "peter"}'}) as b:
        good(b, "peter")


@test
def who_asks():
    with node(BY_ADMIN) as b: good(b); good(b, "Bob"); bad(b, "Alice", "wrong")
    with node({"other_bind": "anon"}) as b: good(b); bad(b, "Alice", "wrong")
    with node({**BY_ADMIN, "other_bind.password": "admi"}) as b: bad(b)
    with node({"other_bind": "as_user"}) as b: good(b)


@test
def groups():
    of = lambda n: '"cn=%s,%s"' % (n, GROUPS)
    where = {"group_lookup_base": GROUPS}
    for query, alice, bob in ("{in_group, %s}" % of("wheel"), True, False), ("{'and', [{in_group_nested, %s}]}" % of("admins"), True, True), \
            ("{'and', [{in_group_nested, %s, \"member\", onelevel}]}" % of("admins"), True, True), ("{'and', [{in_group_nested, %s}]}" % of("staff"), False, False), \
            ("{'and', [{in_group_nested, %s}]}" % of("round"), True, False), \
            ("{'or', [{in_group, %s}, {in_group, %s}, {in_group, %s}]}" % (of("bananas"), of("apples"), of("wheel")), True, False), \
            ("{'and', [{in_group, %s}, {in_group, %s}]}" % (of("bananas"), of("wheel")), False, False):
        with node({**where, "queries.vhost_access": query}) as b:
            for who, isIn in ("Alice", alice), ("Bob", bob):
                (good if isIn else bad)(b, who)


@test
def attributes_with_many_values():
    of = lambda n: '"cn=%s,%s"' % (n, GROUPS)
    member = '{attribute, "${user_dn}", "memberOf"}'
    all_ = [THERE] + ["{equals, %s, {string, %s}}" % (member, of(g)) for g in ("wheel", "people")] + \
        ["{equals, {string, %s}, %s}" % (of(g), member) for g in ("wheel", "people")] + \
        ["{match, %s, {string, %s}}" % (member, of(g)) for g in ("wheel", "people")] + \
        ["{match, {string, %s}, %s}" % (of(g), member) for g in ("wheel", "people")]
    # (without another who asks, what the server works out by itself is not hidden from the user either)
    with node({"user_dn_pattern": "uid=${username}," + PEOPLE, "queries.vhost_access": "{'and', [%s]}" % ", ".join(all_)}) as b:
        good(b, "peter")
        bad(b, "carol")


@test
def what_they_may_do():
    with node({"queries.resource_access": RESOURCES}) as b:
        assert may(b, "Alice", ("exchange_declare", "test")) and not may(b, "Bob", ("exchange_declare", "test"))
        assert may(b, "Alice", ("queue_declare", "test")) and not may(b, "Bob", ("queue_declare", "test"))
        bind = lambda x: [("exchange_declare", x), ("queue_declare", "test"), ("queue_bind", "test", x)]
        assert may(b, "Alice", *bind("xch-Alice-abc123"))
        assert not may(b, "Alice", *bind("abc123")) and not may(b, "Alice", *bind("xch-Someone Else-abc123"))
        for q in "test1", "test2":
            assert may(b, "Alice", ("queue_declare", q), ("basic_get", q))
            assert not may(b, "Bob", ("queue_declare", q))
        assert not may(b, "Bob", ("basic_get", "test1")) and not may(b, "Bob", ("basic_get", "test2"))


@test
def matches():
    for q in '{match, {string, "${name}"}, {string, "^${username}-"}}', '{match, "${name}", {string, "^${username}-"}}', \
            '{match, {string, "${name}"}, "^${username}-"}', '{match, "${name}", "^${username}-"}':
        with node({"queries.resource_access": q}) as b:
            assert may(b, "Alice", ("queue_declare", "Alice-queue")) and not may(b, "Alice", ("queue_declare", "Ali"))
    for q in '{match, {string, "RMQ-${vhost}"}, {attribute, "${user_dn}", "description"}}', '{match, "RMQ-${vhost}", {attribute, "${user_dn}", "description"}}':
        with node({"queries.resource_access": q}) as b:
            assert may(b, "Jimmy", ("queue_declare", "Jimmy-queue"), ("queue_declare", "Jimmy")) and not may(b, "Alice", ("queue_declare", "x"))


@test
def topics():
    alice = '{\'and\', [{equals, "${username}", "Alice"}, {match, {string, "${routing_key}"}, {string, "^a"}}]}'
    def publishes(b, who, k):
        c = amqp(b, who)
        ch = c.channel()
        ch.confirm_delivery()
        try: ch.basic_publish("amq.topic", k, b"x"); return True
        except pika.exceptions.ChannelClosedByBroker as e: assert e.reply_code == 403, e; return False
        finally: c.close()
    with node({"queries.topic_access": "{for, [{permission, write, %s}, {permission, read, {constant, false}}]}" % alice}) as b:
        assert publishes(b, "Alice", "a.b.c") and publishes(b, "Alice", "a.c")
        assert not publishes(b, "Alice", "b.c") and not publishes(b, "Bob", "a.b.c")
        assert not may(b, "Alice", ("queue_declare", "q"), ("queue_bind", "q", "amq.topic", "a.b"))
    with node({"queries.topic_access": "{for, [{permission, read, %s}, {permission, write, {constant, false}}]}" % alice}) as b:
        assert may(b, "Alice", ("queue_declare", "q"), ("queue_bind", "q", "amq.topic", "a.b"))
        assert not may(b, "Alice", ("queue_declare", "q"), ("queue_bind", "q", "amq.topic", "b.a"))


@test
def tags_and_chains():
    web = ["rabbitmq_management"]
    alltags = TAGS.replace("{management, {constant, false}}", '{management, {constant, true}}, {normal, {exists, "cn=${username},ou=people,%s"}}, '
        '{none, {exists, "cn=${username},ou=Faculty,dc=Computer Science,dc=Engineering"}}' % SUFFIX)
    with node({"queries.tags": alltags}, plugins=web) as b:
        assert sorted(tags(b, "Edward")) == ["management", "monitor", "normal"], tags(b, "Edward")
    with node({"queries.tags": alltags}, "auth_backends.1.authn = ldap\nauth_backends.1.authz = internal\n", web) as b:
        bad(b)
        for a in ["add_user", "Alice", "other"], ["set_user_tags", "Alice", "foo"], ["set_permissions", "-p", VHOST, "Alice", "prefix-.*", "prefix-.*", "prefix-.*"]:
            assert b.tool(*a)[0] == 0, a
        good(b)
        bad(b, "Alice", "other")
        assert sorted(tags(b, "Alice")) == ["foo", "management", "monitor", "normal"], tags(b, "Alice")
        bind = lambda x: [("exchange_declare", x), ("queue_declare", "prefix-test"), ("queue_bind", "prefix-test", x)]
        assert may(b, "Alice", *bind("prefix-abc123")) and not may(b, "Alice", *bind("abc123")) and not may(b, "Alice", *bind("xch-Alice-abc123"))
    with node({}, "auth_backends.1 = internal\nauth_backends.2 = ldap\n") as b:
        good(b)
        H.amqp(b, "guest", "guest").close()


@test
def with_the_cache():
    with node({}, "auth_backends.1 = cache\nauth_cache.cached_backend = ldap\nauth_cache.cache_ttl = 60000\n", ["rabbitmq_auth_backend_cache"]) as b:
        good(b)
        n = L.said().count(" BIND dn=")
        for _ in range(5): good(b)
        assert L.said().count(" BIND dn=") == n
        # (the user's own password is needed to ask for more)
        assert may(b, "Alice", ("queue_declare", "q1"))
        assert L.said().count(" BIND dn=") > n


@test
def connections():
    with Slapd() as l:
        with node({"idle_timeout": "1500"}, server=l) as b:
            for _ in range(10): good(b)
            assert 1 <= l.connections() <= 2, l.connections()
            until(lambda: l.connections() == 0)
            good(b)
        until(lambda: l.connections() == 0)
        with node({"idle_timeout": "0", "connection_pool_size": "2"}, server=l) as b:
            for _ in range(3): good(b)
            until(lambda: l.connections() == 0)
        # it goes away, and comes back
        with node({}, server=l) as b:
            good(b)
            l.stop()
            bad(b)
            assert "failed authenticating Alice: ldap_connect_error" in H.log(b)
            l.start()
            good(b)
            l.stop()
            l.start()
            good(b)
        with node({"servers.1": "127.0.0.2", "servers.2": "no-such-host.invalid", "servers.3": "localhost"}, server=l) as b: good(b)
    with Slapd(idle=1) as l, node({}, server=l) as b:
        for _ in range(3):
            good(b)
            time.sleep(1.4)
    with node({"servers.1": None, "servers": "none"}) as b:
        bad(b)
        assert "ldap_connect_error" in H.log(b)
    with node({}, given=False) as b:
        bad(b)
        assert "no_ldap_servers_defined" in H.log(b)


@test
def many_at_once():
    import concurrent.futures as f
    with node({"connection_pool_size": "3", "queries.resource_access": RESOURCES}) as b:
        def one(i):
            if i % 5 == 4: return bad(b, "Alice", "wrong") and True
            return may(b, "Alice", ("queue_declare", "test1"), ("basic_get", "test1"))
        with f.ThreadPoolExecutor(12) as pool: assert all(pool.map(one, range(60)))


@test
def tls():
    ca = lambda n: {"ssl_options.cacertfile": key(n), "ssl_options.verify": "verify_peer"}
    pair = (key("s_rsa.crt"), key("s_rsa.key"))
    with Slapd(tls=pair) as l:
        with node({**ca("ca.pem"), "use_starttls": "true", "servers.1": "localhost"}, server=l) as b:
            good(b)
            assert "TLS established" in l.said(), l.said()[-2000:]
        n = l.said().count(" BIND dn=")
        with node({**ca("other.pem"), "use_starttls": "true", "servers.1": "localhost"}, server=l) as b: bad(b)
        assert l.said().count(" BIND dn=") == n
    with Slapd() as l, node({**ca("ca.pem"), "use_starttls": "true"}, server=l) as b:
        n = l.said().count(" BIND dn=")
        bad(b)
        assert l.said().count(" BIND dn=") == n, "it told the password without TLS"
    with Slapd(tls=pair, ldaps=True) as l:
        with node({**ca("ca.pem"), "use_ssl": "true", "servers.1": "localhost"}, server=l) as b: good(b)
        with node({**ca("other.pem"), "use_ssl": "true", "servers.1": "localhost"}, server=l) as b: bad(b)
        with node({"use_ssl": "true", "ssl_options.verify": "verify_none"}, server=l) as b: good(b)


@test
def what_is_logged():
    with node({"log": "true"}) as b:
        good(b)
        assert "LDAP DECISION: login for Alice: ok" in H.log(b) and "LDAP bind succeeded: cn=xxxx,ou=xxxx,dc=xxxx,dc=xxxx" in H.log(b)
        assert H.log(b).count("LDAP CHECK: access to vhost \"test\" for \"Alice\"") == 1, H.log(b)
    for how in "network", "network_unsafe":
        with node({"log": how, **BY_ADMIN}) as b:
            good(b)
            bad(b, "Alice", "secret-word")
            assert "LDAP network traffic" in H.log(b) and "secret-word" not in H.log(b)
            assert (ADMIN in H.log(b)) == (how == "network_unsafe"), H.log(b)
    with node({}) as b:
        good(b)
        assert "LDAP" not in H.log(b), H.log(b)


@test
def other_protocols():
    port = T.free()
    with node({"queries.vhost_access": "{constant, true}",
            "queries.topic_access": '{match, "${routing_key}", "^${variable_map.client_id}\\."}'}, plugins=["rabbitmq_mqtt"],
            chain="auth_backends.1 = ldap\nmqtt.allow_anonymous = false\nmqtt.listeners.tcp.1 = %d\n" % port) as b:
        for who, isIn in ("one", True), ("two", False):
            c = M.Mqtt(port, who, version=5, user="Alice", password="password")
            assert (c.subscribe(("one/x", 1))[0] < 0x80) == isIn, who
            c.disconnect()
        try:
            M.Mqtt(port, "three", version=5, user="Alice", password="wrong")
            raise AssertionError("in")
        except M.Refused as e: assert e.code == 0x86, e.code


def main():
    global L
    *wanted, H.LOGS = sys.argv[1:]
    H.LOGS = os.path.abspath(H.LOGS)
    os.makedirs(H.LOGS, exist_ok=True)
    subprocess.run(["bash", os.path.join(T.HERE, "tls_pki.sh"), T.KEYS], check=True, stdout=subprocess.DEVNULL)
    failed = 0
    chosen = [t for t in TESTS if wanted in ([], ["all"]) or t[0] in wanted]
    with Slapd() as L:
        for name, f in chosen:
            start = time.time()
            try:
                f()
                print("ok   %s (%.1f s)" % (name, time.time() - start), flush=True)
            except Exception:
                failed += 1
                print("FAIL %s\n%s" % (name, traceback.format_exc()), flush=True)
    shutil.rmtree(T.KEYS, ignore_errors=True)
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


if __name__ == "__main__": main()
