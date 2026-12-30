#!/usr/bin/env python3
"""Logging in with tokens of OAuth 2: keys from the identity provider and from files, what a token allows, its end and its renewal in
every protocol, the command line tools, and the management interface with its token proxy. After upstream's system_SUITE, jwks_SUITE,
add_signing_key_command_SUITE and rabbit_mgmt_oauth_token_proxy_http_SUITE of rabbitmq_auth_backend_oauth2. Needs `pip install pika`,
and `openssl`; run tools/build.sh first. Usage: oauth2.py all|<test>… LOGDIR"""
import base64, json, os, shutil, subprocess, sys, tempfile, threading, time, traceback, urllib.error, urllib.parse, urllib.request
import pika, pika.exceptions
import amqp10_client as A, broker_tls as T, mqtt_client as M, stomp_client as ST, stream_client as SC
from broker import Broker
from broker_tls import KEYS, free, key, until
from identity_provider import IdentityProvider, RsaKey, SecretKey

OAUTH = "rabbitmq_auth_backend_oauth2"
TESTS = []
ALL = "rabbitmq.read:*/* rabbitmq.write:*/* rabbitmq.configure:*/* rabbitmq.read:*/*/* rabbitmq.write:*/*/*"


def test(f):
    TESTS.append((f.__name__, f))
    return f


def provider(**more): return IdentityProvider(key("s_rsa.crt"), key("s_rsa.key"), **more)


def of(p, more="", chain="auth_backends.1 = oauth2\n"):
    text = chain + "auth_oauth2.resource_server_id = rabbitmq\n"
    if p: text += "auth_oauth2.issuer = %s\nauth_oauth2.https.cacertfile = %s\n" % (p.base(), key("ca.pem"))
    return text + "log.console.level = debug\n" + more


def node(p, more="", plugins=(), **how): return Broker(tempfile.mktemp(dir=LOGS), plugins=[OAUTH] + list(plugins), config=of(p, more, **how))


def log(b):
    b.log.flush()
    return open(b.log.name).read()


def amqp(b, token, vhost="/", user="anybody"):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, vhost, pika.PlainCredentials(user, token),
        socket_timeout=10, blocked_connection_timeout=15))


def refused(f, *a, **k):
    try: f(*a, **k)
    except (pika.exceptions.AMQPError, ConnectionError) as e: return e
    raise AssertionError("it was not refused")


def ending(c, seconds=12):
    """Why the broker closes this connection."""
    end = time.time() + seconds
    while time.time() < end:
        try: c.process_data_events(time_limit=0.5)
        except pika.exceptions.ChannelClosed: pass
        except pika.exceptions.AMQPError as e: return str(e)
    raise AssertionError("it stays open")


class Stay(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a): return None


STAY = urllib.request.build_opener(Stay)


def web(b, path, token=None, method="GET", form=None, body=None, prefix="", **headers):
    """Status, head and text of an answer; redirections are not followed."""
    h = {k.replace("_", "-"): v for k, v in headers.items()}
    if token: h["Authorization"] = "Bearer " + token
    if body is not None: h["Content-Type"] = "application/json"
    data = urllib.parse.urlencode(form).encode() if isinstance(form, (dict, list)) else form if form is not None else json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request("http://127.0.0.1:%d%s%s" % (b.management_port, prefix, path), data, h, method=method if data is None or method != "GET" else "POST")
    try: x = STAY.open(r, timeout=20)
    except urllib.error.HTTPError as e: x = e
    with x: return x.status, x.headers, x.read().decode()


@test
def keys_are_fetched_once():
    for delay in 0.0, 0.05:
        with provider(delay=delay) as p, node(p) as b:
            out = []
            def one():
                try: c = amqp(b, p.token()); c.channel().queue_declare("", exclusive=True); c.close(); out.append("ok")
                except Exception as e: out.append(repr(e))
            all_ = [threading.Thread(target=one) for i in range(20)]
            for t in all_: t.start()
            for t in all_: t.join()
            assert out == ["ok"] * 20, out
            # (whoever came while they were being fetched may not have been in time for them)
            assert p.count("/keys") <= 2 and p.count("/.well-known/openid-configuration") == 1, p.asked
            n = p.count("/keys")
            for i in range(5): amqp(b, p.token()).close()
            assert p.count("/keys") == n, p.asked
            # another key, which takes the place of the first
            p.key = RsaKey("key-2")
            old, p.keys = p.keys[0], [p.key]
            amqp(b, p.token()).close()
            assert p.count("/keys") == n + 1, p.asked
            refused(amqp, b, p.token(key=old))
            assert "{error,key_not_found}" in log(b), log(b)
            assert "Signing key '<<\"key-2\">>' not found. Downloading it... " in log(b), log(b)


@test
def a_provider_that_is_away():
    with provider() as p, node(p) as b:
        port, token = p.server_port, p.token()
        k = p.key
        p.stop()
        refused(amqp, b, token)
        assert "using an OAuth 2/JWT token failed: {error,econnrefused}" in log(b), log(b)
        with provider(port=port) as p:
            p.key, p.keys = k, [k]
            for status, body, why in ((500, b"", "{unexpected_status_code,500}"), (200, b"no JSON", "invalid_jwks_response"), (200, b'{"keys":[]}', "empty_jwks_response")):
                p.statuses["/keys"] = (status, body)
                refused(amqp, b, token)
                assert why in log(b), log(b)
            p.statuses.clear()
            amqp(b, token).close()
    # one that is somebody else
    with provider() as p, node(p) as b:
        p.changes["issuer"] = "https://other.example"
        refused(amqp, b, p.token())
        assert "issuer_mismatch" in log(b) and p.count("/keys") == 0, log(b)
        p.changes.clear()
        p.changes["jwks_uri"] = "http://localhost/keys"
        refused(amqp, b, p.token())
        assert "invalid_jwks_uri" in log(b), log(b)


@test
def redirections():
    with provider() as p, node(p) as b:
        p.moved["/keys"] = (302, "/moved/keys")
        p.moved["/.well-known/openid-configuration"] = (301, p.base() + "/moved/.well-known/openid-configuration")
        amqp(b, p.token()).close()
        assert p.count("/moved/keys") == 1, p.asked
    with provider() as p, node(p) as b:
        p.moved["/keys"] = (302, "http://localhost:1/keys")
        refused(amqp, b, p.token())
        assert "redirect_to_insecure_uri" in log(b), log(b)
    with provider() as p, node(p) as b:
        p.moved["/keys"] = (302, "/keys")
        refused(amqp, b, p.token())
        assert 2 < p.count("/keys") < 10, p.asked


@test
def what_a_token_allows():
    with provider() as p, node(p) as b:
        b.tool("add_vhost", "vhost1")
        c = amqp(b, p.token("rabbitmq.configure:%2F/q* rabbitmq.write:%2F/x/a.* rabbitmq.write:%2F/q* rabbitmq.read:%2F/* rabbitmq.read:%2F/*/*"))
        ch = c.channel()
        ch.confirm_delivery()
        ch.queue_declare("q", durable=True)
        ch.queue_bind("q", "amq.topic", "#")
        for what, text in ((lambda ch: ch.queue_declare("other", durable=True), "configure access to queue 'other' in vhost '/' refused for user 'ann'"),
                (lambda ch: ch.exchange_declare("x", "topic"), "configure access to exchange 'x'"),
                (lambda ch: ch.basic_publish("amq.topic", "a", b""), "write access to exchange 'amq.topic'")):
            ch = c.channel()
            ch.confirm_delivery()
            e = refused(what, ch)
            assert text in str(e), e
        c.close()
        admin = amqp(b, p.token(ALL))
        admin.channel().exchange_declare("x", "topic", durable=True)
        admin.channel().queue_bind("q", "x", "#")
        admin.close()
        c = amqp(b, p.token("rabbitmq.write:%2F/x/a.* rabbitmq.read:%2F/*"))
        ch = c.channel()
        ch.confirm_delivery()
        ch.basic_publish("x", "a.b", b"yes")
        assert ch.basic_get("q", auto_ack=True)[2] == b"yes"
        e = refused(ch.basic_publish, "x", "b", b"no")
        assert "write access to topic 'b' in exchange 'x' in vhost '/' refused for user 'ann'" in str(e), e
        c.close()
        assert "access to vhost 'vhost1' refused for user 'ann'" in str(refused(amqp, b, p.token("rabbitmq.read:%2F/*"), vhost="vhost1"))
        amqp(b, p.token("rabbitmq.read:vhost1/*"), vhost="vhost1").close()
        # variables
        amqp(b, p.token("rabbitmq.read:vhost1/{sub}*"), vhost="vhost1").close()
        c = amqp(b, p.token("rabbitmq.configure:%2F/{sub}-*"))
        c.channel().queue_declare("ann-1", durable=True)
        refused(c.channel().queue_declare, "bob-1", durable=True)


@test
def refused_tokens():
    with provider() as p, node(p) as b:
        other = RsaKey("key-1")
        for t, why in ((p.token(seconds=-5), "Provided JWT token has expired at timestamp"), (p.token(key=other), "signature_invalid"),
                (p.token(aud="else"), "no_matching_aud_found"), (p.token(aud=None), "no_aud_found"), ("no token", "provided token is invalid"),
                (p.token(exp=None), "exp"), (p.token(key=RsaKey("nobody"), id="nobody"), "key_not_found"), (p.token("rabbitmq.read:other/*"), "")):
            before = len(log(b))
            refused(amqp, b, t)
            assert why in log(b)[before:], (why, log(b)[before:])
            assert b.alive()
        amqp(b, p.token()).close()


def ends_after(what, start, low=1.5, high=8):
    took = time.time() - start
    assert low < took < high, (what, took)


def expires_amqp091(b, p):
    c = amqp(b, p.token(seconds=3))
    start = time.time()
    c.channel().queue_declare("", exclusive=True)
    e = ending(c)
    ends_after("0-9-1", start)
    assert "credential expired" in e, e


def expires_amqp10(b, p):
    c = A.Client(b.port, user="x", password=p.token(seconds=3))
    start = time.time()
    s = c.session()
    f = c.next(A.CLOSE, timeout=12)
    assert f[0][0] == "amqp:unauthorized-access" and f[0][1] == "credential expired", f
    ends_after("1.0", start)


def expires_mqtt(b, p, version):
    c = M.Mqtt(PORTS["mqtt"], "c%d" % version, version=version, user="x", password=p.token(seconds=3))
    start = time.time()
    c.gone(160 if version == 5 else None, timeout=12)
    ends_after("MQTT %d" % version, start)


def expires_stomp(b, p):
    c = ST.Stomp(PORTS["stomp"], user="x", password=p.token(seconds=3))
    start = time.time()
    f = c.read(timeout=12)
    ends_after("STOMP", start)
    assert f.command == "ERROR" and "Credential expired" in f.headers["message"], f
    assert c.is_closed()


def expires_stream(b, p):
    c = SC.StreamClient(b.stream_port, user="x", password=p.token(seconds=3))
    start = time.time()
    assert c.closes(12), "still there"
    ends_after("streams", start)


PORTS = {}


def protocols(p, more="", **how):
    PORTS["mqtt"], PORTS["stomp"] = free(), free()
    return node(p, more + "mqtt.listeners.tcp.1 = 127.0.0.1:%(mqtt)d\nstomp.listeners.tcp.1 = 127.0.0.1:%(stomp)d\n" % PORTS,
        plugins=["rabbitmq_mqtt", "rabbitmq_stomp", "rabbitmq_stream", "rabbitmq_management"], **how)


def together(*jobs):
    problems = []
    def one(f, a):
        try: f(*a)
        except Exception: problems.append("%s: %s" % (f.__name__, traceback.format_exc()))
    all_ = [threading.Thread(target=one, args=(f, a)) for f, *a in jobs]
    for t in all_: t.start()
    for t in all_: t.join()
    assert not problems, "\n".join(problems)


@test
def tokens_end_in_every_protocol():
    with provider() as p, protocols(p) as b:
        amqp(b, p.token()).close()
        together((expires_amqp091, b, p), (expires_amqp10, b, p), (expires_mqtt, b, p, 5), (expires_mqtt, b, p, 4), (expires_stomp, b, p), (expires_stream, b, p))
        assert "token expired" in log(b), log(b)
        assert b.alive()


@test
def with_the_internal_backend():
    """Who it is comes from the token, and what may be done from the node; the token ends all the same."""
    chain = "auth_backends.1.authn = oauth2\nauth_backends.1.authz = internal\nauth_backends.2 = internal\n"
    with provider() as p, node(p, chain=chain) as b:
        refused(amqp, b, p.token())
        b.tool("add_user", "ann", "x")
        b.tool("set_permissions", "ann", "ann.*", ".*", ".*")
        c = amqp(b, p.token("", seconds=4))
        c.channel().queue_declare("ann1", durable=True)
        refused(c.channel().queue_declare, "bob1", durable=True)
        assert "credential expired" in ending(c)


@test
def renewal_in_amqp_0_9_1():
    with provider() as p, node(p) as b:
        c = amqp(b, p.token(seconds=4))
        ch = c.channel()
        ch.queue_declare("q", durable=True)
        got = []
        ch.basic_consume("q", lambda ch, m, props, body: got.append(body), auto_ack=True)
        c.update_secret(p.token("rabbitmq.read:%2F/q rabbitmq.write:*/*", seconds=600), "soon over")
        c.process_data_events(time_limit=5)
        ch.basic_publish("", "q", b"still there")
        c.process_data_events(time_limit=1)
        assert got == [b"still there"], got
        assert "configure access to queue 'new'" in str(refused(c.channel().queue_declare, "new", durable=True))
        # a consumer that may read no longer is told so
        gone = []
        ch.add_on_cancel_callback(lambda m: gone.append(m))
        c.update_secret(p.token("rabbitmq.write:*/*"), "less")
        def told():
            try: c.process_data_events(time_limit=0.1)
            except pika.exceptions.ChannelClosed: pass
            return gone
        until(told)
        # somebody else
        e = refused(c.update_secret, p.token(sub="bob"), "changed")
        assert "New secret was refused by one of the backends" in str(e), e
        assert "Secret update was refused for user 'ann': Not allowed to change username on refreshed token" in log(b), log(b)
        for t in (p.token(seconds=-5), "no token", p.token(aud="else")):
            c = amqp(b, p.token())
            refused(c.update_secret, t, "bad")
            assert not c.is_open
        assert b.alive()


@test
def renewal_in_amqp_1_0():
    with provider() as p, node(p) as b:
        c = A.Client(b.port, user="x", password=p.token(seconds=4))
        s = c.session()
        m = A.Management(s)
        assert m("PUT", "/queues/q", {"durable": True})[0] == 201
        r = m("PUT", "/auth/tokens", p.token(seconds=600).encode())
        assert r[0] == 204, r
        time.sleep(5)
        assert m("GET", "/queues/q")[0] == 200
        c.close()


@test
def renewal_in_the_stream_protocol():
    with provider() as p, protocols(p) as b:
        c = SC.StreamClient(b.stream_port, user="x", password=p.token(seconds=4))
        assert c.login("x", p.token(seconds=600)) == SC.OK
        time.sleep(5)
        c.create("s")
        c.close()
        c = SC.StreamClient(b.stream_port, user="x", password=p.token())
        assert c.login("x", p.token(sub="bob")) != SC.OK
        assert b.alive()


@test
def keys_of_the_configuration():
    k, other = RsaKey("one"), RsaKey("two")
    path = tempfile.mktemp(dir=LOGS, suffix=".pem")
    open(path, "w").write(k.pem)
    q = provider()
    q.stop()
    with node(None, "auth_oauth2.signing_keys.one = %s\nauth_oauth2.default_key = one\nauth_oauth2.algorithms.1 = HS256\nauth_oauth2.algorithms.2 = RS256\n" % path) as b:
        amqp(b, q.token(key=k)).close()
        amqp(b, k.signed(q.claims(), id="")).close()
        refused(amqp, b, q.token(key=other))
        # the tools
        secret = SecretKey("mine")
        refused(amqp, b, q.token(key=secret))
        assert b.tool("add_signing_key", "mine", "--json=" + json.dumps(secret.jwk))[0] == 0
        amqp(b, q.token(key=secret)).close()
        amqp(b, q.token(key=k)).close()
        assert b.tool("add_uaa_key", "two", "--pem=" + other.pem)[0] == 0
        amqp(b, q.token(key=other)).close()
        third = RsaKey("three")
        file = tempfile.mktemp(dir=LOGS, suffix=".pem")
        open(file, "w").write(third.pem)
        code, out, err = b.tool("add_signing_key", "three", "--pem-file=" + file)
        assert code == 0 and 'Adding OAuth signing key "three" filename: "%s"' % file in out, (code, out, err)
        amqp(b, q.token(key=third)).close()
        code, out, err = b.tool("add_signing_key", "four", "--pem-file=/none")
        assert code == 65 and "PEM file not found" in err, (code, err)


@test
def several_providers_and_servers():
    with provider() as p, provider(audience="billing") as q:
        more = "".join("auth_oauth2.oauth_providers.%s.issuer = %s\nauth_oauth2.oauth_providers.%s.https.cacertfile = %s\n" % (n, x.base(), n, key("ca.pem"))
            for n, x in (("p", p), ("q", q)))
        more += "auth_oauth2.default_oauth_provider = p\nauth_oauth2.resource_servers.1.id = billing\nauth_oauth2.resource_servers.1.oauth_provider_id = q\n"
        with node(None, more) as b:
            amqp(b, p.token()).close()
            c = amqp(b, q.token("billing.configure:*/* billing.read:*/*", sub="bill"))
            c.channel().queue_declare("b", durable=True)
            c.close()
            assert p.count("/keys") == 1 and q.count("/keys") == 1
            refused(amqp, b, q.token(aud="rabbitmq"))
            refused(amqp, b, q.token(aud=["rabbitmq", "billing"]))


MANAGEMENT = "management.oauth_enabled = true\nmanagement.oauth_client_id = web\n"
ADMIN = "rabbitmq.tag:administrator " + ALL


@test
def the_management_interface():
    with provider() as p, protocols(p, MANAGEMENT) as b:
        t = p.token(ADMIN)
        status, _, text = web(b, "/api/whoami", t)
        assert status == 200 and json.loads(text)["name"] == "ann" and json.loads(text)["tags"] == ["administrator"], text
        assert web(b, "/api/queues/%2F/q", t, method="PUT", body={"durable": True})[0] == 201
        assert web(b, "/api/whoami", p.token(ALL))[0] == 401
        assert web(b, "/api/whoami", "no token")[0] == 401
        assert web(b, "/api/whoami")[0] == 401
        low = p.token("rabbitmq.tag:management rabbitmq.read:*/*")
        assert web(b, "/api/queues/%2F/r", low, method="PUT", body={"durable": True})[0] in (400, 401, 403)
        assert web(b, "/api/users", low)[0] == 401
        brief = p.token(ADMIN, seconds=2)
        assert web(b, "/api/whoami", brief)[0] == 200
        time.sleep(2.5)
        assert web(b, "/api/whoami", brief)[0] == 401
        # the form
        home = "http://127.0.0.1:%d/" % b.management_port
        status, h, _ = web(b, "/login", form={"access_token": t})
        assert status == 302 and h["Location"] == home, (status, h.items())
        cookie = h["Set-Cookie"]
        assert cookie.startswith("access_token=" + t + ";") and "HttpOnly" in cookie and "SameSite=Strict" in cookie and "Secure" not in cookie, cookie
        status, h, text = web(b, "/js/oidc-oauth/bootstrap.js", Cookie="access_token=" + t)
        assert status == 200 and 'set_token_auth("%s");' % t in text, text
        assert h["Set-Cookie"].startswith("access_token=;") and "Max-Age=0" in h["Set-Cookie"], h.items()
        assert h["Cache-Control"].startswith("no-cache"), h.items()
        settings = json.loads(text.split("set_oauth_settings(")[1].split(");set_token")[0])
        assert settings == {"oauth_enabled": True, "oauth_disable_basic_auth": True, "oauth_client_id": "web", "oauth_resource_servers":
            {"rabbitmq": {"id": "rabbitmq", "oauth_provider_url": p.base(), "oauth_metadata_url": p.base() + "/.well-known/openid-configuration",
                "end_session_endpoint": p.base() + "/logout"}}}, settings
        assert 'set_token_auth("' + t in web(b, "/js/oidc-oauth/bootstrap.js", t)[2]
        status, h, _ = web(b, "/login", form={"access_token": "no token"})
        assert status == 302 and h["Location"] == home + "?error=Not_Authorized", h.items()
        assert web(b, "/login?access_token=" + t)[0] == 405
        assert web(b, "/login", method="DELETE")[0] == 405
        assert web(b, "/login", form=b"%zz")[0] == 400
        # which way to log in
        for given, taken in (("oauth2:rabbitmq", {"type": "oauth2", "resource_id": "rabbitmq"}), ("basic", {"type": "basic"}), ("oauth2:else", None)):
            status, h, _ = web(b, "/login?strict_auth_mechanism=" + given)
            assert status == 302 and h["Set-Cookie"].startswith("strict_auth_mechanism=" + given + ";"), h.items()
            text = web(b, "/js/oidc-oauth/bootstrap.js", Cookie="strict_auth_mechanism=" + given)[2]
            assert json.loads(text.split("set_oauth_settings(")[1].split(");window")[0]).get("strict_auth_mechanism") == taken, text
        for bad in ("else", "oauth2:a%3Bb"):
            status, h, _ = web(b, "/login?preferred_auth_mechanism=" + bad)
            assert status == 302 and h["Set-Cookie"] is None, h.items()
        assert b.alive()


@test
def the_token_proxy():
    with provider() as p:
        more = MANAGEMENT + "management.oauth_client_secret = s3cret\nmanagement.path_prefix = /mq\n"
        with node(p, more, plugins=["rabbitmq_management"]) as b:
            at = "/js/oidc-oauth/token-endpoint/rabbitmq"
            text = web(b, "/js/oidc-oauth/bootstrap.js", prefix="/mq")[2]
            assert '"use_token_endpoint_proxy":true' in text and "s3cret" not in text, text
            status, h, text = web(b, at + "/openid-configuration", prefix="/mq")
            m = json.loads(text)
            assert status == 200 and h["Cache-Control"] == "no-store" and h["Content-Type"] == "application/json", (status, h.items())
            assert m == dict(p.metadata(), token_endpoint="http://127.0.0.1:%d/mq%s" % (b.management_port, at)), m
            m = json.loads(web(b, at + "/openid-configuration", prefix="/mq", X_Forwarded_Proto="https", X_Forwarded_Host="mq.example")[2])
            assert m["token_endpoint"] == "https://mq.example/mq" + at, m
            p.codes["c"] = {}
            status, h, text = web(b, at, prefix="/mq", form={"grant_type": "authorization_code", "code": "c", "client_id": "web"})
            assert status == 200 and json.loads(text)["refresh_token"] == "r" and h["Cache-Control"] == "no-store", (status, text)
            assert p.asked[-1] == ("POST", "/token", {"grant_type": "authorization_code", "code": "c", "client_id": "web", "client_secret": "s3cret"}), p.asked[-1]
            assert web(b, at, prefix="/mq", form={"grant_type": "refresh_token", "client_secret": "own"})[0] == 401
            assert web(b, at, prefix="/mq", form={"grant_type": "authorization_code", "code": "none"})[::2] == (400, '{"error":"invalid_grant"}')
            n = len(p.asked)
            assert web(b, at, prefix="/mq", form={"grant_type": "client_credentials"})[::2] == (400, '{"error":"unsupported_grant_type"}')
            assert web(b, at, prefix="/mq", form={"a": "b"})[::2] == (400, '{"error":"invalid_request"}')
            assert web(b, at, prefix="/mq", form=b"%zz")[::2] == (400, '{"error":"invalid_request"}')
            assert len(p.asked) == n, p.asked[n:]
            status, h, _ = web(b, at, prefix="/mq")
            assert status == 405 and h["Allow"] == "POST", h.items()
            assert web(b, "/js/oidc-oauth/token-endpoint/other", prefix="/mq", form={"grant_type": "refresh_token"})[0] == 404
            assert web(b, "/js/oidc-oauth/token-endpoint/other/openid-configuration", prefix="/mq")[0] == 404
            for path, change in (("/openid-configuration", {"issuer": "https://else.example"}), ("", {"token_endpoint": "http://plain"})):
                p.changes.update(change)
                assert web(b, at + path, prefix="/mq", form=None if path else {"grant_type": "refresh_token"})[0] == 502
                p.changes.clear()
            p.statuses["/.well-known/openid-configuration"] = (200, b"[1]")
            assert web(b, at + "/openid-configuration", prefix="/mq")[0] == 502
            assert "could not parse the discovery document" in log(b) and "rejected the discovery document" in log(b), log(b)
            p.statuses["/.well-known/openid-configuration"] = (503, b"")
            assert web(b, at + "/openid-configuration", prefix="/mq")[0] == 502
            assert "s3cret" not in log(b)
        # nothing without a secret
        with node(p, MANAGEMENT, plugins=["rabbitmq_management"]) as b:
            assert web(b, at + "/openid-configuration")[0] == 404


@test
def in_a_browser():
    """Needs Node.js with Playwright."""
    with provider() as p:
        for more in "", "management.oauth_client_secret = s3cret\n":
            with node(p, MANAGEMENT + more, plugins=["rabbitmq_management"]) as b:
                r = subprocess.run(["node", os.path.join(T.HERE, "web_login.cjs"), "http://127.0.0.1:%d/" % b.management_port], timeout=60,
                    capture_output=True, text=True)
                assert r.returncode == 0, r.stderr + log(b)[-3000:]


@test
def many_logins():
    """Memory does not grow with logins, good and bad ones."""
    with provider() as p, protocols(p, MANAGEMENT) as b:
        good, bad = p.token(ADMIN), p.token(seconds=-5)
        def some(n):
            for i in range(n):
                amqp(b, good).close()
                refused(amqp, b, bad)
                assert web(b, "/api/whoami", good)[0] == 200
                assert web(b, "/api/whoami", bad)[0] == 401
        some(60)
        before = b.rss_kb()
        some(150)
        grown = b.rss_kb() - before
        print("     %d KB more after 600 logins" % grown)
        assert grown < 6000, grown


def main():
    global LOGS
    *wanted, LOGS = sys.argv[1:]
    LOGS = os.path.abspath(LOGS)
    os.makedirs(LOGS, exist_ok=True)
    subprocess.run(["bash", os.path.join(T.HERE, "tls_pki.sh"), KEYS], check=True, stdout=subprocess.DEVNULL)
    failed = 0
    chosen = [t for t in TESTS if wanted in ([], ["all"]) or t[0] in wanted]
    for name, f in chosen:
        start = time.time()
        try:
            f()
            print("ok   %s (%.1f s)" % (name, time.time() - start), flush=True)
        except Exception:
            failed += 1
            print("FAIL %s\n%s" % (name, traceback.format_exc()), flush=True)
    shutil.rmtree(KEYS, ignore_errors=True)
    print("%d tests, %d failed" % (len(chosen), failed))
    sys.exit(failed > 0)


if __name__ == "__main__": main()
