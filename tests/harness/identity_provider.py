#!/usr/bin/env python3
"""An identity provider for the OAuth 2 tests: it has signing keys, tells of itself and of them over HTTPS, and lets browsers log in.
`with IdentityProvider(cert, key) as p`: `p.token(scope=…)` makes a token, `p.asked` has what was asked."""
import base64, hashlib, hmac, http.server, json, os, ssl, subprocess, tempfile, threading, time, urllib.parse


def b64(b): return base64.urlsafe_b64encode(b).rstrip(b"=").decode()
def openssl(*a, data=None): return subprocess.run(["openssl", *a], input=data, capture_output=True, check=True).stdout


class RsaKey:
    def __init__(self, id):
        self.id = id
        self.path = tempfile.mktemp(suffix=".key")
        openssl("genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", self.path)
        n = int(openssl("rsa", "-in", self.path, "-noout", "-modulus").decode().strip().split("=")[1], 16)
        self.jwk = {"kty": "RSA", "use": "sig", "alg": "RS256", "kid": id, "n": b64(n.to_bytes(256, "big")), "e": "AQAB"}
        self.pem = openssl("pkey", "-in", self.path, "-pubout").decode()

    def signed(self, claims, id=None, algorithm="RS256"):
        head = {"alg": algorithm, "typ": "JWT"}
        if id != "": head["kid"] = id or self.id
        text = b64(json.dumps(head).encode()) + "." + b64(json.dumps(claims).encode())
        return text + "." + b64(openssl("dgst", "-sha256", "-sign", self.path, data=text.encode()))


class SecretKey:
    def __init__(self, id, secret=b"rabbit_signing_key"):
        self.id, self.secret = id, secret
        self.jwk = {"kty": "oct", "alg": "HS256", "kid": id, "k": b64(secret)}

    def signed(self, claims, id=None):
        text = b64(json.dumps({"alg": "HS256", "kid": id or self.id}).encode()) + "." + b64(json.dumps(claims).encode())
        return text + "." + b64(hmac.new(self.secret, text.encode(), hashlib.sha256).digest())


class IdentityProvider(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128
    allow_reuse_address = True

    def __init__(self, cert, key, port=0, audience="rabbitmq", delay=0.0):
        super().__init__(("127.0.0.1", port), Handler)
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.load_cert_chain(cert, key)
        self.audience, self.delay = audience, delay
        self.key = RsaKey("key-1")
        self.keys = [self.key]
        self.asked, self.moved, self.statuses, self.changes, self.codes = [], {}, {}, {}, {}
        self.secret = "s3cret"
        self.scope = "rabbitmq.tag:administrator rabbitmq.read:*/* rabbitmq.write:*/* rabbitmq.configure:*/*"
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def __enter__(self): return self
    def __exit__(self, *x): self.stop()

    def stop(self):
        self.shutdown()
        self.server_close()

    # (the handshake in the thread of its own that a request gets)
    def finish_request(self, request, address):
        super().finish_request(self.context.wrap_socket(request, server_side=True), address)

    def handle_error(self, *a): pass
    def base(self): return "https://localhost:%d" % self.server_port
    def count(self, path): return len([p for m, p, f in list(self.asked) if p == path])

    def claims(self, scope="rabbitmq.read:*/* rabbitmq.write:*/* rabbitmq.configure:*/*", seconds=600, **more):
        c = {"iss": self.base(), "aud": self.audience, "sub": "ann", "exp": int(time.time() + seconds), "scope": scope}
        c.update(more)
        return {k: v for k, v in c.items() if v is not None}

    def token(self, *a, key=None, id=None, **more): return (key or self.key).signed(self.claims(*a, **more), id)

    def metadata(self):
        b = self.base()
        m = {"issuer": b, "jwks_uri": b + "/keys", "token_endpoint": b + "/token", "authorization_endpoint": b + "/authorize",
            "end_session_endpoint": b + "/logout", "response_types_supported": ["code"], "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"], "code_challenge_methods_supported": ["S256"]}
        m.update(self.changes)
        return {k: v for k, v in m.items() if v is not None}


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def reply(self, status, body=b"", kind="application/json", **headers):
        self.send_response(status)
        if body: self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        for k, v in headers.items(): self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self): self.answer(None)
    def do_POST(self): self.answer(self.rfile.read(int(self.headers["Content-Length"])).decode())

    def answer(self, body):
        s = self.server
        path, _, query = self.path.partition("?")
        fields = dict(urllib.parse.parse_qsl(query if body is None else body, keep_blank_values=True))
        s.asked.append((self.command, path, fields))
        if s.delay: time.sleep(s.delay)
        if path in s.moved: return self.reply(s.moved[path][0], Location=s.moved[path][1])
        if path in s.statuses: return self.reply(s.statuses[path][0], s.statuses[path][1])
        if path.startswith("/moved"): path = path[6:]
        if path == "/.well-known/openid-configuration": return self.reply(200, json.dumps(s.metadata()).encode())
        if path == "/keys": return self.reply(200, json.dumps({"keys": [k.jwk for k in s.keys]}).encode())
        if path == "/authorize":
            # (whoever comes is let in)
            code = b64(os.urandom(12))
            s.codes[code] = fields
            to = fields["redirect_uri"] + "?" + urllib.parse.urlencode({"code": code, "state": fields["state"]})
            return self.reply(302, Location=to)
        if path == "/logout": return self.reply(200, b"<html><body>signed out</body></html>", "text/html")
        if path == "/token" and body is not None:
            if fields.get("client_secret", s.secret) != s.secret: return self.reply(401, b'{"error":"invalid_client"}')
            if fields["grant_type"] == "authorization_code":
                asked = s.codes.pop(fields.get("code"), None)
                if asked is None: return self.reply(400, b'{"error":"invalid_grant"}')
                if "code_challenge" in asked and b64(hashlib.sha256(fields["code_verifier"].encode()).digest()) != asked["code_challenge"]:
                    return self.reply(400, b'{"error":"invalid_grant"}')
            t = s.token(s.scope, seconds=600)
            i = s.key.signed({"iss": s.base(), "aud": fields.get("client_id"), "sub": "ann", "exp": int(time.time()) + 600, "iat": int(time.time())})
            return self.reply(200, json.dumps({"access_token": t, "id_token": i, "token_type": "bearer", "expires_in": 600,
                "refresh_token": "r", "scope": s.scope}).encode())
        self.reply(404)
