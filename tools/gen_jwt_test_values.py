#!/usr/bin/env python3
# Writes tests/native/rabbitmq_auth_backend_oauth2/signature_test.lpscr: tokens that OpenSSL signed, with their keys as JSON and PEM.
# Usage: tools/gen_jwt_test_values.py
import base64, hashlib, hmac, os, re, subprocess, tempfile

def run(*a, data=None):
    return subprocess.run(["openssl", *a], input=data, capture_output=True, check=True).stdout
def b64(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()
def esc(t):
    return t.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
def raw(der, size):
    at = 3 if der[1] == 0x81 else 2
    out = b""
    for _ in range(2):
        n = der[at + 1]
        out += int.from_bytes(der[at + 2:at + 2 + n], "big").to_bytes(size, "big")
        at += 2 + n
    return out
def spki(d, name):
    return run("pkey", "-in", f"{d}/{name}.key", "-pubout", "-outform", "DER")

# Signing after RFC 8032, for the variants with a hash, which OpenSSL 3.0 does not have; without it, it must sign as OpenSSL does.
def edwards(seed, data, is448, hashed):
    if is448:
        p, a, d, size, c = 2**448 - 2**224 - 1, 1, -39081, 57, 2
        order = 2**446 - 13818066809895115352007386748515426880336692474882178609894547503885
        base = (224580040295924300187604334099896036246789641632564134246125461686950415467406032909029192869357953282578032075146446173674602635247710,
            298819210078481492676017930443930673437544040154080242095928241372331506189835876003536878655418784733982303233503462500531545062832660)
        def digest(x): return hashlib.shake_256(b"SigEd448" + bytes([hashed, 0]) + x).digest(114)
        h = hashlib.shake_256(seed).digest(114)
        k = bytearray(h[:57]); k[0] &= 252; k[55] |= 128; k[56] = 0
        if hashed: data = hashlib.shake_256(data).digest(64)
    else:
        p, a, size = 2**255 - 19, -1, 32
        d = -121665 * pow(121666, -1, p)
        order = 2**252 + 27742317777372353535851937790883648493
        base = (15112221349535400772501151409588531511454012693041857206046113283949847762202,
            46316835694926478169428394003475163141307993866256225615783033603165251855960)
        before = b"SigEd25519 no Ed25519 collisions\1\0" if hashed else b""
        def digest(x): return hashlib.sha512(before + x).digest()
        h = hashlib.sha512(seed).digest()
        k = bytearray(h[:32]); k[0] &= 248; k[31] = k[31] & 127 | 64
        if hashed: data = hashlib.sha512(data).digest()
    def plus(m, n):
        (x, y), (u, v) = m, n
        e = d * x * u * y * v
        return (x * v + u * y) * pow(1 + e, -1, p) % p, (y * v - a * x * u) * pow(1 - e, -1, p) % p
    def times(n, q):
        r = (0, 1)
        for bit in bin(n)[2:]:
            r = plus(r, r)
            if bit == "1": r = plus(r, q)
        return r
    def pack(q):
        b = bytearray(q[1].to_bytes(size, "little")); b[-1] |= (q[0] & 1) << 7
        return bytes(b)
    k = int.from_bytes(k, "little")
    own = pack(times(k, base))
    r = int.from_bytes(digest(h[size:] + data), "little") % order
    near = pack(times(r, base))
    return own, near + ((r + int.from_bytes(digest(near + own + data), "little") * k) % order).to_bytes(size, "little")

cases = []
with tempfile.TemporaryDirectory() as d:
    def token(alg, sign):
        t = b64(('{"alg":"%s","kid":"k"}' % alg).encode()) + "." + b64(b'{"sub":"bunny"}')
        return t + "." + b64(sign(t.encode()))
    def dgst(name, size, *opts):
        def sign(data):
            open(f"{d}/data", "wb").write(data)
            return run("dgst", f"-sha{size}", "-sign", f"{d}/{name}.key", *opts, f"{d}/data")
        return sign
    def add(what, alg, tok, jwk, pem):
        cases.append((what, alg, tok, jwk, pem))
    run("genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", f"{d}/rsa.key")
    n = int(run("rsa", "-in", f"{d}/rsa.key", "-noout", "-modulus").decode().strip().split("=")[1], 16)
    jwk = '{"kty":"RSA","n":"%s","e":"AQAB"}' % b64(n.to_bytes(256, "big"))
    pem = run("pkey", "-in", f"{d}/rsa.key", "-pubout").decode()
    for s in (256, 384, 512):
        add("rsa", f"RS{s}", token(f"RS{s}", dgst("rsa", s)), jwk, pem)
        add("rsa", f"PS{s}", token(f"PS{s}", dgst("rsa", s, "-sigopt", "rsa_padding_mode:pss", "-sigopt", "rsa_pss_saltlen:digest")), jwk, pem)
    private = open(f"{d}/rsa.key").read()
    cert = run("req", "-x509", "-new", "-key", f"{d}/rsa.key", "-subj", "/CN=x", "-days", "3650").decode()
    for name, curve, s, size, crv in (("k256", "secp256k1", 256, 32, "secp256k1"), ("p256", "P-256", 256, 32, "P-256"), ("p384", "P-384", 384, 48, "P-384"), ("p521", "P-521", 512, 66, "P-521")):
        run("genpkey", "-algorithm", "EC", "-pkeyopt", f"ec_paramgen_curve:{curve}", "-out", f"{d}/{name}.key")
        point = spki(d, name)[-2 * size:]
        jwk = '{"kty":"EC","crv":"%s","x":"%s","y":"%s"}' % (crv, b64(point[:size]), b64(point[size:]))
        g = dgst(name, s)
        alg = "ES256K" if name == "k256" else f"ES{s}"
        add(name, alg, token(alg, lambda data: raw(g(data), size)), jwk, run("pkey", "-in", f"{d}/{name}.key", "-pubout").decode())
    for name, size in ("Ed25519", 32), ("Ed448", 57):
        run("genpkey", "-algorithm", name.upper(), "-out", f"{d}/{name}.key")
        def ed(data):
            open(f"{d}/data", "wb").write(data)
            return run("pkeyutl", "-sign", "-inkey", f"{d}/{name}.key", "-rawin", "-in", f"{d}/data")
        seed, point = run("pkey", "-in", f"{d}/{name}.key", "-outform", "DER")[-size:], spki(d, name)[-size:]
        jwk = '{"kty":"OKP","crv":"%s","x":"' + b64(point) + '"}'
        for n in 1, 135, 136, 137, 300: assert edwards(seed, b"x" * n, size == 57, 0) == (point, ed(b"x" * n))
        for alg in "EdDSA", name:
            add(name, alg, token(alg, ed), jwk % name, run("pkey", "-in", f"{d}/{name}.key", "-pubout").decode())
        for alg in "EdDSA", name + "ph":
            add(name + "ph", alg, token(alg, lambda data: edwards(seed, data, size == 57, 1)[1]), jwk % (name + "ph"), "")
    secret = os.urandom(70)
    for s in (256, 384, 512):
        add("oct", f"HS{s}", token(f"HS{s}", lambda data: hmac.new(secret, data, f"sha{s}").digest()),
            '{"kty":"oct","k":"%s"}' % b64(secret), "")
    add("mac", "HS256", token("HS256", lambda data: hmac.new(b"rabbit_signing_key", data, "sha256").digest()),
        '{"kty":"MAC","value":"rabbit_signing_key"}', "")

rows = "\n".join('    "%s", "%s", "%s",\n    "%s",\n    "%s",' % tuple(esc(x) for x in c) for c in cases)
text = '''@mode(host.scripted)
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
#
# Generated by tools/gen_jwt_test_values.py: tokens that OpenSSL signed. Do not edit.

from debug.assert import (expect, expectEq);
from rabbitmq_auth_backend_oauth2.uaa_jwt_jwk import (JsonWebKey, SigningKeyError, keyOfJson, keyOfPem);
from rabbitmq_auth_backend_oauth2.uaa_jwt_jwt import (JsonWebToken, NO_KEY_ID);
from rabbitmq_auth_backend_oauth2.uaa_jwt_signature import (isSignedToken);

# Whose key, the algorithm, the token, the key as JSON, and as PEM.
const CASES: list[string] = [
%s
];
const PRIVATE: string = "%s";
const CERTIFICATE: string = "%s";

safe func test_each_with_each(): void {
    let n = CASES.length() / 5;
    for (i in 0..n) {
        let t = JsonWebToken(CASES[i * 5 + 2]);
        expect(t.isOne and t.algorithm == CASES[i * 5 + 1] and t.keyId == "k", "read: " + CASES[i * 5 + 1]);
        for (j in 0..n) {
            let what = CASES[i * 5 + 1] + " with the key of " + CASES[j * 5];
            let isGood = CASES[i * 5] == CASES[j * 5];
            expectEq(isSignedToken(t, keyOfJson(CASES[j * 5 + 3])), isGood, what);
            let pem = CASES[j * 5 + 4];
            if (pem != "") { expectEq(isSignedToken(t, keyOfPem(pem, "invalid")), isGood, what + ", PEM"); }
        }
    }
}
safe func test_other_files_with_the_key(): void {
    let t = JsonWebToken(CASES[2]);
    expect(isSignedToken(t, keyOfPem(PRIVATE, "invalid")), "its private key");
    expect(isSignedToken(t, keyOfPem(CERTIFICATE, "invalid")), "a certificate");
}
safe func test_what_was_changed(): void {
    for (i in 0..CASES.length() / 5) {
        let parts = CASES[i * 5 + 2].split(".");
        let key = keyOfJson(CASES[i * 5 + 3]);
        # {"sub":"bunnY"}
        let other = JsonWebToken(parts[0] + ".eyJzdWIiOiJidW5uWSJ9." + parts[2]);
        expect(other.isOne and not isSignedToken(other, key), "other claims: " + CASES[i * 5 + 1]);
        expect(not isSignedToken(JsonWebToken(parts[0] + "." + parts[1] + "."), key), "no signature: " + CASES[i * 5 + 1]);
        # {"alg":"none"}
        let none = JsonWebToken("eyJhbGciOiJub25lIn0." + parts[1] + ".");
        expect(none.isOne and none.keyId == NO_KEY_ID and not isSignedToken(none, key), "none: " + CASES[i * 5 + 1]);
    }
}
func why(json: string): string {
    try { let k = keyOfJson(json); } catch (SigningKeyError as e) { return e.message; }
    return "";
}
func whyNoPem(pem: string): string {
    try { let k = keyOfPem(pem, "invalid_pem_string"); } catch (SigningKeyError as e) { return e.message; }
    return "";
}
safe func test_what_is_no_key(): void {
    expectEq(why("{}"), "no_kty", "no type");
    expectEq(why("{\\"kty\\":\\"other\\"}"), "unknown_kty", "a type");
    for (k in ["oct", "RSA", "OKP", "MAC"]) { expectEq(why("{\\"kty\\":\\"" + k + "\\"}"), "{fields_missing_for_kty,<<\\"" + k + "\\">>}", k); }
    expect(why("nonsense") != "", "no JSON");
    expectEq(whyNoPem("nonsense"), "invalid_pem_string", "no PEM");
    expectEq(whyNoPem(CERTIFICATE + CERTIFICATE), "invalid_pem_string", "two in one");
}
safe func test_what_is_no_token(): void {
    for (t in ["", "a.b", "a.b.c", "not a token", "e30.e30.", "eyJhbGciOiJSUzI1NiJ9.W10.", "eyJhbGciOiJ4In0.e30."]) {
        expect(not JsonWebToken(t).isOne, "'" + t + "'");
    }
}
''' % (rows, esc(private), esc(cert))
os.makedirs(os.path.join(os.path.dirname(__file__), "../tests/native/rabbitmq_auth_backend_oauth2"), exist_ok=True)
open(os.path.join(os.path.dirname(__file__), "../tests/native/rabbitmq_auth_backend_oauth2/signature_test.lpscr"), "w").write(text)
