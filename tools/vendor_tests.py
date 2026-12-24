#!/usr/bin/env python3
"""Vendor RabbitMQ's own test suites (deps/*/test) into tests/upstream/, verbatim, with a hash manifest.

    python3 -I tools/vendor_tests.py            copy from third_party/rabbitmq-4.4.2 and write MANIFEST
    python3 -I tools/vendor_tests.py --check    verify tests/upstream against MANIFEST (exit 1 on drift)

Files that hold a private key (TLS fixtures) are not copied into this public repository; MANIFEST lists them as
`omitted`, and tools/fetch-upstream.sh gets them with the rest of the reference tree.
"""
import hashlib
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
UPSTREAM = ROOT / "third_party" / "rabbitmq-4.4.2"
DEST = ROOT / "tests" / "upstream"
MANIFEST = DEST / "MANIFEST"
HEAD = "# RabbitMQ 4.4.2 test suites, vendored verbatim by tools/vendor_tests.py. Do not edit."


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def vendor():
    if (DEST / "deps").exists():
        shutil.rmtree(DEST / "deps")
    lines = [HEAD]
    for path in sorted((UPSTREAM / "deps").glob("*/test/**/*")):
        if not path.is_file() or path.is_symlink():
            continue
        rel = path.relative_to(UPSTREAM)
        if b"PRIVATE KEY-----" in path.read_bytes():
            lines.append("omitted  {}".format(rel))
            continue
        out = DEST / rel
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(path, out)
        lines.append("{}  {}".format(digest(path), rel))
    MANIFEST.write_text("\n".join(lines) + "\n")
    print("{} files listed".format(len(lines) - 1))


def check():
    want = {}
    for line in MANIFEST.read_text().splitlines()[1:]:
        value, name = line.split("  ", 1)
        if value != "omitted":
            want[name] = value
    have = {str(p.relative_to(DEST)): digest(p) for p in (DEST / "deps").rglob("*") if p.is_file()}
    bad = sorted(n for n in set(want) | set(have) if want.get(n) != have.get(n))
    for name in bad:
        print("drift: " + name)
    print("{} files, {} differ".format(len(want), len(bad)))
    return 1 if bad else 0


sys.exit(check() if "--check" in sys.argv[1:] else vendor())
