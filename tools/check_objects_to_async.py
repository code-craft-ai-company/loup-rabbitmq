#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `await serve(Protocol(x))` and `spawn serve(protocolFor(x))`: objects made where they are given to an async function that takes
them as an interface.

Natively, Loup 1.36.2 never releases such an object, nor what it refers to. Give it a name first: `let p = Protocol(x);`.

    tools/check_objects_to_async.py
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"

def code(text):
    """Without comments and what is in quotes, everything in its place."""
    out = re.sub(r'"(\\.|[^"\\\n])*"', lambda m: '"' + "_" * (len(m[0]) - 2) + '"', text)
    return re.sub(r"#[^\n]*", lambda m: " " * len(m[0]), out)


def inside(text, at):
    """What is in the brackets that open before `at`."""
    depth = 1
    for i in range(at, len(text)):
        if text[i] in "([{": depth += 1
        elif text[i] in ")]}":
            depth -= 1
            if depth == 0: return text[at:i]
    return ""


def parts(text):
    """What the commas divide."""
    depth, start, out = 0, 0, []
    for i, c in enumerate(text):
        if c in "([{": depth += 1
        elif c in ")]}": depth -= 1
        elif c == "," and depth == 0:
            out.append(text[start:i].strip())
            start = i + 1
    return out + [text[start:].strip()]


def main():
    files = {f: code(f.read_text(encoding="utf-8")) for f in sorted(ROOT.rglob("*.loup"))}
    interfaces, takes = set(), {}
    for text in files.values(): interfaces |= set(re.findall(r"\binterface (\w+)", text))
    for text in files.values():
        for m in re.finditer(r"\basync func (\w+)\(", text):
            takes[m[1]] = [p.split(":")[-1].strip().rstrip("?") in interfaces for p in parts(inside(text, m.end()))]
    found = 0
    for f, text in files.items():
        for m in re.finditer(r"\b(?:await|spawn) (?:\w+\.)*(\w+)\(", text):
            if m[1] not in takes: continue
            for isInterface, a in zip(takes[m[1]], parts(inside(text, m.end()))):
                if isInterface and re.match(r"[\w.]+\(", a):
                    found += 1
                    print("%s:%d: %s(... %s ...)" % (f.relative_to(ROOT.parent), text.count("\n", 0, m.start()) + 1, m[1], a[:60]))
    print("%d found" % found)
    sys.exit(found > 0)


if __name__ == "__main__": main()
