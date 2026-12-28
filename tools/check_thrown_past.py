#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `self._open(x.name)`: a text, list or object that is a field, given as it is to a function that may throw.

Natively, Loup 1.36.1 holds such a text for the time of the call, and forgets to let go of it when an exception ends the call: 64
bytes and more for each. Give it a name first: `let name = x.name;`. (So it is with a field of `self`,
which shows only when `self` goes: a connection's key stays behind. What is made for the call does no harm.)

    tools/check_thrown_past.py     in the modules that clients' mistakes lead to
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
WATCHED = ["rabbit/rabbit_channel.loup", "rabbit/rabbit_reader.loup", "rabbit/rabbit_vhost.loup", "rabbit/rabbit_access_control.loup",
           "rabbit/amqqueue.loup", "rabbit/rabbit_amqqueue.loup", "rabbitmq_stomp/rabbit_stomp_processor.loup",
           "rabbitmq_mqtt/rabbit_mqtt_processor.loup"]
FUNC = re.compile(r"^( *)(?:pub )?(?:static )?(?:(?:safe|async|modifier) )*func (\w+)\(", re.M)
# Those of lists, dicts and texts.
BUILT_IN = {"get", "remove", "contains", "push", "length", "clear", "join", "split", "put", "add", "handle"}
# Of these, those that are given on are numbers.
NUMBERS = {"confirming", "exclusive", "id", "what"}
CALL = re.compile(r"\b(\w+)\(")


def code(text):
    """Without comments and what is in quotes, everything in its place."""
    out = re.sub(r'"(\\.|[^"\\\n])*"', lambda m: '"' + "_" * (len(m[0]) - 2) + '"', text)
    return re.sub(r"#[^\n]*", lambda m: " " * len(m[0]), out)


def bodies(text):
    heads = list(FUNC.finditer(text))
    for i, h in enumerate(heads):
        yield h[2], h.start(), heads[i + 1].start() if i + 1 < len(heads) else len(text)


def arguments(text, at):
    """Those of the call whose bracket is before `at`."""
    depth, start = 0, at
    for i in range(at, len(text)):
        c = text[i]
        if c in "([{": depth += 1
        elif c in ")]}":
            if depth == 0:
                yield text[start:i].strip()
                return
            depth -= 1
        elif c == "," and depth == 0:
            yield text[start:i].strip()
            start = i + 1


def isLost(x, fields):
    return re.fullmatch(r"\w+(\.\w+)+!?", x) and x.rstrip("!").split(".")[-1] in fields


def main():
    texts = {str(f.relative_to(ROOT)): code(f.read_text()) for f in sorted(ROOT.rglob("*.loup"))}
    fields = set()
    for t in texts.values(): fields |= set(re.findall(r"^    (?:pub )?(?:let|var) (\w+): (?!int\b|bool\b|float\b|uint)", t, re.M))
    fields -= NUMBERS
    # what throws, by name only: itself, or something that it calls outside of any `try`
    throws, calls = set(), {}
    for t in [texts[f] for f in WATCHED]:
        for name, a, b in bodies(t):
            body = t[a:b]
            if re.search(r"\bthrow\b", body): throws.add(name)
            if "try {" not in body: calls.setdefault(name, set()).update(CALL.findall(body[body.index("(") + 1:]))
    throws -= BUILT_IN
    more = True
    while more:
        new = {n for n, c in calls.items() if n not in throws | BUILT_IN and c & throws}
        more = bool(new)
        throws |= new
    found = 0
    for f in WATCHED:
        t = texts[f]
        lines = (ROOT / f).read_text().split("\n")
        for m in CALL.finditer(t):
            if m[1] not in throws or re.search(r"func $", t[:m.start()][-6:]): continue
            bad = [x for x in arguments(t, m.end()) if isLost(x, fields)]
            if not bad: continue
            n = t.count("\n", 0, m.start())
            print("source/%s:%d: %s: %s" % (f, n + 1, ", ".join(bad), lines[n].strip()[:110]))
            found += 1
    print("%d found" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
