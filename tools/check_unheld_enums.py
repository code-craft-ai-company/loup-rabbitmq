#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `let m = decodeAmqpMethod(id, r);` and `c.handle(AmqpMethod.BasicAck(a))`: an enum's value with an object in it that only a
variable or an argument holds.

Natively, Loup 1.36.1 never releases the object when an exception passes meanwhile, nor when it is caught in the same function.
Put the value into an object's field at once (`HeldMethod`, `justMethod`); the object is released as it should be.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
# Nothing is thrown there as long as the value is held.
CALM = {"rabbit/rabbit_direct.loup", "amqp_client/amqp_connection.loup"}


def main():
    texts = {f: f.read_text() for f in sorted(ROOT.rglob("*.loup"))}
    enums, makers = set(), set()
    for t in texts.values():
        for m in re.finditer(r"^(?:pub )?enum (\w+)[^{]*\{(.*?)\n?\}", t, re.M | re.S):
            if "(" in m[2]: enums.add(m[1])
    names = "|".join(sorted(enums)) or "-"
    for t in texts.values():
        makers |= {m[1] for m in re.finditer(r"func (\w+)\([^{;]*?\): (?:Task\[)?(?:%s)\b" % names, t)}
    value = r"(?:await )?(?:[\w.]+\.)?(?:(?:%s)\.\w+\(|(?:%s)\()" % (names, "|".join(sorted(makers)) or "-")
    found = 0
    for f, t in texts.items():
        if str(f.relative_to(ROOT)) in CALM: continue
        for n, line in enumerate(t.split("\n"), 1):
            bare = re.sub(r'"(\\.|[^"\\])*"', '""', line).split("#")[0]
            held = re.search(r"\b(?:let|var) \w+(?:: \w+)? = " + value, bare)
            # (an argument of a class is held by its object)
            for m in re.finditer(r"\b(\w+)\((?:[^()]*, )?" + value, bare):
                if m[1] != "justMethod" and not m[1][0].isupper(): held = True
            if held:
                print("%s:%d: %s" % (f.relative_to(ROOT.parent), n, line.strip()[:150]))
                found += 1
    print("%d found" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
