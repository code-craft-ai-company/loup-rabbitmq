#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `let u = users.get(n)!;` with `u.permissions.keys()` after it: the keys or values of a dict in an object out of an option.

Natively, Loup 1.36.1 never releases the list of them (73 bytes). Take the option apart with `match`, or give the object to a function
that returns the list.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"


def main():
    found = 0
    for f in sorted(ROOT.rglob("*.loup")):
        taken = set()
        for n, line in enumerate(f.read_text().split("\n"), 1):
            bare = re.sub(r'"(\\.|[^"\\])*"', '""', line).split("#")[0]
            if re.search(r"\bfunc \w+\(", bare): taken = set()
            taken |= set(re.findall(r"\blet (\w+)(?:: \w+)? = [^;]*!;", bare))
            for name in re.findall(r"\b(\w+)(?:\.\w+)+\.(?:keys|values)\(\)", bare):
                if name in taken:
                    print("%s:%d: %s" % (f.relative_to(ROOT.parent), n, line.strip()[:150]))
                    found += 1
    print("%d found" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
