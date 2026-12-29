#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `for ((i, x) in xs.enumerate())` where `xs` is a variable that the function assigns to.

Natively, Loup 1.36.2 never lets go of such a list. Give it a name of its own first: `let all = xs;`, and go through that.

    tools/check_enumerated_vars.py
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
FUNC = re.compile(r"^ *(?:pub )?(?:static )?(?:(?:safe|async|modifier) )*func \w+\(", re.M)


def main():
    found = 0
    for path in sorted(ROOT.rglob("*.loup")):
        text = path.read_text(encoding="utf-8")
        starts = [m.start() for m in FUNC.finditer(text)] + [len(text)]
        for a, b in zip(starts, starts[1:]):
            body = text[a:b]
            for m in re.finditer(r"\b(?<!\.)([a-z]\w*)\.enumerate\(\)", body):
                name = m[1]
                if re.search(r"\bvar %s\b" % name, body) and re.search(r"(?<!var )(?<![.\w])%s = " % name, body):
                    found += 1
                    print("%s:%d: %s" % (path.relative_to(ROOT.parent), text.count("\n", 0, a + m.start()) + 1, m[0]))
    print("%d found" % found)
    sys.exit(found > 0)


if __name__ == "__main__": main()
