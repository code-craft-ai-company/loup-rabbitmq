#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `all.push(x.item!)`, `all[k] = x.item!`, `self.y = x.item!` and `[x.item!]`: an optional field that is unwrapped where it is stored.

Natively, Loup 1.36.1 then never releases `x`. Give it a name first: `let i: Item = x.item!; all.push(i);`.

Also `for (e in found(x)!.items)`, `let a = found(x)!.items;` and `[found(x)!.item]`, where what `found` returned is never released:
`let f = found(x)!; for (e in f.items)`.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
FIELD = r"\w+(?:\[[^\]]*\])?(?:\.\w+(?:\[[^\]]*\])?)+!"
STORED = re.compile(r"\.push\(%s\)|(?:\]|\w\.\w+) = %s;|(?:[=(,] ?)\[(?:[^\[\]]*, )?%s[,\]]" % (FIELD, FIELD, FIELD))
OF_CALLS = re.compile(r"(?:for \(.* in |(?:let|var) \w+(?:: [^=]+)? = |return |\[|\] = |\w\.\w+ = )[\w.]+\([^()]*(?:\([^()]*\)[^()]*)*\)!\.\w+(?:\) \{|;|[,\]])")


def main():
    found = 0
    for f in sorted(ROOT.rglob("*.loup")):
        for n, l in enumerate(f.read_text().splitlines()):
            if not l.lstrip().startswith("#") and (STORED.search(l) or OF_CALLS.search(l)):
                print("%s:%d: %s" % (f.relative_to(ROOT.parent), n + 1, l.strip()[:150]))
                found += 1
    print("%d found" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
