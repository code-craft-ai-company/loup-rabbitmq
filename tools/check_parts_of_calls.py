#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `hostOf(name.split(":")[0])` and `let a = made()[0];`: an element taken straight out of a list or dict that a call returns.
And `word(key).unwrap_or(other)`, `a.unwrap_or(b)`: what is in an option, or something that has a name.

Natively, Loup 1.36.1 then may never release the list and what is in it, or the text (not always: it depends on what is done with
it). Give the list a name first: `let ends = name.split(":");` and then `ends[0]`; and take the option apart with `match`. Numbers
do no harm, nor does `self.name.unwrap_or("")`.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"


def main():
    found = 0
    for f in sorted(ROOT.rglob("*.loup")):
        for n, line in enumerate(f.read_text().split("\n"), 1):
            # (what stands in quotes is no code, nor is what follows a `#`)
            bare = re.sub(r'"(\\.|[^"\\])*"', lambda m: '"' + "_" * (len(m[0]) - 2) + '"', line).split("#")[0]
            taken = re.search(r"\)\.unwrap_or\((?!\d)|\.unwrap_or\((?![\d\"])", bare)
            if taken:
                print("%s:%d: %s" % (f.relative_to(ROOT.parent), n, line.strip()[:150]))
                found += 1
            for m in re.finditer(r"\)!?\[", bare):
                depth, i = 0, m.start()
                while i >= 0:
                    depth += (bare[i] == ")") - (bare[i] == "(")
                    if depth == 0: break
                    i -= 1
                if i > 0 and not re.search(r"\w$", bare[:i]): continue
                print("%s:%d: %s" % (f.relative_to(ROOT.parent), n, line.strip()[:150]))
                found += 1
    print("%d found" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
