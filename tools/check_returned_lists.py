#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds where a function leaves a list or dict behind: it returns the variable in one place, and something else in another.

Natively, Loup 1.36.1 then never releases what is in the variable (about 72 bytes, and what is in it). Give the variable the other
value and return it there, too (`out = [x]; return out;`), or return before it is made.

The same becomes of every list, dict or `bytes` that a method of an interface returns, so there are to be no such methods: return an
object with it (`SomeBytes` of rabbit_common/lent.loup), or an optional. And of what `toBytes()` gives where a function returns it:
`bytesOfView(v)` of rabbit_binary_parser.loup does without it.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"


def functions(lines):
    """(line number, lines) of each; it ends with a brace as far in as it began."""
    i = 0
    while i < len(lines):
        m = re.match(r"( *)(?:pub )?(?:safe |async |modifier |wrapping )*func \w+", lines[i])
        if m and "}" not in lines[i][m.end():]:
            j = i + 1
            while j < len(lines) and not re.match(m[1] + r"\}", lines[j]): j += 1
            yield i, lines[i:j]
            i = j
        i += 1


def main():
    found = 0
    for f in sorted(ROOT.rglob("*.loup")):
        within = ""
        for n, l in enumerate(f.read_text().splitlines()):
            m = re.match(r"(?:pub )?interface (\w+)", l)
            if m: within = m[1]
            elif l == "}": within = ""
            elif re.search(r"\breturn [^;]*\.toBytes\(\);", l) and "Some(" not in l:
                print("%s:%d: what it returns is never released: %s" % (f.relative_to(ROOT.parent), n + 1, l.strip()))
                found += 1
            elif within and re.search(r"\): (?:list\[|dict\[|bytes\b)[^?]*;", l):
                print("%s:%d: what this method of %s returns is never released: %s" % (f.relative_to(ROOT.parent), n + 1, within, l.strip()))
                found += 1
        for at, body in functions(f.read_text().splitlines()):
            head = " ".join(body[:4]).split("{")[0]
            if not re.search(r"\): (?:Task\[)?(?:list|dict)\[", head): continue
            text = "\n".join(body)
            returned = set(re.findall(r"\breturn (\w+);", text))
            held = {}
            for n, l in enumerate(body[1:], 1):
                deep = len(l) - len(l.lstrip())
                if l.strip(): held = {k: d for k, d in held.items() if d <= deep}
                here = dict(held)
                for m in re.finditer(r"\b(?:let|var) (\w+)(?::| =)|\breturn ([^;]*)(;?)", l):
                    if m[1]:
                        if m[1] in returned:
                            here[m[1]] = deep
                            if l.count("{", 0, m.start()) == l.count("}", 0, m.start()): held[m[1]] = deep
                    else:
                        left = [k for k in here if k != m[2]]
                        if left:
                            print("%s:%d: %s is never released by: %s" % (f.relative_to(ROOT.parent), at + n + 1, ", ".join(left), l.strip()))
                            found += 1
    print("%d found" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
