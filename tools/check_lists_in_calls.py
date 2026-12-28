#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `let rows = withText(rowsOf(v), "name", name);`: a list or dict that is made right where it is given to a call, whose result is
an object, a list or a text and gets a name, is returned or is gone through.

Natively, Loup 1.36.1 never releases such a list, nor what is in it (one of ten policies: 53 KB for each request). Give it a name first.
(The same goes for the pairs in `for (x in [("a", 1), ("b", 2)])`, 73 bytes each, which it finds as well.)
Constructors do no harm, nor do calls that give back nothing, a number or a bool, nor lists of nothing but literals.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
SMALL = {"void", "int", "bool", "float", "int64", "uint64", "uint32", "int32", "uint8", "char", ""}
WORDS = {"if", "while", "for", "match", "return", "Some", "Ok", "Err", "func", "catch", "constructor", "super", "throw", "in", "and", "or", "not"}


def bared(text):
    """The text with nothing in its strings and no comments, each character where it was."""
    out = []
    for line in text.split("\n"):
        line = re.sub(r'"(\\.|[^"\\])*"', lambda m: '"' + "_" * (len(m[0]) - 2) + '"', line)
        i = line.find("#")
        out.append(line if i < 0 else line[:i] + " " * (len(line) - i))
    return "\n".join(out)


def closing(t, i):
    """Where the bracket that opens at `i` closes."""
    depth = 0
    for j in range(i, len(t)):
        if t[j] in "([{": depth += 1
        elif t[j] in ")]}":
            depth -= 1
            if depth == 0: return j
    return len(t) - 1


def parts(t):
    out, depth, was = [], 0, 0
    for i, c in enumerate(t):
        if c in "([{": depth += 1
        elif c in ")]}": depth -= 1
        elif c == "," and depth == 0:
            out.append((was, t[was:i]))
            was = i + 1
    out.append((was, t[was:]))
    return out


def main():
    texts = {f: bared(f.read_text()) for f in sorted(ROOT.rglob("*.loup"))}
    results = {"split": {"list"}, "keys": {"list"}, "values": {"list"}}
    for t in texts.values():
        for m in re.finditer(r"\bfunc (\w+)\(", t):
            r = re.match(r"\)\s*:\s*([\w.]+)", t[closing(t, m.end() - 1):])
            results.setdefault(m[1], set()).add(r[1] if r else "void")
    makes = lambda n: results.get(n, set()) & {"list", "dict"}
    found = 0
    for f, t in texts.items():
        for m in re.finditer(r"\bin \[\(", t):
            print("%s:%d: a list of pairs" % (f.relative_to(ROOT.parent), t.count("\n", 0, m.start()) + 1))
            found += 1
        for m in re.finditer(r"\b([a-z_]\w*)\(", t):
            name = m[1]
            if name in WORDS or re.search(r"\bfunc $", t[:m.start()][-8:]) or not (results.get(name, set()) - SMALL): continue
            end = closing(t, m.end() - 1)
            # what is done with the result: a call that takes a part of it, or another call around it, does no harm
            if re.match(r"\)\s*(\.\w+\(|\[|==|!=)", t[end:]): continue
            before = t[max(0, m.start() - 200):m.start()]
            before = re.sub(r"(\w+!?(\(\w*\))?\.)+$", "", before)
            if not re.search(r"(=|\breturn|\bin \[?|\bin|Some\(|Ok\(|\bmatch)\s*$", before) or re.search(r"[=!<>]=\s*$", before): continue
            for at, a in parts(t[m.end():end]):
                a0 = a.strip()
                call = re.match(r"((?:\w+!?\.)*)(\w+)\(", a0)
                isMade = call and makes(call[2]) and closing(a0, call.end() - 1) == len(a0) - 1
                isLiteral = a0[:1] in ("[", "{") and re.sub(r'"_*"|[\s,\[\]{}:\d.-]|\b[A-Z][A-Z_0-9]+\b', "", a0) != ""
                if isMade or isLiteral:
                    n = t[:m.end() + at].count("\n") + 1
                    print("%s:%d: %s" % (f.relative_to(ROOT.parent), n, f.read_text().split("\n")[n - 1].strip()[:150]))
                    found += 1
    print("%d lists made where they are given" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
