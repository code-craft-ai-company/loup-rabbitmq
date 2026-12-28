#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds `let a = made().text;`, `return made().text;`, `all.push(made().text)` and `for (x in made().items)`: a text, list, dict or
bytes taken out of an object that nobody else has.

Natively, Loup 1.36.1 then never releases the object. Give it a name first: `let m = made(); let a = m.text;`. Where the field is an
argument of a call, or part of a longer text, nothing is lost. It does no harm if
the object belongs to someone, so functions that only return fields are left out. `--all` shows them, too.
"""
import collections
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
FUNC = re.compile(r"^( *)(?:pub )?(?:static )?(?:safe |async |modifier |wrapping )*func (\w+)\(", re.M)


def closing(t, i):
    """Where the bracket that opens at `i` is closed."""
    depth, quoted = 0, False
    while i < len(t):
        c = t[i]
        if quoted:
            if c == "\\": i += 1
            elif c == '"': quoted = False
        elif c == '"': quoted = True
        elif c in "([{": depth += 1
        elif c in ")]}":
            depth -= 1
            if depth == 0: return i
        i += 1
    return len(t)


def main():
    texts = {f: re.sub(r"^[ \t]*#.*$", "", f.read_text(), flags=re.M) for f in sorted(ROOT.rglob("*.loup"))}
    fields = collections.defaultdict(dict)  # class -> field -> type
    makes = collections.defaultdict(set)    # function -> classes it returns
    held = collections.defaultdict(list)    # function -> whether each of that name only returns what someone has
    for t in texts.values():
        for m in re.finditer(r"^(?:pub )?(?:sealed )?class (\w+)[^{]*\{", t, re.M):
            end = closing(t, m.end() - 1)
            for f in re.finditer(r"^    (?:pub )?(?:let|var) (\w+): ([^=;]+);", t[m.end():end], re.M): fields[m[1]][f[1]] = f[2]
            makes[m[1]].add(m[1])
            held[m[1]].append(False)
        for m in FUNC.finditer(t):
            end = closing(t, m.end() - 1)
            r = re.match(r"\): ([\w.]+)\s*(\{|;)", t[end:])
            if not r: continue
            makes[m[2]].add(r[1])
            if r[2] == "{":
                at = end + r.end() - 1
                back = re.findall(r"\breturn ([^;]*);", t[at:closing(t, at)])
                held[m[2]].append(bool(back) and all(re.fullmatch(r"(self\.)?\w+(\.\w+)*!?|self\.\w+(\.\w+)*\[[\w.]+\]", b) and "." in b for b in back))
    def kinds(classes, path):
        for name in path[:-1]: classes = {re.sub(r"\?$", "", fields[c][name]) for c in classes if name in fields[c]}
        return {fields[c][path[-1]] for c in classes if path[-1] in fields[c]}
    found = 0
    for f, t in texts.items():
        for m in re.finditer(r"\)((?:\.\w+)+)(?=;|\) \{|\);)", t):
            # back to the call's name, and through what it is called on
            depth, i = 0, m.start()
            while i >= 0:
                if t[i] == ")": depth += 1
                elif t[i] == "(":
                    depth -= 1
                    if depth == 0: break
                i -= 1
            n = re.search(r"(\w+)$", t[max(0, i - 80):i])
            if not n: continue
            i = i - len(n[1])
            while i > 0 and (t[i - 1] in ".!" or t[i - 1].isalnum() or t[i - 1] in "_)"):
                if t[i - 1] != ")": i -= 1; continue
                depth = 0
                while i > 0:
                    i -= 1
                    if t[i] == ")": depth += 1
                    elif t[i] == "(":
                        depth -= 1
                        if depth == 0: break
            before = t[max(0, i - 150):i]
            if not re.search(r"((let|var) \w+(: [^=;]+)? = |\bin |\breturn |[;{}\n)] *[\w.\[\]]+ = |\.push\()$", before): continue
            if not any(re.match(r"list\[|dict\[|string$|bytes$", k) for k in kinds(makes[n[1]], m[1][1:].split("."))): continue
            if all(held[n[1]]) and held[n[1]] and "--all" not in sys.argv: continue
            start = t.rfind("\n", 0, i) + 1
            print("%s:%d: %s" % (f.relative_to(ROOT.parent), t.count("\n", 0, m.start()) + 1, " ".join(t[start:m.end() + 1].split())[:150]))
            found += 1
    print("%d found" % found)
    return found > 0


if __name__ == "__main__": sys.exit(main())
