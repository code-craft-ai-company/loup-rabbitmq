#!/usr/bin/env python3
"""Lists the loops over a list right as a `match` gave it: `match f() { Some(all) => { for (x in all) { … } } … }`. Natively Loup never lets go
of such a list. Name it first: `let list_ = all;`.

    tools/check_looped_payloads.py"""
import pathlib, re, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
bad = 0
for p in sorted(ROOT.rglob("*.loup")):
    text = p.read_text()
    for m in re.finditer(r"\b[A-Z]\w*\(([^()]*)\) => \{", text):
        depth, at = 1, m.end()
        while depth and at < len(text):
            depth += {"{": 1, "}": -1}.get(text[at], 0)
            at += 1
        for name in re.findall(r"\w+", m.group(1)):
            for f in re.finditer(r"\bfor \([^{]* in %s(\.enumerate\(\))?\) \{" % name, text[m.end():at]):
                bad += 1
                print("%s:%d: %s" % (p.relative_to(ROOT), text.count("\n", 0, m.end() + f.start()) + 1, f.group(0)))
print("%d found" % bad)
sys.exit(1 if bad else 0)
