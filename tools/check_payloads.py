#!/usr/bin/env python3
"""Lists the methods of interfaces that take or give a class which is also what an enum case holds. Natively, one such method makes Loup
1.36.1 never release the objects of that class, wherever in the program they are. Pass their parts, or an object that holds them.

    tools/check_payloads.py"""
import pathlib, re, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
held, methods = {}, []
for p in sorted(ROOT.rglob("*.loup")):
    text = p.read_text()
    for m in re.finditer(r"^(?:pub )?enum (\w+)[^{]*\{(.*?)^\}", text, re.M | re.S):
        for name in re.findall(r"\b([A-Z]\w+)\b", " ".join(re.findall(r"\((.*?)\)", m.group(2)))):
            held.setdefault(name, m.group(1))
    for m in re.finditer(r"^(?:pub )?interface (\w+)[^{]*\{(.*?)^\}", text, re.M | re.S):
        for f in re.finditer(r"func (\w+)\((.*?)\)\s*:\s*([^;{]+)", m.group(2), re.S):
            methods.append((p.relative_to(ROOT), m.group(1), f.group(1), set(re.findall(r"\b[A-Z]\w+", f.group(2) + " " + f.group(3)))))
bad = 0
for path, of, name, types in methods:
    for t in sorted(types & held.keys()):
        bad += 1
        print("%s: %s.%s: %s is held by enum %s" % (path, of, name, t, held[t]))
print("%d found" % bad)
sys.exit(1 if bad else 0)
