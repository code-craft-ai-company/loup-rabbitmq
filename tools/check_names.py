#!/usr/bin/env python3
"""Loup 1.36.1 loses track, in native code, of which function a call means when several modules have one of that name: the
result leaks where it is given straight to another call. So no two top-level functions share a name if one of them returns
something that takes memory: python3 tools/check_names.py"""
import os, re, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
found = {}
for d, _, files in os.walk(os.path.join(ROOT, "source")):
    for f in sorted(files):
        if f.endswith(".loup"):
            text = open(os.path.join(d, f), encoding="utf-8").read()
            for m in re.finditer(r"^(?:pub )?(?:safe )?(?:async )?func (\w+)\(([^{]*?)\)\s*:\s*([^{]+?)\s*\{", text, re.M):
                found.setdefault(m.group(1), {}).setdefault(re.sub(r"\s+", "", m.group(3)), []).append(f)
SMALL = {"int", "bool", "void", "float"}
bad = {n: r for n, r in found.items() if sum(map(len, r.values())) > 1 and not set(r) <= SMALL and n != "main"}
for n, r in sorted(bad.items()):
    print("%s: %s" % (n, "; ".join("%s in %s" % (t, ", ".join(fs)) for t, fs in sorted(r.items()))))
print(len(found), "names of functions,", len(bad), "of them used twice")
sys.exit(1 if bad else 0)
