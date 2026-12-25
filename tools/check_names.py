#!/usr/bin/env python3
"""Loup 1.36.1 loses track, in native code, of which function a call means when several modules have one of that name: the
result leaks where it is given straight to another call. So no two top-level functions share a name if one of them returns
something that takes memory. Classes of one name are freed as if they were the same, so no two share one at all, whether
they are public or not. It also mixes up the program with the modules of the standard library whose ids the program has grown
into (source/rabbit_common/numbers.loup), so those are not to be imported: python3 tools/check_names.py"""
import os, re, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
found, classes = {}, {}
# (the program's ids start at 5,000,000; these modules' at 7, 8, 9 and 10 million; the next one is system.regex, at 11)
GROWN_INTO = r"^(?:from|import) (system\.(?:text|env|collections|json))\b"
met = []
for d, _, files in os.walk(os.path.join(ROOT, "source")):
    for f in sorted(files):
        if f.endswith(".loup"):
            text = open(os.path.join(d, f), encoding="utf-8").read()
            for m in re.finditer(r"^(?:pub )?(?:safe )?(?:async )?func (\w+)\(([^{]*?)\)\s*:\s*([^{]+?)\s*\{", text, re.M):
                found.setdefault(m.group(1), {}).setdefault(re.sub(r"\s+", "", m.group(3)), []).append(f)
            met += ["%s imports %s" % (f, m) for m in re.findall(GROWN_INTO, text, re.M)]
            for m in re.finditer(r"^(?:pub )?(?:unique )?(?:class|interface|enum|struct) (\w+)", text, re.M):
                classes.setdefault(m.group(1), []).append(f)
SMALL = {"int", "bool", "void", "float"}
bad = {n: r for n, r in found.items() if sum(map(len, r.values())) > 1 and not set(r) <= SMALL and n != "main"}
for n, r in sorted(bad.items()):
    print("%s: %s" % (n, "; ".join("%s in %s" % (t, ", ".join(fs)) for t, fs in sorted(r.items()))))
print(len(found), "names of functions,", len(bad), "of them used twice")
twice = {n: fs for n, fs in classes.items() if len(fs) > 1}
for n, fs in sorted(twice.items()):
    print("class %s: %s" % (n, ", ".join(fs)))
print(len(classes), "names of classes,", len(twice), "of them used twice")
for m in met:
    print(m + ", which this program must not load")
sys.exit(1 if bad or twice or met else 0)
