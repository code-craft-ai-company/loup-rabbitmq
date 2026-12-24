#!/usr/bin/env python3
"""Turns a *_test.lpscr file into a program that runs its tests: native_test_main.py <file>"""
import re
import sys

text = open(sys.argv[1], encoding="utf-8").read().replace("@mode(host.scripted)", "@mode(host.native)")
names = re.findall(r"^(?:safe )?func (test_\w+)\(\)", text, re.M)
if not names:
    sys.exit("no tests in " + sys.argv[1])
body = "".join('    println("%s");\n    try { %s(); } catch (Exception as e) {\n        println("  FAILED " + e.message);\n'
               "        failed = failed + 1;\n    }\n" % (n, n) for n in names)
print(text + "\nsafe func main(): void {\n    var failed = 0;\n" + body
      + '    if (failed > 0) { throw ValueError(failed.to_string() + " tests failed"); }\n'
      + '    println("%d ok");\n}' % len(names))
