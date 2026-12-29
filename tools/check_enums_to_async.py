#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds enums given to async functions: `await connectTo(Endpoint.Tcp(address))`, and async functions of our own that take one.

Natively, Loup 1.36.2 never releases such an enum nor the object in it (256 bytes for each connection). Out of a list it does:
`let l = [e]; await use(l[0]);`, as `reach` in source/rabbit/socket_options.loup has it."""
import pathlib
import re
import sys

files = {f: f.read_text() for f in sorted(pathlib.Path(__file__).resolve().parent.parent.glob("source/**/*.loup"))}
enums = {"Endpoint"}
for text in files.values():
    enums |= set(re.findall(r"^(?:pub )?enum (\w+)", text, re.M))
names = "|".join(sorted(enums))
bad = 0
for f, text in files.items():
    found = list(re.finditer(r"\b(?:await|spawn) [\w.]+\([^;{]*?\b(?:%s)\.\w+\(" % names, text))
    found += [m for m in re.finditer(r"async func \w+\(([^)]*)\)", text) if re.search(r": (?:%s)\b" % names, m[1])]
    for m in found:
        bad += 1
        print("%s:%d: %s" % (f, text.count("\n", 0, m.start()) + 1, m[0].split("\n")[0]))
print("%d enums given to async functions" % bad)
sys.exit(1 if bad else 0)
