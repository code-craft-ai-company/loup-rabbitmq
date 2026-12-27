#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Finds classes with more fields than MOST. In a program built with Loup 1.36.1 every object is as large as one of the class with the
most fields (8 bytes for each), so one wide class makes all messages in all queues larger. Put some fields into a class of their own."""
import glob, os, re, sys

MOST = 34
os.chdir(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
found, widest = 0, (0, "")
for path in sorted(glob.glob("source/**/*.loup", recursive=True)):
    name, fields, many = "", 0, []
    for line in open(path):
        begun = re.match(r"(?:pub )?class (\w+)", line)
        if begun: name, fields = begun[1], 0
        elif line.startswith("}") and name:
            widest = max(widest, (fields, name))
            if fields > MOST:
                print("%s: %s has %d fields" % (path, name, fields))
                found += 1
            name = ""
        elif name and re.match(r"    (pub )?(var|let) \w+\s*:", line): fields += 1
print("%d found; the widest is %s with %d" % (found, widest[1], widest[0]))
sys.exit(found > 0)
