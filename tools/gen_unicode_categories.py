#!/usr/bin/env python3
"""Writes source/loup_pcre/unicode_categories.loup: which characters are letters, digits and so on, from Python's Unicode data.

Usage: tools/gen_unicode_categories.py    (the result depends on the Unicode version of the Python that runs it)
"""
import os
import unicodedata

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz"


def base36(n):
    out = ""
    while True:
        out = DIGITS[n % 36] + out
        n //= 36
        if n == 0:
            return out


ranges = {}
for code in range(0x110000):
    name = unicodedata.category(chr(code))
    if name == "Cn":
        continue
    all_ = ranges.setdefault(name, [])
    if all_ and all_[-1][1] == code - 1:
        all_[-1][1] = code
    else:
        all_.append([code, code])

out = ["@mode(host.dual)",
       "# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was",
       "# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.",
       "# Written by tools/gen_unicode_categories.py from Unicode %s. Do not edit." % unicodedata.unidata_version, "",
       "# The characters of each general category: how far each range is from the end of the one before, and how many more than one",
       "# are in it, in base 36.", ""]
names = sorted(ranges)
for name in names:
    words, last = [], 0
    for a, b in ranges[name]:
        words.append(base36(a - last) + (":" + base36(b - a) if b > a else ""))
        last = b
    text = " ".join(words)
    parts = [text[i:i + 110] for i in range(0, len(text), 110)]
    out.append("const RANGES_%s: string = \"%s\"" % (name.upper(), parts[0]) + ("" if len(parts) > 1 else ";"))
    for i, p in enumerate(parts[1:]):
        out.append("    + \"%s\"" % p + (";" if i == len(parts) - 2 else ""))
out.append("")
out.append("pub const CATEGORIES: list[string] = [%s];" % ", ".join('"%s"' % n for n in names))
out.append("## \"\" for one that is not known.")
out.append("pub func categoryRanges(name: string): string {")
for name in names:
    out.append("    if (name == \"%s\") { return RANGES_%s; }" % (name, name.upper()))
out += ["    return \"\";", "}", ""]
with open(os.path.join(HERE, "source/loup_pcre/unicode_categories.loup"), "w") as f:
    f.write("\n".join(out))
