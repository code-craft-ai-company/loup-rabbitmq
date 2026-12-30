#!/usr/bin/env python3
"""Writes source/loup_pcre/unicode_properties.loup: scripts, directions, what else \\p{...} knows, how characters make up clusters, and which
letters are the same in any case, from Perl's Unicode data.

Usage: tools/gen_unicode_properties.py    (the result depends on the Unicode version of the Perl that runs it)
"""
import os
import subprocess

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz"
YES_OR_NO = """ASCII ASCII_Hex_Digit Alphabetic Bidi_Control Bidi_Mirrored Case_Ignorable Cased Changes_When_Casefolded
Changes_When_Casemapped Changes_When_Lowercased Changes_When_Titlecased Changes_When_Uppercased Dash Default_Ignorable_Code_Point
Deprecated Diacritic Emoji Emoji_Component Emoji_Modifier Emoji_Modifier_Base Emoji_Presentation Extended_Pictographic Extender
Grapheme_Base Grapheme_Extend Grapheme_Link Hex_Digit IDS_Binary_Operator IDS_Trinary_Operator ID_Continue ID_Start Ideographic
Join_Control Logical_Order_Exception Lowercase Math Noncharacter_Code_Point Pattern_Syntax Pattern_White_Space
Prepended_Concatenation_Mark Quotation_Mark Radical Regional_Indicator Sentence_Terminal Soft_Dotted Terminal_Punctuation
Unified_Ideograph Uppercase Variation_Selector White_Space XID_Continue XID_Start"""
# A line for each: what it is, all its names, and its ranges.
PERL = r"""
use Unicode::UCD qw(prop_invlist prop_invmap prop_aliases prop_value_aliases);
print "version - ", Unicode::UCD::UnicodeVersion(), "\n";
for my $p (@ARGV) {
    my @l = prop_invlist($p eq "Grapheme_Link" ? "Canonical_Combining_Class=9" : $p); push @l, 0x110000 if @l % 2;
    print "is ", join(",", $p, $p eq "Grapheme_Link" ? () : prop_aliases($p)), " ", join(",", @l), "\n";
}
for my $k (["sc", "Script"], ["scx", "Script_Extensions"], ["bc", "Bidi_Class"], ["gcb", "Grapheme_Cluster_Break"]) {
    my ($from, $what) = prop_invmap($k->[1]);
    my %all;
    for my $i (0 .. $#$from) {
        my $end = $i < $#$from ? $from->[$i + 1] : 0x110000;
        last if $from->[$i] >= 0x110000;
        for my $v (ref $what->[$i] ? @{$what->[$i]} : split / /, $what->[$i]) { push @{$all{$v}}, $from->[$i], $end; }
    }
    for my $v (sort keys %all) { print "$k->[0] ", join(",", $v, prop_value_aliases($k->[1], $v)), " ", join(",", @{$all{$v}}), "\n"; }
}
my ($from, $what, $format) = prop_invmap("Simple_Case_Folding");
for my $i (0 .. $#$from) {
    next if !$what->[$i];
    for my $c ($from->[$i] .. $from->[$i + 1] - 1) { print "fold - ", join(",", $c, $what->[$i] + $c - $from->[$i]), "\n"; }
}
"""


def base36(n):
    out = ""
    while True:
        out = DIGITS[n % 36] + out
        n //= 36
        if n == 0:
            return out


def written(name, text):
    parts = [text[i:i + 110] for i in range(0, len(text), 110)]
    out = ["const %s: string = \"%s\"" % (name, parts[0]) + ("" if len(parts) > 1 else ";")]
    for i, p in enumerate(parts[1:]):
        out.append("    + \"%s\"" % p + (";" if i == len(parts) - 2 else ""))
    return out


version, folds = "", {}
consts, names = [], []
lines = subprocess.run(["perl", "-e", PERL, *YES_OR_NO.split()], capture_output=True, text=True, check=True).stdout.splitlines()
for line in lines:
    kind, called, data = line.split(" ")
    if kind == "version":
        version = data
        continue
    numbers = [int(x) for x in data.split(",")]
    if kind == "fold":
        folds.setdefault(numbers[1], {numbers[1]}).add(numbers[0])
        continue
    ranges = []
    for a, b in zip(numbers[::2], numbers[1::2]):
        if ranges and ranges[-1][1] == a - 1:
            ranges[-1][1] = b - 1
        else:
            ranges.append([a, b - 1])
    words, last = [], 0
    for a, b in ranges:
        words.append(base36(a - last) + (":" + base36(b - a) if b > a else ""))
        last = b
    all_ = []
    for n in called.split(","):
        n = n.replace("_", "").lower()
        if n and n not in all_:
            all_.append(n)
    if kind == "is" and "whitespace" in all_:
        all_ = ["whitespace", "wspace"]
    consts += written("PROPERTY_%d" % len(names), " ".join(words))
    names.append(["" if kind == "is" else kind + ":", all_])
words, last = [], 0
for group in sorted(sorted(g) for g in folds.values()):
    words.append(base36(group[0] - last) + "".join(":" + base36(b - a) for a, b in zip(group, group[1:])))
    last = group[0]
consts += written("SAME_LETTERS", " ".join(words))

out = ["@mode(host.dual)",
       "# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was",
       "# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.",
       "# Written by tools/gen_unicode_properties.py from Unicode %s. Do not edit." % version, "",
       "# The characters of each property: how far each range is from the end of the one before, and how many more than one are in it,",
       "# in base 36.", ""] + consts
out += ["", "## Letters that are the same in any case: how far the first of each group is from that of the one before, and how far each other",
        "## is from the one before it, in base 36.", "pub func sameLetters(): string { return SAME_LETTERS; }",
        "## By a name in small letters without `_`: `sc:` and a script, `scx:` and one for all that are used with it, `bc:` and a direction,",
        "## `gcb:` and what a character is in a cluster, and the others as they are. \"\" for one that is not known.",
        "pub func propertyRanges(name: string): string {"]
for i, (kind, all_) in enumerate(names):
    out.append("    if (%s) { return PROPERTY_%d; }" % (" or ".join('name == "%s%s"' % (kind, n) for n in all_), i))
out += ["    return \"\";", "}", ""]
with open(os.path.join(HERE, "source/loup_pcre/unicode_properties.loup"), "w") as f:
    f.write("\n".join(out))
