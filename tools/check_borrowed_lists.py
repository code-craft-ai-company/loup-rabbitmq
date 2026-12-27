#!/usr/bin/env python3
"""Finds `f(x.items)` where `x` is an object that the function made, and `items` a list.

Natively (Loup 1.36.1) the list is freed twice if `f` throws, which crashes the broker later. A variable of its own avoids
that: `let items = x.items;` and then `f(items)`. Prints what it finds; exit code 1 if there is any."""
import glob, os, re, sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source")
FIELD = re.compile(r"^\s*(?:pub )?(?:let|var) (\w+): list\[", re.M)
FUNCTION = re.compile(r"^(\s*)(?:pub )?(?:static )?(?:async )?(?:safe )?(?:modifier )?(?:async )?func \w+\(")
MADE = re.compile(r"\b(?:let|var) (\w+)(?:: [\w\[\], ?]+)? = (?:await )?(?!self\.\w+;)([\w.]+)\(")
# (these do not throw)
HARMLESS = {"push", "contains", "FieldValue.table", "if", "for", "while", "match", "return", "and", "or", "not", "Some", "Message", "AmqQueue", "Exchange", "Policy",
            "SqlNode", "SqlParser", "SoleConnections", "SacCoordinator", "MetadataStore", "textList", "textsOf", "listedPlugins", "bytesFromInts", "WireReader",
            "Transfer", "changePlaces", "keepStreams", "readStreams", "cookieOrNew", "StoreFiles", "Machinery", "tenOf", "sendToClient",
            "changeOp", "digitsOf", "say", "withNote", "setField", "add", "_publishError", "open"}


def files(): return sorted(glob.glob(os.path.join(ROOT, "**", "*.loup"), recursive=True))


def callee(line, at):
    """Which call the text at `at` is an argument of."""
    depth = 0
    for i in range(at - 1, -1, -1):
        c = line[i]
        if c in ")]}": depth += 1
        elif c in "([{":
            if depth == 0: return re.search(r"([\w.]*)$", line[:i]).group(1) if c == "(" else "["
            depth -= 1
    return ""


def main():
    lists = set()
    for f in files(): lists |= set(FIELD.findall(open(f).read()))
    found = 0
    for f in files():
        made = set()
        lines = open(f).read().split("\n")
        for n, line in enumerate(lines, 1):
            code = line.split("#")[0] if '"' not in line else line
            if FUNCTION.match(code): made = set()
            for m in re.finditer(r"(?<![\w.])(\w+)\.(\w+)(?=\s*[,)])", code):
                if m.group(1) not in made or m.group(2) not in lists: continue
                before = code[:m.start()]
                if not re.search(r"[(,]\s*$", before): continue
                to = callee(code, m.start()) or "?"
                if to in HARMLESS or to.split(".")[-1] in HARMLESS: continue
                found += 1
                print("%s:%d: %s" % (os.path.relpath(f, os.path.join(ROOT, "..")), n, line.strip()[:150]))
            for m in MADE.finditer(code): made.add(m.group(1))
    sys.exit(1 if found else 0)


main()
