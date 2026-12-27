#!/usr/bin/env python3
"""Finds calls of an interface's methods with a text or bytes that the caller owns: `log.says("a" + b)`, or a variable that was made.

Natively (Loup 1.36.1) nobody ever frees such an argument. One that is only borrowed is fine: a parameter, a field, an element of a
list, a literal, a text with `#{...}`. `log.says(Lent("a" + b).text)` does it, with the class of `rabbit_common/lent.loup`.

    tools/check_owned_texts.py [--count]"""
import collections, pathlib, re, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent / "source"
KINDS = {"string", "bytes"}
HEAD = re.compile(r"^[ \t]*(?:pub )?(?:static )?(?:safe )?(?:async )?(?:safe )?(?:modifier )?(?:func )(\w+)(?:\[[^\]]*\])?\(", re.M)
TYPE = re.compile(r"^(?:pub )?(?:sealed )?(class|interface|struct|enum) (\w+)", re.M)


def split(text):
    """The parts of an argument list, whose texts and brackets may hold commas; and where it ends."""
    parts, depth, start, i, quoted = [], 0, 0, 0, False
    while i < len(text):
        c = text[i]
        if quoted:
            if c == "\\": i += 1
            elif c == '"': quoted = False
        elif c == '"': quoted = True
        elif c in "([{": depth += 1
        elif c in ")]}":
            if depth == 0:
                parts.append(text[start:i].strip())
                return [p for p in parts if p], i
            depth -= 1
        elif c == "," and depth == 0:
            parts.append(text[start:i].strip())
            start = i + 1
        i += 1
    return [p for p in parts if p], len(text)


def params(text):
    out = []
    for p in split(text)[0]:
        name, _, kind = p.partition(":")
        out.append((name.split()[-1], kind.split("=")[0].strip()))
    return out


def bare(kind): return kind.strip().rstrip("?").strip()


sources = {p: re.sub(r"^[ \t]*#.*$", "", p.read_text(), flags=re.M) for p in sorted(ROOT.rglob("*.loup"))}
interfaces, classes, results = {}, {}, {}
for text in sources.values():
    for m in TYPE.finditer(text):
        end = text.find("\n}", m.end())
        body = text[m.end():end]
        if m.group(1) == "interface":
            interfaces[m.group(2)] = {f.group(1): params(body[f.end():]) for f in re.finditer(r"func (\w+)\(", body)}
        else:
            classes[m.group(2)] = {f.group(1): bare(f.group(2)) for f in re.finditer(r"^    (?:pub )?(?:let|var) (\w+): ([^=;\n]+)", body, re.M)}
    for m in TYPE.finditer(text):
        body = text[m.end():text.find("\n}", m.end())]
        for f in re.finditer(r"\bfunc (\w+)\(", body):
            r = re.match(r"\)\s*:\s*([^{;\n]+)", body[f.end() + split(body[f.end():])[1]:])
            results[m.group(2), f.group(1)] = bare(r.group(1)) if r else ""
# What functions give, where all of one name give the same.
gives = collections.defaultdict(set)
for text in sources.values():
    for h in re.finditer(r"\bfunc (\w+)\(", text):
        end = h.end() + split(text[h.end():])[1]
        r = re.match(r"\)\s*:\s*([^{;\n]+)", text[end:])
        gives[h.group(1)].add(bare(r.group(1)) if r else "")
methods = collections.defaultdict(dict)
for name, its in interfaces.items():
    for m, ps in its.items():
        at = [i for i, (_, k) in enumerate(ps) if bare(k) in KINDS]
        if at: methods[m][name] = at


def typeOf(what, env, own):
    what = what.strip().rstrip("!")
    if re.fullmatch(r"\w+", what): return own if what == "self" else env.get(what, what if what in classes else None)
    m = re.fullmatch(r"([\w.!]+)\.(\w+)", what)
    if m:
        of = typeOf(m.group(1), env, own)
        return classes.get(of, {}).get(m.group(2)) if of else None
    m = re.fullmatch(r"([\w.!]*?)(\w+)\((.*)\)", what, re.S)
    if m is None or split(m.group(3) + ")")[1] != len(m.group(3)): return None
    if m.group(2) in classes: return m.group(2)
    of = typeOf(m.group(1).rstrip("."), env, own) if m.group(1) else None
    if (of, m.group(2)) in results: return results[of, m.group(2)]
    kinds = gives.get(m.group(2), ())
    return next(iter(kinds)) if len(kinds) == 1 else None


def isBorrowed(arg, borrowed):
    if re.fullmatch(r'"(?:[^"\\]|\\.)*"', arg): return True
    if re.fullmatch(r"[A-Z][A-Z0-9_]*", arg): return True
    if re.fullmatch(r"\w+", arg): return arg in borrowed
    if re.fullmatch(r"(?:Lent|Shown)\(.*\)\.text", arg, re.S): return True
    if re.fullmatch(r"[\w.!]+", arg): return True
    return re.fullmatch(r"[\w.!]+\[[^\[\]]*\](?:\.\w+)*", arg) is not None


found = []
for path, text in sources.items():
    owners = [(m.start(), m.group(2)) for m in TYPE.finditer(text) if m.group(1) == "class"]
    heads = list(HEAD.finditer(text))
    for n, h in enumerate(heads):
        own = None
        if text[h.start()] == " ": own = [o for at, o in owners if at < h.start()][-1:]; own = own[0] if own else None
        ps, close = split(text[h.end():])
        ps = params(text[h.end():])
        env = {a: bare(k) for a, k in ps}
        borrowed = {a for a, _ in ps}
        start = h.end() + close
        body = text[start:heads[n + 1].start() if n + 1 < len(heads) else len(text)]
        for v in re.finditer(r"\b(?:let|var) (\w+)(?:: ([\w\[\], ?]+?))? = ([^;]+);", body):
            kind = bare(v.group(2)) if v.group(2) else typeOf(v.group(3), env, own)
            if kind: env[v.group(1)] = kind
            if v.group(0).startswith("let") and re.fullmatch(r'"(?:[^"\\]|\\.)*"', v.group(3)): borrowed.add(v.group(1))
        for v in re.finditer(r"match ([^{}]+) \{\s*Some\((\w+)\)", body):
            kind = typeOf(v.group(1), env, own)
            if kind: env[v.group(2)] = kind
        for v in re.finditer(r"for \((\w+) in ([\w.!]+(?:\([^()]*\))?)\)", body):
            of, inside = v.group(2), r"list\[(\w+)\]"
            if of.endswith(".values()"): of, inside = of[:-9], r"dict\[\w+, (\w+)\]"
            kind = re.fullmatch(inside, typeOf(of, env, own) or "")
            if kind: env[v.group(1)] = kind.group(1)
        for c in re.finditer(r"([\w.!]*)\.(\w+)\(", body):
            if c.group(2) not in methods: continue
            of = typeOf(c.group(1), env, own) if c.group(1) else None
            if c.group(1) == "" and c.start() and body[c.start() - 1] == ")": continue
            its = methods[c.group(2)]
            if of and of not in its: continue
            given = split(body[c.end():])[0]
            for i in its[of] if of else sorted({i for x in its.values() for i in x}):
                if i < len(given) and not isBorrowed(given[i], borrowed):
                    line = text.count("\n", 0, start + c.start()) + 1
                    found.append((path.relative_to(ROOT.parent), line, of or "?" + "|".join(its), c.group(2), given[i]))
if "--count" in sys.argv:
    for k, v in collections.Counter((f[2], f[3]) for f in found).most_common(): print(v, ".".join(k))
else:
    for f in found: print("%s:%d: %s.%s: %s" % (f[0], f[1], f[2], f[3], " ".join(f[4].split())[:90]))
print("%d found" % len(found))
sys.exit(1 if found else 0)
