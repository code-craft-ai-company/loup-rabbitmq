#!/usr/bin/env python3
"""Write specs/module-map.tsv: every upstream source module, its size, and the Loup module that ports it.

    python3 -I tools/gen_module_map.py

A Loup module declares what it ports in header lines `# Ports: deps/<dep>/src/<module>.erl [(partial)]`; everything
not named by one is `todo`. The table is therefore a count of the source, never a plan.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
UPSTREAM = ROOT / "third_party" / "rabbitmq-4.4.2"
PORTS = re.compile(r"^# Ports: (\S+)( \(partial\))?\s*$", re.M)


def loc(path, comment):
    lines = path.read_text(errors="replace").splitlines()
    return sum(1 for x in lines if x.strip() and not x.strip().startswith(comment))


ported = {}
for src in sorted((ROOT / "source").rglob("*.loup")):
    for name, partial in PORTS.findall(src.read_text()):
        if not (UPSTREAM / name).is_file():
            raise SystemExit("{}: no upstream file {}".format(src, name))
        entry = ported.setdefault(name, [[], False])
        entry[0].append(str(src.relative_to(ROOT)))
        entry[1] = entry[1] or bool(partial)

rows = []
for path in sorted((UPSTREAM / "deps").glob("*/src/**/*.erl")) + sorted((UPSTREAM / "deps").glob("*/lib/**/*.ex")):
    name = str(path.relative_to(UPSTREAM))
    size = loc(path, "%" if path.suffix == ".erl" else "#")
    targets, partial = ported.get(name, [[], False])
    state = "todo" if not targets else ("partial" if partial else "ported")
    rows.append((name, size, state, " ".join(targets)))
out = ["upstream\tlines\tstate\tloup"] + ["\t".join(map(str, r)) for r in rows]
(ROOT / "specs" / "module-map.tsv").write_text("\n".join(out) + "\n")
for state in ("ported", "partial", "todo"):
    sel = [r for r in rows if r[2] == state]
    print("{:8} {:5} modules {:8} lines".format(state, len(sel), sum(r[1] for r in sel)))
