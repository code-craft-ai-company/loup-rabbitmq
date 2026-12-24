#!/usr/bin/env python3
"""Write source/rabbitmq_cli/command_data.loup: what upstream's command line tools say about their commands.

    python3 -I tools/gen_cli.py [--show]

Names, usage, help, switches, how many arguments a command takes and what it prints before it runs come from the Elixir
sources, with a reader for the few forms they are written in. A form that it does not know stops it. What a command does is
written by hand, in source/rabbitmq_cli/commands.loup.
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LIB = ROOT / "third_party" / "rabbitmq-4.4.2" / "deps" / "rabbitmq_cli" / "lib" / "rabbitmq" / "cli"
OUT = ROOT / "source" / "rabbitmq_cli" / "command_data.loup"


class Atom(str):
    pass


class Call(tuple):
    """Something not evaluated: (name,)."""


TOKEN = re.compile(r'''\s*(?:(?P<doc>""")|(?P<str>")|(?P<sigil>~w\((?P<words>[^)]*)\)a?)|(?P<num>\d[\d_]*)
    |(?P<key>[A-Za-z_]\w*[?!]?):(?=\s)|(?P<atom>:[a-z_]\w*[?!]?)|(?P<attr>@\w+)|(?P<name>[A-Za-z_][\w.]*[?!]?)
    |(?P<op><>|\+\+|\|>|->|=>|%\{|[\[\](){},|=<>*/]))''', re.X)


class Reader:
    def __init__(self, text, attrs, guides, scope=None):
        self.text, self.attrs, self.guides, self.at, self.scope = text, attrs, guides, 0, scope or {}

    def peek(self):
        m = TOKEN.match(self.text, self.at)
        if not m:
            if self.text[self.at:].strip():
                raise ValueError("cannot read: " + self.text[self.at:self.at + 60])
            return None, None, len(self.text)
        kind = m.lastgroup if m.lastgroup != "words" else "sigil"
        return kind, m.group(kind), m.end()

    def take(self, want=None):
        kind, value, end = self.peek()
        if want is not None and value != want:
            raise ValueError("wanted %r, got %r" % (want, value))
        self.at = end
        return kind, value

    def string(self, heredoc):
        out, t = "", self.text
        if heredoc:
            end = t.index('"""', self.at)
            body = t[self.at:end]
            indent = len(body) - len(body.rstrip(" ").rstrip()) if False else len(body.split("\n")[-1])
            lines = body.split("\n")[1:-1]
            raw = "".join(x[indent:] + "\n" for x in lines)
            self.at = end + 3
            return self.escapes(raw)
        i = self.at
        depth = 0
        while True:
            c = t[i]
            if c == "\\":
                i += 2
                continue
            if t.startswith("#{", i):
                depth += 1
                i += 2
                continue
            if depth and c == "}":
                depth -= 1
            elif c == '"' and not depth:
                break
            elif c == '"':
                i = t.index('"', i + 1)
            i += 1
        out = self.escapes(t[self.at:i])
        self.at = i + 1
        return out

    def escapes(self, s):
        out, i = "", 0
        while i < len(s):
            if s[i] == "\\":
                c = s[i + 1]
                if c == "\n":
                    pass
                else:
                    out += {"n": "\n", "t": "\t", '"': '"', "\\": "\\", "#": "#"}[c]
                i += 2
            elif s.startswith("#{", i):
                end = s.index("}", i)
                e = s[i + 2:end].strip()
                if e in self.scope:
                    out += self.scope[e]
                else:
                    r = Reader(e, self.attrs, self.guides, self.scope)
                    v = r.value()
                    out += str(v)
                i = end + 1
            else:
                out += s[i]
                i += 1
        return out

    def primary(self):
        kind, v = self.take()
        if kind == "doc":
            return self.string(True)
        if kind == "str":
            return self.string(False)
        if kind == "sigil":
            return [Atom(x) for x in re.match(r"~w\(([^)]*)\)", v).group(1).split()]
        if kind == "num":
            return int(v.replace("_", ""))
        if kind == "atom":
            return Atom(v[1:])
        if kind == "attr":
            return self.attrs[v[1:]]
        if v == "[":
            out = []
            while self.peek()[1] != "]":
                k, w, end = self.peek()
                if k == "key":
                    self.at = end
                    out.append((Atom(w), self.value()))
                else:
                    out.append(self.value())
                if self.peek()[1] == ",":
                    self.take()
            self.take("]")
            return out
        if v == "{":
            out = []
            while self.peek()[1] != "}":
                out.append(self.value())
                if self.peek()[1] == ",":
                    self.take()
            self.take("}")
            return tuple(out)
        if kind == "name":
            args = []
            if self.peek()[1] == "(":
                self.take()
                while self.peek()[1] != ")":
                    args.append(self.value())
                    if self.peek()[1] == ",":
                        self.take()
                self.take(")")
            return self.call(v, args)
        raise ValueError("cannot read %r" % v)

    def call(self, name, args):
        if name.startswith("DocGuide."):
            return self.guides[name[9:]]
        if name == "Enum.sort":
            return sorted(args[0])
        if name == "Enum.join":
            return args[1].join(str(x) for x in args[0])
        if name in ("true", "false", "nil"):
            return {"true": True, "false": False, "nil": None}[name]
        if name.startswith("RabbitMQ.CLI.") or name in ("Formatter", "RabbitMQ.CLI.Formatters"):
            return Atom(name.split(".")[-1])
        raise ValueError("call of " + name)

    def value(self):
        v = self.primary()
        while self.peek()[1] in ("<>", "++", "|>"):
            op = self.take()[1]
            if op == "|>":
                kind, name = self.take()
                args = [v]
                if self.peek()[1] == "(":
                    self.take()
                    while self.peek()[1] != ")":
                        args.append(self.value())
                        if self.peek()[1] == ",":
                            self.take()
                    self.take(")")
                v = self.call(name, args)
            else:
                v = v + self.primary()
        return v


def guides():
    out = {}
    s = (LIB / "core" / "doc_guide.ex").read_text()
    for name, seg in re.findall(r'^  Macros.defguide\("(\w+)"(?:, path_segment: "([^"]+)")?\)', s, re.M):
        out[name] = "https://rabbitmq.com/docs/%s/" % (seg or name.replace("_", "-"))
    return out


def attributes(s, g):
    out = {}
    for m in re.finditer(r"^  @(\w+) (.*?)(?=^\s*$|^  @|^  def)", s, re.M | re.S):
        if m.group(1) in ("moduledoc", "behaviour", "doc", "spec", "impl", "compile", "dialyzer"):
            continue
        try:
            r = Reader(m.group(2), out, g)
            out[m.group(1)] = r.value()
        except (ValueError, KeyError):
            pass
    return out


def functions(s, name):
    """(parameters, guard, body) of each clause of a function."""
    out = []
    pattern = r"^  defp? " + re.escape(name) + r"(?![\w?!])(.*?)(?=^  (?:defp?|use|@|import|alias|require|defmodule)\b|^  @|^end)"
    for m in re.finditer(pattern, s, re.M | re.S):
        t = re.sub(r"^\s*#.*$", "", m.group(1), flags=re.M)
        head = t.split(", do:")[0] if re.search(r",\s*do:", t) else None
        k = re.search(r",\s*do:", t)
        if k:
            head, body = t[:k.start()], t[k.end():]
        else:
            k = re.search(r"\bdo\s*\n", t)
            head, body = t[:k.start()], t[k.end():]
            body = body.rstrip()
            assert body.endswith("end"), (name, body)
            body = body[:-3]
        guard = ""
        if " when " in " " + " ".join(head.split()):
            head, guard = re.split(r"\bwhen\b", head, maxsplit=1)
        out.append((head.strip(), " ".join(guard.split()), body))
    return out


def snake(name):
    return re.sub(r"(?<!^)([A-Z])", r"_\1", name).lower()


# Banners that are more than a text with values in it; `commands.loup` has them.
# How many arguments, where the clauses of `validate` are not in a form that `counts` knows.
COUNTS = {"update_vhost_metadata": (1, 1), "set_vm_memory_high_watermark": (1, 2), "set_disk_free_limit": (1, 2)}
BY_HAND = {"delete_queue", "is_enabled", "set_channel_interceptor_priorities"}
FORMS = {
    "trunc(timeout / 1000)": "timeout:trunc", "round(timeout / 1000)": "timeout:trunc", "timeout / 1000": "timeout:seconds",
    "timeout": "timeout:ms", "human_friendly_format(fmt)": "format:friendly", 'tags |> Enum.join(", ")': "rest:",
}


def split_top(s):
    out, depth, cur = [], 0, ""
    for c in s:
        if c in "[{(":
            depth += 1
        if c in "]})":
            depth -= 1
        if c == "," and depth == 0:
            out.append(cur.strip())
            cur = ""
        else:
            cur += c
    if cur.strip():
        out.append(cur.strip())
    return out


def banner(command, s, attrs, g):
    """Clauses: conditions, then the text with {names}."""
    out = []
    for head, guard, body in functions(s, "banner"):
        args, opts = split_top(head.strip()[1:-1])
        scope, conds = {}, []
        if args.startswith("["):
            inner = args[1:-1].strip()
            tail = None
            if "|" in inner:
                inner, tail = [x.strip() for x in inner.split("|")]
            items = split_top(inner) if inner else []
            for i, a in enumerate(items):
                if a.startswith('"') or a.startswith(":"):
                    conds.append("@%d=%s" % (i, a.strip('":')))
                elif not a.startswith("_"):
                    scope[a] = "{@%d}" % i
            if tail is None:
                conds.append("#=%d" % len(items))
        rest = None if args.startswith("[") else args
        if opts.startswith("%{"):
            for pair in split_top(opts[2:-1]):
                k, v = [x.strip() for x in pair.split(":", 1)]
                if v in ("true", "false", "nil") or v.startswith('"') or v.startswith(":") or v.isdigit():
                    conds.append("%s=%s" % (k, v.strip('":')))
                elif not v.startswith("_"):
                    scope[v] = "{%s}" % k
        if guard:
            assert guard == "is_number(timeout)", guard
            conds.append("timeout=number")
        body = body.strip()
        for e, form in FORMS.items():
            if "timeout" in e or "fmt" in e or "tags" in e:
                scope[e] = "{%s}" % form
        for v in list(scope):
            scope["Helpers.redact_uri_credentials(%s)" % v] = scope[v][:-1] + ":redacted}"
        if body in ("nil",):
            continue
        # a list of a line and all arguments
        m = re.match(r'^\[(".*")\s*\|\s*plugins\]$', body, re.S)
        if m:
            text = Reader(m.group(1), attrs, g, scope).value() + "{lines:}"
        else:
            v = Reader(body, attrs, g, scope).value()
            text = "\n".join(v) if isinstance(v, list) else v
        out.append((conds, text))
    return out


def counts(s):
    """The fewest and the most arguments, -1 where the source does not say in a form that is known."""
    least, most = 0, -1
    if "Core.AcceptsNoPositionalArguments" in s:
        return 0, 0
    if "Core.AcceptsOnePositionalArgument" in s or "Core.AcceptsOnePositiveIntegerArgument" in s:
        return 1, 1
    if "Core.AcceptsTwoPositionalArguments" in s:
        return 2, 2
    for head, guard, body in functions(s, "validate"):
        few, many = ":not_enough_args" in body, ":too_many_args" in body
        m = re.search(r"length\(args\) (<|==|>|!=|>=) (\d+)", guard)
        if few and not many:
            if m and m.group(1) == "<":
                least = max(least, int(m.group(2)))
            elif m and m.group(1) == "==":
                least = max(least, int(m.group(2)) + 1)
            elif head.startswith("([]"):
                least = max(least, 1)
            else:
                m2 = re.match(r"\(\[([^\]|]*)\]", head)
                assert m2 or not guard, (head, guard)
                if m2:
                    least = max(least, len(m2.group(1).split(",")) + 1)
        elif many and not few:
            if m and m.group(1) == ">":
                most = int(m.group(2))
            elif m and m.group(1) == ">=":
                most = int(m.group(2)) - 1
            elif re.match(r"\(\[_ ?\| ?_\]", head):
                most = 0
    return least, most


def one(s, name, attrs, g, other):
    found = functions(s, name)
    if not found:
        return other
    r = Reader(found[-1][2], attrs, g)
    v = r.value()
    if r.peek()[0] is not None:
        raise ValueError("more after " + name)
    return v


def quote(s):
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\t", "\\t") + '"'


def text_list(xs):
    return "[" + ", ".join(quote(x) for x in xs) + "]"


def commands():
    g = guides()
    for path in sorted(LIB.glob("*/commands/*.ex")):
        s = path.read_text()
        m = re.search(r"^defmodule RabbitMQ\.CLI\.(\w+)\.Commands\.(\w+) do", s, re.M)
        name = re.sub(r"_command$", "", snake(m.group(2)))
        s = s[m.end():]
        attrs = attributes(s, g)
        try:
            scopes = one(s, "scopes", attrs, g, [Atom(snake(m.group(1)))])
            usage = one(s, "usage", attrs, g, "")
            extra = one(s, "usage_additional", attrs, g, [])
            if isinstance(extra, str):
                extra = [extra + "\n"]
            else:
                extra = ["%s\n\t%s\n" % tuple(x) if isinstance(x, (list, tuple)) and len(x) == 2 else "".join(x) + "\n" for x in extra]
            docs = one(s, "usage_doc_guides", attrs, g, [])
            docs = [docs] if isinstance(docs, str) else docs
            switches = one(s, "switches", attrs, g, None)
            aliases = one(s, "aliases", attrs, g, None)
            if switches is None:
                switches = [("timeout", "integer")] if "Core.AcceptsDefaultSwitchesAndTimeout" in s else []
            if aliases is None:
                aliases = [("t", "timeout")] if "Core.AcceptsDefaultSwitchesAndTimeout" in s else []
            needs = "running" if "Core.RequiresRabbitAppRunning" in s else (
                "stopped" if "Core.RequiresRabbitAppStopped" in s else "")
            alone = bool(re.search(r"def distribution\(_\w*\), do: :none", s))
            least, most = COUNTS.get(name) or counts(s)
            yield {
                "name": name, "scopes": scopes, "usage": usage if isinstance(usage, list) else [usage], "extra": extra,
                "docs": docs, "section": str(one(s, "help_section", attrs, g, "other")),
                "about": one(s, "description", attrs, g, ""),
                "switches": ["%s:%s" % (k, v) for k, v in switches], "aliases": ["%s:%s" % (k, v) for k, v in aliases],
                "formatter": snake(one(s, "formatter", attrs, g, "String")),
                "printer": snake(one(s, "printer", attrs, g, "StdIO")).replace("_i_o", "_io"),
                "needs": needs, "alone": alone, "least": least, "most": most,
                "banner": [] if name in BY_HAND else banner(name, s, attrs, g), "keys": [str(k) for k in attrs.get("info_keys", [])],
            }
        except Exception as e:
            raise SystemExit("%s: %s: %s" % (path, type(e).__name__, e))


HEAD = '''@mode(host.dual)
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
# Derived from RabbitMQ 4.4.2, Copyright (c) 2007-2026 Broadcom. All Rights Reserved.

# Generated by tools/gen_cli.py from the sources of upstream's command line tools. Do not edit.

from rabbitmq_cli.command_spec import (CommandSpec);

'''


def write(all_):
    out = [HEAD]
    groups = []
    size = 25
    for i in range(0, len(all_), size):
        name = "specs%d" % (i // size)
        groups.append(name)
        out.append("safe func %s(edits all: list[CommandSpec]): void {\n" % name)
        for n, c in enumerate(all_[i:i + size]):
            v = "c%d" % n
            out.append("    let %s = CommandSpec(%s, %s, %s);\n" % (v, quote(c["name"]), quote(c["section"]), quote(c["about"])))
            for field in ("scopes", "usage", "extra", "docs", "switches", "aliases", "keys"):
                for x in c[field]:
                    out.append("    %s.add(%s, %s);\n" % (v, quote(field), quote(x)))
            out.append("    %s.output(%s, %s);\n" % (v, quote(c["formatter"]), quote(c["printer"])))
            out.append("    %s.needs(%s, %s, %d, %d);\n" % (v, quote(c["needs"]), "true" if c["alone"] else "false", c["least"], c["most"]))
            for conds, text in c["banner"]:
                out.append("    %s.say(%s, %s);\n" % (v, quote("\x1f".join(conds)).replace("\x1f", "|"), quote(text)))
            out.append("    all.push(%s);\n" % v)
        out.append("}\n\n")
    out.append("pub safe func commandSpecs(): list[CommandSpec] {\n    var all: list[CommandSpec] = [];\n")
    for name in groups:
        out.append("    %s(edits: all);\n" % name)
    out.append("    return all;\n}\n")
    OUT.write_text("".join(out))


def main():
    all_ = list(commands())
    if "--show" in sys.argv:
        for c in all_:
            print(c["name"], ",".join(c["scopes"]), c["needs"] or "-", "alone" if c["alone"] else "", c["least"], c["most"],
                  c["formatter"], c["printer"], " ".join(c["switches"]), c["banner"][:1])
    write(all_)
    print("%d commands" % len(all_))


main()
