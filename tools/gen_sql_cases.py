#!/usr/bin/env python3
"""Makes tests/native/rabbit/amqp_filter_sql_test.lpscr from the cases of upstream's amqp_filter_sql_unit_SUITE."""
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUITE = ROOT + "/tests/upstream/deps/rabbit/test/amqp_filter_sql_unit_SUITE.erl"
if not os.path.exists(SUITE):
    SUITE = ROOT + "/third_party/rabbitmq-4.4.2/deps/rabbit/test/amqp_filter_sql_unit_SUITE.erl"
FIELDS = ["message_id", "user_id", "to", "subject", "reply_to", "correlation_id", "content_type", "content_encoding",
          "absolute_expiry_time", "creation_time", "group_id", "group_sequence", "reply_to_group_id"]
FILES = 1

TOKEN = re.compile(r'''\s+|%[^\n]*|(?P<str>"(?:[^"\\]|\\.)*")|(?P<bin><<)|(?P<ebin>>>)|(?P<char>\$\\.|\$.)|(?P<num>16\#[0-9A-F]+|
    \d[\d_]*\.\d+(?:[eE][+-]?\d+)?|\d[\d_]*)|(?P<atom>[a-z][\w@]*(?::[a-z]\w*)?|'[^']*')|(?P<var>[A-Z_]\w*)|(?P<op>\+\+|=>|<-|\|\||\?|.)''', re.X | re.S)


def tokens(text):
    out, at = [], 0
    while at < len(text):
        m = TOKEN.match(text, at)
        at = m.end()
        if m.lastgroup:
            out.append((m.lastgroup, m.group(m.lastgroup)))
    return out


def unescape(s):
    named = {"n": "\n", "r": "\r", "t": "\t", "f": "\f"}
    return re.sub(r"\\(.)", lambda m: named.get(m.group(1), m.group(1)), s)


class Unknown(Exception):
    pass


class Parser:
    """The few Erlang terms that the cases are made of."""

    def __init__(self, toks, names):
        self.t, self.i, self.names = toks, 0, names

    def peek(self):
        return self.t[self.i] if self.i < len(self.t) else ("end", "")

    def next(self):
        x = self.peek()
        self.i += 1
        return x

    def need(self, text):
        x = self.next()
        if x[1] != text:
            raise Unknown(f"{x} where {text} belongs")

    def items(self, end):
        out = []
        if self.peek()[1] == end:
            self.next()
            return out
        while True:
            out.append(self.term())
            if self.peek()[1] == end:
                self.next()
                return out
            self.need(",")

    def term(self):
        x = self.one()
        while self.peek()[1] in ("++", "+", "-"):
            how = self.next()[1]
            y = self.one()
            if isinstance(x, tuple) and x[0] == "now":
                x = ("now", x[1] + (y if how == "+" else -y))
            else:
                x = x + y
        return x

    def one(self):
        kind, s = self.next()
        if kind == "str":
            return unescape(s[1:-1])
        if kind == "num":
            s = s.replace("_", "")
            return int(s[3:], 16) if s.startswith("16#") else float(s) if "." in s else int(s)
        if s == "-":
            return -self.one()
        if kind == "bin":
            return self.binary()
        if kind == "char":
            return ord(s[1])
        if s == "[":
            return self.items("]")
        if s == "{":
            return tuple(self.items("}"))
        if s == "#":
            name = self.next()[1].strip("'")
            self.need("{")
            fields = {}
            while self.peek()[1] != "}":
                key = self.next()[1]
                self.need("=")
                fields[key] = self.term()
                if self.peek()[1] == ",":
                    self.next()
            self.need("}")
            return ("#" + name, fields)
        if kind == "atom" and self.peek()[1] == "(":
            self.next()
            args = self.items(")")
            if s == "app_props":
                return self.names["app_props"]
            if s == "lists:duplicate":
                return chr(args[1]) * args[0] if isinstance(args[1], int) else [args[1]] * args[0]
            if s == "lists:append":
                return "".join(args[0])
            if s == "binary:copy":
                return args[0] * args[1]
            if s == "os:system_time":
                return ("now", 0)
            raise Unknown(s)
        if kind == "atom":
            return ("atom", s)
        if kind == "var" and s in self.names:
            return self.names[s]
        raise Unknown(f"{kind} {s}")

    def binary(self):
        out = b""
        while self.peek()[0] != "ebin":
            x = self.one()
            if isinstance(x, str):
                out += x.encode()
                if self.peek()[1] == "/":
                    self.next(), self.next()
            else:
                out += bytes([x])
            if self.peek()[1] == ",":
                self.next()
        self.next()
        return out


def quoted(s):
    out = []
    for c in s:
        if c in '"\\':
            out.append("\\" + c)
        elif c == "\n":
            out.append("\\n")
        elif c == "\r":
            out.append("\\r")
        elif c == "$":
            out.append("$")
        else:
            out.append(c)
    return '"' + "".join(out) + '"'


def spelt(s):
    """A long run of one character is written as such."""
    m = re.fullmatch(r"(.*?)((.)\3{99,})(.*)", s, re.S)
    if m:
        return f"{quoted(m.group(1))} + {quoted(m.group(3))}.repeat({len(m.group(2))}) + {quoted(m.group(4))}"
    return quoted(s)


NUMBERS = {"ubyte": "V_UBYTE", "ushort": "V_USHORT", "uint": "V_UINT", "ulong": "V_ULONG", "byte": "V_BYTE", "int": "V_INT",
           "timestamp": "V_TIMESTAMP"}


def value(v):
    import struct
    if v == ("atom", "null"):
        return "null10()"
    if v == ("atom", "true"):
        return "bool10(true)"
    kind = v[0][1]
    x = v[1]
    if kind == "boolean":
        return f"bool10({x[1]})"
    if kind == "utf8":
        return f"utf810({spelt(x.decode())})"
    if kind == "symbol":
        return f"symbol10({quoted(x.decode())})"
    if kind == "binary":
        return f"bytes10(V_BINARY, viewOf(bytesFromInts({noneOr(list(x))})))"
    if kind == "double":
        return f"number10(V_DOUBLE, {struct.unpack('>q', struct.pack('>d', x))[0]})"
    if kind == "float":
        return f"number10(V_FLOAT, {struct.unpack('>I', struct.pack('>f', x))[0]})"
    if kind == "described":
        return f"described10({value(v[1])}, {value(v[2])})"
    if isinstance(x, tuple) and x[0] == "now":
        return f"number10(V_TIMESTAMP, NOW + {x[1]})".replace("+ -", "- ")
    return f"number10({NUMBERS[kind]}, {x})"


def noneOr(xs):
    return str(xs) if xs else "noNumbers()"


def main():
    text = open(SUITE, encoding="utf-8").read()
    body = text[text.index("logical_operators(_Config) ->"):]
    props_at = body.index("app_props() ->")
    everywhere = {}
    p = Parser(tokens(body[props_at + len("app_props() ->"):body.index("match(Selector) ->")]), everywhere)
    everywhere["app_props"] = p.term()
    cases = []
    lists = {}

    def named(apps):
        code = "".join(f"    out.push(utf810({quoted(k[1].decode())}));\n    out.push({value(v)});\n" for k, v in apps)
        return lists.setdefault(code, f"apps{len(lists)}")

    for part in re.split(r"\n(?=[a-z_]+\(_Config\) ->)", body[:props_at]):
        area = part[:part.index("(")]
        toks = tokens(part[part.index("->") + 2:])
        names = dict(everywhere)
        i = 0
        while i < len(toks):
            q = Parser(toks, names)
            q.i = i
            here = [t[1] for t in toks[i:i + 4]]
            try:
                if here[0] in ("true", "false") and here[1:4] == ["=", "match", "("]:
                    q.i = i + 4
                    args = q.items(")")
                    header, props, apps = {}, {}, []
                    if len(args) == 2:
                        apps = args[1]
                    elif len(args) == 3:
                        props, apps = args[1][1], args[2]
                    elif len(args) == 4:
                        header, props, apps = args[1][1], args[2][1], args[3]
                    fields = []
                    last = max([FIELDS.index(f) for f in props], default=-1)
                    for f in FIELDS[:last + 1]:
                        fields.append(value(props[f]) if f in props else "null10()")
                    priority = header.get("priority", (0, -1))[1]
                    given = "noValues()" if not fields else "[" + ", ".join(fields) + "]"
                    cases.append((area, f"given({here[0]}, {spelt(args[0])}, {priority}, {given}, {named(apps)}());"))
                elif here[0] == "parse" and toks[i - 1][1] == "," and toks[i - 2][1] == "error":
                    q.i = i + 2
                    s = q.items(")")[0]
                    if isinstance(s, list):
                        s = "\u00ff"
                    cases.append((area, f"isWrong({spelt(s)});"))
                elif toks[i][0] == "var" and here[1] == "=":
                    q.i = i + 2
                    if here[0] == "AppProps" and area == "identifiers":
                        names["AppProps"] = [((("atom", "utf8"), k), (("atom", "boolean"), ("atom", "true"))) for k in names["Identifiers"]]
                    elif here[0] == "ManyTokens":
                        names["ManyTokens"] = "id IN (" + ",".join(f"'{n}'" for n in range(1, 101)) + ")"
                    else:
                        names[here[0]] = q.term()
                else:
                    i += 1
                    continue
                i = q.i
            except Unknown as e:
                raise SystemExit(f"{area}: {e} near {toks[i:i + 12]}")
    count = body[:props_at].count(" match(") + body[:props_at].count("parse(")
    assert len(cases) == count, (len(cases), count)
    areas = list(dict.fromkeys(a for a, _ in cases))
    piles = [[] for _ in range(FILES)]
    for a in sorted(areas, key=lambda a: -sum(1 for c in cases if c[0] == a)):
        min(piles, key=lambda p: sum(1 for c in cases if c[0] in p)).append(a)
    for n, pile in enumerate(piles):
        out = []
        for a in [a for a in areas if a in pile]:
            mine = [c for b, c in cases if b == a]
            for k in range(0, len(mine), 60):
                name = a if len(mine) <= 60 else f"{a}_{k // 60 + 1}"
                out.append(f"safe func test_{name}(): void {{\n" + "".join(f"    {c}\n" for c in mine[k:k + 60]) + "}\n")
        code = "\n".join(out)
        used = "".join(f"func {name}(): list[Value10] {{\n    let out = noValues();\n{c}    return out;\n}}\n" for c, name in lists.items()
                       if name + "()" in code)
        path = f"{ROOT}/tests/native/rabbit/amqp_filter_sql_test.lpscr"
        words = ["SECTION_APPLICATION_PROPERTIES", "SECTION_PROPERTIES", "SECTION_VALUE"] + [w for w in ("V_BINARY", "V_BYTE", "V_DOUBLE", "V_FLOAT", "V_INT", "V_TIMESTAMP", "V_UBYTE", "V_UINT", "V_ULONG", "V_USHORT")
                 if w in code + used or w == "V_ULONG"] + ["Value10"]
        words += [w for w in ("bool10", "bytes10", "described10") if w + "(" in code + used or w == "described10"] + ["noValues"]
        words += [w for w in ("null10", "number10") if w + "(" in code + used or w == "number10"] + ["symbol10", "utf810"]
        with open(path, "w", encoding="utf-8") as f:
            f.write(HEAD.replace("WORDS", ", ".join(words)))
            f.write(("func noNumbers(): list[int] {\n    let none: list[int] = [];\n    return none;\n}\n" if "noNumbers()" in code + used else "")
                    + used + "\n" + code)
    print(f"{len(cases)} cases")


HEAD = """@mode(host.scripted)
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
# Derived from RabbitMQ 4.4.2, Copyright (c) 2007-2026 Broadcom. All Rights Reserved.

# The cases of upstream's amqp_filter_sql_unit_SUITE. Made by tools/gen_sql_cases.py; do not edit.

from debug.assert import (expect);
from amqp10_common.amqp10_binary_generator import (writeDescriptor10, writeValue10);
from amqp10_common.amqp10_binary_parser import (WORDS);
from rabbit_common.rabbit_binary_generator import (WireWriter, viewOf);
from rabbit.mc import (Message);
from rabbit.mc_amqp import (Header10, readMessage10, writeHeader10, writeListSection, writeMapSection);
from rabbit.mc_convert import (newMessage10);
from rabbit.rabbit_amqp_filter_sql import (ParsedSql, SqlClock, parseSqlFilter);

const NOW: int = 1766620800000;
class Clock implements SqlClock {
    pub func constructor() {}
    pub func wallMs(): int { return NOW + 30000; }
}
safe func parsed(sql: string): ParsedSql { return parseSqlFilter(described10(number10(V_ULONG, 288), utf810(sql)), Clock()); }
safe func isWrong(sql: string): void {
    match parsed(sql).filter {
        Some(f) => { expect(false, "not an expression: " + sql); }
        None => {}
    }
}
safe func given(wanted: bool, sql: string, priority: int, props: list[Value10], apps: list[Value10]): void {
    let w = WireWriter(256);
    if (priority >= 0) { writeHeader10(edits: w, Header10(0, priority, -1), true, 0); }
    writeListSection(edits: w, SECTION_PROPERTIES, props);
    writeMapSection(edits: w, SECTION_APPLICATION_PROPERTIES, apps);
    writeDescriptor10(edits: w, SECTION_VALUE);
    writeValue10(edits: w, symbol10("some message body"));
    let m = newMessage10(readMessage10(w.view(), true), "", ["q"]);
    let p = parsed(sql);
    match p.filter {
        Some(f) => { expect(f.accepts(m) == wanted, sql); }
        None => { expect(false, sql + " is refused: " + p.why); }
    }
}

"""
if __name__ == "__main__":
    main()
