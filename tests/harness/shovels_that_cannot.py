#!/usr/bin/env python3
"""Shovels that can never connect, a hundred at once, each trying again every second: what the attempts leave in the broker's memory.
Needs `pip install pika`; run tools/build.sh first. `shovels_that_cannot.py all|<case>[,<case>] LOGDIR`; a case is PROTOCOL:WHY."""
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
import shovel as T
from broker import Broker

MANY = 100
MOST = 64           # KB for the attempts of 16 seconds, which are 1,600 or so
WHYS = {
    "port": lambda u, kind, port: u.replace(":%d" % port, ":1"),
    "host": lambda u, kind, port: u.replace("127.0.0.1", "no.such.host.invalid"),
    "login": lambda u, kind, port: u.replace("guest:guest", "guest:no"),
    "vhost": lambda u, kind, port: u + ("?hostname=vhost:nope" if kind == "ten" else "/nope"),
    "denied": lambda u, kind, port: u.replace("guest:guest", "little:little"),
    "tls": lambda u, kind, port: u.replace("amqp://", "amqps://"),
}
CASES = [k + ":" + w for k in ("net", "ten") for w in WHYS] + ["net:queue", "ten:queue", "local:queue"]


def definition(case, port):
    kind, why = case.split(":")
    d = T.shovel(kind, reconnect_delay=1)
    if why == "queue":
        if kind == "ten": d.update({"dest-predeclared": True, "dest-address": "/queues/nope"})
        else: d.update({"dest-predeclared": True, "dest-queue": "nope"})
        return d
    was = d["dest-uri"]
    d["dest-uri"] = [WHYS[why](u, kind, port) for u in was]
    assert d["dest-uri"] != was, was
    return d


def run(case, logs):
    log = "%s/cannot-%s.log" % (logs, case.replace(":", "-"))
    with Broker(log, plugins=["rabbitmq_shovel_management"]) as b:
        T.B = b
        with T.Amqp() as q:
            q.queue("src")
            q.queue("dst")
        T.ctl("add_user", "little", "little")
        T.ctl("set_permissions", "little", "^$", "^$", "^$")
        d = definition(case, b.port)
        # (all in one moment: later they get in step by themselves now and then, and what a hundred connections need at once is kept)
        path = log[:-3] + "json"
        with open(path, "w") as f:
            json.dump({"parameters": [{"vhost": "/", "component": "shovel", "name": "x%d" % i, "value": d} for i in range(MANY)]}, f)
        T.ctl("import_definitions", path)
        time.sleep(30)
        left = []
        for _ in range(6):
            was = b.rss_kb()
            time.sleep(16)
            left.append(b.rss_kb() - was)
        states = {s["state"] for s in T.api("GET", "/shovels")[1]}
    with open(log, errors="replace") as f: said = sum("hovel" in x for x in f)
    # (what a leak takes, it takes each time)
    isFine = sorted(left)[1] <= MOST and len(states) > 0 and "running" not in states and said >= MANY
    print("%s %-12s KB in 16 s: %s, lines logged: %d, %s" % ("ok  " if isFine else "FAIL", case, left, said, states), flush=True)
    return isFine


def main():
    names, logs = CASES if sys.argv[1] == "all" else sys.argv[1].split(","), sys.argv[2]
    if len(names) == 1: return not run(names[0], logs)
    # (each in a program of its own, since the shovel suite has one broker)
    with ThreadPoolExecutor(4) as pool:
        codes = list(pool.map(lambda n: subprocess.run([sys.executable, __file__, n, logs]).returncode, names))
    print("%d failed" % sum(c != 0 for c in codes))
    return any(codes)


if __name__ == "__main__": sys.exit(main())
