#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Twelve shovels of every kind between quorum queues in a cluster of three nodes, while all sorts of things happen by
chance: nodes are killed, stand still, lose the others or stop their application, and shovels are restarted, changed, deleted and
made again. With `on-confirm` every message that was confirmed has to arrive, and in the end one node runs each shovel, once.

    shovel_storms.py SEED[,SEED...] LOGDIR [SECONDS]        (two at a time)"""
import json, os, random, sys, threading, time, traceback
from concurrent.futures import ThreadPoolExecutor
import pika
import cluster
from cluster import Cluster

ENDS = ["net", "ten", "direct", "local"]
KINDS = [(a, b) for a in ENDS for b in ENDS if a != b]


def settings(c, i, prefetch):
    a, b = KINDS[i]
    uris = ["amqp://guest:guest@127.0.0.1:%d" % n.port for n in c.nodes]
    d = {"ack-mode": "on-confirm", "reconnect-delay": 1}
    for end, kind, q in ("src", a, "src-%d" % i), ("dest", b, "dst-%d" % i):
        d[end + "-uri"] = uris if kind in ("net", "ten") else "amqp://"
        d[end + "-protocol"] = {"ten": "amqp10", "local": "local"}.get(kind, "amqp091")
        if kind == "ten": d[end + "-address"] = "/queues/" + q
        else: d.update({end + "-queue": q, end + "-predeclared": True})
    # (a local source takes no such number; what changes then is that delay)
    if a == "local": d["reconnect-delay"] = 1 + prefetch % 3
    else: d["src-prefetch-count"] = prefetch
    return json.dumps(d)


class Sender(threading.Thread):
    """Publishes to some of the queues; what was not confirmed is sent once more, on another node."""
    def __init__(self, c, queues, seed):
        super().__init__(daemon=True)
        self.c, self.queues, self.random = c, queues, random.Random(seed)
        self.over, self.sent = False, {q: 0 for q in queues}

    def run(self):
        conn = None
        while not self.over:
            try:
                n = self.random.choice(self.c.nodes)
                conn = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", n.port, socket_timeout=2, stack_timeout=3,
                                                                         blocked_connection_timeout=2, heartbeat=2))
                ch = conn.channel()
                ch.confirm_delivery()
                while not self.over:
                    for q in self.queues:
                        ch.basic_publish("", "src-%d" % q, b"%d" % self.sent[q], pika.BasicProperties(delivery_mode=2),
                                         mandatory=True)
                        self.sent[q] += 1
                    time.sleep(0.004)
                conn.close()
            except Exception:
                # (pika has many, and some of them have no parent in common)
                time.sleep(0.1)


def tool(n, *args):
    try: return n.tool(*args, timeout=15)
    except Exception as e: return 1, "", str(e)


def storm(c, r, seconds, say):
    end = time.time() + seconds
    while time.time() < end:
        what = r.choice(["kill", "kill", "pause", "cut", "app", "restart", "restart", "change", "change", "again"])
        k, i, wait = r.randrange(3), r.randrange(len(KINDS)), r.uniform(0.2, 3.0)
        n = c.nodes[k]
        say("%s node %d shovel %d %.1f s" % (what, k, i, wait))
        if what == "kill":
            n.kill()
            time.sleep(wait)
            n.start()
        elif what == "pause":
            n.pause()
            time.sleep(wait * 2)
            n.go_on()
        elif what == "cut":
            c.cut(k, hang_up=r.random() < 0.5)
            time.sleep(wait * 2)
            c.heal()
        elif what == "app":
            tool(n, "stop_app")
            time.sleep(wait)
            say(tool(n, "start_app"))
        elif what == "restart": say(tool(n, "restart_shovel", "s-%d" % i))
        elif what == "change": say(tool(n, "set_parameter", "shovel", "s-%d" % i, settings(c, i, r.choice([1, 10, 200, 1000]))))
        else:
            say(tool(n, "delete_shovel", "s-%d" % i))
            for _ in range(20):
                if tool(r.choice(c.nodes), "set_parameter", "shovel", "s-%d" % i, settings(c, i, 100))[0] == 0: break
                time.sleep(0.3)
        time.sleep(r.uniform(0, 1.5))


def until(f, seconds, what):
    end, got = time.time() + seconds, None
    while time.time() < end:
        try: got = f()
        except Exception as e: got = repr(e)
        if got is True: return
        time.sleep(0.2)
    raise AssertionError("%s: %s" % (what, got))


def run(seed, logs, seconds):
    os.makedirs(logs, exist_ok=True)
    log = open(os.path.join(logs, "storm-%d.log" % seed), "w")
    began = time.time()

    def say(x):
        print("%6.2f" % (time.time() - began), x, file=log, flush=True)
    with Cluster(3, proxied=True, plugins=["rabbitmq_shovel"]) as c:
        for i, n in enumerate(c.nodes): n.log.close(); n.log = open(os.path.join(logs, "storm-%d.node%d" % (seed, i)), "a")
        for n in c.nodes: n.restart()
        until(lambda: c.nodes[0].tool("await_online_nodes", "3", timeout=10)[0] == 0, 30, "a cluster")
        conn = c.nodes[0].connect()
        ch = conn.channel()
        for i in range(len(KINDS)):
            for q in "src-%d" % i, "dst-%d" % i: ch.queue_declare(q, durable=True, arguments={"x-queue-type": "quorum"})
        conn.close()
        for i in range(len(KINDS)):
            code, out, err = c.nodes[i % 3].tool("set_parameter", "shovel", "s-%d" % i, settings(c, i, 100))
            assert code == 0, (out, err)
        senders = [Sender(c, [q for q in range(len(KINDS)) if q % 3 == j], seed * 10 + j) for j in range(3)]
        for s in senders: s.start()
        storm(c, random.Random(seed), seconds, say)
        for s in senders: s.over = True
        for s in senders: s.join(20)
        say("calm")
        sent = {q: n for s in senders for q, n in s.sent.items()}

        def calm():
            for n in c.nodes:
                rows = json.loads(n.tool("shovel_status", "--formatter", "json")[1])
                names = sorted(r["name"] for r in rows)
                if names != sorted("s-%d" % i for i in range(len(KINDS))) or {r["state"] for r in rows} != {"running"}:
                    return [n.name, [(r["name"], r["state"], r.get("node")) for r in rows if r["state"] != "running"], len(names)]
            return True

        def empty():
            rows = json.loads(c.nodes[0].tool("list_queues", "name", "messages", "consumers", "--formatter", "json")[1])
            odd = [r for r in rows if r["name"].startswith("src-") and (r["messages"], r["consumers"]) != (0, 1)]
            return odd or len(rows) == 2 * len(KINDS)
        try:
            until(calm, 40, "not all of them run")
            until(empty, 40, "messages left, or not one consumer")
        except AssertionError:
            for n in c.nodes:
                for what in (["list_queues", "name", "messages_ready", "messages_unacknowledged", "consumers", "leader", "online"],
                             ["list_consumers"], ["list_connections", "name", "pid", "node", "container_id", "state"],
                             ["shovel_status", "--formatter", "json"]):
                    say("%s: %s\n%s%s" % (n.name, " ".join(what), *n.tool(*what)[1:]))
            raise
        conn, twice, few = c.nodes[seed % 3].connect(), 0, {}
        ch = conn.channel()
        ch.basic_qos(prefetch_count=2000)
        for i in range(len(KINDS)):
            left = ch.queue_declare("dst-%d" % i, passive=True).method.message_count
            got = set()
            if left == 0: few["%s-%s (%d)" % (*KINDS[i], i)] = "nothing came"
            if left == 0: continue
            for m, _, body in ch.consume("dst-%d" % i, inactivity_timeout=5):
                if m is None: break
                twice += int(body) in got
                got.add(int(body))
                left -= 1
                if left == 0: break
            ch.cancel()
            missing = sorted(set(range(sent[i])) - got)
            if missing: few["%s-%s (%d)" % (*KINDS[i], i)] = (len(missing), missing[:8])
        conn.close()
        assert not few, "missing: %s" % few
        return "%d messages, %d twice, %.0f s" % (sum(sent.values()), twice, time.time() - began)


def main():
    seeds, logs = [int(x) for x in sys.argv[1].split(",")], sys.argv[2]
    seconds = float(sys.argv[3]) if len(sys.argv) > 3 else 25

    def one(seed):
        try: return seed, run(seed, logs, seconds), None
        except BaseException: return seed, "", traceback.format_exc()
    bad = 0
    with ThreadPoolExecutor(2) as pool:
        for seed, said, why in pool.map(one, seeds):
            print("%-4d" % seed, "ok   " + said if why is None else "FAILED\n" + why, flush=True)
            bad += why is not None
    print("%d failed" % bad)
    sys.exit(bad > 0)


if __name__ == "__main__": main()
