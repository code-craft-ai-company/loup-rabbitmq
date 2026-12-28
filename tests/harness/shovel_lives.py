# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""What the lives of shovels leave in the broker's memory, apart from restarts (shovel.py) and failed attempts (shovels_that_cannot.py).
Needs `pip install pika`; run tools/build.sh first. `shovel_lives.py all|<case>[,<case>] LOGDIR`; a case is PROTOCOL:WHAT."""
import base64
import http.client
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
import shovel as T
from broker import Broker

MANY = 50           # shovels at once
ROUNDS = 5
SECONDS = 14        # that a round takes at least
HEADERS = {"authorization": "Basic " + base64.b64encode(b"guest:guest").decode(), "content-type": "application/json"}


class Api:
    """One connection for all requests: many of them would leave ports waiting."""
    def __init__(self, port): self.c = http.client.HTTPConnection("127.0.0.1", port, timeout=20)

    def __call__(self, method, path, body=None):
        self.c.request(method, "/api" + path, None if body is None else json.dumps(body), HEADERS)
        r = self.c.getresponse()
        t = r.read()
        assert r.status < 300, (method, path, r.status, t)
        return json.loads(t) if t else None

    def put(self, i, d): self("PUT", "/parameters/shovel/%%2F/x%d" % i, {"value": d})

    def states(self): return [s["state"] for s in self("GET", "/shovels")]

    def all_run(self): T.until(lambda: self.states() == ["running"] * MANY, 30)


def queues(q, *names):
    for n in names:
        for i in range(MANY): q.queue(n + str(i))


def comes(b, q, api, kind):
    """Shovels are defined, run, and are deleted."""
    queues(q, "s", "d")

    def act():
        for i in range(MANY): api.put(i, T.shovel(kind, "s%d" % i, "d%d" % i))
        api.all_run()
        for i in range(MANY): api("DELETE", "/parameters/shovel/%%2F/x%d" % i)
        T.until(lambda: api.states() == [], 30)
        return MANY
    return act


def changes(b, q, api, kind):
    """The definition of a running shovel is changed."""
    queues(q, "s", "d")
    n = [0]

    def act():
        n[0] += 1
        for i in range(MANY): api.put(i, T.shovel(kind, "s%d" % i, "d%d" % i, reconnect_delay=1 + n[0] % 2))
        time.sleep(0.05)
        api.all_run()
        return MANY
    return act


def finishes(b, q, api, kind):
    """A shovel moves what it was told to, and is gone."""
    queues(q, "s", "d")

    def act():
        for i in range(MANY): q.publish("s%d" % i, "one", "two")
        for i in range(MANY): api.put(i, T.shovel(kind, "s%d" % i, "d%d" % i, src_delete_after=2))
        T.until(lambda: api("GET", "/parameters/shovel") == [], 30)
        T.until(lambda: api.states() == [], 30)
        for i in range(MANY): q.ch.queue_purge("d%d" % i)
        return MANY
    return act


def loses(b, q, api, kind):
    """The queue that a shovel takes from is deleted; it makes it again when it starts anew."""
    queues(q, "s", "d")
    for i in range(MANY): api.put(i, T.shovel(kind, "s%d" % i, "d%d" % i, reconnect_delay=1))
    api.all_run()

    def act():
        for i in range(MANY): q.ch.queue_delete("s%d" % i)
        T.until(lambda: any(s != "running" for s in api.states()))
        api.all_run()
        return MANY
    return act


def forwarded(api): return sum(s.get("forwarded", 0) for s in api("GET", "/shovels"))


def refused(b, q, api, kind):
    """The destination refuses a message, and the source has it back, again and again."""
    q.queue("s")
    q.queue("d", max_length=0, overflow="reject-publish")
    api.put(0, T.shovel(kind, "s", "d"))
    T.until(lambda: api.states() == ["running"])
    q.publish("s", *["m"] * 20)
    n = [forwarded(api)]

    def act():
        time.sleep(1)
        was, n[0] = n[0], forwarded(api)
        assert n[0] > was, "nothing is refused any more"
        return n[0] - was
    return act


def moves(b, q, api, kind):
    """Messages go through."""
    q.queue("s")
    q.queue("d", max_length=10)
    api.put(0, T.shovel(kind, "s", "d"))
    T.until(lambda: api.states() == ["running"])

    def act():
        n = forwarded(api) + 1000
        q.publish("s", *["m"] * 1000, headers={"a": "b"}, message_id="id")
        T.until(lambda: forwarded(api) == n)
        return 1000
    return act


# With the bytes that each may leave.
WHATS = {"comes": (comes, 400), "changes": (changes, 400), "finishes": (finishes, 600), "loses": (loses, 400), "refused": (refused, 4),
         "moves": (moves, 4)}
CASES = [k + ":" + w for w in WHATS for k in ("net", "ten", "local")]


def run(case, logs):
    kind, what = case.split(":")
    make, most = WHATS[what]
    with Broker("%s/life-%s-%s.log" % (logs, kind, what), plugins=["rabbitmq_shovel_management"]) as b:
        T.B = b
        q = T.Amqp().__enter__()
        api = Api(b.management_port)
        # (until the log of definitions, which has the last 8,192 changes and more, is as large as it gets)
        for i in range(9000): api("PUT", "/global-parameters/warm", {"value": T.shovel(kind, reconnect_delay=i)})
        act = make(b, q, api, kind)
        left, counts = [], []
        for r in range(ROUNDS + 1):
            before, n, end = b.rss_kb(), 0, time.time() + SECONDS
            while time.time() < end: n += act()
            time.sleep(1)
            if r > 0:
                left.append((b.rss_kb() - before) * 1024 // n)
                counts.append(n)
    # (what a leak takes, it takes each time)
    isFine = sorted(left)[1] <= most
    print("%s %-15s bytes for each: %s, of %s" % ("ok  " if isFine else "FAIL", case, left, counts), flush=True)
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
