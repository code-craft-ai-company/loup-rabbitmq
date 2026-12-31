#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""`basic.qos` with `global`: a limit that all consumers of a channel share, also those of classic queues that other nodes lead.
Needs `pip install pika`; run tools/build.sh first. Usage: shared_limit.py all|<test>,… [LOGDIR]"""
import time
import pika
from pika.exceptions import ConnectionClosedByBroker
import quorum_cluster
from cluster import Cluster, Node, until
from members import confirmed

TESTS = []
PERMIT = "deprecated_features.permit.global_qos = true\n"


def test(f):
    TESTS.append(f)
    return f


def filled(node, name, n, first=0):
    """A classic queue that this node leads."""
    ch = confirmed(node)
    ch.queue_declare(name, durable=True, arguments={"x-queue-type": "classic", "x-queue-leader-locator": "client-local"})
    for i in range(first, first + n): ch.basic_publish("", name, b"%d" % i, pika.BasicProperties(delivery_mode=2))


class Eater:
    """Consumers on one channel; `held` are the messages that wait for an acknowledgement, in the order they came."""

    def __init__(self, node, limit=0):
        self.k = node.connect(); self.ch = self.k.channel(); self.held, self.came = [], {}
        if limit: self.limit(limit)

    def limit(self, n, whole=True): self.ch.basic_qos(prefetch_count=n, global_qos=whole)

    def eat(self, *names, ack=True):
        for q in names:
            self.came.setdefault(q, [])
            def on(c, m, p, body, q=q):
                self.came[q].append(int(body))
                if ack: self.held.append(m.delivery_tag)
            self.ch.basic_consume(q, on, auto_ack=not ack, consumer_tag=q)

    def turn(self, seconds=0.05): self.k.process_data_events(seconds); return self

    def has(self, n):
        """So many are held, and it stays so."""
        until(lambda: len(self.turn().held), n, 10)
        end = time.time() + 0.4
        while time.time() < end: assert len(self.turn().held) == n, (len(self.held), n)

    def ack(self, n=1):
        for _ in range(n): self.ch.basic_ack(self.held.pop(0))


@test
def of_one_queue_elsewhere():
    with Cluster(2, conf=PERMIT) as c:
        a, b = c.nodes
        filled(b, "far", 20)
        e = Eater(a, 3); e.eat("far"); e.has(3)
        e.ack(); e.has(3); assert e.came["far"] == [0, 1, 2, 3], e.came
        e.ack(3); e.has(3)
        # what comes back takes no place, and comes again
        e.ch.basic_nack(e.held.pop(), requeue=True); e.has(3); assert e.came["far"] == [0, 1, 2, 3, 4, 5, 6, 6], e.came
        # a higher limit, a lower one, none
        e.limit(5); e.has(5)
        e.limit(2); e.ack(3); e.has(2); e.ack(); e.has(2)
        e.limit(0); until(lambda: len(set(e.turn().came["far"])), 20)
        e.ack(len(e.held)); until(lambda: b.connect().channel().queue_declare("far", passive=True).method.message_count, 0)
        # an empty queue that gets something
        e.limit(2); filled(b, "far", 5, 20); e.has(2); e.ack(2); e.has(2); e.ack(2); e.has(1)


@test
def of_queues_here_and_elsewhere():
    with Cluster(3, conf=PERMIT) as c:
        a, b, d = c.nodes
        names = ["here", "far1", "far2"]
        for n, q in zip(c.nodes, names): filled(n, q, 300)
        e = Eater(a, 7); e.eat(*names); e.has(7)
        got = [0] * 3
        while sum(len(x) for x in e.came.values()) < 900:
            before = sum(len(x) for x in e.came.values())
            e.ack(4)
            until(lambda: e.turn().came and sum(len(x) for x in e.came.values()) >= min(before + 4, 900), True, 10)
            assert len(e.held) <= 7, len(e.held)
            # (nobody is left out while the others have messages)
            if before < 300: got = [len(e.came[q]) for q in names]
        assert min(got) > 20, got
        for q in names: assert e.came[q] == list(range(300)), q
        e.ack(len(e.held)); e.has(0)


@test
def consumers_that_were_there_before():
    with Cluster(2, conf=PERMIT) as c:
        a, b = c.nodes
        filled(a, "here", 0); filled(b, "far", 4)
        e = Eater(a); e.eat("here", "far"); e.has(4)
        e.limit(5); time.sleep(0.3); filled(b, "far", 10, 4); filled(a, "here", 10)
        e.has(5); e.ack(3); e.has(5); e.ack(5); e.has(5)
        # basic.get takes no place
        filled(a, "other", 3); filled(b, "far-other", 3)
        for q in "other", "far-other":
            for _ in range(3): assert e.ch.basic_get(q)[0]
        e.has(5); e.ack(); e.has(5)


@test
def those_that_do_not_acknowledge():
    """They get nothing either while the limit is reached, here as elsewhere."""
    with Cluster(2, conf=PERMIT) as c:
        a, b = c.nodes
        for n, q in (a, "here"), (b, "far"):
            filled(n, q + "-held", 5); filled(n, q, 5)
            e = Eater(a, 2); e.eat(q + "-held"); e.has(2)
            e.eat(q, ack=False); e.has(2); assert e.came[q] == [], e.came
            e.ch.basic_cancel(q + "-held"); e.ack(); until(lambda: e.turn().came[q], [0, 1, 2, 3, 4])
            e.k.close()


@test
def nodes_and_queues_that_go():
    """What they were given is free again."""
    with Cluster(3, conf=PERMIT) as c:
        a, b, d = c.nodes
        filled(a, "here", 0); filled(b, "far", 50); filled(d, "gone", 50)
        e = Eater(a, 4); e.eat("here", "far", "gone"); e.has(4)
        d.kill()
        for _ in range(10): e.ack(2); e.has(4)
        assert len(e.came["far"]) > 10, e.came
        filled(a, "here", 50); e.ch.queue_delete("far")
        e.ack(4); e.has(4); e.ack(4); e.has(4)
        assert len(e.came["here"]) >= 4, e.came


@test
def not_of_quorum_queues_and_streams():
    with Cluster(1, conf=PERMIT) as c:
        for kind in "quorum", "stream":
            e = Eater(c.nodes[0], 5)
            e.ch.queue_declare(kind, durable=True, arguments={"x-queue-type": kind})
            try: e.eat(kind)
            except ConnectionClosedByBroker as x: assert x.reply_code == 540 and "global qos" in x.reply_text, x
            else: raise AssertionError(kind)


if __name__ == "__main__":
    quorum_cluster.main(TESTS)
