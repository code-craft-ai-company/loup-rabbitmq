#!/usr/bin/env python3
"""Runs a suite that is made for one node against a follower in a cluster of three, where two of three classic queues are on
other nodes: python tests/harness/in_cluster.py interop_pika.py [the suite's arguments]"""
import os, runpy, sys
import broker
import cluster

HERE = os.path.dirname(os.path.abspath(__file__))
sys.argv = sys.argv[1:]
C = cluster.Cluster(conf="queue_leader_locator = balanced\n")
node = C.nodes[1]
stop = node.stop


def one(*args, **kw):
    node.stop = lambda: None
    return node


broker.Broker = one
try:
    runpy.run_path(os.path.join(HERE, sys.argv[0]), run_name="__main__")
finally:
    node.stop = stop
    print("in a cluster: %s" % ("every node is there" if all(n.alive() for n in C.nodes) else "A NODE STOPPED BY ITSELF"))
    C.stop()
