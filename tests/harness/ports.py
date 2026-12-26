"""Ports for brokers. The kernel gives those of its own range to whoever connects somewhere: while a broker is down another program can
get its port, or a client that tries to reach it can be connected to itself. So these are below that range."""
import os, random, socket

_given = set()


def free_port():
    r = random.Random(os.urandom(8))
    while True:
        p = r.randrange(11000, 32000)
        if p in _given: continue
        with socket.socket() as s:
            try: s.bind(("0.0.0.0", p))
            except OSError: continue
        _given.add(p)
        return p
