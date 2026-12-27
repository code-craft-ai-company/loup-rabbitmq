#!/usr/bin/env python3
"""The web pages of the management plugin in a real browser. Needs `pip install pika`, and Node.js with Playwright.

    python tests/harness/web_ui.py [log directory]
"""
import os, subprocess, sys
import pika
from broker import Broker
from stream_client import FIRST, StreamClient

LOGS = sys.argv[1] if len(sys.argv) > 1 else None

b = Broker(os.path.join(LOGS, "web-ui.log") if LOGS else None, plugins=[
    "rabbitmq_stream_management", "rabbitmq_shovel_management", "rabbitmq_federation_management"])
try:
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, heartbeat=0))
    h = c.channel()
    h.queue_declare("orders", durable=True)
    h.queue_declare("quorum", durable=True, arguments={"x-queue-type": "quorum"})
    h.basic_consume("orders", lambda *_: None)
    for _ in range(100):
        h.basic_publish("", "orders", b"1")
        h.basic_publish("", "quorum", b"2")
    c.process_data_events(0.5)
    # a federated exchange, whose upstream the browser adds
    h.exchange_declare("federated", "topic", durable=True)
    assert b.tool("set_policy", "fed", "^federated$", '{"federation-upstream-set":"all"}')[0] == 0
    s = StreamClient(b.stream_port)
    s.create("events")
    s.declare(1, "events", "writer")
    s.publish(1, [b"e"] * 50)
    s.confirmed(50)
    s.subscribe(5, "events", FIRST, 10)
    s.messages(50)
    r = subprocess.run(["node", os.path.join(os.path.dirname(os.path.abspath(__file__)), "web_ui.cjs"),
                        "http://127.0.0.1:%d/" % b.management_port] + ([LOGS] if LOGS else []), timeout=200)
finally:
    b.stop()
sys.exit(r.returncode)
