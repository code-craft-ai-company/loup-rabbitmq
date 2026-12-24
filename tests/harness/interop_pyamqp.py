#!/usr/bin/env python3
"""The broker as py-amqp (the client under Kombu and Celery) sees it. Needs `pip install amqp`."""
import sys, time
import amqp
from broker import Broker

b = Broker()
try:
    for method in ("PLAIN", "AMQPLAIN"):
        c = amqp.Connection("127.0.0.1:%d" % b.port, "guest", "guest", login_method=method, confirm_publish=True,
                            heartbeat=2)
        c.connect()
        ch = c.channel()
        ch.exchange_declare("celery", "direct", durable=True, auto_delete=False)
        ch.queue_declare("celery", durable=True, auto_delete=False)
        ch.queue_bind("celery", "celery", "celery")
        got = []
        ch.basic_consume("celery", callback=lambda m: (got.append(m.body), ch.basic_ack(m.delivery_tag)))
        for i in range(100):
            ch.basic_publish(amqp.Message("n%d" % i, content_type="text/plain", headers={"h": {"n": [i, 1.5, None]}}),
                             "celery", "celery")
        while len(got) < 100:
            c.drain_events(timeout=5)
        assert got == ["n%d" % i for i in range(100)]
        ch.basic_publish(amqp.Message("recover"), "celery", "celery")
        ch2 = c.channel()
        ch.basic_cancel(list(ch.callbacks)[0]) if ch.callbacks else None
        try:
            ch2.queue_declare("celery", passive=True, durable=True)
            ch2.queue_declare("missing", passive=True)
            raise AssertionError("found")
        except amqp.exceptions.NotFound as e:
            assert "no queue 'missing' in vhost '/'" in str(e)
        ch.queue_delete("celery")
        ch.exchange_delete("celery")
        c.close()
        print("ok    " + method)
finally:
    b.stop()
