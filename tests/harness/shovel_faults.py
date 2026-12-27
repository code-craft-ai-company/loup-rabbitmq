#!/usr/bin/env python3
"""Shovels from one node to another while one of the two is killed (-9) six times: with `on-confirm` no message is lost, and few come
twice. Needs `pip install pika`; run tools/build.sh first. `shovel_faults.py all|NAME,NAME LOGDIR`; a name is SOURCE-DESTINATION-QUEUE TYPE-VICTIM."""
import json, os, sys, threading, time, traceback
from concurrent.futures import ThreadPoolExecutor
import pika
from broker import Broker

COUNT, KILLS = 20000, 6
CASES = ["net-net-classic-dest", "net-net-quorum-dest", "net-ten-classic-dest", "ten-net-quorum-dest", "ten-ten-quorum-dest",
         "direct-net-classic-dest", "local-net-quorum-dest", "local-ten-classic-dest", "net-net-classic-source", "ten-ten-classic-source",
         "ten-net-quorum-source", "direct-ten-quorum-source", "local-net-quorum-source", "local-net-classic-source",
         "local-ten-quorum-source"]


def connect(b):
    for _ in range(400):
        try: return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port))
        except (pika.exceptions.AMQPError, OSError): time.sleep(0.05)
    raise AssertionError("no connection")


def queue(b, name, kind):
    c = connect(b)
    c.channel().queue_declare(name, durable=True, arguments={"x-queue-type": kind})
    c.close()


def shovel(source, dest, a, b, most):
    here, there = ("amqp://guest:guest@127.0.0.1:%d" % x.port for x in (a, b))
    d = {"ack-mode": "on-confirm", "reconnect-delay": 1}
    if source == "ten": d.update({"src-protocol": "amqp10", "src-uri": here, "src-address": "/queues/src"})
    else:
        d.update({"src-protocol": "local" if source == "local" else "amqp091", "src-uri": here if source == "net" else "amqp://",
                  "src-queue": "src", "src-predeclared": True})
    if dest == "ten": d.update({"dest-protocol": "amqp10", "dest-uri": there, "dest-address": "/queues/dst"})
    else: d.update({"dest-protocol": "amqp091", "dest-uri": there, "dest-queue": "dst", "dest-predeclared": True})
    if most and source != "local": d["src-prefetch-count"] = most
    return json.dumps(d)


def publish(a, begin, seconds):
    """All of them, a hundred in each transaction, so that they take so many seconds."""
    c = connect(a)
    ch = c.channel()
    ch.tx_select()
    t = time.time()
    for i in range(begin, COUNT):
        ch.basic_publish("", "src", b"%d" % i + b" " * 200, pika.BasicProperties(delivery_mode=2))
        if i % 100 == 99:
            ch.tx_commit()
            time.sleep(max(0, t + seconds * (i - begin) / COUNT - time.time()))
    c.close()


def run(name, logs):
    source, dest, kind, victim = name.split("-")
    os.makedirs(logs, exist_ok=True)
    with Broker(os.path.join(logs, name + ".a"), plugins=["rabbitmq_shovel"]) as a, Broker(os.path.join(logs, name + ".b")) as b:
        queue(a, "src", kind)
        queue(b, "dst", kind)
        # (whoever is killed cannot be published to: those are all there before, and go slowly or in large numbers)
        if victim == "source": publish(a, 0, 0)
        code, out, err = a.tool("set_parameter", "shovel", "s", shovel(source, dest, a, b, 20 if victim == "source" else 0))
        assert code == 0, (out, err)
        sender = threading.Thread(target=publish, args=(a, 0, 6.5))
        if victim == "dest": sender.start()
        began, moving = time.time(), 0

        def there():
            c = connect(b)
            n = c.channel().queue_declare("dst", passive=True).method.message_count
            c.close()
            return n
        x = a if victim == "source" else b
        for i in range(KILLS):
            if source == "local" and victim == "source":
                # (nothing makes them slow: as soon as some have come)
                was, end = there(), time.time() + 3
                while there() == was < COUNT and time.time() < end: pass
            else: time.sleep(0.6 + 0.13 * i)
            x.kill()
            moving += there() < COUNT if x is a else 1
            x.start()
        if victim == "dest": sender.join()
        got, twice, order = set(), 0, []
        c = connect(b)
        end = time.time() + 40
        for m, _, body in c.channel().consume("dst", auto_ack=True, inactivity_timeout=1.5):
            if m is None:
                if len(got) == COUNT or time.time() > end: break
                continue
            n = int(body.split()[0])
            twice += n in got
            got.add(n)
        c.close()
        assert len(got) == COUNT, "%d are missing" % (COUNT - len(got))
        assert moving >= 2, "they were all there before anyone was killed"
        assert twice <= KILLS * 2000, twice
        c = connect(a)
        left = c.channel().queue_declare("src", passive=True).method.message_count
        c.close()
        assert left == 0, left
        return "%d twice, killed %d times under way, %.0f s" % (twice, moving, time.time() - began)


def main():
    names = CASES if sys.argv[1:2] in ([], ["all"]) else sys.argv[1].split(",")
    logs = sys.argv[2] if len(sys.argv) > 2 else "/tmp/shovel_faults"

    def one(name):
        try: return name, run(name, logs), None
        except BaseException: return name, "", traceback.format_exc()
    bad = 0
    with ThreadPoolExecutor(3) as pool:
        for name, said, why in pool.map(one, names):
            print("%-28s" % name, "ok   " + said if why is None else "FAILED\n" + why, flush=True)
            bad += why is not None
    print("%d failed" % bad)
    sys.exit(bad > 0)


if __name__ == "__main__": main()
