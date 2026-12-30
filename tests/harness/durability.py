#!/usr/bin/env python3
"""What survives when the broker is killed. Needs `pip install pika`; run tools/build.sh first."""
import os, random, signal, subprocess, sys, threading, time, traceback
import pika
from pika.exceptions import AMQPError, ChannelClosedByBroker
from broker import Broker

LASTING = pika.BasicProperties(delivery_mode=2)
TESTS = []


def test(f):
    TESTS.append(f)
    return f


def connect(b, **kw):
    return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", b.port, **kw))


def drain(ch, q):
    out = []
    while True:
        m, p, body = ch.basic_get(q, auto_ack=True)
        if m is None:
            return out
        out.append((m, p, body.decode()))


def there(b, declare):
    c = connect(b)
    try:
        declare(c.channel())
        c.close()
        return True
    except ChannelClosedByBroker as e:
        assert e.reply_code == 404, e
        c.close()
        return False


@test
def definitions(b):
    c = connect(b)
    ch = c.channel()
    ch.queue_declare("d", durable=True, arguments={"x-max-length": 3, "x-dead-letter-exchange": ""})
    ch.queue_declare("ex", durable=True, exclusive=True)
    ch.queue_declare("gone", durable=True)
    ch.exchange_declare("dx", "topic", durable=True, arguments={"alternate-exchange": "amq.fanout"})
    ch.exchange_declare("dy", "fanout", durable=True, internal=True)
    ch.exchange_declare("tx", "fanout", durable=False)
    ch.queue_bind("d", "dx", "a.*", arguments={"n": 1, "t": {"x": [True, None]}})
    ch.queue_bind("d", "dx", "b.*")
    ch.queue_unbind("d", "dx", "b.*")
    ch.exchange_bind("dy", "dx", "#")
    ch.queue_bind("d", "tx", "")
    ch.queue_bind("gone", "dx", "a.b")
    ch.queue_delete("gone")
    b.restart()
    c = connect(b)
    ch = c.channel()
    ch.queue_declare("d", durable=True, arguments={"x-max-length": 3, "x-dead-letter-exchange": ""})
    ch.exchange_declare("dx", "topic", durable=True, arguments={"alternate-exchange": "amq.fanout"})
    ch.exchange_declare("dy", "fanout", durable=True, internal=True)
    for q, yes in (("d", True), ("ex", False), ("gone", False)):
        assert there(b, lambda ch: ch.queue_declare(q, passive=True)) == yes, q
    # (since RabbitMQ keeps definitions in Khepri, exchanges stay whatever they were declared as)
    assert there(b, lambda ch: ch.exchange_declare("tx", passive=True))
    ch.basic_publish("dx", "a.b", b"1")
    ch.basic_publish("dx", "b.b", b"2")
    assert [x[2] for x in drain(ch, "d")] == ["1"]
    # the same binding once more is the same one
    ch.queue_bind("d", "dx", "a.*", arguments={"n": 1, "t": {"x": [True, None]}})
    ch.basic_publish("dx", "a.b", b"3")
    assert [x[2] for x in drain(ch, "d")] == ["3"]


@test
def messages(b):
    c = connect(b)
    ch = c.channel()
    ch.confirm_delivery()
    for q in ("a", "b"):
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, "amq.fanout")
    ch.queue_declare("t", exclusive=True)
    ch.queue_bind("t", "amq.fanout")
    props = pika.BasicProperties(delivery_mode=2, headers={"k": [1, "x"]}, content_type="text/plain", message_id="7")
    for i in range(10):
        ch.basic_publish("amq.fanout", "key", b"m%d" % i, props)
    ch.basic_publish("amq.fanout", "", b"transient")
    m = [ch.basic_get("a")[0] for _ in range(5)]
    ch.basic_ack(m[1].delivery_tag)
    ch.basic_reject(m[2].delivery_tag, requeue=False)
    ch.queue_purge("t")
    # nothing waits for an ack to be safe
    time.sleep(0.2)
    b.restart()
    ch = connect(b).channel()
    a, bb = drain(ch, "a"), drain(ch, "b")
    assert [x[2] for x in a] == ["m0"] + ["m%d" % i for i in range(3, 10)], [x[2] for x in a]
    assert [x[2] for x in bb] == ["m%d" % i for i in range(10)]
    m, p, _ = a[0]
    assert m.redelivered and m.routing_key == "key" and m.exchange == "amq.fanout"
    assert p.headers == {"k": [1, "x"]} and p.message_id == "7" and p.delivery_mode == 2
    # and they stay away once they are taken
    time.sleep(0.2)
    b.restart()
    ch = connect(b).channel()
    assert drain(ch, "a") == drain(ch, "b") == []


@test
def expiry_and_dead_letters(b):
    ch = connect(b).channel()
    ch.confirm_delivery()
    ch.queue_declare("dead", durable=True)
    ch.queue_declare("e", durable=True, arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "dead"})
    ch.basic_publish("", "e", b"soon", pika.BasicProperties(delivery_mode=2, expiration="1500"))
    ch.basic_publish("", "e", b"late", pika.BasicProperties(delivery_mode=2, expiration="600000"))
    b.kill()
    time.sleep(1.6)
    b.start()
    time.sleep(0.3)
    ch = connect(b).channel()
    assert [x[2] for x in drain(ch, "dead")] == ["soon"]
    ch.basic_publish("", "e", b"first", pika.BasicProperties(delivery_mode=2, expiration="1"))
    time.sleep(0.3)
    b.restart()
    ch = connect(b).channel()
    assert [x[2] for x in drain(ch, "e")][0] == "late"


@test
def transactions(b):
    ch = connect(b).channel()
    ch.queue_declare("tx", durable=True)
    ch.tx_select()
    ch.basic_publish("", "tx", b"1", LASTING)
    ch.basic_publish("", "tx", b"2", LASTING)
    ch.tx_commit()
    ch.basic_publish("", "tx", b"3", LASTING)
    b.restart()
    assert [x[2] for x in drain(connect(b).channel(), "tx")] == ["1", "2"]


@test
def killed_at_any_time(b):
    kill_again_and_again(b, {})


@test
def quorum_queue_killed_at_any_time(b):
    kill_again_and_again(b, {"x-queue-type": "quorum", "x-delivery-limit": -1})


def kill_again_and_again(b, arguments):
    """Publishers and a consumer at work, the broker killed again and again: nothing confirmed is lost."""
    ch = connect(b).channel()
    ch.queue_declare("k", durable=True, arguments=arguments)
    confirmed, got, lock = set(), set(), threading.Lock()
    serial = [0]
    over = threading.Event()

    def publish():
        while not over.is_set():
            try:
                ch = connect(b).channel()
                ch.confirm_delivery()
                while not over.is_set():
                    with lock:
                        serial[0] += 1
                        n = serial[0]
                    ch.basic_publish("", "k", b"%d" % n + b"." * random.randrange(3000), LASTING)
                    with lock:
                        confirmed.add(n)
            except (AMQPError, OSError):
                time.sleep(0.02)

    def consume():
        while not over.is_set():
            try:
                ch = connect(b).channel()
                ch.basic_qos(prefetch_count=20)
                for m, p, body in ch.consume("k", inactivity_timeout=0.2):
                    if over.is_set():
                        break
                    if m and random.random() < 0.7:
                        with lock:
                            got.add(int(body.split(b".")[0]))
                        ch.basic_ack(m.delivery_tag)
            except (AMQPError, OSError):
                time.sleep(0.02)

    ts = [threading.Thread(target=publish, daemon=True) for _ in range(4)] + [threading.Thread(target=consume, daemon=True)]
    for t in ts:
        t.start()
    for _ in range(12):
        time.sleep(random.uniform(0.1, 0.8))
        b.restart()
    time.sleep(0.5)
    over.set()
    for t in ts:
        t.join(10)
    b.restart()
    ch = connect(b).channel()
    left = {int(x[2].split(".")[0]) for x in drain(ch, "k")}
    lost = confirmed - got - left
    assert not lost, "lost %s of %d confirmed" % (sorted(lost)[:10], len(confirmed))
    print("      %d confirmed, %d taken, %d left" % (len(confirmed), len(got), len(left)))
    assert len(confirmed) > 200


@test
def log_stays_small(b):
    ch = connect(b).channel()
    ch.queue_declare("s", durable=True)
    ch.queue_declare("old", durable=True)
    ch.confirm_delivery()
    ch.basic_publish("", "old", b"still here", LASTING)
    body = b"x" * 100000
    c = connect(b)
    pub = c.channel()
    most = 0
    for i in range(60):
        for _ in range(100):
            pub.basic_publish("", "s", body, LASTING)
        while ch.queue_declare("s", durable=True, passive=True).method.message_count < 100:
            pass
        ch.queue_purge("s")
        most = max(most, b.data_bytes())
    print("      600 MB written, at most %d MB kept; memory %d MB" % (most >> 20, b.rss_kb() >> 10))
    assert most < 200 << 20
    b.restart()
    assert [x[2] for x in drain(connect(b).channel(), "old")] == ["still here"]


@test
def second_broker(b):
    r = subprocess.run(b.command()[:1] + ["--port", "1", "--data", b.data], capture_output=True, timeout=10)
    assert r.returncode == 1 and b"another broker" in r.stdout, r
    assert b.alive()


@test
def asked_to_stop(b):
    """SIGTERM and SIGINT stop it in good order; SIGHUP and SIGTSTP do nothing."""
    for number, code in ((signal.SIGTERM, 0), (signal.SIGINT, 130)):
        c = connect(b)
        ch = c.channel()
        ch.queue_declare("kept", durable=True)
        ch.basic_publish("", "kept", b"x", LASTING)
        for n in (signal.SIGHUP, signal.SIGTSTP): b.process.send_signal(n)
        time.sleep(0.2)
        assert ch.queue_declare("kept", passive=True).method.message_count >= 1
        b.process.send_signal(number)
        assert b.process.wait(10) == code, b.process.returncode
        b.start()
    c = connect(b)
    assert len(drain(c.channel(), "kept")) == 2
    c.close()


@test
def damage(b):
    """A cut end is what a crash leaves and is dropped; damage before the end is not, and the broker says so."""
    ch = connect(b).channel()
    ch.confirm_delivery()
    ch.queue_declare("x", durable=True)
    ch.basic_publish("", "x", b"one", LASTING)
    b.kill()
    last = sorted(f for f in os.listdir(b.data) if f.endswith(".log"))[-1]
    with open(os.path.join(b.data, last), "ab") as f:
        f.write(b"\0\0\1\0half a record")
    b.start()
    ch = connect(b).channel()
    ch.confirm_delivery()
    ch.basic_publish("", "x", b"two", LASTING)
    b.restart()
    assert [x[2] for x in drain(connect(b).channel(), "x")] == ["one", "two"]
    time.sleep(0.2)
    b.kill()
    with open(os.path.join(b.data, last), "r+b") as f:
        f.seek(20)
        f.write(b"!!!")
    r = subprocess.run(b.command(), capture_output=True, timeout=10)
    assert r.returncode == 1 and b"is damaged at byte" in r.stdout, r


def run(t):
    b = None
    try:
        b = Broker("/dev/null")
        t(b)
        print("ok    " + t.__name__, flush=True)
        return 0
    except (Exception, KeyboardInterrupt):
        print("FAIL  " + t.__name__ + "\n" + traceback.format_exc(limit=-3), flush=True)
        return 1
    finally:
        if b:
            b.stop()


if __name__ == "__main__":
    # each test has a broker of its own, so they can all run at once
    names = sys.argv[1:]
    if len(names) == 1:
        sys.exit(run(next(t for t in TESTS if t.__name__ == names[0])))
    ps = [subprocess.Popen([sys.executable, "-W", "ignore", __file__, t.__name__]) for t in TESTS
          if not names or t.__name__ in names]
    failed, end = 0, time.time() + 60
    for p in ps:
        try:
            failed += p.wait(max(0.1, end - time.time())) != 0
        except subprocess.TimeoutExpired:
            failed += 1
            print("FAIL  %s: still not done" % p.args[-1])
            p.send_signal(signal.SIGINT)
            p.wait(15)
    print("%d failed" % failed)
    sys.exit(failed != 0)
