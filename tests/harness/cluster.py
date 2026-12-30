#!/usr/bin/env python3
"""Clusters of several nodes on this machine, as pika sees them. Needs `pip install pika`; run tools/build.sh first."""
import base64, json, os, random, signal, socket, sys, threading, time, traceback, urllib.parse, urllib.request
import pika
from pika.exceptions import AMQPError, ChannelClosedByBroker, NackError, UnroutableError
from broker import Broker
from ports import free_port

TESTS = []
Q = {"x-queue-type": "quorum"}
LOGS = None


def test(f):
    TESTS.append(f)
    return f


class Proxy:
    """What goes from one node to another; `cut` holds it back without closing anything, as a broken network does: what was under way
    comes later or, when a node has given the connection up by then, never. (No connection goes on with something missing.)
    `hang_up` closes too, so that the nodes notice at once."""

    def __init__(self, to):
        self.to, self.cut, self.open = to, False, []
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                a, _ = self.listener.accept()
            except OSError:
                return
            if self.cut:
                a.close()
                continue
            try:
                b = socket.create_connection(("127.0.0.1", self.to))
            except OSError:
                a.close()
                continue
            self.open = [s for s in self.open if s.fileno() >= 0] + [a, b]
            for x, y in ((a, b), (b, a)):
                threading.Thread(target=self.pump, args=(x, y), daemon=True).start()

    def pump(self, x, y):
        try:
            while True:
                data = x.recv(65536)
                if not data:
                    break
                while self.cut:
                    time.sleep(0.005)
                y.sendall(data)
        except OSError:
            pass
        for s in (x, y):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def hang_up(self):
        self.cut = True
        for s in self.open:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.open = []

    def close(self):
        self.listener.close()


class Node(Broker):
    def __init__(self, cluster, i, extra=""):
        self.cluster, self.i, self.name = cluster, i, "rabbit-%d@localhost" % i
        self.node_port, self.extra = cluster.ports[i], extra
        self.port = free_port()
        import tempfile
        self.home = tempfile.mkdtemp(prefix="loup-rabbitmq-")
        self.data = os.path.join(self.home, "data")
        self.log = open(os.path.join(LOGS, "node%d.log" % i) if LOGS else os.devnull, "a")
        conf = os.path.join(self.home, "rabbitmq.conf")
        with open(conf, "w") as f:
            for j in range(0 if cluster.apart else cluster.size):
                f.write("cluster_formation.classic_config.nodes.%d = rabbit-%d@localhost:%d\n" % (j + 1, j, cluster.port_for(i, j)))
            f.write(cluster.conf + extra)
            if cluster.management:
                self.management_port = free_port()
                f.write("management.tcp.port = %d\nmanagement.tcp.ip = 127.0.0.1\n" % self.management_port)
            if cluster.streams:
                self.stream_port = free_port()
                f.write("stream.listeners.tcp.1 = 127.0.0.1:%d\nstream.advertised_host = host-%d\n" % (self.stream_port, i))
        self.options = ["--config", conf]

    def environment(self):
        e = dict(os.environ)
        e.update(RABBITMQ_NODENAME=self.name, RABBITMQ_DIST_PORT=str(self.node_port), RABBITMQ_ERLANG_COOKIE=self.cluster.cookie,
                 RABBITMQ_ADVANCED_CONFIG_FILE=os.path.join(self.home, "advanced.config"))
        plugins = ["rabbitmq_management"] * self.cluster.management + ["rabbitmq_stream"] * self.cluster.streams + self.cluster.plugins
        if plugins:
            e["RABBITMQ_ENABLED_PLUGINS"] = ",".join(plugins)
        return e

    def connect(self, **kw):
        return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", self.port, **kw))

    def kill(self):
        assert self.alive(), self.name + " stopped by itself"
        super().kill()

    def pause(self):
        self.process.send_signal(signal.SIGSTOP)

    def go_on(self):
        self.process.send_signal(signal.SIGCONT)


class Cluster:
    def __init__(self, size=3, conf="", proxied=False, start=True, apart=False, management=False, streams=False, plugins=()):
        self.plugins = list(plugins)
        self.management, self.streams = management, streams
        # apart: each node begins as a cluster of its own
        self.apart = apart
        self.size, self.conf, self.cookie = size, conf, "a secret for tests"
        self.ports = [free_port() for _ in range(size)]
        # the port that node i uses for node j
        self.proxies = {}
        if proxied:
            self.proxies = {(i, j): Proxy(self.ports[j]) for i in range(size) for j in range(size) if i != j}
        self.nodes = [Node(self, i) for i in range(size)]
        if start:
            try:
                self.start()
            except Exception:
                self.stop()
                raise

    def port_for(self, i, j):
        return self.proxies[i, j].port if (i, j) in self.proxies else self.ports[j]

    def start(self):
        for n in self.nodes:
            n.launch()
        for n in self.nodes:
            n.wait()

    def cut(self, i, hang_up=False):
        for (a, b), p in self.proxies.items():
            if i in (a, b):
                p.cut = True
                if hang_up:
                    p.hang_up()

    def heal(self):
        for p in self.proxies.values():
            p.cut = False

    def stop(self):
        for n in self.nodes:
            if hasattr(n, "process"):
                n.go_on() if n.alive() else None
                n.stop()
        for p in self.proxies.values():
            p.close()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.stop()


def until(f, want=True, seconds=10):
    end = time.time() + seconds
    while True:
        try:
            got = f()
        except (AMQPError, OSError) as e:
            got = e
        if got == want:
            return
        if time.time() > end:
            raise AssertionError("%r is not %r" % (got, want))
        time.sleep(0.05)


def refused(code, text, f):
    try:
        f()
    except (ChannelClosedByBroker, pika.exceptions.ConnectionClosedByBroker) as e:
        assert e.reply_code == code and text in e.reply_text, (e.reply_code, e.reply_text)
        return
    raise AssertionError("not refused: " + text)


def bodies(ch, q):
    out = []
    while True:
        m, p, b = ch.basic_get(q, auto_ack=True)
        if m is None:
            return out
        out.append(b.decode())


def count(ch, q):
    return ch.queue_declare(q, passive=True).method.message_count


@test
def definitions_are_everywhere():
    with Cluster() as c:
        chs = [n.connect().channel() for n in c.nodes]
        chs[0].exchange_declare("x", "topic", durable=True)
        chs[1].queue_declare("q", durable=True, arguments=Q)
        until(lambda: count(chs[2], "q"), 0)
        chs[2].queue_bind("q", "x", "a.*")
        for i, ch in enumerate(chs):
            ch.confirm_delivery()
            until(lambda: ch.basic_publish("x", "a.b", b"%d" % i, mandatory=True), None)
        until(lambda: count(chs[0], "q"), 3)
        assert sorted(bodies(chs[2], "q")) == ["0", "1", "2"]


@test
def classic_queue_on_another_node():
    with Cluster() as c:
        a, b = c.nodes[0].connect(), c.nodes[1].connect()
        ca, cb = a.channel(), b.channel()
        ca.queue_declare("q", durable=True)
        cb.confirm_delivery()
        until(lambda: count(cb, "q"), 0)
        for i in range(10):
            cb.basic_publish("", "q", b"%d" % i, pika.BasicProperties(delivery_mode=2, headers={"n": i}), mandatory=True)
        assert count(ca, "q") == 10 and count(cb, "q") == 10
        m, p, body = cb.basic_get("q")
        assert (body, p.headers, m.redelivered, m.message_count) == (b"0", {"n": 0}, False, 9), (body, p, m)
        cb.basic_nack(m.delivery_tag, requeue=True)
        m, p, body = cb.basic_get("q")
        assert (body, p.headers, m.redelivered) == (b"0", {"n": 0}, True), (body, p, m)
        cb.basic_ack(m.delivery_tag)
        # a consumer with a prefetch, and what it had comes back when it goes
        cb.basic_qos(prefetch_count=3)
        got = []
        tag = cb.basic_consume("q", lambda ch, m, p, body: got.append((m.delivery_tag, body)))
        b.process_data_events(0.3)
        assert [x[1] for x in got] == [b"1", b"2", b"3"], got
        cb.basic_ack(got[1][0], multiple=True)
        b.process_data_events(0.3)
        assert [x[1] for x in got] == [b"1", b"2", b"3", b"4", b"5"], got
        assert ca.queue_declare("q", passive=True).method.consumer_count == 1
        b.close()
        until(lambda: count(ca, "q"), 7)
        assert bodies(ca, "q") == ["3", "4", "5", "6", "7", "8", "9"]
        b = c.nodes[1].connect(); cb = b.channel()
        for i in range(4):
            cb.basic_publish("", "q", b"x")
        until(lambda: count(cb, "q"), 4)
        refused(406, "not empty", lambda: cb.queue_delete("q", if_empty=True))
        cb = b.channel()
        assert cb.queue_purge("q").method.message_count == 4
        tag = ca.basic_consume("q", lambda *a: None, exclusive=True)
        refused(403, "in exclusive use", lambda: cb.basic_consume("q", lambda *a: None))
        cb = b.channel()
        refused(406, "in use", lambda: cb.queue_delete("q", if_unused=True))
        cb = b.channel()
        ca.basic_cancel(tag)
        gone = []
        ca.add_on_cancel_callback(gone.append)
        ca.basic_consume("q", lambda *a: None)
        assert cb.queue_delete("q").method.message_count == 0
        until(lambda: a.process_data_events(0.1) or len(gone), 1)


@test
def an_unused_queue_goes_first():
    """Who declares an auto-delete queue of another node that just lost its last consumer gets a new one, not the one that is about to go."""
    spec, frame = pika.spec, pika.frame.Method
    with Cluster() as c:
        home = c.nodes[0].connect().channel()
        for i in range(20):
            w, name = c.nodes[1].connect(), "unused-%d" % i
            one, two, gone, got = w.channel(), w.channel(), [], []
            two.add_on_cancel_callback(gone.append)
            home.queue_declare(name, durable=True, auto_delete=True, arguments={"x-max-length": 5})
            until(lambda: count(w.channel(), name), 0)
            one.basic_consume(name, lambda *a: None)
            until(lambda: home.queue_declare(name, passive=True).method.consumer_count, 1)
            # all at once: node 1 does not know yet that the queue goes when it reads the second declaration
            w._impl._transport.write(b"".join(frame(n, m).marshal() for n, m in [
                (one.channel_number, spec.Channel.Close(200, "", 0, 0)),
                (two.channel_number, spec.Queue.Declare(queue=name, durable=True, auto_delete=True, nowait=True)),
                (two.channel_number, spec.Basic.Publish(routing_key=name))]) + pika.frame.Header(two.channel_number, 0, spec.BasicProperties()).marshal())
            two.basic_consume(name, lambda ch, m, p, b: got.append(b), auto_ack=True)
            until(lambda: (w.process_data_events(0.01), bool(got or gone))[1])
            assert got == [b""] and not gone, (i, got, gone)
            w._impl._transport.abort()
        # one that stays is as strict as any other
        home.queue_declare("stays", durable=True, auto_delete=True, arguments={"x-max-length": 5})
        w = c.nodes[1].connect()
        until(lambda: count(w.channel(), "stays"), 0)
        assert w.channel().queue_declare("stays", durable=True, auto_delete=True, arguments={"x-max-length": 5}).method.message_count == 0
        refused(406, "inequivalent arg 'x-max-length'", lambda: w.channel().queue_declare("stays", durable=True, auto_delete=True))
        refused(406, "inequivalent arg 'auto_delete'", lambda: w.channel().queue_declare("stays", durable=True, arguments={"x-max-length": 5}))


@test
def many_messages_through_another_node():
    with Cluster() as c:
        a, b = c.nodes[0].connect(), c.nodes[2].connect()
        ca, cb = a.channel(), b.channel()
        ca.queue_declare("q", durable=True)
        until(lambda: count(cb, "q"), 0)
        n = 30000
        at = time.time()
        for i in range(n):
            cb.basic_publish("", "q", b"%d" % i)
        until(lambda: count(cb, "q"), n, 30)
        sent = time.time()
        for auto in (False, True):
            got = []
            def take(ch, m, p, body):
                got.append(int(body))
                if not auto:
                    ch.basic_ack(m.delivery_tag) if len(got) <= n // 2 else None
                if len(got) == n // 2 or len(got) == n:
                    ch.stop_consuming()
            cb.basic_consume("q", take, auto_ack=auto)
            cb.start_consuming()
            assert got[:n // 2] == list(range(n // 2 * auto, n // 2 * auto + n // 2)), (len(got), got[:5], got[-5:])
            if not auto:
                b.close(); b = c.nodes[2].connect(); cb = b.channel()
                until(lambda: count(cb, "q"), n // 2)
        print("   %d/s in, %d/s out" % (n / (sent - at), n / (time.time() - sent)))


@test
def node_of_a_classic_queue_goes():
    with Cluster() as c:
        a, b = c.nodes[1].connect(), c.nodes[2].connect()
        ca, cb = a.channel(), b.channel()
        ca.queue_declare("q", durable=True)
        ca.queue_declare("mine", exclusive=True)
        cb.confirm_delivery()
        until(lambda: count(cb, "q"), 0)
        until(lambda: cb.basic_publish("", "q", b"kept", pika.BasicProperties(delivery_mode=2), mandatory=True), None)
        gone = []
        cb.add_on_cancel_callback(gone.append)
        other = b.channel()
        other.add_on_cancel_callback(gone.append)
        other.basic_qos(prefetch_count=1)
        other.basic_consume("q", lambda *a: None)
        b.process_data_events(0.2)
        c.nodes[1].kill()
        until(lambda: b.process_data_events(0.1) or len(gone), 1)
        try:
            cb.basic_publish("", "q", b"lost")
            raise AssertionError("confirmed by nobody")
        except NackError:
            pass
        refused(404, "home node 'rabbit-1@localhost' of durable queue 'q' in vhost '/' is down or inaccessible", lambda: count(cb, "q"))
        c.nodes[1].start()
        until(lambda: count(b.channel(), "q"), 1)
        assert bodies(b.channel(), "q") == ["kept"]
        refused(404, "no queue 'mine'", lambda: count(b.channel(), "mine"))


@test
def classic_queue_filled_while_its_node_starts():
    """What the log has for a queue comes back before anything from another node does, or the two would share their places."""
    with Cluster(3) as c:
        a, b = c.nodes[0], c.nodes[1]
        ca = a.connect()
        ca.channel().queue_declare("q", durable=True)
        ca.close()
        sent, over = [0] * 4, []

        def publish(k):
            conn = b.connect()
            while not over:
                # (again at once: some of it is on its way before the node is ready)
                try:
                    ch = conn.channel()
                    ch.confirm_delivery()
                    while not over:
                        ch.basic_publish("", "q", b"%d-%d" % (k, sent[k]), pika.BasicProperties(delivery_mode=2), mandatory=True)
                        sent[k] += 1
                except AMQPError:
                    if conn.is_closed: conn = b.connect()
            conn.close()
        all = [threading.Thread(target=publish, args=(k,), daemon=True) for k in range(4)]
        for x in all: x.start()
        for _ in range(8):
            before = list(sent)
            a.kill()
            a.start()
            until(lambda: all_grew(before, sent))
        over.append(True)
        for x in all: x.join(10)
        conn, got = a.connect(), set()
        ch = conn.channel()
        for m, _, body in ch.consume("q", inactivity_timeout=3, auto_ack=True):
            if m is None: break
            got.add(body)
        missing = [b"%d-%d" % (k, i) for k in range(4) for i in range(sent[k]) if b"%d-%d" % (k, i) not in got]
        assert not missing, (len(missing), missing[:10], sent)


def all_grew(before, now): return all(y > x + 5 for x, y in zip(before, now))


@test
def direct_reply_to_between_nodes():
    with Cluster() as c:
        a, b = c.nodes[0].connect(), c.nodes[1].connect()
        ca, cb = a.channel(), b.channel()
        ca.queue_declare("asks", durable=True, arguments=Q)
        until(lambda: count(cb, "asks"), 0)
        got = []
        ca.basic_consume("amq.rabbitmq.reply-to", lambda ch, m, p, body: got.append(body), auto_ack=True)
        ca.basic_publish("", "asks", b"?", pika.BasicProperties(reply_to="amq.rabbitmq.reply-to"))
        until(lambda: count(cb, "asks"), 1)
        m, p, body = cb.basic_get("asks", auto_ack=True)
        cb.queue_declare(p.reply_to, passive=True)
        cb.basic_publish("", p.reply_to, b"!", mandatory=True)
        until(lambda: a.process_data_events(0.1) or got, [b"!"])


@test
def leader_of_a_quorum_queue_goes():
    with Cluster() as c:
        a = c.nodes[0].connect(); ca = a.channel()
        ca.queue_declare("q", durable=True, arguments=Q)
        b = c.nodes[1].connect(); cb = b.channel(); cb.confirm_delivery()
        until(lambda: count(cb, "q"), 0)
        for i in range(100):
            cb.basic_publish("", "q", b"%d" % i)
        got = []
        cc = b.channel()
        cc.basic_qos(prefetch_count=10)
        cc.basic_consume("q", lambda ch, m, p, body: got.append((m.delivery_tag, m.redelivered, body)))
        b.process_data_events(0.3)
        assert len(got) == 10
        c.nodes[0].kill()
        at = time.time()
        cb.basic_publish("", "q", b"100")
        print("   the first confirm after the leader went took %.2f s" % (time.time() - at))
        # the consumer goes on where it was
        while len(got) < 101:
            cc.basic_ack(got[-1][0], multiple=True)
            b.process_data_events(0.1)
            assert time.time() - at < 20, len(got)
        cc.basic_ack(got[-1][0], multiple=True)
        assert [int(x[2]) for x in got] == list(range(101)) and not any(x[1] for x in got)
        until(lambda: count(cb, "q"), 0)
        c.nodes[0].start()
        a = c.nodes[0].connect(); ca = a.channel()
        assert count(ca, "q") == 0


@test
def without_a_majority_nothing_is_confirmed():
    with Cluster() as c:
        a = c.nodes[0].connect(); ca = a.channel(); ca.confirm_delivery()
        ca.queue_declare("q", durable=True, arguments=Q)
        ca.basic_publish("", "q", b"1")
        c.nodes[1].kill(); c.nodes[2].kill()
        done = []
        def more():
            ca.basic_publish("", "q", b"2")
            done.append(1)
        t = threading.Thread(target=more, daemon=True); t.start()
        time.sleep(3)
        assert not done
        c.nodes[1].start()
        t.join(15)
        assert done
        assert bodies(c.nodes[1].connect().channel(), "q") == ["1", "2"]


@test
def cluster_restarts():
    with Cluster() as c:
        ca = c.nodes[0].connect().channel(); ca.confirm_delivery()
        ca.queue_declare("q", durable=True, arguments=Q)
        ca.queue_declare("k", durable=True)
        for i in range(50):
            ca.basic_publish("", "q", b"%d" % i)
            ca.basic_publish("", "k", b"%d" % i, pika.BasicProperties(delivery_mode=2))
        for n in c.nodes:
            n.kill()
        at = time.time()
        c.start()
        print("   all nodes were back after %.1f s" % (time.time() - at))
        cb = c.nodes[2].connect().channel()
        until(lambda: count(cb, "q"), 50)
        assert bodies(cb, "k") == [str(i) for i in range(50)] == bodies(cb, "q")


@test
def cut_off_node():
    with Cluster(proxied=True) as c:
        a, b = c.nodes[0].connect(), c.nodes[2].connect()
        ca, cb = a.channel(), b.channel()
        ca.confirm_delivery(); cb.confirm_delivery()
        ca.queue_declare("q", durable=True, arguments=Q)
        until(lambda: count(cb, "q"), 0)
        ca.basic_publish("", "q", b"0")
        c.cut(0)
        at = time.time()
        # the others go on without it
        cb.basic_publish("", "q", b"1")
        print("   the others went on after %.1f s" % (time.time() - at))
        cb.queue_declare("new", durable=True, arguments=Q)
        done = []
        t = threading.Thread(target=lambda: (ca.basic_publish("", "q", b"2"), done.append(1)), daemon=True)
        t.start()
        time.sleep(1)
        assert not done
        c.heal()
        t.join(20)
        assert done
        until(lambda: count(cb, "q"), 3)
        assert bodies(cb, "q") == ["0", "1", "2"]
        until(lambda: count(c.nodes[0].connect().channel(), "new"), 0)


@test
def other_cookie_and_lost_data():
    with Cluster(start=False) as c:
        c.nodes[0].launch(); c.nodes[1].launch(); c.nodes[2].launch()
        for n in c.nodes:
            n.wait()
        n = c.nodes[2]
        n.kill()
        was, c.cookie = c.cookie, "another one"
        n.launch()
        time.sleep(1.5)
        try:
            socket.create_connection(("127.0.0.1", n.port), 1).close()
            raise AssertionError("it let clients in")
        except OSError:
            pass
        n.kill()
        c.cookie = was
        n.start()
        n.kill()
        import shutil
        shutil.rmtree(n.data)
        n.launch()
        time.sleep(1.5)
        text = open(n.log.name).read() if LOGS else "its data is gone"
        assert "its data is gone" in text
        assert n.alive()
        # the others do not mind
        ch = c.nodes[0].connect().channel()
        ch.queue_declare("q", durable=True, arguments=Q)


@test
def queues_are_spread():
    with Cluster(size=5, conf="queue_leader_locator = balanced\n") as c:
        chs = [n.connect().channel() for n in c.nodes]
        for i in range(10):
            chs[0].queue_declare("k%d" % i, durable=True)
            chs[0].queue_declare("q%d" % i, durable=True, arguments=Q)
        for ch in chs:
            until(lambda: count(ch, "q9"), 0)
        # each classic queue is on one node: when one of five goes, two of ten do
        c.nodes[4].kill()
        time.sleep(0.5)
        gone = 0
        for i in range(10):
            try:
                count(c.nodes[0].connect().channel(), "k%d" % i)
            except ChannelClosedByBroker:
                gone += 1
        assert gone == 2, gone
        ch = c.nodes[1].connect().channel(); ch.confirm_delivery()
        for i in range(10):
            ch.basic_publish("", "q%d" % i, b"x")


@test
def dead_letters_between_nodes():
    with Cluster() as c:
        a, b, d = [n.connect() for n in c.nodes]
        ca, cb, cd = a.channel(), b.channel(), d.channel()
        ca.exchange_declare("dlx", "fanout", durable=True)
        ca.queue_declare("classic dead", durable=True)
        cb.queue_declare("quorum dead", durable=True, arguments=Q)
        until(lambda: count(cd, "classic dead"), 0)
        cd.queue_bind("classic dead", "dlx"); cd.queue_bind("quorum dead", "dlx")
        dl = {"x-dead-letter-exchange": "dlx"}
        cb.queue_declare("classic", durable=True, arguments=dict(dl, **{"x-message-ttl": 50}))
        cb.queue_declare("quorum", durable=True, arguments=dict(dl, **Q, **{
            "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish"}))
        until(lambda: count(cd, "quorum"), 0)
        for i in range(20):
            cd.basic_publish("", "classic", b"c%d" % i)
            cd.basic_publish("", "quorum", b"q%d" % i)
        for i in range(20):
            until(lambda: cd.basic_get("quorum")[0] is not None, True)
        cd.basic_nack(0, multiple=True, requeue=False)
        want = sorted(["c%d" % i for i in range(20)] + ["q%d" % i for i in range(20)])
        for ch, q in ((ca, "quorum dead"), (cb, "classic dead")):
            until(lambda: count(ch, q), 40)
            assert sorted(bodies(ch, q)) == want


@test
def slow_consumer_on_another_node():
    with Cluster() as c:
        a, b = c.nodes[0].connect(), c.nodes[1].connect()
        ca, cb = a.channel(), b.channel()
        big = b"x" * 100000
        for q in ("k", "q"):
            ca.queue_declare(q, durable=True, arguments=Q if q == "q" else None)
            for i in range(600):
                ca.basic_publish("", q, b"%d " % i + big)
            until(lambda: count(cb, q), 600)
        for q in ("k", "q"):
            con = c.nodes[1].connect(heartbeat=0); ch = con.channel()
            got = []
            ch.basic_consume(q, lambda ch, m, p, body: got.append(int(body.split()[0])), auto_ack=True)
            time.sleep(1.5)
            memory = [int(open("/proc/%d/statm" % n.process.pid).read().split()[1]) * 4 >> 10 for n in c.nodes]
            # others are served meanwhile
            at = time.time(); cb.queue_declare("other" + q, durable=True); assert time.time() - at < 1
            end = time.time() + 20
            while len(got) < 600 and time.time() < end:
                con.process_data_events(0.1)
            assert got == list(range(600))
            print("   %s: %s MB while it did nothing" % (q, memory))


@test
def exclusive_and_named_users():
    with Cluster() as c:
        a, b = c.nodes[0].connect(), c.nodes[1].connect()
        ca, cb = a.channel(), b.channel()
        ca.queue_declare("mine", exclusive=True)
        for f in (lambda ch: ch.queue_declare("mine", passive=True), lambda ch: ch.basic_consume("mine", print), lambda ch: ch.queue_delete("mine")):
            time.sleep(0.05)
            refused(405, "exclusive", lambda: f(b.channel()))
        a.close()
        time.sleep(0.2)
        refused(404, "no queue 'mine'", lambda: b.channel().queue_declare("mine", passive=True))
        # one connection's queue is known to all, and goes with its node
        a = c.nodes[2].connect(); a.channel().queue_declare("other", exclusive=True)
        c.nodes[2].kill()
        time.sleep(0.3)
        c.nodes[2].start()
        until(lambda: gone(c.nodes[0], "other"), True)


def gone(node, q):
    con = node.connect()
    try:
        con.channel().queue_declare(q, passive=True)
        return False
    except ChannelClosedByBroker as e:
        return e.reply_code == 404 and "no queue" in e.reply_text
    finally:
        con.close()


@test
def behind_by_a_snapshot():
    with Cluster() as c:
        ca = c.nodes[0].connect().channel()
        ca.queue_declare("q", durable=True, arguments=Q)
        until(lambda: count(c.nodes[2].connect().channel(), "q"), 0)
        ca.confirm_delivery()
        ca.basic_publish("", "q", b"first")
        c.nodes[2].kill()
        fast = c.nodes[0].connect().channel()
        for i in range(30000):
            fast.basic_publish("", "q", b"%d" % i, pika.BasicProperties(delivery_mode=2))
            if i % 3 == 0:
                fast.basic_get("q", auto_ack=True) if i % 300 == 0 else None
        until(lambda: count(fast, "q") > 29000, True)
        for i in range(2500):
            fast.queue_declare("t", durable=True); fast.queue_delete("t")
        fast.queue_declare("late", durable=True, arguments=Q)
        fast.basic_publish("", "late", b"l")
        left = count(ca, "q")
        c.nodes[2].start()
        cb = c.nodes[2].connect().channel()
        until(lambda: count(cb, "late"), 1)
        # it is as good as the others: without the first it leads or follows
        time.sleep(1)
        c.nodes[0].kill()
        until(lambda: count(cb, "q"), left)
        got = []
        for m, p, b in cb.consume("q", auto_ack=True, inactivity_timeout=5):
            if m is None:
                break
            got.append(b.decode())
            if len(got) == left:
                break
        cb.cancel()
        assert len(got) == left and got == [str(i) for i in range(30000 - left, 30000)], (len(got), left, got[:3], got[-3:])
        assert bodies(cb, "late") == ["l"]


@test
def management_of_a_cluster():
    """Any node's API shows what is on the others, and does what it is asked to there."""
    def api(n, method, path, body=None):
        r = urllib.request.Request("http://127.0.0.1:%d/api%s" % (n.management_port, path), method=method,
                                   data=None if body is None else json.dumps(body).encode(),
                                   headers={"authorization": "Basic " + base64.b64encode(b"guest:guest").decode(),
                                            "content-type": "application/json"})
        with urllib.request.urlopen(r, timeout=10) as a:
            text = a.read()
            return json.loads(text) if text else None
    c = Cluster(conf="collect_statistics_interval = 500\n", management=True)
    try:
        conns = [n.connect() for n in c.nodes]
        for i, x in enumerate(conns):
            h = x.channel()
            h.queue_declare("c%d" % i, durable=True)
            h.queue_declare("q%d" % i, durable=True, arguments={"x-queue-type": "quorum"})
            for _ in range(i + 1):
                h.basic_publish("", "c%d" % i, b"x" * 10)
                h.basic_publish("", "q%d" % i, b"x" * 10)
        names = [n.name for n in c.nodes]
        for n in c.nodes:
            until(lambda: api(n, "GET", "/overview")["queue_totals"].get("messages"), 12)
            o = api(n, "GET", "/overview")
            assert o["object_totals"] == {"connections": 3, "channels": 3, "queues": 6, "exchanges": 7, "consumers": 0}, o["object_totals"]
            assert [(x["name"], x["running"]) for x in api(n, "GET", "/nodes")] == [(m, True) for m in names]
            assert all(x["mem_used"] > 0 for x in api(n, "GET", "/nodes")), "facts of the other nodes too"
            got = {q["name"]: (q["messages"], q.get("node") or q["leader"]) for q in api(n, "GET", "/queues")}
            assert {k: v[0] for k, v in got.items()} == {"c0": 1, "c1": 2, "c2": 3, "q0": 1, "q1": 2, "q2": 3}, got
            assert [got["c%d" % i][1] for i in range(3)] == names, got
            assert sorted(x["node"] for x in api(n, "GET", "/connections")) == names
        # a message, a purge and a connection of another node
        m = api(c.nodes[0], "POST", "/queues/%2F/c2/get", {"count": 5, "ackmode": "ack_requeue_true", "encoding": "auto"})
        assert [x["payload"] for x in m] == ["x" * 10] * 3, m
        api(c.nodes[0], "DELETE", "/queues/%2F/c1/contents")
        until(lambda: api(c.nodes[2], "GET", "/queues/%2F/c1")["messages"], 0)
        there = [x["name"] for x in api(c.nodes[0], "GET", "/connections") if x["node"] == names[1]]
        api(c.nodes[0], "DELETE", "/connections/" + urllib.parse.quote(there[0], safe=""))
        try:
            conns[1].process_data_events(5)
            raise AssertionError("still open")
        except AMQPError as e:
            assert "management plugin" in str(e), e
        until(lambda: api(c.nodes[0], "GET", "/overview")["object_totals"]["connections"], 2)
        # one is gone
        c.nodes[2].kill()
        until(lambda: [x["running"] for x in api(c.nodes[0], "GET", "/nodes")], [True, True, False], 15)
        assert "c2" in [q["name"] for q in api(c.nodes[0], "GET", "/queues")]
    finally:
        c.stop()


@test
def definitions_without_a_majority():
    with Cluster(size=2) as c:
        ch = c.nodes[0].connect().channel()
        ch.queue_declare("q", durable=True)
        c.nodes[1].kill()
        # what is there still works
        ch.confirm_delivery()
        ch.basic_publish("", "q", b"x")
        assert bodies(ch, "q") == ["x"]
        at = time.time()
        try:
            ch.queue_declare("new", durable=True)
            raise AssertionError("declared")
        except (ChannelClosedByBroker, pika.exceptions.ConnectionClosedByBroker) as e:
            print("   after %.0f s: %d %s" % (time.time() - at, e.reply_code, e.reply_text))
        c.nodes[1].start()
        until(lambda: c.nodes[0].connect().channel().queue_declare("new", durable=True).method.queue, "new")


def nothing_is_lost(c, trouble, consumers=1):
    """Three publishers and a consumer go from node to node while there is `trouble`. Nothing that was confirmed may be lost."""
    ch = c.nodes[0].connect().channel()
    ch.queue_declare("q", durable=True, arguments=dict(Q, **{"x-delivery-limit": -1}))
    until(lambda: count(c.nodes[2].connect().channel(), "q"), 0)
    stop, confirmed, seen, lock = threading.Event(), set(), {}, threading.Lock()
    def publish(k):
        i = 0
        while not stop.is_set():
            try:
                ch = random.choice(c.nodes).connect(socket_timeout=2, blocked_connection_timeout=20).channel()
                ch.confirm_delivery()
                while not stop.is_set():
                    i += 1
                    ch.basic_publish("", "q", b"%d-%d" % (k, i), mandatory=True)
                    confirmed.add("%d-%d" % (k, i))
            except (AMQPError, OSError, UnroutableError, NackError):
                time.sleep(0.05)
    def consume():
        while not stop.is_set():
            try:
                con = random.choice(c.nodes).connect(socket_timeout=2)
                ch = con.channel()
                ch.basic_qos(prefetch_count=50)
                def take(ch, m, p, body):
                    with lock:
                        seen[body.decode()] = seen.get(body.decode(), 0) + 1
                    ch.basic_ack(m.delivery_tag)
                ch.basic_consume("q", take)
                while not stop.is_set():
                    con.process_data_events(0.2)
                # (what it has and did not look at goes back)
                con.close()
            except (AMQPError, OSError):
                time.sleep(0.05)
    ts = [threading.Thread(target=publish, args=(k,), daemon=True) for k in range(3)] + [threading.Thread(target=consume, daemon=True) for _ in range(consumers)]
    for t in ts:
        t.start()
    trouble()
    time.sleep(1)
    stop.set()
    for t in ts:
        t.join(30)
    assert not any(t.is_alive() for t in ts), "someone hangs"
    ch = c.nodes[0].connect().channel()
    until(lambda: count(ch, "q") >= 0)
    end = time.time() + 40
    while confirmed - set(seen) and time.time() < end:
        for m, p, b in ch.consume("q", auto_ack=True, inactivity_timeout=1):
            if m is None:
                break
            seen[b.decode()] = seen.get(b.decode(), 0) + 1
        ch.cancel()
    missing = confirmed - set(seen)
    print("   %d confirmed, %d of them seen more than once" % (len(confirmed), sum(1 for x in confirmed if seen.get(x, 0) > 1)))
    assert not missing, (len(missing), sorted(missing)[:10])
    assert len(confirmed) > 200
    assert all(n.alive() for n in c.nodes), "a node stopped by itself"


@test
def nodes_are_killed_at_any_time():
    """Of three nodes one at a time is killed and started again."""
    with Cluster() as c:
        def trouble():
            for _ in range(8):
                time.sleep(random.uniform(0.3, 1.5))
                n = random.choice(c.nodes)
                n.kill()
                time.sleep(random.uniform(0, 1))
                n.start()
        nothing_is_lost(c, trouble)


@test
def nodes_are_cut_off_and_killed():
    """One is cut off and falls behind. When it is back, one of the others is killed at once: it must not lead before it
    has what the others confirmed."""
    with Cluster(proxied=True) as c:
        def trouble():
            for _ in range(10):
                behind, other = random.sample(range(3), 2)
                c.cut(behind, hang_up=True)
                time.sleep(random.uniform(0.3, 1.5))
                if random.random() < 0.7:
                    c.nodes[other].kill()
                    c.heal()
                    time.sleep(random.uniform(0.2, 1.5))
                    c.nodes[other].start()
                c.heal()
                time.sleep(random.uniform(0, 1))
        # (without a consumer, all of it has to be there in the end)
        nothing_is_lost(c, trouble, consumers=0)


if __name__ == "__main__":
    sys.stdout.reconfigure(line_buffering=True)
    args = sys.argv[1:]
    for d in [x for x in args if os.path.isdir(x)]:
        LOGS = d
        args.remove(d)
    args = [x for x in args if x != "all"]
    unknown = set(args) - {t.__name__ for t in TESTS}
    if unknown: sys.exit("no such test: " + ", ".join(sorted(unknown)))
    failed = 0
    for t in TESTS:
        if args and t.__name__ not in args:
            continue
        at = time.time()
        try:
            t()
            print("ok %s (%.1f s)" % (t.__name__, time.time() - at), flush=True)
        except Exception:
            failed += 1
            print("FAILED " + t.__name__, flush=True)
            traceback.print_exc()
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)
