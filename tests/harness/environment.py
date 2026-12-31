#!/usr/bin/env python3
"""The environment variables and rabbitmq-env.conf, as upstream's rabbit_env has them, and the file with the process number (cases of
signal_handling_SUITE). python tests/harness/environment.py [test,…|all] [log dir]."""
import os, signal, socket, threading, time
import pika
import quorum_cluster
from broker import Broker
from cluster import until
from ports import free_port

TESTS = []


def test(f):
    TESTS.append(f)
    return f


class Bare(Broker):
    """Without any option: only variables say what to do."""
    def __init__(self, conf="", config="", **variables):
        super().__init__(os.path.join(quorum_cluster.cluster.LOGS, "environment.log"), start=False)
        self.variables = {k: str(v) for k, v in variables.items()}
        self.env_file = os.path.join(self.home, "rabbitmq-env.conf")
        with open(self.env_file, "w") as f: f.write(conf)
        self.config = os.path.join(self.home, "rabbitmq.conf")
        with open(self.config, "w") as f: f.write(config)

    def command(self): return super().command()[:1]

    def environment(self):
        e = {"PATH": os.environ["PATH"], "HOME": self.home, "PWD": self.home, "RABBITMQ_CONF_ENV_FILE": self.env_file,
             "RABBITMQ_CONFIG_FILE": self.config[:-5], "RABBITMQ_MNESIA_BASE": os.path.join(self.home, "a", "base"),
             "RABBITMQ_NODE_PORT": str(self.port), "RABBITMQ_DIST_PORT": str(self.node_port),
             "RABBITMQ_ENABLED_PLUGINS_FILE": self.plugins_file}
        e.update(self.variables)
        return {k: v for k, v in e.items() if v != "-"}

    def connect(self, user="guest", password="guest", vhost="/", port=None, host="127.0.0.1"):
        return pika.BlockingConnection(pika.ConnectionParameters(host, port or self.port, vhost, pika.PlainCredentials(user, password)))

    def text(self, path):
        with open(os.path.join(self.home, path)) as f: return f.read()

    def there(self, path): return os.path.exists(os.path.join(self.home, path))

    def said(self):
        with open(self.log.name) as f: return f.read()


@test
def where_things_are():
    with Bare(RABBITMQ_NODENAME="rabbit@localhost") as b:
        b.start()
        assert os.path.isdir(b.home + "/a/base/rabbit@localhost")
        assert os.stat(b.home + "/a/base/rabbit@localhost").st_mode & 0o777 == 0o700
        assert b.text("a/base/rabbit@localhost.pid") == str(b.process.pid)
        code, out, err = b.tool("status", script="rabbitmq-diagnostics"); assert code == 0 and "Node data directory: %s/a/base/rabbit@localhost\n" % b.home in out, out
    with Bare(RABBITMQ_MNESIA_DIR="-", MNESIA_DIR="/nowhere") as b:
        b.variables.update(MNESIA_DIR=b.home + "/x/y", RABBITMQ_STREAM_DIR=b.home + "/s/t", PID_FILE=b.home + "/run/deep/pid")
        b.start()
        ch = b.connect().channel()
        ch.queue_declare("s", durable=True, arguments={"x-queue-type": "stream"})
        ch.confirm_delivery(); ch.basic_publish("", "s", b"x")
        until(lambda: len(os.listdir(b.home + "/s/t")) > 0, True, 10)
        assert "lock" in os.listdir(b.home + "/x/y") and not b.there("x/y/streams"), os.listdir(b.home + "/x/y")
        assert b.text("run/deep/pid") == str(b.process.pid)


@test
def names():
    host = os.uname().nodename.split(".")[0]
    with Bare(RABBITMQ_NODENAME="other") as b:
        b.start()
        code, out, err = b.tool("cluster_status"); assert code == 0 and "other@" + host in out, (out, err)
        assert b.there("a/base/other@%s.pid" % host)


@test
def first_user():
    with Bare(RABBITMQ_DEFAULT_USER="me", RABBITMQ_DEFAULT_PASS="se cret", DEFAULT_VHOST="mine", config="default_user = not_me\ndefault_pass = x\n") as b:
        b.start()
        b.connect("me", "se cret", "mine").close()
        for user, password, vhost in (("guest", "guest", "/"), ("not_me", "x", "mine")):
            try: b.connect(user, password, vhost)
            except pika.exceptions.AMQPError: continue
            raise AssertionError(user)
        assert "se cret" not in b.said()


def both_free():
    """A port that nobody has, and nobody the one 20000 above it."""
    while True:
        n = free_port() % 20000 + 20000
        try:
            for k in n, n + 20000:
                with socket.socket() as s: s.bind(("127.0.0.1", k))
            return n
        except OSError: pass


@test
def ports():
    other = free_port()
    with Bare(RABBITMQ_NODE_IP_ADDRESS="127.0.0.2") as b:
        b.launch()
        def there():
            try: b.connect(host="127.0.0.2").close(); return True
            except (OSError, pika.exceptions.AMQPError): return False
        until(there, True, 10)
        try: b.connect(host="127.0.0.1")
        except (OSError, pika.exceptions.AMQPError): pass
        else: raise AssertionError("it listens everywhere")
    # what the configuration says counts more
    with Bare(config="listeners.tcp.1 = 127.0.0.1:%d\n" % other) as b:
        used, b.port = b.port, other
        b.variables["RABBITMQ_NODE_PORT"] = str(used)
        b.start()
        b.connect().close()
        try: b.connect(port=used)
        except (OSError, pika.exceptions.AMQPError): pass
        else: raise AssertionError("it listens on both")
    with Bare(RABBITMQ_NODE_PORT="many") as b:
        b.launch()
        assert b.process.wait(10) == 1 and 'Invalid value for $RABBITMQ_NODE_PORT: "many"' in b.said(), b.said()
    # without a word on it, the port for nodes is 20000 above
    with Bare(RABBITMQ_DIST_PORT="-") as b:
        b.port = b.variables["RABBITMQ_NODE_PORT"] = str(both_free())
        b.start()
        code, out, err = b.tool("status"); assert code == 0 and "port: %d, protocol: clustering" % (int(b.port) + 20000) in out, (out, err)


@test
def plugins():
    with Bare(RABBITMQ_ENABLED_PLUGINS="rabbitmq_top,rabbitmq_sharding") as b:
        b.start()
        out = b.tool("status")[1]; assert " * rabbitmq_top" in out and " * rabbitmq_sharding" in out, out
    with Bare(RABBITMQ_ENABLED_PLUGINS="") as b:
        with open(b.plugins_file, "w") as f: f.write("[rabbitmq_top].\n")
        b.start()
        assert "rabbitmq_top" not in b.tool("status")[1]


@test
def the_file_with_variables():
    conf = """# a program for the shell
half=se
DEFAULT_USER="us$(echo er)"
RABBITMQ_DEFAULT_PASS=$half'cret $x'
f() {
  NODENAME=from_a_function@localhost
}
f
if [ -n "$RABBITMQ_NODE_PORT" ]; then DEFAULT_VHOST=mine; fi
SOME_TEXT='two
lines=1'
RABBITMQ_PID_FILE=/nowhere/else
"""
    with Bare(conf=conf) as b:
        b.variables["RABBITMQ_PID_FILE"] = b.home + "/own.pid"
        b.start()
        b.connect("user", "secret $x", "mine").close()
        # (the program is still the process that was started)
        assert b.text("own.pid") == str(b.process.pid)
        assert "RABBITMQ_PID_FILE was already set by the init script to: %s/own.pid" % b.home in b.said()
        assert b.there("a/base/from_a_function@localhost")
        # the tools read it as well, and keep what they are given
        code, out, err = b.tool("list_users", "-q"); assert code == 0 and "user\t[administrator]" in out, (out, err)
        code, out, err = b.tool("add_user", "with space", "a 'b' \"c\" $d"); assert code == 0, err
        b.connect("user", "secret $x", "mine").close()
        code, out, err = b.tool("authenticate_user", "with space", "a 'b' \"c\" $d"); assert code == 0, (out, err)
        code, out, err = b.tool("no_such_command"); assert code == 64, code
    # one that goes wrong does not keep the broker from starting, unless the shell cannot read it
    with Bare(conf="DEFAULT_USER=me\nfalse\nno_such_program_at_all\nDEFAULT_PASS=too\n") as b:
        b.start(); b.connect("me", "too").close()


@test
def process_number():
    for keep in ("-", "yes"):
        with Bare(RABBITMQ_KEEP_PID_FILE_ON_EXIT=keep, RABBITMQ_NODENAME="rabbit@localhost") as b:
            b.start()
            path = "a/base/rabbit@localhost.pid"
            for s in (signal.SIGHUP, signal.SIGTSTP):
                b.process.send_signal(s); time.sleep(1)
                assert b.tool("ping", script="rabbitmq-diagnostics")[0] == 0 and b.there(path)
            code, out, err = b.tool("wait", os.path.join(b.home, path), "--timeout", "10"); assert code == 0, (out, err)
            # (somebody has to see that it ended, as its parent)
            threading.Thread(target=b.process.wait, daemon=True).start()
            code, out, err = b.tool("stop", os.path.join(b.home, path)); assert code == 0, (out, err)
            assert b.process.wait(10) == 0
            assert b.there(path) == (keep == "yes")


if __name__ == "__main__": quorum_cluster.main(TESTS)
