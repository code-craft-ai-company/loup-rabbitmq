#!/usr/bin/env python3
"""Runs upstream's own Python suite for STOMP (tests/upstream/deps/rabbitmq_stomp/test/python_SUITE_data) against the built
broker. Needs `pip install stomp.py==8.2.0 pika rabbitman==0.1.0`; run tools/build.sh first.

    stomp_python.py all|<module>|<module.Class.test> LOGDIR"""
import os, socket, subprocess, sys
from broker import ROOT, Broker

SOURCE = os.path.join(ROOT, "tests/upstream/deps/rabbitmq_stomp/test/python_SUITE_data/src")
MAIN = ["parsing", "errors", "connect_disconnect", "ack", "amqp_headers", "queue_properties", "reliability", "transactions",
        "x_queue_name", "destinations", "redelivered", "topic_permissions", "unsubscribe", "x_queue_type_quorum",
        "x_queue_type_stream"]
# Upstream changes its settings by `eval`; here the broker is started with them.
SHIM = """import sys, unittest
sys.dont_write_bytecode = True
sys.path.insert(0, %r)
import test_util
test_util.switch_config = lambda **k: None
suite = unittest.TestSuite()
def add(s):
    for t in s:
        if isinstance(t, unittest.TestSuite): add(t)
        elif len(sys.argv) == 2 or not t.id().endswith(".test_default_user"): suite.addTest(t)
for name in sys.argv[1:]: add(unittest.defaultTestLoader.loadTestsFromNames([name]))
r = unittest.TextTestRunner(verbosity=2).run(suite)
sys.exit(0 if r.wasSuccessful() else 1)
""" % SOURCE


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def run(names, log, config=""):
    port = free_port()
    config += "stomp.listeners.tcp.1 = 127.0.0.1:%d\nstomp.max_frame_size = 17825792\nlog.console.level = debug\n" % port
    with Broker(log, plugins=["rabbitmq_stomp", "rabbitmq_management"], config=config) as b:
        ctl = os.path.join(b.home, "ctl")
        with open(ctl, "w") as f:
            f.write("#!/bin/sh\nshift 2\nexport HOME=%s RABBITMQ_DIST_PORT=%d RABBITMQ_ENABLED_PLUGINS_FILE=%s\nexec %s \"$@\"\n"
                    % (b.home, b.node_port, b.plugins_file, os.path.join(ROOT, "build/rabbitmqctl")))
        os.chmod(ctl, 0o755)
        e = dict(os.environ, AMQP_PORT=str(b.port), MGMT_PORT=str(b.management_port), STOMP_PORT=str(port), RABBITMQCTL=ctl,
                 RABBITMQ_NODENAME="rabbit@localhost")
        code = subprocess.run([sys.executable, "-W", "ignore", "-c", SHIM] + names, env=e, cwd=b.home).returncode
        if not b.alive():
            print("the broker is gone")
            return 1
        return code


if __name__ == "__main__":
    what, logs = sys.argv[1], sys.argv[2]
    failed = 0
    if what == "all" or not what.startswith("implicit_connect"):
        failed += run(MAIN if what == "all" else [what], os.path.join(logs, "stomp_python.log"))
    if what == "all" or what.startswith("implicit_connect"):
        config = "stomp.default_user = guest\nstomp.default_pass = guest\n"
        failed += run(["connect_disconnect.TestConnectDisconnect.test_default_user"], os.path.join(logs, "stomp_default.log"), config)
        failed += run(["implicit_connect"], os.path.join(logs, "stomp_implicit.log"),
                      config + "stomp.implicit_connect = true\n")
    print("%d failed" % failed)
    sys.exit(1 if failed else 0)
