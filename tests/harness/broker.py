"""Starts the built broker on a free port, with a data directory of its own, for the interop checks."""
import os, shutil, signal, socket, subprocess, tempfile, time
from ports import free_port

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class Broker:
    def __init__(self, log=None, options=(), plugins=(), config="", start=True):
        self.port, self.node_port = free_port(), free_port()
        self.home = tempfile.mkdtemp(prefix="loup-rabbitmq-")
        self.data = os.path.join(self.home, "data")
        if log and os.path.dirname(log):
            os.makedirs(os.path.dirname(log), exist_ok=True)
        self.log = open(log or os.devnull, "w")
        self.process = None
        self.options = list(options)
        self.plugins_file = os.path.join(self.home, "enabled_plugins")
        if plugins:
            with open(self.plugins_file, "w") as f:
                f.write("[" + ",".join(plugins) + "].\n")
        self.management_port = free_port()
        self.stream_port = free_port()
        if {"rabbitmq_stream", "rabbitmq_stream_management"} & set(plugins) and "stream.listeners" not in config:
            config += "stream.listeners.tcp.1 = 127.0.0.1:%d\n" % self.stream_port
        # (any suite can be run with a web server that is asked who may do what: tools/asked.sh)
        asked = os.environ.get("BROKER_ASKS")
        if asked and "auth_backends" not in config:
            plugins = list(plugins) + ["rabbitmq_auth_backend_http"]
            with open(self.plugins_file, "w") as f:
                f.write("[" + ",".join(plugins) + "].\n")
            config += "\nauth_backends.1.authn = internal\nauth_backends.1.authz = http\n"
            for what in "user", "vhost", "resource", "topic":
                config += "auth_http.%s_path = %s/%s\n" % (what, asked, what)
        if plugins or config:
            path = os.path.join(self.home, "rabbitmq.conf")
            with open(path, "w") as f:
                f.write("management.tcp.port = %d\nmanagement.tcp.ip = 127.0.0.1\n%s" % (self.management_port, config))
            self.options += ["--config", path]
        if not start:
            return
        try:
            self.start()
        except Exception:
            self.stop()
            raise

    def command(self):
        return [os.environ.get("BROKER_PROGRAM") or os.path.join(ROOT, "build", "loup-rabbitmq"), "--port", str(self.port),
            "--data", self.data] + self.options

    def environment(self):
        e = {k: v for k, v in os.environ.items() if not k.startswith("RABBITMQ_")}
        e.update(HOME=self.home, RABBITMQ_DIST_PORT=str(self.node_port),
                 RABBITMQ_ENABLED_PLUGINS_FILE=self.plugins_file,
                 RABBITMQ_ADVANCED_CONFIG_FILE=os.path.join(self.home, "advanced.config"))
        return e

    def tool(self, *args, script="rabbitmqctl", input=None, timeout=20):
        """Runs a command line tool for this node; its exit code, what it printed, and its errors."""
        r = subprocess.run([os.path.join(ROOT, "build", script)] + list(args), env=self.environment(), input=input,
                           capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout, r.stderr

    def raw_tool(self, *args, script="rabbitmqctl", input=None, timeout=20):
        """The same, with bytes."""
        return subprocess.run([os.path.join(ROOT, "build", script)] + list(args), env=self.environment(), input=input,
                              capture_output=True, timeout=timeout)

    def start(self):
        self.launch()
        self.wait()

    def launch(self, typed=None):
        self.process = subprocess.Popen(self.command(), stdout=self.log, stderr=subprocess.STDOUT, env=self.environment(),
                                        stdin=subprocess.PIPE if typed else None)
        if typed:
            self.process.stdin.write(typed.encode())
            self.process.stdin.close()

    def wait(self):
        for _ in range(400):
            try:
                socket.create_connection(("127.0.0.1", self.port), 1).close()
                return
            except OSError:
                if self.process.poll() is not None:
                    break
                time.sleep(0.05)
        raise RuntimeError("the broker did not start")

    def kill(self):
        self.process.send_signal(signal.SIGKILL)
        self.process.wait(10)

    def restart(self):
        """As after a crash."""
        self.kill()
        self.start()

    def alive(self):
        return self.process is not None and self.process.poll() is None

    def rss_kb(self):
        with open("/proc/%d/statm" % self.process.pid) as f:
            return int(f.read().split()[1]) * 4

    def own_kb(self):
        """Without the files that are looked at through memory, whose pages the kernel takes back when it needs them."""
        with open("/proc/%d/status" % self.process.pid) as f:
            return next(int(x.split()[1]) for x in f if x.startswith("RssAnon"))

    def open_files(self):
        return len(os.listdir("/proc/%d/fd" % self.process.pid))

    def data_bytes(self):
        return sum(os.path.getsize(os.path.join(self.data, f)) for f in os.listdir(self.data))

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()

    def stop(self):
        if self.alive():
            self.process.terminate()
            self.process.wait(10)
        self.log.close()
        shutil.rmtree(self.home, ignore_errors=True)
