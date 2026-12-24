"""Starts the built broker on a free port, with a data directory of its own, for the interop checks."""
import os, shutil, signal, socket, subprocess, tempfile, time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class Broker:
    def __init__(self, log=None, options=()):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.home = tempfile.mkdtemp(prefix="loup-rabbitmq-")
        self.data = os.path.join(self.home, "data")
        self.log = open(log or os.devnull, "w")
        self.options = list(options)
        try:
            self.start()
        except Exception:
            self.stop()
            raise

    def command(self):
        return [os.path.join(ROOT, "build", "loup-rabbitmq"), "--port", str(self.port), "--data", self.data] + self.options

    def environment(self):
        return None

    def start(self):
        self.launch()
        self.wait()

    def launch(self):
        self.process = subprocess.Popen(self.command(), stdout=self.log, stderr=subprocess.STDOUT, env=self.environment())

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
        return self.process.poll() is None

    def rss_kb(self):
        with open("/proc/%d/statm" % self.process.pid) as f:
            return int(f.read().split()[1]) * 4

    def open_files(self):
        return len(os.listdir("/proc/%d/fd" % self.process.pid))

    def data_bytes(self):
        return sum(os.path.getsize(os.path.join(self.data, f)) for f in os.listdir(self.data))

    def stop(self):
        if self.alive():
            self.process.terminate()
            self.process.wait(10)
        self.log.close()
        shutil.rmtree(self.home, ignore_errors=True)
