#!/usr/bin/env python3
"""A web server for the HTTP auth backend. `with AuthServer(rules) as a`: `rules(path, fields)` gives the answer, and `a.asked` has what
was asked. On its own (`auth_server.py PORT [MILLISECONDS]`) it allows everything, a little late."""
import http.server, sys, threading, time, urllib.parse


class AuthServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128

    def __init__(self, rules, port=0, delay=0.0, context=None):
        super().__init__(("127.0.0.1", port), Handler)
        self.rules, self.delay, self.asked, self.status, self.methods = rules, delay, [], 200, []
        if context: self.socket = context.wrap_socket(self.socket, server_side=True)
        self.is_tls = context is not None
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def __enter__(self): return self
    def __exit__(self, *x): self.stop()

    def stop(self):
        self.shutdown()
        self.server_close()

    def handle_error(self, *a): pass

    def base(self): return "%s://localhost:%d/auth" % ("https" if self.is_tls else "http", self.server_port)

    def paths(self):
        return "".join("auth_http.%s_path = %s/%s\n" % (w, self.base(), w) for w in ("user", "vhost", "resource", "topic"))

    def of(self, path, **fields):
        """What was asked of a kind, with these fields."""
        return [f for p, f in list(self.asked) if p == path and all(f.get(k) == v for k, v in fields.items())]


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_GET(self):
        path, _, query = self.path.partition("?")
        self.answer(path, query)

    def do_POST(self):
        self.answer(self.path, self.rfile.read(int(self.headers["Content-Length"])).decode())

    def answer(self, path, query):
        s = self.server
        fields = dict(urllib.parse.parse_qsl(query, keep_blank_values=True, strict_parsing=query != ""))
        what = path.rsplit("/", 1)[1]
        if s.asked is not None: s.asked.append((what, fields)); s.methods.append(self.command)
        if s.delay: time.sleep(s.delay)
        text = s.rules(what, fields).encode()
        self.send_response(s.status)
        self.send_header("Content-Length", str(len(text)))
        self.end_headers()
        self.wfile.write(text)


if __name__ == "__main__":
    a = AuthServer(lambda what, f: "allow", int(sys.argv[1]), float((sys.argv + ["5"])[2]) / 1000)
    a.asked = None
    threading.Event().wait()
