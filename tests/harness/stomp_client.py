"""A client that speaks STOMP frame by frame, over TCP or (WebStomp) by a WebSocket."""
import socket
from web_socket import TEXT, WebSocket

ESCAPES = [("\\", "\\\\"), ("\n", "\\n"), ("\r", "\\r"), (":", "\\c")]


class Closed(Exception):
    pass


class Frame:
    def __init__(self, command, headers, body):
        self.command, self.headers, self.body = command, headers, body

    def __repr__(self):
        return "%s %s %r" % (self.command, self.headers, self.body[:300])


def encoded(command, headers, body=b"", length=True):
    def text(x):
        for a, b in ESCAPES:
            x = x.replace(a, b)
        return x
    if isinstance(body, str):
        body = body.encode()
    lines = [command] + ["%s:%s" % (text(k), text(v)) for k, v in headers.items()]
    if length and body:
        lines.append("content-length:%d" % len(body))
    return "\n".join(lines).encode() + b"\n\n" + body + b"\0"


class Stomp:
    """`connect=False` for a bare socket."""

    def __init__(self, port, version="1.2", user="guest", password="guest", vhost="/", connect=True, timeout=10, **headers):
        self._open(port, timeout)
        self.version, self.data = version, b""
        if connect:
            h = {"accept-version": version, "host": vhost, "login": user, "passcode": password}
            h.update({k.replace("_", "-"): v for k, v in headers.items()})
            self.send("CONNECT", h)
            self.connected = self.expect("CONNECTED")

    def send(self, command, headers=None, body=b"", **more):
        h = dict(headers or {})
        h.update({k.replace("_", "-"): v for k, v in more.items()})
        self.raw(encoded(command, h, body))

    def _open(self, port, timeout):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout)

    def raw(self, data):
        self.socket.sendall(data)

    def _more(self):
        b = self.socket.recv(65536)
        if not b:
            raise Closed()
        self.data += b

    def read(self, timeout=10):
        self.socket.settimeout(timeout)
        while True:
            self.data = self.data.lstrip(b"\n")
            end = self.data.find(b"\n\n")
            if end >= 0:
                break
            self._more()
        lines = self.data[:end].decode().split("\n")
        headers = {}
        for line in lines[1:]:
            k, v = line.split(":", 1)
            for a, b in reversed(ESCAPES):
                k, v = k.replace(b, a), v.replace(b, a)
            assert k not in headers, ("twice", k)
            headers[k] = v
        start = end + 2
        if "content-length" in headers:
            n = int(headers["content-length"])
            while len(self.data) < start + n + 1:
                self._more()
        else:
            while self.data.find(b"\0", start) < 0:
                self._more()
            n = self.data.find(b"\0", start) - start
        assert self.data[start + n:start + n + 1] == b"\0"
        f = Frame(lines[0], headers, self.data[start:start + n])
        self.data = self.data[start + n + 1:]
        return f

    def expect(self, command, message=None, timeout=10):
        f = self.read(timeout)
        assert f.command == command, f
        if message is not None:
            assert f.headers["message"] == message, f
        return f

    def receipt(self, receipt):
        f = self.expect("RECEIPT")
        assert f.headers == {"receipt-id": receipt}, f

    def ask(self, command, headers=None, body=b"", **more):
        """Sends it and waits for its receipt."""
        self.send(command, dict(headers or {}, receipt="r"), body, **more)
        self.receipt("r")

    def refused(self, message, command, headers=None, body=b"", **more):
        self.send(command, headers, body, **more)
        return self.expect("ERROR", message)

    def is_quiet(self, seconds=0.3):
        """Nothing comes."""
        self.socket.settimeout(seconds)
        try:
            self._more()
        except socket.timeout:
            pass
        return self.data.strip(b"\n") == b""

    def is_closed(self, timeout=10):
        """It is closed, and nothing came before that."""
        self.socket.settimeout(timeout)
        try:
            while True:
                self._more()
                if self.data.strip(b"\n"):
                    return False
        except (Closed, ConnectionResetError):
            return not self.data.strip(b"\n")

    def ack_of(self, message):
        """What an ACK of that message says."""
        if self.version == "1.2":
            return {"id": message.headers["ack"] if "ack" in message.headers else message.headers["message-id"]}
        return {"message-id": message.headers["message-id"]}

    def close(self):
        self.socket.close()


class WebStomp(Stomp):
    """Set `web` in a subclass for other options of the WebSocket."""
    web, kind = {}, TEXT

    def _open(self, port, timeout):
        self.over = WebSocket(port, timeout=timeout, **self.web)
        self.socket = self.over.socket

    def raw(self, data):
        self.over.send(data, op=self.kind)

    def _more(self):
        try:
            self.data += self.over.read(self.socket.gettimeout())
        except ConnectionError:
            raise Closed()

    def closing(self, timeout=10):
        """The code and the reason."""
        return self.over.closing(timeout)
