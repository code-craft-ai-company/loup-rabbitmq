"""A WebSocket client that can break the rules, which client libraries cannot."""
import base64, hashlib, os, socket, struct, zlib

TEXT, BINARY, CLOSE, PING, PONG = 1, 2, 8, 9, 10


class Refused(Exception):
    def __init__(self, status, headers):
        super().__init__("%d %r" % (status, headers))
        self.status, self.headers = status, headers


class WebSocket:
    """`headers` replace those of the handshake (None leaves one out)."""

    def __init__(self, port, path="/ws", protocols=(), deflate=None, timeout=10, method="GET", version="1.1", **headers):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout)
        self.data, self.closed = b"", None
        key = base64.b64encode(os.urandom(16)).decode()
        h = {"Host": "127.0.0.1:%d" % port, "Upgrade": "websocket", "Connection": "Upgrade", "Sec-WebSocket-Key": key,
             "Sec-WebSocket-Version": "13"}
        if protocols:
            h["Sec-WebSocket-Protocol"] = ", ".join(protocols)
        if deflate:
            h["Sec-WebSocket-Extensions"] = deflate
        h.update({k.replace("_", "-"): v for k, v in headers.items()})
        self.socket.sendall(("%s %s HTTP/%s\r\n" % (method, path, version) + "".join(
            "%s: %s\r\n" % (k, v) for k, v in h.items() if v is not None) + "\r\n").encode())
        while b"\r\n\r\n" not in self.data:
            self._more()
        head, self.data = self.data.split(b"\r\n\r\n", 1)
        lines = head.decode().split("\r\n")
        self.status = int(lines[0].split(" ")[1])
        self.headers = {}
        for line in lines[1:]:
            k, v = line.split(":", 1)
            assert k not in self.headers, lines
            self.headers[k.lower()] = v.strip()
        if self.status != 101:
            raise Refused(self.status, self.headers)
        assert self.headers["upgrade"].lower() == "websocket" and self.headers["connection"].lower() == "upgrade", self.headers
        accept = hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
        assert self.headers["sec-websocket-accept"] == base64.b64encode(accept).decode(), self.headers
        self.is_deflated = "permessage-deflate" in self.headers.get("sec-websocket-extensions", "")
        self.was_deflated = False

    def _more(self):
        b = self.socket.recv(65536)
        if not b:
            raise ConnectionError("closed without a close frame")
        self.data += b

    def _take(self, n):
        while len(self.data) < n:
            self._more()
        b, self.data = self.data[:n], self.data[n:]
        return b

    @staticmethod
    def frame(op, payload=b"", fin=True, rsv=0, masked=True, length=None):
        """`length` 2 or 8: in so many bytes, needed or not."""
        n = len(payload)
        length = length or (0 if n < 126 else 2 if n < 65536 else 8)
        first, m = (128 if fin else 0) | rsv << 4 | op, 128 if masked else 0
        head = (struct.pack("!BB", first, m | n) if not length else struct.pack("!BBH", first, m | 126, n) if length == 2
                else struct.pack("!BBQ", first, m | 127, n))
        if not masked:
            return head + payload
        mask = os.urandom(4)
        whole = int.from_bytes((mask * (n // 4 + 1))[:n], "big") ^ int.from_bytes(payload, "big")
        return head + mask + whole.to_bytes(n, "big")

    def send(self, payload, op=TEXT, **more):
        self.socket.sendall(self.frame(op, payload, **more))

    def send_deflated(self, payload, op=TEXT):
        c = zlib.compressobj(wbits=-15)
        b = c.compress(payload) + c.flush(zlib.Z_SYNC_FLUSH)
        self.socket.sendall(self.frame(op, b[:-4], rsv=4))

    def read_frame(self, timeout=10):
        self.socket.settimeout(timeout)
        first, second = self._take(2)
        assert second < 128, "a server's frames have no mask"
        n = second
        if n == 126:
            n, = struct.unpack("!H", self._take(2))
            assert n >= 126
        elif n == 127:
            n, = struct.unpack("!Q", self._take(8))
            assert n >= 65536
        payload = self._take(n)
        assert first & 128, "in pieces"
        self.was_deflated = bool(first & 64)
        if self.was_deflated:
            assert self.is_deflated
            payload = zlib.decompressobj(wbits=-15).decompress(payload + b"\0\0\xff\xff")
        return first & 15, payload

    def read(self, timeout=10):
        """A message; when it is closed instead, ConnectionError, and `closed` is the code (None without one) and the reason."""
        op, payload = self.read_frame(timeout)
        if op == CLOSE:
            self.closed = (struct.unpack("!H", payload[:2])[0], payload[2:].decode()) if payload else (None, "")
            raise ConnectionError("closed: %r" % (self.closed,))
        self.kind = op
        return payload

    def closing(self, timeout=10):
        """What it is closed with, and nothing else may come but heart-beats."""
        try:
            while True:
                b = self.read(timeout)
                assert b == b"\n", b
        except ConnectionError:
            pass
        assert self.closed is not None, "no close frame"
        self.socket.settimeout(5)
        try:
            after = self.socket.recv(1)
        except ConnectionResetError:
            # (closed while more of a frame that is too long was on its way)
            after = b""
        assert self.data == b"" and after == b"", "something came after the close frame"
        return self.closed

    def close(self, code=1000, reason=""):
        self.send(struct.pack("!H", code) + reason.encode() if code else b"", op=CLOSE)
        return self.closing()

    def drop(self):
        self.socket.close()
