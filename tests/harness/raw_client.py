"""AMQP 0-9-1 by hand, for what client libraries do not do."""
import struct, time


class Raw:
    """AMQP 0-9-1 as far as it is needed here, by any socket."""
    def __init__(self, s, mechanism=b"PLAIN", first=b"\0guest\0guest", second=None):
        self.s = s
        s.settimeout(5)
        s.sendall(b"AMQP\0\0\x09\x01")
        start = self.method()
        assert start[:2] == (10, 10), start
        table = b""
        self.method_out(0, 10, 11, struct.pack(">I", len(table)) + table + self.short(mechanism) + self.long(first) + self.short(b"en_US"))
        m = self.method()
        if second is not None:
            assert m[:2] == (10, 20), m
            self.challenge = m[2][4:]
            self.method_out(0, 10, 21, self.long(second))
            m = self.method()
        self.answer = m
        if m[:2] != (10, 30): return
        self.method_out(0, 10, 31, m[2])
        self.method_out(0, 10, 40, self.short(b"/") + b"\0\0")
        assert self.method()[:2] == (10, 41)
        self.method_out(1, 20, 10, b"\0")
        assert self.method()[:2] == (20, 11)

    def short(self, b): return struct.pack(">B", len(b)) + b
    def long(self, b): return struct.pack(">I", len(b)) + b

    def take(self, n):
        out = b""
        while len(out) < n:
            got = self.s.recv(n - len(out))
            if not got: raise EOFError
            out += got
        return out

    def frame(self):
        kind, channel, n = struct.unpack(">BHI", self.take(7))
        body = self.take(n + 1)[:-1]
        return kind, body

    def method(self):
        kind, body = self.frame()
        assert kind == 1, (kind, body)
        return struct.unpack(">HH", body[:4]) + (body[4:],)

    def method_out(self, channel, c, m, args):
        body = struct.pack(">HH", c, m) + args
        self.s.sendall(struct.pack(">BHI", 1, channel, len(body)) + body + b"\xce")

    def refusal(self):
        """The text of connection.close."""
        assert self.answer[:2] == (10, 50), self.answer
        code, n = struct.unpack(">HB", self.answer[2][:3])
        return code, self.answer[2][3:3 + n].decode()

    def there_and_back(self, body):
        self.method_out(1, 50, 10, b"\0\0" + self.short(b"u") + b"\x02" + b"\0\0\0\0")
        assert self.method()[:2] == (50, 11)
        self.method_out(1, 60, 40, b"\0\0" + self.short(b"") + self.short(b"u") + b"\0")
        head = struct.pack(">HHQH", 60, 0, len(body), 0)
        self.s.sendall(struct.pack(">BHI", 2, 1, len(head)) + head + b"\xce")
        self.s.sendall(struct.pack(">BHI", 3, 1, len(body)) + body + b"\xce")
        for _ in range(50):
            self.method_out(1, 60, 70, b"\0\0" + self.short(b"u") + b"\x01")
            if self.method()[:2] == (60, 71): break
            time.sleep(0.02)
        else: raise AssertionError("the message did not come")
        self.frame()
        got = b""
        while len(got) < len(body): got += self.frame()[1]
        assert got == body
