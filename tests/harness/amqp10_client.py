"""A small client of AMQP 1.0 for tests: it says exactly what it is told to, right or wrong."""
import socket, struct, time

OPEN, BEGIN, ATTACH, FLOW, TRANSFER, DISPOSITION, DETACH, END, CLOSE = range(0x10, 0x19)
ERROR, RECEIVED, ACCEPTED, REJECTED, RELEASED, MODIFIED, SOURCE, TARGET = 0x1d, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29
MECHANISMS, INIT, CHALLENGE, RESPONSE, OUTCOME = range(0x40, 0x45)
HEADER, DELIVERY_ANNOTATIONS, ANNOTATIONS, PROPERTIES, APPLICATION_PROPERTIES, DATA, SEQUENCE, VALUE, FOOTER = range(0x70, 0x79)
SENDER, RECEIVER = False, True
MAX = 4294967295


class Sym(str): pass
class UInt(int): pass
class UShort(int): pass
class UByte(int): pass
class Byte(int): pass
class ULong(int): pass
class Int(int): pass
class Long(int): pass
class Timestamp(int): pass
class Uuid(bytes): pass


class D:
    """A described value."""
    def __init__(self, descriptor, value):
        self.descriptor, self.value = descriptor, value
    def __eq__(self, o): return isinstance(o, D) and (o.descriptor, o.value) == (self.descriptor, self.value)
    def __repr__(self): return "D(%r, %r)" % (self.descriptor, self.value)
    def __getitem__(self, i): return self.value[i] if i < len(self.value) else None


class Arr(list):
    """An array, of symbols unless said."""
    def __init__(self, items, code=0xb3):
        super().__init__(items)
        self.code = code


def enc(v):
    if isinstance(v, Uuid): return b"\x98" + v
    if v is None: return b"\x40"
    if v is True: return b"\x41"
    if v is False: return b"\x42"
    if isinstance(v, D):
        d = enc(ULong(v.descriptor)) if type(v.descriptor) is int else enc(v.descriptor)
        return b"\x00" + d + enc(v.value)
    if isinstance(v, Arr):
        body = b"".join(enc32(x, v.code) for x in v)
        return b"\xf0" + struct.pack(">II", len(body) + 5, len(v)) + bytes([v.code]) + body
    if isinstance(v, Sym): return b"\xb3" + enc32(v, 0xb3)
    if isinstance(v, str): return b"\xb1" + enc32(v, 0xb1)
    if isinstance(v, bytes): return b"\xb0" + struct.pack(">I", len(v)) + v
    if isinstance(v, UShort): return b"\x60" + struct.pack(">H", v)
    if isinstance(v, Byte): return b"\x51" + struct.pack(">b", v)
    if isinstance(v, UByte): return b"\x50" + struct.pack(">B", v)
    if isinstance(v, ULong): return b"\x53" + bytes([v]) if v < 256 else b"\x80" + struct.pack(">Q", v)
    if isinstance(v, Timestamp): return b"\x83" + struct.pack(">q", v)
    if isinstance(v, Int): return b"\x71" + struct.pack(">i", v)
    if isinstance(v, Long): return b"\x81" + struct.pack(">q", v)
    if isinstance(v, int): return b"\x70" + struct.pack(">I", v)
    if isinstance(v, float): return b"\x82" + struct.pack(">d", v)
    if isinstance(v, dict):
        body = b"".join(enc(k) + enc(x) for k, x in v.items())
        return b"\xd1" + struct.pack(">II", len(body) + 4, 2 * len(v)) + body
    body = b"".join(enc(x) for x in v)
    return b"\xd0" + struct.pack(">II", len(body) + 4, len(v)) + body


def enc32(v, code):
    if code in (0xb1, 0xb3):
        b = v.encode()
        return struct.pack(">I", len(b)) + b
    return enc(v)[1:]


FIXED = {0x50: (">B", UByte), 0x60: (">H", UShort), 0x70: (">I", UInt), 0x80: (">Q", ULong), 0x51: (">b", int), 0x61: (">h", int),
         0x71: (">i", Int), 0x81: (">q", Long), 0x72: (">f", float), 0x82: (">d", float), 0x83: (">q", Timestamp), 0x52: (">B", UInt),
         0x53: (">B", ULong), 0x54: (">b", Int), 0x55: (">b", Long), 0x73: (">I", int)}


class Reader:
    def __init__(self, data): self.data, self.at = data, 0
    def take(self, n):
        b = self.data[self.at:self.at + n]
        assert len(b) == n, "a value is cut off"
        self.at += n
        return b
    def value(self):
        return self.of(self.take(1)[0])
    def of(self, c):
        if c == 0:
            d = self.value()
            v = self.value()
            return D(int(d) if isinstance(d, ULong) else d, v)
        if c == 0x40: return None
        if c in (0x41, 0x42): return c == 0x41
        if c == 0x56: return self.take(1) == b"\1"
        if c == 0x43: return UInt(0)
        if c == 0x44: return ULong(0)
        if c == 0x45: return []
        if c in FIXED:
            f, t = FIXED[c]
            return t(struct.unpack(f, self.take(struct.calcsize(f)))[0])
        if c == 0x98: return ("uuid", self.take(16))
        if c in (0x74, 0x84, 0x94): return ("decimal", self.take({0x74: 4, 0x84: 8, 0x94: 16}[c]))
        n = self.take(1)[0] if c & 0xf0 in (0xa0, 0xc0, 0xe0) else struct.unpack(">I", self.take(4))[0]
        if c in (0xa0, 0xb0): return self.take(n)
        if c in (0xa1, 0xb1): return self.take(n).decode()
        if c in (0xa3, 0xb3): return Sym(self.take(n).decode())
        r = Reader(self.take(n))
        k = r.take(1)[0] if c & 0xf0 in (0xc0, 0xe0) else struct.unpack(">I", r.take(4))[0]
        if c in (0xc0, 0xd0): out = [r.value() for _ in range(k)]
        elif c in (0xc1, 0xd1): out = {r.value(): r.value() for _ in range(k // 2)}
        else:
            code = r.take(1)[0]
            out = Arr([r.of(code) for _ in range(k)], code)
        assert r.at == len(r.data), "bytes left over in a compound value"
        return out


def sections(data):
    r = Reader(data)
    out = []
    while r.at < len(data): out.append(r.value())
    return out


class Frame:
    def __init__(self, channel, performative, payload, size):
        self.channel, self.p, self.payload, self.size = channel, performative, payload, size
        self.code = performative.descriptor if performative else None
    def __getitem__(self, i): return self.p[i]
    def __repr__(self): return "ch%d %r +%d" % (self.channel, self.p, len(self.payload))


class Got:
    """A message that came, whole."""
    def __init__(self, frame, payload, frames):
        self.handle, self.id, self.tag, self.settled = frame[0], frame[1], frame[2], frame[4]
        self.payload, self.frames, self.sections = payload, frames, sections(payload)
    def section(self, code):
        for s in self.sections:
            if s.descriptor == code: return s.value
        return None
    @property
    def body(self):
        b = self.section(DATA)
        return b if b is not None else self.section(VALUE)


class Refused(Exception):
    def __init__(self, error, frame=None):
        self.condition = error[0] if error else None
        self.description = error[1] if error else None
        self.info = error[2] if error and len(error.value if isinstance(error, D) else error) > 2 else None
        self.frame = frame
        super().__init__("%s: %s" % (self.condition, self.description))


class Client:
    def __init__(self, port, user="guest", password="guest", vhost=None, container="test", open=True, frame_max=None, idle=None,
                 properties=None, desired=None, mechanism="PLAIN", channel_max=None):
        self.s = socket.create_connection(("127.0.0.1", port), 5)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buffer = b""
        self.frames = []
        if not open: return
        self.sasl(mechanism, b"\0" + user.encode() + b"\0" + password.encode())
        self.header()
        self.send(OPEN, [container, None if vhost is None else "vhost:" + vhost, None if frame_max is None else UInt(frame_max),
                         None if channel_max is None else UShort(channel_max), None if idle is None else UInt(idle), None, None, None,
                         None if desired is None else Arr(desired), properties])
        self.opened = self.expect(OPEN)

    def raw(self, data): self.s.sendall(data)
    def recv(self, n, timeout=5):
        end = time.time() + timeout
        while len(self.buffer) < n:
            self.s.settimeout(max(0.001, end - time.time()))
            got = self.s.recv(65536)
            if not got: raise EOFError
            self.buffer += got
        out, self.buffer = self.buffer[:n], self.buffer[n:]
        return out
    def sasl(self, mechanism="PLAIN", response=b"", second=None):
        self.raw(b"AMQP\3\1\0\0")
        assert self.recv(8) == b"AMQP\3\1\0\0"
        self.mechanisms = self.expect(MECHANISMS)[0]
        self.send(INIT, [Sym(mechanism), response], kind=1)
        if second is not None:
            self.challenge = self.expect(CHALLENGE)[0]
            self.send(RESPONSE, [second], kind=1)
        code = self.expect(OUTCOME)[0]
        if code != 0: raise Refused([Sym("sasl"), str(int(code))])
    def header(self):
        self.raw(b"AMQP\0\1\0\0")
        assert self.recv(8) == b"AMQP\0\1\0\0"
    def send(self, code, fields, payload=b"", channel=0, kind=0):
        body = enc(D(code, fields)) + payload
        self.raw(struct.pack(">IBBH", len(body) + 8, 2, kind, channel) + body)
    def frame(self, timeout=5):
        """The next frame; an empty one has code None. None if the server closed the socket."""
        try:
            size, off, kind, channel = struct.unpack(">IBBH", self.recv(8, timeout))
        except (EOFError, ConnectionResetError):
            return None
        body = self.recv(size - 8, timeout)
        if not body: return Frame(channel, None, b"", size)
        r = Reader(body)
        p = r.value()
        return Frame(channel, p, body[r.at:], size)
    def next(self, code=None, channel=None, timeout=5, but=()):
        """The next frame of that code; others are kept."""
        for i, f in enumerate(self.frames):
            if (code is None or f.code == code) and (channel is None or f.channel == channel): return self.frames.pop(i)
        end = time.time() + timeout
        while True:
            f = self.frame(max(0.001, end - time.time()))
            assert f is not None, "the connection is closed; frames before: %r" % self.frames
            if f.code is None: continue
            if (code is None or f.code == code) and (channel is None or f.channel == channel): return f
            self.frames.append(f)
            if f.code in (END, CLOSE) and code not in (END, CLOSE): raise Refused(f[0] and f[0].value, f)
    def expect(self, code, **kw): return self.next(code, **kw)
    def nothing(self, seconds=0.2, code=None):
        """What comes in that time, of that code."""
        end = time.time() + seconds
        try:
            while time.time() < end:
                f = self.frame(max(0.001, end - time.time()))
                if f is None: break
                if f.code is not None: self.frames.append(f)
        except (TimeoutError, socket.timeout):
            pass
        out = [f for f in self.frames if code is None or f.code == code]
        self.frames = [f for f in self.frames if f not in out]
        return out
    def session(self, channel=0, **kw): return Session(self, channel, **kw)
    def close(self):
        self.send(CLOSE, [])
        self.expect(CLOSE)
        self.s.close()
    def drop(self): self.s.close()


class Session:
    def __init__(self, c, channel=0, window=2048, handle_max=None, out_id=0):
        self.c, self.channel = c, channel
        self.out_id, self.in_id, self.window = out_id, 0, window
        self.delivery = 0
        self.handles = 0
        self.send(BEGIN, [None, UInt(out_id), UInt(window), UInt(MAX), None if handle_max is None else UInt(handle_max)])
        self.began = self.expect(BEGIN)
        self.server_window = self.began[2]
    def send(self, code, fields, payload=b""): self.c.send(code, fields, payload, self.channel)
    def expect(self, code, **kw): return self.c.next(code, channel=self.channel, **kw)
    def attach_raw(self, fields):
        self.send(ATTACH, fields)
        a = self.expect(ATTACH)
        kept = [f for f in self.c.nothing(0.05, DETACH)]
        refused = a[5] is None if a[2] == SENDER else a[6] is None
        if refused:
            d = kept[0] if kept else self.expect(DETACH)
            raise Refused(d[2].value, d)
        self.c.frames.extend(kept)
        return a
    def sender(self, address, settle=None, name=None, handle=None, target=None, source=None, credit=True, max_size=None):
        if handle is None: handle = self.handles
        self.handles = max(self.handles, handle) + 1
        a = self.attach_raw([name or "sender-%d" % handle, UInt(handle), SENDER, None if settle is None else UByte(settle), None,
                             source or D(SOURCE, []), target or D(TARGET, [address]), None, None, UInt(0)])
        l = Sender(self, handle, a)
        if credit:
            f = self.expect(FLOW)
            l.credit = f[6]
        return l
    def receiver(self, address, credit=0, settled=False, name=None, handle=None, filter=None, source=None, properties=None, max_size=None,
                 target=None, rcv=None):
        if handle is None: handle = self.handles
        self.handles = max(self.handles, handle) + 1
        a = self.attach_raw([name or "receiver-%d" % handle, UInt(handle), RECEIVER, UByte(1 if settled else 0), rcv,
                             source or D(SOURCE, [address, None, None, None, None, None, None, filter]), target or D(TARGET, []), None, None, None,
                             None if max_size is None else ULong(max_size), None, None, properties])
        l = Receiver(self, handle, a)
        if credit: l.flow(credit)
        return l
    def flow(self, *link):
        self.send(FLOW, [UInt(self.in_id), UInt(self.window), UInt(self.out_id), UInt(MAX)] + list(link))
    def end(self):
        self.send(END, [])
        return self.expect(END)


class Sender:
    def __init__(self, s, handle, attach): self.s, self.handle, self.attach, self.credit, self.count = s, handle, attach, 0, 0
    def put(self, body, settled=False, message=None, tag=None, more=None, id=None, extra=()):
        """Sends without waiting; the delivery id."""
        s = self.s
        while self.credit <= 0:
            f = s.expect(FLOW)
            if f[4] == self.handle: self.credit = f[5] + f[6] - self.count
        self.credit -= 1
        self.count += 1
        if id is None:
            id = s.delivery
            s.delivery += 1
        payload = message if message is not None else enc(D(DATA, body if isinstance(body, bytes) else body.encode()))
        s.send(TRANSFER, [UInt(self.handle), UInt(id), tag or struct.pack(">I", id), UInt(0), settled, more] + list(extra), payload)
        s.out_id += 1
        return id
    def settled(self, n):
        """That many are accepted; one word may be about several."""
        while n > 0:
            d = self.s.expect(DISPOSITION)
            assert d[4].descriptor == ACCEPTED, d
            n -= (d[1] if d[2] is None else d[2]) - d[1] + 1
        assert n == 0
    def go(self, body, **kw):
        """Sends, and gives back what became of it."""
        id = self.put(body, **kw)
        d = self.s.expect(DISPOSITION)
        assert d[0] == RECEIVER and d[1] == id and d[3] is True, d
        return d[4]
    def detach(self):
        self.s.send(DETACH, [UInt(self.handle), True])
        return self.s.expect(DETACH)


class Receiver:
    def __init__(self, s, handle, attach):
        self.s, self.handle, self.attach, self.count = s, handle, attach, 0
        self.source = attach[5]
        self.address = self.source[0] if self.source else None
    def flow(self, credit, drain=None, echo=None, properties=None, available=None):
        self.s.flow(UInt(self.handle), UInt(self.count), UInt(credit), available, drain, echo, properties)
    def get(self, timeout=5):
        parts, first, n = b"", None, 0
        while True:
            f = self.s.expect(TRANSFER, timeout=timeout)
            first = first or f
            n += 1
            self.s.in_id += 1
            parts += f.payload
            if not f[5]: break
        assert first[0] == self.handle, first
        self.count += 1
        return Got(first, parts, n)
    def many(self, n): return [self.get() for _ in range(n)]
    def settle(self, first, state, last=None, settled=True):
        """`first`: a message or its id."""
        first = first.id if isinstance(first, Got) else first
        last = last.id if isinstance(last, Got) else last
        self.s.send(DISPOSITION, [RECEIVER, UInt(first), None if last is None else UInt(last), settled, state])
    def accept(self, m, last=None, **kw): self.settle(m, D(ACCEPTED, []), last, **kw)
    def detach(self):
        self.s.send(DETACH, [UInt(self.handle), True])
        return self.s.expect(DETACH)


class Management:
    """The link pair for requests to the management node."""
    def __init__(self, s, name="management", credit=100):
        self.s, self.n = s, 0
        paired = {Sym("paired"): True}
        h = s.handles
        s.handles += 2
        self.sender = Sender(s, h, s.attach_raw([name, UInt(h), SENDER, UByte(1), None, D(SOURCE, ["me"]), D(TARGET, ["/management"]), None, None, UInt(0),
                                                 None, None, None, paired]))
        f = s.expect(FLOW)
        assert f[4] == h and f[6] == 8, f
        self.sender.credit = 8
        a = s.attach_raw([name, UInt(h + 1), RECEIVER, None, None, D(SOURCE, ["/management"]), D(TARGET, ["me"]), None, None, None, None, None, None,
                          paired])
        self.receiver = Receiver(s, h + 1, a)
        if credit: self.receiver.flow(credit)
    def ask(self, method, to, body=None, id=None):
        self.n += 1
        id = id or UInt(self.n)
        self.sender.put("", settled=True, message=enc(D(PROPERTIES, [id, None, to, method, "$me"])) + enc(D(VALUE, body)))
        return id
    def answer(self, id):
        m = self.receiver.get()
        p = m.section(PROPERTIES)
        assert p[5] == id and m.section(APPLICATION_PROPERTIES) == {"http:response": "1.1"} and m.settled and m.tag == b"", m.sections
        return int(p[3]), m.section(VALUE)
    def __call__(self, method, to, body=None):
        return self.answer(self.ask(method, to, body))


def message(body=None, header=None, annotations=None, properties=None, application=None, value=None):
    out = b""
    if header is not None: out += enc(D(HEADER, header))
    if annotations is not None: out += enc(D(ANNOTATIONS, annotations))
    if properties is not None: out += enc(D(PROPERTIES, properties))
    if application is not None: out += enc(D(APPLICATION_PROPERTIES, application))
    if value is not None: return out + enc(D(VALUE, value))
    return out + enc(D(DATA, body if isinstance(body, bytes) else (body or "").encode()))
