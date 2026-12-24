"""A client of the stream protocol that does only what it is told, for the checks of the protocol itself."""
import socket, struct, time

(DECLARE_PUBLISHER, PUBLISH, PUBLISH_CONFIRM, PUBLISH_ERROR, QUERY_SEQUENCE, DELETE_PUBLISHER, SUBSCRIBE, DELIVER, CREDIT, STORE_OFFSET,
 QUERY_OFFSET, UNSUBSCRIBE, CREATE, DELETE, METADATA, METADATA_UPDATE, PEER_PROPERTIES, SASL_HANDSHAKE, SASL_AUTHENTICATE, TUNE, OPEN,
 CLOSE, HEARTBEAT, ROUTE, PARTITIONS, CONSUMER_UPDATE, VERSIONS, STATS, CREATE_SUPER, DELETE_SUPER, RESOLVE) = range(1, 32)
OK, NO_STREAM, ID_EXISTS, NO_ID, EXISTS, NOT_AVAILABLE, NO_MECHANISM, AUTH_FAILURE, SASL_ERROR, SASL_CHALLENGE, LOOPBACK, NO_VHOST, \
    UNKNOWN_FRAME, TOO_LARGE, INTERNAL, REFUSED, PRECONDITION, NO_PUBLISHER, NO_OFFSET, SAME_MECHANISM, SAME_USER = range(1, 22)
FIRST, LAST, NEXT, OFFSET, TIMESTAMP = ("first",), ("last",), ("next",), "offset", "timestamp"


def text(s):
    b = s if isinstance(s, bytes) else s.encode()
    return struct.pack(">H", len(b)) + b


def texts(all):
    return struct.pack(">I", len(all)) + b"".join(text(x) for x in all)


def pairs(d):
    return struct.pack(">I", len(d)) + b"".join(text(k) + text(v) for k, v in d.items())


def spec(offset):
    kind = {"none": 0, "first": 1, "last": 2, "next": 3, "offset": 4, "timestamp": 5}[offset[0]]
    out = struct.pack(">H", kind)
    if kind == 4:
        out += struct.pack(">Q", offset[1])
    if kind == 5:
        out += struct.pack(">q", offset[1])
    return out


class Reader:
    def __init__(self, b):
        self.b, self.at = b, 0

    def take(self, f):
        v = struct.unpack_from(">" + f, self.b, self.at)
        self.at += struct.calcsize(">" + f)
        return v[0] if len(v) == 1 else v

    def text(self):
        n = self.take("H")
        if n == 65535:
            return None
        self.at += n
        return self.b[self.at - n:self.at].decode()

    def texts(self):
        return [self.text() for _ in range(self.take("I"))]

    def pairs(self):
        return {self.text(): self.text() for _ in range(self.take("I"))}

    def rest(self):
        return self.b[self.at:]


class Frame:
    def __init__(self, b):
        key, self.version = struct.unpack_from(">HH", b)
        self.key, self.isResponse, self.body = key & 0x7fff, key >= 0x8000, b[4:]


class Closed(Exception):
    pass


class StreamClient:
    def __init__(self, port, user="guest", password="guest", vhost="/", open=True, frame_max=None, heartbeat=0, properties=None,
                 host="127.0.0.1"):
        self.s = socket.create_connection((host, port), 5)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buffer, self.waiting, self.correlation = b"", [], 0
        if open:
            self.begin(user, password, vhost, frame_max, heartbeat, properties)

    # ---- frames

    def send(self, key, body=b"", version=1):
        self.s.sendall(struct.pack(">IHH", len(body) + 4, key, version) + body)

    def next(self, wait=5):
        """The next frame; None if there is none."""
        if self.waiting:
            return self.waiting.pop(0)
        return self.read(wait)

    def read(self, wait):
        end = time.time() + wait
        while True:
            if len(self.buffer) >= 4:
                n = struct.unpack_from(">I", self.buffer)[0]
                if len(self.buffer) >= 4 + n:
                    f = Frame(self.buffer[4:4 + n])
                    self.buffer = self.buffer[4 + n:]
                    return f
            left = end - time.time()
            if left <= 0:
                return None
            self.s.settimeout(left)
            try:
                b = self.s.recv(1 << 20)
            except socket.timeout:
                return None
            except ConnectionError:
                raise Closed()
            if not b:
                raise Closed()
            self.buffer += b

    def expect(self, key, wait=5, isResponse=False):
        """The next frame of that kind; others wait."""
        for i, f in enumerate(self.waiting):
            if f.key == key and f.isResponse == isResponse:
                return self.waiting.pop(i)
        end = time.time() + wait
        while True:
            f = self.read(max(0, end - time.time()))
            if f is None:
                raise AssertionError("no frame %d came" % key)
            if f.key == key and f.isResponse == isResponse:
                return f
            self.waiting.append(f)

    def ask(self, key, body=b"", version=1):
        """Code and rest of the answer."""
        self.correlation += 1
        self.send(key, struct.pack(">I", self.correlation) + body, version)
        f = self.expect(key, 12, True)
        n, code = struct.unpack_from(">IH", f.body)
        assert n == self.correlation, (n, self.correlation)
        return code, Reader(f.body[6:])

    def closes(self, wait=5):
        """Whether the broker closes the connection."""
        try:
            end = time.time() + wait
            while time.time() < end:
                f = self.read(max(0.01, end - time.time()))
                if f is not None:
                    self.waiting.append(f)
        except Closed:
            return True
        return False

    def drop(self):
        self.s.close()

    # ---- commands

    def hello(self, properties=None):
        code, r = self.ask(PEER_PROPERTIES, pairs(properties or {"product": "check"}))
        assert code == OK, code
        return r.pairs()

    def handshake(self):
        code, r = self.ask(SASL_HANDSHAKE)
        assert code == OK, code
        return r.texts()

    def login(self, user="guest", password="guest", mechanism="PLAIN", data=None):
        if data is None:
            data = b"\0" + user.encode() + b"\0" + password.encode()
        return self.ask(SASL_AUTHENTICATE, text(mechanism) + struct.pack(">I", len(data)) + data)[0]

    def begin(self, user, password, vhost, frame_max=None, heartbeat=0, properties=None):
        self.server = self.hello(properties)
        self.handshake()
        code = self.login(user, password)
        assert code == OK, code
        self.tuned = struct.unpack(">II", self.expect(TUNE).body)
        self.tune(self.tuned[0] if frame_max is None else frame_max, heartbeat)
        code, r = self.ask(OPEN, text(vhost))
        assert code == OK, code
        self.open = r.pairs()

    def tune(self, frame_max, heartbeat):
        self.send(TUNE | 0x8000, struct.pack(">II", frame_max, heartbeat))

    def close(self):
        code, _ = self.ask(CLOSE, struct.pack(">H", 1) + text("bye"))
        assert code == OK and self.closes()
        self.s.close()

    def create(self, name, **args):
        return self.ask(CREATE, text(name) + pairs({k.replace("_", "-"): str(v) for k, v in args.items()}))[0]

    def delete(self, name):
        return self.ask(DELETE, text(name))[0]

    def create_super(self, name, partitions, keys, **args):
        return self.ask(CREATE_SUPER, text(name) + texts(partitions) + texts(keys)
                        + pairs({k.replace("_", "-"): str(v) for k, v in args.items()}))[0]

    def delete_super(self, name):
        return self.ask(DELETE_SUPER, text(name))[0]

    def metadata(self, *names):
        """Endpoints, and for each stream code, leader and replicas."""
        self.correlation += 1
        self.send(METADATA, struct.pack(">I", self.correlation) + texts(names))
        r = Reader(self.expect(METADATA, 5, True).body)
        assert r.take("I") == self.correlation
        ends = {}
        for _ in range(r.take("I")):
            i, h, p = r.take("H"), r.text(), r.take("I")
            ends[i] = (h, p)
        out = {}
        for _ in range(r.take("I")):
            name, code, leader = r.text(), r.take("H"), r.take("h")
            replicas = [r.take("h") for _ in range(r.take("I"))]
            out[name] = (code, ends.get(leader), [ends[i] for i in replicas])
        return ends, out

    def declare(self, id, stream, reference=""):
        return self.ask(DECLARE_PUBLISHER, bytes([id]) + text(reference) + text(stream))[0]

    def undeclare(self, id):
        return self.ask(DELETE_PUBLISHER, bytes([id]))[0]

    def publish(self, id, messages, first=1):
        """`messages` are bytes, or lists of them for an entry of several."""
        body = b""
        for i, m in enumerate(messages):
            body += struct.pack(">Q", first + i) + entry(m)
        self.send(PUBLISH, bytes([id]) + struct.pack(">I", len(messages)) + body)

    def publish_filtered(self, id, messages, first=1):
        body = b""
        for i, (value, m) in enumerate(messages):
            v = struct.pack(">h", -1) if value is None else text(value)
            body += struct.pack(">Q", first + i) + v + entry(m)
        self.send(PUBLISH, bytes([id]) + struct.pack(">I", len(messages)) + body, 2)

    def confirmed(self, n, id=None, wait=10):
        """The next publishing ids that are confirmed, n of them."""
        out = []
        while len(out) < n:
            r = Reader(self.expect(PUBLISH_CONFIRM, wait).body)
            who = r.take("B")
            assert id is None or who == id, (who, id)
            out += [r.take("Q") for _ in range(r.take("I"))]
        return out

    def errors(self, wait=5):
        r = Reader(self.expect(PUBLISH_ERROR, wait).body)
        return r.take("B"), [r.take("QH") for _ in range(r.take("I"))]

    def sequence(self, reference, stream):
        code, r = self.ask(QUERY_SEQUENCE, text(reference) + text(stream))
        return code, r.take("Q")

    def subscribe(self, id, stream, offset=FIRST, credit=10, **properties):
        body = bytes([id]) + text(stream) + spec(offset) + struct.pack(">H", credit)
        if properties:
            body += pairs({k.replace("_", "-"): v for k, v in properties.items()})
        return self.ask(SUBSCRIBE, body)[0]

    def subscribe_with(self, id, stream, offset, credit, properties):
        return self.ask(SUBSCRIBE, bytes([id]) + text(stream) + spec(offset) + struct.pack(">H", credit) + pairs(properties))[0]

    def unsubscribe(self, id):
        return self.ask(UNSUBSCRIBE, bytes([id]))[0]

    def credit(self, id, n):
        self.send(CREDIT, bytes([id]) + struct.pack(">H", n))

    def credit_refused(self, wait=5):
        r = Reader(self.expect(CREDIT, wait, True).body)
        return r.take("HB")

    def chunk(self, wait=5):
        """(subscription, first offset, messages, committed) of the next chunk; None if none comes."""
        for i, f in enumerate(self.waiting):
            if f.key == DELIVER:
                self.waiting.pop(i)
                return chunk_of(f)
        end = time.time() + wait
        while True:
            f = self.read(max(0, end - time.time()))
            if f is None:
                return None
            if f.key == DELIVER:
                return chunk_of(f)
            self.waiting.append(f)

    def messages(self, n, wait=5, credit=True):
        """n messages with their offsets."""
        out = []
        while len(out) < n:
            c = self.chunk(wait)
            if c is None:
                break
            out += [(c[1] + i, m) for i, m in enumerate(c[2])]
            if credit:
                self.credit(c[0], 1)
        return out

    def store(self, reference, stream, offset):
        self.send(STORE_OFFSET, text(reference) + text(stream) + struct.pack(">Q", offset))

    def stored(self, reference, stream):
        code, r = self.ask(QUERY_OFFSET, text(reference) + text(stream))
        return code, r.take("Q")

    def resolve(self, stream, offset):
        code, r = self.ask(RESOLVE, text(stream) + spec(offset) + pairs({}))
        return code, r.take("HQ")[1]

    def stats(self, stream):
        code, r = self.ask(STATS, text(stream))
        return code, {r.text(): r.take("q") for _ in range(r.take("I"))}

    def route(self, key, super_stream):
        code, r = self.ask(ROUTE, text(key) + text(super_stream))
        return code, r.texts()

    def partitions(self, super_stream):
        code, r = self.ask(PARTITIONS, text(super_stream))
        return code, r.texts()

    def versions(self, deliver=2):
        code, r = self.ask(VERSIONS, struct.pack(">IHHH", 1, DELIVER, 1, deliver))
        return code, {(v := r.take("HHH"))[0]: v[1:] for _ in range(r.take("I"))}

    def update(self, wait=5):
        """(correlation, subscription, active) of the next word about a single active consumer."""
        r = Reader(self.expect(CONSUMER_UPDATE, wait).body)
        n, id, active = r.take("IBB")
        return n, id, bool(active)

    def updated(self, correlation, offset=("none",), code=OK):
        self.send(CONSUMER_UPDATE | 0x8000, struct.pack(">IH", correlation, code) + spec(offset))

    def gone(self, wait=5):
        """The stream that a metadata update is about."""
        r = Reader(self.expect(METADATA_UPDATE, wait).body)
        return r.take("H"), r.text()


def entry(m):
    if isinstance(m, tuple):
        kind, count, size, data = m
        return struct.pack(">BHII", 0x80 | (kind << 4), count, size, len(data)) + data
    if isinstance(m, list):
        data = b"".join(struct.pack(">I", len(x)) + x for x in m)
        return struct.pack(">BHII", 0x80, len(m), len(data), len(data)) + data
    return struct.pack(">I", len(m)) + m


def chunk_of(f):
    b, committed = f.body, None
    id, at = b[0], 1
    if f.version == 2:
        committed, at = struct.unpack_from(">Q", b, 1)[0], 9
    magic, kind, entries, records, timestamp, epoch, first, crc, data, trailer, skip = struct.unpack_from(">BBHIqQQIIIB", b, at)
    assert magic == 0x50, magic
    b = b[at + 48:]
    if kind != 0:
        return id, first, [], committed
    assert len(b) == data, (len(b), data)
    out, i = [], 0
    while i < len(b):
        if b[i] & 0x80:
            head, count, size, n = struct.unpack_from(">BHII", b, i)
            i += 11
            assert (head >> 4) & 7 == 0
            j = i
            while j < i + n:
                m = struct.unpack_from(">I", b, j)[0]
                out.append(b[j + 4:j + 4 + m])
                j += 4 + m
            i += n
        else:
            n = struct.unpack_from(">I", b, i)[0]
            out.append(b[i + 4:i + 4 + n])
            i += 4 + n
    assert len(out) == records, (len(out), records)
    return id, first, out, committed
