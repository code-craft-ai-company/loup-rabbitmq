"""An MQTT client for 3.1, 3.1.1 and 5.0, which shows all that the broker says and can break the rules."""
import socket, struct, time
from web_socket import BINARY, WebSocket

CONNECT, CONNACK, PUBLISH, PUBACK, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT, AUTH = (
    1, 2, 3, 4, 8, 9, 10, 11, 12, 13, 14, 15)
# name: (identifier, type)
PROPS = {"payload_format": (1, "b"), "message_expiry": (2, "i"), "content_type": (3, "s"), "response_topic": (8, "s"),
         "correlation": (9, "d"), "subscription_id": (11, "v"), "session_expiry": (17, "i"), "client_id": (18, "s"),
         "keep_alive": (19, "h"), "auth_method": (21, "s"), "auth_data": (22, "d"), "request_problem": (23, "b"),
         "will_delay": (24, "i"), "request_response": (25, "b"), "response_info": (26, "s"), "server_reference": (28, "s"),
         "reason": (31, "s"), "receive_max": (33, "h"), "alias_max": (34, "h"), "alias": (35, "h"), "max_qos": (36, "b"),
         "retain_available": (37, "b"), "user": (38, "p"), "max_packet": (39, "i"), "wildcards": (40, "b"),
         "subscription_ids": (41, "b"), "shared": (42, "b")}
BY_ID = {v[0]: (k, v[1]) for k, v in PROPS.items()}


class Gone(Exception):
    """The broker closed the connection; `code` is that of its DISCONNECT, if it sent one."""

    def __init__(self, code=None):
        super().__init__(code)
        self.code = code


class Refused(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def varint(n):
    out = b""
    while True:
        n, d = n >> 7, n & 127
        out += bytes([d | (128 if n else 0)])
        if not n:
            return out


def text(s):
    b = s if isinstance(s, bytes) else s.encode()
    return struct.pack("!H", len(b)) + b


def props(values):
    out = b""
    for k, v in values.items():
        i, t = PROPS[k]
        for x in v if k == "user" or isinstance(v, list) else [v]:
            out += bytes([i]) + (text(x[0]) + text(x[1]) if t == "p" else text(x) if t in "sd" else varint(x) if t == "v"
                                 else struct.pack({"b": "!B", "h": "!H", "i": "!I"}[t], x))
    return varint(len(out)) + out


def packet(kind, flags, body):
    return bytes([kind << 4 | flags]) + varint(len(body)) + body


class Reader:
    def __init__(self, b):
        self.b, self.at = b, 0

    def take(self, n):
        assert self.at + n <= len(self.b), (self.b, self.at, n)
        self.at += n
        return self.b[self.at - n:self.at]

    def number(self, n):
        return int.from_bytes(self.take(n), "big")

    def varint(self):
        n = shift = 0
        while True:
            d = self.number(1)
            n, shift = n | (d & 127) << shift, shift + 7
            if d < 128:
                return n

    def data(self):
        return self.take(self.number(2))

    def text(self):
        return self.data().decode()

    def props(self):
        end = self.varint()
        end += self.at
        out = {}
        while self.at < end:
            k, t = BY_ID[self.varint()]
            v = ((self.text(), self.text()) if t == "p" else self.text() if t == "s" else self.data() if t == "d"
                 else self.varint() if t == "v" else self.number({"b": 1, "h": 2, "i": 4}[t]))
            if k in ("user", "subscription_id"):
                out.setdefault(k, []).append(v)
            else:
                assert k not in out, (k, out)
                out[k] = v
        assert self.at == end
        return out

    def rest(self):
        return self.take(len(self.b) - self.at)


class Message:
    def __init__(self, topic, payload, qos, retain, dup, id, props):
        self.topic, self.payload, self.qos, self.retain, self.dup, self.id, self.props = topic, payload, qos, retain, dup, id, props

    def __repr__(self):
        return "Message(%r, %r, qos=%d, retain=%s, dup=%s, id=%s, %r)" % (
            self.topic, self.payload[:80], self.qos, self.retain, self.dup, self.id, self.props)


class Mqtt:
    """`version` 3, 4 or 5; `will` (topic, payload, qos, retain, props). Connects at once unless `connects` is False."""

    def __init__(self, port, id="", version=5, clean=True, connects=True, web=False, timeout=10, acks=True, host="127.0.0.1",
        **more):
        self.version, self.id, self.acks, self.timeout = version, id, acks, timeout
        self.web = WebSocket(port, "/ws", protocols=["mqtt"], timeout=timeout) if web else None
        self.socket = self.web.socket if web else socket.create_connection((host, port), timeout)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.data, self.messages, self.others, self.next_id, self.code, self.is_gone = b"", [], [], 0, None, False
        self.present, self.props = None, {}
        if connects:
            self.connect(clean=clean, **more)

    # ---- bytes

    def raw(self, b):
        if self.web:
            self.web.send(b, BINARY)
        else:
            self.socket.sendall(b)

    def _more(self, until):
        left = until - time.time()
        if left <= 0:
            raise TimeoutError
        self.socket.settimeout(left)
        try:
            if self.web:
                b = self.web.read(left)
            else:
                b = self.socket.recv(1 << 20)
        except (socket.timeout, TimeoutError):
            raise TimeoutError from None
        except (ConnectionError, OSError):
            b = b""
        if not b:
            self.is_gone = True
            raise Gone(self.code)
        self.data += b

    def packet(self, timeout=None):
        """The next packet of the broker's: (kind, flags, Reader)."""
        until = time.time() + (self.timeout if timeout is None else timeout)
        while True:
            n = shift = 0
            for i in range(1, len(self.data)):
                d = self.data[i]
                n, shift = n | (d & 127) << shift, shift + 7
                if d < 128:
                    if len(self.data) < i + 1 + n:
                        break
                    first, body, self.data = self.data[0], self.data[i + 1:i + 1 + n], self.data[i + 1 + n:]
                    return first >> 4, first & 15, Reader(body)
            self._more(until)

    def pump(self, timeout=None):
        """Takes one packet, sorts it in and gives what it is."""
        kind, flags, r = self.packet(timeout)
        if kind == PUBLISH:
            qos, topic = flags >> 1 & 3, r.text()
            id = r.number(2) if qos else None
            p = r.props() if self.version == 5 else {}
            m = Message(topic, r.rest(), qos, bool(flags & 1), bool(flags & 8), id, p)
            self.messages.append(m)
            if qos and self.acks:
                self.puback(id)
        elif kind == DISCONNECT:
            self.code = r.number(1) if r.b else 0
        else:
            self.others.append((kind, r))
        return kind

    def _await(self, kind, id=None, timeout=None):
        until = time.time() + (self.timeout if timeout is None else timeout)
        while True:
            for i, (k, r) in enumerate(self.others):
                if k == kind and (id is None or int.from_bytes(r.b[:2], "big") == id):
                    del self.others[i]
                    return r
            self.pump(max(0, until - time.time()))

    # ---- what a client says

    def connect(self, clean=True, user="guest", password="guest", keepalive=0, will=None, protocol=None, level=None, reads=True,
        **more):
        flags, body = (2 if clean else 0), b""
        if will:
            topic, payload, qos, retain, wp = (list(will) + [0, False, {}][len(will) - 2:])
            flags |= 4 | qos << 3 | (32 if retain else 0)
            body = (props(wp) if self.version == 5 else b"") + text(topic) + text(payload)
        if user is not None:
            flags |= 128
            body += text(user)
        if password is not None:
            flags |= 64
            body += text(password)
        name = protocol or ("MQIsdp" if self.version == 3 else "MQTT")
        self.raw(packet(CONNECT, 0, text(name) + struct.pack("!BBH", level or self.version, flags, keepalive)
                        + (props(more) if self.version == 5 else b"") + text(self.id) + body))
        if not reads:
            return
        r = self._await(CONNACK)
        self.present, code = r.number(1) == 1, r.number(1)
        self.props = r.props() if self.version == 5 else {}
        assert r.rest() == b""
        if code:
            raise Refused(code)

    def _id(self):
        self.next_id = self.next_id % 65535 + 1
        return self.next_id

    def publish(self, topic, payload=b"", qos=0, retain=False, dup=False, id=None, waits=True, **more):
        """The code of the answer if `qos` is 1 and it `waits`."""
        b = payload if isinstance(payload, bytes) else payload.encode()
        if qos and id is None:
            id = self._id()
        self.raw(packet(PUBLISH, qos << 1 | (1 if retain else 0) | (8 if dup else 0), text(topic)
            + (struct.pack("!H", id) if qos else b"")
                        + (props(more) if self.version == 5 else b"") + b))
        if qos and waits:
            return self.answer(id)
        return id

    def answer(self, id, timeout=None):
        r = self._await(PUBACK, id, timeout)
        r.take(2)
        return r.number(1) if len(r.b) > 2 else 0

    def subscribe(self, *filters, id=None, **more):
        """Each a filter or (filter, qos) or (filter, qos, {nl, rap, rh}); the codes."""
        id, body = id or self._id(), b""
        for f in filters:
            f = (f,) if isinstance(f, str) else f
            o = f[2] if len(f) > 2 else {}
            flags = (f[1] if len(f) > 1 else 0) | o.get("nl", 0) << 2 | o.get("rap", 0) << 3 | o.get("rh", 0) << 4
            body += text(f[0]) + bytes([flags])
        self.raw(packet(SUBSCRIBE, 2, struct.pack("!H", id) + (props(more) if self.version == 5 else b"") + body))
        r = self._await(SUBACK, id)
        r.take(2)
        if self.version == 5:
            assert r.props() == {}
        return list(r.rest())

    def unsubscribe(self, *filters, **more):
        id = self._id()
        self.raw(packet(UNSUBSCRIBE, 2, struct.pack("!H", id) + (props(more) if self.version == 5 else b"")
                        + b"".join(text(f) for f in filters)))
        r = self._await(UNSUBACK, id)
        r.take(2)
        if self.version == 5:
            assert r.props() == {}
        return list(r.rest())

    def puback(self, id, code=0):
        self.raw(packet(PUBACK, 0, struct.pack("!H", id) + (bytes([code, 0]) if code else b"")))

    def ping(self, timeout=None):
        self.raw(packet(PINGREQ, 0, b""))
        self._await(PINGRESP, timeout=timeout)

    def disconnect(self, code=None, **more):
        self.raw(packet(DISCONNECT, 0, b"" if code is None and not more else bytes([code or 0]) + props(more)))
        self.gone(self.code)

    def drop(self):
        self.socket.close()

    # ---- what it hears

    def message(self, payload=None, timeout=None):
        """The next message."""
        until = time.time() + (self.timeout if timeout is None else timeout)
        while not self.messages:
            self.pump(max(0, until - time.time()))
        m = self.messages.pop(0)
        if payload is not None:
            assert m.payload == (payload if isinstance(payload, bytes) else payload.encode()), (m, payload)
        return m

    def expect(self, topic, *payloads):
        for p in payloads:
            m = self.message(p)
            assert m.topic == topic, (m, topic)

    def nothing(self, seconds=0.3):
        until = time.time() + seconds
        while not self.messages:
            try:
                self.pump(max(0, until - time.time()))
            except TimeoutError:
                return
        raise AssertionError(self.messages)

    def gone(self, code=None, timeout=None):
        """Waits for the broker to close; `code` is that of the DISCONNECT that it has to send before, if any."""
        until = time.time() + (self.timeout if timeout is None else timeout)
        try:
            while True:
                self.pump(max(0, until - time.time()))
        except Gone as e:
            assert e.code == code, (e.code, code)
        self.socket.close()
