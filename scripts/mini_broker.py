import asyncio
import ssl

DEVICE_PUBLISH = ("telemetry", "status", "alerts", "command/ack", "image/status")
QUEUE_LIMIT = 1000


def mstr(s):
    b = s.encode()
    return len(b).to_bytes(2, "big") + b


def packet(head, body):
    n, ln = len(body), bytearray()
    while True:
        d, n = n & 127, n >> 7
        ln.append(d | 128 if n else d)
        if not n:
            return bytes([head]) + bytes(ln) + body


def matches(flt, topic):
    f, t = flt.split("/"), topic.split("/")
    for i, part in enumerate(f):
        if part == "#":
            return True
        if i >= len(t) or part not in ("+", t[i]):
            return False
    return len(f) == len(t)


class Session:
    def __init__(self, cid):
        self.cid, self.subs, self.queue = cid, {}, []
        self.writer, self.pid, self.inflight = None, 0, {}

    def send(self, topic, payload, qos, retain=False):
        qos = min(qos, max((q for f, q in self.subs.items() if matches(f, topic)), default=0))
        if self.writer is None:
            if qos and len(self.queue) < QUEUE_LIMIT:
                self.queue.append((topic, payload, qos))
            return
        head, body = 0x30 | qos << 1 | retain, mstr(topic)
        if qos:
            self.pid = self.pid % 65535 + 1
            self.inflight[self.pid] = (topic, payload, qos)
            body += self.pid.to_bytes(2, "big")
        self.writer.write(packet(head, body + payload))


class Broker:
    def __init__(self, admins=("backend",), acl=False):
        self.sessions, self.retained = {}, {}
        self.admins, self.acl = admins, acl
        self.stats = {"published": 0, "denied": 0, "rejected": 0}

    def allowed(self, cid, topic, write):
        if not self.acl or cid in self.admins:
            return True
        parts = topic.split("/", 2)
        if len(parts) < 3 or parts[:2] != ["microfarm", cid]:
            return False
        return parts[2] in (DEVICE_PUBLISH if write else ("command",))

    def publish(self, topic, payload, qos, retain=False):
        self.stats["published"] += 1
        if retain:
            self.retained.pop(topic, None)
            if payload:
                self.retained[topic] = (payload, qos)
        for s in list(self.sessions.values()):
            if any(matches(f, topic) for f in s.subs):
                s.send(topic, payload, qos)

    async def _read(self, r):
        head = (await r.readexactly(1))[0]
        n = shift = 0
        while True:
            b = (await r.readexactly(1))[0]
            n |= (b & 127) << shift
            shift += 7
            if not b & 128:
                return head, await r.readexactly(n)

    async def client(self, r, w):
        s = will = None
        try:
            head, b = await asyncio.wait_for(self._read(r), 10)
            if head != 0x10:
                return
            flags, keep, pos = b[7], b[8] << 8 | b[9], 10

            def field():
                nonlocal pos
                n = b[pos] << 8 | b[pos + 1]
                pos += 2 + n
                return b[pos - n:pos]
            cid = field().decode()
            if flags & 4:
                will = (field().decode(), field(), flags >> 3 & 3, bool(flags & 32))
            cert = w.get_extra_info("peercert")
            if cert is not None:            # mTLS: CN сертифіката = client id
                cn = dict(x[0] for x in cert["subject"]).get("commonName")
                if cn != cid:
                    self.stats["rejected"] += 1
                    w.write(b"\x20\x02\x00\x05")
                    will = None
                    return
            old = self.sessions.get(cid)
            present = bool(old) and not flags & 2
            if old and old.writer:
                old.writer.close()
            s = old if present else Session(cid)
            self.sessions[cid], s.writer = s, w
            w.write(bytes([0x20, 2, present, 0]))
            pending = list(s.inflight.values()) + s.queue
            s.inflight, s.queue = {}, []
            for item in pending:
                s.send(*item)
            while True:
                head, b = await asyncio.wait_for(self._read(r), keep * 1.5 if keep else None)
                kind = head & 0xF0
                if kind == 0x30:
                    n = b[0] << 8 | b[1]
                    topic, rest, qos = b[2:2 + n].decode(), b[2 + n:], head >> 1 & 3
                    if not self.allowed(cid, topic, True):
                        # IoT Core так само розриває з'єднання при забороні.
                        self.stats["denied"] += 1
                        return
                    self.publish(topic, rest[2:] if qos else rest, qos, bool(head & 1))
                    if qos:
                        w.write(b"\x40\x02" + rest[:2])
                elif kind == 0x40:
                    s.inflight.pop(b[0] << 8 | b[1], None)
                elif kind == 0x80:
                    pos, codes = 2, bytearray()
                    while pos < len(b):
                        flt = field().decode()
                        ok = self.allowed(cid, flt, False)
                        codes.append(min(b[pos], 1) if ok else 0x80)
                        if ok:
                            s.subs[flt] = min(b[pos], 1)
                        pos += 1
                    w.write(packet(0x90, b[:2] + bytes(codes)))
                    for t, (p, q) in self.retained.items():
                        if any(matches(f, t) for f in s.subs):
                            s.send(t, p, q, True)
                elif kind == 0xC0:
                    w.write(b"\xd0\x00")
                elif kind == 0xE0:
                    will = None
                    return
                await w.drain()
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError, IndexError):
            pass
        finally:
            if s and s.writer is w:
                s.writer = None
                if will:
                    self.publish(*will)
            w.close()

    async def start(self, host="127.0.0.1", port=1883, tls=None):
        return await asyncio.start_server(self.client, host, port, ssl=tls, backlog=2048)


def server_tls(cert, key, ca):
    """Сервер вимагає клієнтський сертифікат, виданий нашим CA."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(cert, key)
    ctx.load_verify_locations(ca)
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


if __name__ == "__main__":
    async def _main():
        server = await Broker().start("0.0.0.0", 1883)
        print("MQTT-брокер слухає порт 1883")
        await server.serve_forever()
    asyncio.run(_main())
