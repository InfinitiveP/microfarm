import argparse
import asyncio
import base64
import hashlib
import hmac
import json
import os
import socket
import ssl
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, quote, urlsplit

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "scripts")]

from microfarm import handlers                       # noqa: E402
from microfarm.model import device_key               # noqa: E402
from microfarm.repo import MemoryRepo                # noqa: E402
from microfarm.service import Service, log           # noqa: E402

MASTER_KEY = os.environ.get("MASTER_KEY", "demo-master")
DEV_SECRET = os.environ.get("DEV_JWT_SECRET") or uuid.uuid4().hex


def b64(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def make_token(user, ttl=3600):
    """Токен лише для стенда. У хмарі токени видає Cognito."""
    head = b64(b'{"alg":"HS256","typ":"JWT"}')
    body = b64(json.dumps({"sub": user, "exp": int(time.time()) + ttl}).encode())
    sig = hmac.new(DEV_SECRET.encode(), f"{head}.{body}".encode(), hashlib.sha256)
    return f"{head}.{body}.{b64(sig.digest())}"


def read_token(header):
    """Повертає claims або None, як JWT-авторизатор API Gateway."""
    try:
        head, body, sig = header.removeprefix("Bearer ").split(".")
        good = hmac.new(DEV_SECRET.encode(), f"{head}.{body}".encode(), hashlib.sha256)
        claims = json.loads(base64.urlsafe_b64decode(body + "=="))
        if hmac.compare_digest(sig, b64(good.digest())) and claims["exp"] > time.time():
            return claims
    except (ValueError, KeyError, AttributeError):
        pass
    return None


class LocalObjects:
    """Замінник S3: підписані URL зі строком дії, дані в пам'яті."""

    def __init__(self, base):
        self.base, self.data = base, {}

    def _url(self, method, key, ttl):
        exp = int(time.time()) + ttl
        return f"{self.base}/blob/{quote(key)}?exp={exp}&sig={self.sign(method, key, exp)}"

    @staticmethod
    def sign(method, key, exp):
        return hmac.new(DEV_SECRET.encode(), f"{method}|{key}|{exp}".encode(),
                        hashlib.sha256).hexdigest()

    def check(self, method, key, query):
        exp = int(query.get("exp", 0))
        return exp > time.time() and hmac.compare_digest(
            query.get("sig", ""), self.sign(method, key, exp))

    def upload_url(self, key, ttl):
        return self._url("PUT", key, ttl)

    def view_url(self, key, ttl=300):
        return self._url("GET", key, ttl)

    def read(self, key):
        return self.data[key]


def make_http(objects, port):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def reply(self, code, body, headers=None):
            body = body if isinstance(body, bytes) else body.encode()
            self.send_response(code)
            for k, v in {"Content-Length": str(len(body)), **(headers or {})}.items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def body(self):
            return self.rfile.read(int(self.headers.get("Content-Length") or 0))

        def do(self):
            u, method = urlsplit(self.path), self.command
            query, data = dict(parse_qsl(u.query)), self.body()
            if u.path == "/" and method == "GET":
                return self.reply(200, (ROOT / "web/index.html").read_bytes(),
                                  {"Content-Type": "text/html; charset=utf-8"})
            if u.path == "/dev/token" and method == "POST":
                return self.reply(200, json.dumps(
                    {"token": make_token(json.loads(data or b"{}").get("user", "alice"))}),
                    {"Content-Type": "application/json"})
            if u.path.startswith("/blob/"):
                from urllib.parse import unquote
                key = unquote(u.path[6:])
                if not objects.check(method, key, query):
                    return self.reply(403, "AccessDenied")
                if method == "GET":
                    return self.reply(200, objects.data[key], {"Content-Type": "image/jpeg"})
                objects.data[key] = data
                self.reply(200, "")
                return handlers.image_created(
                    {"Records": [{"s3": {"object": {"key": quote(key)}}}]})
            claims = read_token(self.headers.get("Authorization") or "")
            r = handlers.api({
                "rawPath": u.path, "queryStringParameters": query,
                "headers": {k.lower(): v for k, v in self.headers.items()},
                "body": data.decode("utf-8", "replace"),
                "requestContext": {
                    "requestId": uuid.uuid4().hex, "http": {"method": method},
                    "authorizer": {"jwt": {"claims": claims}} if claims else {}}})
            self.reply(r["statusCode"], r["body"], r["headers"])

        do_GET = do_POST = do_PUT = do

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


SUFFIXES = ("telemetry", "status", "alerts", "command/ack", "image/status")


class Clock:
    """Годинник стенда. Вузол бере час з NTP, а годинник ПК може відставати,
    і тоді команди зі строком дії 60 с надходили б уже простроченими."""

    def __init__(self):
        self.skew = 0

    def __call__(self):
        return int(time.time() * 1000) + self.skew

    def observe(self, ts):
        """Час вимірювання не буває майбутнім: різниця показує відставання ПК."""
        ahead = ts - self()
        if 2_000 < ahead < 86_400_000:
            self.skew += ahead
            log("clock_corrected", skew_ms=self.skew,
                hint="годинник ПК відстає, увімкніть синхронізацію часу Windows")


def make_bridge(host, port, tls=None, devices=("+",), client_id="backend", clock=None):
    """Замінник правил IoT Core: тема MQTT -> подія для ingest()."""
    import paho.mqtt.client as paho
    c = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id=client_id)
    if tls:
        c.tls_set_context(tls)
    ready = threading.Event()

    def on_connect(client, *_):
        client.subscribe([(f"microfarm/{d}/{s}", 1) for d in devices for s in SUFFIXES])

    def on_message(client, _, m):
        _, device_id, kind = m.topic.split("/", 2)
        try:
            msg = json.loads(m.payload)
            assert isinstance(msg, dict)
        except (ValueError, AssertionError):
            log("rejected", device_id=device_id, kind=kind, code="INVALID_JSON",
                size=len(m.payload))
            return
        if clock and kind == "telemetry" and type(msg.get("ts")) is int:
            clock.observe(msg["ts"])
        handlers.ingest({**msg, "device_id": device_id, "kind": kind})

    c.on_connect, c.on_message = on_connect, on_message
    c.on_subscribe = lambda *_: ready.set()
    c.connect(host, port, keepalive=60)
    c.loop_start()
    if not ready.wait(15):
        raise SystemExit("не вдалося підписатися на теми брокера")
    return c


def build(http_port, publish, devices, clock=None):
    objects = LocalObjects(f"http://127.0.0.1:{http_port}")
    repo = MemoryRepo()
    for device_id, owner, kind in devices:
        repo.put_device({"device_id": device_id, "owner_id": owner, "type": kind,
                         "name": f"{kind} {device_id}"})
    service = Service(repo, publish, objects, MASTER_KEY, clock=clock)
    handlers.set_service(service)
    return service, objects


def busy(port):
    """Windows дозволяє двом програмам слухати один порт, тому перевіряємо самі."""
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--broker", help="адреса брокера; типово broker.hivemq.com з TLS")
    p.add_argument("--local", action="store_true", help="власний брокер, без інтернету")
    p.add_argument("--port", type=int, default=1883)
    p.add_argument("--tls", action="store_true")
    p.add_argument("--device", default="shelf-001")
    p.add_argument("--camera", default="cam-001")
    p.add_argument("--http", type=int, default=8080)
    a = p.parse_args()
    if busy(a.http):
        sys.exit(f"Порт {a.http} зайнятий: стенд уже працює в іншому вікні. "
                 f"Панель: http://127.0.0.1:{a.http}")
    if not a.broker and not a.local:
        a.broker, a.port, a.tls = "broker.hivemq.com", 8883, True
    if a.local:
        a.broker, a.tls = None, False
        if busy(a.port):
            sys.exit(f"Порт {a.port} зайнятий іншим брокером")
        from mini_broker import Broker
        loop = asyncio.new_event_loop()
        threading.Thread(target=loop.run_forever, daemon=True).start()
        asyncio.run_coroutine_threadsafe(Broker().start("0.0.0.0", a.port), loop).result()
    clock = Clock()
    service, objects = build(a.http, None, [(a.device, "alice", "shelf"),
                                            (a.camera, "alice", "camera"),
                                            ("shelf-bob", "bob", "shelf")], clock)
    try:
        bridge = make_bridge(a.broker or "127.0.0.1", a.port,
                             ssl.create_default_context() if a.tls else None,
                             (a.device, a.camera), f"backend-{uuid.uuid4().hex[:8]}", clock)
    except OSError as e:
        sys.exit(f"Немає з'єднання з брокером {a.broker}:{a.port}: {e}")
    service.publish = lambda t, m: bridge.publish(t, json.dumps(m), qos=1)
    make_http(objects, a.http)
    print(f"Брокер:                {a.broker or '127.0.0.1'}:{a.port}"
          + (" (власний, Wokwi його не бачить)" if a.local else ""))
    print(f"Веб-панель:            http://127.0.0.1:{a.http}")
    print(f"DEVICE_ID у прошивці:  {a.device}")
    print(f"DEVICE_KEY у прошивці: {device_key(MASTER_KEY, a.device)}")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        bridge.loop_stop()


if __name__ == "__main__":
    main()
