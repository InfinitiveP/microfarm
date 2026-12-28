import asyncio
import importlib.util
import json
import os
import random
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / p) for p in ("src", "scripts", "tests/shim")]

import local_stand                       # noqa: E402
import machine                           # noqa: E402
from mini_broker import Broker           # noqa: E402


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Loop:
    """Цикл asyncio у власному потоці."""

    def __init__(self):
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()

    def run(self, coro, timeout=30):
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)


class WanProxy:
    """TCP-проксі, що імітує глобальну мережу: затримка, обрив, смуга."""

    def __init__(self, target, delay_ms=(0, 0), rate_bps=None):
        self.target, self.delay, self.rate = target, delay_ms, rate_bps
        self.cut, self.writers, self.port, self.bytes_up = False, set(), free_port(), 0

    async def _pump(self, r, w, up):
        q = asyncio.Queue()

        async def deliver():
            while (item := await q.get()) is not None:
                at, data = item
                await asyncio.sleep(max(0, at - time.monotonic()))
                if up and self.rate:
                    await asyncio.sleep(len(data) * 8 / self.rate)
                w.write(data)
                await w.drain()
            w.close()
        task, last = asyncio.create_task(deliver()), 0
        try:
            while data := await r.read(4096):
                if up:
                    self.bytes_up += len(data)
                last = max(last, time.monotonic() + random.uniform(*self.delay) / 1000)
                q.put_nowait((last, data))
        except OSError:
            pass
        q.put_nowait(None)
        await asyncio.wait([task])

    async def client(self, r, w):
        if self.cut:
            w.close()
            return
        r2, w2 = await asyncio.open_connection("127.0.0.1", self.target)
        self.writers |= {w, w2}
        await asyncio.gather(self._pump(r, w2, True), self._pump(r2, w, False),
                             return_exceptions=True)
        self.writers -= {w, w2}

    async def start(self):
        self.server = await asyncio.start_server(self.client, "127.0.0.1", self.port)

    async def set_cut(self, cut):
        self.cut = cut
        if cut:
            for w in list(self.writers):
                w.transport.abort()


def load_firmware(workdir, port, **overrides):
    """Імпортує незмінений wokwi/app.py і підставляє адресу брокера."""
    if not hasattr(time, "ticks_ms"):
        time.ticks_ms = lambda: int(time.monotonic() * 1000)
        time.ticks_diff = lambda a, b: a - b
    os.chdir(workdir)
    machine.PINS.update({4: 1, 26: 0, 27: 0})
    machine.ANALOG.update({34: 0.4, 35: 0.55})
    spec = importlib.util.spec_from_file_location("firmware", ROOT / "wokwi/app.py")
    fw = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fw)
    for k, v in {"MQTT_HOST": "127.0.0.1", "MQTT_PORT": port, "MQTT_TLS": False,
                 "CONTROL_S": 0.1, **overrides}.items():
        setattr(fw, k, v)
    return fw


class Lab:
    def __init__(self, workdir, delay_ms=(0, 0), **overrides):
        self.net = Loop()
        self.broker, broker_port = Broker(), free_port()
        self.net.run(self.broker.start(port=broker_port))
        self.wan = WanProxy(broker_port, delay_ms)
        self.net.run(self.wan.start())
        self.http_port = free_port()
        self.service, self.objects = local_stand.build(self.http_port, None, [
            ("shelf-001", "alice", "shelf"), ("cam-001", "alice", "camera"),
            ("shelf-bob", "bob", "shelf")])
        self.bridge = local_stand.make_bridge("127.0.0.1", broker_port)
        self.service.publish = lambda t, m: self.bridge.publish(t, json.dumps(m), qos=1)
        self.http = local_stand.make_http(self.objects, self.http_port)
        self.fw = load_firmware(workdir, self.wan.port, **overrides)
        self.edge = Loop()
        self.task = asyncio.run_coroutine_threadsafe(self.fw.main(), self.edge.loop)
        self.token = local_stand.make_token("alice")

    @property
    def repo(self):
        return self.service.repo

    def rows(self, device="shelf-001"):
        with self.repo.lock:
            return list(self.repo.telemetry.get(device, {}).values())

    def call(self, method, path, body=None, token="alice", headers=None):
        h = {"Content-Type": "application/json", **(headers or {})}
        if token:
            h["Authorization"] = "Bearer " + (
                local_stand.make_token(token) if token in ("alice", "bob") else token)
        data = body if isinstance(body, bytes) else json.dumps(body).encode() if body else None
        req = urllib.request.Request(f"http://127.0.0.1:{self.http_port}{path}",
                                     data, h, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            raw = e.read()
            return e.code, json.loads(raw) if raw[:1] == b"{" else raw.decode()

    def command(self, name, params=None, headers=None):
        code, out = self.call("POST", "/devices/shelf-001/commands",
                              {"command": name, "params": params or {}}, headers=headers)
        assert code == 202, out
        return out["command_id"]

    def wait(self, check, timeout=15, step=0.02):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if value := check():
                return value
            time.sleep(step)
        raise AssertionError("умова не виконалась за відведений час")

    def final(self, cid, timeout=15):
        return self.wait(lambda: (c := self.repo.get_command(cid))["state"] in
                         ("succeeded", "failed", "expired") and c, timeout)

    def close(self):
        self.task.cancel()
        self.bridge.loop_stop()
        self.http.shutdown()
        time.sleep(0.1)
        os.chdir(ROOT)
