import asyncio
import base64
import contextlib
import io
import json
import os
import platform
import statistics
import sys
import tempfile
import threading
import time
import tracemalloc
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / p) for p in ("src", "scripts", "tests", "tests/shim")]
from lab import Lab, Loop, WanProxy, free_port, load_firmware   # noqa: E402

MODES = ("latency", "public", "offline", "backlog", "load", "images", "restore")
WAN = (40, 120)     # затримка в один бік, мс


def pct(values):
    v = sorted(values)
    q = statistics.quantiles(v, n=100, method="inclusive")
    return {"n": len(v), "p50": round(q[49], 1), "p95": round(q[94], 1),
            "p99": round(q[98], 1), "max": round(v[-1], 1)}


def ready(lab):
    lab.wait(lambda: lab.repo.get_device("shelf-001").get("conn", {}).get("online"))


def latency():
    out = {"wan_one_way_ms": WAN}
    for name, delay in (("local", (0, 0)), ("wan", WAN)):
        lab = Lab(tempfile.mkdtemp(), delay, TELEMETRY_S=0.08)
        import microfarm.service as service
        service.COMMANDS_PER_MINUTE = 10_000
        ready(lab)
        delivered, done, api = [], [], []
        for i in range(40):
            t0 = time.perf_counter()
            cid = lab.command("LAMP_SET", {"on": i % 2})
            api.append((time.perf_counter() - t0) * 1000)
            c = lab.final(cid)
            delivered.append(c["delivered_at"] - c["created_at"])
            done.append(c["succeeded_at"] - c["created_at"])
        lab.wait(lambda: len(lab.rows()) >= 150, 40)
        out[name] = {"telemetry_ms": pct([r["received_at"] - r["ts"] for r in lab.rows()]),
                     "command_delivered_ms": pct(delivered),
                     "command_succeeded_ms": pct(done), "api_post_ms": pct(api)}
        lab.close()
    return out


def _outage(records, delay, flush_ms, period):
    lab = Lab(tempfile.mkdtemp(), delay, TELEMETRY_S=period, FLUSH_MS=flush_ms, BACKOFF_MAX_S=4)
    ready(lab)
    lab.wait(lambda: len(lab.rows()) > 5)
    lab.net.run(lab.wan.set_cut(True))
    lab.wait(lambda: len(lab.fw.queue) >= records, 60)
    lab.fw.TELEMETRY_S = 5                       # далі міряємо лише синхронізацію
    size = sum(f.stat().st_size for f in Path("buf").iterdir())
    n, before = len(lab.fw.queue), len(lab.rows())
    lab.net.run(lab.wan.set_cut(False))
    t0 = time.monotonic()
    curve = []

    def synced():
        curve.append((round(time.monotonic() - t0, 2), len(lab.fw.queue)))
        return lab.fw.mqtt.up and len(lab.fw.queue) == 0
    lab.wait(lambda: lab.fw.mqtt.up, 30)
    up = time.monotonic() - t0
    lab.wait(synced, 100, 0.25)
    took = time.monotonic() - t0 - up
    time.sleep(1)
    rows = lab.rows()
    ids = sorted(int(r["id"].split("-")[1]) for r in rows)
    out = {"buffered": n, "bytes_per_record": round(size / n, 1),
           "recovered": sum(1 for i in ids if i <= n + before),
           "missing": len(set(range(1, ids[-1] + 1)) - set(ids)),
           "duplicates_stored": len(ids) - len(set(ids)),
           "reconnect_s": round(up, 1), "sync_s": round(took, 1),
           "records_per_s": round(n / took, 2), "curve": curve[:: max(1, len(curve) // 60)]}
    lab.close()
    return out


def offline():
    return _outage(100, WAN, 250, 0.1)


def backlog():
    """480 записів = 8 годин роботи з періодом 60 с. Паузу зменшено для тесту."""
    return _outage(480, (5, 15), 15, 0.05)


def load():
    import local_stand
    from mini_broker import Broker
    out = []
    for n, period in ((10, 1), (100, 1), (1000, 5)):
        net, broker, port = Loop(), Broker(), free_port()
        net.run(broker.start(port=port))
        names = [f"shelf-{i:04d}" for i in range(n)]
        service, _ = local_stand.build(0, None, [(d, "alice", "shelf") for d in names])
        bridge = local_stand.make_bridge("127.0.0.1", port)
        fw = load_firmware(tempfile.mkdtemp(), port)
        rtt, sent, failed = [], [0], [0]

        async def device(name, i, stop):
            c = fw.Mqtt(name, (f"microfarm/{name}/status", '{"state":"offline"}'), lambda *_: 0)
            await asyncio.sleep(i / n * 5)
            await c.connect()
            await asyncio.sleep(max(0, stop - 20 - time.monotonic()) + i / n * period)
            k = 0
            while time.monotonic() < stop:
                k += 1
                sent[0] += 1
                try:
                    rtt.append(await c.publish(f"microfarm/{name}/telemetry", {
                        "id": f"{i:06x}-{k}", "ts": int(time.time() * 1000), "temp": 22.5,
                        "hum": 60, "soil": 47, "lux": 500, "pump": 0, "lamp": 1}))
                except OSError:
                    failed[0] += 1
                await asyncio.sleep(period)
            c.drop()

        async def fleet():
            stop = time.monotonic() + 27
            await asyncio.gather(*(device(d, i, stop) for i, d in enumerate(names)))
        Loop().run(fleet(), 60)
        time.sleep(1)
        rows = [r for t in service.repo.telemetry.values() for r in t.values()]
        out.append({"devices": n, "period_s": period, "sent": sent[0], "stored": len(rows),
                    "failed": failed[0], "msg_per_s": round(sent[0] / 20, 1),
                    "ingest_ms": pct([r["received_at"] - r["ts"] for r in rows]),
                    "puback_ms": pct(rtt)})
        bridge.loop_stop()
    return out


def images():
    """Base64 у JSON проти прямого PUT: канал 2 Мбіт/с, затримка 40..60 мс."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from camera_sim import make_jpeg

    class Sink(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()
        do_PUT = do_POST
    server = ThreadingHTTPServer(("127.0.0.1", 0), Sink)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    proxy = WanProxy(server.server_port, (40, 60), 2_000_000)
    Loop().run(proxy.start())
    out = []
    for quality in (60, 80, 92):
        jpeg = make_jpeg("healthy", seed=7, quality=quality)
        folder = tempfile.mkdtemp()
        path = Path(folder, "f.jpg")
        path.write_bytes(jpeg)

        def as_json():
            return json.dumps({"image_id": "img-1", "data":
                               base64.b64encode(path.read_bytes()).decode()}).encode()

        def stream():
            with open(path, "rb") as f:
                while chunk := f.read(4096):
                    yield chunk
        row = {"jpeg_bytes": len(jpeg)}
        for name, method, body in (("base64", "POST", as_json), ("direct", "PUT", stream)):
            tracemalloc.start()
            data = body()
            if name == "direct":
                for _ in data:
                    pass
            peak = tracemalloc.get_traced_memory()[1]
            tracemalloc.stop()
            times, before = [], proxy.bytes_up
            for _ in range(8):
                t0 = time.perf_counter()
                payload = body()
                size = len(jpeg) if name == "direct" else len(payload)
                urllib.request.urlopen(urllib.request.Request(
                    f"http://127.0.0.1:{proxy.port}/", payload, method=method,
                    headers={"Content-Length": str(size)})).read()
                times.append((time.perf_counter() - t0) * 1000)
            row[name] = {"wire_bytes": (proxy.bytes_up - before) // 8,
                         "peak_memory_bytes": peak,
                         "p50_ms": round(statistics.median(times)), "max_ms": round(max(times))}
        out.append(row)
    return out


def public():
    """Реальний інтернет: прошивка і бекенд зустрічаються на broker.hivemq.com."""
    import asyncio as aio
    import ssl
    import uuid

    import local_stand
    from microfarm.model import device_key
    name = "shelf-" + uuid.uuid4().hex[:8]
    port = free_port()
    service, objects = local_stand.build(port, None, [(name, "alice", "shelf")])
    host = "broker.hivemq.com"
    bridge = local_stand.make_bridge(host, 8883, ssl.create_default_context(), (name,),
                                     "backend-" + uuid.uuid4().hex[:8])
    service.publish = lambda t, m: bridge.publish(t, json.dumps(m), qos=1)
    fw = load_firmware(tempfile.mkdtemp(), 8883, MQTT_HOST=host, MQTT_TLS=True,
                       DEVICE_ID=name, DEVICE_KEY=device_key("demo-master", name),
                       TELEMETRY_S=0.4)
    fw.mqtt.client_id = name
    fw.mqtt.will = (f"microfarm/{name}/status", '{"state":"offline"}')
    edge = Loop()
    aio.run_coroutine_threadsafe(fw.main(), edge.loop)
    repo, delivered, done = service.repo, [], []
    end = time.monotonic() + 45
    while not repo.get_device(name).get("conn", {}).get("online"):
        assert time.monotonic() < end, "немає з'єднання з публічним брокером"
        time.sleep(0.05)
    for i in range(10):
        cid = service.create_command("alice", name, {"command": "LAMP_SET",
                                                     "params": {"on": i % 2}})["command_id"]
        while (c := repo.get_command(cid))["state"] != "succeeded":
            assert time.monotonic() < end + 20, c
            time.sleep(0.01)
        delivered.append(c["delivered_at"] - c["created_at"])
        done.append(c["succeeded_at"] - c["created_at"])
        time.sleep(2)
    rows = list(repo.telemetry[name].values())
    return {"broker": host + ":8883 TLS",
            "telemetry_ms": pct([r["received_at"] - r["ts"] for r in rows]),
            "puback_ms": pct(fw.S.rtt), "command_delivered_ms": pct(delivered),
            "command_succeeded_ms": pct(done)}


def restore():
    """Навчання з відновлення: втрата таблиці Telemetry і повернення з копії."""
    os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
                      AWS_DEFAULT_REGION="eu-central-1")
    import boto3
    from moto import mock_aws
    from test_backend import dynamo_tables

    from backup import dump, load as load_back
    with mock_aws():
        ddb = boto3.resource("dynamodb")
        dynamo_tables(ddb, "t")
        table = ddb.Table("t-Telemetry")
        with table.batch_writer() as w:
            for i in range(1440):       # доба роботи одного пристрою
                w.put_item(Item={"device_id": "shelf-001", "sk": f"{i:013d}#a1b2c3-{i}",
                                 "soil": 40 + i % 20, "lux": 500})
        copy = io.StringIO()
        t0 = time.perf_counter()
        saved = dump(table, copy)
        t1 = time.perf_counter()
        table.delete()
        lost = "t-Telemetry" not in [t.name for t in ddb.tables.all()]
        spec = [t for t in ("t",)]
        for name in ("Devices", "Commands", "Images", "Events"):
            ddb.Table(f"t-{name}").delete()
        dynamo_tables(ddb, spec[0])
        copy.seek(0)
        t2 = time.perf_counter()
        back = load_back(ddb.Table("t-Telemetry"), copy)
        t3 = time.perf_counter()
        check = io.StringIO()
        dump(ddb.Table("t-Telemetry"), check)
        same = sorted(copy.getvalue().splitlines()) == sorted(check.getvalue().splitlines())
    return {"items": saved, "table_lost": lost, "restored": back, "identical": same,
            "backup_s": round(t1 - t0, 2), "restore_s": round(t3 - t2, 2),
            "backup_bytes": len(copy.getvalue())}


if __name__ == "__main__":
    args = [x for x in sys.argv[1:] if x != "--save"]
    if not args:
        print("Режими:", ", ".join(MODES))
        try:
            args = [input("Режим: ").strip()]
        except EOFError:
            args = [""]
    name = args[0]
    if name not in MODES:
        sys.exit("Вкажіть один із режимів: " + ", ".join(MODES))
    print(f"{name}: вимірювання триває одну-дві хвилини...", flush=True)
    started = time.time()
    with contextlib.redirect_stdout(io.StringIO()):
        result = globals()[name]()
    report = {"test": name, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
              "host": f"{platform.system()} {platform.release()}, Python "
                      f"{platform.python_version()}, {os.cpu_count()} CPU",
              "duration_s": round(time.time() - started), "result": result}
    folder = ROOT / "docs/results" / ("" if "--save" in sys.argv else "rerun")
    folder.mkdir(exist_ok=True)
    (folder / f"{name}.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    print("Збережено:", folder / f"{name}.json")
    print(json.dumps({k: v for k, v in report.items()}, ensure_ascii=False)[:2500], flush=True)
    os._exit(0)
