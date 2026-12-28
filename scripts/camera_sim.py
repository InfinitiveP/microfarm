import argparse
import io
import json
import random
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from microfarm.model import device_key, sign_command   # noqa: E402


def make_jpeg(kind="healthy", seed=None, size=(800, 600), quality=88):
    """Синтетичний лоток: субстрат, паростки, за потреби плями цвілі."""
    from PIL import Image, ImageDraw, ImageFilter
    rnd = random.Random(seed)
    w, h = size
    noise = Image.frombytes("RGB", (w // 2, h // 2), rnd.randbytes(w * h * 3 // 4))
    img = Image.blend(Image.new("RGB", size, (78, 56, 40)), noise.resize(size), 0.18)
    d = ImageDraw.Draw(img)
    base = (70, 165, 60) if kind != "dry" else (190, 165, 70)
    for _ in range(2600):
        x, y, r = rnd.randrange(w), rnd.randrange(h), rnd.randrange(5, 13)
        c = tuple(min(255, max(0, b + rnd.randrange(-28, 28))) for b in base)
        d.ellipse((x - r, y - r // 2, x + r, y + r // 2), fill=c)
    if kind == "mold":
        for _ in range(9):
            x, y, r = rnd.randrange(w), rnd.randrange(h), rnd.randrange(45, 90)
            d.ellipse((x - r, y - r, x + r, y + r), fill=(222, 222, 218))
    out = io.BytesIO()
    img.filter(ImageFilter.GaussianBlur(0.6)).save(out, "JPEG", quality=quality)
    return out.getvalue()


def find_broker():
    """Брокер, до якого підключено стенд: локальний або навчальний публічний."""
    try:
        socket.create_connection(("127.0.0.1", 1883), timeout=1).close()
        return "127.0.0.1", 1883, False
    except OSError:
        return "broker.hivemq.com", 8883, True


def main():
    import paho.mqtt.client as paho
    p = argparse.ArgumentParser()
    p.add_argument("--broker", help="без нього брокер визначається автоматично")
    p.add_argument("--port", type=int, default=1883)
    p.add_argument("--tls", action="store_true")
    p.add_argument("--camera", default="cam-001")
    p.add_argument("--master-key", default="demo-master")
    p.add_argument("--kind", choices=("healthy", "dry", "mold"), default="healthy")
    p.add_argument("--count", type=int, default=1)
    p.add_argument("--period", type=float, default=5)
    a = p.parse_args()
    if not a.broker:
        a.broker, a.port, a.tls = find_broker()
    print(f"брокер {a.broker}:{a.port}, камера {a.camera}")
    key, base = device_key(a.master_key, a.camera), f"microfarm/{a.camera}"
    ready, box = threading.Event(), {}
    c = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id=a.camera)
    if a.tls:
        c.tls_set_context(ssl.create_default_context())

    def on_message(_c, _u, m):
        cmd = json.loads(m.payload)
        if cmd.get("sig") != sign_command(key, a.camera, cmd):
            return print("команду з хибним підписом відхилено")
        waiter = box.get(cmd["params"]["request_id"])
        if waiter:
            waiter["url"] = cmd["params"]["url"]
            waiter["event"].set()
    c.on_connect = lambda cl, *_: cl.subscribe(base + "/command", 1)
    c.on_subscribe = lambda *_: ready.set()
    c.on_message = on_message
    try:
        c.connect(a.broker, a.port)
    except OSError as e:
        sys.exit(f"Немає з'єднання з брокером: {e}")
    c.loop_start()
    if not ready.wait(15):
        sys.exit("Брокер не підтвердив підписку за 15 с")
    for i in range(a.count):
        jpeg, rid = make_jpeg(a.kind), uuid.uuid4().hex[:8]
        box[rid] = {"event": threading.Event()}
        t0 = time.perf_counter()
        c.publish(base + "/image/status", json.dumps(
            {"state": "requested", "request_id": rid, "size": len(jpeg)}), qos=1)
        if not box[rid]["event"].wait(15):
            print("URL не отримано: перевірте, що local_stand.py працює "
                  "і використовує той самий брокер")
            continue
        req = urllib.request.Request(box[rid]["url"], jpeg, method="PUT",
                                     headers={"Content-Type": "image/jpeg"})
        try:
            code = urllib.request.urlopen(req, timeout=30).status
        except urllib.error.HTTPError as e:
            code = e.code
        print(f"кадр {i + 1}: {len(jpeg)} байт, HTTP {code}, "
              f"{(time.perf_counter() - t0) * 1000:.0f} мс")
        time.sleep(a.period if i + 1 < a.count else 0)
    c.loop_stop()


if __name__ == "__main__":
    main()
