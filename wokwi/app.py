import asyncio
import gc
import hashlib
import json
import os
import random
import time

import dht
import framebuf
import network
import ntptime
from machine import ADC, I2C, Pin, Timer

# ============================ 1. НАЛАШТУВАННЯ ============================

DEVICE_ID = "shelf-001"          # ім'я пристрою в темах microfarm/<id>/...
DEVICE_KEY = "07dad836fc9c6938970e6c2ab4537431db3d0c06600d8a490fc235a0eab0de6d"

WIFI_SSID = "Wokwi-GUEST"
WIFI_PASS = ""

# Режим "PUBLIC": навчальний брокер, TLS без клієнтського сертифіката.
# Режим "AWS": AWS IoT Core, взаємна автентифікація X.509 (файли *.pem поруч).
MODE = "PUBLIC"
MQTT_HOST = "broker.hivemq.com"
MQTT_PORT = 8883
MQTT_TLS = True
if MODE == "AWS":
    MQTT_HOST = "xxxxxxxxxxxxxx-ats.iot.eu-central-1.amazonaws.com"
CA_FILE, CERT_FILE, KEY_FILE = "ca.pem", "cert.pem", "key.pem"

TELEMETRY_S = 10        # демонстраційний період; у розрахунках проєкту 60 с
CONTROL_S = 2           # період локального контуру керування
KEEPALIVE_S = 60        # AWS IoT Core приймає значення 30..1200 с
ACK_TIMEOUT_S = 10      # очікування PUBACK
BACKOFF_MAX_S = 60      # найбільша пауза між спробами підключення

BUF_DIR = "buf"
BUF_CAPACITY = 576      # 8 год * 60 записів/год * 1.2 запасу
BUF_SEGMENT = 32        # записів в одному файлі буфера
FLUSH_MS = 250          # не більше 4 записів/с під час синхронізації

PUMP_MAX_S = 10         # гранична тривалість одного поливу
PUMP_DOSE_S = 3         # доза автоматичного поливу
SOAK_S = 30             # пауза на просочування (демо; на полиці 300 с)

# Пороги, які може змінити хмара командою SET_CONFIG
CONFIG = {"cfg_ver": 0, "soil_min": 35, "soil_max": 80,
          "lux_on": 300, "lux_off": 600}

# ============================ 2. ЧАС І ЖУРНАЛ ============================

EPOCH_S = 946684800 if time.gmtime(0)[0] == 2000 else 0
BOOT_ID = "".join("%02x" % b for b in os.urandom(3))

_last_tick = time.ticks_ms()
_uptime = 0
_time_base = 0          # unix-мс у момент увімкнення; 0 = час ще невідомий


def uptime_ms():
    """Час роботи в мс, що не переповнюється, на відміну від ticks_ms()."""
    global _last_tick, _uptime
    t = time.ticks_ms()
    _uptime += time.ticks_diff(t, _last_tick)
    _last_tick = t
    return _uptime


def now_ms():
    return _time_base + uptime_ms() if _time_base else 0


def sync_time():
    """NTP потрібен один раз: далі час рахується від фіксованої бази."""
    global _time_base
    if _time_base:
        return
    try:
        ntptime.settime()
        _time_base = time.time_ns() // 1000000 + EPOCH_S * 1000 - uptime_ms()
        log("TIME", "NTP синхронізовано")
    except Exception as e:
        log("TIME", "NTP недоступний:", e)


def log(tag, *args):
    print("[%7.1f] %-5s" % (uptime_ms() / 1000, tag), *args)


# ============================ 3. БУФЕР У FLASH ============================


class FlashQueue:
    """Черга FIFO з файлів-сегментів. Переживає перезавантаження.

    Переповнення: видаляється найстаріший сегмент (drop oldest).
    Збій посеред сегмента дає повторну доставку, а не втрату:
    дублікати відкидає хмара за ключем device_id + ts + id.
    """

    def __init__(self, path, capacity, segment):
        self.path, self.capacity, self.segment = path, capacity, segment
        self.dropped = 0
        self.cache, self.pos = None, 0
        try:
            os.mkdir(path)
        except OSError:
            pass
        self.segs = sorted(int(n[:-3]) for n in os.listdir(path)
                           if n.endswith(".jl"))
        self.counts = {s: self._count(s) for s in self.segs}

    def _name(self, seg):
        return "%s/%08d.jl" % (self.path, seg)

    def _count(self, seg):
        with open(self._name(seg)) as f:
            return sum(1 for _ in f)

    def __len__(self):
        return sum(self.counts.values()) - self.pos

    def _remove_head(self):
        seg = self.segs.pop(0)
        self.counts.pop(seg)
        os.remove(self._name(seg))
        self.cache, self.pos = None, 0

    def push(self, rec):
        if not self.segs or self.counts[self.segs[-1]] >= self.segment:
            seg = self.segs[-1] + 1 if self.segs else 1
            self.segs.append(seg)
            self.counts[seg] = 0
        seg = self.segs[-1]
        with open(self._name(seg), "a") as f:
            f.write(json.dumps(rec) + "\n")
        self.counts[seg] += 1
        if self.cache is not None and seg == self.segs[0]:
            self.cache.append(rec)
        while len(self) > self.capacity:
            self.dropped += self.counts[self.segs[0]] - self.pos
            self._remove_head()

    def peek(self):
        if not self.segs:
            return None
        if self.cache is None:
            self.cache = []
            with open(self._name(self.segs[0])) as f:
                for line in f:
                    try:
                        self.cache.append(json.loads(line))
                    except ValueError:      # недописаний рядок після збою
                        self.cache.append(None)
        return self.cache[self.pos]

    def pop(self):
        self.pos += 1
        if self.pos >= self.counts[self.segs[0]]:
            self._remove_head()


# ============================ 4. MQTT 3.1.1 ============================


def _mstr(v):
    b = v.encode() if isinstance(v, str) else v
    return bytes([len(b) >> 8, len(b) & 255]) + b


def _packet(head, body):
    n, ln = len(body), bytearray()
    while True:
        d = n & 127
        n >>= 7
        ln.append(d | 128 if n else d)
        if not n:
            return bytes([head]) + bytes(ln) + body


def make_ssl():
    import ssl
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    if MODE == "AWS":
        ctx.verify_mode = ssl.CERT_REQUIRED
        with open(CA_FILE, "rb") as f:
            ctx.load_verify_locations(cadata=f.read())
        with open(CERT_FILE, "rb") as c, open(KEY_FILE, "rb") as k:
            ctx.load_cert_chain(c.read(), k.read())
    else:
        # Канал шифрується, але сервер не перевіряється. Тому справжність
        # команд додатково захищає підпис HMAC-SHA256.
        if hasattr(ctx, "check_hostname"):
            ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    return ctx


class Mqtt:
    """Мінімальний асинхронний клієнт: QoS 1, LWT, persistent session.

    Вбудований umqtt.simple блокує програму до приходу PUBACK, тож під час
    обриву зупинив би й автоматику. Тут кожна операція має тайм-аут.
    """

    def __init__(self, client_id, will, on_message):
        self.client_id, self.will, self.on_message = client_id, will, on_message
        self.up = False
        self.w = None
        self.pid = 0
        self.acks = {}
        self.lock = asyncio.Lock()
        self.last_rx = 0
        self.task = None

    async def connect(self):
        gc.collect()        # звільняє буфери попереднього TLS-з'єднання
        opts = {"ssl": make_ssl(), "server_hostname": MQTT_HOST} if MQTT_TLS else {}
        self.r, self.w = await asyncio.wait_for(
            asyncio.open_connection(MQTT_HOST, MQTT_PORT, **opts), 30)
        topic, payload = self.will
        # 0x2C: Will Flag + Will QoS 1 + Will Retain, Clean Session = 0
        body = (_mstr("MQTT") + bytes([4, 0x2C, KEEPALIVE_S >> 8, KEEPALIVE_S & 255])
                + _mstr(self.client_id) + _mstr(topic) + _mstr(payload))
        await self._send(_packet(0x10, body))
        ack = await asyncio.wait_for(self.r.readexactly(4), ACK_TIMEOUT_S)
        if ack[0] != 0x20 or ack[3] != 0:
            raise OSError("CONNACK rc=%d" % ack[3])
        self.acks = {}
        self.up = True
        self.last_rx = uptime_ms()
        self.task = asyncio.create_task(self._reader())
        return ack[2] & 1           # session present

    async def _send(self, data):
        async with self.lock:
            self.w.write(data)
            await self.w.drain()

    async def _reader(self):
        try:
            while True:
                head = (await self.r.readexactly(1))[0]
                n = shift = 0
                while True:
                    b = (await self.r.readexactly(1))[0]
                    n |= (b & 127) << shift
                    shift += 7
                    if not b & 128:
                        break
                body = await self.r.readexactly(n) if n else b""
                self.last_rx = uptime_ms()
                kind = head & 0xF0
                if kind in (0x40, 0x90):            # PUBACK, SUBACK
                    ev = self.acks.pop(body[0] << 8 | body[1], None)
                    if ev:
                        ev.set()
                elif kind == 0x30:                  # PUBLISH
                    tl = body[0] << 8 | body[1]
                    topic, pos = body[2:2 + tl].decode(), 2 + tl
                    qos = (head >> 1) & 3
                    if qos:
                        pid = body[pos:pos + 2]
                        pos += 2
                    self.on_message(topic, body[pos:])
                    if qos:
                        await self._send(b"\x40\x02" + pid)
        except Exception as e:
            if self.up:
                log("MQTT", "з'єднання втрачено:", repr(e))
        self.up = False

    async def _acked(self, head, payload_after_pid, topic=b""):
        self.pid = self.pid % 65535 + 1
        pid, ev = self.pid, asyncio.Event()
        self.acks[pid] = ev
        t0 = uptime_ms()
        try:
            await self._send(_packet(
                head, topic + bytes([pid >> 8, pid & 255]) + payload_after_pid))
            await asyncio.wait_for(ev.wait(), ACK_TIMEOUT_S)
        except Exception as e:
            self.acks.pop(pid, None)
            self.up = False
            raise OSError("немає підтвердження: %r" % e)
        return uptime_ms() - t0

    async def subscribe(self, topic):
        return await self._acked(0x82, _mstr(topic) + b"\x01")

    async def publish(self, topic, obj, retain=False):
        """QoS 1. Повертає час до PUBACK у мс або піднімає OSError."""
        if not self.up:
            raise OSError("немає з'єднання")
        return await self._acked(0x33 if retain else 0x32,
                                 json.dumps(obj).encode(), _mstr(topic))

    async def keepalive(self):
        idle = uptime_ms() - self.last_rx
        if idle > KEEPALIVE_S * 1500:
            self.up = False
        elif idle > KEEPALIVE_S * 400:
            await self._send(b"\xc0\x00")

    def drop(self):
        """Закриває сокет без DISCONNECT, тому брокер публікує LWT."""
        self.up = False
        if self.task:
            self.task.cancel()
            self.task = None
        if self.w:
            try:
                self.w.close()
            except Exception:
                pass
            self.w = None


# ============================ 5. ЗАЛІЗО ============================


class Oled(framebuf.FrameBuffer):
    """Мінімальний драйвер SSD1306 128x64."""

    def __init__(self, i2c, addr=0x3C):
        self.i2c, self.addr = i2c, addr
        self.buf = bytearray(1024)
        super().__init__(self.buf, 128, 64, framebuf.MONO_VLSB)
        for c in (0xAE, 0x20, 0x00, 0x40, 0xA1, 0xA8, 0x3F, 0xC8, 0xD3, 0x00,
                  0xDA, 0x12, 0xD5, 0x80, 0xD9, 0xF1, 0xDB, 0x30, 0x81, 0xFF,
                  0xA4, 0xA6, 0x8D, 0x14, 0xAF):
            i2c.writeto(addr, bytes([0x80, c]))

    def show(self):
        for c in (0x21, 0, 127, 0x22, 0, 7):
            self.i2c.writeto(self.addr, bytes([0x80, c]))
        self.i2c.writeto(self.addr, b"\x40" + self.buf)


dht_sensor = dht.DHT22(Pin(15))
adc_light = ADC(Pin(34), atten=ADC.ATTN_11DB)
adc_soil = ADC(Pin(35), atten=ADC.ATTN_11DB)     # потенціометр замість зонда
pump = Pin(26, Pin.OUT, value=0)
lamp = Pin(27, Pin.OUT, value=0)
sw_cut = Pin(4, Pin.IN, Pin.PULL_UP)             # 0 = імітація обриву мережі
pump_guard = Timer(0)
wlan = network.WLAN(network.STA_IF)
try:
    oled = Oled(I2C(0, scl=Pin(22), sda=Pin(21), freq=400000))
except Exception:
    oled = None


def read_lux():
    a = adc_light.read_u16() / 65535
    a = min(max(a, 0.001), 0.999)
    r = 10000 * a / (1 - a)                      # фоторезистор у дільнику 10 кОм
    return int((50000 * 10 ** 0.7 / r) ** (1 / 0.7))


class State:
    temp = hum = 0.0
    soil = lux = 0
    seq = 0
    auto = True
    lamp_manual = False
    pump_off_at = 0
    last_water = -10 ** 9
    cut = False
    was_online = False
    alerts = {}
    alert_queue = []
    rtt = []
    reconnects = duplicates = rejected = flushed = 0


S = State()
queue = FlashQueue(BUF_DIR, BUF_CAPACITY, BUF_SEGMENT)

# ============================ 6. ЛОКАЛЬНА АВТОМАТИКА ============================


def pump_stop(_=None):
    pump.value(0)
    S.pump_off_at = 0


def pump_start(seconds):
    """Повертає None або код відмови. Обмеження діють і для хмарних команд."""
    if pump.value():
        return "BUSY"
    if seconds < 1 or seconds > PUMP_MAX_S:
        return "LIMIT"
    if S.soil >= CONFIG["soil_max"]:
        return "TOO_WET"
    if uptime_ms() - S.last_water < SOAK_S * 1000:
        return "SOAK_PAUSE"
    S.last_water = uptime_ms()
    S.pump_off_at = S.last_water + seconds * 1000
    pump.value(1)
    # Апаратний таймер вимкне помпу, навіть якщо основний цикл зависне.
    pump_guard.init(mode=Timer.ONE_SHOT, period=seconds * 1000 + 200,
                    callback=pump_stop)
    log("PUMP", "полив", seconds, "с, вологість", S.soil, "%")
    return None


def alert(kind, active, value):
    if active and not S.alerts.get(kind):
        S.alert_queue.append({"type": kind, "value": value, "ts": now_ms()})
        del S.alert_queue[:-16]
        log("ALERT", kind, value)
    S.alerts[kind] = active


async def control_task():
    while True:
        try:
            dht_sensor.measure()
            S.temp, S.hum = dht_sensor.temperature(), dht_sensor.humidity()
        except OSError:
            log("DHT", "помилка читання, лишаю попереднє значення")
        S.soil = round(adc_soil.read_u16() * 100 / 65535)
        S.lux = read_lux()
        if S.auto:
            if S.lux < CONFIG["lux_on"] and not S.lamp_manual:
                lamp.value(1)
            elif S.lux > CONFIG["lux_off"] and not S.lamp_manual:
                lamp.value(0)
            if S.soil < CONFIG["soil_min"]:
                pump_start(PUMP_DOSE_S)
        alert("DRY_SUBSTRATE", S.soil < CONFIG["soil_min"] - 15, S.soil)
        alert("HIGH_TEMP", S.temp > 30, S.temp)
        draw()
        await asyncio.sleep(CONTROL_S)


async def actuator_task():
    while True:
        if S.pump_off_at and uptime_ms() >= S.pump_off_at:
            pump_stop()
        S.cut = sw_cut.value() == 0
        await asyncio.sleep(0.1)


def draw():
    if not oled:
        return
    oled.fill(0)
    oled.text("T %.1fC  H %d%%" % (S.temp, S.hum), 0, 0)
    oled.text("SOIL %d%%" % S.soil, 0, 13)
    oled.text("LUX  %d" % S.lux, 0, 25)
    oled.text("PUMP %d  LAMP %d" % (pump.value(), lamp.value()), 0, 37)
    oled.text("%s BUF %d" % ("ONLINE " if mqtt.up else "OFFLINE", len(queue)), 0, 52)
    oled.show()


# ============================ 7. КОМАНДИ ============================


def hmac_hex(key, msg):
    k = key.encode()
    k += b"\x00" * (64 - len(k))
    inner = hashlib.sha256(bytes(b ^ 0x36 for b in k) + msg.encode()).digest()
    mac = hashlib.sha256(bytes(b ^ 0x5C for b in k) + inner).digest()
    return "".join("%02x" % b for b in mac)


def signature(cmd):
    p = cmd.get("params", {})
    parts = [DEVICE_ID, cmd["command_id"], cmd["command"], str(cmd["expires_at"])]
    parts += ["%s=%s" % (k, p[k]) for k in sorted(p)]
    return hmac_hex(DEVICE_KEY, "|".join(parts))


class Journal:
    """Останні команди та їхній результат. Запис робиться ДО дії, тому
    перезавантаження посеред поливу не спричиняє повторного поливу."""

    def __init__(self, path="cmds.json", size=32):
        self.path, self.size = path, size
        try:
            with open(path) as f:
                self.items = json.load(f)
        except (OSError, ValueError):
            self.items = []

    def get(self, cid):
        for item in self.items:
            if item[0] == cid:
                return item
        return None

    def put(self, cid, state, reason=""):
        item = self.get(cid)
        if item:
            item[1], item[2] = state, reason
        else:
            self.items.append([cid, state, reason])
            del self.items[:-self.size]
        with open(self.path, "w") as f:
            json.dump(self.items, f)


journal = Journal()
inbox = []


def on_message(topic, payload):
    inbox.append(payload)


async def ack(cid, state, reason="", dup=False):
    msg = {"command_id": cid, "state": state, "ts": now_ms()}
    if reason:
        msg["reason"] = reason
    if dup:
        msg["dup"] = True
    log("ACK", cid, state, reason, "(повтор)" if dup else "")
    for _ in range(3):
        try:
            await mqtt.publish(topic("command/ack"), msg)
            return
        except OSError:
            await asyncio.sleep(2)
    # ACK загубився: брокер або користувач повторить команду з тим самим
    # command_id, і вузол відповість збереженим результатом без нової дії.


def apply_config(p):
    if p.get("cfg_ver", 0) <= CONFIG["cfg_ver"]:
        return "OLD_VERSION"
    new = dict(CONFIG)
    new.update({k: int(v) for k, v in p.items() if k in CONFIG})
    if not (5 <= new["soil_min"] < new["soil_max"] <= 95
            and 0 <= new["lux_on"] < new["lux_off"]):
        return "LIMIT"
    CONFIG.update(new)
    with open("cfg.json", "w") as f:
        json.dump(CONFIG, f)
    return None


async def execute(name, p):
    """Повертає None у разі успіху або код відмови."""
    if name == "PUMP_ON":
        err = pump_start(int(p.get("duration_s", PUMP_DOSE_S)))
        while not err and pump.value():     # успіх = полив справді завершено
            await asyncio.sleep(0.1)
        return err
    if name == "PUMP_OFF":
        pump_stop()
    elif name == "LAMP_SET":
        S.lamp_manual = True             # автополив при цьому працює далі
        lamp.value(1 if int(p.get("on", 0)) else 0)
    elif name == "AUTO_MODE":
        S.auto, S.lamp_manual = bool(int(p.get("on", 1))), False
    elif name == "SET_CONFIG":
        return apply_config(p)
    else:
        return "UNKNOWN_COMMAND"
    return None


async def handle(raw):
    try:
        cmd = json.loads(raw)
        cid, name = cmd["command_id"], cmd["command"]
        valid = cmd.get("sig") == signature(cmd)
    except (ValueError, KeyError, TypeError):
        cid, valid = "?", False
    if not valid:
        S.rejected += 1
        alert("BAD_COMMAND", True, cid)
        S.alerts["BAD_COMMAND"] = False
        return
    seen = journal.get(cid)
    if seen:
        S.duplicates += 1
        return await ack(cid, seen[1], seen[2], dup=True)
    if now_ms() > cmd["expires_at"] * 1000:
        journal.put(cid, "expired")
        return await ack(cid, "expired")
    journal.put(cid, "failed", "INTERRUPTED")
    await ack(cid, "delivered")
    err = await execute(name, cmd.get("params", {}))
    journal.put(cid, "failed" if err else "succeeded", err or "")
    await ack(cid, "failed" if err else "succeeded", err or "")


async def command_task():
    while True:
        while inbox:
            asyncio.create_task(handle(inbox.pop(0)))
            await asyncio.sleep(0.05)
        await asyncio.sleep(0.05)


# ============================ 8. ТЕЛЕМЕТРІЯ І СИНХРОНІЗАЦІЯ ============================


def topic(suffix):
    return "microfarm/%s/%s" % (DEVICE_ID, suffix)


def make_record():
    S.seq += 1
    rec = {"id": "%s-%d" % (BOOT_ID, S.seq), "ts": now_ms(),
           "temp": round(S.temp, 1), "hum": round(S.hum, 1),
           "soil": S.soil, "lux": S.lux,
           "pump": pump.value(), "lamp": lamp.value()}
    if not rec["ts"]:
        rec["up"] = uptime_ms()     # час дорахуємо після першої NTP-синхронізації
    return rec


def fix_time(rec):
    """Відновлює ts запису, зробленого до синхронізації годинника."""
    if not rec["ts"]:
        same_boot = rec["id"].startswith(BOOT_ID)
        rec["ts"] = _time_base + rec["up"] if same_boot else now_ms()
        if not same_boot:
            rec["ts_est"] = 1
    rec.pop("up", None)
    return rec


async def send(rec):
    ms = await mqtt.publish(topic("telemetry"), fix_time(rec))
    S.rtt.append(ms)
    del S.rtt[:-200]
    return ms


async def telemetry_task():
    await asyncio.sleep(3)
    while True:
        t0 = uptime_ms()
        rec = make_record()
        try:
            if not (mqtt.up and _time_base):
                raise OSError("offline")
            ms = await send(rec)
            log("TX", rec["id"], "PUBACK", ms, "мс")
        except OSError:
            queue.push(rec)
            log("BUF", rec["id"], "у буфері", len(queue))
        if S.seq % 10 == 0:
            stats()
        await asyncio.sleep(max(0.1, TELEMETRY_S - (uptime_ms() - t0) / 1000))


async def flush_task():
    """Backlog передається від найстарішого, не швидше ніж 1000/FLUSH_MS за с."""
    sent = 0
    while True:
        if not (mqtt.up and _time_base and len(queue)):
            if sent and mqtt.up:
                S.flushed += sent
                log("SYNC", "передано", sent, "втрачено", queue.dropped)
                sent = 0
                await safe(publish_status())
            await asyncio.sleep(0.5)
            continue
        if not sent:                        # розосереджує старт багатьох вузлів
            await asyncio.sleep(random.randint(0, 2000) / 1000)
        rec = queue.peek()
        try:
            if rec:
                await send(rec)
                sent += 1
            queue.pop()
        except OSError:
            continue
        await asyncio.sleep((FLUSH_MS + random.randint(0, 50)) / 1000)


async def alert_task():
    while True:
        if S.alert_queue and mqtt.up:
            if await safe(mqtt.publish(topic("alerts"), S.alert_queue[0])):
                S.alert_queue.pop(0)
        await asyncio.sleep(0.5)


async def safe(coro):
    try:
        await coro
        return True
    except OSError:
        return False


async def publish_status():
    await mqtt.publish(topic("status"), {
        "state": "online", "boot": BOOT_ID, "buf": len(queue),
        "dropped": queue.dropped, "cfg_ver": CONFIG["cfg_ver"],
        "reconnects": S.reconnects, "ts": now_ms()}, retain=True)


def stats():
    gc.collect()
    r = sorted(S.rtt)
    if r:
        log("STAT", "PUBACK n=%d p50=%d p95=%d max=%d мс | reconnect=%d "
            "sync=%d buf=%d dup=%d rejected=%d" % (
                len(r), r[len(r) // 2], r[min(len(r) - 1, int(len(r) * 0.95))],
                r[-1], S.reconnects, S.flushed, len(queue),
                S.duplicates, S.rejected))


# ============================ 9. МЕРЕЖА ============================

mqtt = Mqtt(DEVICE_ID, (topic("status"), '{"state":"offline"}'), on_message)


async def wifi_up():
    wlan.active(True)
    if wlan.isconnected():
        return
    log("WIFI", "підключення до", WIFI_SSID)
    wlan.connect(WIFI_SSID, WIFI_PASS)
    for _ in range(150):
        if wlan.isconnected():
            log("WIFI", "IP", wlan.ifconfig()[0])
            return
        await asyncio.sleep(0.1)
    raise OSError("Wi-Fi недоступний")


async def net_task():
    delay = 1
    while True:
        if S.cut:
            await asyncio.sleep(0.2)
            continue
        try:
            await wifi_up()
            sync_time()
            present = await mqtt.connect()
            await mqtt.subscribe(topic("command"))
            await publish_status()
            if S.was_online:
                S.reconnects += 1
            S.was_online = True
            delay = 1
            log("MQTT", "онлайн,", MQTT_HOST, "сесія", present, "буфер", len(queue))
            while mqtt.up and not S.cut:
                await mqtt.keepalive()
                await asyncio.sleep(0.2)
        except Exception as e:
            log("NET", "помилка:", repr(e))
        mqtt.drop()
        if S.cut:
            log("NET", "зв'язок вимкнено перемикачем")
            wlan.disconnect()
            continue
        pause = random.randint(delay * 500, delay * 1000) / 1000
        log("NET", "повтор через %.1f с" % pause)
        await asyncio.sleep(pause)
        delay = min(delay * 2, BACKOFF_MAX_S)


async def main():
    log("BOOT", DEVICE_ID, "boot", BOOT_ID, "буфер", len(queue))
    try:
        with open("cfg.json") as f:
            CONFIG.update(json.load(f))
    except (OSError, ValueError):
        pass
    await asyncio.gather(control_task(), actuator_task(), net_task(),
                         telemetry_task(), flush_task(), command_task(),
                         alert_task())


if __name__ == "__main__":
    asyncio.run(main())
