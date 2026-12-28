import hashlib
import json
import time
import uuid

from . import cv
from .model import (ApiError, TRANSITIONS, device_key, sign_command,
                    validate_command, validate_telemetry)

DAY = 24 * 3600
COMMAND_TTL_S = 60          # строк дії команди
ACK_GRACE_S = 15            # запас на доставку ACK після строку
COMMANDS_PER_MINUTE = 10    # обмеження на один пристрій
MAX_IMAGE_BYTES = 2_000_000
UPLOAD_TTL_S = 120


def log(event, **fields):
    print(json.dumps({"event": event, "at": int(time.time() * 1000), **fields},
                     ensure_ascii=False))


class Service:
    """repo: сховище; publish(topic, dict): MQTT; objects: зображення."""

    def __init__(self, repo, publish, objects, master_key, clock=None):
        self.repo, self.publish, self.objects = repo, publish, objects
        self.master_key = master_key
        self.now = clock or (lambda: int(time.time() * 1000))

    # ---------------------------------------------------------------- MQTT
    def on_device_message(self, device_id, kind, msg):
        """kind: telemetry, status, alerts, command/ack, image/status."""
        device = self.repo.get_device(device_id)
        if not device:
            log("unknown_device", device_id=device_id, kind=kind)
            return "rejected"
        handler = {"telemetry": self._telemetry, "status": self._status,
                   "alerts": self._alert, "command/ack": self._ack,
                   "image/status": self._image_request}[kind]
        try:
            return handler(device, msg)
        except ApiError as e:
            log("rejected", device_id=device_id, kind=kind, code=e.code,
                reason=e.message, size=len(str(msg)))
            return "rejected"

    def _telemetry(self, device, msg):
        now, did = self.now(), device["device_id"]
        item = validate_telemetry(msg, now)
        item["received_at"] = now
        if not self.repo.put_telemetry(did, item, 90 * DAY):
            log("telemetry_duplicate", device_id=did, message_id=item["id"])
            return "duplicate"
        self.repo.set_latest(did, item)
        log("telemetry_stored", device_id=did, message_id=item["id"],
            latency_ms=now - item["ts"])
        return "stored"

    def _status(self, device, msg):
        did, online = device["device_id"], msg.get("state") == "online"
        conn = {"online": online, "changed_at": self.now()}
        for f in ("buf", "dropped", "cfg_ver", "reconnects"):
            if isinstance(msg.get(f), int):
                conn[f] = msg[f]
        self.repo.update_device(did, conn=conn)
        log("device_status", device_id=did, **conn)
        # Після reconnect хмара порівнює версії і досилає новішу конфігурацію.
        desired = device.get("config")
        if online and desired and desired["cfg_ver"] > msg.get("cfg_ver", 0):
            self._dispatch(did, "SET_CONFIG", desired, "system")
        return "stored"

    def _alert(self, device, msg):
        item = {"type": str(msg.get("type", "UNKNOWN"))[:40],
                "value": msg.get("value"), "ts": msg.get("ts") or self.now()}
        self.repo.put_event(device["device_id"], item, 365 * DAY)
        log("alert", device_id=device["device_id"], **item)
        return "stored"

    def _ack(self, device, msg):
        cid, state = msg.get("command_id"), msg.get("state")
        cmd = self.repo.get_command(cid) if cid else None
        if not cmd or cmd["device_id"] != device["device_id"]:
            raise ApiError(404, "UNKNOWN_COMMAND", f"ACK для чужої команди {cid}")
        allowed = {s for s, nxt in TRANSITIONS.items() if state in nxt}
        if not allowed:
            raise ApiError(400, "INVALID_STATE", f"стан {state}")
        now = self.now()
        fields = {"state": state, "updated_at": now, f"{state}_at": now}
        if msg.get("reason"):
            fields["reason"] = str(msg["reason"])[:40]
        moved = self.repo.move_command(cid, allowed, fields)
        log("command_ack", device_id=device["device_id"], command_id=cid, state=state,
            applied=moved, round_trip_ms=now - cmd["created_at"])
        return "stored" if moved else "duplicate"

    # ------------------------------------------------------------- команди
    def _dispatch(self, device_id, name, params, user, command_id=None):
        now = self.now()
        cid = command_id or "cmd-" + uuid.uuid4().hex[:12]
        item = {"command_id": cid, "device_id": device_id, "command": name,
                "params": params, "state": "created", "created_by": user,
                "created_at": now, "updated_at": now,
                "expires_at": now // 1000 + COMMAND_TTL_S}
        if not self.repo.put_command(item):
            return self.repo.get_command(cid)       # повтор того самого запиту
        wire = {k: item[k] for k in ("command_id", "command", "params", "expires_at")}
        wire["sig"] = sign_command(device_key(self.master_key, device_id), device_id, wire)
        try:
            # Стан змінюємо до публікації: ACK може прийти раніше за відповідь.
            self.repo.move_command(cid, {"created"}, {"state": "queued"})
            self.publish(f"microfarm/{device_id}/command", wire)
        except Exception as e:
            self.repo.move_command(cid, {"queued"},
                                   {"state": "failed", "reason": "PUBLISH_ERROR"})
            log("publish_failed", command_id=cid, error=repr(e))
            raise ApiError(503, "BROKER_UNAVAILABLE", "брокер недоступний") from e
        log("command_queued", device_id=device_id, command_id=cid, command=name, user=user)
        return {**item, "state": "queued"}

    def create_command(self, user, device_id, body, idempotency_key=None):
        name, params = validate_command(body)
        cid = None
        if idempotency_key:
            digest = hashlib.sha256(f"{user}|{device_id}|{idempotency_key}".encode())
            cid = "cmd-" + digest.hexdigest()[:12]
            if existing := self.repo.get_command(cid):
                return existing
        recent = self.repo.list_commands(device_id, self.now() - 60_000,
                                         COMMANDS_PER_MINUTE)
        if len(recent) >= COMMANDS_PER_MINUTE:
            raise ApiError(429, "RATE_LIMIT", "забагато команд за хвилину",
                           {"Retry-After": "60"})
        if name == "SET_CONFIG":
            old = self.repo.get_device(device_id).get("config", {"cfg_ver": 0})
            params = {**old, **params, "cfg_ver": old["cfg_ver"] + 1}
            self.repo.update_device(device_id, config=params)
        return self._dispatch(device_id, name, params, user, cid)

    def command_view(self, cmd):
        """Прострочення обчислюється під час читання і не записується: якщо
        ACK запізнився, справжній результат від пристрою все одно збережеться."""
        out = {k: v for k, v in cmd.items() if k != "created_by"}
        late = self.now() > (cmd["expires_at"] + ACK_GRACE_S) * 1000
        if cmd["state"] in ("queued", "delivered") and late:
            out["state"], out["reason"] = "expired", "NO_ACK"
        return out

    # --------------------------------------------------------- зображення
    def _image_request(self, device, msg):
        """Камера просить дозвіл на завантаження і отримує підписаний URL."""
        did = device["device_id"]
        if msg.get("state") != "requested":
            return "ignored"
        size = msg.get("size")
        if not isinstance(size, int) or not 0 < size <= MAX_IMAGE_BYTES:
            raise ApiError(400, "INVALID_SIZE", f"розмір {size}")
        now, image_id = self.now(), "img-" + uuid.uuid4().hex[:12]
        day = time.strftime("%Y/%m/%d", time.gmtime(now / 1000))
        key = f"devices/{did}/images/{day}/{image_id}.jpg"
        self.repo.put_image({"image_id": image_id, "device_id": did, "s3_key": key,
                             "size": size, "state": "requested", "created_at": now})
        wire = {"command_id": image_id, "command": "UPLOAD_IMAGE",
                "expires_at": now // 1000 + UPLOAD_TTL_S,
                "params": {"url": self.objects.upload_url(key, UPLOAD_TTL_S),
                           "request_id": str(msg.get("request_id", ""))[:40]}}
        wire["sig"] = sign_command(device_key(self.master_key, did), did, wire)
        self.publish(f"microfarm/{did}/command", wire)
        log("upload_url_issued", device_id=did, image_id=image_id, size=size)
        return "stored"

    def on_image_stored(self, key):
        image_id = key.rsplit("/", 1)[-1].removesuffix(".jpg")
        image = self.repo.get_image(image_id)
        if not image or image["s3_key"] != key:
            log("orphan_object", key=key)
            return None
        started = time.perf_counter()
        result = cv.analyze(self.objects.read(key))
        self.repo.update_image(image_id, state="analyzed", analyzed_at=self.now(), **result)
        log("image_analyzed", image_id=image_id, device_id=image["device_id"],
            duration_ms=round((time.perf_counter() - started) * 1000), **result)
        return result
