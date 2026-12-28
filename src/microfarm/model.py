import hashlib
import hmac
import re

TELEMETRY_RANGES = {"temp": (-20, 60), "hum": (0, 100), "soil": (0, 100),
                    "lux": (0, 200000), "pump": (0, 1), "lamp": (0, 1)}

COMMANDS = {
    "PUMP_ON": {"duration_s": (1, 10)},
    "PUMP_OFF": {},
    "LAMP_SET": {"on": (0, 1)},
    "AUTO_MODE": {"on": (0, 1)},
    "SET_CONFIG": {"soil_min": (5, 90), "soil_max": (10, 95),
                   "lux_on": (0, 100000), "lux_off": (1, 100000)},
}
REQUIRED = {"PUMP_ON": {"duration_s"}, "LAMP_SET": {"on"}, "AUTO_MODE": {"on"}}

# Дозволені переходи станів команди. Кінцеві стани переходів не мають.
TRANSITIONS = {
    "created": {"queued", "failed"},
    "queued": {"delivered", "succeeded", "failed", "expired"},
    "delivered": {"succeeded", "failed", "expired"},
    "succeeded": set(), "failed": set(), "expired": set(),
}
MAX_CLOCK_SKEW_MS = 5 * 60 * 1000
MAX_AGE_MS = 7 * 24 * 3600 * 1000
MSG_ID = re.compile(r"^[0-9a-f]{6}-\d{1,9}$")


class ApiError(Exception):
    """Помилка, яку можна показати клієнту."""

    def __init__(self, status, code, message, headers=None):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message
        self.headers = headers or {}


def _number(name, value, low, high):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ApiError(400, "INVALID_TYPE", f"{name}: очікується число")
    if not low <= value <= high:
        raise ApiError(400, "OUT_OF_RANGE", f"{name}: допустимо {low}..{high}")
    return value


def validate_telemetry(msg, now):
    if not isinstance(msg, dict):
        raise ApiError(400, "INVALID_BODY", "очікується JSON-об'єкт")
    if not MSG_ID.match(str(msg.get("id", ""))):
        raise ApiError(400, "INVALID_ID", "id: очікується <boot>-<номер>")
    missing = [f for f in TELEMETRY_RANGES if f not in msg]
    if missing:
        raise ApiError(400, "MISSING_FIELD", "немає полів: " + ", ".join(missing))
    out = {f: _number(f, msg[f], *TELEMETRY_RANGES[f]) for f in TELEMETRY_RANGES}
    ts = _number("ts", msg.get("ts"), now - MAX_AGE_MS, now + MAX_CLOCK_SKEW_MS)
    return {**out, "id": msg["id"], "ts": int(ts)}


def validate_command(body):
    if not isinstance(body, dict):
        raise ApiError(400, "INVALID_BODY", "очікується JSON-об'єкт")
    name, params = body.get("command"), body.get("params") or {}
    if name not in COMMANDS:
        raise ApiError(400, "UNKNOWN_COMMAND",
                       "дозволено: " + ", ".join(sorted(COMMANDS)))
    if not isinstance(params, dict):
        raise ApiError(400, "INVALID_PARAMS", "params: очікується об'єкт")
    extra = set(params) - set(COMMANDS[name])
    missing = REQUIRED.get(name, set()) - set(params)
    if extra or missing or (name == "SET_CONFIG" and not params):
        raise ApiError(400, "INVALID_PARAMS",
                       f"зайві: {sorted(extra)}, відсутні: {sorted(missing)}")
    clean = {k: int(_number(k, v, *COMMANDS[name][k])) for k, v in params.items()}
    return name, clean


def can_transition(old, new):
    return new in TRANSITIONS.get(old, set())


def device_key(master, device_id):
    """Окремий ключ для кожного пристрою, похідний від головного секрету."""
    return hmac.new(master.encode(), device_id.encode(), hashlib.sha256).hexdigest()


def sign_command(key, device_id, cmd):
    """Рядок підпису збігається з функцією signature() у прошивці."""
    p = cmd.get("params", {})
    parts = [device_id, cmd["command_id"], cmd["command"], str(cmd["expires_at"])]
    parts += [f"{k}={p[k]}" for k in sorted(p)]
    return hmac.new(key.encode(), "|".join(parts).encode(), hashlib.sha256).hexdigest()
