import json
import os
import re
import time
import uuid
from datetime import datetime, timezone

from .model import ApiError
from .service import Service, log

_service = None


def get_service():
    """Клієнти AWS створюються один раз на контейнер Lambda."""
    global _service
    if _service is None:
        import boto3
        from botocore.config import Config
        from .repo import DynamoRepo
        retry = Config(retries={"max_attempts": 4, "mode": "standard"},
                       connect_timeout=2, read_timeout=5)
        iot = boto3.client("iot-data", config=retry,
                           endpoint_url="https://" + os.environ["IOT_ENDPOINT"])
        key = boto3.client("ssm", config=retry).get_parameter(
            Name=os.environ["MASTER_KEY_PARAM"], WithDecryption=True)
        _service = Service(
            DynamoRepo(boto3.resource("dynamodb", config=retry), os.environ["TABLE_PREFIX"]),
            lambda topic, msg: iot.publish(topic=topic, qos=1, payload=json.dumps(msg)),
            S3Objects(boto3.client("s3", config=retry.merge(
                Config(signature_version="s3v4"))), os.environ["IMAGES_BUCKET"]),
            key["Parameter"]["Value"])
    return _service


def set_service(service):
    global _service
    _service = service


class S3Objects:
    def __init__(self, s3, bucket):
        self.s3, self.bucket = s3, bucket

    def upload_url(self, key, ttl):
        return self.s3.generate_presigned_url(
            "put_object", ExpiresIn=ttl,
            Params={"Bucket": self.bucket, "Key": key, "ContentType": "image/jpeg"})

    def view_url(self, key, ttl=300):
        return self.s3.generate_presigned_url(
            "get_object", ExpiresIn=ttl, Params={"Bucket": self.bucket, "Key": key})

    def read(self, key):
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()


# ------------------------------------------------------------------ IoT Rule
def ingest(event, context=None):
    """Правило IoT Core додає до повідомлення поля device_id і kind."""
    msg = dict(event)
    device_id, kind = msg.pop("device_id"), msg.pop("kind")
    return get_service().on_device_message(device_id, kind, msg)


# ------------------------------------------------------------------ S3 event
def image_created(event, context=None):
    from urllib.parse import unquote_plus
    for record in event["Records"]:
        get_service().on_image_stored(unquote_plus(record["s3"]["object"]["key"]))


# ------------------------------------------------------------------ REST API
def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(
        timespec="milliseconds").replace("+00:00", "Z")


def _public(row):
    """Мітки часу віддаються клієнту в ISO 8601 UTC, внутрішні поля прибираються."""
    out = {}
    for k, v in row.items():
        if k == "expires_at":
            out[k] = iso(v * 1000)
        elif k in ("ts", "changed_at") or k.endswith("ed_at"):
            out[k] = iso(v)
        elif k != "s3_key":
            out[k] = v
    return out


def _time_arg(query, name, default):
    raw = query.get(name)
    if raw is None:
        return default
    try:
        return int(datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp() * 1000)
    except ValueError:
        raise ApiError(400, "INVALID_TIME", f"{name}: очікується ISO 8601") from None


def _limit(query, default, top):
    try:
        value = int(query.get("limit", default))
    except ValueError:
        value = 0
    if not 1 <= value <= top:
        raise ApiError(400, "INVALID_LIMIT", f"limit: допустимо 1..{top}")
    return value


def _own_device(svc, user, device_id):
    device = svc.repo.get_device(device_id)
    if not device:
        raise ApiError(404, "DEVICE_NOT_FOUND", "пристрій не знайдено")
    if device["owner_id"] != user:
        raise ApiError(403, "FORBIDDEN", "пристрій належить іншому користувачу")
    return device


def list_devices(svc, user, req):
    rows = svc.repo.list_devices(user)
    return 200, {"items": [{"device_id": d["device_id"], "name": d.get("name"),
                            "type": d.get("type"),
                            "online": d.get("conn", {}).get("online", False)}
                           for d in rows]}


def latest(svc, user, req):
    d = _own_device(svc, user, req["id"])
    if "latest" not in d:
        raise ApiError(404, "NO_DATA", "телеметрії ще немає")
    return 200, {"device_id": req["id"], **_public(d["latest"])}


def status(svc, user, req):
    d = _own_device(svc, user, req["id"])
    return 200, {"device_id": req["id"], **_public(d.get("conn", {"online": False})),
                 "config": d.get("config")}


def history(svc, user, req):
    _own_device(svc, user, req["id"])
    q, now = req["query"], svc.now()
    start = _time_arg(q, "from", now - 24 * 3600 * 1000)
    end = _time_arg(q, "to", now)
    if start >= end:
        raise ApiError(400, "INVALID_TIME", "from має бути раніше за to")
    rows, cursor = svc.repo.history(req["id"], start, end, _limit(q, 100, 1000),
                                    q.get("cursor"))
    return 200, {"items": [_public(r) for r in rows], "next_cursor": cursor}


def images(svc, user, req):
    _own_device(svc, user, req["id"])
    rows = svc.repo.list_images(req["id"], _limit(req["query"], 20, 100))
    return 200, {"items": [{**_public(r), "url": svc.objects.view_url(r["s3_key"])}
                           for r in rows]}


def post_command(svc, user, req):
    _own_device(svc, user, req["id"])
    cmd = svc.create_command(user, req["id"], req["body"],
                             req["headers"].get("idempotency-key"))
    return 202, {"command_id": cmd["command_id"], "state": cmd["state"]}


def list_commands(svc, user, req):
    _own_device(svc, user, req["id"])
    limit = _limit(req["query"], 20, 50)
    rows = [svc.command_view(c) for c in svc.repo.list_commands(req["id"], limit=limit)]
    wanted = req["query"].get("state")
    return 200, {"items": [_public(r) for r in rows if wanted in (None, r["state"])]}


def get_command(svc, user, req):
    cmd = svc.repo.get_command(req["id"])
    if not cmd:
        raise ApiError(404, "COMMAND_NOT_FOUND", "команду не знайдено")
    _own_device(svc, user, cmd["device_id"])
    return 200, _public(svc.command_view(cmd))


def analysis(svc, user, req):
    img = svc.repo.get_image(req["id"])
    if not img:
        raise ApiError(404, "IMAGE_NOT_FOUND", "зображення не знайдено")
    _own_device(svc, user, img["device_id"])
    return 200, _public(img)


ROUTES = [(m, re.compile(f"^{p}$"), f) for m, p, f in (
    ("GET", "/devices", list_devices),
    ("GET", "/devices/(?P<id>[^/]+)/telemetry", latest),
    ("GET", "/devices/(?P<id>[^/]+)/status", status),
    ("GET", "/devices/(?P<id>[^/]+)/history", history),
    ("GET", "/devices/(?P<id>[^/]+)/images", images),
    ("POST", "/devices/(?P<id>[^/]+)/commands", post_command),
    ("GET", "/devices/(?P<id>[^/]+)/commands", list_commands),
    ("GET", "/commands/(?P<id>[^/]+)", get_command),
    ("GET", "/analysis/(?P<id>[^/]+)", analysis))]


def api(event, context=None):
    """API Gateway HTTP API, формат події 2.0. JWT перевіряє сам шлюз."""
    started = time.perf_counter()
    http = event["requestContext"]["http"]
    request_id = event["requestContext"].get("requestId") or uuid.uuid4().hex
    user, extra = None, {}
    try:
        claims = event["requestContext"].get("authorizer", {}).get("jwt", {}).get("claims")
        if not claims:
            raise ApiError(401, "UNAUTHORIZED", "потрібен токен")
        user = claims["sub"]
        found = [(f, m) for method, rx, f in ROUTES
                 if method == http["method"] and (m := rx.match(event["rawPath"]))]
        if not found:
            raise ApiError(404, "NOT_FOUND", "маршрут не існує")
        func, match = found[0]
        body = None
        if http["method"] == "POST":
            try:
                body = json.loads(event.get("body") or "")
            except ValueError:
                raise ApiError(400, "INVALID_JSON", "тіло не є коректним JSON") from None
        code, out = func(get_service(), user, {
            "id": match.groupdict().get("id"), "body": body,
            "query": event.get("queryStringParameters") or {},
            "headers": event.get("headers") or {}})
    except ApiError as e:
        code, extra = e.status, e.headers
        out = {"error": {"code": e.code, "message": e.message}, "request_id": request_id}
    except Exception as e:
        log("internal_error", request_id=request_id, error=repr(e))
        code = 500
        out = {"error": {"code": "INTERNAL", "message": "внутрішня помилка"},
               "request_id": request_id}
    log("api_request", request_id=request_id, user=user, method=http["method"],
        path=event["rawPath"], status=code,
        duration_ms=round((time.perf_counter() - started) * 1000, 1))
    return {"statusCode": code, "body": json.dumps(out, ensure_ascii=False),
            "headers": {"Content-Type": "application/json", "X-Request-Id": request_id,
                        **extra}}
