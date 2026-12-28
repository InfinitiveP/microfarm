import json
import os

import pytest
from microfarm.model import ApiError, device_key, sign_command, validate_command, validate_telemetry
from microfarm.repo import DynamoRepo, MemoryRepo
from microfarm.service import Service

NOW = 1_798_372_800_000
GOOD = {"id": "a1b2c3-1", "ts": NOW - 500, "temp": 22.5, "hum": 60.0, "soil": 47,
        "lux": 500, "pump": 0, "lamp": 1}


class Objects:
    data = {}

    def upload_url(self, key, ttl):
        return f"https://s3.test/{key}?ttl={ttl}"

    def read(self, key):
        return self.data[key]


def dynamo_tables(ddb, prefix):
    spec = {"Devices": ("device_id", None, ("by_owner", "owner_id", None)),
            "Telemetry": ("device_id", "sk", None),
            "Commands": ("command_id", None, ("by_device", "device_id", "created_at")),
            "Images": ("image_id", None, ("by_device", "device_id", "created_at")),
            "Events": ("device_id", "sk", None)}
    for name, (pk, sk, gsi) in spec.items():
        def schema(a, b):
            return [{"AttributeName": a, "KeyType": "HASH"}] + (
                [{"AttributeName": b, "KeyType": "RANGE"}] if b else [])
        attrs = {a for a in (pk, sk, *(gsi[1:] if gsi else ())) if a}
        extra = {"GlobalSecondaryIndexes": [{
            "IndexName": gsi[0], "KeySchema": schema(*gsi[1:]),
            "Projection": {"ProjectionType": "ALL"}}]} if gsi else {}
        ddb.create_table(TableName=f"{prefix}-{name}", BillingMode="PAY_PER_REQUEST",
                         KeySchema=schema(pk, sk), AttributeDefinitions=[
                             {"AttributeName": a, "AttributeType":
                              "N" if a == "created_at" else "S"} for a in attrs], **extra)


@pytest.fixture(params=["memory", "dynamodb"])
def svc(request):
    sent = []

    def build(repo):
        s = Service(repo, lambda t, m: sent.append((t, m)), Objects(), "master", lambda: s.t)
        s.t, s.sent = NOW, sent
        repo.put_device({"device_id": "shelf-001", "owner_id": "alice", "type": "shelf"})
        repo.put_device({"device_id": "cam-001", "owner_id": "alice", "type": "camera"})
        return s
    if request.param == "memory":
        yield build(MemoryRepo())
    else:
        import boto3
        from moto import mock_aws
        os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
                          AWS_DEFAULT_REGION="eu-central-1")
        with mock_aws():
            ddb = boto3.resource("dynamodb")
            dynamo_tables(ddb, "t")
            yield build(DynamoRepo(ddb, "t"))


@pytest.mark.parametrize("change, code", [
    ({"temp": "22"}, "INVALID_TYPE"), ({"soil": 140}, "OUT_OF_RANGE"),
    ({"id": "bad id"}, "INVALID_ID"), ({"ts": NOW + 10 * 60_000}, "OUT_OF_RANGE"),
    ({"pump": True}, "INVALID_TYPE")])
def test_bad_telemetry(change, code):
    with pytest.raises(ApiError) as e:
        validate_telemetry({**GOOD, **change}, NOW)
    assert e.value.code == code


def test_missing_field():
    with pytest.raises(ApiError) as e:
        validate_telemetry({k: v for k, v in GOOD.items() if k != "soil"}, NOW)
    assert e.value.code == "MISSING_FIELD"


@pytest.mark.parametrize("body", [
    {"command": "FORMAT_DISK"}, {"command": "PUMP_ON"}, [],
    {"command": "PUMP_ON", "params": {"duration_s": 600}},
    {"command": "PUMP_ON", "params": {"duration_s": 3, "x": 1}},
    {"command": "SET_CONFIG", "params": {}}])
def test_bad_command(body):
    with pytest.raises(ApiError) as e:
        validate_command(body)
    assert e.value.status == 400


def test_telemetry_is_idempotent(svc):
    assert svc.on_device_message("shelf-001", "telemetry", GOOD) == "stored"
    assert svc.on_device_message("shelf-001", "telemetry", GOOD) == "duplicate"
    rows, _ = svc.repo.history("shelf-001", 0, NOW, 10)
    assert len(rows) == 1 and rows[0]["temp"] == 22.5


def test_backlog_does_not_replace_fresh_state(svc):
    svc.on_device_message("shelf-001", "telemetry", {**GOOD, "id": "a1b2c3-9", "soil": 50})
    svc.on_device_message("shelf-001", "telemetry",
                          {**GOOD, "id": "a1b2c3-2", "ts": NOW - 60_000, "soil": 20})
    assert svc.repo.get_device("shelf-001")["latest"]["soil"] == 50
    assert len(svc.repo.history("shelf-001", 0, NOW, 10)[0]) == 2


def test_history_pages(svc):
    for i in range(1, 6):
        svc.on_device_message("shelf-001", "telemetry",
                              {**GOOD, "id": f"a1b2c3-{i}", "ts": NOW - 10_000 + i})
    seen, cursor = [], None
    while True:
        rows, cursor = svc.repo.history("shelf-001", NOW - 20_000, NOW, 2, cursor)
        seen += [r["id"] for r in rows]
        if not cursor:
            break
    assert seen == [f"a1b2c3-{i}" for i in range(1, 6)]


def test_command_lifecycle(svc):
    cmd = svc.create_command("alice", "shelf-001",
                             {"command": "PUMP_ON", "params": {"duration_s": 3}})
    topic, wire = svc.sent[-1]
    assert topic == "microfarm/shelf-001/command"
    assert wire["sig"] == sign_command(device_key("master", "shelf-001"), "shelf-001", wire)
    for state, result in (("delivered", "stored"), ("succeeded", "stored"),
                          ("delivered", "duplicate"), ("failed", "duplicate")):
        ack = {"command_id": cmd["command_id"], "state": state}
        assert svc.on_device_message("shelf-001", "command/ack", ack) == result
    assert svc.repo.get_command(cmd["command_id"])["state"] == "succeeded"


def test_ack_from_other_device_is_rejected(svc):
    cmd = svc.create_command("alice", "shelf-001", {"command": "PUMP_OFF"})
    ack = {"command_id": cmd["command_id"], "state": "succeeded"}
    assert svc.on_device_message("cam-001", "command/ack", ack) == "rejected"
    assert svc.repo.get_command(cmd["command_id"])["state"] == "queued"


def test_idempotency_key(svc):
    body = {"command": "PUMP_OFF"}
    a = svc.create_command("alice", "shelf-001", body, "k1")
    b = svc.create_command("alice", "shelf-001", body, "k1")
    assert a["command_id"] == b["command_id"] and len(svc.sent) == 1


def test_rate_limit(svc):
    for _ in range(10):
        svc.create_command("alice", "shelf-001", {"command": "PUMP_OFF"})
    with pytest.raises(ApiError) as e:
        svc.create_command("alice", "shelf-001", {"command": "PUMP_OFF"})
    assert e.value.status == 429
    svc.t += 61_000
    svc.create_command("alice", "shelf-001", {"command": "PUMP_OFF"})


def test_late_ack_wins_over_computed_expiry(svc):
    cmd = svc.create_command("alice", "shelf-001", {"command": "PUMP_OFF"})
    svc.t += 80_000
    assert svc.command_view(svc.repo.get_command(cmd["command_id"]))["state"] == "expired"
    svc.on_device_message("shelf-001", "command/ack",
                          {"command_id": cmd["command_id"], "state": "succeeded"})
    assert svc.command_view(svc.repo.get_command(cmd["command_id"]))["state"] == "succeeded"


def test_config_is_resent_after_reconnect(svc):
    svc.create_command("alice", "shelf-001",
                       {"command": "SET_CONFIG", "params": {"soil_min": 40}})
    svc.on_device_message("shelf-001", "status", {"state": "online", "cfg_ver": 0})
    assert [m["command"] for _, m in svc.sent] == ["SET_CONFIG"] * 2
    svc.on_device_message("shelf-001", "status", {"state": "online", "cfg_ver": 1})
    assert len(svc.sent) == 2


def test_broker_failure_marks_command_failed(svc):
    def broken(*_):
        raise ConnectionError
    svc.publish = broken
    with pytest.raises(ApiError) as e:
        svc.create_command("alice", "shelf-001", {"command": "PUMP_OFF"})
    assert e.value.status == 503
    assert svc.repo.list_commands("shelf-001")[0]["state"] == "failed"


def test_image_flow(svc):
    from camera_sim import make_jpeg
    svc.on_device_message("cam-001", "image/status",
                          {"state": "requested", "request_id": "r1", "size": 1000})
    wire = svc.sent[-1][1]
    image = svc.repo.get_image(wire["command_id"])
    for kind in ("healthy", "dry", "mold"):
        svc.objects.data[image["s3_key"]] = make_jpeg(kind, seed=1)
        assert svc.on_image_stored(image["s3_key"])["predicted_class"] == kind
    assert svc.repo.get_image(image["image_id"])["state"] == "analyzed"
    assert svc.on_image_stored("devices/x/images/none.jpg") is None
    assert json.dumps(svc.repo.list_images("cam-001"))


def test_unknown_device_and_huge_image(svc):
    assert svc.on_device_message("ghost", "telemetry", GOOD) == "rejected"
    assert svc.on_device_message("cam-001", "image/status",
                                 {"state": "requested", "size": 9_000_000}) == "rejected"
