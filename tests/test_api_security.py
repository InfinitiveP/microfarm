import datetime as dt
import json
import time
import urllib.error
import urllib.request

import local_stand
import pytest
from lab import Lab, Loop, free_port

GOOD = {"id": "a1b2c3-1", "temp": 22.5, "hum": 60, "soil": 47, "lux": 500, "pump": 0, "lamp": 1}


@pytest.fixture(scope="module")
def lab(tmp_path_factory):
    lab = Lab(tmp_path_factory.mktemp("edge"), TELEMETRY_S=0.3)
    lab.wait(lambda: "latest" in lab.repo.get_device("shelf-001"))
    lab.cid = lab.command("LAMP_SET", {"on": 1})
    lab.final(lab.cid)
    yield lab
    lab.close()


def upload(lab, wait=0, ttl=None):
    from camera_sim import make_jpeg
    if ttl is not None:
        lab.objects.upload_url, old = (lambda k, _t: old(k, ttl)), lab.objects.upload_url
    sent = []
    lab.service.publish, keep = (lambda t, m: sent.append(m)), lab.service.publish
    try:
        lab.service.on_device_message("cam-001", "image/status",
                                      {"state": "requested", "request_id": "r", "size": 9})
    finally:
        lab.service.publish = keep
        if ttl is not None:
            lab.objects.upload_url = old
    time.sleep(wait)
    req = urllib.request.Request(sent[0]["params"]["url"], make_jpeg(), method="PUT")
    try:
        return sent[0], urllib.request.urlopen(req).status
    except urllib.error.HTTPError as e:
        return sent[0], e.code


@pytest.mark.parametrize("path", ["/devices", "/devices/shelf-001/telemetry",
                                  "/devices/shelf-001/status", "/devices/shelf-001/history",
                                  "/devices/shelf-001/images", "/devices/shelf-001/commands"])
def test_get_ok_and_unauthorized(lab, path):
    assert lab.call("GET", path)[0] == 200
    assert lab.call("GET", path, token=None)[0] == 401
    if path != "/devices":
        assert lab.call("GET", path, token="bob")[0] == 403
        assert lab.call("GET", path.replace("shelf-001", "ghost"))[0] == 404


def test_devices_shows_only_own(lab):
    ids = {d["device_id"] for d in lab.call("GET", "/devices", token="bob")[1]["items"]}
    assert ids == {"shelf-bob"}


def test_command_resource(lab):
    assert lab.call("GET", f"/commands/{lab.cid}")[1]["state"] == "succeeded"
    assert lab.call("GET", f"/commands/{lab.cid}", token="bob")[0] == 403
    assert lab.call("GET", "/commands/none")[0] == 404
    path, body = "/devices/shelf-001/commands", {"command": "PUMP_OFF"}
    assert lab.call("POST", path, body, token="bob")[0] == 403
    assert lab.call("POST", path, body, token=None)[0] == 401
    assert lab.call("POST", path, b"{broken")[0] == 400
    assert lab.call("POST", path, {"command": "PUMP_ON", "params": {"duration_s": 99}})[0] == 400


def test_history_filters(lab):
    # Із запасом: ts найновішого запису може на мілісекунди випереджати годинник ПК.
    lab.wait(lambda: len(lab.rows()) >= 6)
    code, out = lab.call("GET", "/devices/shelf-001/history?limit=2")
    assert code == 200 and len(out["items"]) == 2 and out["next_cursor"]
    assert out["items"][0]["ts"].endswith("Z")
    for q in ("limit=0", "limit=abc", "from=yesterday",
              "from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z"):
        assert lab.call("GET", f"/devices/shelf-001/history?{q}")[0] == 400


def test_forged_and_expired_tokens(lab):
    token = local_stand.make_token("alice")
    assert lab.call("GET", "/devices", token=token[:-3] + "AAA")[0] == 401
    assert lab.call("GET", "/devices", token=local_stand.make_token("alice", -10))[0] == 401


def test_rate_limit_returns_429(lab):
    codes = [lab.call("POST", "/devices/shelf-001/commands", {"command": "PUMP_OFF"})[0]
             for _ in range(12)]
    assert codes[0] == 202 and codes[-1] == 429


def test_image_upload_and_analysis(lab):
    cmd, code = upload(lab)
    assert code == 200
    image = lab.wait(lambda: (i := lab.repo.get_image(cmd["command_id"]))
                     ["state"] == "analyzed" and i)
    code, out = lab.call("GET", f"/analysis/{image['image_id']}")
    assert code == 200 and out["predicted_class"] == "healthy" and out["model_version"]
    assert lab.call("GET", f"/analysis/{image['image_id']}", token="bob")[0] == 403
    assert lab.call("GET", "/analysis/none")[0] == 404
    url = lab.call("GET", "/devices/cam-001/images")[1]["items"][0]["url"]
    assert urllib.request.urlopen(url).status == 200


def test_expired_and_forged_upload_url(lab):
    assert upload(lab, ttl=-1)[1] == 403
    cmd, _ = upload(lab)
    url = cmd["params"]["url"].replace("/images/", "/images/../../x/")
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(urllib.request.Request(url, b"x", method="PUT"))
    assert e.value.code == 403


def test_invalid_payloads_are_rejected_and_logged(lab, capfd):
    pub = lab.bridge.publish
    now, before = int(time.time() * 1000), len(lab.rows("shelf-bob"))
    topic = "microfarm/shelf-bob/telemetry"
    pub(topic, b"{not json", qos=1)
    pub(topic, json.dumps({k: v for k, v in GOOD.items() if k != "soil"} | {"ts": now}), qos=1)
    pub(topic, json.dumps({**GOOD, "ts": now, "id": "x" * 5000}), qos=1)
    pub(topic, json.dumps({**GOOD, "ts": now}), qos=1)
    lab.wait(lambda: len(lab.rows("shelf-bob")) == before + 1)
    out = capfd.readouterr().out
    assert all(c in out for c in ("INVALID_JSON", "MISSING_FIELD", "INVALID_ID"))


# ------------------------------------------------------- mTLS та ACL брокера
def make_certs(folder):
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID
    now = dt.datetime.now(dt.timezone.utc)

    def issue(cn, ca=None):
        key = ec.generate_private_key(ec.SECP256R1())
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
        issuer, signer = (ca[0].subject, ca[1]) if ca else (name, key)
        b = (x509.CertificateBuilder().subject_name(name).issuer_name(issuer)
             .public_key(key.public_key()).serial_number(x509.random_serial_number())
             .not_valid_before(now - dt.timedelta(days=1))
             .not_valid_after(now + dt.timedelta(days=2))
             .add_extension(x509.BasicConstraints(ca is None, None), True)
             .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), False)
             .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), False)
             .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(
                 signer.public_key()), False)
             .add_extension(x509.KeyUsage(True, False, False, False, False, ca is None,
                                          ca is None, False, False), True))
        cert = b.sign(signer, hashes.SHA256())
        pem, kpem = folder / f"{cn}.pem", folder / f"{cn}.key"
        pem.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        kpem.write_bytes(key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption()))
        return cert, key
    ca, rogue = issue("farm-ca"), issue("rogue-ca")
    for cn in ("localhost", "shelf-001", "shelf-002"):
        issue(cn, ca)
    issue("shelf-666", rogue)


@pytest.fixture(scope="module")
def secure(tmp_path_factory):
    from mini_broker import Broker, server_tls
    d = tmp_path_factory.mktemp("pki")
    make_certs(d)
    net, broker, port = Loop(), Broker(acl=True), free_port()
    net.run(broker.start(port=port, tls=server_tls(
        d / "localhost.pem", d / "localhost.key", d / "farm-ca.pem")))
    return broker, port, d


def attempt(secure, cert, client_id, publish_to=None, subscribe_to=None):
    """Повертає (підключено, з'єднання живе після дії)."""
    import ssl

    import paho.mqtt.client as paho
    broker, port, d = secure
    ctx = ssl.create_default_context(cafile=str(d / "farm-ca.pem"))
    if cert:
        ctx.load_cert_chain(d / f"{cert}.pem", d / f"{cert}.key")
    c = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id=client_id,
                    reconnect_on_failure=False)
    c.tls_set_context(ctx)
    state = {"up": False, "codes": None}
    c.on_connect = lambda _c, _u, _f, rc, _p: state.update(up=not rc.is_failure)
    c.on_disconnect = lambda *_: state.update(up=False)
    c.on_subscribe = lambda _c, _u, _m, rcs, _p: state.update(codes=[r.value for r in rcs])
    try:
        c.connect("localhost", port)
    except (ssl.SSLError, OSError):
        return False, False, None
    c.loop_start()
    time.sleep(0.4)
    connected = state["up"]
    if connected and publish_to:
        c.publish(publish_to, b"{}", qos=1)
    if connected and subscribe_to:
        c.subscribe(subscribe_to, 1)
    time.sleep(0.4)
    alive = state["up"]
    c.loop_stop()
    c.disconnect()
    return connected, alive, state["codes"]


def test_mtls_accepts_own_certificate_and_topic(secure):
    assert attempt(secure, "shelf-001", "shelf-001", "microfarm/shelf-001/telemetry",
                   "microfarm/shelf-001/command") == (True, True, [1])


@pytest.mark.parametrize("cert, cid", [(None, "shelf-001"), ("shelf-666", "shelf-666"),
                                       ("shelf-002", "shelf-001")])
def test_mtls_rejects_missing_foreign_and_mismatched(secure, cert, cid):
    assert attempt(secure, cert, cid)[0] is False


def test_acl_blocks_foreign_topics(secure):
    before = secure[0].stats["denied"]
    assert attempt(secure, "shelf-001", "shelf-001", "microfarm/shelf-002/telemetry")[1] is False
    assert attempt(secure, "shelf-001", "shelf-001", "microfarm/shelf-001/command")[1] is False
    assert secure[0].stats["denied"] == before + 2
    assert attempt(secure, "shelf-001", "shelf-001",
                   subscribe_to="microfarm/shelf-002/command")[2] == [128]
