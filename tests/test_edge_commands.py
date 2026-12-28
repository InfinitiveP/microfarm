import json
import time

import machine
import pytest
from lab import Lab
from microfarm.model import device_key, sign_command


@pytest.fixture
def lab(tmp_path):
    lab = Lab(tmp_path, delay_ms=(20, 60), TELEMETRY_S=0.5, SOAK_S=0,
              BACKOFF_MAX_S=2)
    lab.wait(lambda: lab.repo.get_device("shelf-001").get("conn", {}).get("online"))
    yield lab
    lab.close()


def starts(lab):
    return lab.fw.pump.history.count(1)


def wire(name, params, cid="cmd-test", ttl=60, key=None):
    cmd = {"command_id": cid, "command": name, "params": params,
           "expires_at": int(time.time()) + ttl}
    cmd["sig"] = sign_command(key or device_key("demo-master", "shelf-001"), "shelf-001", cmd)
    return cmd


def test_pump_command_ack_and_dedup(lab):
    cid = lab.command("PUMP_ON", {"duration_s": 1})
    cmd = lab.final(cid)
    assert cmd["state"] == "succeeded"
    assert cmd["created_at"] <= cmd["delivered_at"] < cmd["succeeded_at"]
    assert cmd["succeeded_at"] - cmd["delivered_at"] >= 900    # ACK після дії
    same = {k: cmd[k] for k in ("command_id", "command", "params", "expires_at")}
    same["sig"] = sign_command(device_key("demo-master", "shelf-001"), "shelf-001", same)
    for _ in range(3):
        lab.service.publish("microfarm/shelf-001/command", same)
    lab.wait(lambda: lab.fw.S.duplicates == 3)
    assert starts(lab) == 1 and lab.repo.get_command(cid)["state"] == "succeeded"


def test_bad_signature_and_garbage_do_nothing(lab):
    lab.service.publish("microfarm/shelf-001/command",
                        wire("PUMP_ON", {"duration_s": 3}, key="attacker"))
    lab.bridge.publish("microfarm/shelf-001/command", b"\xff not json", qos=1)
    lab.wait(lambda: lab.fw.S.rejected == 2)
    lab.wait(lambda: any(e["type"] == "BAD_COMMAND" for e in lab.repo.events))
    assert starts(lab) == 0


def test_expired_command_is_not_executed(lab):
    lab.repo.put_command({"command_id": "cmd-old", "device_id": "shelf-001",
                          "state": "queued", "created_at": 0, "expires_at": 0})
    lab.service.publish("microfarm/shelf-001/command",
                        wire("PUMP_ON", {"duration_s": 3}, "cmd-old", ttl=-5))
    assert lab.final("cmd-old")["state"] == "expired" and starts(lab) == 0


def test_local_guards_override_cloud(lab):
    lab.service.publish("microfarm/shelf-001/command",
                        wire("PUMP_ON", {"duration_s": 600}, "cmd-long"))
    machine.ANALOG[35] = 0.95                    # субстрат уже мокрий
    time.sleep(0.5)
    cmd = lab.final(lab.command("PUMP_ON", {"duration_s": 3}))
    assert (cmd["state"], cmd["reason"]) == ("failed", "TOO_WET")
    assert lab.fw.journal.get("cmd-long")[1:] == ["failed", "LIMIT"]
    assert starts(lab) == 0


def test_manual_lamp_keeps_auto_watering(lab):
    assert lab.final(lab.command("LAMP_SET", {"on": 1}))["state"] == "succeeded"
    machine.ANALOG[35] = 0.1                     # субстрат пересох
    lab.wait(lambda: starts(lab) >= 1)
    assert lab.fw.lamp.value() == 1


def test_command_waits_for_reconnect(lab):
    lab.net.run(lab.wan.set_cut(True))
    lab.wait(lambda: not lab.fw.mqtt.up)
    cid = lab.command("LAMP_SET", {"on": 1})
    time.sleep(0.5)
    assert lab.repo.get_command(cid)["state"] == "queued"
    lab.net.run(lab.wan.set_cut(False))
    assert lab.final(cid)["state"] == "succeeded" and lab.fw.lamp.value() == 1


def test_config_sync_and_persistence(lab):
    cid = lab.command("SET_CONFIG", {"soil_min": 42})
    assert lab.final(cid)["state"] == "succeeded"
    assert lab.fw.CONFIG["soil_min"] == 42
    assert json.load(open("cfg.json"))["cfg_ver"] == 1


def test_hardware_timer_stops_pump_if_loop_hangs(lab):
    lab.fw.pump_start(1)
    lab.edge.loop.call_soon_threadsafe(time.sleep, 2)    # «завис» основний цикл
    time.sleep(1.5)
    assert lab.fw.pump.value() == 0
