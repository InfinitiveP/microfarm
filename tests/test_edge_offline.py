import json

import machine
import pytest
from lab import Lab, load_firmware


@pytest.fixture
def lab(tmp_path):
    lab = Lab(tmp_path, delay_ms=(20, 60), TELEMETRY_S=0.1, FLUSH_MS=40, SOAK_S=1,
              BACKOFF_MAX_S=2)
    lab.wait(lambda: lab.repo.get_device("shelf-001").get("conn", {}).get("online"))
    yield lab
    lab.close()


def test_offline_buffer_is_fully_recovered(lab):
    lab.wait(lambda: len(lab.rows()) > 5)
    lab.net.run(lab.wan.set_cut(True))
    lab.wait(lambda: not lab.repo.get_device("shelf-001")["conn"]["online"])   # LWT
    lab.wait(lambda: len(lab.fw.queue) >= 60, 20)
    # Автоматика працює без мережі: сухий субстрат вмикає помпу.
    machine.ANALOG[35] = 0.10
    lab.wait(lambda: lab.fw.pump.value() == 1, 5)
    lab.net.run(lab.wan.set_cut(False))
    lab.wait(lambda: lab.fw.S.reconnects == 1 and len(lab.fw.queue) == 0, 30)
    last = lab.fw.S.seq
    lab.wait(lambda: any(r["id"].endswith(f"-{last}") for r in lab.rows()))
    seqs = sorted(int(r["id"].split("-")[1]) for r in lab.rows())
    assert seqs == list(range(1, seqs[-1] + 1)), "є пропуски або дублікати"
    stamps = [r["ts"] for r in sorted(lab.rows(), key=lambda r: int(r["id"].split("-")[1]))]
    assert stamps == sorted(stamps), "час запису має бути часом вимірювання"


def test_switch_cuts_link_like_wokwi(lab):
    machine.PINS[4] = 0
    lab.wait(lambda: not lab.fw.mqtt.up and len(lab.fw.queue) > 3)
    machine.PINS[4] = 1
    lab.wait(lambda: lab.fw.mqtt.up and len(lab.fw.queue) == 0, 20)


def test_buffer_survives_restart_and_drops_oldest(tmp_path):
    fw = load_firmware(tmp_path, 1)
    q = fw.FlashQueue("q", 100, 10)
    for i in range(95):
        q.push({"n": i})
    for _ in range(7):
        q.pop() if q.peek() else None
    again = fw.FlashQueue("q", 100, 10)         # «перезавантаження»
    assert len(again) == 95 and again.peek() == {"n": 0}    # повтор, а не втрата
    for i in range(95, 130):
        again.push({"n": i})
    assert len(again) <= 100 and again.dropped == 30
    out = []
    while len(again):
        out.append(again.peek()["n"])
        again.pop()
    assert out == list(range(30, 130))


def test_torn_line_does_not_block_queue(tmp_path):
    fw = load_firmware(tmp_path, 1)
    q = fw.FlashQueue("q", 100, 10)
    q.push({"n": 1})
    with open("q/00000001.jl", "a") as f:
        f.write('{"n": 2, "te\n')
    q = fw.FlashQueue("q", 100, 10)
    assert q.peek() == {"n": 1}
    q.pop()
    assert q.peek() is None and len(q) == 1
    q.pop()
    assert len(q) == 0 and json.dumps(q.segs) == "[]"
