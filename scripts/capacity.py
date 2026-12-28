import json
from pathlib import Path

DAY, MONTH_DAYS = 86400, 30
TELEMETRY_S, PHOTO_S = 60, 1800
TOPIC = len("microfarm/shelf-001/telemetry")
SAMPLE = {"id": "a1b2c3-123456", "ts": 1798372800000, "temp": 22.5, "hum": 60.0,
          "soil": 47, "lux": 500, "pump": 0, "lamp": 1}
PAYLOAD = len(json.dumps(SAMPLE))
# MQTT: заголовок 2..3 + довжина теми 2 + packet id 2; PUBACK 4.
# Обидва пакети йдуть окремими сегментами: IP 20 + TCP 20 + TLS 1.2 (AES-GCM) 29.
# Кожен сегмент підтверджується порожнім TCP ACK (40 байт).
PUBLISH = PAYLOAD + TOPIC + 7 + 69
PUBACK = 4 + 69
MESSAGE = PUBLISH + PUBACK + 2 * 40
JPEG = 100_000
JPEG_WIRE = round(JPEG * 1.05)
REFRESH_DAY = 480               # панель відкрита 40 хв на добу, оновлення кожні 5 с
API_PER_REFRESH = 4             # status, history, commands, images
API_PER_DEVICE_DAY = REFRESH_DAY * API_PER_REFRESH
RRU_PER_REFRESH = 4             # перевірка власника і три короткі Query
REFRESH_BYTES = 9_000           # відповіді API; фото завантажуються один раз
OPEN_PANELS = 0.1               # частка одночасно відкритих панелей у пік
LOG_BYTES = 260                 # один структурований рядок журналу
PRICE = {"iot_conn_min": 0.08e-6, "iot_msg": 1.00e-6, "iot_rule": 0.15e-6,
         "iot_action": 0.15e-6, "lambda_req": 0.20e-6, "lambda_gbs": 0.0000166667,
         "ddb_wru": 0.625e-6, "ddb_rru": 0.125e-6, "ddb_gb": 0.25, "http_api": 1.00e-6,
         "s3_gb": 0.023, "s3_put": 0.005e-3, "logs_gb": 0.50, "out_gb": 0.09}


def row(n):
    msgs, photos = n * DAY // TELEMETRY_S, n * DAY // PHOTO_S
    api = n * API_PER_DEVICE_DAY
    out_gb = (n * REFRESH_DAY * REFRESH_BYTES + photos * JPEG) * MONTH_DAYS / 1e9
    m = MONTH_DAYS
    invocations = (msgs + photos * 2 + api) * m
    cost = {
        "IoT Core": m * (n * 1440 * PRICE["iot_conn_min"] + (msgs + photos * 3) * PRICE["iot_msg"]
                         + (msgs + photos) * (PRICE["iot_rule"] + PRICE["iot_action"])),
        "Lambda": invocations * (PRICE["lambda_req"] + 0.05 * 0.25 * PRICE["lambda_gbs"]),
        # Телеметрія: 1 WRU на рядок і 1 WRU на останній стан; фото: 2 записи з GSI.
        "DynamoDB": m * ((msgs * 2 + photos * 4) * PRICE["ddb_wru"]
                         + n * REFRESH_DAY * RRU_PER_REFRESH * PRICE["ddb_rru"])
        + n * msgs / n * 90 * 300 / 1e9 * PRICE["ddb_gb"],
        "S3": photos * 30 * JPEG / 1e9 * PRICE["s3_gb"] + photos * m * PRICE["s3_put"],
        "API Gateway": api * m * PRICE["http_api"],
        "CloudWatch Logs": invocations * LOG_BYTES * 2 / 1e9 * PRICE["logs_gb"],
        # Перші 100 ГБ на місяць безкоштовні.
        "Вихідний трафік": max(0, out_gb - 100) * PRICE["out_gb"]}
    return {"devices": n, "msg_per_s": round(n / TELEMETRY_S, 3), "messages_day": msgs,
            "telemetry_mb_day": round(msgs * MESSAGE / 1e6, 2), "photos_day": photos,
            "photos_mb_day": round(photos * JPEG_WIRE / 1e6, 1),
            "api_rps_avg": round(api / DAY, 3),
            "api_rps_peak": round(n * OPEN_PANELS * API_PER_REFRESH / 5, 2),
            "out_gb_month": round(out_gb, 1),
            "ddb_gb_90d": round(msgs * 90 * 300 / 1e9, 3),
            "s3_gb_30d": round(photos * 30 * JPEG / 1e9, 2),
            "cost": {k: round(v, 4) for k, v in cost.items()},
            "cost_total": round(sum(cost.values()), 3)}


BUFFER = {"hours": 8, "per_hour": 3600 // TELEMETRY_S, "bytes": PAYLOAD + 1, "reserve": 1.2}
BUFFER["records"] = round(BUFFER["hours"] * BUFFER["per_hour"] * BUFFER["reserve"])
BUFFER["total_bytes"] = BUFFER["records"] * BUFFER["bytes"]

if __name__ == "__main__":
    out = {"payload_bytes": PAYLOAD, "publish_bytes": PUBLISH, "message_bytes": MESSAGE,
           "buffer": BUFFER, "rows": [row(n) for n in (1, 10, 100, 1000)]}
    Path(__file__).parent.parent.joinpath("docs/results/capacity.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1))
