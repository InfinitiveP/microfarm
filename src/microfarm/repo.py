import json
from decimal import Decimal
from threading import RLock


def telemetry_key(item):
    # Доки пристрій повторює той самий запис, ключ не змінюється,
    # тому повторна доставка QoS 1 не створює другого рядка.
    return f"{item['ts']:013d}#{item['id']}"


class MemoryRepo:
    def __init__(self):
        self.lock = RLock()
        self.devices, self.telemetry, self.commands = {}, {}, {}
        self.images, self.events = {}, []

    # --- пристрої ---
    def put_device(self, item):
        with self.lock:
            self.devices[item["device_id"]] = dict(item)

    def get_device(self, device_id):
        with self.lock:
            d = self.devices.get(device_id)
            return dict(d) if d else None

    def list_devices(self, owner_id):
        with self.lock:
            return [dict(d) for d in self.devices.values() if d["owner_id"] == owner_id]

    def set_latest(self, device_id, item):
        with self.lock:
            d = self.devices[device_id]
            if item["ts"] > d.get("latest", {}).get("ts", 0):
                d["latest"] = dict(item)

    def update_device(self, device_id, **fields):
        with self.lock:
            self.devices[device_id].update(fields)

    # --- телеметрія ---
    def put_telemetry(self, device_id, item, ttl_s):
        with self.lock:
            rows, key = self.telemetry.setdefault(device_id, {}), telemetry_key(item)
            if key in rows:
                return False
            rows[key] = dict(item)
            return True

    def history(self, device_id, start, end, limit, cursor=None):
        with self.lock:
            rows = self.telemetry.get(device_id, {})
            low = cursor or f"{start:013d}"
            keys = sorted(k for k in rows if k > low and k < f"{end + 1:013d}")
            page = keys[:limit]
            return [dict(rows[k]) for k in page], (page[-1] if len(keys) > limit else None)

    # --- команди ---
    def put_command(self, item):
        with self.lock:
            if item["command_id"] in self.commands:
                return False
            self.commands[item["command_id"]] = dict(item)
            return True

    def get_command(self, command_id):
        with self.lock:
            c = self.commands.get(command_id)
            return dict(c) if c else None

    def move_command(self, command_id, allowed_from, fields):
        with self.lock:
            c = self.commands.get(command_id)
            if not c or c["state"] not in allowed_from:
                return False
            c.update(fields)
            return True

    def list_commands(self, device_id, since=0, limit=50):
        with self.lock:
            rows = [dict(c) for c in self.commands.values()
                    if c["device_id"] == device_id and c["created_at"] >= since]
            return sorted(rows, key=lambda c: -c["created_at"])[:limit]

    # --- зображення та події ---
    def put_image(self, item):
        with self.lock:
            self.images[item["image_id"]] = dict(item)

    def get_image(self, image_id):
        with self.lock:
            i = self.images.get(image_id)
            return dict(i) if i else None

    def update_image(self, image_id, **fields):
        with self.lock:
            self.images[image_id].update(fields)

    def list_images(self, device_id, limit=20):
        with self.lock:
            rows = [dict(i) for i in self.images.values() if i["device_id"] == device_id]
            return sorted(rows, key=lambda i: -i["created_at"])[:limit]

    def put_event(self, device_id, item, ttl_s):
        with self.lock:
            self.events.append({"device_id": device_id, **item})


def _to_db(value):
    return json.loads(json.dumps(value), parse_float=Decimal)


def _from_db(value):
    if isinstance(value, list):
        return [_from_db(v) for v in value]
    if isinstance(value, dict):
        return {k: _from_db(v) for k, v in value.items()}
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


class DynamoRepo:
    """Таблиці: Devices, Telemetry, Commands, Images, Events."""

    def __init__(self, dynamodb, prefix):
        names = ("Devices", "Telemetry", "Commands", "Images", "Events")
        self.t = {n: dynamodb.Table(f"{prefix}-{n}") for n in names}
        self.conflict = dynamodb.meta.client.exceptions.ConditionalCheckFailedException

    def _get(self, table, **key):
        item = self.t[table].get_item(Key=key).get("Item")
        return _from_db(item) if item else None

    def _put_new(self, table, item, pk):
        try:
            self.t[table].put_item(Item=_to_db(item),
                                   ConditionExpression=f"attribute_not_exists({pk})")
            return True
        except self.conflict:
            return False

    def _set(self, table, key, fields, condition=None, values=None):
        names = {f"#{i}": k for i, k in enumerate(fields)}
        vals = {f":{i}": _to_db(v) for i, v in enumerate(fields.values())}
        args = {"Key": key, "ExpressionAttributeNames": names,
                "ExpressionAttributeValues": {**vals, **(values or {})},
                "UpdateExpression": "SET " + ", ".join(
                    f"#{i} = :{i}" for i in range(len(fields)))}
        if condition:
            args["ConditionExpression"] = condition
        try:
            self.t[table].update_item(**args)
            return True
        except self.conflict:
            return False

    def _by_index(self, table, index, pk, value, limit, since=None):
        expr, vals = f"{pk} = :p", {":p": value}
        if since is not None:
            expr += " AND created_at >= :s"
            vals[":s"] = since
        r = self.t[table].query(IndexName=index, KeyConditionExpression=expr,
                                ExpressionAttributeValues=vals,
                                ScanIndexForward=False, Limit=limit)
        return _from_db(r["Items"])

    def put_device(self, item):
        self.t["Devices"].put_item(Item=_to_db(item))

    def get_device(self, device_id):
        return self._get("Devices", device_id=device_id)

    def list_devices(self, owner_id):
        r = self.t["Devices"].query(IndexName="by_owner",
                                    KeyConditionExpression="owner_id = :o",
                                    ExpressionAttributeValues={":o": owner_id})
        return _from_db(r["Items"])

    def set_latest(self, device_id, item):
        # Старі записи з буфера не затирають свіжіший стан.
        self._set("Devices", {"device_id": device_id},
                  {"latest": item, "latest_ts": item["ts"]},
                  "attribute_not_exists(latest_ts) OR latest_ts < :ts",
                  {":ts": item["ts"]})

    def update_device(self, device_id, **fields):
        self._set("Devices", {"device_id": device_id}, fields)

    def put_telemetry(self, device_id, item, ttl_s):
        row = {**item, "device_id": device_id, "sk": telemetry_key(item),
               "expire_at": item["ts"] // 1000 + ttl_s}
        return self._put_new("Telemetry", row, "sk")

    def history(self, device_id, start, end, limit, cursor=None):
        args = {"KeyConditionExpression": "device_id = :d AND sk BETWEEN :a AND :b",
                "ExpressionAttributeValues": {":d": device_id, ":a": f"{start:013d}",
                                              ":b": f"{end + 1:013d}"},
                "Limit": limit}
        if cursor:
            args["ExclusiveStartKey"] = {"device_id": device_id, "sk": cursor}
        r = self.t["Telemetry"].query(**args)
        rows = [{k: v for k, v in i.items() if k not in ("sk", "device_id", "expire_at")}
                for i in _from_db(r["Items"])]
        return rows, r.get("LastEvaluatedKey", {}).get("sk")

    def put_command(self, item):
        return self._put_new("Commands", item, "command_id")

    def get_command(self, command_id):
        return self._get("Commands", command_id=command_id)

    def move_command(self, command_id, allowed_from, fields):
        states = {f":s{i}": s for i, s in enumerate(sorted(allowed_from))}
        i = list(fields).index("state")
        return self._set("Commands", {"command_id": command_id}, fields,
                         f"#{i} IN ({', '.join(states)})", states)

    def list_commands(self, device_id, since=0, limit=50):
        return self._by_index("Commands", "by_device", "device_id", device_id, limit, since)

    def put_image(self, item):
        self.t["Images"].put_item(Item=_to_db(item))

    def get_image(self, image_id):
        return self._get("Images", image_id=image_id)

    def update_image(self, image_id, **fields):
        self._set("Images", {"image_id": image_id}, fields)

    def list_images(self, device_id, limit=20):
        return self._by_index("Images", "by_device", "device_id", device_id, limit)

    def put_event(self, device_id, item, ttl_s):
        self.t["Events"].put_item(Item=_to_db({
            **item, "device_id": device_id, "sk": f"{item['ts']:013d}#{item['type']}",
            "expire_at": item["ts"] // 1000 + ttl_s}))
