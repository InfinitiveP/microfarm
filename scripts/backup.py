import json
import sys
from decimal import Decimal


def dump(table, stream):
    count, args = 0, {}
    while True:
        page = table.scan(**args)
        for item in page["Items"]:
            stream.write(json.dumps(item, default=lambda d: int(d) if d == int(d) else float(d),
                                    sort_keys=True) + "\n")
            count += 1
        if "LastEvaluatedKey" not in page:
            return count
        args = {"ExclusiveStartKey": page["LastEvaluatedKey"]}


def load(table, stream):
    count = 0
    with table.batch_writer() as writer:
        for line in stream:
            writer.put_item(Item=json.loads(line, parse_float=Decimal))
            count += 1
    return count


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] not in ("dump", "load"):
        sys.exit("Використання: python scripts/backup.py dump|load <таблиця> <файл.jsonl>")
    import boto3
    action, name, path = sys.argv[1:4]
    target = boto3.resource("dynamodb").Table(name)
    with open(path, "w" if action == "dump" else "r", encoding="utf-8") as f:
        print({"dump": dump, "load": load}[action](target, f), "записів")
