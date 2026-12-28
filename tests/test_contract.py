import re
import sys
from pathlib import Path

import boto3
import yaml
from moto import mock_aws
from openapi_spec_validator import validate

from microfarm import handlers, repo

ROOT = Path(__file__).resolve().parent.parent


class Loader(yaml.SafeLoader):
    pass


Loader.add_multi_constructor("!", lambda ld, suffix, node: (
    ld.construct_scalar(node) if isinstance(node, yaml.ScalarNode)
    else ld.construct_sequence(node, True) if isinstance(node, yaml.SequenceNode)
    else ld.construct_mapping(node, True)))
SPEC = yaml.safe_load((ROOT / "docs/openapi.yaml").read_text(encoding="utf-8"))
INFRA = yaml.load((ROOT / "infra/template.yaml").read_text(encoding="utf-8"), Loader)
RES = INFRA["Resources"]


def test_openapi_is_valid_and_matches_routes():
    validate(SPEC)
    described = {(m.upper(), p) for p, ops in SPEC["paths"].items()
                 for m in ops if m in ("get", "post")}
    coded = {(m, re.sub(r"\(\?P<id>[^)]*\)", "{id}", rx.pattern.strip("^$")))
             for m, rx, _ in handlers.ROUTES}
    assert described == coded


def test_tables_and_indexes_exist_in_template():
    tables = {r["Properties"]["TableName"].split("-")[-1]: r["Properties"]
              for r in RES.values() if r["Type"] == "AWS::DynamoDB::Table"}
    assert set(tables) == {"Devices", "Telemetry", "Commands", "Images", "Events"}
    indexes = {i["IndexName"] for t in tables.values()
               for i in t.get("GlobalSecondaryIndexes", [])}
    assert indexes == {"by_owner", "by_device"}
    for name in ("Telemetry", "Events"):
        assert tables[name]["TimeToLiveSpecification"]["AttributeName"] == "expire_at"
    assert repo.telemetry_key({"ts": 5, "id": "a-1"}) == "0000000000005#a-1"


def test_rules_cover_every_device_topic():
    sql = [r["Properties"]["TopicRulePayload"]["Sql"] for r in RES.values()
           if r["Type"] == "AWS::IoT::TopicRule"]
    topics = {re.search(r"microfarm/\+/([\w/]+)'", s).group(1) for s in sql}
    assert topics == {"telemetry", "status", "alerts", "command/ack", "image/status"}
    assert all("topic(2) AS device_id" in s for s in sql)


def test_no_wildcard_permissions():
    for name, r in RES.items():
        for policy in r.get("Properties", {}).get("Policies", []) or []:
            if not isinstance(policy, dict):
                continue
            doc = policy.get("PolicyDocument", policy)
            for st in doc.get("Statement", []):
                acts = st["Action"] if isinstance(st["Action"], list) else [st["Action"]]
                assert not any(a.endswith("*") for a in acts), name
                assert st["Resource"] != "*", name


@mock_aws
def test_provision_device(monkeypatch):
    for k, v in (("AWS_ACCESS_KEY_ID", "t"), ("AWS_SECRET_ACCESS_KEY", "t"),
                 ("AWS_DEFAULT_REGION", "eu-central-1")):
        monkeypatch.setenv(k, v)
    sys.path.insert(0, str(ROOT / "scripts"))
    from provision_device import provision
    iot, ddb = boto3.client("iot"), boto3.resource("dynamodb")
    iot.create_policy(policyName="microfarm-dev-device", policyDocument="{}")
    table = ddb.create_table(
        TableName="microfarm-dev-Devices", BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "device_id", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "device_id", "KeyType": "HASH"}])
    cert = provision(iot, table, "shelf-007", "alice", "dev")
    assert iot.list_thing_principals(thingName="shelf-007")["principals"] == [
        cert["certificateArn"]]
    assert table.get_item(Key={"device_id": "shelf-007"})["Item"]["owner_id"] == "alice"
