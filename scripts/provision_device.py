import argparse
import sys
import urllib.request
from pathlib import Path

import boto3

CA_URL = "https://www.amazontrust.com/repository/AmazonRootCA1.pem"


def provision(iot, table, device_id, owner, stage, kind="shelf"):
    iot.create_thing(thingName=device_id)
    cert = iot.create_keys_and_certificate(setAsActive=True)
    iot.attach_policy(policyName=f"microfarm-{stage}-device", target=cert["certificateArn"])
    iot.attach_thing_principal(thingName=device_id, principal=cert["certificateArn"])
    table.put_item(Item={"device_id": device_id, "owner_id": owner, "type": kind,
                         "name": f"{kind} {device_id}"})
    return cert


if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit("Використання: python scripts/provision_device.py <device_id> <cognito sub> "
                 "[--stage dev] [--type shelf|camera]")
    p = argparse.ArgumentParser()
    p.add_argument("device_id")
    p.add_argument("owner")
    p.add_argument("--stage", default="dev")
    p.add_argument("--type", default="shelf", choices=["shelf", "camera"])
    a = p.parse_args()
    cert = provision(boto3.client("iot"),
                     boto3.resource("dynamodb").Table(f"microfarm-{a.stage}-Devices"),
                     a.device_id, a.owner, a.stage, a.type)
    out = Path("secrets") / a.device_id
    out.mkdir(parents=True, exist_ok=True)
    (out / "cert.pem").write_text(cert["certificatePem"])
    (out / "key.pem").write_text(cert["keyPair"]["PrivateKey"])
    (out / "ca.pem").write_bytes(urllib.request.urlopen(CA_URL, timeout=10).read())
    print("Файли для пристрою:", out)
    print("Endpoint:", boto3.client("iot").describe_endpoint(
        endpointType="iot:Data-ATS")["endpointAddress"])
