import os

import boto3
import pytest
from moto import mock_aws

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")

from leasegate.local import create_table  # noqa: E402
from mock_mcp import handler as mock_mcp  # noqa: E402

TABLE = "leasegate-test"


class Clock:
    def __init__(self, t=1_000_000):
        self.t = t

    def __call__(self):
        return self.t


@pytest.fixture
def ddb():
    with mock_aws():
        mock_mcp._ddb = None  # don't reuse a client from another test's mock
        client = boto3.client("dynamodb")
        create_table(client, TABLE)
        yield client


@pytest.fixture
def clock():
    return Clock()


def lease_totals(ddb, tenant):
    """(Σ remaining, Σ spent) over a tenant's leases."""
    items = ddb.scan(TableName=TABLE, FilterExpression="sk = :l AND tenant = :t",
                     ExpressionAttributeValues={":l": {"S": "LEASE"}, ":t": {"S": tenant}})["Items"]
    return sum(int(i["remaining"]["N"]) for i in items), sum(int(i["spent"]["N"]) for i in items)
