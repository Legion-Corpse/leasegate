"""In-process stack for tests and local chaos runs: Gateway + mock MCP server on a DynamoDB client.

With moto the DynamoDB client is fake; point it at real DynamoDB and only the
transport to the tool server is simulated.
"""
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout

from mock_mcp import handler as mock_mcp

from .forward import UpstreamError
from .handler import Gateway, load_config


def create_table(ddb, name):
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}],
    )


class AtomicRequests:
    """moto isn't thread-safe, while DynamoDB is atomic per request. Lock each request so requests
    interleave the way they do against the real service. Wrap a moto client before using threads."""

    def __init__(self, client):
        self._client, self._lock = client, threading.Lock()

    def __getattr__(self, name):
        fn = getattr(self._client, name)
        if not callable(fn):
            return fn

        def locked(*a, **kw):
            with self._lock:
                return fn(*a, **kw)
        return locked


class InProcessForwarder:
    """Calls the mock server directly. A slow tool keeps running after the timeout, like a real lost response."""

    def __init__(self, timeout_s=3.0):
        self.timeout_s = timeout_s
        self.pool = ThreadPoolExecutor(max_workers=64)

    def send(self, target, message, idempotency_key=None):
        fut = self.pool.submit(mock_mcp.handler, message)
        try:
            return fut.result(timeout=self.timeout_s)
        except FutureTimeout as e:
            raise UpstreamError("timeout waiting for upstream") from e
        except Exception as e:
            raise UpstreamError(f"upstream function error: {e}") from e


class LocalClient:
    def __init__(self, gateway, caller_arn):
        self.gateway, self.caller_arn = gateway, caller_arn

    def send(self, msg):
        return self.gateway.handle(self.caller_arn, msg)


def local_gateway(ddb, table, cfg_overrides=None, timeout_s=None):
    os.environ["TABLE_NAME"] = table  # the mock server records side effects here
    cfg, policies = load_config()
    cfg = {**cfg, **(cfg_overrides or {})}
    return Gateway(ddb, table, cfg, policies, InProcessForwarder(timeout_s or cfg.get("forward_timeout_s", 3)))


def role_arn(role, account="123456789012"):
    """The caller ARN API Gateway reports for an assumed role."""
    return f"arn:aws:sts::{account}:assumed-role/{role}/session"
