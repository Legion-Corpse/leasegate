"""Upstream transports. Targets are "lambda:<function name>" or an https:// MCP endpoint.

Neither transport retries: a retry after a timeout could run a side effect twice,
and the journal's UNKNOWN state is the place to handle that ambiguity.
"""
import json
import os
import socket
import urllib.error
import urllib.request

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ConnectTimeoutError, EndpointConnectionError


class UpstreamError(Exception):
    """The call may or may not have run."""


class UpstreamNotExecuted(UpstreamError):
    """The call certainly did not run (throttled, refused, missing). Safe to refund and retry."""


# Lambda Invoke errors raised before the function code runs.
_NOT_RUN_CODES = {"TooManyRequestsException", "ResourceNotFoundException", "AccessDeniedException",
                  "ResourceNotReadyException", "EC2ThrottledException", "InvalidParameterValueException"}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect would turn the POST into a GET and send the idempotency key to another host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise UpstreamError(f"upstream redirected ({code}) to {newurl}; refusing to follow")


_opener = urllib.request.build_opener(_NoRedirect)
MAX_RESPONSE_BYTES = 1_000_000


class Forwarder:
    def __init__(self, timeout_s=5.0, lambda_client=None):
        self.timeout_s = timeout_s
        self._lambda = lambda_client

    def _lambda_client(self):
        if self._lambda is None:
            self._lambda = boto3.client("lambda", config=Config(
                read_timeout=self.timeout_s, connect_timeout=2, retries={"total_max_attempts": 1}))
        return self._lambda

    def send(self, target, message, idempotency_key=None):
        """Send one JSON-RPC message. Returns the parsed response, or None for notifications."""
        target = os.path.expandvars(target)
        if not target.startswith(("lambda:", "https://")):
            raise UpstreamNotExecuted(f"unsupported target {target!r}")
        try:
            if target.startswith("lambda:"):
                return self._invoke(target[len("lambda:"):], message)
            return self._post(target, message, idempotency_key)
        except UpstreamError:
            raise
        except (EndpointConnectionError, ConnectTimeoutError) as e:  # never connected, so never sent
            raise UpstreamNotExecuted(f"{type(e).__name__}: {e}") from e
        except ClientError as e:
            cls = UpstreamNotExecuted if e.response["Error"]["Code"] in _NOT_RUN_CODES else UpstreamError
            raise cls(f"{e.response['Error']['Code']}: {e}") from e
        except urllib.error.HTTPError as e:
            raise (UpstreamNotExecuted if e.code == 429 else UpstreamError)(f"HTTP {e.code}") from e
        except urllib.error.URLError as e:
            refused = isinstance(e.reason, (ConnectionRefusedError, socket.gaierror))
            raise (UpstreamNotExecuted if refused else UpstreamError)(f"URLError: {e.reason}") from e
        except Exception as e:  # timeouts, connection resets, bad JSON
            raise UpstreamError(f"{type(e).__name__}: {e}") from e

    def _invoke(self, function_name, message):
        resp = self._lambda_client().invoke(FunctionName=function_name, Payload=json.dumps(message).encode())
        payload = resp["Payload"].read()
        if resp.get("FunctionError"):
            raise UpstreamError(f"upstream function error: {payload[:500]!r}")
        return json.loads(payload) if payload and payload != b"null" else None

    def _post(self, url, message, idempotency_key):
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        req = urllib.request.Request(url, data=json.dumps(message).encode(), headers=headers, method="POST")
        with _opener.open(req, timeout=self.timeout_s) as r:
            if r.headers.get_content_type() == "text/event-stream":
                # shortcut: SSE responses not proxied; add a stream reader if a target server needs it.
                raise UpstreamError("upstream answered with SSE, which LeaseGate does not proxy yet")
            body = r.read(MAX_RESPONSE_BYTES + 1)
        if len(body) > MAX_RESPONSE_BYTES:
            raise UpstreamError(f"upstream response over {MAX_RESPONSE_BYTES} bytes")
        return json.loads(body) if body else None
