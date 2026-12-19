"""Clients for talking to a gateway: SigV4-signed HTTP for a deployed stack, in-process for local runs."""
import json
import re

import boto3
import urllib3  # ships with botocore
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import RefreshableCredentials
from botocore.session import get_session


def session_for(role_arn=None, region=None):
    """Current credentials, or a role assumed from them (agents are mapped by role name).
    Assumed-role credentials refresh themselves, so long-running agents outlive the 1-hour session."""
    base = boto3.Session(region_name=region)
    if not role_arn:
        return base
    sts = base.client("sts")

    def fetch():
        c = sts.assume_role(RoleArn=role_arn, RoleSessionName="leasegate-agent")["Credentials"]
        return {"access_key": c["AccessKeyId"], "secret_key": c["SecretAccessKey"],
                "token": c["SessionToken"], "expiry_time": c["Expiration"].isoformat()}

    core = get_session()
    # shortcut: sets botocore's private _credentials (stable for years, but private); swap for a credential
    # provider if a botocore release breaks it.
    core._credentials = RefreshableCredentials.create_from_metadata(fetch(), fetch, "assume-role")
    return boto3.Session(botocore_session=core, region_name=region)


class SignedClient:
    def __init__(self, url, session=None, timeout_s=30):  # API Gateway's integration limit; above the Lambda's 20 s
        m = re.match(r"https://[^.]+\.execute-api\.([a-z0-9-]+)\.amazonaws\.com", url)
        if not m:
            raise ValueError(f"not an API Gateway URL: {url}")
        self.url, self.region, self.timeout_s = url, m.group(1), timeout_s
        self.session = session or boto3.Session(region_name=self.region)
        # Keep-alive pool: a fresh TCP + TLS handshake per call dominated client latency (and its tail).
        self._http = urllib3.PoolManager(maxsize=16, retries=False, timeout=timeout_s)

    def send(self, msg):
        body = json.dumps(msg)
        req = AWSRequest(method="POST", url=self.url, data=body, headers={"Content-Type": "application/json"})
        SigV4Auth(self.session.get_credentials().get_frozen_credentials(), "execute-api", self.region).add_auth(req)
        r = self._http.request("POST", self.url, body=body.encode(), headers=dict(req.headers.items()))
        if r.status >= 400:
            raise RuntimeError(f"HTTP {r.status}: {r.data[:300]!r}")
        return json.loads(r.data) if r.data else None
