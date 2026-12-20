"""Scripted demo agent: a 4-step "book a trip" workflow through LeaseGate.

Deployed stack:
  python demo/agent.py --url <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run trip-1 --crash-after 2
  python demo/agent.py --url <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run trip-1      # restart: steps 0-1 replay
  python demo/agent.py --url <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run loop-1 --loop
Local (no AWS account; crash + restart + loop in one process):
  python demo/agent.py --local

shortcut: the workflow is scripted, not LLM-driven, so the demo is repeatable; an LLM agent
uses the same path through leasegate-bridge.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

WORKFLOW = [
    ("search", {"q": "flights SEA -> JFK, Dec 20"}),
    ("add", {"a": 18900, "b": 2400}),
    ("charge_card", {"amount_cents": 2130}),
    ("echo", {"text": "Booked: SEA -> JFK, Dec 20, $21.30 hold"}),
]


def call(send, run, step, tool, args):
    return send({"jsonrpc": "2.0", "id": step, "method": "tools/call",
                 "params": {"name": tool, "arguments": args, "_meta": {"leasegate/run": run, "leasegate/step": step}}})


def show(step, tool, resp):
    if "error" in resp:
        print(f"  step {step} {tool:<12} BLOCKED  {resp['error']['code']} {resp['error']['message']}")
        return False
    res = resp["result"]
    how = "replayed" if res.get("_meta", {}).get("leasegate/replayed") else "executed"
    print(f"  step {step} {tool:<12} {how:<8} {res['content'][0]['text'].splitlines()[0]}")
    return True


def workflow(send, run, crash_after=None):
    print(f"run {run}")
    for step, (tool, args) in enumerate(WORKFLOW):
        if crash_after is not None and step == crash_after:
            print(f"  -- agent crashed before step {step} --")
            return False
        if not show(step, tool, call(send, run, step, tool, args)):
            return False
    print(f"  closeRun: {send({'jsonrpc': '2.0', 'id': 'c', 'method': 'leasegate/closeRun', 'params': {'run': run}})['result']}")
    return True


def loop(send, run):
    print(f"run {run} (agent stuck repeating one search)")
    for step in range(10):
        if not show(step, "search", call(send, run, step, "search", {"q": "flights SEA -> JFK, Dec 20"})):
            break
    send({"jsonrpc": "2.0", "id": "c", "method": "leasegate/closeRun", "params": {"run": run}})


def local_send():
    import boto3
    from moto import mock_aws

    from leasegate.local import LocalClient, create_table, local_gateway, role_arn
    from mock_mcp import handler as mock_mcp
    mock_aws().start()
    ddb = boto3.client("dynamodb", region_name="us-east-1")
    create_table(ddb, "demo")
    mock_mcp._ddb = ddb
    g = local_gateway(ddb, "demo")
    g.budget.create("demo", 5_000_000)
    return LocalClient(g, role_arn("LeaseGateDemoAgent")).send


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--local", action="store_true")
    p.add_argument("--url")
    p.add_argument("--role-arn")
    p.add_argument("--run", default="trip-1")
    p.add_argument("--crash-after", type=int)
    p.add_argument("--loop", action="store_true")
    a = p.parse_args()
    if a.local:
        import os
        for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
            os.environ.setdefault(k, v)
        send = local_send()
        workflow(send, "trip-1", crash_after=3)
        print("\nrestarting agent with the same run id\n")
        workflow(send, "trip-1")
        print()
        loop(send, "loop-1")
        return 0
    if not (a.url and a.role_arn):
        p.error("--url and --role-arn are required without --local")
    from leasegate.client import SignedClient, session_for
    client = SignedClient(a.url)
    client.session = session_for(a.role_arn, client.region)
    if a.loop:
        loop(client.send, a.run)
    else:
        workflow(client.send, a.run, a.crash_after)
    return 0


if __name__ == "__main__":
    sys.exit(main())
