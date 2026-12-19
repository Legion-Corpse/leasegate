"""Operator CLI: seed budgets, inspect runs, reconcile stuck steps, release leases."""
import argparse
import json
import os
import sys
import time

from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from .breaker import Breaker
from .budget import Budget
from .journal import RESULT_LIMIT_BYTES, STALE_AFTER_S, Journal


def show_run(ddb, table, run):
    items = ddb.query(TableName=table, KeyConditionExpression="pk = :pk",
                      ExpressionAttributeValues={":pk": {"S": f"RUN#{run}"}}, ConsistentRead=True)["Items"]
    for it in items:
        sk = it["sk"]["S"]
        flat = {k: next(iter(v.values())) for k, v in it.items() if k not in ("pk", "sk", "result")}
        print(f"{sk:<22} {json.dumps(flat, sort_keys=True)}")
    if not items:
        print(f"no items for run {run}")


def _outcome(path):
    """A stored outcome must look like what the gateway journals: {"result": ...} or {"error": {...}}."""
    def no_constants(name):
        raise SystemExit(f"{path}: {name} is not valid JSON")
    outcome = json.loads(Path(path).read_text(encoding="utf-8"), parse_constant=no_constants)
    code = outcome.get("error", {}).get("code") if isinstance(outcome, dict) and isinstance(outcome.get("error"), dict) else None
    if not (isinstance(outcome, dict) and len(outcome) == 1
            and ("result" in outcome or (isinstance(code, int) and not isinstance(code, bool)))):
        raise SystemExit(f'{path}: expected {{"result": ...}} or {{"error": {{"code": <int>, ...}}}}')
    if len(json.dumps(outcome).encode()) > RESULT_LIMIT_BYTES:  # measured as the journal stores it
        raise SystemExit(f"{path}: larger than {RESULT_LIMIT_BYTES} bytes once stored")
    return outcome


def resolve(ddb, table, run, step, ran, result_file=None, force=False, now=None):
    """Settle an IN_FLIGHT/UNKNOWN step after checking the tool side.
    ran: it completes, stays charged and never runs again. not ran: it's refunded and deleted in one
    transaction, so the agent's retry of that step runs the tool. Both apply only to the attempt read
    here; a young IN_FLIGHT step may still be running, so it needs --force."""
    journal = Journal(ddb, table)
    item = journal.get(run, step)
    if not item or item["state"]["S"] not in ("IN_FLIGHT", "UNKNOWN"):
        return f"step {step} of {run} is not IN_FLIGHT/UNKNOWN; nothing to resolve"
    age = (now or time.time()) - int(item.get("started_at", {}).get("N", "0"))
    if item["state"]["S"] == "IN_FLIGHT" and age < STALE_AFTER_S and not force:
        return (f"step {step} of {run} started {int(age)} s ago and may still be running; "
                f"wait {STALE_AFTER_S} s (or pass --force if you know it is dead)")
    attempt = item["attempt"]["S"]
    outcome = _outcome(result_file) if ran and result_file else None
    try:
        if ran:
            journal.resolve_ran(run, step, attempt, outcome)
            return f"step {step} of {run} marked COMPLETED; it will never run again"
        cost = int(item.get("cost", {}).get("N", "0"))
        undo = [journal.resolve_delete(run, step, attempt)]
        if "window" in item:  # the retry must not count against the loop breaker twice
            undo.append(Breaker.window_undo({"Update": {"TableName": table, "Key": {"pk": item["pk"], "sk": item["window"]}}}))
        if not Budget(ddb, table).refund(run, cost, undo):
            return f"step {step} of {run} changed while resolving; check it again"
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        return f"step {step} of {run} changed while resolving; check it again"
    return f"step {step} of {run} refunded ({cost} micros) and cleared; the agent's retry will run the tool"


def main(argv=None):
    p = argparse.ArgumentParser(prog="leasegate")
    p.add_argument("--table", default=os.environ.get("LEASEGATE_TABLE"), help="DynamoDB table (or LEASEGATE_TABLE)")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("seed-budget", help="create a tenant budget (no-op if it exists)")
    s.add_argument("--tenant", required=True)
    s.add_argument("--cap-usd", type=float, required=True)
    s = sub.add_parser("budget", help="show a tenant's available budget")
    s.add_argument("--tenant", required=True)
    s = sub.add_parser("adjust-budget", help="raise or lower a tenant's cap (cap and available move together)")
    s.add_argument("--tenant", required=True)
    s.add_argument("--delta-usd", type=float, required=True)
    s = sub.add_parser("show-run")
    s.add_argument("run")
    s = sub.add_parser("resolve", help="settle an IN_FLIGHT/UNKNOWN step after checking the tool side")
    s.add_argument("run", help="<tenant>/<run>")
    s.add_argument("step", type=int)
    g = s.add_mutually_exclusive_group(required=True)
    g.add_argument("--ran", action="store_true", help="the call ran: complete it, never run it again")
    g.add_argument("--not-ran", action="store_true", help="the call did not run: refund and let a retry run it")
    s.add_argument("--result-file", help='with --ran: {"result": ...} or {"error": {...}} to store for replays')
    s.add_argument("--force", action="store_true", help="resolve an IN_FLIGHT step younger than the stale cutoff")
    s = sub.add_parser("release", help="return a run's unspent lease to its tenant")
    s.add_argument("run")
    a = p.parse_args(argv)
    if not a.table:
        p.error("--table or LEASEGATE_TABLE is required")

    ddb = boto3.client("dynamodb")
    budget = Budget(ddb, a.table)
    if a.cmd == "seed-budget":
        budget.create(a.tenant, round(a.cap_usd * 1_000_000))
        print(f"{a.tenant}: available {budget.available(a.tenant)} micros")
    elif a.cmd == "budget":
        print(f"{a.tenant}: available {budget.available(a.tenant)} micros")
    elif a.cmd == "adjust-budget":
        budget.adjust(a.tenant, round(a.delta_usd * 1_000_000))
        print(f"{a.tenant}: available {budget.available(a.tenant)} micros")
    elif a.cmd == "show-run":
        show_run(ddb, a.table, a.run)
    elif a.cmd == "resolve":
        print(resolve(ddb, a.table, a.run, a.step, a.ran, a.result_file, a.force))
    elif a.cmd == "release":
        print(f"returned {budget.release(a.run)} micros")
    return 0


if __name__ == "__main__":
    sys.exit(main())
