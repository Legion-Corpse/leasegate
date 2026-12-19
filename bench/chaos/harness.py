"""Chaos harness: inject faults, then check the invariants against the table.

  Local (in-process gateway, moto DynamoDB; no AWS account needed):
    python bench/chaos/harness.py --local
  Same scenarios against a naive gateway (bench/chaos/naive.py), for comparison:
    python bench/chaos/harness.py --local --naive
  Deployed stack (run `leasegate seed-budget --tenant bench --cap-usd 20` first):
    python bench/chaos/harness.py --url <ApiUrl> --role-arn <LeaseGateBenchAgentArn> --table <TableName>

Writes bench/results/chaos-<mode>-<timestamp>.json. Local results prove the logic;
only the deployed run says anything about real DynamoDB behaviour.
"""
import argparse
import json
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from leasegate import handler as gw  # noqa: E402

TENANT = "bench"


class Env:
    """What every scenario needs: a client for the bench agent and read access to the table."""

    def __init__(self, send, ddb, table, slow_ms, run_prefix, max_inflight=None, naive=False):
        self.ddb, self.table, self.slow_ms, self.prefix, self.naive = ddb, table, slow_ms, run_prefix, naive
        # Cap concurrent requests (each uses 2 Lambdas) so account concurrency limits aren't what we test.
        gate = threading.BoundedSemaphore(max_inflight) if max_inflight else None

        def gated(msg):
            if gate is None:
                return send(msg)
            with gate:
                return send(msg)
        self.send = gated

    def call(self, tool, args, run, step, msg_id=1):
        return self.send({"jsonrpc": "2.0", "id": msg_id, "method": "tools/call",
                          "params": {"name": tool, "arguments": args,
                                     "_meta": {"leasegate/run": run, "leasegate/step": step}}})

    def run_id(self, name, i):
        return f"{self.prefix}-{name}-{i}"

    def close(self, run):
        return self.send({"jsonrpc": "2.0", "id": "close", "method": "leasegate/closeRun", "params": {"run": run}})

    def side_effects(self, run, step):
        item = self.ddb.get_item(TableName=self.table, Key={"pk": {"S": "MOCKFX"},
                                                            "sk": {"S": f"{TENANT}/{run}#{step:06d}"}}).get("Item")
        return int(item["calls"]["N"]) if item else 0

    def step_state(self, run, step):
        item = self.ddb.get_item(TableName=self.table, Key={"pk": {"S": f"RUN#{TENANT}/{run}"}, "sk": {"S": f"STEP#{step:06d}"}},
                                 ConsistentRead=True).get("Item")
        return item["state"]["S"] if item else None

    def invariant(self):
        budget = self.ddb.get_item(TableName=self.table, Key={"pk": {"S": f"TENANT#{TENANT}"}, "sk": {"S": "BUDGET"}},
                                   ConsistentRead=True)["Item"]
        remaining = spent = 0
        for page in self.ddb.get_paginator("scan").paginate(
                TableName=self.table, FilterExpression="sk = :l AND tenant = :t",
                ExpressionAttributeValues={":l": {"S": "LEASE"}, ":t": {"S": TENANT}}, ConsistentRead=True):
            for it in page["Items"]:
                remaining += int(it["remaining"]["N"])
                spent += int(it["spent"]["N"])
        cap, available = int(budget["cap"]["N"]), int(budget["available"]["N"])
        return {"cap": cap, "available": available, "lease_remaining": remaining, "spent": spent,
                "holds": cap == available + remaining + spent and available >= 0 and spent <= cap}


def word(n):
    """n -> a, b, ..., z, aa, ab, ... so that distinct traffic has distinct words. The loop breaker's shape
    signature ignores case, punctuation, word order and filler words, and drops retry counters ("attempt 3",
    "try #4") and timestamps (other numbers are kept): calls meant to be distinct should differ in words."""
    s, n = "", n + 1
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(97 + r) + s
    return s


def parallel(fn, items, workers=16):
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(fn, items))


def code(resp):
    return (resp or {}).get("error", {}).get("code")


# --- scenarios: each returns (passed, details) ---

def duplicate_retries(env, n):
    """Every call sent 3x at once. Exactly one execution per step, and every step ends COMPLETED (not left
    UNKNOWN for an operator because the duplicates' transactions got in the way of the journal write)."""
    def one(i):
        run = env.run_id("dup", i)
        for step in range(3):
            parallel(lambda _: env.call("charge_card", {"amount_cents": 100 + step}, run, step), range(3), workers=3)
        env.close(run)
        return [(env.side_effects(run, s), env.step_state(run, s)) for s in range(3)]
    rows = [r for row in parallel(one, range(n)) for r in row]
    counts, unknown = [c for c, _ in rows], sum(state == "UNKNOWN" for _, state in rows)
    return all(c == 1 for c in counts) and unknown == 0, {
        "steps": len(counts), "executions": sum(counts), "steps_run_more_than_once": sum(c > 1 for c in counts),
        "left_unknown": unknown}


def kill_midrun(env, n):
    """Agent dies at a random step and restarts from step 0. Earlier steps replay; nothing runs twice."""
    rng = random.Random(7)

    def one(i):
        run, crash_at = env.run_id("kill", i), rng.randint(1, 4)
        for step in range(crash_at):
            env.call("charge_card", {"amount_cents": 500 + step}, run, step)
        replayed = 0
        for step in range(5):  # restart
            r = env.call("charge_card", {"amount_cents": 500 + step}, run, step)
            replayed += bool(r.get("result", {}).get("_meta", {}).get("leasegate/replayed"))
        env.close(run)
        return replayed == crash_at, [env.side_effects(run, s) for s in range(5)]
    rows = parallel(one, range(n))
    counts = [c for _, row in rows for c in row]
    ok = all(r for r, _ in rows) and all(c == 1 for c in counts)
    return ok, {"runs": n, "duplicate_side_effects": sum(c - 1 for c in counts if c > 1),
                "replay_mismatches": sum(not r for r, _ in rows)}


def upstream_timeout(env, n):
    """1 call in 20 outlives the forward timeout. Those must be UNKNOWN and refuse a blind retry."""
    def one(i):
        run, slow = env.run_id("timeout", i), i % 20 == 0
        args = {"text": "x", "ms": env.slow_ms if slow else 1}
        first = env.call("slow_echo", args, run, 0)
        env.close(run)
        if not slow:
            return "ok" if "result" in first else "unexpected"
        retry = env.call("slow_echo", args, run, 0)
        if env.naive:  # no UNKNOWN state to check: keep what the agent was told, first call and retry
            return f"first: {first.get('error', {}).get('message')} | retry: {retry.get('error', {}).get('message')}"
        good = (code(first) == gw.UPSTREAM_UNKNOWN and retry.get("error", {}).get("data", {}).get("reason") == "UNKNOWN"
                and env.step_state(run, 0) == "UNKNOWN")
        return "unknown_held" if good else "unexpected"
    out = parallel(one, range(n))
    if env.naive:
        slow = [o for o in out if o.startswith("first:")]
        return False, {"calls": n, "timed_out": len(slow), "unknown_surfaced": 0, "blind_retry_refused": 0,
                       "agent_saw": {o: slow.count(o) for o in set(slow)}, "unexpected": out.count("unexpected")}
    return "unexpected" not in out, {"calls": n, "timed_out_and_held": out.count("unknown_held"),
                                     "unexpected": out.count("unexpected")}


def budget_race(env, n):
    """Many runs draw chunks at once. The cap must hold whatever is refused."""
    def one(i):
        run = env.run_id("race", i)
        codes = [code(env.call("search", {"q": f"{word(i)} {word(s)}"}, run, s)) for s in range(10)]
        env.close(run)
        return codes
    codes = [c for row in parallel(one, range(n), workers=32) for c in row]
    inv = env.invariant()
    return inv["holds"], {"calls": len(codes), "refused_budget": codes.count(gw.BUDGET_EXHAUSTED), "invariant": inv}


def release_race(env, n):
    """closeRun races in-flight charges on the same run."""
    def one(i):
        run = env.run_id("release", i)
        env.call("echo", {"text": "seed"}, run, 0)
        calls = [lambda s=s: env.call("echo", {"text": word(s)}, run, s) for s in range(1, 6)]
        close = lambda: env.send({"jsonrpc": "2.0", "id": 1, "method": "leasegate/closeRun", "params": {"run": run}})  # noqa: E731
        parallel(lambda f: f(), calls + [close], workers=6)
    parallel(one, range(n))
    inv = env.invariant()
    return inv["holds"], {"runs": n, "invariant": inv}


def args_mismatch(env, n):
    """A non-deterministic agent re-sends a step with different args. Refused, tool not called."""
    def one(i):
        run = env.run_id("mismatch", i)
        env.call("charge_card", {"amount_cents": 100}, run, 0)
        r = env.call("charge_card", {"amount_cents": 999}, run, 0)
        env.close(run)
        return r.get("error", {}).get("data", {}).get("reason") == "ARGS_MISMATCH" and env.side_effects(run, 0) == 1
    out = parallel(one, range(n))
    return all(out), {"runs": n, "refused": sum(out)}


def runaway_loops(env, n, max_repeats=5):
    """Agents that repeat one call forever. Each must be stopped: on call max_repeats+1, or by call
    2*max_repeats+1 if the run straddles a fixed-window boundary."""
    def one(i):
        run = env.run_id("loop", i)
        for step in range(50):
            if code(env.call("search", {"q": "the same query"}, run, step)) == gw.LOOP_DETECTED:
                env.close(run)
                return step + 1
        env.close(run)
        return None
    stopped_at = parallel(one, range(n))
    contained = sum(s is not None and s <= 2 * max_repeats + 1 for s in stopped_at)
    return contained == n, {"agents": n, "contained": contained,
                            "stopped_at_call": {str(k): stopped_at.count(k) for k in sorted(set(stopped_at), key=str)}}


def naive_view(name, ok, details, env):
    """NaiveGateway has no leases, so lease invariants become spend numbers (spent = cap - available; its
    decrement is atomic). Pass conditions that can't apply to it become "n/a"."""
    if "invariant" in details:
        b = env.ddb.get_item(TableName=env.table, Key={"pk": {"S": f"TENANT#{TENANT}"}, "sk": {"S": "BUDGET"}},
                             ConsistentRead=True)["Item"]
        cap, available = int(b["cap"]["N"]), int(b["available"]["N"])
        details = {**{k: v for k, v in details.items() if k != "invariant"},
                   "cap": cap, "available": available, "spent": cap - available, "over_cap_micros": max(0, -available)}
        ok = available >= 0 if name == "budget_race" else "n/a"
    if name == "runaway_loops":  # each agent stops itself after 50 calls; None means the gateway never did
        details["stopped_at_call"] = {("50+" if k == "None" else k): v for k, v in details["stopped_at_call"].items()}
    return ok, details


SCENARIOS = [duplicate_retries, kill_midrun, upstream_timeout, args_mismatch, runaway_loops, release_race, budget_race]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--local", action="store_true")
    p.add_argument("--url")
    p.add_argument("--role-arn")
    p.add_argument("--table")
    p.add_argument("--runs", type=int, default=50, help="runs per scenario")
    p.add_argument("--naive", action="store_true", help="local mode: run against bench/chaos/naive.py instead")
    p.add_argument("--local-cap-usd", type=float, default=50.0, help="bench tenant cap in local mode")
    p.add_argument("--only", nargs="*", help="scenario names to run (default: all)")
    p.add_argument("--max-inflight", type=int, default=3,
                   help="deployed mode: max concurrent requests (new accounts allow 10 Lambda executions; each call uses 2)")
    a = p.parse_args()
    if a.naive and not a.local:
        p.error("--naive needs --local")

    with ExitStack() as stack:
        if a.local:
            from moto import mock_aws

            from leasegate.local import AtomicRequests, LocalClient, create_table, local_gateway, role_arn
            from mock_mcp import handler as mock_mcp
            stack.enter_context(mock_aws())
            ddb = AtomicRequests(boto3.client("dynamodb", region_name="us-east-1"))
            create_table(ddb, "chaos")
            mock_mcp._ddb = ddb
            g = local_gateway(ddb, "chaos", timeout_s=5)  # generous: 90 threads share moto's one lock, and a slow fast call must not look lost
            g.budget.create(TENANT, round(a.local_cap_usd * 1_000_000))
            mode = "local-moto"
            if a.naive:
                from naive import NaiveGateway
                g, mode = NaiveGateway(ddb, "chaos", g.cfg, g.policy.policies, g.forwarder), "local-naive"
            env = Env(LocalClient(g, role_arn("LeaseGateBenchAgent")).send, ddb, "chaos", 8000, "local", naive=a.naive)
        else:
            if not (a.url and a.role_arn and a.table):
                p.error("--url, --role-arn and --table are required without --local")
            from leasegate.client import SignedClient, session_for
            client = SignedClient(a.url)
            client.session = session_for(a.role_arn, client.region)
            # Calls go out as the bench agent; checks read the table with your own (operator) credentials.
            env = Env(client.send, boto3.client("dynamodb", region_name=client.region), a.table, 5000,
                      f"c{int(time.time())}", max_inflight=a.max_inflight)
            mode = "aws"

        results, all_ok = {}, True
        for scenario in [s for s in SCENARIOS if not a.only or s.__name__ in a.only]:
            t = time.perf_counter()
            ok, details = scenario(env, a.runs)
            if a.naive:
                ok, details = naive_view(scenario.__name__, ok, details, env)
            results[scenario.__name__] = {"passed": ok, "seconds": round(time.perf_counter() - t, 2), **details}
            all_ok &= ok is not False
            print(f"{'N/A ' if ok == 'n/a' else 'PASS' if ok else 'FAIL'}  {scenario.__name__:<18} {json.dumps(details)}")

    out = ROOT / "bench" / "results" / f"chaos-{mode}-{time.strftime('%Y%m%dT%H%M%S')}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"mode": mode, "runs_per_scenario": a.runs, "passed": all_ok, "scenarios": results}, indent=2))
    print(f"\n{'ALL PASSED' if all_ok else 'FAILURES'}  ->  {out.relative_to(ROOT)}")
    return 0 if all_ok or a.naive else 1  # the naive baseline is expected to fail


if __name__ == "__main__":
    threading.stack_size(1 << 20)
    sys.exit(main())
