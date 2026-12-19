"""stdio MCP server that relays to a LeaseGate gateway with SigV4 signing.

Point any stdio MCP client at `leasegate-bridge --gateway URL --run RUN`. The
bridge numbers tools/call requests 0, 1, 2, ... and tags them with the run id.
Restart a crashed agent with the same --run and the same call sequence, and
completed steps come back from the journal instead of running again.
"""
import argparse
import json
import sys

from .client import SignedClient, session_for


STEP_CONFLICT, UPSTREAM_UNKNOWN, RETRYABLE = -32003, -32004, -32006


def _held(resp):
    """True if the call's step is still unresolved (in flight, or outcome unknown). Re-sending the same call
    must land on the same step, where the gateway keeps refusing it, never on a fresh step where it would run."""
    err = (resp or {}).get("error") or {}
    reason = err.get("data", {}).get("reason") if isinstance(err.get("data"), dict) else None
    return err.get("code") == UPSTREAM_UNKNOWN or (err.get("code") == STEP_CONFLICT and reason in ("IN_FLIGHT", "UNKNOWN"))


def relay(lines, send, run, start_step=0, out=sys.stdout):
    """Relay stdin to the gateway. A step number is consumed only when the call settled, not on a transport
    error or a retryable refusal (nothing ran). A call whose step is unresolved is fenced: whenever the agent
    sends that same call again in this session, it goes to the same step, where the gateway keeps refusing it.
    A restarted agent that repeats its call sequence gets the same numbering."""
    step = start_step
    fenced = {}  # (tool, args) of an unresolved call -> its step
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}
            out.write(json.dumps(resp) + "\n")
            out.flush()
            continue
        is_call = isinstance(msg, dict) and msg.get("method") == "tools/call"
        if is_call:
            params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
            args = params.get("arguments")
            call = json.dumps([params.get("name"), {} if args is None else args], sort_keys=True)  # as the gateway sees it
            s = fenced.get(call, step)
            meta = params.get("_meta") if isinstance(params.get("_meta"), dict) else {}
            msg["params"] = {**params, "_meta": {**meta, "leasegate/run": run, "leasegate/step": s}}
        try:
            resp = send(msg)
        except Exception as e:  # transport failure: report it, keep serving, don't consume the step
            msg_id = msg.get("id") if isinstance(msg, dict) else None
            resp = {"jsonrpc": "2.0", "id": msg_id, "error": {"code": RETRYABLE, "message": f"gateway unreachable: {e}"}}
        else:
            if is_call and _held(resp):
                fenced[call] = s
                step += s == step  # this number is taken now; new calls get the next one
            elif is_call and (resp or {}).get("error", {}).get("code") != RETRYABLE:
                fenced.pop(call, None)  # settled (e.g. resolved by an operator and run, or replayed)
                step += s == step
        if resp is not None:
            out.write(json.dumps(resp) + "\n")
            out.flush()
    return step


def main(argv=None):
    p = argparse.ArgumentParser(prog="leasegate-bridge")
    p.add_argument("--gateway", required=True, help="https://<api>.execute-api.<region>.amazonaws.com/mcp")
    p.add_argument("--run", required=True, help="run id; reuse it to replay a crashed run")
    p.add_argument("--start-step", type=int, default=0)
    p.add_argument("--role-arn", help="assume this role first (agents are identified by role)")
    p.add_argument("--no-close", action="store_true", help="keep the run's lease open on exit")
    a = p.parse_args(argv)
    client = SignedClient(a.gateway)
    if a.role_arn:
        client.session = session_for(a.role_arn, client.region)
    relay(sys.stdin, client.send, a.run, a.start_step)
    # Clean EOF only: after a crash the lease stays open for the restarted agent (the reclaimer frees it otherwise).
    if not a.no_close:
        resp = client.send({"jsonrpc": "2.0", "id": "close", "method": "leasegate/closeRun", "params": {"run": a.run}})
        print(f"leasegate: closed run {a.run}: {resp}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
