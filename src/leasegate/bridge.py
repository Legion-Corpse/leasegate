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


BUDGET_EXHAUSTED, STEP_CONFLICT, UPSTREAM_UNKNOWN, LOOP_DETECTED, RETRYABLE, UPSTREAM_REFUSED, RATE_LIMITED = (
    -32002, -32003, -32004, -32005, -32006, -32008, -32009)
# Refusals the gateway only gives after finding nothing of this call at the step (it checks the step first).
_NOT_AT_STEP = {BUDGET_EXHAUSTED, LOOP_DETECTED, UPSTREAM_REFUSED, RATE_LIMITED}


def _held(resp):
    """True if the call's step is still unresolved (in flight, or outcome unknown). Re-sending the same call
    must land on the same step, where the gateway keeps refusing it, never on a fresh step where it would run."""
    err = (resp or {}).get("error") or {}
    data = err.get("data") if isinstance(err.get("data"), dict) else {}
    if not data.get("leasegate/gateway"):
        return False  # a tool's own error with the same code is a recorded outcome
    return err.get("code") == UPSTREAM_UNKNOWN or (err.get("code") == STEP_CONFLICT and data.get("reason") in ("IN_FLIGHT", "UNKNOWN"))


def relay(lines, send, run, start_step=0, out=sys.stdout, fenced=None):
    """Relay stdin to the gateway.

    A step number is used up only when the gateway journaled something at it: a result, an unresolved
    claim, or another call's entry (ARGS_MISMATCH). Refusals that write nothing (policy, budget, loop,
    rate limit, retryable, invalid) leave it free.

    A call whose outcome isn't known is fenced: an unresolved step (-32004, or -32003 IN_FLIGHT/UNKNOWN),
    or a transport failure, where the gateway may have run it and the answer was lost. Whenever the agent
    sends that same call again in this session it goes to the same step, where it either replays or keeps
    being refused; it never lands on a fresh step where it would run a second time. A recorded outcome
    lifts the fence. A refusal that proves the call isn't journaled at its step (budget, loop, rate limit,
    refused upstream) keeps it pinned there, because its number is already used up and the call must run there
    for a restarted agent to number the same way, but its outcome is no longer unknown, so the run can
    still be closed. A restarted agent that repeats its call sequence gets the same numbering."""
    step = start_step
    fenced = {} if fenced is None else fenced  # (tool, args) of a call whose outcome isn't known -> its step
    pinned = {}  # (tool, args) known not to be journaled at its reserved step -> that step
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
            s = fenced.get(call, pinned.get(call, step))
            meta = params.get("_meta") if isinstance(params.get("_meta"), dict) else {}
            msg["params"] = {**params, "_meta": {**meta, "leasegate/run": run, "leasegate/step": s}}
        try:
            resp = send(msg)
            lost = False
        except Exception as e:  # transport failure: keep serving; the call may or may not have run
            msg_id = msg.get("id") if isinstance(msg, dict) else None
            resp = {"jsonrpc": "2.0", "id": msg_id, "error": {
                "code": RETRYABLE, "message": f"gateway unreachable ({type(e).__name__}); resend the same call"}}
            lost = True
        if is_call:
            r = resp if isinstance(resp, dict) else {}
            err = r.get("error") if isinstance(r.get("error"), dict) else {}
            data = err.get("data") if isinstance(err.get("data"), dict) else {}
            mismatch = err.get("code") == STEP_CONFLICT and data.get("reason") == "ARGS_MISMATCH"
            if lost or _held(r):
                fenced[call] = s
                pinned.pop(call, None)
                step += s == step  # this number may be taken; new calls get the next one
            elif "result" in r or (err and not data.get("leasegate/gateway")):
                fenced.pop(call, None)  # ran or replayed (a tool's own error is its recorded outcome): settled
                pinned.pop(call, None)
                step += s == step
            elif mismatch:
                fenced.pop(call, None)  # another call owns this step (a restarted agent that diverged)
                pinned.pop(call, None)
                step += s == step
            elif err.get("code") in _NOT_AT_STEP and call in fenced:
                pinned[call] = fenced.pop(call)  # not journaled at its step: no longer unknown, still reserved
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
    fenced = {}
    relay(sys.stdin, client.send, a.run, a.start_step, fenced=fenced)
    # Clean EOF only: after a crash the lease stays open for the restarted agent (the reclaimer frees it otherwise).
    if fenced:
        print(f"leasegate: run {a.run} left open: {len(fenced)} call(s) with unknown outcome; "
              f"resolve them, then restart with the same run id", file=sys.stderr)
    elif not a.no_close:
        resp = client.send({"jsonrpc": "2.0", "id": "close", "method": "leasegate/closeRun", "params": {"run": a.run}})
        print(f"leasegate: closed run {a.run}: {resp}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
