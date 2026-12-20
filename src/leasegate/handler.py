"""Gateway Lambda: API Gateway HTTP API (payload v2, IAM auth) -> checks -> upstream MCP server."""
import base64
import json
import logging
import os
import time
import uuid
from pathlib import Path

import boto3
from botocore.config import Config

from .breaker import Breaker, LoopDetected, RateLimited
from .budget import Budget, BudgetExhausted, Contention, PreconditionFailed
from .forward import Forwarder, UpstreamError, UpstreamNotExecuted
from .journal import Journal, StepConflict
from .policy import Policy
from .similarity import exact_signature, shape_signature

log = logging.getLogger()
log.setLevel(logging.INFO)

CONFIG_DIR = Path(__file__).parent / "config"

POLICY_DENIED = -32001
BUDGET_EXHAUSTED = -32002
STEP_CONFLICT = -32003
UPSTREAM_UNKNOWN = -32004
LOOP_DETECTED = -32005
RETRYABLE = -32006  # nothing ran and nothing was charged; safe to retry the same step
UPSTREAM_REFUSED = -32008  # nothing ran and nothing was charged; the tool refused it, so don't retry
RATE_LIMITED = -32009  # nothing ran and nothing was charged; retry the same step after data.retry_after_s
METHOD_NOT_ALLOWED = -32601
INVALID_PARAMS = -32602
INVALID_REQUEST = -32600
INTERNAL_ERROR = -32603

MAX_RUN_LEN = 256        # keeps keys far below DynamoDB's 2 KB partition-key limit
MAX_STEP = 999_999       # STEP#%06d sorts correctly up to here
MAX_REQUEST_BYTES = 1_000_000  # same bound as an upstream response
FORWARD_CONNECT_S = 2    # forward.py connect timeout
DDB_CONNECT_S, DDB_READ_S, DDB_ATTEMPTS = 1, 2, 3
JOURNAL_WRITE_S = DDB_ATTEMPTS * (DDB_CONNECT_S + DDB_READ_S) + 1  # all SDK attempts plus backoff (and conflict retries)
FUNCTION_TIMEOUT_S = 20  # infra/stack.py sets the gateway Lambda's timeout from this

# Everything else (resources/*, prompts/*, sampling/*, ...) is refused: it would bypass policy and budget.
PASSTHROUGH = {"initialize", "ping", "tools/list"}
FORWARDED_META = ("progressToken",)  # MCP metadata a tool server may use; never business values
NOTIFICATIONS = {"notifications/initialized", "notifications/cancelled"}


def load_config(config_dir=CONFIG_DIR):
    cfg = json.loads((config_dir / "gateway.json").read_text())
    def positive_int(v):
        return isinstance(v, int) and not isinstance(v, bool) and v >= 1
    rl = cfg.get("rate_limit")
    if not (isinstance(rl, dict) and positive_int(rl.get("max_calls")) and positive_int(rl.get("window_s"))):
        raise ValueError("rate_limit needs positive integer max_calls and window_s")
    for a in cfg["agents"].values():
        # Keys are RUN#<tenant>/<run>: a "/" in a tenant would let two tenants' keys collide.
        if "/" in a["tenant"]:
            raise ValueError(f"tenant {a['tenant']!r} must not contain '/'")
        if "max_calls" in a and not positive_int(a["max_calls"]):
            raise ValueError(f"agent {a['name']!r}: max_calls must be a positive integer")
    # Fail at cold start, not after a call was claimed and charged.
    for name, t in cfg["tools"].items():
        if t.get("server") not in cfg["servers"]:
            raise ValueError(f"tool {name!r} names unknown server {t.get('server')!r}")
        if not isinstance(t.get("cost_micros"), int) or isinstance(t["cost_micros"], bool) or t["cost_micros"] < 0:
            raise ValueError(f"tool {name!r} needs a non-negative integer cost_micros")
        if "max_repeats" in t and not positive_int(t["max_repeats"]):
            raise ValueError(f"tool {name!r}: max_repeats must be a positive integer")
    if cfg.get("default_server") not in cfg["servers"]:
        raise ValueError("default_server must name a server")
    # Otherwise the deadline check refunds every call: there would never be enough time left to forward.
    ft = cfg.get("forward_timeout_s")
    if (not isinstance(ft, (int, float)) or isinstance(ft, bool) or ft <= 0
            or FORWARD_CONNECT_S + ft + JOURNAL_WRITE_S >= FUNCTION_TIMEOUT_S):
        raise ValueError(f"forward_timeout_s leaves no time to forward within the {FUNCTION_TIMEOUT_S} s function timeout")
    policies = "\n".join(p.read_text() for p in sorted((config_dir / "policies").glob("*.cedar")))
    return cfg, policies


def agent_key(caller_arn, expected_account=None):
    """IAM caller ARN -> config key: assumed roles map to role/<name>, everything else to its resource part.
    Returns None for a caller from another account."""
    parts = caller_arn.split(":", 5)
    if len(parts) != 6:
        return None
    if expected_account and parts[4] != expected_account:
        return None
    resource = parts[5]
    if resource.startswith("assumed-role/"):
        return "role/" + resource.split("/")[1]
    return resource


def scoped_run(tenant, run):
    """Run ids are chosen by agents, so every key is scoped by tenant: one tenant can't touch another's run."""
    return f"{tenant}/{run}"


def rpc_error(msg_id, code, message, data=None):
    # The marker tells the bridge this error is the gateway's own, not a tool's recorded outcome.
    err = {"code": code, "message": message, "data": {**(data or {}), "leasegate/gateway": True}}
    return {"jsonrpc": "2.0", "id": msg_id, "error": err}


def _strip_marker(error):
    """A tool server must not forge the gateway's marker: the bridge would treat a settled step as unresolved."""
    data = error.get("data") if isinstance(error, dict) else None
    if isinstance(data, dict) and "leasegate/gateway" in data:
        return {**error, "data": {k: v for k, v in data.items() if k != "leasegate/gateway"}}
    return error


class Gateway:
    def __init__(self, ddb, table, cfg, policies, forwarder, expected_account=None):
        self.cfg = cfg
        self.expected_account = expected_account
        self.policy = Policy(policies)
        self.journal = Journal(ddb, table)
        # gateway.json is the one place these live.
        self.budget = Budget(ddb, table, chunk=cfg["lease"]["chunk_micros"], lease_ttl=cfg["lease"]["ttl_s"])
        self.breaker = Breaker(table, max_repeats=cfg["breaker"]["max_repeats"], window_s=cfg["breaker"]["window_s"])
        self.forwarder = forwarder
        # Worst-case time the rest of a call needs after the claim: forward (connect + read) plus the journal
        # write with all its SDK attempts. With less left, refund instead of risking dying mid-call.
        self.min_remaining_ms = int((FORWARD_CONNECT_S + cfg["forward_timeout_s"] + JOURNAL_WRITE_S) * 1000)

    def _target(self, tool=None):
        server = self.cfg["tools"][tool]["server"] if tool else self.cfg["default_server"]
        return self.cfg["servers"][server]

    def handle(self, caller_arn, msg, remaining_ms=None):
        """One JSON-RPC message in, one JSON-RPC response (or None for a notification) out.
        remaining_ms: the Lambda context's get_remaining_time_in_millis, if running in Lambda."""
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
            return rpc_error(msg.get("id") if isinstance(msg, dict) else None, INVALID_REQUEST, "not a JSON-RPC 2.0 request")
        msg_id = msg.get("id")
        agent_cfg = self.cfg["agents"].get(agent_key(caller_arn, self.expected_account))
        if agent_cfg is None:
            log.info(json.dumps({"event": "refuse", "code": POLICY_DENIED, "reason": "unknown agent", "caller": caller_arn}))
            return rpc_error(msg_id, POLICY_DENIED, "unknown agent")
        agent, tenant = agent_cfg["name"], agent_cfg["tenant"]

        method = msg["method"]
        if method == "tools/call":
            return self._tools_call(msg_id, msg, agent, tenant, remaining_ms,
                                    agent_cfg.get("max_calls", self.cfg["rate_limit"]["max_calls"]))
        if method == "leasegate/closeRun":
            params = msg.get("params")
            run = params.get("run") if isinstance(params, dict) else None
            if not isinstance(run, str) or not run or len(run) > MAX_RUN_LEN:
                return rpc_error(msg_id, INVALID_PARAMS, f"params.run required (1-{MAX_RUN_LEN} chars)")
            try:
                released = self.budget.release(scoped_run(tenant, run), tenant=tenant, agent=agent, close=True)
            except Contention:
                return rpc_error(msg_id, RETRYABLE, "contention on the lease; retry closeRun")
            except PermissionError:
                return rpc_error(msg_id, POLICY_DENIED, "run belongs to another agent")
            return {"jsonrpc": "2.0", "id": msg_id, "result": {"released_micros": released}}
        if method in NOTIFICATIONS and "id" not in msg:
            return self.forwarder.send(self._target(), msg)
        if method not in PASSTHROUGH:
            return rpc_error(msg_id, METHOD_NOT_ALLOWED, f"method {method!r} is not allowed through LeaseGate")
        resp = self.forwarder.send(self._target(), msg)
        result = resp.get("result") if isinstance(resp, dict) else None
        if method == "tools/list" and isinstance(result, dict) and isinstance(result.get("tools"), list):
            # Only advertise tools the gateway knows how to price. Policy still decides per call.
            result["tools"] = [t for t in result["tools"] if isinstance(t, dict) and t.get("name") in self.cfg["tools"]]
        return resp

    def _claim(self, run, step, h, shape, agent, tenant, tool, cost, max_calls):
        """Claim, loop-check, rate-limit and pay for a step in one transaction. Returns (attempt id, counter
        items, None) if we own the step, or (None, None, stored outcome) for a replay.
        Raises StepConflict, LoopDetected, RateLimited, BudgetExhausted, Contention, PermissionError."""
        attempt = uuid.uuid4().hex
        limit = self.cfg["tools"][tool].get("max_repeats")  # e.g. a polling tool may repeat more
        window = self.breaker.window_update(run, shape, limit)
        rate_window_s = self.cfg["rate_limit"]["window_s"]
        rate, rate_ends_at = self.breaker.rate_update(tenant, agent, max_calls, rate_window_s, run, step)
        put = self.journal.claim_put(run, step, h, agent, tenant, tool, attempt, cost, window["Update"]["Key"]["sk"]["S"])
        for _ in range(3):
            try:
                # The step Put goes first: a replay fails it, so it is answered whatever the counters say.
                self.budget.charge(tenant, run, cost, pre=[put, window, rate], agent=agent)
                return attempt, [window, rate], None
            except PreconditionFailed as e:
                if e.index == 1:
                    raise self.breaker.tripped(limit) from e
                if e.index == 2:
                    raise self.breaker.rate_limited(max_calls, rate_window_s, rate_ends_at) from e
            item = self.journal.get(run, step)
            if item is None:
                continue  # the claim was refunded between our write and our read; try again
            if item.get("agent", {}).get("S") != agent:
                raise PermissionError("step belongs to another agent")
            return None, None, self.journal.outcome_of(item, h)
        raise Contention(f"step {step} kept appearing and disappearing")

    def _mark_unknown(self, run, step, attempt, error, cost):
        try:
            self.journal.mark_unknown(run, step, attempt, error, cost)
        except Exception:
            # Already finished by this attempt (SDK retry), or reset by an operator. Either way the step
            # is not IN_FLIGHT-and-ours any more; retries are still blocked or handled by the new attempt.
            log.exception("mark_unknown did not apply")

    def _tools_call(self, msg_id, msg, agent, tenant, remaining_ms=None, max_calls=None):
        t0 = time.perf_counter()
        params = msg.get("params")
        if not isinstance(params, dict):
            return rpc_error(msg_id, INVALID_PARAMS, "params must be an object")
        tool, args, meta = params.get("name"), params.get("arguments"), params.get("_meta")
        args = {} if args is None else args
        meta = {} if meta is None else meta
        if not isinstance(tool, str) or not isinstance(args, dict) or not isinstance(meta, dict):
            return rpc_error(msg_id, INVALID_PARAMS, "params.name, params.arguments and params._meta must be well-formed")
        run, step = meta.get("leasegate/run"), meta.get("leasegate/step")
        if (not isinstance(run, str) or not 0 < len(run) <= MAX_RUN_LEN
                or not isinstance(step, int) or isinstance(step, bool) or not 0 <= step <= MAX_STEP):
            return rpc_error(msg_id, INVALID_PARAMS, f"params._meta needs leasegate/run (string, 1-{MAX_RUN_LEN} chars) "
                                                     f"and leasegate/step (int, 0-{MAX_STEP})")
        ctx = {"run": run, "step": step, "agent": agent, "tenant": tenant, "tool": tool}

        def refuse(code, message, data=None, **why):
            # One line per decision, so "why was this refused?" is a Logs Insights query.
            log.info(json.dumps({"event": "refuse", "code": code, **ctx, **why}))
            return rpc_error(msg_id, code, message, data)

        tool_cfg = self.cfg["tools"].get(tool)
        if tool_cfg is None:
            return refuse(POLICY_DENIED, f"tool {tool!r} is not registered")
        cost = tool_cfg["cost_micros"]
        allowed, errors = self.policy.authorize(agent, tool, {"cost_micros": cost, "tenant": tenant, "args": args})
        if not allowed:
            return refuse(POLICY_DENIED, "denied by policy", errors=errors[:3])

        # Replay matches the exact call; the loop breaker counts calls of the same shape, so an agent that
        # rephrases or bumps a counter in the same request is still one loop (bench/loops/eval.py).
        srun, h = scoped_run(tenant, run), exact_signature(tool, args)
        try:
            attempt, counters, replay = self._claim(srun, step, h, shape_signature(tool, args), agent, tenant, tool, cost,
                                                    max_calls or self.cfg["rate_limit"]["max_calls"])
        except StepConflict as e:
            return refuse(STEP_CONFLICT, f"step {step} is {e.reason}", {"reason": e.reason})
        except LoopDetected as e:
            return refuse(LOOP_DETECTED, str(e))
        except RateLimited as e:
            return refuse(RATE_LIMITED, str(e), {"retry_after_s": e.retry_after_s})
        except BudgetExhausted:
            return refuse(BUDGET_EXHAUSTED, "tenant budget exhausted")
        except Contention:
            return refuse(RETRYABLE, "contention on the claim; retry the same step")
        except PermissionError:
            return refuse(POLICY_DENIED, "run is closed or belongs to another agent")
        if replay is not None:
            if isinstance(replay.get("result"), dict):
                result = replay["result"]
                prior = result.get("_meta") if isinstance(result.get("_meta"), dict) else {}
                replay = {"result": {**result, "_meta": {**prior, "leasegate/replayed": True}}}
            log.info(json.dumps({"event": "replay", **ctx}))
            return {"jsonrpc": "2.0", "id": msg_id, **replay}

        # From here we own a claimed, paid step. Anything that stops before the tool runs must refund it.
        undo = [self.journal.claim_delete(srun, step, attempt), *map(Breaker.window_undo, counters)]

        def refund():
            """True if the step was unclaimed and the cost returned."""
            try:
                if self.budget.refund(srun, cost, undo):
                    return True
            except Exception:
                log.exception("refund raised")
            # Left IN_FLIGHT and charged: retries get -32003 until `leasegate resolve`. Safe, never double-runs.
            log.error(json.dumps({"event": "refund_failed", "run": srun, "step": step}))
            return False

        stuck = rpc_error(msg_id, STEP_CONFLICT, f"step {step} is IN_FLIGHT (refund failed; needs resolve)",
                          {"reason": "IN_FLIGHT"})

        # If Lambda would time out mid-call, the step would sit IN_FLIGHT with nobody to finish it.
        if remaining_ms is not None and remaining_ms() < self.min_remaining_ms:
            if not refund():
                return stuck
            return refuse(RETRYABLE, "not enough time left in this invocation; retry the same step")

        idem_key = f"{srun}:{step}:{h[:16]}"
        # Only what policy saw goes upstream: extra params or _meta keys could steer a tool past Cedar.
        fwd_meta = {k: meta[k] for k in FORWARDED_META if k in meta}
        upstream_msg = {"jsonrpc": "2.0", "id": msg_id, "method": "tools/call",
                        "params": {"name": tool, "arguments": args,
                                   "_meta": {**fwd_meta, "leasegate/idempotency_key": idem_key}}}
        t_up = time.perf_counter()
        try:
            resp = self.forwarder.send(self._target(tool), upstream_msg, idem_key)
        except UpstreamNotExecuted as e:
            if not refund():
                return stuck
            if not e.retryable:
                return refuse(UPSTREAM_REFUSED, "the tool server refused the call; nothing ran, nothing charged",
                              error=str(e)[:200])
            return refuse(RETRYABLE, "upstream did not run the call; retry the same step", error=str(e)[:200])
        except UpstreamError as e:
            self._mark_unknown(srun, step, attempt, e, cost)
            return refuse(UPSTREAM_UNKNOWN, "upstream outcome unknown; step needs reconciliation", error=str(e)[:200])
        upstream_ms = (time.perf_counter() - t_up) * 1000
        if not isinstance(resp, dict) or ("result" not in resp and "error" not in resp):
            self._mark_unknown(srun, step, attempt, f"malformed upstream response: {str(resp)[:200]}", cost)
            return refuse(UPSTREAM_UNKNOWN, "malformed upstream response")

        # The tool ran, so even a JSON-RPC error from it is the recorded outcome of this step.
        outcome = {"result": resp["result"]} if "result" in resp else {"error": _strip_marker(resp["error"])}
        try:
            self.journal.complete(srun, step, attempt, outcome, cost)
        except Exception as e:
            # The agent still gets the result; the step can't be replayed, so block blind retries instead.
            log.warning(json.dumps({"event": "complete_failed", "run": srun, "step": step, "error": str(e)[:200]}))
            self._mark_unknown(srun, step, attempt, f"journal write failed after tool ran: {e}", cost)
        # Benchmarks read gateway overhead (total minus upstream) from this line via Logs Insights.
        log.info(json.dumps({"event": "call", **ctx, "cost_micros": cost, "upstream_ms": round(upstream_ms, 2),
                             "overhead_ms": round((time.perf_counter() - t0) * 1000 - upstream_ms, 2)}))
        return {"jsonrpc": "2.0", "id": msg_id, **outcome}


_gateway = None


def _get_gateway():
    global _gateway
    if _gateway is None:
        cfg, policies = load_config()
        # Short timeouts: the function times out at 20 s, boto3's default read timeout is 60 s (see min_remaining_ms).
        ddb = boto3.client("dynamodb", config=Config(connect_timeout=DDB_CONNECT_S, read_timeout=DDB_READ_S,
                                                      retries={"mode": "standard", "max_attempts": DDB_ATTEMPTS}))
        _gateway = Gateway(ddb, os.environ["TABLE_NAME"], cfg, policies,
                           Forwarder(timeout_s=cfg["forward_timeout_s"]),
                           # Required: HTTP APIs have no resource policy, so this is what keeps other accounts out.
                           expected_account=os.environ["EXPECTED_ACCOUNT_ID"])
    return _gateway


def _reject_constant(name):
    raise ValueError(f"{name} is not valid JSON")


def _http(status, body=None):
    return {"statusCode": status, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(body) if body is not None else ""}


def handler(event, context):
    caller = event.get("requestContext", {}).get("authorizer", {}).get("iam", {}).get("userArn")
    if not caller:
        return _http(403, {"message": "IAM authorization required"})
    raw = event.get("body") or ""
    if len(raw) > MAX_REQUEST_BYTES * (4 / 3 if event.get("isBase64Encoded") else 1):
        return _http(200, rpc_error(None, INVALID_REQUEST, f"request over {MAX_REQUEST_BYTES} bytes"))
    try:
        if event.get("isBase64Encoded"):
            raw = base64.b64decode(raw).decode()
        msg = json.loads(raw, parse_constant=_reject_constant)
    except (ValueError, RecursionError):  # bad JSON, NaN/Infinity, huge ints, bad base64 or UTF-8
        return _http(200, rpc_error(None, -32700, "parse error"))
    if isinstance(msg, list):
        return _http(200, rpc_error(None, INVALID_REQUEST, "batch requests are not supported"))
    msg_id = msg.get("id") if isinstance(msg, dict) else None
    remaining = getattr(context, "get_remaining_time_in_millis", None)
    try:
        resp = _get_gateway().handle(caller, msg, remaining)
    except UpstreamError:
        # Only reachable for pass-through methods; tools/call handles its own upstream errors.
        # Upstream error text can name ARNs or hosts: log it, don't return it.
        log.exception("upstream error on pass-through")
        return _http(200, rpc_error(msg_id, UPSTREAM_UNKNOWN, "upstream error"))
    except Exception:
        # A 500 looks like a transport failure, which clients retry blindly. Say what happened instead.
        log.exception("unhandled error")
        return _http(200, rpc_error(msg_id, INTERNAL_ERROR, "internal error"))
    return _http(202) if resp is None else _http(200, resp)
