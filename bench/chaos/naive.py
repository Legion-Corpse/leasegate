"""Baseline for `harness.py --local --naive`: what a reasonable first-attempt MCP gateway does.

Kept from LeaseGate: IAM caller -> agent lookup, the same Cedar policy, a per-tenant budget checked before
every call, and the same tool server. Missing: the step journal (every call executes; _meta run/step are
ignored), the loop breaker and leases. The budget is check-then-act: read `available`, forward if it
covers the cost, then an unconditional atomic decrement, so concurrent calls can all pass the check
before any of them pays.
"""
from leasegate.forward import UpstreamError
from leasegate.handler import (BUDGET_EXHAUSTED, INTERNAL_ERROR, METHOD_NOT_ALLOWED, PASSTHROUGH, POLICY_DENIED,
                               agent_key, rpc_error, scoped_run)
from leasegate.policy import Policy


class NaiveGateway:
    def __init__(self, ddb, table, cfg, policies, forwarder):
        self.ddb, self.table, self.cfg, self.forwarder = ddb, table, cfg, forwarder
        self.policy = Policy(policies)

    def handle(self, caller_arn, msg, remaining_ms=None):
        msg_id, method = msg.get("id"), msg.get("method")
        agent_cfg = self.cfg["agents"].get(agent_key(caller_arn))
        if agent_cfg is None:
            return rpc_error(msg_id, POLICY_DENIED, "unknown agent")
        agent, tenant = agent_cfg["name"], agent_cfg["tenant"]
        if method in PASSTHROUGH:
            return self.forwarder.send(self.cfg["servers"][self.cfg["default_server"]], msg)
        if method != "tools/call":
            return rpc_error(msg_id, METHOD_NOT_ALLOWED, f"method {method!r} is not allowed")

        params = msg.get("params") or {}
        tool, args, meta = params.get("name"), params.get("arguments") or {}, params.get("_meta") or {}
        tool_cfg = self.cfg["tools"].get(tool)
        if tool_cfg is None:
            return rpc_error(msg_id, POLICY_DENIED, f"tool {tool!r} is not registered")
        cost = tool_cfg["cost_micros"]
        allowed, _ = self.policy.authorize(agent, tool, {"cost_micros": cost, "tenant": tenant, "args": args})
        if not allowed:
            return rpc_error(msg_id, POLICY_DENIED, "denied by policy")

        key = {"pk": {"S": f"TENANT#{tenant}"}, "sk": {"S": "BUDGET"}}
        item = self.ddb.get_item(TableName=self.table, Key=key, ConsistentRead=True).get("Item")
        if not item or int(item["available"]["N"]) < cost:
            return rpc_error(msg_id, BUDGET_EXHAUSTED, "tenant budget exhausted")

        # Measurement only: the mock keys its side-effect counter on this so the harness can count
        # executions per (run, step). The mock never dedupes on it.
        tag = f"{scoped_run(tenant, str(meta.get('leasegate/run')))}:{int(meta.get('leasegate/step') or 0)}:naive"
        upstream = {**msg, "params": {**params, "_meta": {**meta, "leasegate/idempotency_key": tag}}}
        try:
            resp = self.forwarder.send(self.cfg["servers"][tool_cfg["server"]], upstream)
        except UpstreamError as e:
            return rpc_error(msg_id, INTERNAL_ERROR, f"upstream error: {e}")
        self.ddb.update_item(TableName=self.table, Key=key, UpdateExpression="SET available = available - :c",
                             ExpressionAttributeValues={":c": {"N": str(cost)}})
        return resp
