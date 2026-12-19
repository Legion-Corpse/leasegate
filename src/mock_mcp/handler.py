"""Deterministic MCP server for tests, chaos runs and benchmarks. Invoked directly by the gateway.

charge_card counts its executions in DynamoDB (pk MOCKFX, sk <run>#<step>) so the chaos
harness can prove a side effect ran exactly as often as it should.
"""
import os
import time

import boto3

PROTOCOL_VERSION = "2025-06-18"

TOOLS = [
    {"name": "echo", "description": "Return the text.",
     "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}},
    {"name": "add", "description": "Add two integers.",
     "inputSchema": {"type": "object", "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}}, "required": ["a", "b"]}},
    {"name": "search", "description": "Fake search; returns three canned hits.",
     "inputSchema": {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}},
    {"name": "charge_card", "description": "Fake payment. Records each execution.",
     "inputSchema": {"type": "object", "properties": {"amount_cents": {"type": "integer"}}, "required": ["amount_cents"]}},
    {"name": "slow_echo", "description": "Echo after sleeping ms milliseconds.",
     "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}, "ms": {"type": "integer"}}, "required": ["text", "ms"]}},
    {"name": "fail", "description": "Always crashes (for failure tests).", "inputSchema": {"type": "object"}},
]

_ddb = None


def _record_side_effect(meta):
    global _ddb
    _ddb = _ddb or boto3.client("dynamodb")
    key = meta.get("leasegate/idempotency_key", "none:0:x")
    run, step, _ = key.rsplit(":", 2)  # run ids may contain ':'
    _ddb.update_item(
        TableName=os.environ["TABLE_NAME"],
        # One constant partition so IAM can pin the mock to it with StringEquals on LeadingKeys.
        Key={"pk": {"S": "MOCKFX"}, "sk": {"S": f"{run}#{int(step):06d}"}},
        UpdateExpression="ADD calls :one",
        ExpressionAttributeValues={":one": {"N": "1"}},
    )


def _text(s):
    return {"content": [{"type": "text", "text": s}], "isError": False}


def call_tool(name, args, meta):
    if name == "echo":
        return _text(args["text"])
    if name == "add":
        return _text(str(int(args["a"]) + int(args["b"])))
    if name == "search":
        return _text("\n".join(f"result {i} for {args['q']}" for i in (1, 2, 3)))
    if name == "charge_card":
        _record_side_effect(meta)
        return _text(f"charged {int(args['amount_cents'])} cents")
    if name == "slow_echo":
        time.sleep(min(int(args["ms"]), 9000) / 1000)
        return _text(args["text"])
    if name == "fail":
        raise RuntimeError("tool crashed on purpose")
    return None


def handler(event, context=None):
    method, msg_id, params = event.get("method"), event.get("id"), event.get("params") or {}
    if msg_id is None:
        return None  # notification
    if method == "initialize":
        result = {"protocolVersion": PROTOCOL_VERSION, "capabilities": {"tools": {}},
                  "serverInfo": {"name": "leasegate-mock", "version": "1.0.0"}}
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "ping":
        result = {}
    elif method == "tools/call":
        result = call_tool(params.get("name"), params.get("arguments") or {}, params.get("_meta") or {})
        if result is None:
            return {"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32602, "message": "unknown tool"}}
    else:
        return {"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32601, "message": "method not found"}}
    return {"jsonrpc": "2.0", "id": msg_id, "result": result}
