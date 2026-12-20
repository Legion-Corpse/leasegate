"""Edge cases found by the third review round (independent reviewers, each proven with a failing test first)."""
import base64
import io
import json

import pytest
from botocore.exceptions import ClientError
from conftest import TABLE

from leasegate import cli
from leasegate import handler as gw_module
from leasegate.bridge import relay
from leasegate.budget import Budget
from leasegate.forward import UpstreamError
from leasegate.local import LocalClient, local_gateway, role_arn
from leasegate.policy import Policy
from leasegate.similarity import shape_signature

DEMO = role_arn("LeaseGateDemoAgent")


@pytest.fixture
def gw(ddb):
    g = local_gateway(ddb, TABLE, timeout_s=0.5)
    g.breaker.clock = lambda: 1_000_020
    g.budget.create("demo", 1_000_000)
    return g


def call(client, tool, args, run="r", step=0):
    return client.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {"name": tool, "arguments": args, "_meta": {"leasegate/run": run, "leasegate/step": step}}})


def fx(ddb, run, step, tenant="demo"):
    it = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "MOCKFX"}, "sk": {"S": f"{tenant}/{run}#{step:06d}"}}).get("Item")
    return int(it["calls"]["N"]) if it else 0


def line(tool, args, i=1):
    return json.dumps({"jsonrpc": "2.0", "id": i, "method": "tools/call", "params": {"name": tool, "arguments": args}})


def lambda_call(gw, monkeypatch, body, b64=False):
    monkeypatch.setattr(gw_module, "_gateway", gw)
    out = gw_module.handler({"requestContext": {"authorizer": {"iam": {"userArn": DEMO}}}, "body": body,
                             "isBase64Encoded": b64}, None)
    assert out["statusCode"] == 200  # never a 500, which clients retry blindly
    return json.loads(out["body"])


def make_unknown(gw, run="r", step=0):
    """charge_card runs, then the response is lost: the step is UNKNOWN and charged."""
    real = gw.forwarder.send

    def lost(target, msg, key=None):
        real(target, msg, key)
        raise UpstreamError("read timeout")
    gw.forwarder.send = lost
    assert call(LocalClient(gw, DEMO), "charge_card", {"amount_cents": 100}, run, step)["error"]["code"] == gw_module.UPSTREAM_UNKNOWN
    gw.forwarder.send = real


# --- bridge -------------------------------------------------------------------------------------------------

def test_bridge_lost_http_response_then_other_call_then_retry_charges_once(gw, ddb):
    client, n = LocalClient(gw, DEMO), {"i": 0}

    def send(msg):
        resp = client.send(msg)  # the gateway runs it...
        n["i"] += 1
        if n["i"] == 1:
            raise RuntimeError("HTTP 504")  # ...but the response is lost
        return resp
    fenced = {}
    relay([line("charge_card", {"amount_cents": 100}), line("echo", {"text": "x"}, 2),
           line("charge_card", {"amount_cents": 100}, 3)], send, "r", out=io.StringIO(), fenced=fenced)
    assert sum(fx(ddb, "r", s) for s in range(3)) == 1
    assert not fenced  # the resend replayed step 0, which settles it


def test_bridge_refusals_that_journal_nothing_do_not_use_up_a_step(gw, ddb):
    out = io.StringIO()
    step = relay([line("delete_everything", {}), line("echo", {"text": "a"}, 2)],  # unregistered tool: -32001
                 LocalClient(gw, DEMO).send, "r", out=out)
    codes = [json.loads(x).get("error", {}).get("code") for x in out.getvalue().splitlines()]
    assert codes == [gw_module.POLICY_DENIED, None] and step == 1
    assert gw.journal.get("demo/r", 0)["tool"]["S"] == "echo"  # echo got step 0


def test_bridge_keeps_unresolved_calls_fenced_through_transient_errors(gw, ddb):
    make_unknown(gw)
    client, n = LocalClient(gw, DEMO), {"i": 0}

    def flaky(msg):
        n["i"] += 1
        if n["i"] == 2:
            return gw_module.rpc_error(msg["id"], gw_module.INTERNAL_ERROR, "blip")  # a real gateway error
        return client.send(msg)
    # the bridge restarts on the same run: the first charge_card is fenced at step 0 by the gateway's -32003
    out = io.StringIO()
    relay([line("charge_card", {"amount_cents": 100}), line("charge_card", {"amount_cents": 100}, 2),
           line("charge_card", {"amount_cents": 100}, 3)], flaky, "r", out=out)
    assert sum(fx(ddb, "r", s) for s in range(3)) == 1


# --- budget -------------------------------------------------------------------------------------------------

def test_refund_racing_a_low_tenant_draw_is_not_reported_as_exhaustion(ddb, clock):
    class RefundDuringLeaseRead:
        def __init__(self, client):
            self.client, self.b = client, None

        def get_item(self, **kw):
            if kw["Key"]["sk"]["S"] == "LEASE" and self.b:
                b, self.b = self.b, None
                assert b.refund("r", 100)  # a concurrent call on this run is refunded
            return self.client.get_item(**kw)

        def __getattr__(self, name):
            return getattr(self.client, name)

    w = RefundDuringLeaseRead(ddb)
    b = Budget(w, TABLE, chunk=100, clock=clock)
    b.create("t", 150)
    b.charge("t", "r", 100)  # lease: remaining 0; tenant available 50
    w.b = b
    b.charge("t", "r", 100)  # the lease holds 100 again by the time we look: pay from it, don't refuse


def test_free_call_on_a_new_run_needs_no_budget(ddb, clock):
    b = Budget(ddb, TABLE, chunk=100_000, clock=clock)
    b.create("t", 50_000)  # less than one chunk
    b.charge("t", "r", 0)
    assert b.available("t") == 50_000


def test_adjust_cannot_apply_twice_from_a_stale_read(ddb, clock):
    b = Budget(ddb, TABLE, clock=clock)
    b.create("t", 1_000)
    stale = ddb.get_item(TableName=TABLE, Key=b._budget_key("t"), ConsistentRead=True)
    assert b.adjust("t", 500) == 1_500

    class Stale:  # an SDK retry of the same request, carrying the cap it read before the first one landed
        def get_item(self, **kw):
            return stale

        def __getattr__(self, name):
            return getattr(ddb, name)
    with pytest.raises(ClientError):
        Budget(Stale(), TABLE, clock=clock).adjust("t", 500)
    assert b.available("t") == 1_500


def test_closing_an_unused_run_leaves_an_expiring_tombstone(ddb, clock):
    b = Budget(ddb, TABLE, clock=clock)
    b.create("t", 1_000)
    b.release("fresh", tenant="t", close=True)
    item = ddb.get_item(TableName=TABLE, Key=b._lease_key("fresh"))["Item"]
    assert "closed" in item and int(item["ttl"]["N"]) > clock()


def test_top_level_throttling_is_retryable_not_internal(gw, monkeypatch):
    class Throttled:
        def __getattr__(self, n):
            return getattr(gw.journal.ddb, n)

        def transact_write_items(self, **kw):
            raise ClientError({"Error": {"Code": "ThrottlingException", "Message": "slow down"}}, "TransactWriteItems")
    gw.budget.ddb = Throttled()
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": "echo", "arguments": {"text": "x"}, "_meta": {"leasegate/run": "r", "leasegate/step": 0}}})
    assert lambda_call(gw, monkeypatch, body)["error"]["code"] == gw_module.RETRYABLE


# --- parsing ------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("body,b64", [
    (base64.b64encode(b"\xff\xfe{").decode(), True),  # not UTF-8
    ("!!not base64!!", True),
    ('{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"add","arguments":{"a":NaN,"b":1}}}', False),
    ('{"jsonrpc":"2.0","id":1,"method":"ping","x":' + "9" * 5000 + "}", False),  # past int's digit limit
])
def test_unparseable_bodies_are_parse_errors_and_charge_nothing(gw, monkeypatch, body, b64):
    assert lambda_call(gw, monkeypatch, body, b64)["error"]["code"] == -32700
    assert gw.journal.get("demo/r", 0) is None


# --- operator resolve ---------------------------------------------------------------------------------------

def test_stale_resolve_cannot_delete_a_newer_attempt(gw, ddb, monkeypatch):
    make_unknown(gw)
    stale = gw.journal.get("demo/r", 0)  # operator B reads the UNKNOWN step
    assert "refunded" in cli.resolve(ddb, TABLE, "demo/r", 0, ran=False)  # operator A resolves it
    real = gw.forwarder.send

    def in_flight(target, msg, key=None):
        monkeypatch.setattr(cli.Journal, "get", lambda self, run, step: stale)  # B acts on the old read
        assert "changed" in cli.resolve(ddb, TABLE, "demo/r", 0, ran=False, force=True)
        monkeypatch.undo()
        return real(target, msg, key)
    gw.forwarder.send = in_flight
    call(LocalClient(gw, DEMO), "charge_card", {"amount_cents": 100})  # the agent's retry runs
    gw.forwarder.send = real
    assert gw.journal.get("demo/r", 0)["state"]["S"] == "COMPLETED"


def test_resolve_refuses_a_young_in_flight_step(gw, ddb):
    real, client, seen = gw.forwarder.send, LocalClient(gw, DEMO), {}

    def slow(target, msg, key=None):
        seen["op"] = cli.resolve(ddb, TABLE, "demo/r", 0, ran=False)  # the call is still running
        return real(target, msg, key)
    gw.forwarder.send = slow
    call(client, "charge_card", {"amount_cents": 100})
    assert "may still be running" in seen["op"] and fx(ddb, "r", 0) == 1


@pytest.mark.parametrize("stored", [{"content": [{"type": "text", "text": "ok"}]}, ["x"], {"error": "boom"},
                                    {"result": float("nan")}, {"error": {"code": True, "message": "x"}}])
def test_resolve_ran_rejects_a_result_file_that_is_not_an_outcome(gw, ddb, tmp_path, stored):
    make_unknown(gw)
    f = tmp_path / "out.json"
    f.write_text(json.dumps(stored))
    with pytest.raises(SystemExit):
        cli.resolve(ddb, TABLE, "demo/r", 0, ran=True, result_file=str(f))
    assert gw.journal.get("demo/r", 0)["state"]["S"] == "UNKNOWN"


# --- policy, config, loop shape -------------------------------------------------------------------------------

def test_agents_cannot_forge_cedar_entities_or_extensions():
    p = Policy('permit (principal, action, resource) when { context.args.who == principal };'
               'permit (principal, action, resource) when { context.args has ip && context.args.ip.isInRange(ip("10.0.0.0/8")) };')
    assert not p.authorize("a", "t", {"args": {"who": {"__entity": {"type": "Agent", "id": "a"}}}})[0]
    assert not p.authorize("a", "t", {"args": {"ip": {"__extn": {"fn": "ip", "arg": "10.1.2.3"}}}})[0]


def test_whole_floats_match_integer_policies():
    p = Policy('permit (principal, action, resource);'
               'forbid (principal, action, resource) when { context.args.amount_cents == 0 };')
    assert not p.authorize("a", "t", {"args": {"amount_cents": 0.0}})[0]
    assert p.authorize("a", "t", {"args": {"amount_cents": 5}})[0]


@pytest.mark.parametrize("tool", [{"server": "nowhere", "cost_micros": 1}, {"server": "mock", "cost_micros": -1},
                                  {"server": "mock", "cost_micros": 0.5},
                                  {"server": "mock", "cost_micros": 1, "max_repeats": True}])
def test_bad_tool_config_fails_at_load_time(tmp_path, tool):
    from leasegate.handler import CONFIG_DIR, load_config
    cfg = json.loads((CONFIG_DIR / "gateway.json").read_text())
    cfg["tools"]["bad"] = tool
    (tmp_path / "policies").mkdir()
    (tmp_path / "gateway.json").write_text(json.dumps(cfg))
    with pytest.raises(ValueError):
        load_config(tmp_path)


def test_shape_keeps_dates_hosts_and_ports():
    assert shape_signature("s", {"start": "2026-12-01T00:00:00Z"}) != shape_signature("s", {"start": "2026-12-02T00:00:00Z"})
    assert shape_signature("s", {"q": "http://10.0.0.1:80/h"}) != shape_signature("s", {"q": "http://10.0.0.2:80/h"})
    assert shape_signature("s", {"ts": "2026-12-01T10:00:01Z"}) == shape_signature("s", {"ts": "2026-12-01T10:07:02Z"})


def test_permanent_upstream_refusal_is_refunded_and_not_retryable(gw, ddb):
    from leasegate.forward import UpstreamNotExecuted

    def forbidden(target, msg, key=None):
        raise UpstreamNotExecuted("AccessDeniedException: no", retryable=False)
    gw.forwarder.send = forbidden
    before = gw.budget.available("demo")
    resp = call(LocalClient(gw, DEMO), "charge_card", {"amount_cents": 100})
    assert resp["error"]["code"] == gw_module.UPSTREAM_REFUSED and gw.journal.get("demo/r", 0) is None
    lease = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#demo/r"}, "sk": {"S": "LEASE"}})["Item"]
    assert int(lease["spent"]["N"]) == 0 and gw.budget.available("demo") + int(lease["remaining"]["N"]) == before


# --- batch review (Gemini) --------------------------------------------------------------------------------------

def test_bridge_treats_a_tools_own_error_as_a_settled_step(gw, ddb):
    real = gw.forwarder.send

    def declined(target, msg, key=None):
        if msg["params"]["name"] == "charge_card":
            return {"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32000, "message": "card declined"}}
        return real(target, msg, key)
    gw.forwarder.send = declined
    out = io.StringIO()
    step = relay([line("charge_card", {"amount_cents": 100}), line("echo", {"text": "a"}, 2)],
                 LocalClient(gw, DEMO).send, "r", out=out)
    resps = [json.loads(x) for x in out.getvalue().splitlines()]
    assert resps[0]["error"]["code"] == -32000 and "result" in resps[1] and step == 2  # no spurious ARGS_MISMATCH


@pytest.mark.parametrize("refusal,steps,last", [
    (gw_module.rpc_error(1, gw_module.LOOP_DETECTED, "loop"), [0, 0, 0], 1),  # step 0 stays reserved for it
    (gw_module.rpc_error(1, gw_module.RATE_LIMITED, "slow down", {"retry_after_s": 5}), [0, 0, 0], 1),
    (gw_module.rpc_error(1, gw_module.STEP_CONFLICT, "taken", {"reason": "ARGS_MISMATCH"}), [0, 0, 1], 2)])
def test_bridge_lifts_a_fence_once_the_gateway_finds_the_call_absent_from_its_step(refusal, steps, last):
    sent, responses = [], iter([RuntimeError("lost before the gateway"), refusal, {"jsonrpc": "2.0", "id": 1, "result": {}}])

    def send(msg):
        sent.append(msg["params"]["_meta"]["leasegate/step"])
        r = next(responses)
        if isinstance(r, Exception):
            raise r
        return r
    fenced = {}
    assert relay([line("echo", {})] * 3, send, "r", out=io.StringIO(), fenced=fenced) == last
    assert sent == steps and not fenced  # no hole a restarted agent would re-run, and closeRun isn't skipped


def test_resolve_not_ran_takes_back_the_loop_count(ddb):
    from leasegate.handler import load_config
    tools = load_config()[0]["tools"]
    g = local_gateway(ddb, TABLE, {"tools": {**tools, "charge_card": {**tools["charge_card"], "max_repeats": 1}}}, timeout_s=0.5)
    g.breaker.clock = lambda: 1_000_020
    g.budget.create("demo", 1_000_000)
    real = g.forwarder.send
    make_unknown(g)
    g.forwarder.send = real
    assert "refunded" in cli.resolve(ddb, TABLE, "demo/r", 0, ran=False)
    assert "result" in call(LocalClient(g, DEMO), "charge_card", {"amount_cents": 100})  # not -32005


def test_run_closed_during_the_draw_is_refused_as_closed_not_as_exhausted(ddb, clock):
    class CloseDuringLeaseRead:
        def __init__(self, client):
            self.client, self.b = client, None

        def get_item(self, **kw):
            if kw["Key"]["sk"]["S"] == "LEASE" and self.b:
                b, self.b = self.b, None
                b.release("r", tenant="t", close=True)  # closeRun lands between the failed chunk draw and the lease read
            return self.client.get_item(**kw)

        def __getattr__(self, name):
            return getattr(self.client, name)

    w = CloseDuringLeaseRead(ddb)
    b = Budget(w, TABLE, chunk=100_000, clock=clock)
    b.create("t", 80_000)
    w.b = b
    with pytest.raises(PermissionError):
        b.charge("t", "r", 50_000)


def test_audit_keeps_stream_order_and_ignores_expired_and_non_step_items(monkeypatch):
    from audit import writer
    put = []
    monkeypatch.setattr(writer, "_s3", type("S3", (), {"put_object": lambda self, **kw: put.append(kw)})())
    monkeypatch.setenv("AUDIT_BUCKET", "audit")
    step = {"pk": {"S": "RUN#t/r"}, "sk": {"S": "STEP#000000"}, "state": {"S": "COMPLETED"}, "ended_at": {"N": "100"}}
    out = writer.handler({"Records": [
        {"eventName": "MODIFY", "dynamodb": {"NewImage": step, "SequenceNumber": "900"}},
        {"eventName": "REMOVE", "dynamodb": {"OldImage": step, "SequenceNumber": "1000"}},  # TTL expiry: not a refund
        {"eventName": "MODIFY", "dynamodb": {"NewImage": {**step, "sk": {"S": "LEASE"}}, "SequenceNumber": "1001"}},
    ]})
    assert out == {"written": 1}
    row = json.loads(put[0]["Body"])
    assert row["seq"].endswith("900".zfill(40))  # stream time, then sequence number: sorts as a string


@pytest.mark.parametrize("status,not_run", [(404, False), (403, False), (415, True)])
def test_only_framing_http_errors_count_as_not_executed(monkeypatch, status, not_run):
    import urllib.error

    from leasegate import forward

    class Refusing:
        def open(self, req, timeout=None):
            raise urllib.error.HTTPError(req.full_url, status, "no", {}, None)
    monkeypatch.setattr(forward, "_opener", Refusing())
    with pytest.raises(UpstreamError) as e:
        forward.Forwarder(timeout_s=1).send("https://tool.example/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call"})
    assert isinstance(e.value, forward.UpstreamNotExecuted) == not_run


def test_forward_timeout_that_cannot_fit_the_function_timeout_is_rejected(tmp_path):
    from leasegate.handler import CONFIG_DIR, load_config
    cfg = json.loads((CONFIG_DIR / "gateway.json").read_text())
    cfg["forward_timeout_s"] = 10
    (tmp_path / "policies").mkdir()
    (tmp_path / "gateway.json").write_text(json.dumps(cfg))
    with pytest.raises(ValueError):
        load_config(tmp_path)


def test_completing_a_step_retries_past_a_duplicates_transaction(gw, ddb):
    """Found in Athena after an AWS chaos run: 3 concurrent copies of one call; the winner's journal write hit
    TransactionConflict from the losers' claim transactions, and a step that ran was left UNKNOWN."""
    class ConflictTwice:
        def __init__(self, client):
            self.client, self.left = client, 2

        def update_item(self, **kw):
            if self.left and "#result" in kw.get("ExpressionAttributeNames", {}):
                self.left -= 1
                raise ClientError({"Error": {"Code": "TransactionConflictException", "Message": "ongoing"}}, "UpdateItem")
            return self.client.update_item(**kw)

        def __getattr__(self, name):
            return getattr(self.client, name)
    gw.journal.ddb = ConflictTwice(ddb)
    assert "result" in call(LocalClient(gw, DEMO), "charge_card", {"amount_cents": 100})
    assert gw.journal.get("demo/r", 0)["state"]["S"] == "COMPLETED"


def test_bridge_does_not_mistake_a_tools_own_error_codes_for_the_gateways():
    tool_error = {"jsonrpc": "2.0", "id": 1, "error": {"code": gw_module.UPSTREAM_UNKNOWN, "message": "tool's own"}}
    fenced, out = {}, io.StringIO()
    assert relay([line("echo", {}), line("echo", {})], lambda m: tool_error if m["params"]["_meta"]["leasegate/step"] == 0
                 else None, "r", out=out, fenced=fenced) == 1  # settled at 0; a None response doesn't crash
    assert not fenced


def test_shape_signature_is_linear_on_long_whitespace():
    """Security audit: two adjacent \\s* around an optional group backtracked quadratically, so one
    200 KB argument held the gateway until its function timeout."""
    import time
    t = time.perf_counter()
    shape_signature("echo", {"text": "attempt" + " " * 200_000 + "x"})
    assert time.perf_counter() - t < 1
    assert shape_signature("s", {"q": "attempt no. 3"}) == shape_signature("s", {"q": "attempt #4"})


def test_oversized_request_is_refused_before_parsing(gw, monkeypatch):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping", "params": {"pad": "x" * gw_module.MAX_REQUEST_BYTES}})
    assert lambda_call(gw, monkeypatch, body)["error"]["code"] == gw_module.INVALID_REQUEST


def test_only_what_policy_saw_is_forwarded(gw):
    """Security audit: extra params and _meta keys reached the tool server without Cedar seeing them."""
    sent = []
    real = gw.forwarder.send
    gw.forwarder.send = lambda target, msg, key=None: (sent.append(msg), real(target, msg, key))[1]
    LocalClient(gw, DEMO).send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "extra": 1, "params": {
        "name": "echo", "arguments": {"text": "a"}, "amount_cents": 999999,
        "_meta": {"leasegate/run": "r", "leasegate/step": 0, "progressToken": "p", "amount_cents": 999999}}})
    assert sent == [{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": "echo", "arguments": {"text": "a"},
        "_meta": {"progressToken": "p", "leasegate/idempotency_key": sent[0]["params"]["_meta"]["leasegate/idempotency_key"]}}}]


def test_tool_server_cannot_forge_the_gateway_marker(gw):
    forged = {"code": gw_module.UPSTREAM_UNKNOWN, "message": "x", "data": {"leasegate/gateway": True, "why": 1}}
    gw.forwarder.send = lambda target, msg, key=None: {"jsonrpc": "2.0", "id": 1, "error": forged}
    client = LocalClient(gw, DEMO)
    for _ in range(2):  # the live answer and the replay
        assert call(client, "echo", {"text": "a"})["error"]["data"] == {"why": 1}


def test_https_body_read_has_a_total_deadline(monkeypatch):
    """Security audit: urllib's timeout is per socket operation, so a server dripping one byte at a time
    held the call until Lambda killed it."""
    from leasegate import forward

    class Drip:
        headers = type("H", (), {"get_content_type": lambda self: "application/json"})()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read1(self, n):
            clock[0] += 0.4
            return b" "

    clock = [0.0]
    monkeypatch.setattr(forward.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(forward, "_opener", type("O", (), {"open": lambda self, req, timeout=None: Drip()})())
    with pytest.raises(UpstreamError, match="took over"):
        forward.Forwarder(timeout_s=1).send("https://tool.example/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call"})


# --- per-agent rate limit ---------------------------------------------------------------------------------------

def test_agent_over_its_rate_limit_is_refused_until_the_next_window(gw, ddb):
    from conftest import lease_totals
    now = [1_000_030]  # 10 s into a 60 s window
    gw.breaker.clock, gw.breaker.rate_shards = (lambda: now[0]), 1  # one shard: an exact count to test against
    gw.cfg["rate_limit"] = {"max_calls": 3, "window_s": 60}
    gw.budget.create("bench", 1_000_000)
    demo, bench = LocalClient(gw, DEMO), LocalClient(gw, role_arn("LeaseGateBenchAgent"))
    for run, step in [("a", 0), ("a", 1), ("b", 0)]:  # the limit is per agent, shared by its runs
        assert "result" in call(demo, "echo", {"text": f"{run}{step}"}, run, step)
    spent = lease_totals(ddb, "demo")[1]
    resp = call(demo, "echo", {"text": "a2"}, "a", 2)
    assert resp["error"]["code"] == gw_module.RATE_LIMITED and resp["error"]["data"]["retry_after_s"] == 50
    assert gw.journal.get("demo/a", 2) is None and lease_totals(ddb, "demo")[1] == spent  # not claimed, not charged
    assert call(demo, "echo", {"text": "a0"}, "a", 0)["result"]["_meta"]["leasegate/replayed"]  # replays still answer
    assert "result" in call(bench, "echo", {"text": "x"}, "x", 0)  # other agents have their own counter
    now[0] += 60
    assert "result" in call(demo, "echo", {"text": "a2"}, "a", 2)


def test_refunded_calls_do_not_count_towards_the_rate_limit(gw, monkeypatch):
    from leasegate.forward import UpstreamNotExecuted
    gw.cfg["rate_limit"] = {"max_calls": 2, "window_s": 60}
    gw.breaker.rate_shards = 1
    demo, real = LocalClient(gw, DEMO), gw.forwarder.send

    def throttled(*a, **kw):
        raise UpstreamNotExecuted("TooManyRequestsException")
    monkeypatch.setattr(gw.forwarder, "send", throttled)
    for _ in range(5):
        assert call(demo, "echo", {"text": "x"})["error"]["code"] == gw_module.RETRYABLE
    monkeypatch.setattr(gw.forwarder, "send", real)
    assert "result" in call(demo, "echo", {"text": "x"}) and "result" in call(demo, "echo", {"text": "y"}, step=1)


def test_agent_override_beats_the_default_rate_limit(gw):
    gw.cfg["rate_limit"] = {"max_calls": 3, "window_s": 60}
    gw.cfg["agents"]["role/LeaseGateBenchAgent"]["max_calls"] = 1
    gw.budget.create("bench", 1_000_000)
    bench = LocalClient(gw, role_arn("LeaseGateBenchAgent"))
    assert "result" in call(bench, "echo", {"text": "a"}, "x", 0)
    assert call(bench, "echo", {"text": "b"}, "x", 1)["error"]["code"] == gw_module.RATE_LIMITED


def test_runs_in_lockstep_spread_over_rate_shards():
    from leasegate.breaker import Breaker
    b = Breaker(TABLE, clock=lambda: 0)
    shard = lambda run, step: b.rate_update("t", "a", 600, 60, run, step)[0]["Update"]["Key"]["pk"]["S"]
    same = sum(shard("load-1-0", s) == shard("load-1-1", s) for s in range(400))
    assert 60 < same < 140  # about 1 in 4, not every step (crc32 put these two runs on one shard always)


def test_retry_after_counts_from_the_end_of_the_counted_window():
    from leasegate.breaker import Breaker
    now = [119]
    b = Breaker(TABLE, clock=lambda: now[0])
    _, ends_at = b.rate_update("t", "a", 5, 60, "r", 0)
    assert ends_at == 120 and b.rate_limited(5, 60, ends_at).retry_after_s == 1
    now[0] = 121  # the window rolled over between the write and the refusal
    assert b.rate_limited(5, 60, ends_at).retry_after_s == 1


def test_sharded_rate_limit_admits_exactly_the_agent_limit(gw):
    def word(n):  # letters only, so the loop breaker sees 60 different shapes
        return "".join("abcdefghij"[int(d)] for d in str(n))
    gw.cfg["rate_limit"] = {"max_calls": 10, "window_s": 60}  # 4 shards with limits 3, 3, 2, 2
    demo = LocalClient(gw, DEMO)
    codes = [call(demo, "echo", {"text": word(i)}, "r", i).get("error", {}).get("code") for i in range(60)]
    assert codes.count(None) == 10 and set(codes) == {None, gw_module.RATE_LIMITED}
    assert call(demo, "echo", {"text": word(60)}, "r", codes.index(gw_module.RATE_LIMITED))["error"]["code"] \
        == gw_module.RATE_LIMITED  # a retried step keeps its shard


@pytest.mark.parametrize("change", [lambda c: c.update(rate_limit={"max_calls": 0, "window_s": 60}),
                                    lambda c: c.pop("rate_limit"),
                                    lambda c: c["agents"]["role/LeaseGateDemoAgent"].update(max_calls=True)])
def test_bad_rate_limit_config_fails_at_load_time(tmp_path, change):
    from leasegate.handler import CONFIG_DIR, load_config
    cfg = json.loads((CONFIG_DIR / "gateway.json").read_text())
    change(cfg)
    (tmp_path / "policies").mkdir()
    (tmp_path / "gateway.json").write_text(json.dumps(cfg))
    with pytest.raises(ValueError):
        load_config(tmp_path)
