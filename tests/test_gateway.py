import base64
import io
import json

import boto3
import pytest
from conftest import TABLE

from leasegate import handler as gw_module
from leasegate.bridge import relay
from leasegate.local import LocalClient, local_gateway, role_arn

DEMO = role_arn("LeaseGateDemoAgent")


@pytest.fixture
def gw(ddb):
    g = local_gateway(ddb, TABLE, timeout_s=0.5)
    g.breaker.clock = lambda: 1_000_020  # one fixed loop window, so a boundary can't make tests flaky
    g.budget.create("demo", 1_000_000)
    return g


@pytest.fixture
def agent(gw):
    return LocalClient(gw, DEMO)


def call(client, tool, args, run="run-1", step=0, msg_id=1):
    return client.send({"jsonrpc": "2.0", "id": msg_id, "method": "tools/call",
                        "params": {"name": tool, "arguments": args,
                                   "_meta": {"leasegate/run": run, "leasegate/step": step}}})


def side_effects(ddb, run, step, tenant="demo"):
    item = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "MOCKFX"}, "sk": {"S": f"{tenant}/{run}#{step:06d}"}}).get("Item")
    return int(item["calls"]["N"]) if item else 0


def test_call_runs_tool_and_charges(gw, agent):
    resp = call(agent, "add", {"a": 2, "b": 3})
    assert resp == {"jsonrpc": "2.0", "id": 1, "result": {"content": [{"type": "text", "text": "5"}], "isError": False}}
    assert gw.budget.available("demo") == 1_000_000 - 100_000  # one chunk drawn


def test_crash_replay_runs_side_effect_once(gw, agent, ddb):
    first = call(agent, "charge_card", {"amount_cents": 1999}, step=4, msg_id=7)
    again = call(agent, "charge_card", {"amount_cents": 1999}, step=4, msg_id=8)
    assert side_effects(ddb, "run-1", 4) == 1
    assert again["id"] == 8
    assert again["result"]["_meta"]["leasegate/replayed"] is True
    assert again["result"]["content"] == first["result"]["content"]


def test_policy_denial_never_reaches_tool(agent, ddb):
    resp = call(agent, "charge_card", {"amount_cents": 50_000})
    assert resp["error"]["code"] == gw_module.POLICY_DENIED
    assert side_effects(ddb, "run-1", 0) == 0


def test_unknown_agent_and_unregistered_tool_are_denied(gw, agent):
    stranger = LocalClient(gw, role_arn("SomeOtherRole"))
    assert call(stranger, "echo", {"text": "x"})["error"]["code"] == gw_module.POLICY_DENIED
    assert call(agent, "rm_rf", {})["error"]["code"] == gw_module.POLICY_DENIED


def test_budget_exhaustion_frees_the_step(ddb):
    g = local_gateway(ddb, TABLE, cfg_overrides={"lease": {"chunk_micros": 100, "ttl_s": 900}})
    g.budget.create("demo", 250)
    a = LocalClient(g, DEMO)
    assert "result" in call(a, "echo", {"text": "1"}, step=0)
    assert "result" in call(a, "echo", {"text": "2"}, step=1)
    resp = call(a, "echo", {"text": "3"}, step=2)
    assert resp["error"]["code"] == gw_module.BUDGET_EXHAUSTED
    # Step 2 was aborted, so topping up the tenant lets the same step run.
    ddb.update_item(TableName=TABLE, Key={"pk": {"S": "TENANT#demo"}, "sk": {"S": "BUDGET"}},
                    UpdateExpression="SET available = available + :x", ExpressionAttributeValues={":x": {"N": "1000"}})
    assert "result" in call(a, "echo", {"text": "3"}, step=2)


def test_loop_breaker_trips(agent):
    codes = [call(agent, "search", {"q": "same thing"}, step=i).get("error", {}).get("code") for i in range(7)]
    assert codes[:5] == [None] * 5
    assert codes[5] == gw_module.LOOP_DETECTED


def test_timeout_marks_unknown_and_blocks_blind_retry(gw, agent, ddb):
    from leasegate.cli import resolve
    resp = call(agent, "slow_echo", {"text": "zzz", "ms": 1500}, step=0)
    assert resp["error"]["code"] == gw_module.UPSTREAM_UNKNOWN
    retry = call(agent, "slow_echo", {"text": "zzz", "ms": 1500}, step=0)
    assert retry["error"]["data"]["reason"] == "UNKNOWN"
    assert "refunded" in resolve(ddb, TABLE, "demo/run-1", 0, ran=False)  # operator: it never ran
    assert "result" in call(agent, "slow_echo", {"text": "zzz", "ms": 1}, step=0)
    lease = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#demo/run-1"}, "sk": {"S": "LEASE"}})["Item"]
    assert lease["spent"]["N"] == "100"  # charged once, for the run that happened


def test_crashing_tool_is_unknown(agent):
    assert call(agent, "fail", {})["error"]["code"] == gw_module.UPSTREAM_UNKNOWN


def test_args_mismatch_on_same_step(agent):
    call(agent, "echo", {"text": "a"}, step=0)
    resp = call(agent, "echo", {"text": "b"}, step=0)
    assert resp["error"]["data"]["reason"] == "ARGS_MISMATCH"


@pytest.mark.parametrize("meta", [{}, {"leasegate/run": "r"}, {"leasegate/run": "r", "leasegate/step": -1},
                                  {"leasegate/run": "r", "leasegate/step": "3"}, {"leasegate/run": "", "leasegate/step": 0}])
def test_missing_or_bad_run_metadata(agent, meta):
    resp = agent.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "echo", "arguments": {"text": "x"}, "_meta": meta}})
    assert resp["error"]["code"] == gw_module.INVALID_PARAMS


def test_passthrough_and_notifications(agent):
    tools = agent.send({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert {t["name"] for t in tools["result"]["tools"]} >= {"echo", "charge_card"}
    assert agent.send({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None


def test_close_run_releases_lease(gw, agent):
    call(agent, "echo", {"text": "x"})
    resp = agent.send({"jsonrpc": "2.0", "id": 9, "method": "leasegate/closeRun", "params": {"run": "run-1"}})
    assert resp["result"]["released_micros"] == 100_000 - 100
    assert gw.budget.available("demo") == 1_000_000 - 100


def test_lambda_entrypoint(gw, monkeypatch):
    monkeypatch.setattr(gw_module, "_gateway", gw)
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "echo", "arguments": {"text": "hi"},
                                  "_meta": {"leasegate/run": "r", "leasegate/step": 0}}})
    ok = gw_module.handler({"requestContext": {"authorizer": {"iam": {"userArn": DEMO}}},
                            "body": base64.b64encode(body.encode()).decode(), "isBase64Encoded": True}, None)
    assert ok["statusCode"] == 200 and json.loads(ok["body"])["result"]["content"][0]["text"] == "hi"
    assert gw_module.handler({"body": body}, None)["statusCode"] == 403
    bad = gw_module.handler({"requestContext": {"authorizer": {"iam": {"userArn": DEMO}}}, "body": "{nope"}, None)
    assert json.loads(bad["body"])["error"]["code"] == -32700


def test_bridge_numbers_steps_and_replays(agent, ddb):
    script = [json.dumps({"jsonrpc": "2.0", "id": i, "method": "tools/call",
                          "params": {"name": "charge_card", "arguments": {"amount_cents": 100 + i}}}) for i in range(3)]
    out = io.StringIO()
    relay(script, agent.send, "bridge-run", out=out)
    relay(script, agent.send, "bridge-run", out=io.StringIO())  # agent restarted from scratch
    assert len(out.getvalue().splitlines()) == 3
    assert [side_effects(ddb, "bridge-run", s) for s in range(3)] == [1, 1, 1]


def test_audit_writer_and_reclaim(gw, agent, ddb, monkeypatch, clock):
    from audit import reclaim, writer

    s3 = boto3.client("s3")
    s3.create_bucket(Bucket="audit")
    monkeypatch.setenv("AUDIT_BUCKET", "audit")
    writer._s3 = None
    call(agent, "echo", {"text": "x"})
    step = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#demo/run-1"}, "sk": {"S": "STEP#000000"}})["Item"]
    refunded = {**step, "sk": {"S": "STEP#000001"}, "state": {"S": "IN_FLIGHT"}}  # deleted by a refund / --not-ran
    out = writer.handler({"Records": [
        {"eventName": "MODIFY", "dynamodb": {"NewImage": step}},
        {"eventName": "REMOVE", "dynamodb": {"OldImage": refunded, "ApproximateCreationDateTime": 1797638000}},
    ]})
    assert out == {"written": 2}
    rows = [json.loads(line) for o in s3.list_objects_v2(Bucket="audit")["Contents"]
            for line in s3.get_object(Bucket="audit", Key=o["Key"])["Body"].read().decode().splitlines()]
    by_step = {r["step"]: r for r in rows}
    assert by_step[0]["state"] == "COMPLETED" and by_step[0]["tenant"] == "demo" and by_step[0]["cost_micros"] == 100
    assert by_step[0]["attempt"] and by_step[1]["state"] == "REFUNDED"

    gw.budget.clock = lambda: 10**12  # far future: every lease is expired
    assert reclaim.reclaim(ddb, TABLE, gw.budget) == {"leases_released": 1, "micros_returned": 99_900, "stale_steps_marked_unknown": 0, "failed": 0}


def test_tenants_with_the_same_run_id_are_isolated(gw, agent, ddb):
    gw.cfg["agents"]["role/OtherTenantAgent"] = {"name": "demo-agent", "tenant": "other"}
    gw.budget.create("other", 1_000_000)
    other = LocalClient(gw, role_arn("OtherTenantAgent"))
    mine = call(agent, "charge_card", {"amount_cents": 1999}, run="shared", step=0)
    theirs = call(other, "charge_card", {"amount_cents": 1999}, run="shared", step=0)
    assert "leasegate/replayed" not in theirs["result"].get("_meta", {})  # not served tenant demo's result
    assert side_effects(ddb, "shared", 0, "demo") == 1 and side_effects(ddb, "shared", 0, "other") == 1
    assert "result" in mine


def test_only_safe_methods_pass_through(agent):
    for method in ("resources/read", "prompts/get", "sampling/createMessage", "tools/delete"):
        resp = agent.send({"jsonrpc": "2.0", "id": 1, "method": method, "params": {}})
        assert resp["error"]["code"] == gw_module.METHOD_NOT_ALLOWED


def test_tools_list_hides_unregistered_tools(gw, agent, monkeypatch):
    from mock_mcp import handler as mock
    monkeypatch.setattr(mock, "TOOLS", mock.TOOLS + [{"name": "drop_tables", "inputSchema": {"type": "object"}}])
    names = {t["name"] for t in agent.send({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["result"]["tools"]}
    assert "drop_tables" not in names and "echo" in names


def test_upstream_that_never_ran_is_refunded_and_retryable(gw, agent, ddb, monkeypatch):
    from leasegate.forward import UpstreamNotExecuted

    real = gw.forwarder.send
    def throttled(*a, **kw):
        raise UpstreamNotExecuted("TooManyRequestsException")
    monkeypatch.setattr(gw.forwarder, "send", throttled)
    resp = call(agent, "charge_card", {"amount_cents": 100}, step=0)
    assert resp["error"]["code"] == gw_module.RETRYABLE
    lease = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#demo/run-1"}, "sk": {"S": "LEASE"}})["Item"]
    assert lease["spent"]["N"] == "0"
    monkeypatch.setattr(gw.forwarder, "send", real)
    assert "result" in call(agent, "charge_card", {"amount_cents": 100}, step=0)  # same step, now runs
    assert side_effects(ddb, "run-1", 0) == 1


def test_boto_reuses_its_client_request_token_on_retries(ddb):
    """Why a lost transaction response can't double-charge: botocore fills in ClientRequestToken and resends
    the same one, so DynamoDB answers the retry of a committed transaction with success and no new writes."""
    from botocore.exceptions import ConnectionClosedError
    from leasegate.budget import Budget
    tokens = []
    def capture(request, **kw):
        tokens.append(json.loads(request.body)["ClientRequestToken"])
        if len(tokens) == 1:
            raise ConnectionClosedError(endpoint_url="x")
    ddb.meta.events.register_first("before-send.dynamodb.TransactWriteItems", capture)
    Budget(ddb, TABLE).create("a", 1000)
    Budget(ddb, TABLE).charge("a", "r", 10)
    assert len(tokens) >= 2 and tokens[0] == tokens[1]  # the resend of the failed request reuses its token


def test_bridge_never_turns_a_retry_of_an_unknown_call_into_a_new_step(gw, ddb):
    from leasegate.forward import UpstreamError
    real, state = gw.forwarder.send, {"first": True}
    def lost_response(target, msg, key=None):
        resp = real(target, msg, key)  # the tool runs...
        if state["first"]:
            state["first"] = False
            raise UpstreamError("read timeout")  # ...but the response is lost: step 0 is UNKNOWN
        return resp
    gw.forwarder.send = lost_response
    charge = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                         "params": {"name": "charge_card", "arguments": {"amount_cents": 100}}})
    other = json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                        "params": {"name": "echo", "arguments": {"text": "moving on"}}})
    out = io.StringIO()
    step = relay([charge, charge, charge, other], LocalClient(gw, DEMO).send, "r", out=out)
    codes = [json.loads(l).get("error", {}).get("code") for l in out.getvalue().splitlines()]
    assert codes == [gw_module.UPSTREAM_UNKNOWN, gw_module.STEP_CONFLICT, gw_module.STEP_CONFLICT, None]
    assert side_effects(ddb, "r", 0) == 1 and side_effects(ddb, "r", 1) == 0  # card charged once
    assert step == 2  # the echo moved on to step 1; step 0 stays fenced


def test_tripped_call_is_never_claimed_or_charged(gw, agent, ddb):
    for i in range(6):
        call(agent, "search", {"q": "same"}, step=i)
    lease = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#demo/run-1"}, "sk": {"S": "LEASE"}})["Item"]
    assert lease["spent"]["N"] == str(5 * 2000)
    assert gw.journal.get("demo/run-1", 5) is None


def test_replay_is_not_blocked_by_a_tripped_breaker(gw, agent):
    for i in range(6):
        call(agent, "search", {"q": "same"}, step=i)
    again = call(agent, "search", {"q": "same"}, step=2)  # restart replays an earlier step
    assert again["result"]["_meta"]["leasegate/replayed"] is True


def test_caller_from_another_account_is_unknown(ddb):
    from leasegate.handler import agent_key
    assert agent_key(role_arn("LeaseGateDemoAgent"), "123456789012") == "role/LeaseGateDemoAgent"
    assert agent_key(role_arn("LeaseGateDemoAgent", account="999999999999"), "123456789012") is None
    assert agent_key("garbage") is None


@pytest.mark.parametrize("msg", [
    {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": None},
    {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": "x"},
    {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "echo", "arguments": {}, "_meta": "x"}},
    {"jsonrpc": "2.0", "id": 1, "method": "leasegate/closeRun", "params": None},
])
def test_malformed_params_are_rejected_not_crashing(agent, msg):
    assert agent.send(msg)["error"]["code"] in (gw_module.INVALID_PARAMS,)


def test_only_known_notifications_pass(agent):
    assert agent.send({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None
    assert agent.send({"jsonrpc": "2.0", "method": "notifications/evil"})["error"]["code"] == gw_module.METHOD_NOT_ALLOWED
    assert agent.send({"jsonrpc": "2.0", "id": 3, "method": "notifications/initialized"})["error"]["code"] \
        == gw_module.METHOD_NOT_ALLOWED


def test_bridge_keeps_step_number_when_call_did_not_settle(agent):
    sent = []
    responses = iter([RuntimeError("network down"),
                      gw_module.rpc_error(1, gw_module.RETRYABLE, "throttled"),
                      {"jsonrpc": "2.0", "id": 1, "result": {}}])
    def send(msg):
        sent.append(msg["params"]["_meta"]["leasegate/step"])
        r = next(responses)
        if isinstance(r, Exception):
            raise r
        return r
    line = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "echo", "arguments": {}}})
    out = io.StringIO()
    assert relay([line, line, line, "not json"], send, "r", out=out) == 1
    assert sent == [0, 0, 0]
    assert len(out.getvalue().splitlines()) == 4


def test_failed_refund_reports_conflict_not_retry(gw, agent, monkeypatch):
    from leasegate.forward import UpstreamNotExecuted

    def throttled(*a, **kw):
        raise UpstreamNotExecuted("TooManyRequestsException")
    monkeypatch.setattr(gw.forwarder, "send", throttled)
    monkeypatch.setattr(gw.budget, "refund", lambda *a, **kw: False)
    resp = call(agent, "echo", {"text": "x"}, step=0)
    assert resp["error"]["code"] == gw_module.STEP_CONFLICT  # not -32006: a retry would only hit IN_FLIGHT
    assert call(agent, "echo", {"text": "x"}, step=0)["error"]["data"]["reason"] == "IN_FLIGHT"


def test_refunded_calls_do_not_count_towards_the_loop_breaker(gw, agent, monkeypatch):
    from leasegate.forward import UpstreamNotExecuted

    real = gw.forwarder.send
    def throttled(*a, **kw):
        raise UpstreamNotExecuted("TooManyRequestsException")
    monkeypatch.setattr(gw.forwarder, "send", throttled)
    for _ in range(8):  # the tool is throttled 8 times; the agent retries the same step each time
        assert call(agent, "search", {"q": "x"}, step=0)["error"]["code"] == gw_module.RETRYABLE
    monkeypatch.setattr(gw.forwarder, "send", real)
    assert "result" in call(agent, "search", {"q": "x"}, step=0)  # not a loop: nothing ever ran


def test_conflict_next_to_a_failed_precondition_is_retried(ddb, clock):
    from botocore.exceptions import ClientError
    from leasegate.budget import Budget

    class Mixed:
        def __init__(self, client):
            self.client, self.first = client, True

        def transact_write_items(self, **kw):
            if self.first:
                self.first = False
                raise ClientError({"Error": {"Code": "TransactionCanceledException", "Message": "x"},
                                   "CancellationReasons": [{"Code": "TransactionConflict"},
                                                           {"Code": "ConditionalCheckFailed"}, {"Code": "None"}]},
                                  "TransactWriteItems")
            return self.client.transact_write_items(**kw)

        def __getattr__(self, name):
            return getattr(self.client, name)

    b = Budget(Mixed(ddb), TABLE, clock=clock)
    b.create("t", 1_000)
    noop = {"ConditionCheck": {"TableName": TABLE, "Key": {"pk": {"S": "X"}, "sk": {"S": "Z"}},
                               "ConditionExpression": "attribute_not_exists(pk)"}}
    b.charge("t", "r", 10, pre=[{"Put": {"TableName": TABLE, "Item": {"pk": {"S": "X"}, "sk": {"S": "Y"}}}}, noop])


def test_closed_run_replays_but_never_runs_again(gw, agent):
    assert "result" in call(agent, "echo", {"text": "a"}, step=0)
    agent.send({"jsonrpc": "2.0", "id": 9, "method": "leasegate/closeRun", "params": {"run": "run-1"}})
    assert call(agent, "echo", {"text": "a"}, step=0)["result"]["_meta"]["leasegate/replayed"] is True
    assert call(agent, "echo", {"text": "b"}, step=1)["error"]["code"] == gw_module.POLICY_DENIED


def test_another_agent_of_the_same_tenant_cannot_use_the_run(gw, agent, monkeypatch):
    gw.cfg["agents"]["role/Intern"] = {"name": "intern", "tenant": "demo"}
    monkeypatch.setattr(gw.policy, "authorize", lambda *a: (True, []))
    intern = LocalClient(gw, role_arn("Intern"))
    assert "result" in call(agent, "echo", {"text": "secret"}, step=0)
    assert call(intern, "echo", {"text": "secret"}, step=0)["error"]["code"] == gw_module.POLICY_DENIED  # no replay
    assert call(intern, "echo", {"text": "x"}, step=1)["error"]["code"] == gw_module.POLICY_DENIED  # no spending
    close = intern.send({"jsonrpc": "2.0", "id": 9, "method": "leasegate/closeRun", "params": {"run": "run-1"}})
    assert close["error"]["code"] == gw_module.POLICY_DENIED


def test_too_little_lambda_time_left_refunds_instead_of_risking_a_stuck_step(gw, ddb):
    resp = gw.handle(DEMO, {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                            "params": {"name": "charge_card", "arguments": {"amount_cents": 100},
                                       "_meta": {"leasegate/run": "run-1", "leasegate/step": 0}}},
                     remaining_ms=lambda: 1500)
    assert resp["error"]["code"] == gw_module.RETRYABLE
    assert gw.journal.get("demo/run-1", 0) is None and side_effects(ddb, "run-1", 0) == 0


@pytest.mark.parametrize("meta", [{"leasegate/run": "x" * 300, "leasegate/step": 0},
                                  {"leasegate/run": "r", "leasegate/step": 1_000_000}])
def test_oversized_run_or_step_is_invalid_params(agent, meta):
    resp = agent.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "echo", "arguments": {}, "_meta": meta}})
    assert resp["error"]["code"] == gw_module.INVALID_PARAMS


def test_unexpected_errors_and_deep_json_are_jsonrpc_errors_not_500s(gw, monkeypatch):
    monkeypatch.setattr(gw_module, "_gateway", gw)
    event = {"requestContext": {"authorizer": {"iam": {"userArn": DEMO}}}}
    deep = gw_module.handler({**event, "body": "[" * 100_000 + "]" * 100_000}, None)
    assert json.loads(deep["body"])["error"]["code"] == -32700
    monkeypatch.setattr(gw, "handle", lambda *a: 1 / 0)
    boom = gw_module.handler({**event, "body": json.dumps({"jsonrpc": "2.0", "id": 3, "method": "ping"})}, None)
    assert boom["statusCode"] == 200 and json.loads(boom["body"])["error"]["code"] == gw_module.INTERNAL_ERROR


def test_unsupported_or_unreachable_target_is_not_executed():
    from leasegate.forward import Forwarder, UpstreamNotExecuted
    with pytest.raises(UpstreamNotExecuted):
        Forwarder().send("http://example.com/mcp", {"jsonrpc": "2.0", "id": 1, "method": "ping"})


def test_reclaimer_surfaces_steps_a_dead_gateway_left_in_flight(gw, ddb):
    import time
    from audit.reclaim import reclaim
    gw.budget.charge("demo", "demo/run-9", 100,
                     pre=[gw.journal.claim_put("demo/run-9", 0, "h", "demo-agent", "demo", "echo", "att", 100)])
    assert reclaim(ddb, TABLE, gw.budget, now=time.time() + 10)["stale_steps_marked_unknown"] == 0  # still fresh
    out = reclaim(ddb, TABLE, gw.budget, now=time.time() + 600)
    assert out["stale_steps_marked_unknown"] == 1
    assert gw.journal.get("demo/run-9", 0)["state"]["S"] == "UNKNOWN"


def test_audit_rows_go_to_their_own_day(monkeypatch):
    from audit import writer
    puts = []
    class S3:
        def put_object(self, **kw):
            puts.append(kw["Key"])
    monkeypatch.setattr(writer, "_s3", S3())
    monkeypatch.setenv("AUDIT_BUCKET", "b")
    def rec(ts):
        return {"dynamodb": {"NewImage": {"pk": {"S": "RUN#t/r"}, "sk": {"S": "STEP#000000"},
                                          "state": {"S": "COMPLETED"}, "ended_at": {"N": str(ts)}}}}
    writer.handler({"Records": [rec(1797638399), rec(1797638401)]})  # 23:59:59 and 00:00:01 UTC
    assert sorted(k.split("/")[2] for k in puts) == ["dt=2026-12-18", "dt=2026-12-19"]


def test_rephrased_repeats_trip_the_breaker_but_distinct_calls_do_not(agent):
    qs = ["flights SEA to JFK attempt 1", "Please: flights JFK to SEA, attempt 2", "flights to SEA JFK again (retry 3)",
          "FLIGHTS SEA TO JFK, TRY #4", "flights to sea jfk now", "to JFK flights SEA attempt 6"]
    codes = [call(agent, "search", {"q": q}, step=i).get("error", {}).get("code") for i, q in enumerate(qs)]
    assert codes == [None] * 5 + [gw_module.LOOP_DETECTED]
    pages = [call(agent, "search", {"q": "hotels BOS", "page": p}, run="run-2", step=p) for p in range(8)]
    assert all("result" in r for r in pages)  # pagination is not a loop


def test_bridge_fences_an_unknown_call_even_after_other_calls(gw, ddb):
    from leasegate.forward import UpstreamError
    real, state = gw.forwarder.send, {"first": True}
    def lost_response(target, msg, key=None):
        resp = real(target, msg, key)
        if state["first"]:
            state["first"] = False
            raise UpstreamError("read timeout")
        return resp
    gw.forwarder.send = lost_response
    def line(i, name, args):
        p = {"name": name} if args is None else {"name": name, "arguments": args}
        return json.dumps({"jsonrpc": "2.0", "id": i, "method": "tools/call", "params": p})
    charge = {"amount_cents": 100}
    lines = [line(1, "charge_card", charge), line(2, "echo", {"text": "other"}), line(3, "charge_card", charge),
             line(4, "add", None), line(5, "add", {})]  # A -> B -> A, and null vs {} arguments are the same call
    out = io.StringIO()
    relay(lines, LocalClient(gw, DEMO).send, "r", out=out)
    codes = [json.loads(l).get("error", {}).get("code") for l in out.getvalue().splitlines()]
    assert codes[:3] == [gw_module.UPSTREAM_UNKNOWN, None, gw_module.STEP_CONFLICT]
    assert side_effects(ddb, "r", 0) == 1 and side_effects(ddb, "r", 2) == 0  # charged once
    assert gw.journal.get("demo/r", 2) is not None and gw.journal.get("demo/r", 3) is None  # both "add"s on step 2


def test_close_before_first_charge_still_closes(gw, agent):
    agent.send({"jsonrpc": "2.0", "id": 9, "method": "leasegate/closeRun", "params": {"run": "fresh"}})
    assert call(agent, "echo", {"text": "a"}, run="fresh")["error"]["code"] == gw_module.POLICY_DENIED


def test_shape_keeps_ids_paths_and_dates_but_drops_counters_and_timestamps():
    from leasegate.similarity import shape_signature as sh
    assert sh("s", {"q": "flights SEA to JFK (attempt 3)"}) == sh("s", {"q": "Please: JFK to SEA flights, attempt 4"})
    assert sh("c", {"amount_cents": 5, "ts": "2026-12-19T10:00:01Z"}) == sh("c", {"amount_cents": 5, "ts": "2026-12-19T10:00:02Z"})
    assert sh("e", {"text": "ORD-1001"}) != sh("e", {"text": "ORD-1002"})
    assert sh("s", {"q": "https://x.io/users/1"}) != sh("s", {"q": "https://x.io/users/2"})
    assert sh("s", {"q": "flights on Dec 20"}) != sh("s", {"q": "flights on Dec 21"})
    assert sh("s", {"q": "東京 ホテル"}) != sh("s", {"q": "서울 맛집"})


def test_upstream_error_details_stay_in_the_logs(gw, agent):
    from leasegate.forward import UpstreamError, UpstreamNotExecuted
    secret = "arn:aws:lambda:us-east-1:123456789012:function:internal"
    for exc in (UpstreamNotExecuted, UpstreamError):
        def boom(target, msg, key=None, exc=exc):
            raise exc(f"throttled calling {secret}")
        gw.forwarder.send = boom
        resp = call(agent, "echo", {"text": exc.__name__}, run=f"leak-{exc.__name__}")
        assert "error" in resp and secret not in json.dumps(resp)
