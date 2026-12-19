import pytest
from conftest import TABLE

from leasegate.breaker import Breaker, LoopDetected
from leasegate.budget import Budget, PreconditionFailed
from leasegate.handler import load_config
from leasegate.journal import RESULT_NOT_RETAINED, Journal, StepConflict
from leasegate.policy import Policy


@pytest.fixture
def jb(ddb, clock):
    j, b = Journal(ddb, TABLE, clock=clock), Budget(ddb, TABLE, clock=clock)
    b.create("t", 1_000_000)
    return j, b


def claim(jb, step=0, h="h", attempt="a1"):
    j, b = jb
    b.charge("t", "r", 10, pre=[j.claim_put("r", step, h, "agent", "t", "echo", attempt, 10)])


def forget(jb, step, attempt="a1"):
    """Operator: the call did not run (refund + delete)."""
    j, b = jb
    assert b.refund("r", 10, [j.resolve_delete("r", step, attempt)])


# --- journal ---

def test_claim_and_charge_are_one_transaction(jb, ddb):
    j, b = jb
    claim(jb)
    assert j.get("r", 0)["state"]["S"] == "IN_FLIGHT"
    with pytest.raises(PreconditionFailed) as e:
        claim(jb, attempt="a2")  # second claim: refused, and not charged
    assert e.value.index == 0
    lease = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#r"}, "sk": {"S": "LEASE"}})["Item"]
    assert lease["spent"]["N"] == "10"


def test_replay_returns_stored_outcome_and_checks_args(jb):
    j, _ = jb
    claim(jb)
    j.complete("r", 0, "a1", {"result": {"x": 1}}, 10)
    assert Journal.outcome_of(j.get("r", 0), "h") == {"result": {"x": 1}}
    with pytest.raises(StepConflict) as e:
        Journal.outcome_of(j.get("r", 0), "other-args")
    assert e.value.reason == "ARGS_MISMATCH"


@pytest.mark.parametrize("finish", ["none", "unknown"])
def test_unfinished_steps_conflict_until_resolved(jb, finish):
    j, _ = jb
    claim(jb, step=3)
    if finish == "unknown":
        j.mark_unknown("r", 3, "a1", "timeout", 10)
    with pytest.raises(StepConflict) as e:
        Journal.outcome_of(j.get("r", 3), "h")
    assert e.value.reason == ("UNKNOWN" if finish == "unknown" else "IN_FLIGHT")
    assert "ttl" not in j.get("r", 3)  # an unresolved step never expires into a re-run
    forget(jb, 3)
    assert j.get("r", 3) is None


def test_completed_step_cannot_be_resolved_or_finished_twice(jb):
    j, b = jb
    claim(jb)
    j.complete("r", 0, "a1", {"result": {}}, 10)
    assert "ttl" in j.get("r", 0)
    assert not b.refund("r", 10, [j.resolve_delete("r", 0, "a1")])
    with pytest.raises(Exception):
        j.resolve_ran("r", 0, "a1")
    with pytest.raises(Exception):
        j.mark_unknown("r", 0, "a1", "late timeout", 10)


def test_stale_attempt_cannot_finish_a_reclaimed_step(jb):
    j, _ = jb
    claim(jb, attempt="old")
    forget(jb, 0, "old")                 # operator resolved it while the old attempt was still running
    claim(jb, attempt="new")
    with pytest.raises(Exception):
        j.complete("r", 0, "old", {"result": {"stale": True}}, 10)
    j.complete("r", 0, "new", {"result": {"fresh": True}}, 10)
    assert Journal.outcome_of(j.get("r", 0), "h") == {"result": {"fresh": True}}


def test_refund_drops_only_our_claim(jb, ddb):
    j, b = jb
    claim(jb, attempt="mine")
    assert not b.refund("r", 10, [j.claim_delete("r", 0, "someone-else")])
    assert b.refund("r", 10, [j.claim_delete("r", 0, "mine")])
    assert j.get("r", 0) is None
    lease = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#r"}, "sk": {"S": "LEASE"}})["Item"]
    assert lease["spent"]["N"] == "0"


def test_oversized_result_completes_without_being_kept(jb):
    j, _ = jb
    claim(jb)
    assert j.complete("r", 0, "a1", {"result": {"blob": "x" * 400_000}}, 10) is False
    item = j.get("r", 0)
    assert item["state"]["S"] == "COMPLETED"  # the tool ran: never run it again
    assert Journal.outcome_of(item, "h")["error"]["code"] == RESULT_NOT_RETAINED


def test_resolve_ran_completes_an_unknown_step(jb):
    j, _ = jb
    claim(jb)
    j.mark_unknown("r", 0, "a1", "timeout", 10)
    j.resolve_ran("r", 0, "a1", {"result": {"from": "operator"}})
    assert Journal.outcome_of(j.get("r", 0), "h") == {"result": {"from": "operator"}}


# --- policy (the shipped default.cedar) ---

@pytest.fixture(scope="module")
def policy():
    return Policy(load_config()[1])


def ctx(cost=100, **args):
    return {"cost_micros": cost, "tenant": "demo", "args": args}


def test_policy_allows_and_denies(policy):
    assert policy.authorize("demo-agent", "echo", ctx(text="hi"))[0]
    assert not policy.authorize("demo-agent", "delete_everything", ctx())[0]
    assert not policy.authorize("stranger", "echo", ctx(text="hi"))[0]


def test_policy_argument_condition(policy):
    assert policy.authorize("demo-agent", "charge_card", ctx(amount_cents=1999))[0]
    assert not policy.authorize("demo-agent", "charge_card", ctx(amount_cents=9999))[0]
    assert not policy.authorize("demo-agent", "charge_card", ctx(amount_cents=-500))[0]  # refunds via charge
    assert not policy.authorize("demo-agent", "charge_card", ctx())[0]  # missing arg -> deny
    assert not policy.authorize("demo-agent", "charge_card", ctx(amount_cents=19.99))[0]  # float -> error -> deny


def test_policy_cost_ceiling_beats_permit(policy):
    assert not policy.authorize("bench-agent", "echo", ctx(cost=600_000))[0]


def test_float_and_null_args_do_not_break_unrelated_policies(policy):
    assert policy.authorize("demo-agent", "echo", ctx(text="hi", ratio=0.5, note=None))[0]


def test_erroring_forbid_denies_instead_of_being_skipped():
    # Cedar skips a policy that errors. For a forbid that would mean "allow"; we deny.
    p = Policy('permit(principal, action, resource);\n'
               'forbid(principal, action, resource) when { context.args.amount > 10 };')
    allowed, errors = p.authorize("a", "t", {"args": {"amount": "15"}})
    assert not allowed and errors
    assert not p.authorize("a", "t", {"args": {"amount": 2 ** 70}})[0]  # out of Cedar's range: deny, no crash
    assert p.authorize("a", "t", {"args": {"amount": 5}})[0]


# --- breaker ---

def test_breaker_rides_the_charge_and_resets_with_window(ddb, clock):
    budget = Budget(ddb, TABLE, clock=clock)
    budget.create("t", 1_000_000)
    br = Breaker(TABLE, max_repeats=3, window_s=60, clock=clock)

    def call(h):
        budget.charge("t", "r", 10, pre=[br.window_update("r", h)])

    for _ in range(3):
        call("h")
    with pytest.raises(PreconditionFailed):
        call("h")
    call("other")  # different call, separate count
    clock.t += 60   # next window
    call("h")
    lease = ddb.get_item(TableName=TABLE, Key={"pk": {"S": "RUN#r"}, "sk": {"S": "LEASE"}})["Item"]
    assert lease["spent"]["N"] == "50"  # the tripped call was never charged
