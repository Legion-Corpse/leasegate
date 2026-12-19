import threading

import pytest
from conftest import TABLE, lease_totals

from leasegate.budget import Budget, BudgetExhausted
from leasegate.local import AtomicRequests


def make(ddb, clock, cap=1_000, chunk=100):
    b = Budget(ddb, TABLE, chunk=chunk, lease_ttl=60, clock=clock)
    b.create("t1", cap)
    return b


def assert_invariant(ddb, b, tenant, cap):
    remaining, spent = lease_totals(ddb, tenant)
    assert b.available(tenant) + remaining + spent == cap
    assert b.available(tenant) >= 0


def test_charges_draw_chunks_and_hold_invariant(ddb, clock):
    b = make(ddb, clock)
    for _ in range(25):
        b.charge("t1", "r1", 10)
    # 250 spent -> three chunks of 100 drawn
    assert b.available("t1") == 700
    assert lease_totals(ddb, "t1") == (50, 250)
    assert_invariant(ddb, b, "t1", 1_000)


def test_cost_bigger_than_chunk_draws_whole_cost(ddb, clock):
    b = make(ddb, clock, chunk=100)
    b.charge("t1", "r1", 350)
    assert lease_totals(ddb, "t1") == (0, 350)
    assert b.available("t1") == 650


def test_exhausted_budget_refuses_and_never_goes_negative(ddb, clock):
    b = make(ddb, clock, cap=250)
    b.charge("t1", "r1", 100)
    b.charge("t1", "r2", 100)
    with pytest.raises(BudgetExhausted):
        b.charge("t1", "r3", 60)  # only 50 left
    assert b.available("t1") == 50
    assert_invariant(ddb, b, "t1", 250)


def test_less_than_a_chunk_left_still_funds_small_calls(ddb, clock):
    b = make(ddb, clock, cap=250, chunk=100)
    b.charge("t1", "r1", 100)
    b.charge("t1", "r2", 100)
    b.charge("t1", "r3", 30)  # 50 left < chunk: grant falls back to the cost
    assert b.available("t1") == 20
    assert_invariant(ddb, b, "t1", 250)


def test_missing_tenant_budget_refuses(ddb, clock):
    b = Budget(ddb, TABLE, clock=clock)
    with pytest.raises(BudgetExhausted):
        b.charge("nobody", "r1", 1)


def test_create_is_idempotent(ddb, clock):
    b = make(ddb, clock, cap=1_000)
    b.charge("t1", "r1", 10)
    b.create("t1", 99_999)  # must not reset a live budget
    assert b.available("t1") == 900


def test_run_is_bound_to_its_tenant(ddb, clock):
    b = make(ddb, clock)
    b.create("t2", 1_000)
    b.charge("t1", "r1", 10)
    with pytest.raises(PermissionError):
        b.charge("t2", "r1", 10)  # t2 cannot spend t1's lease or attach to its run
    assert b.available("t2") == 1_000
    with pytest.raises(PermissionError):
        b.release("r1", tenant="t2")


def test_release_returns_unspent(ddb, clock):
    b = make(ddb, clock)
    b.charge("t1", "r1", 30)
    assert b.release("r1", tenant="t1") == 70
    assert b.available("t1") == 970
    assert b.release("r1") == 0
    assert_invariant(ddb, b, "t1", 1_000)


def test_expired_lease_is_still_spendable(ddb, clock):
    b = make(ddb, clock, cap=100)
    b.charge("t1", "r1", 30)        # whole budget is now in the lease: 70 left
    clock.t += 61                    # expired, tenant has 0 available
    b.charge("t1", "r1", 30)        # must spend the lease, not demand a new chunk
    assert lease_totals(ddb, "t1") == (40, 60)
    assert_invariant(ddb, b, "t1", 100)


def test_transaction_conflicts_are_retried_not_reported_as_exhaustion(ddb, clock):
    from botocore.exceptions import ClientError

    class Flaky:
        def __init__(self, client, failures):
            self.client, self.failures = client, failures

        def transact_write_items(self, **kw):
            if self.failures:
                self.failures -= 1
                raise ClientError({"Error": {"Code": "TransactionCanceledException", "Message": "conflict"},
                                   "CancellationReasons": [{"Code": "TransactionConflict"}]}, "TransactWriteItems")
            return self.client.transact_write_items(**kw)

        def __getattr__(self, name):
            return getattr(self.client, name)

    b = make(Flaky(ddb, failures=3), clock)
    b.charge("t1", "r1", 10)
    assert lease_totals(ddb, "t1") == (90, 10)


def test_only_expired_release_leaves_live_runs_alone(ddb, clock):
    b = make(ddb, clock)
    b.charge("t1", "r1", 30)
    assert b.release("r1", only_expired=True) == 0
    clock.t += 61
    assert b.release("r1", only_expired=True) == 70


def test_concurrent_runs_never_overspend(ddb, clock):
    cap = 5_000
    b = make(AtomicRequests(ddb), clock, cap=cap, chunk=100)
    refused = []

    def worker(i):
        for _ in range(20):
            try:
                b.charge("t1", f"run-{i % 8}", 37)
            except BudgetExhausted:
                refused.append(i)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Demand was 16*20*37 = 11,840 against a 5,000 cap.
    remaining, spent = lease_totals(ddb, "t1")
    assert refused
    assert spent <= cap
    assert_invariant(ddb, b, "t1", cap)


def test_shortfall_draw_uses_money_already_in_the_lease(ddb, clock):
    b = Budget(ddb, TABLE, chunk=100_000, clock=clock)
    b.create("a", 150_000)
    b.charge("a", "r", 60_000)   # draws a chunk: available 50k, lease 40k
    b.charge("a", "r", 60_000)   # needs 20k more, not a whole chunk or the whole cost
    assert b.available("a") == 30_000
    assert_invariant(ddb, b, "a", 150_000)


def test_run_is_bound_to_its_agent(ddb, clock):
    b = Budget(ddb, TABLE, clock=clock)
    b.create("a", 1_000_000)
    b.charge("a", "r", 10, agent="alice")
    with pytest.raises(PermissionError):
        b.charge("a", "r", 10, agent="mallory")
    with pytest.raises(PermissionError):
        b.release("r", tenant="a", agent="mallory", close=True)


def test_closed_run_never_spends_again(ddb, clock):
    b = Budget(ddb, TABLE, clock=clock)
    b.create("a", 1_000_000)
    b.charge("a", "r", 10)
    assert b.release("r", close=True) == 100_000 - 10
    with pytest.raises(PermissionError):
        b.charge("a", "r", 10)
    assert b.release("r", close=True) == 0
    assert_invariant(ddb, b, "a", 1_000_000)


def test_adjust_moves_cap_and_available_together(ddb, clock):
    b = Budget(ddb, TABLE, clock=clock)
    b.create("a", 1_000_000)
    b.charge("a", "r", 10)
    b.adjust("a", 500_000)
    assert_invariant(ddb, b, "a", 1_500_000)
    with pytest.raises(Exception):
        b.adjust("a", -10_000_000)  # can't take back money that's already leased out
    b.adjust("a", -500_000)
    assert_invariant(ddb, b, "a", 1_000_000)
