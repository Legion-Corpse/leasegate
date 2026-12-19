"""Stateful property test of the escrow-lease budget.

Random sequences of charge / refund / reclaim / closeRun / adjust / imposter charges over 2 tenants,
2 agents and 4 runs, checked after every step against a model ledger that mirrors every BUDGET and
LEASE row. The model doesn't fix the draw size (chunk vs shortfall is the implementation's choice);
it reads the draw back from `available` and checks it is consistent, and predicts everything else.
"""
import itertools

import pytest
from botocore.exceptions import ClientError
from conftest import Clock
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule, run_state_machine_as_test
from moto.core import DEFAULT_ACCOUNT_ID
from moto.dynamodb.models import dynamodb_backends

from leasegate.budget import Budget, BudgetExhausted
from leasegate.local import create_table

CHUNK, TTL = 50_000, 60
CAPS = {"t1": 130_000, "t2": 70_000}  # small: a couple of draws exhaust a tenant
TENANTS, AGENTS, RUNS = st.sampled_from(sorted(CAPS)), st.sampled_from(["a1", "a2"]), st.sampled_from(["r1", "r2", "r3", "r4"])
COSTS = st.sampled_from([0, 1, 7_000, CHUNK - 1, CHUNK + 1, 2 * CHUNK + 3])
# moto 5.2 costs ~12 ms per call, ~30 ms per step: 35 x 20 keeps this under 20 s.
SETTINGS = settings(max_examples=35, stateful_step_count=20, deadline=None, derandomize=True, database=None,
                    suppress_health_check=[HealthCheck.too_slow])
_tables = itertools.count()


class EscrowMachine(RuleBasedStateMachine):
    ddb = None  # moto client, set by the test

    def __init__(self):
        super().__init__()
        self.table = f"escrow-{next(_tables)}"
        create_table(self.ddb, self.table)
        self.clock = Clock()
        self.b = Budget(self.ddb, self.table, chunk=CHUNK, lease_ttl=TTL, clock=self.clock)
        for t, cap in CAPS.items():
            self.b.create(t, cap)
        self.cap, self.avail = dict(CAPS), dict(CAPS)
        self.leases = {}  # run -> {tenant, agent, remaining, spent, expires, closed}
        self.closed_spent = {}  # run -> spent when it was closed
        self.charges = []  # successful (run, cost) charges not yet refunded

    def teardown(self):
        self.ddb.delete_table(TableName=self.table)

    def _read(self):
        # Read moto's store directly: a Scan through boto3 costs ~17 ms in moto 5.2 and runs every step.
        table = dynamodb_backends[DEFAULT_ACCOUNT_ID][self.ddb.meta.region_name].get_table(self.table)
        avail, leases = {}, {}
        for item in table.all_items():
            i = {k: v.to_json() for k, v in item.attrs.items()}
            if i["sk"]["S"] == "BUDGET":
                avail[i["pk"]["S"].removeprefix("TENANT#")] = int(i["available"]["N"])
            else:
                leases[i["pk"]["S"].removeprefix("RUN#")] = {
                    "tenant": i["tenant"]["S"], "agent": i.get("agent", {}).get("S"),
                    "remaining": int(i["remaining"]["N"]), "spent": int(i["spent"]["N"]),
                    "expires": int(i["expires_at"]["N"]), "closed": "closed" in i}
        return avail, leases

    def _owner(self, run, tenant, agent):
        lease = self.leases.get(run)
        return (lease["tenant"], lease["agent"]) if lease else (tenant, agent)

    @rule(run=RUNS, tenant=TENANTS, agent=AGENTS, cost=COSTS)
    def charge(self, run, tenant, agent, cost):
        tenant, agent = self._owner(run, tenant, agent)  # the rightful owner; imposters are a separate rule
        lease = self.leases.get(run)
        rem, spent = (lease["remaining"], lease["spent"]) if lease else (0, 0)
        try:
            self.b.charge(tenant, run, cost, agent=agent)
        except PermissionError:
            assert lease and lease["closed"], f"owner refused on open run {run}"
            return
        except BudgetExhausted:
            assert not (lease and lease["closed"]), "closed run must raise PermissionError"
            # Justified refusal: the tenant's pool plus this run's own lease really can't cover the cost.
            assert self.avail[tenant] + rem < cost, (
                f"unjustified BudgetExhausted: cost={cost} available={self.avail[tenant]} lease_remaining={rem}")
            return
        assert not (lease and lease["closed"]), f"closed run {run} spent again"
        avail, leases = self._read()
        draw = self.avail[tenant] - avail[tenant]
        new = leases[run]
        assert draw >= 0 and new["remaining"] == rem + draw - cost and new["spent"] == spent + cost
        self.avail[tenant] -= draw
        self.leases[run] = {"tenant": tenant, "agent": agent, "remaining": new["remaining"], "spent": spent + cost,
                            "expires": self.clock.t + TTL, "closed": False}
        self.charges.append((run, cost))

    @precondition(lambda self: self.charges)
    @rule(i=st.integers(min_value=0))
    def refund(self, i):
        run, cost = self.charges.pop(i % len(self.charges))
        assert self.b.refund(run, cost) is True
        self.leases[run]["remaining"] += cost
        self.leases[run]["spent"] -= cost

    @rule(run=RUNS, advance=st.sampled_from([0, TTL // 2, TTL, TTL + 1]))
    def reclaim_expired(self, run, advance):
        self.clock.t += advance
        lease = self.leases.get(run)
        expected = lease["remaining"] if lease and lease["expires"] <= self.clock.t else 0
        assert self.b.release(run, only_expired=True) == expected
        if expected:
            self.avail[lease["tenant"]] += expected
            lease["remaining"] = 0

    @rule(run=RUNS, tenant=TENANTS, agent=AGENTS)
    def close_run(self, run, tenant, agent):
        tenant, agent = self._owner(run, tenant, agent)
        lease = self.leases.setdefault(run, {"tenant": tenant, "agent": agent, "remaining": 0, "spent": 0,
                                             "expires": self.clock.t, "closed": False})
        assert self.b.release(run, tenant=tenant, agent=agent, close=True) == lease["remaining"]
        self.avail[tenant] += lease["remaining"]
        lease["remaining"], lease["closed"] = 0, True
        self.closed_spent.setdefault(run, lease["spent"])

    @rule(tenant=TENANTS, delta=st.sampled_from([10_000, -10_000, -60_000, -200_000]))
    def adjust(self, tenant, delta):
        if self.avail[tenant] + delta < 0:
            with pytest.raises(ClientError, match="ConditionalCheckFailed"):
                self.b.adjust(tenant, delta)
            return
        self.b.adjust(tenant, delta)
        self.avail[tenant] += delta
        self.cap[tenant] += delta

    @precondition(lambda self: self.leases)
    @rule(i=st.integers(min_value=0), cost=COSTS, wrong_tenant=st.booleans())
    def imposter_charge(self, i, cost, wrong_tenant):
        run = sorted(self.leases)[i % len(self.leases)]
        tenant, agent = self.leases[run]["tenant"], self.leases[run]["agent"]
        if wrong_tenant:
            tenant = "t2" if tenant == "t1" else "t1"
        else:
            agent = "a2" if agent == "a1" else "a1"
        with pytest.raises(PermissionError):
            self.b.charge(tenant, run, cost, agent=agent)
        # "changes nothing" is checked by the ledger invariant

    @invariant()
    def ledger_matches_table(self):
        avail, leases = self._read()
        assert avail == self.avail
        assert leases == self.leases
        for t, cap in self.cap.items():
            assert avail[t] >= 0
            assert avail[t] + sum(l["remaining"] + l["spent"] for l in leases.values() if l["tenant"] == t) == cap
        for run, lease in leases.items():
            assert lease["remaining"] >= 0
            if run in self.closed_spent:
                assert lease["spent"] <= self.closed_spent[run], f"closed run {run} gained spent"


def test_escrow_lease_state_machine(ddb):
    EscrowMachine.ddb = ddb
    run_state_machine_as_test(EscrowMachine, settings=SETTINGS)
